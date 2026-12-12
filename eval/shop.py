"""The demo app (a multi-tenant shop) and its oracle, updated in lockstep.

Objects in S3: merchant-uploaded media (`media/<tenant>/<sku>`, fresh content, sometimes
edited in place by read-modify-write) and catalog listings (`listing/<tenant>/<sku>`, JSON built
from the product item in DynamoDB: a derivation that crosses stores).

Every app operation goes through the instrumented boto3 client exactly as production code
would. The oracle applies the operation's *intent* using the intended state, so it knows
what the data should be had the bad change never happened, and which orders were derived
from bad reads.
"""

from __future__ import annotations

import contextlib
import json
from decimal import Decimal
from typing import Any

from unwrite.model import data_attrs, from_ddb, item_ref, object_table, to_ddb

from .world import World

ORDER_DEPLOY = "svc-orders"
MERCHANT_DEPLOY = "svc-merchant"
INVENTORY_DEPLOY = "svc-inventory"
CATALOG_DEPLOY = "svc-catalog"


def _k(tenant: str, sk: str) -> dict[str, Any]:
    return {"pk": {"S": tenant}, "sk": {"S": sk}}


class Shop:
    def __init__(self, world: World):
        self.w = world
        self.app = world.app
        self.T = world.tables
        # oracle
        self.products: dict[tuple[str, str], dict[str, Any]] = {}
        self.orders: dict[tuple[str, str], dict[str, Any]] = {}
        self.search: dict[tuple[str, str], dict[str, Any]] = {}
        self.objects: dict[str, str] = {}  # intended object bodies by key
        self.truth_contaminated: set[str] = set()
        self.bad_values: dict[tuple[str, str], list[Any]] = {}
        self.bad_refs: set[str] = set()
        self.failed_ops = 0

    def _get(self, tenant: str, sku: str) -> dict[str, Any] | None:
        r = self.app.get_item(TableName=self.T["products"], Key=_k(tenant, sku), ConsistentRead=True)
        return data_attrs(from_ddb(r.get("Item")))

    def _cond_fail(self, fn, **kw) -> bool:
        try:
            fn(**kw)
            return True
        except self.app.exceptions.ConditionalCheckFailedException:
            self.failed_ops += 1
            return False

    # ---------------------------------------------------------------- seeding
    def seed(self, tenants: list[str], per_tenant: int, categories: list[str], rnd) -> None:
        with self.w.ctx("seed"):
            for t in tenants:
                for i in range(per_tenant):
                    sku = f"sku{i:03d}"
                    item = {"pk": t, "sk": sku, "price": Decimal(rnd.randint(5, 200)),
                            "stock": Decimal(rnd.randint(20, 100)), "title": f"Item {t}-{i}",
                            "desc": f"Description of {t}-{i}", "category": categories[i % len(categories)]}
                    self.app.put_item(TableName=self.T["products"], Item=to_ddb(item))
                    self.products[(t, sku)] = dict(item)
                    self.w.step()

    # ------------------------------------------------------------- good traffic
    def place_order(self, tenant: str, sku: str, qty: int, oid: str) -> None:
        with self.w.ctx(ORDER_DEPLOY):
            p = self._get(tenant, sku)
            if p is None:
                self.failed_ops += 1
                return
            price = p["price"]
            order = {"pk": tenant, "sk": oid, "sku": sku, "qty": Decimal(qty), "unit_price": price,
                     "total": price * qty}
            self.app.put_item(TableName=self.T["orders"], Item=to_ddb(order))
            self.app.update_item(TableName=self.T["products"], Key=_k(tenant, sku), UpdateExpression="ADD stock :d",
                                 ExpressionAttributeValues={":d": {"N": str(-qty)}})
        intended = self.products.get((tenant, sku))
        if intended is not None:
            true_price = intended["price"]
            self.orders[(tenant, oid)] = {"pk": tenant, "sk": oid, "sku": sku, "qty": Decimal(qty),
                                          "unit_price": true_price, "total": true_price * qty}
            intended["stock"] -= qty
            if true_price != price:
                self.truth_contaminated.add(item_ref(self.T["orders"], {"pk": tenant, "sk": oid}))
        self.w.step()

    def set_price(self, tenant: str, sku: str, price: int) -> None:
        with self.w.ctx(MERCHANT_DEPLOY):
            ok = self._cond_fail(self.app.update_item, TableName=self.T["products"], Key=_k(tenant, sku),
                                 UpdateExpression="SET price = :p", ConditionExpression="attribute_exists(pk)",
                                 ExpressionAttributeValues={":p": {"N": str(price)}})
        if ok and (tenant, sku) in self.products:
            self.products[(tenant, sku)]["price"] = Decimal(price)
        self.w.step()

    def restock(self, tenant: str, sku: str, n: int, client: Any = None) -> None:
        """`client`: a plain boto3 client (a legacy service that writes without stamps)."""
        with self.w.ctx(INVENTORY_DEPLOY) if client is None else contextlib.nullcontext():
            ok = self._cond_fail((client or self.app).update_item, TableName=self.T["products"],
                                 Key=_k(tenant, sku), UpdateExpression="ADD stock :n",
                                 ConditionExpression="attribute_exists(pk)",
                                 ExpressionAttributeValues={":n": {"N": str(n)}})
        if ok and (tenant, sku) in self.products:
            self.products[(tenant, sku)]["stock"] += n
        self.w.step()

    @staticmethod
    def _retitle(title: str, mode: str, text: str) -> str:
        if mode == "append":
            return title + " " + text        # visibly derived from what was read
        if mode == "transform":
            return title.lower()             # derived, but the read value is not visible in it
        return text                          # a fresh value

    def edit_title(self, tenant: str, sku: str, text: str, mode: str) -> None:
        """Read-modify-write of the whole item, as a lot of real code does."""
        with self.w.ctx(MERCHANT_DEPLOY):
            p = self._get(tenant, sku)
            if p is None:
                self.failed_ops += 1
                self.w.step()
                return
            p["title"] = self._retitle(p["title"], mode, text)
            self.app.put_item(TableName=self.T["products"], Item=to_ddb(p))
        o = self.products.get((tenant, sku))
        if o is not None:
            o["title"] = self._retitle(o["title"], mode, text)
        self.w.step()

    @staticmethod
    def _doc(tenant: str, sku: str, p: dict[str, Any]) -> dict[str, Any]:
        return {"pk": tenant, "sk": sku, "text": p["title"].lower(),
                "band": "budget" if p["price"] < 50 else "premium"}

    def index_product(self, tenant: str, sku: str) -> None:
        """Search indexer: a transformed derivation (lower-cased title, price band)."""
        with self.w.ctx("svc-search"):
            p = self._get(tenant, sku)
            if p is None:
                self.w.step()
                return
            doc = self._doc(tenant, sku, p)
            self.app.put_item(TableName=self.T["search"], Item=to_ddb(doc))
        o = self.products.get((tenant, sku))
        if o is not None:
            want = self._doc(tenant, sku, o)
            self.search[(tenant, sku)] = want
            ref = item_ref(self.T["search"], {"pk": tenant, "sk": sku})
            if want != doc:
                self.truth_contaminated.add(ref)
            else:
                self.truth_contaminated.discard(ref)
        self.w.step()

    # ------------------------------------------------------------------ objects
    def _oref(self, key: str) -> str:
        return item_ref(object_table(self.w.bucket), {"key": key})

    def _obody(self, key: str) -> str | None:
        try:
            return self.w.app_s3.get_object(Bucket=self.w.bucket, Key=key)["Body"].read().decode()
        except self.w.app_s3.exceptions.NoSuchKey:
            return None

    def _put_obj(self, key: str, body: str) -> None:
        self.w.app_s3.put_object(Bucket=self.w.bucket, Key=key, Body=body.encode())

    @staticmethod
    def _listing(p: dict[str, Any]) -> str:
        return json.dumps({"title": p["title"], "price": str(p["price"])}, sort_keys=True)

    def seed_objects(self, tenants: list[str], per_tenant: int) -> None:
        with self.w.ctx("seed"):
            for t in tenants:
                for i in range(per_tenant):
                    key = f"media/{t}/sku{i:03d}"
                    self._put_obj(key, f"media {t}/sku{i:03d} v0")
                    self.objects[key] = f"media {t}/sku{i:03d} v0"
                    self.w.step()
        for t in tenants:
            for i in range(per_tenant):
                self.publish_listing(t, f"sku{i:03d}")

    def upload_media(self, tenant: str, sku: str, n: int) -> None:
        key, body = f"media/{tenant}/{sku}", f"media {tenant}/{sku} v{n}"
        with self.w.ctx(MERCHANT_DEPLOY):
            self._put_obj(key, body)
        self.objects[key] = body
        self.w.step()

    def watermark(self, tenant: str, sku: str) -> None:
        """Read-modify-write of an object: the new content is derived from what was read."""
        key = f"media/{tenant}/{sku}"
        with self.w.ctx(MERCHANT_DEPLOY):
            cur = self._obody(key)
            if cur is None:
                self.failed_ops += 1
                self.w.step()
                return
            self._put_obj(key, cur + " +wm")
        if key in self.objects:
            self.objects[key] += " +wm"
        self.w.step()

    def publish_listing(self, tenant: str, sku: str) -> None:
        """Catalog publisher: reads the product from DynamoDB, writes its listing to S3."""
        key = f"listing/{tenant}/{sku}"
        with self.w.ctx(CATALOG_DEPLOY):
            p = self._get(tenant, sku)
            if p is None:
                self.w.step()
                return
            doc = self._listing(p)
            self._put_obj(key, doc)
        o = self.products.get((tenant, sku))
        if o is not None:
            want = self._listing(o)
            self.objects[key] = want
            if want != doc:
                self.truth_contaminated.add(self._oref(key))
            else:
                self.truth_contaminated.discard(self._oref(key))
        self.w.step()

    def bad_media(self, tenant: str, sku: str, deploy: str) -> None:
        """Release v43's media step overwrites the file with a broken one."""
        key, body = f"media/{tenant}/{sku}", f"CORRUPT {tenant}/{sku}"
        with self.w.ctx(deploy):
            self._put_obj(key, body)
        ref = self._oref(key)
        self.bad_refs.add(ref)
        self.bad_values.setdefault((ref, "body"), []).append(body)
        self.w.step()

    def bad_media_delete(self, tenant: str, sku: str, deploy: str) -> None:
        """...and its cleanup step deletes media it should have kept."""
        key = f"media/{tenant}/{sku}"
        with self.w.ctx(deploy):
            self.w.app_s3.delete_object(Bucket=self.w.bucket, Key=key)
        ref = self._oref(key)
        self.bad_refs.add(ref)
        self.bad_values.setdefault((ref, "*deleted*"), []).append(None)
        self.w.step()

    # ---------------------------------------------------------------- incidents
    def _bad(self, table: str, tenant: str, sk: str, attr: str, value: Any) -> None:
        ref = item_ref(self.T.get(table, table), {"pk": tenant, "sk": sk})
        self.bad_refs.add(ref)
        self.bad_values.setdefault((ref, attr), []).append(value)

    def bad_reprice(self, tenant: str, sku: str, deploy: str) -> None:
        """Deploy v42's pricing bug: price becomes 0."""
        with self.w.ctx(deploy):
            ok = self._cond_fail(self.app.update_item, TableName=self.T["products"], Key=_k(tenant, sku),
                                 UpdateExpression="SET price = :z", ConditionExpression="attribute_exists(pk)",
                                 ExpressionAttributeValues={":z": {"N": "0"}})
        if ok:
            self._bad("products", tenant, sku, "price", Decimal(0))
        self.w.step()

    def bad_migrate(self, tenant: str, sku: str, deploy: str) -> None:
        """A migration that mangles titles and drops `desc`."""
        with self.w.ctx(deploy):
            p = self._get(tenant, sku)
            if p is None:
                self.w.step()
                return
            p["title"] = p["title"].upper()[:8]  # truncation loses information, as real breakage does
            p.pop("desc", None)
            self.app.put_item(TableName=self.T["products"], Item=to_ddb(p))
        self._bad("products", tenant, sku, "title", p["title"])
        self._bad("products", tenant, sku, "desc", None)
        self.w.step()

    def bad_cleanup(self, tenants: list[str], deploy: str, client: Any = None) -> None:
        """A cleanup script run with the wrong tenant list: batch-deletes their data. With
        `client` (a plain boto3 client) it runs uninstrumented: no stamps, no receipts."""
        app = client or self.app
        with self.w.ctx(deploy) if client is None else contextlib.nullcontext():
            for table in (self.T["products"], self.T["orders"]):
                for t in tenants:
                    r = app.query(TableName=table, KeyConditionExpression="pk = :t",
                                  ExpressionAttributeValues={":t": {"S": t}}, ConsistentRead=True)
                    keys = [{"pk": i["pk"], "sk": i["sk"]} for i in r["Items"]]
                    for i in range(0, len(keys), 25):
                        app.batch_write_item(RequestItems={table: [{"DeleteRequest": {"Key": k}}
                                                                   for k in keys[i:i + 25]]})
                        for k in keys[i:i + 25]:
                            self._bad(table, k["pk"]["S"], k["sk"]["S"], "*deleted*", None)
                        self.w.step()

    # ------------------------------------------------------------------ oracle
    def oracle_state(self) -> dict[str, dict[str, Any]]:
        out = {}
        for (t, sku), v in self.products.items():
            out[item_ref(self.T["products"], {"pk": t, "sk": sku})] = v
        for (t, oid), v in self.orders.items():
            out[item_ref(self.T["orders"], {"pk": t, "sk": oid})] = v
        for (t, sku), v in self.search.items():
            out[item_ref(self.T["search"], {"pk": t, "sk": sku})] = v
        for key, body in self.objects.items():
            out[self._oref(key)] = {"body": body}
        return out
