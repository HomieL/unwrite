from decimal import Decimal

from unwrite.model import UW, to_ddb
from unwrite.provenance import inject_set, parse_update_expression, relative_attributes


def test_parse_clauses():
    assert parse_update_expression("SET a = :a, b = :b REMOVE c ADD d :n") == {
        "SET": "a = :a, b = :b", "REMOVE": "c", "ADD": "d :n"}


def test_relative_attributes():
    assert relative_attributes("ADD stock :d", {}) == ["stock"]
    assert relative_attributes("SET #p = #p + :x, title = :t", {"#p": "price"}) == ["price"]
    assert relative_attributes("SET a = b + :x", {}) == []  # derived from another attribute: absolute
    assert relative_attributes("SET l = list_append(l, :v), n = n - :one", {}) == ["n"]


def test_inject_set():
    assert inject_set("SET a = :a") == "SET #__uw = :__uw, a = :a"
    assert inject_set("ADD s :n").startswith("SET #__uw = :__uw ADD s :n")
    assert inject_set("") == "SET #__uw = :__uw"


def test_writes_are_stamped_with_deploy_reads_and_relative(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10), stock=Decimal(5))
    seed_w = env.get("products", "t", "a")[UW]["w"]
    with env.ctx("svc-orders"):
        env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}))
        env.app.update_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}),
                            UpdateExpression="ADD stock :d", ExpressionAttributeValues={":d": {"N": "-1"}})
    uw = env.get("products", "t", "a")[UW]
    assert uw["d"] == "svc-orders"
    assert uw["rs"] == [seed_w]
    assert uw["rel"] == ["stock"]


def test_projection_includes_provenance(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10))
    with env.ctx("svc") as ctx:
        env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}), ProjectionExpression="price")
        assert len(ctx.reads) == 1


def test_delete_receipts_exact_and_batch(env):
    env.put("seed", pk="t", sk="a", price=Decimal(1))
    env.put("seed", pk="t", sk="b", price=Decimal(2))
    w_a = env.get("products", "t", "a")[UW]["w"]
    with env.ctx("script:x"):
        env.app.delete_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}))
        env.app.batch_write_item(RequestItems={"products": [{"DeleteRequest": {"Key": to_ddb({"pk": "t", "sk": "b"})}}]})
    from unwrite.model import item_ref
    ra = env.store.receipts(item_ref("products", {"pk": "t", "sk": "a"}))
    rb = env.store.receipts(item_ref("products", {"pk": "t", "sk": "b"}))
    assert ra[0]["dw"] == w_a and ra[0]["how"] == "exact" and ra[0]["d"] == "script:x"
    assert "dw" not in rb[0] and rb[0]["how"] == "batch"


def test_uninstrumented_calls_pass_through(env):
    env.app.put_item(TableName="products", Item=to_ddb({"pk": "t", "sk": "z"}))  # no request context
    assert UW not in env.get("products", "t", "z")
