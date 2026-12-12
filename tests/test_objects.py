"""S3 objects: provenance in metadata, capture from events, whole-value replay, ETag-guarded
repair, and one plan across DynamoDB and S3."""

from decimal import Decimal

from unwrite import baselines
from unwrite.executor import Executor
from unwrite.model import object_table, to_ddb
from unwrite.planner import Planner
from unwrite.provenance import decode_stamp

BUCKET = "assets"  # created by the env fixture

T = object_table(BUCKET)


def run(env, selector, plan_id="p", between=None):
    env.capture()
    pl = Planner(env.store, selector, plan_id=plan_id)
    plan = pl.compute()

    def replan(ref):
        env.capture()
        return pl.plan_ref(ref)

    rep = Executor(env.raw, plan.plan_id, clock=env.clock, replan=replan, receipts_table="hist",
                   s3=env.raw_s3, between=between).run(plan)
    env.capture()
    return plan, rep


def history(env, key):
    from unwrite.model import item_ref
    return env.store.history(item_ref(T, {"key": key}))


def test_writes_carry_a_stamp_and_reads_cross_stores(env):
    env.put_obj("svc-media", "m/a", "v1")
    w_obj = decode_stamp(env.raw_s3.head_object(Bucket=BUCKET, Key="m/a")["Metadata"])["w"]
    with env.ctx("svc-orders"):  # reads the object, then writes an item
        env.s3.get_object(Bucket=BUCKET, Key="m/a")["Body"].read()
        env.app.put_item(TableName="orders", Item=to_ddb({"pk": "t", "sk": "o1"}))
    assert w_obj in env.get("orders", "t", "o1")["_uw"]["rs"]


def test_capture_links_each_version_to_the_one_it_replaced(env):
    env.put_obj("a", "k", "one")
    env.put_obj("b", "k", "two")
    env.del_obj("c", "k")
    env.capture()
    h = history(env, "k")
    assert [c.op for c in h] == ["INSERT", "MODIFY", "REMOVE"]
    assert h[1].old["version"] == h[0].version and h[2].old["version"] == h[1].version
    assert [c.deploy for c in h[:2]] == ["a", "b"]


def test_bad_overwrite_is_restored_by_copying_the_previous_version(env):
    env.put_obj("seed", "k", "good")
    env.put_obj("v43", "k", "CORRUPT")
    plan, _ = run(env, {"deploy": "v43"})
    assert [(a.kind, a.etag is not None) for a in plan.actions] == [("PUT", True)]
    assert env.body("k") == "good"
    stamp = decode_stamp(env.raw_s3.head_object(Bucket=BUCKET, Key="k")["Metadata"])
    assert stamp["d"] == "unwrite:p"  # the repair is itself attributable


def test_later_good_write_is_kept(env):
    env.put_obj("seed", "k", "good")
    env.put_obj("v43", "k", "CORRUPT")
    env.put_obj("merchant", "k", "newer")  # did not read the bad version
    plan, _ = run(env, {"deploy": "v43"})
    assert plan.actions == [] and env.body("k") == "newer"


def test_bad_delete_is_undone_and_bad_create_is_removed(env):
    env.put_obj("seed", "keep", "x")
    env.del_obj("v43", "keep")
    env.put_obj("v43", "junk", "y")
    plan, _ = run(env, {"deploy": "v43"})
    assert sorted(a.kind for a in plan.actions) == ["DELETE", "PUT"]
    assert plan.stats["delete_attribution"]["exact"] == 1  # matched by the delete marker's id
    assert env.body("keep") == "x" and env.body("junk") is None


def test_good_rewrite_that_read_the_bad_version_goes_to_a_human(env):
    env.put_obj("seed", "k", "title")
    env.put_obj("v43", "k", "TITLE!!")
    with env.ctx("merchant"):  # read-modify-write: derived from the bad content
        cur = env.s3.get_object(Bucket=BUCKET, Key="k")["Body"].read().decode()
        env.s3.put_object(Bucket=BUCKET, Key="k", Body=(cur + " (sale)").encode())
    plan, _ = run(env, {"deploy": "v43"})
    assert plan.actions == [] and [e.kind for e in plan.escalations] == ["DERIVED_CONFLICT"]
    assert env.body("k") == "TITLE!! (sale)"


def test_a_write_racing_the_repair_is_not_overwritten(env):
    env.put_obj("seed", "k", "good")
    env.put_obj("v43", "k", "CORRUPT")
    raced = []

    def between():  # a merchant upload lands after planning, before the guarded copy
        if not raced:
            raced.append(1)
            env.put_obj("merchant", "k", "fresh")

    plan, rep = run(env, {"deploy": "v43"}, between=between)
    assert len(plan.actions) == 1 and rep.replanned == 1 and rep.skipped_now_correct == 1
    assert env.body("k") == "fresh"


def test_one_plan_covers_both_stores_and_lineage_crosses_them(env):
    env.put("seed", pk="t", sk="p1", price=Decimal(10))
    env.put_obj("seed", "media/p1", "photo")
    with env.ctx("v43"):  # one release writes both stores
        env.app.update_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "p1"}),
                            UpdateExpression="SET price = :z", ExpressionAttributeValues=to_ddb({":z": 0}))
        env.s3.put_object(Bucket=BUCKET, Key="media/p1", Body=b"CORRUPT")
    with env.ctx("svc-catalog"):  # a listing page built from the bad price
        env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "p1"}))
        env.s3.put_object(Bucket=BUCKET, Key="listing/p1", Body=b'{"price": 0}')
    with env.ctx("svc-orders"):  # an order that read the bad media object
        env.s3.get_object(Bucket=BUCKET, Key="media/p1")["Body"].read()
        env.app.put_item(TableName="orders", Item=to_ddb({"pk": "t", "sk": "o1"}))
    plan, _ = run(env, {"deploy": "v43"})
    assert sorted(a.table for a in plan.actions) == ["products", T]
    assert env.get("products", "t", "p1")["price"] == 10 and env.body("media/p1") == "photo"
    flagged = {e.key.get("key") or e.key.get("sk"): e.kind for e in plan.escalations}
    assert flagged == {"listing/p1": "POSSIBLY_CONTAMINATED", "o1": "POSSIBLY_CONTAMINATED"}


def test_window_baseline_loses_a_good_write_unwrite_keeps(env):
    env.put_obj("seed", "a", "a0")
    env.put_obj("seed", "b", "b0")
    t0 = env.t + 1
    env.put_obj("v43", "a", "BAD")
    env.put_obj("merchant", "b", "b1")  # legitimate, inside the window
    t1 = env.t + 1
    env.capture()
    plan = baselines.revert_export(env.store, t0, t1, {T})
    Executor(env.raw, plan.plan_id, s3=env.raw_s3).run(plan)
    assert env.body("a") == "a0" and env.body("b") == "b0"  # b1 is lost
