from decimal import Decimal

from unwrite import baselines
from unwrite.executor import Executor
from unwrite.model import UW, data_attrs, to_ddb
from unwrite.planner import Options, Planner


def run(env, selector, options=None, plan_id="p"):
    env.capture()
    pl = Planner(env.store, selector, options, plan_id=plan_id)
    plan = pl.compute()

    def replan(ref):
        env.capture()
        return pl.plan_ref(ref)

    rep = Executor(env.raw, plan.plan_id, clock=env.clock, replan=replan, receipts_table="hist").run(plan)
    env.capture()
    return plan, rep


def product(env, sk="a"):
    return data_attrs(env.get("products", "t", sk))


def test_restores_bad_attribute_and_keeps_later_good_writes(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10), stock=Decimal(5), title="x")
    env.update("v42", "t", "a", "SET price = :z", {":z": 0})
    env.update("svc", "t", "a", "SET title = :t", {":t": "y"})       # good, disjoint attribute
    env.update("svc", "t", "a", "ADD stock :d", {":d": -2})           # good, relative
    plan, _ = run(env, {"deploy": "v42"})
    assert [a.kind for a in plan.actions] == ["UPDATE"]
    assert product(env) == {"pk": "t", "sk": "a", "price": 10, "stock": 3, "title": "y"}


def test_relative_writes_are_rebased_onto_the_corrected_value(env):
    env.put("seed", pk="t", sk="a", stock=Decimal(50))
    env.update("v42", "t", "a", "SET stock = :z", {":z": 0})          # bad: zeroes stock
    env.update("svc", "t", "a", "ADD stock :d", {":d": -1})           # good: sold one
    env.update("svc", "t", "a", "SET stock = stock + :n", {":n": 10})  # good: restocked ten
    run(env, {"deploy": "v42"})
    assert product(env)["stock"] == 59


def test_good_absolute_write_after_bad_wins(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10))
    env.update("v42", "t", "a", "SET price = :z", {":z": 0})
    env.update("merchant", "t", "a", "SET price = :p", {":p": 12})
    plan, _ = run(env, {"deploy": "v42"})
    assert plan.actions == [] and product(env)["price"] == 12


def test_read_modify_write_that_copies_bad_value_is_repaired(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10), title="x")
    env.update("v42", "t", "a", "SET price = :z", {":z": 0})
    with env.ctx("merchant"):  # reads the bad version, rewrites the whole item with a new title
        cur = data_attrs(env.get("products", "t", "a"))
        env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}))
        env.app.put_item(TableName="products", Item=to_ddb({**cur, "title": "new"}))
    run(env, {"deploy": "v42"})
    assert product(env) == {"pk": "t", "sk": "a", "price": 10, "title": "new"}


def test_write_derived_from_bad_value_is_escalated_not_guessed(env):
    env.put("seed", pk="t", sk="a", title="Mug")
    env.update("migration", "t", "a", "SET title = :t", {":t": "MUG"})
    with env.ctx("merchant"):
        r = env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}))
        title = r["Item"]["title"]["S"]
        env.app.update_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}),
                            UpdateExpression="SET title = :t", ExpressionAttributeValues={":t": {"S": title + " (sale)"}})
    plan, _ = run(env, {"deploy": "migration"})
    assert [e.kind for e in plan.escalations] == ["DERIVED_CONFLICT"]
    assert product(env)["title"] == "MUG (sale)"  # untouched, waiting for a human


def test_concurrent_write_during_repair_is_not_clobbered(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10), stock=Decimal(5))
    env.update("v42", "t", "a", "SET price = :z", {":z": 0})
    env.capture()
    pl = Planner(env.store, {"deploy": "v42"}, plan_id="p")
    plan = pl.compute()
    env.update("merchant", "t", "a", "SET price = :p", {":p": 15})  # lands after planning

    def replan(ref):
        env.capture()
        return pl.plan_ref(ref)

    rep = Executor(env.raw, "p", clock=env.clock, replan=replan).run(plan)
    assert rep.replanned == 1 and rep.skipped_now_correct == 1
    assert product(env)["price"] == 15


def test_without_cas_the_same_race_loses_the_write(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10))
    env.update("v42", "t", "a", "SET price = :z", {":z": 0})
    env.capture()
    plan = Planner(env.store, {"deploy": "v42"}, Options(conditional=False), plan_id="p").compute()
    env.update("merchant", "t", "a", "SET price = :p", {":p": 15})
    Executor(env.raw, "p", clock=env.clock).run(plan)
    assert product(env)["price"] == 10  # the merchant's change is silently gone


def test_batch_delete_is_restored_and_verify_pass_is_clean(env):
    env.put("seed", pk="t", sk="a", price=Decimal(1))
    env.put("seed", pk="t", sk="b", price=Decimal(2))
    with env.ctx("script:cleanup"):
        env.app.batch_write_item(RequestItems={"products": [
            {"DeleteRequest": {"Key": to_ddb({"pk": "t", "sk": s})}} for s in ("a", "b")]})
    plan, _ = run(env, {"deploy": "script:cleanup"})
    assert sorted(a.kind for a in plan.actions) == ["PUT", "PUT"]
    assert product(env, "b")["price"] == 2
    again, _ = run(env, {"deploy": "script:cleanup"}, plan_id="p2")
    assert again.actions == [] and again.escalations == []


def test_contamination_is_tiered_by_whether_bad_values_were_copied(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10), title="Mug")
    env.update("v42", "t", "a", "SET price = :z, title = :t", {":z": 0, ":t": "MUG"})
    for oid, copy_price in (("o1", True), ("o2", False)):
        with env.ctx("svc-orders"):
            r = env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}))
            price = Decimal(r["Item"]["price"]["N"]) if copy_price else Decimal(10)
            env.app.put_item(TableName="orders", Item=to_ddb({"pk": "t", "sk": oid, "unit_price": price}))
    plan, _ = run(env, {"deploy": "v42"})
    kinds = {e.key["sk"]: e.kind for e in plan.escalations}
    assert kinds == {"o1": "CONTAMINATED", "o2": "POSSIBLY_CONTAMINATED"}


def test_repair_is_itself_revertible(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10))
    env.update("v42", "t", "a", "SET price = :z", {":z": 0})
    run(env, {"deploy": "v42"}, plan_id="p1")
    assert product(env)["price"] == 10
    run(env, {"deploy": "unwrite:p1"}, plan_id="p2")
    assert product(env)["price"] == 0


def test_capture_is_idempotent(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10))
    recs = env.capture()
    from unwrite.capture import change_from_record
    env.store.put_changes([change_from_record(t, r) for t, r in recs])  # Lambda retry
    from unwrite.model import item_ref
    assert len(env.store.history(item_ref("products", {"pk": "t", "sk": "a"}))) == 1


def test_revert_export_baseline_overwrites_later_good_writes(env):
    env.put("seed", pk="t", sk="a", price=Decimal(10), stock=Decimal(5))
    t0 = env.t + 1
    env.update("v42", "t", "a", "SET price = :z", {":z": 0})
    t1 = env.t + 1
    env.update("svc", "t", "a", "ADD stock :d", {":d": -2})
    env.capture()
    plan = baselines.revert_export(env.store, t0, t1, {"products"})
    Executor(env.raw, plan.plan_id, clock=env.clock).run(plan)
    assert product(env) == {"pk": "t", "sk": "a", "price": 10, "stock": 5}  # the sale is lost


def _rmw_title(env, sk, fn):
    with env.ctx("merchant"):
        r = env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": sk}))
        title = r["Item"]["title"]["S"]
        env.app.update_item(TableName="products", Key=to_ddb({"pk": "t", "sk": sk}),
                            UpdateExpression="SET title = :t", ExpressionAttributeValues={":t": {"S": fn(title)}})


def test_contamination_of_an_escalated_item_is_still_reported(env):
    env.put("seed", pk="t", sk="a", title="Mug")
    env.update("migration", "t", "a", "SET title = :t", {":t": "MUG"})
    with env.ctx("indexer"):  # copies the bad title downstream
        r = env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}))
        env.app.put_item(TableName="orders", Item=to_ddb({"pk": "t", "sk": "idx-a", "text": r["Item"]["title"]["S"]}))
    _rmw_title(env, "a", lambda t: t + " (sale)")  # makes the product itself a DERIVED_CONFLICT
    plan, _ = run(env, {"deploy": "migration"})
    kinds = sorted(e.kind for e in plan.escalations)
    assert kinds == ["CONTAMINATED", "DERIVED_CONFLICT"]


def test_relaxed_policy_trusts_fresh_values_but_not_visible_derivations(env):
    for sk in ("a", "b", "c"):
        env.put("seed", pk="t", sk=sk, title=f"Mug {sk}")
        env.update("migration", "t", sk, "SET title = :t", {":t": f"MUG {sk.upper()}"})
    _rmw_title(env, "a", lambda t: "Blue mug")          # fresh value
    _rmw_title(env, "b", lambda t: t + " (sale)")       # visibly derived
    _rmw_title(env, "c", lambda t: t.lower())           # derived by a transformation
    plan, _ = run(env, {"deploy": "migration"}, Options(trust_unrelated_overwrites=True))
    escalated = {e.key["sk"] for e in plan.escalations}
    assert escalated == {"b"}
    assert product(env, "a")["title"] == "Blue mug"
    # the known cost of the relaxed policy: a transformed derivation is trusted silently
    assert product(env, "c")["title"] == "mug c"


def test_only_the_conflicting_attribute_goes_to_a_human(env):
    env.put("seed", pk="t", sk="a", title="Mug", desc="Blue", price=Decimal(10))
    with env.ctx("migration"):  # mangles the title and drops desc
        env.app.put_item(TableName="products", Item=to_ddb({"pk": "t", "sk": "a", "title": "MUG", "price": Decimal(10)}))
    _rmw_title(env, "a", lambda t: t + " (sale)")
    plan, _ = run(env, {"deploy": "migration"})
    assert [e.kind for e in plan.escalations] == ["DERIVED_CONFLICT"]
    assert "['title']" in plan.escalations[0].detail
    assert product(env) == {"pk": "t", "sk": "a", "title": "MUG (sale)", "desc": "Blue", "price": 10}


def test_suspect_attribute_is_settled_by_a_later_blind_write(env):
    env.put("seed", pk="t", sk="a", title="Mug")
    env.update("migration", "t", "a", "SET title = :t", {":t": "MUG"})
    _rmw_title(env, "a", lambda t: t + " (sale)")
    env.update("merchant", "t", "a", "SET title = :t", {":t": "Blue mug"})  # no read: a fresh value
    plan, _ = run(env, {"deploy": "migration"})
    assert plan.escalations == [] and product(env)["title"] == "Blue mug"


def test_watch_flags_readers_of_data_still_awaiting_a_human(env):
    from unwrite import watch
    env.put("seed", pk="t", sk="a", title="Mug")
    env.update("migration", "t", "a", "SET title = :t", {":t": "MUG"})
    _rmw_title(env, "a", lambda t: t + " (sale)")          # title left for a human
    env.capture()
    pl = Planner(env.store, {"deploy": "migration"}, plan_id="p")
    pl.compute()
    watch.register(env.store, "p", pl.dirty)
    with env.ctx("indexer"):                                 # after the plan: copies the suspect title
        r = env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}))
        env.app.put_item(TableName="orders", Item=to_ddb({"pk": "t", "sk": "idx", "text": r["Item"]["title"]["S"]}))
    recs = env.capture()
    from unwrite.capture import change_from_record
    alerts = watch.check(env.store, [change_from_record(t, x) for t, x in recs])
    assert [(a["key"]["sk"], a["kind"]) for a in alerts] == [("idx", "CONTAMINATED")]
    assert env.store.alerts("p")[0]["ref"].endswith('"idx"}')


def test_watch_follows_a_dirty_value_through_blind_writes_on_the_same_item(env):
    from unwrite import watch
    from unwrite.capture import change_from_record
    env.put("seed", pk="t", sk="a", title="Mug", price=Decimal(10))
    env.update("migration", "t", "a", "SET title = :t", {":t": "MUG"})
    _rmw_title(env, "a", lambda t: t + " (sale)")          # title left for a human
    env.capture()
    pl = Planner(env.store, {"deploy": "migration"}, plan_id="p")
    pl.compute()
    watch.register(env.store, "p", pl.dirty)
    env.update("merchant", "t", "a", "SET price = :p", {":p": 12})   # blind write: no read
    watch.check(env.store, [change_from_record(t, x) for t, x in env.capture()])
    with env.ctx("indexer"):                                           # reads the newest version
        r = env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}))
        env.app.put_item(TableName="orders", Item=to_ddb({"pk": "t", "sk": "idx", "text": r["Item"]["title"]["S"]}))
    alerts = watch.check(env.store, [change_from_record(t, x) for t, x in env.capture()])
    assert [(a["key"]["sk"], a["kind"]) for a in alerts] == [("idx", "CONTAMINATED")]


def test_watch_follows_a_derived_edit_on_the_same_item(env):
    from unwrite import watch
    from unwrite.capture import change_from_record
    env.put("seed", pk="t", sk="a", title="Mug", price=Decimal(10))
    env.update("migration", "t", "a", "SET title = :t", {":t": "MUG"})
    _rmw_title(env, "a", lambda t: t.lower())               # title left for a human
    env.capture()
    pl = Planner(env.store, {"deploy": "migration"}, plan_id="p")
    pl.compute()
    watch.register(env.store, "p", pl.dirty)
    _rmw_title(env, "a", lambda t: t + " (sale)")           # derived again, after the plan
    env.update("merchant", "t", "a", "SET price = :p", {":p": 12})
    watch.check(env.store, [change_from_record(t, x) for t, x in env.capture()])
    with env.ctx("indexer"):
        r = env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}))
        env.app.put_item(TableName="orders", Item=to_ddb({"pk": "t", "sk": "idx", "text": r["Item"]["title"]["S"].lower()}))
    alerts = watch.check(env.store, [change_from_record(t, x) for t, x in env.capture()])
    assert [a["key"]["sk"] for a in alerts] == ["idx"]


def test_watch_stops_at_a_write_that_saw_no_bad_data(env):
    from unwrite import watch
    from unwrite.capture import change_from_record
    env.put("seed", pk="t", sk="a", title="Mug")
    env.update("migration", "t", "a", "SET title = :t", {":t": "MUG"})
    _rmw_title(env, "a", lambda t: t + " (sale)")
    env.capture()
    pl = Planner(env.store, {"deploy": "migration"}, plan_id="p")
    pl.compute()
    watch.register(env.store, "p", pl.dirty)
    env.update("merchant", "t", "a", "SET title = :t", {":t": "Blue mug"})   # blind, fresh value
    watch.check(env.store, [change_from_record(t, x) for t, x in env.capture()])
    with env.ctx("indexer"):
        r = env.app.get_item(TableName="products", Key=to_ddb({"pk": "t", "sk": "a"}))
        env.app.put_item(TableName="orders", Item=to_ddb({"pk": "t", "sk": "idx", "text": r["Item"]["title"]["S"]}))
    assert watch.check(env.store, [change_from_record(t, x) for t, x in env.capture()]) == []
