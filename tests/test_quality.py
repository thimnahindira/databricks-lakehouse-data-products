from lakehouse.quality import RULES, Rule, split_valid_rejected


def test_split_flags_every_broken_rule(spark):
    df = spark.createDataFrame(
        [("a", 10.0), (None, 5.0), ("c", -1.0), (None, None)],
        "order_id string, price double",
    )
    rules = [Rule("id", "order_id IS NOT NULL"), Rule("price", "price > 0")]
    valid, rejected = split_valid_rejected(df, rules)

    assert [r.order_id for r in valid.collect()] == ["a"]
    failed = {(r.order_id, r.price): sorted(r._failed_rules) for r in rejected.collect()}
    assert failed[(None, 5.0)] == ["id"]
    assert failed[("c", -1.0)] == ["price"]
    # Nulo na expressão conta como violação.
    assert failed[(None, None)] == ["id", "price"]


def test_every_entity_has_rules():
    from lakehouse.config import ENTITIES

    assert set(RULES) == set(ENTITIES)
