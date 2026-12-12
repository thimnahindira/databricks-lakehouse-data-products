from lakehouse.generator import (
    N_CUSTOMERS_INITIAL,
    N_NEW_CUSTOMERS_PER_BATCH,
    EcommerceGenerator,
    next_batch_number,
    write_batch,
)


def test_same_seed_same_data():
    a = EcommerceGenerator(seed=7, orders_per_batch=50).generate(3)
    b = EcommerceGenerator(seed=7, orders_per_batch=50).generate(3)
    assert a.records == b.records


def test_first_batch_has_full_registers():
    batch = EcommerceGenerator(orders_per_batch=50).generate(0)
    assert len(batch.records["customers"]) == N_CUSTOMERS_INITIAL
    assert batch.records["sellers"] and batch.records["products"]


def test_later_batches_bring_only_new_customers():
    batch = EcommerceGenerator(orders_per_batch=50).generate(2)
    assert len(batch.records["customers"]) == N_NEW_CUSTOMERS_PER_BATCH
    assert batch.records["sellers"] == [] and batch.records["products"] == []


def test_orders_reference_known_customers():
    gen = EcommerceGenerator(orders_per_batch=200, defect_rate=0)
    known = {c["customer_id"] for c in gen.generate(0).records["customers"]}
    known |= {c["customer_id"] for c in gen.generate(1).records["customers"]}
    orders = gen.generate(1).records["orders"]
    assert {o["customer_id"] for o in orders} <= known


def test_status_updates_for_previous_batch():
    gen = EcommerceGenerator(orders_per_batch=100, defect_rate=0)
    previous = {o["order_id"]: o for o in gen.generate(0).records["orders"]}
    updates = [o for o in gen.generate(1).records["orders"] if o["order_id"] in previous]
    assert updates, "o lote 1 deveria trazer atualizações do lote 0"
    progression = {"approved": "shipped", "shipped": "delivered"}
    for order in updates:
        before = previous[order["order_id"]]
        assert order["order_status"] == progression[before["order_status"]]
        assert order["updated_at"] >= before["updated_at"]


def test_defects_are_injected():
    batch = EcommerceGenerator(orders_per_batch=500, defect_rate=0.05).generate(0)
    assert any(o["customer_id"] is None for o in batch.records["orders"])
    assert any(i["price"] < 0 for i in batch.records["order_items"])
    ids = [o["order_id"] for o in batch.records["orders"]]
    assert len(ids) > len(set(ids)), "deveria haver duplicatas"


def test_write_and_next_batch(tmp_path):
    gen = EcommerceGenerator(orders_per_batch=20)
    assert next_batch_number(str(tmp_path)) == 0
    write_batch(gen.generate(0), str(tmp_path))
    write_batch(gen.generate(1), str(tmp_path))
    assert next_batch_number(str(tmp_path)) == 2
    assert (tmp_path / "orders" / "batch_0001.json").exists()
