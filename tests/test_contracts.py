from lakehouse.config import DOMAINS
from lakehouse.contracts import load_contracts, schema_violations


def test_contracts_cover_every_domain():
    products = load_contracts()
    assert {p.dominio for p in products} == set(DOMAINS)
    for product in products:
        names = [c.nome for c in product.colunas]
        assert set(product.chave) <= set(names)
        assert len(names) == len(set(names))


def test_schema_violations_detects_problems():
    product = next(p for p in load_contracts() if p.nome == "sla_por_uf")
    actual = [(c.nome, c.tipo) for c in product.colunas]
    assert schema_violations(product, actual + [("_atualizado_em", "timestamp")]) == []

    broken = [(n, "string" if n == "entregas" else t) for n, t in actual if n != "dias_p90"]
    problems = schema_violations(product, broken + [("extra", "int")])
    assert "coluna ausente: dias_p90" in problems
    assert any("tipo diferente em entregas" in p for p in problems)
    assert "coluna fora do contrato: extra" in problems
