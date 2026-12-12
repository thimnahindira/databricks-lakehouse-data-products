"""Contratos de dados: o "acordo" entre o time dono de um produto de dados e quem consome.

O contrato (YAML em `contracts/`) diz quais colunas e tipos o produto garante, qual é
a chave, o que pode ser nulo e de quanto em quanto tempo ele é atualizado. A etapa
de verificação compara a tabela real com o contrato e falha o job se algo quebrar.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from importlib import resources
from pathlib import Path

import yaml


@dataclass
class Column:
    nome: str
    tipo: str
    nulo: bool
    descricao: str = ""


@dataclass
class DataProduct:
    dominio: str
    dono: str
    nome: str
    descricao: str
    chave: list[str]
    atualizacao_max_horas: int
    colunas: list[Column] = field(default_factory=list)

    @property
    def not_null_columns(self) -> list[str]:
        return [c.nome for c in self.colunas if not c.nulo]


def _contracts_dir() -> Path:
    """Na wheel os contratos vão empacotados; no repositório, ficam na raiz."""
    packaged = resources.files("lakehouse") / "contracts"
    if packaged.is_dir():
        return Path(str(packaged))
    return Path(__file__).resolve().parents[2] / "contracts"


def load_contracts(directory: str | os.PathLike | None = None) -> list[DataProduct]:
    folder = Path(directory) if directory else _contracts_dir()
    products = []
    for path in sorted(folder.glob("*.yml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        for item in doc["produtos"]:
            products.append(
                DataProduct(
                    dominio=doc["dominio"],
                    dono=doc["dono"],
                    nome=item["nome"],
                    descricao=item["descricao"],
                    chave=list(item["chave"]),
                    atualizacao_max_horas=int(item["atualizacao_max_horas"]),
                    colunas=[Column(**c) for c in item["colunas"]],
                )
            )
    return products


def schema_violations(product: DataProduct, actual: list[tuple[str, str]]) -> list[str]:
    """Compara colunas e tipos reais com o contrato. Colunas técnicas (`_...`) são ignoradas."""
    actual_map = {name: dtype for name, dtype in actual if not name.startswith("_")}
    expected = {c.nome: c.tipo for c in product.colunas}
    problems = []
    for name, dtype in expected.items():
        if name not in actual_map:
            problems.append(f"coluna ausente: {name}")
        elif actual_map[name] != dtype:
            problems.append(f"tipo diferente em {name}: esperado {dtype}, veio {actual_map[name]}")
    for name in actual_map.keys() - expected.keys():
        problems.append(f"coluna fora do contrato: {name}")
    for key in product.chave:
        if key not in expected:
            problems.append(f"chave {key} não está entre as colunas do contrato")
    return problems
