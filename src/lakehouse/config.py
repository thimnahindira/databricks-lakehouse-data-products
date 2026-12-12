"""Nomes de catálogo, schemas e caminhos usados por todas as etapas.

Tudo é derivado de dois parâmetros (catálogo e ambiente), para que o mesmo código
rode em dev e prod sem mudanças.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass

ENTITIES = ("customers", "sellers", "products", "orders", "order_items", "payments", "reviews")
DOMAINS = ("vendas", "logistica", "clientes")


@dataclass(frozen=True)
class Config:
    catalog: str = "workspace"
    env: str = "dev"

    def _schema(self, name: str) -> str:
        # Em dev os schemas ganham sufixo para não misturar com prod no mesmo catálogo.
        suffix = "" if self.env == "prod" else f"_{self.env}"
        return f"{self.catalog}.{name}{suffix}"

    @property
    def landing_schema(self) -> str:
        return self._schema("landing")

    @property
    def bronze(self) -> str:
        return self._schema("bronze")

    @property
    def silver(self) -> str:
        return self._schema("silver")

    @property
    def ops(self) -> str:
        return self._schema("ops")

    def gold(self, domain: str) -> str:
        if domain not in DOMAINS:
            raise ValueError(f"domínio desconhecido: {domain}")
        return self._schema(f"gold_{domain}")

    @property
    def landing_path(self) -> str:
        catalog, schema = self.landing_schema.split(".")
        return f"/Volumes/{catalog}/{schema}/raw"

    def raw_path(self, entity: str) -> str:
        return f"{self.landing_path}/{entity}"

    def checkpoint(self, layer: str, entity: str) -> str:
        return f"{self.landing_path}/_checkpoints/{layer}/{entity}"

    def schema_location(self, entity: str) -> str:
        return f"{self.landing_path}/_schemas/{entity}"


def from_args(argv: list[str] | None = None) -> Config:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--env", default="dev")
    args, _ = parser.parse_known_args(argv)
    return Config(catalog=args.catalog, env=args.env)
