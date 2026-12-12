"""Gerador de dados sintéticos de e-commerce, inspirado no modelo de dados da Olist.

Cada execução gera um "lote" (batch) de arquivos JSON por entidade, simulando o que
um sistema de origem despejaria na área de pouso a cada dia:

* o lote 0 traz os cadastros completos (clientes, vendedores, produtos);
* todo lote traz pedidos novos, com itens, pagamentos e avaliações;
* a partir do lote 1, também chegam atualizações de status de pedidos do lote
  anterior (aprovado -> enviado -> entregue), o que obriga a camada prata a fazer
  MERGE em vez de só acrescentar linhas;
* uma pequena fração de registros vem com defeito de propósito (chave nula, preço
  negativo, nota fora da escala, entrega antes da compra, duplicatas), para
  exercitar as regras de qualidade.

O gerador é determinístico: o mesmo `seed` e o mesmo número de lote produzem
sempre os mesmos dados. Isso deixa os testes estáveis e permite regenerar o lote
anterior para criar as atualizações sem precisar ler nada do lakehouse.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
from dataclasses import dataclass
from datetime import datetime, timedelta

START_DATE = datetime(2026, 1, 1)

STATES = {
    "SP": ("São Paulo", 42),
    "RJ": ("Rio de Janeiro", 13),
    "MG": ("Belo Horizonte", 12),
    "RS": ("Porto Alegre", 6),
    "PR": ("Curitiba", 5),
    "SC": ("Florianópolis", 4),
    "BA": ("Salvador", 4),
    "DF": ("Brasília", 2),
    "GO": ("Goiânia", 2),
    "PE": ("Recife", 2),
    "CE": ("Fortaleza", 2),
    "PA": ("Belém", 1),
    "AM": ("Manaus", 1),
    "ES": ("Vitória", 2),
    "MA": ("São Luís", 1),
}

CATEGORIES = {
    "cama_mesa_banho": (25, 180),
    "beleza_saude": (20, 250),
    "esporte_lazer": (30, 400),
    "informatica_acessorios": (40, 900),
    "moveis_decoracao": (50, 1200),
    "utilidades_domesticas": (15, 300),
    "relogios_presentes": (60, 1500),
    "telefonia": (30, 2500),
    "automotivo": (25, 600),
    "brinquedos": (20, 350),
}

PAYMENT_TYPES = (("credit_card", 74), ("boleto", 19), ("voucher", 4), ("debit_card", 3))

# Distância "logística" relativa ao Sudeste: estados mais longe demoram mais.
DELIVERY_DAYS = {
    "SP": 5,
    "RJ": 7,
    "MG": 7,
    "PR": 8,
    "SC": 9,
    "RS": 10,
    "ES": 9,
    "DF": 10,
    "GO": 10,
    "BA": 13,
    "PE": 15,
    "CE": 16,
    "PA": 18,
    "MA": 17,
    "AM": 20,
}

N_CUSTOMERS_INITIAL = 1500
N_NEW_CUSTOMERS_PER_BATCH = 40
N_SELLERS = 150
N_PRODUCTS = 600
TS_FORMAT = "%Y-%m-%d %H:%M:%S"


def stable_id(kind: str, index: int) -> str:
    """Identificador estável em formato de hash, como os da base da Olist."""
    return hashlib.md5(f"{kind}-{index}".encode()).hexdigest()


def _weighted(rng: random.Random, options: dict | tuple) -> str:
    if isinstance(options, dict):
        keys = list(options)
        weights = [v[1] if isinstance(v, tuple) else v for v in options.values()]
    else:
        keys = [o[0] for o in options]
        weights = [o[1] for o in options]
    return rng.choices(keys, weights=weights, k=1)[0]


def _fmt(ts: datetime | None) -> str | None:
    return ts.strftime(TS_FORMAT) if ts else None


@dataclass
class Batch:
    number: int
    records: dict[str, list[dict]]

    def counts(self) -> dict[str, int]:
        return {entity: len(rows) for entity, rows in self.records.items()}


class EcommerceGenerator:
    def __init__(self, seed: int = 42, orders_per_batch: int = 800, defect_rate: float = 0.02):
        self.seed = seed
        self.orders_per_batch = orders_per_batch
        self.defect_rate = defect_rate

    # ---------------------------------------------------------------- cadastros
    def _customer(self, index: int) -> dict:
        rng = random.Random(f"{self.seed}-customer-{index}")
        state = _weighted(rng, STATES)
        return {
            "customer_id": stable_id("customer", index),
            "customer_unique_id": stable_id("person", index),
            "customer_zip_code_prefix": f"{rng.randint(1000, 99999):05d}",
            "customer_city": STATES[state][0],
            "customer_state": state,
        }

    def _seller(self, index: int) -> dict:
        rng = random.Random(f"{self.seed}-seller-{index}")
        # Vendedores concentrados no Sul e Sudeste, como na base real.
        state = rng.choices(["SP", "MG", "PR", "RJ", "SC", "RS"], [60, 10, 10, 8, 7, 5])[0]
        return {
            "seller_id": stable_id("seller", index),
            "seller_zip_code_prefix": f"{rng.randint(1000, 99999):05d}",
            "seller_city": STATES[state][0],
            "seller_state": state,
        }

    def _product(self, index: int) -> dict:
        rng = random.Random(f"{self.seed}-product-{index}")
        category = rng.choice(list(CATEGORIES))
        low, high = CATEGORIES[category]
        return {
            "product_id": stable_id("product", index),
            "product_category_name": category,
            "product_weight_g": rng.randint(100, 15000),
            "list_price": round(rng.uniform(low, high), 2),
        }

    def _customers_available(self, batch: int) -> int:
        return N_CUSTOMERS_INITIAL + batch * N_NEW_CUSTOMERS_PER_BATCH

    # ------------------------------------------------------------------ pedidos
    def _orders_for(self, batch: int) -> tuple[list[dict], list[dict], list[dict], list[dict]]:
        """Pedidos do lote no estado em que chegam no próprio dia do lote."""
        rng = random.Random(f"{self.seed}-orders-{batch}")
        day = START_DATE + timedelta(days=batch)
        n_customers = self._customers_available(batch)
        orders, items, payments, reviews = [], [], [], []

        for i in range(self.orders_per_batch):
            order_id = stable_id(f"order-{batch}", i)
            customer_index = rng.randrange(n_customers)
            customer = self._customer(customer_index)
            purchase = day + timedelta(seconds=rng.randint(0, 86399))
            approved = purchase + timedelta(minutes=rng.randint(5, 600))
            estimated = purchase + timedelta(days=DELIVERY_DAYS[customer["customer_state"]] + 7)

            status = rng.choices(["approved", "shipped", "delivered", "canceled"], [30, 40, 27, 3])[
                0
            ]
            carrier = (
                approved + timedelta(days=rng.uniform(0.5, 3))
                if status in ("shipped", "delivered")
                else None
            )
            delivered = None
            if status == "delivered":
                delivered = self._delivery_date(rng, carrier, customer["customer_state"])

            order = {
                "order_id": order_id,
                "customer_id": customer["customer_id"],
                "order_status": status,
                "order_purchase_timestamp": _fmt(purchase),
                "order_approved_at": _fmt(approved),
                "order_delivered_carrier_date": _fmt(carrier),
                "order_delivered_customer_date": _fmt(delivered),
                "order_estimated_delivery_date": _fmt(estimated),
                "updated_at": _fmt(max(t for t in (approved, carrier, delivered) if t)),
            }
            orders.append(order)

            total = 0.0
            for item_seq in range(1, rng.choices([1, 2, 3], [80, 15, 5])[0] + 1):
                product = self._product(rng.randrange(N_PRODUCTS))
                price = round(product["list_price"] * rng.uniform(0.9, 1.1), 2)
                freight = round(rng.uniform(8, 60), 2)
                total += price + freight
                items.append(
                    {
                        "order_id": order_id,
                        "order_item_id": item_seq,
                        "product_id": product["product_id"],
                        "seller_id": stable_id("seller", rng.randrange(N_SELLERS)),
                        "price": price,
                        "freight_value": freight,
                    }
                )

            payment_type = _weighted(rng, PAYMENT_TYPES)
            payments.append(
                {
                    "order_id": order_id,
                    "payment_sequential": 1,
                    "payment_type": payment_type,
                    "payment_installments": rng.randint(1, 10)
                    if payment_type == "credit_card"
                    else 1,
                    "payment_value": round(total, 2),
                }
            )

            if delivered:
                reviews.append(self._review(rng, order_id, delivered, estimated))

        return orders, items, payments, reviews

    @staticmethod
    def _delivery_date(rng: random.Random, carrier: datetime, state: str) -> datetime:
        # ~10% dos pedidos atrasam além do prazo estimado.
        base = DELIVERY_DAYS[state]
        days = base * rng.uniform(1.6, 2.5) if rng.random() < 0.10 else base * rng.uniform(0.5, 1.2)
        return carrier + timedelta(days=days)

    @staticmethod
    def _review(
        rng: random.Random, order_id: str, delivered: datetime, estimated: datetime
    ) -> dict:
        late = delivered > estimated
        score = rng.choices([1, 2, 3, 4, 5], [35, 15, 20, 15, 15] if late else [4, 3, 8, 20, 65])[0]
        return {
            "review_id": stable_id("review", int(hashlib.md5(order_id.encode()).hexdigest(), 16)),
            "order_id": order_id,
            "review_score": score,
            "review_creation_date": _fmt(delivered + timedelta(days=1)),
        }

    def _progress(self, batch: int) -> tuple[list[dict], list[dict]]:
        """Atualizações de status dos pedidos do lote anterior que ainda não terminaram."""
        if batch == 0:
            return [], []
        rng = random.Random(f"{self.seed}-progress-{batch}")
        previous, _, _, _ = self._orders_for(batch - 1)
        updates, reviews = [], []
        for order in previous:
            if order["order_status"] not in ("approved", "shipped") or order["customer_id"] is None:
                continue
            updated = dict(order)
            approved = datetime.strptime(order["order_approved_at"], TS_FORMAT)
            estimated = datetime.strptime(order["order_estimated_delivery_date"], TS_FORMAT)
            if order["order_status"] == "approved":
                carrier = approved + timedelta(days=rng.uniform(0.5, 3))
                updated["order_status"] = "shipped"
                updated["order_delivered_carrier_date"] = _fmt(carrier)
                updated["updated_at"] = _fmt(carrier)
            else:
                carrier = datetime.strptime(order["order_delivered_carrier_date"], TS_FORMAT)
                state = self._state_of(order["customer_id"], batch)
                delivered = self._delivery_date(rng, carrier, state)
                updated["order_status"] = "delivered"
                updated["order_delivered_customer_date"] = _fmt(delivered)
                updated["updated_at"] = _fmt(delivered)
                reviews.append(self._review(rng, order["order_id"], delivered, estimated))
            updates.append(updated)
        return updates, reviews

    def _state_of(self, customer_id: str, batch: int) -> str:
        for index in range(self._customers_available(batch)):
            if stable_id("customer", index) == customer_id:
                return self._customer(index)["customer_state"]
        return "SP"

    # ---------------------------------------------------------------- defeitos
    def _inject_defects(self, batch: int, records: dict[str, list[dict]]) -> None:
        rng = random.Random(f"{self.seed}-defects-{batch}")

        def pick(rows: list[dict]) -> list[dict]:
            k = int(len(rows) * self.defect_rate)
            return rng.sample(rows, k) if rows and k else []

        for row in pick(records["orders"]):
            defect = rng.choice(["null_customer", "delivered_before_purchase"])
            if defect == "null_customer":
                row["customer_id"] = None
            else:
                purchase = datetime.strptime(row["order_purchase_timestamp"], TS_FORMAT)
                row["order_status"] = "delivered"
                row["order_delivered_customer_date"] = _fmt(purchase - timedelta(days=2))
        for row in pick(records["order_items"]):
            row["price"] = -abs(row["price"])
        for row in pick(records["reviews"]):
            row["review_score"] = rng.choice([0, 6, 7])
        # Duplicatas exatas: acontecem quando a origem reenvia um arquivo parcial.
        for entity in ("orders", "payments"):
            records[entity].extend(dict(r) for r in pick(records[entity]))

    # -------------------------------------------------------------------- lote
    def generate(self, batch: int) -> Batch:
        if batch < 0:
            raise ValueError("o número do lote não pode ser negativo")
        orders, items, payments, reviews = self._orders_for(batch)
        updates, late_reviews = self._progress(batch)

        if batch == 0:
            customers = [self._customer(i) for i in range(N_CUSTOMERS_INITIAL)]
            sellers = [self._seller(i) for i in range(N_SELLERS)]
            products = [self._product(i) for i in range(N_PRODUCTS)]
        else:
            first = self._customers_available(batch - 1)
            customers = [self._customer(i) for i in range(first, self._customers_available(batch))]
            sellers, products = [], []

        records = {
            "customers": customers,
            "sellers": sellers,
            "products": products,
            "orders": orders + updates,
            "order_items": items,
            "payments": payments,
            "reviews": reviews + late_reviews,
        }
        self._inject_defects(batch, records)
        return Batch(number=batch, records=records)


def write_batch(batch: Batch, base_path: str) -> dict[str, str]:
    """Grava um arquivo JSON Lines por entidade e devolve os caminhos gravados."""
    written = {}
    for entity, rows in batch.records.items():
        if not rows:
            continue
        folder = os.path.join(base_path, entity)
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, f"batch_{batch.number:04d}.json")
        with open(path, "w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        written[entity] = path
    return written


def next_batch_number(base_path: str) -> int:
    """Descobre o próximo lote olhando quantos arquivos de pedidos já existem."""
    folder = os.path.join(base_path, "orders")
    if not os.path.isdir(folder):
        return 0
    numbers = [
        int(name[6:10])
        for name in os.listdir(folder)
        if name.startswith("batch_") and name.endswith(".json")
    ]
    return max(numbers) + 1 if numbers else 0
