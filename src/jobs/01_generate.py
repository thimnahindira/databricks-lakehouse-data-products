"""Gera o próximo lote de dados sintéticos na área de pouso (volume)."""

import argparse

from lakehouse.config import from_args
from lakehouse.generator import EcommerceGenerator, next_batch_number, write_batch

cfg = from_args()
parser = argparse.ArgumentParser()
parser.add_argument("--batches", type=int, default=1, help="quantos lotes gerar nesta execução")
parser.add_argument("--seed", type=int, default=42)
args, _ = parser.parse_known_args()

generator = EcommerceGenerator(seed=args.seed)
for _ in range(args.batches):
    number = next_batch_number(cfg.landing_path)
    batch = generator.generate(number)
    write_batch(batch, cfg.landing_path)
    print(f"lote {number}: {batch.counts()}")
