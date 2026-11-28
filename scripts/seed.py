"""Seed users and synthetic items into $DATABASE_URL.  Usage: python scripts/seed.py [N_ITEMS]"""
import os
import sys

import psycopg
from psycopg.rows import dict_row

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from app.seed import seed_items, seed_users  # noqa: E402

url = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/review")
n = int(sys.argv[1]) if len(sys.argv) > 1 else 20

with psycopg.connect(url, autocommit=True, row_factory=dict_row) as conn:
    seed_users(conn)
    created = seed_items(conn, n)
    print(f"seeded users and {len(created)} new items")
