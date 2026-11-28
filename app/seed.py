"""Seeded test identities and synthetic photo fixtures."""

USERS = [
    # id, name, can_work, can_review
    ("w1", "Worker One", True, False),
    ("w2", "Worker Two", True, False),
    ("w3", "Worker Three", True, False),
    ("r1", "Reviewer One", False, True),
    ("r2", "Reviewer Two", False, True),
    ("both1", "Worker/Reviewer", True, True),
]


def seed_users(conn) -> None:
    with conn.transaction():
        for user in USERS:
            conn.execute(
                """INSERT INTO users (id, name, can_work, can_review) VALUES (%s, %s, %s, %s)
                   ON CONFLICT (id) DO NOTHING""",
                user,
            )


def seed_items(conn, n: int, prefix: str = "photos/shelf") -> list[int]:
    with conn.transaction():
        rows = conn.execute(
            """INSERT INTO items (photo_ref)
               SELECT %s || '-' || lpad(g::text, 4, '0') || '.jpg' FROM generate_series(1, %s) g
               ON CONFLICT (photo_ref) DO NOTHING
               RETURNING id""",
            (prefix, n),
        ).fetchall()
    return [r["id"] for r in rows]
