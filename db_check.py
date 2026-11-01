"""One-off/ops DB check: prints table list and row counts. Safe to run anywhere
the bot's environment (MYSQL_*) is present:
    python db_check.py
"""
import sys

import database as d


def main() -> None:
    tables = [list(r.values())[0] for r in d._exec("SHOW TABLES", fetch="all") or []]
    print("tables:", tables)
    for table, label in (
        ("premium_users", "premium"),
        ("known_users", "known_users"),
        ("stealer_cards", "stealer_cards"),
        ("user_proxies", "user_proxies"),
        ("plans", "plans"),
        ("redeem_keys", "redeem_keys"),
        ("charges", "charges"),
    ):
        if table not in tables:
            print(f"{label}: MISSING TABLE")
            continue
        row = d._exec(f"SELECT COUNT(*) AS c FROM {table}", fetch="one")
        print(f"{label}: {row['c'] if row else '?'}")


if __name__ == "__main__":
    sys.exit(main())
