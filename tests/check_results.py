"""Проверка сохранённых результатов без запуска контейнеров и установки пакетов."""
import csv
import hashlib
import json
from pathlib import Path
from statistics import median

OUT = Path(__file__).resolve().parents[1] / "results"


def read_csv(name):
    with (OUT / name).open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def check_gold(info):
    rows = read_csv("q16.csv")
    assert hashlib.sha256((OUT / "q16.csv").read_bytes()).hexdigest() == info["sha256"]
    assert len(rows) == info["groups"] == info["duckdb"]["matched_groups"]
    groups = set()
    order = []
    for row in rows:
        key = (row["brand"], row["type"], int(row["size"]))
        assert key[0] != "Brand#45" and not key[1].startswith("MEDIUM POLISHED")
        assert key[2] in {49, 14, 23, 45, 19, 3, 36, 9} and key not in groups
        groups.add(key)
        count = int(row["supplier_cnt"])
        assert count > 0
        order.append((-count, *key))
    assert order == sorted(order)
    print("Gold:", len(groups), "groups, checksum and ordering OK")


def check_measurements(info):
    tables = read_csv("tables.csv")
    summary = read_csv("benchmark.csv")
    queries = read_csv("queries.csv")
    assert {(s["format"], s["codec"]) for s in summary} == {
        ("PARQUET", "GZIP"), ("PARQUET", "ZSTD"), ("ORC", "GZIP"), ("ORC", "ZSTD")
    }
    assert len(summary) == 4 and len(tables) == 14 and len(queries) == 24
    assert len({x["query_id"] for x in queries + tables}) == len(queries + tables)
    for result in summary:
        schema = result["schema"]
        source = [t for t in tables if t["schema"] == schema]
        assert {t["table"]: int(t["rows"]) for t in source} == info["duckdb"]["rows"]
        assert all(t["format"] == result["format"] and t["codec"] == result["codec"]
                   for t in source)
        for field in ("data_bytes", "metadata_bytes", "write_ms"):
            assert sum(int(t[field]) for t in source) == int(result[field])
        times = {int(q["round"]): int(q["time_ms"]) for q in queries if q["schema"] == schema}
        assert set(times) == set(range(6))
        assert times.pop(0) == int(result["warmup_ms"])
        for f, column in [(min, "min_ms"), (max, "max_ms"), (median, "median_ms")]:
            assert f(times.values()) == int(result[column])
    history = info["silver"]
    assert history["before"] == history["null_after_rename"] == history["after_insert"] - 1
    assert history["before"] == history["time_travel"] == history["after_rollback"]
    assert {t["schema"]: int(t["rows"]) for t in tables if t["schema"] in ("silver", "gold")} == {
        "silver": history["before"], "gold": info["groups"]
    }
    print("Bronze: 4 configurations, 24 queries OK. Silver: rollback OK")


if __name__ == "__main__":
    checks = json.loads((OUT / "checks.json").read_text(encoding="utf-8"))
    check_gold(checks)
    check_measurements(checks)
