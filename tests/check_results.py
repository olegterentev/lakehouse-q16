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
    writes = read_csv("writes.csv")
    assert {(s["format"], s["codec"]) for s in summary} == {
        ("PARQUET", "GZIP"), ("PARQUET", "ZSTD"), ("ORC", "GZIP"), ("ORC", "ZSTD")
    }
    assert len(summary) == 4 and len(tables) == 14 and len(queries) == 24
    assert len(writes) == 60
    unique = writes + queries + [t for t in tables if t["schema"] in ("silver", "gold")]
    assert len({x["query_id"] for x in unique}) == len(unique)
    assert len({s["schema"] for s in summary}) == 4
    for i in range(5):
        order = {(r["position"], r["schema"]) for r in writes if int(r["round"]) == i}
        assert len(order) == 4 and {int(p) for p, _ in order} == {1, 2, 3, 4}
    for result in summary:
        schema = result["schema"]
        source = [t for t in tables if t["schema"] == schema]
        assert {t["table"]: int(t["rows"]) for t in source} == info["duckdb"]["rows"]
        assert all(t["format"] == result["format"] and t["codec"] == result["codec"]
                   for t in source)
        for field in ("data_bytes", "metadata_bytes"):
            assert sum(int(t[field]) for t in source) == int(result[field])
        pct = round(100 * int(result["metadata_bytes"]) / int(result["data_bytes"]), 2)
        assert pct == float(result["metadata_pct"])
        totals = []
        positions = []
        for i in range(5):
            batch = [w for w in writes if w["schema"] == schema and int(w["round"]) == i]
            assert len(batch) == 3 and {w["table"] for w in batch} == set(info["duckdb"]["rows"])
            assert all(w["format"] == result["format"] and w["codec"] == result["codec"]
                       and w["position"] == batch[0]["position"] for w in batch)
            totals.append(sum(int(w["write_ms"]) for w in batch))
            if i:
                positions.append(int(batch[0]["position"]))
        assert sorted(positions) == [1, 2, 3, 4]
        assert {(r["query_id"], r["write_ms"]) for r in batch} == {
            (t["query_id"], t["write_ms"]) for t in source}
        assert totals[0] == int(result["write_warmup_ms"])
        for f, column in [(min, "write_min_ms"), (max, "write_max_ms"), (median, "write_median_ms")]:
            assert f(totals[1:]) == float(result[column])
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
    print("Bronze: 4 configurations, 60 writes, 24 queries OK. Silver: rollback OK")
    for item in sorted(summary, key=lambda x: float(x["metadata_pct"])):
        print(item["format"], item["codec"], "metadata / data:", item["metadata_pct"], "%")


if __name__ == "__main__":
    checks = json.loads((OUT / "checks.json").read_text(encoding="utf-8"))
    check_gold(checks)
    check_measurements(checks)
