"""Вариант 4. Загрузка TPC-H, измерения, витрина Q16 и проверка снимков."""
import csv
import hashlib
import json
import statistics
import tempfile
from pathlib import Path
from urllib.parse import urlparse

import duckdb

from check import test_q16
from storage import BUCKET, execute, query, s3, setup

OUT = Path("results")
COLUMNS = {"part": "partkey, brand, type, size", "partsupp": "partkey, suppkey",
           "supplier": "suppkey, comment"}
CONFIGS = [
    ("bronze_pg", "PARQUET", "GZIP"),
    ("bronze_oz", "ORC", "ZSTD"),
    ("bronze_og", "ORC", "GZIP"),
    ("bronze", "PARQUET", "ZSTD"),
]
ORDER = " ORDER BY supplier_cnt DESC, brand, type, size"


def sql(name):
    return Path("sql", name + ".sql").read_text(encoding="utf-8").strip()


def save(name, records):
    with (OUT / name).open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=records[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)


def equivalent(rows, expected, label):
    if rows != expected:
        raise ValueError(f"{label}: Q16 отличается от эталона ({len(rows)} строк)")


def active_files(schema, table):
    return query(f'SELECT file_path, file_size_in_bytes FROM lake.{schema}."{table}$files"')


def create_table(schema, table, fmt, codec, select):
    name = f"lake.{schema}.{table}"
    statement = f"CREATE TABLE {name} WITH (format='{fmt}', compression_codec='{codec}') AS\n"
    _, elapsed, query_id = execute(statement + select)
    return dict(schema=schema, table=table, format=fmt, codec=codec,
                write_ms=elapsed, query_id=query_id)


def describe(record):
    schema, table = record["schema"], record["table"]
    name = f"lake.{schema}.{table}"
    rows = query(f"SELECT count(*) FROM {name}")[0][0]
    files = active_files(schema, table)
    total = sum(size for _, size in files)
    # Отдельно учитываем служебные файлы в каталоге этой таблицы.
    root = urlparse(files[0][0]).path.lstrip("/").rsplit("/data/", 1)[0]
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=root + "/metadata/")
    meta = sum(item["Size"] for page in pages for item in page.get("Contents", []))
    print(name, rows, "rows,", total, "bytes")
    return dict(**record, rows=rows, files=len(files), data_bytes=total, metadata_bytes=meta)


def load_bronze():
    # Повторный запуск в занятой схеме прервётся до создания или удаления таблиц.
    for schema, _, _ in CONFIGS:
        query(f"CREATE SCHEMA lake.{schema}")
    writes = []
    for cycle in range(len(CONFIGS) + 1):
        offset = cycle % len(CONFIGS)
        current = []
        for position, (schema, fmt, codec) in enumerate(CONFIGS[offset:] + CONFIGS[:offset], 1):
            batch = [create_table(schema, table, fmt, codec, f"SELECT {cols} FROM tpch.sf1.{table}")
                     for table, cols in COLUMNS.items()]
            writes.extend(dict(round=cycle, position=position, **r) for r in batch)
            current.extend(batch)
            print("CTAS", cycle, schema, sum(r["write_ms"] for r in batch), "ms")
        if cycle < len(CONFIGS):
            # Удаляем только созданные в этом круге временные копии. Время очистки не измеряем.
            for record in current:
                query(f"DROP TABLE lake.{record['schema']}.{record['table']}")
    save("writes.csv", writes)
    return [describe(record) for record in current], writes


def benchmark(expected, tables, writes):
    samples = []
    # Циклический сдвиг меняет порядок обхода. Нулевой круг — прогрев.
    for i in range(6):
        offset = i % len(CONFIGS)
        for schema, fmt, codec in CONFIGS[offset:] + CONFIGS[:offset]:
            statement = sql("q16").format(source="lake." + schema)
            rows, ms, query_id = execute(statement)
            equivalent(rows, expected, schema)
            samples.append(dict(schema=schema, round=i, time_ms=ms, query_id=query_id))
            print("Q16", schema, i, ms, "ms")
    save("queries.csv", samples)
    summary = []
    for schema, fmt, codec in CONFIGS:
        items = [t for t in tables if t["schema"] == schema]
        times = [s["time_ms"] for s in samples if s["schema"] == schema]
        totals = [sum(w["write_ms"] for w in writes if w["schema"] == schema and w["round"] == i)
                  for i in range(len(CONFIGS) + 1)]
        data_bytes = sum(t["data_bytes"] for t in items)
        meta_bytes = sum(t["metadata_bytes"] for t in items)
        summary.append(dict(schema=schema, format=fmt, codec=codec,
                            data_bytes=data_bytes, metadata_bytes=meta_bytes,
                            metadata_pct=round(100 * meta_bytes / data_bytes, 2),
                            write_warmup_ms=totals[0], write_median_ms=statistics.median(totals[1:]),
                            write_min_ms=min(totals[1:]), write_max_ms=max(totals[1:]),
                            warmup_ms=times[0], median_ms=statistics.median(times[1:]),
                            min_ms=min(times[1:]), max_ms=max(times[1:])))
    save("benchmark.csv", summary)
    for result in summary:
        print(result)


def duckdb_check(expected):
    # Берём пути именно из текущего снимка: в бакете могут остаться старые файлы.
    counts = {}
    with tempfile.TemporaryDirectory() as tmp, duckdb.connect() as db:
        for table in COLUMNS:
            files = []
            for i, (url, size) in enumerate(active_files("bronze", table)):
                path = urlparse(url)
                assert path.netloc == BUCKET
                dest = Path(tmp, f"{table}-{i}.parquet")
                s3.download_file(BUCKET, path.path.lstrip("/"), str(dest))
                assert dest.stat().st_size == size
                files.append(str(dest))
            db.read_parquet(files).create_view(table)
            counts[table] = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        output = [f"DuckDB {duckdb.__version__} | MinIO -> Bronze"]
        output.extend(f"SELECT count(*) FROM {table};  {rows}" for table, rows in counts.items())
        result = db.execute(sql("q16").format(source="main")).fetchall()
        equivalent([list(row) for row in result], expected, "DuckDB")
        output.append(f"Q16: {len(result)} groups matched Trino")
        output.append(f"First row: {result[0]}")
        transcript = "\n".join(output)
        print(transcript)
        (OUT / "duckdb.txt").write_text(transcript + "\n", encoding="utf-8")
    return dict(version=duckdb.__version__, rows=counts, matched_groups=len(result))


def history_check():
    name = "lake.silver.offers"
    before = query(f"SELECT count(*) FROM {name}")[0][0]
    query(f"ALTER TABLE {name} ADD COLUMN import_date date")
    query(f"ALTER TABLE {name} RENAME COLUMN import_date TO batch_date")
    missing = query(f"SELECT count(*) FROM {name} WHERE batch_date IS NULL")[0][0]
    assert missing == before
    query(f"ALTER TABLE {name} DROP COLUMN batch_date")
    snapshot = query('SELECT snapshot_id FROM lake.silver."offers$snapshots" '
                     'ORDER BY committed_at DESC LIMIT 1')[0][0]
    query(f"INSERT INTO {name} (partkey, suppkey, brand, type, size) "
          "VALUES (-1, -1, 'TEST', 'TEST', 3)")
    changed = query(f"SELECT count(*) FROM {name}")[0][0]
    read, rollback = sql("restore").format(snapshot=snapshot).strip(";").split(";")
    old = query(read)[0][0]
    query(rollback)
    after = query(f"SELECT count(*) FROM {name}")[0][0]
    assert before == old == after == changed - 1
    assert query(f"SELECT count(*) FROM {name} WHERE partkey = -1")[0][0] == 0
    return dict(snapshot=str(snapshot), before=before, null_after_rename=missing,
                after_insert=changed, time_travel=old, after_rollback=after)


def main():
    test_q16()
    setup()
    OUT.mkdir(exist_ok=True)
    reference = query(sql("q16").format(source="tpch.sf1"))
    if not reference:
        raise ValueError("Пустой ответ TPC-H")
    print("TPC-H SF1:", len(reference), "groups", reference[:3])
    tables, writes = load_bronze()
    benchmark(reference, tables, writes)
    for schema, table in [("silver", "offers"), ("gold", "q16")]:
        query(f"CREATE SCHEMA lake.{schema}")
        tables.append(describe(create_table(schema, table, "PARQUET", "ZSTD", sql(schema))))
    save("tables.csv", tables)
    gold = query("SELECT * FROM lake.gold.q16" + ORDER)
    equivalent(gold, reference, "Gold")
    with (OUT / "q16.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(["brand", "type", "size", "supplier_cnt"])
        writer.writerows(gold)
    checks = dict(trino=query("SELECT version()")[0][0], scale="sf1", groups=len(gold),
                  sha256=hashlib.sha256((OUT / "q16.csv").read_bytes()).hexdigest(),
                  duckdb=duckdb_check(reference), silver=history_check())
    equivalent(query(sql("gold") + ORDER), reference, "После восстановления")
    print(checks)
    (OUT / "checks.json").write_text(json.dumps(checks, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
