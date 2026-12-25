"""Локальный Iceberg на диске. Генератор и SQL работают без Docker и WSL."""
import csv
import json
import platform
from pathlib import Path
from tempfile import mkdtemp

import duckdb
import pyiceberg
from pyiceberg.catalog.sql import SqlCatalog

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "sql"
INPUTS = {
    "part": "p_partkey AS partkey, p_brand AS brand, p_type AS type, p_size AS size",
    "partsupp": "ps_partkey AS partkey, ps_suppkey AS suppkey",
    "supplier": "s_suppkey AS suppkey, s_comment AS comment",
}


def open_catalog(folder):
    return SqlCatalog("lake", uri="sqlite:///" + (folder / "catalog.db").as_posix(),
                      warehouse=(folder / "warehouse").as_posix())


def store(catalog, db, name, statement):
    data = db.sql(statement).to_arrow_table()
    table = catalog.create_table(name, schema=data.schema,
                                 properties={"write.parquet.compression-codec": "zstd"})
    table.append(data)
    # Каждый следующий слой получает данные, перечитанные по снимку с диска.
    persisted = catalog.load_table(name)
    snapshot = persisted.current_snapshot()
    records = persisted.scan(snapshot_id=snapshot.snapshot_id).to_arrow()
    assert data.num_rows == records.num_rows
    db.register("layer_input", records)
    db.execute(f"CREATE TABLE lake.{name} AS SELECT * FROM layer_input")
    db.unregister("layer_input")
    files = list(persisted.scan().plan_files())
    size = sum(task.file.file_size_in_bytes for task in files)
    print(name, records.num_rows, "rows,", size, "bytes, snapshot", snapshot.snapshot_id)
    return dict(rows=records.num_rows, files=len(files), data_bytes=size,
                snapshot=str(snapshot.snapshot_id))


def build():
    work = ROOT / "work"
    work.mkdir(exist_ok=True)
    folder = Path(mkdtemp(prefix="sf1-", dir=work))
    print("Каталог:", folder.relative_to(ROOT))
    catalog = open_catalog(folder)
    tables = {}
    with duckdb.connect() as db:
        db.execute("SET threads=4; SET memory_limit='2GB'")
        db.execute("INSTALL tpch; LOAD tpch; CALL dbgen(sf=1)")
        db.execute("ATTACH ':memory:' AS lake")
        for schema in ("bronze", "silver", "gold"):
            catalog.create_namespace(schema)
            db.execute(f"CREATE SCHEMA lake.{schema}")
        for table, columns in INPUTS.items():
            name = "bronze." + table
            tables[name] = store(catalog, db, name, f"SELECT {columns} FROM {table}")
        for layer, name in [("silver", "silver.offers"), ("gold", "gold.q16")]:
            statement = (SQL / (layer + ".sql")).read_text(encoding="utf-8")
            tables[name] = store(catalog, db, name, statement)
        reference = db.execute("PRAGMA tpch(16)").fetchall()

    # Открываем каталог заново, без исходной базы DuckDB в памяти.
    saved = open_catalog(folder).load_table("gold.q16").scan().to_arrow()
    with duckdb.connect() as db:
        db.register("q16", saved)
        result = db.execute("SELECT * FROM q16 ORDER BY supplier_cnt DESC, brand, type, size").fetchall()
    with (ROOT / "results/q16.csv").open(encoding="utf-8", newline="") as src:
        reader = csv.reader(src)
        next(reader)
        trino = [(b, t, int(s), int(n)) for b, t, s, n in reader]
    if not result or result != reference or result != trino:
        raise ValueError("Расхождение между Iceberg, эталонным Q16 и CSV Trino")
    print("Iceberg = DuckDB TPC-H Q16 = Trino:", len(result), "groups")
    info = dict(os=platform.system(), python=platform.python_version(), duckdb=duckdb.__version__,
                pyiceberg=pyiceberg.__version__, catalog="SQLite", scale="sf1", tables=tables,
                matched_groups=len(result))
    (ROOT / "results/local.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    build()
