"""Проверка запроса на независимом генераторе TPC-H без Docker."""
import csv
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]


def sql(name):
    return (ROOT / "sql" / (name + ".sql")).read_text(encoding="utf-8").strip()


def verify():
    with duckdb.connect() as db:
        db.execute("SET threads=4; SET memory_limit='2GB'")
        db.execute("INSTALL tpch; LOAD tpch; CALL dbgen(sf=1)")
        # В генераторе DuckDB у имён столбцов есть префиксы p_, ps_ и s_.
        db.execute("""
            ATTACH ':memory:' AS lake;
            CREATE SCHEMA lake.bronze;
            CREATE SCHEMA lake.silver;
            CREATE TABLE lake.bronze.part AS
                SELECT p_partkey AS partkey, p_brand AS brand, p_type AS type, p_size AS size
                FROM part;
            CREATE TABLE lake.bronze.partsupp AS
                SELECT ps_partkey AS partkey, ps_suppkey AS suppkey FROM partsupp;
            CREATE TABLE lake.bronze.supplier AS
                SELECT s_suppkey AS suppkey, s_comment AS comment FROM supplier;
        """)
        db.execute("CREATE TABLE lake.silver.offers AS " + sql("silver"))
        print("DuckDB", duckdb.__version__)
        for table in ("bronze.part", "bronze.partsupp", "bronze.supplier", "silver.offers"):
            print(table, db.execute("SELECT count(*) FROM lake." + table).fetchone()[0])
        gold = sql("gold") + " ORDER BY supplier_cnt DESC, brand, type, size"
        rows = db.execute(gold).fetchall()
        assert rows == db.execute(sql("q16").format(source="lake.bronze")).fetchall()
        assert rows == db.execute("PRAGMA tpch(16)").fetchall()
        print("Q16 SF1:", len(rows), "groups;", rows[0])
        print("Sum of distinct counts:", sum(row[3] for row in rows))
        path = ROOT / "results" / "q16.csv"
        if path.exists():
            with path.open(encoding="utf-8", newline="") as file:
                reader = csv.reader(file)
                assert next(reader) == ["brand", "type", "size", "supplier_cnt"]
                trino = [(b, t, int(s), int(n)) for b, t, s, n in reader]
            assert rows == trino, "Результаты двух генераторов TPC-H различаются"
            print("Весь CSV Trino совпал с ответом DuckDB")


if __name__ == "__main__":
    verify()
