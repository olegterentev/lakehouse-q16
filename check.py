"""Независимая проверка SQL на небольшом наборе с граничными случаями."""
from pathlib import Path
import duckdb

SQL = Path(__file__).parent / "sql"

def test_q16():
    db = duckdb.connect()
    db.execute("""
        ATTACH ':memory:' AS lake;
        CREATE SCHEMA lake.bronze;
        CREATE SCHEMA lake.silver;
        CREATE TABLE lake.bronze.part(partkey int, brand varchar, type varchar, size int);
        INSERT INTO lake.bronze.part VALUES
          (1,'A','STEEL',49), (2,'A','STEEL',49), (3,'B','TIN',3),
          (4,'Brand#45','TIN',3), (5,'A','MEDIUM POLISHED TIN',3), (6,'A','TIN',1);
        CREATE TABLE lake.bronze.supplier(suppkey int, comment varchar);
        INSERT INTO lake.bronze.supplier VALUES
          (1,'ok'), (2,'Two Customer reports: Complaints'), (3,'Complaints before Customer');
        CREATE TABLE lake.bronze.partsupp(partkey int, suppkey int);
        INSERT INTO lake.bronze.partsupp VALUES
          (1,1),(2,1),(1,2),(2,3),(3,3),(4,1),(5,1),(6,3);
    """)
    direct = (SQL / "q16.sql").read_text(encoding="utf-8").format(source="lake.bronze")
    silver = (SQL / "silver.sql").read_text(encoding="utf-8")
    gold = (SQL / "gold.sql").read_text(encoding="utf-8")
    db.execute("CREATE TABLE lake.silver.offers AS " + silver)
    expected = [("A", "STEEL", 49, 2), ("B", "TIN", 3, 1)]
    assert db.execute(direct).fetchall() == expected
    assert db.execute(gold + " ORDER BY supplier_cnt DESC").fetchall() == expected
    assert db.execute("SELECT count(*) FROM lake.silver.offers").fetchone()[0] == 4
    db.close()
    print("Q16: фильтры, порядок слов, повторные поставщики и группировка проверены")

if __name__ == "__main__":
    test_q16()
