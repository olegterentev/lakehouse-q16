SELECT brand, type, size, count(DISTINCT suppkey) AS supplier_cnt
FROM lake.silver.offers
GROUP BY brand, type, size
