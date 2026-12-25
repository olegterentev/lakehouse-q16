-- Одна строка соответствует паре «деталь — поставщик».
SELECT p.partkey, ps.suppkey, trim(p.brand) AS brand, trim(p.type) AS type, p.size
FROM lake.bronze.part p
JOIN lake.bronze.partsupp ps ON ps.partkey = p.partkey
JOIN lake.bronze.supplier s ON s.suppkey = ps.suppkey
WHERE p.brand <> 'Brand#45'
  AND p.type NOT LIKE 'MEDIUM POLISHED%'
  AND p.size IN (49, 14, 23, 45, 19, 3, 36, 9)
  AND s.comment NOT LIKE '%Customer%Complaints%'
