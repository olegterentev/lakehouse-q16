-- Подставить идентификатор снимка до тестовой вставки.
SELECT count(*) FROM lake.silver.offers FOR VERSION AS OF {snapshot};
ALTER TABLE lake.silver.offers EXECUTE rollback_to_snapshot({snapshot});
