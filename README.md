# Практическая работа №1 · TPC-H Q16

Вариант 4. Сколько поставщиков предлагают детали одного бренда, типа и размера, если убрать поставщиков с жалобами?

**[Отчёт](отчет.md)** · [Итоговая витрина](results/q16.csv) · [Замеры](results/benchmark.csv) · [Протокол запуска](https://github.com/olegterentev/lakehouse-q16/actions/runs/51775141798)

На масштабе SF1 получилось 18 314 групп. На первом месте — **Brand#41, MEDIUM BRUSHED TIN, размер 3 — 28 поставщиков**. Данные брались из коннектора TPC-H в Trino.

## Как устроен расчёт

1. **Bronze.** [Загрузчик](run.py) сохраняет нужные колонки `part`, `partsupp` и `supplier` в Iceberg. Для эксперимента создаёт четыре копии одних данных в разных форматах.
2. **Silver.** [SQL](sql/silver.sql) связывает детали и поставщиков, применяет фильтры по жалобам и свойствам деталей.
3. **Gold.** [SQL](sql/gold.sql) считает поставщиков без повторов. Результат сравнивается построчно с [исходным Q16](sql/q16.sql), затем проверяется ещё раз после восстановления Silver из снимка.

## Проверка готовых результатов

Достаточно Python 3.10 или новее. Из корня репозитория:

```sh
python tests/check_results.py
```

Команда проверит порядок и уникальность групп, контрольную сумму CSV, сводку по 60 операциям записи Bronze и 24 запускам Q16 и числа до и после отката. Для независимого пересчёта на DuckDB без Docker в отдельном виртуальном окружении:

```sh
python -m pip install duckdb==2.0.1
python check.py
python tests/verify_sf1.py
```

Первому запуску нужен интернет для расширения `tpch`. [check.py](check.py) проверяет граничные случаи на шести деталях. [verify_sf1.py](tests/verify_sf1.py) генерирует весь SF1 и сверяет данные с эталонным запросом DuckDB и CSV из репозитория.

## Локальный Lakehouse без Docker

Для запуска в Windows я использовал Python 3.13 в отдельном виртуальном окружении. Из папки проекта в PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r local/requirements.txt
.\.venv\Scripts\python.exe local/build.py
```

[Скрипт](local/build.py) создаёт каталог Iceberg в SQLite и пять таблиц на диске в новой папке `work/sf1-…`. DuckDB генерирует TPC-H, затем читает данные каждого слоя через PyIceberg. После закрытия базы в памяти скрипт повторно открывает Gold с диска и сравнивает его с эталонным Q16 и [CSV Trino](results/q16.csv). [Протокол](results/local.json) содержит номера снимков, объёмы и число строк. Файлы таблиц остаются локально. Этот запуск не изменяет замеры Trino.

## Запуск Docker-стенда с Trino

Понадобятся Python 3, Docker с Compose v2 или новее и доступ к сети для загрузки образов и первой сборки MinIO. В Windows нужно запустить Docker Desktop в режиме Linux-контейнеров. Все команды выполняются в каталоге, где лежит [compose.yaml](compose.yaml).

```sh
python prepare.py
docker compose config --quiet
docker compose build
docker compose run --rm lab
docker compose ps -a
```

Контейнер `lab` запускает [эксперимент](run.py) и записывает новый набор файлов в `results/`. Чтобы сохранить исходные замеры без изменений, запускай эксперимент в отдельной копии проекта. Интерфейс Trino доступен на [localhost:18080](http://localhost:18080). После эксперимента можно проверить строки в интерактивной консоли:

```sh
docker compose exec trino trino --catalog lake --schema gold
```

```sql
SELECT * FROM q16 ORDER BY supplier_cnt DESC, brand, type, size LIMIT 10;
```

Для остановки используй `docker compose stop`. Для продолжения работы с созданными таблицами запусти `docker compose start db minio catalog trino`. Файл `.env` с локальными ключами должен оставаться рядом с `compose.yaml`. Он исключён из Git.

Эксперимент создаёт новые схемы и не перезаписывает существующие таблицы. Для повторного прогона останови предыдущий стенд и запусти новый с отдельным именем проекта. Сначала выполни `docker compose -p q16repeat build`, затем `docker compose -p q16repeat run --rm lab`. При переключении между стендами указывай соответствующее имя и для команд управления.
