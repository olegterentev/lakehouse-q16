from pathlib import Path
from secrets import token_hex

Path("results").mkdir(exist_ok=True)
if not Path(".env").exists():
    with open(".env", "x", encoding="ascii") as f:
        for key in ("S3_PASSWORD", "PG_PASSWORD", "CATALOG_KEY"):
            print(f"{key}={token_hex(16)}", file=f)
    print("Ключи для этого стенда сохранены в .env")
