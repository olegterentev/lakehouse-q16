"""Подключение к локальному S3, каталогу Iceberg и SQL API Trino."""
import json
import os
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError

import boto3
from botocore.config import Config

ENDPOINT = "http://minio:9000"
BUCKET = "q16-data"
REGION = "us-east-1"
USER = "q16storage"
PASSWORD = os.environ["S3_PASSWORD"]
s3 = boto3.client("s3", endpoint_url=ENDPOINT, region_name=REGION,
                  aws_access_key_id=USER, aws_secret_access_key=PASSWORD,
                  config=Config(s3={"addressing_style": "path"}))


def post(path, payload):
    req = Request("http://catalog:8181/management/v1/" + path,
                  data=json.dumps(payload).encode(),
                  headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=60) as response:
            print("Lakekeeper", path, response.status)
    except HTTPError as exc:
        if exc.code != 409:
            detail = exc.read().decode().replace(PASSWORD, "***")
            raise RuntimeError(f"{path}: {exc.code} {detail[:500]}") from exc


def setup():
    if BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=BUCKET)
    post("bootstrap", {"accept-terms-of-use": True})
    post("warehouse", {
        "warehouse-name": "lab",
        "project-id": "00000000-0000-0000-0000-000000000000",
        "storage-profile": {
            "type": "s3", "bucket": BUCKET, "key-prefix": "tables",
            "endpoint": ENDPOINT, "region": REGION, "path-style-access": True,
            "flavor": "minio", "sts-enabled": False,
        },
        "storage-credential": {
            "type": "s3", "credential-type": "access-key",
            "aws-access-key-id": USER, "aws-secret-access-key": PASSWORD,
        },
    })
    for attempt in range(30):
        try:
            print("Trino", query("SELECT version()")[0][0])
            query("SHOW SCHEMAS FROM lake")
            return
        except RuntimeError:
            if attempt == 29:
                raise
            time.sleep(2)


def execute(sql):
    """Trino возвращает результат по страницам, включая финальный статус и таймер."""
    request = Request("http://trino:8080/v1/statement", data=sql.encode(),
                      headers={"X-Trino-User": "student", "X-Trino-Source": "q16",
                               "Content-Type": "text/plain; charset=utf-8"})
    rows = []
    while True:
        with urlopen(request, timeout=180) as response:
            page = json.load(response)
        if "error" in page:
            raise RuntimeError(sql + "\n" + page["error"]["message"])
        rows.extend(page.get("data") or [])
        if "nextUri" not in page:
            if page["stats"]["state"] != "FINISHED":
                raise RuntimeError(str(page["stats"]))
            return rows, page["stats"]["elapsedTimeMillis"], page["id"]
        request = page["nextUri"]


def query(sql):
    return execute(sql)[0]
