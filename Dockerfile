FROM python:3.12-slim
WORKDIR /lab
RUN pip install --no-cache-dir duckdb==1.4.4 boto3==1.42.40
COPY *.py ./
COPY sql/ ./sql/
CMD ["python", "-u", "run.py"]
