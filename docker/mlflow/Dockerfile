FROM ghcr.io/mlflow/mlflow:v2.16.0
# Recovery runs on an internal network without access to a package mirror.
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 boto3==1.35.99
