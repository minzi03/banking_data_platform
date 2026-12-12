#!/usr/bin/env bash
# Validate both workflows against the same disposable Compose inputs.
set -euo pipefail
cd "$(dirname "$0")/../docker"
workdir=$(mktemp -d)
trap 'rm -rf -- "$workdir"' EXIT
cp docker-compose.yml docker-compose.ci.yml "$workdir/"
cd "$workdir"

cat > .env << 'EOF'
POSTGRES_USER=ci_user
POSTGRES_PASSWORD=ci_password
POSTGRES_DB=ci_db
MINIO_ROOT_USER=ci_minio_user
MINIO_ROOT_PASSWORD=ci_minio_password
MINIO_BUCKET=ci-bucket
ICEBERG_DB=ci_iceberg
SPARK_WORKER_MEMORY=2g
SPARK_WORKER_CORES=2
OM_MYSQL_ROOT_PASSWORD=ci_root_placeholder
OM_DB_USER=ci_om
OM_DB_PASSWORD=ci_om_placeholder
OM_DB_NAME=ci_metadata
AIRFLOW_FERNET_KEY=ci_fernet_key
AIRFLOW_SECRET_KEY=ci_secret_key
AIRFLOW_DB=ci_airflow_db
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=admin
AIRFLOW_ADMIN_EMAIL=admin@example.com
SUPERSET_SECRET_KEY=ci_superset_secret_key
SUPERSET_ADMIN_PASSWORD=ci_superset_admin
EOF

# Local Trino credentials are intentionally absent in a fresh checkout.
mkdir -p secrets/trino/env
grep -hoE 'secrets/trino/env/[A-Za-z0-9_-]+\.env' docker-compose*.yml | sort -u |
  while IFS= read -r file; do
    printf 'TRINO_PASSWORD=ci-placeholder\n' > "$file"
  done

docker compose --profile all -f docker-compose.yml config --quiet
docker compose -f docker-compose.ci.yml config --quiet
