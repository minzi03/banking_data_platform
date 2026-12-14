#!/bin/bash
# =============================================================================
# Apache Superset — Initialization Script
# Banking Data Platform
# =============================================================================
set -e

echo "============================================="
echo " Superset Init — Banking Data Platform"
echo "============================================="

# ── Step 1: Initialize Superset database ────────────────────────────────────
echo "[1/5] Initializing Superset database..."
superset db upgrade

# ── Step 2: Create admin user ──────────────────────────────────────────────
echo "[2/5] Creating admin user..."
# Mật khẩu admin từ docker/.env — bản trước viết cứng một mật khẩu và bỏ qua
# SUPERSET_ADMIN_PASSWORD dù biến đó đã có. Chỉ áp khi TẠO admin lần đầu; admin
# đã có giữ mật khẩu cũ (đổi: superset fab reset-password --username admin).
: "${SUPERSET_ADMIN_PASSWORD:?đặt SUPERSET_ADMIN_PASSWORD trong docker/.env}"
superset fab create-admin \
    --username admin \
    --firstname Admin \
    --lastname User \
    --email admin@banking.local \
    --password "$SUPERSET_ADMIN_PASSWORD" || echo "Admin user already exists, skipping."

# ── Step 3: Initialize Superset (roles, permissions) ────────────────────────
echo "[3/5] Initializing roles and permissions..."
superset init

# ── Step 4: Add Trino database connection ───────────────────────────────────
echo "[4/5] Adding Trino database connection..."
python /app/docker/superset/add_trino_connection.py

# ── Step 5: Import dashboards ──────────────────────────────────────────────
echo "[5/5] Importing dashboards..."
python /app/docker/superset/import_dashboards.py

echo "============================================="
echo " Superset Init Complete!"
echo " UI: http://localhost:8088"
echo " Login: admin / SUPERSET_ADMIN_PASSWORD (docker/.env)"
echo " Dashboards: 6 dashboards, 48 charts (Executive, Customer 360, Loan, Transaction, Fraud, QR/POS)"
echo "============================================="
