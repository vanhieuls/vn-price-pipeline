#!/bin/bash
# =============================================================================
# Tạo user + database trên Postgres của dự án:
#   - warehouse : kho dữ liệu (raw, staging, marts), owner = $WAREHOUSE_DB_USER
#   - metabase  : database nội bộ của Metabase (dashboard, câu hỏi)
#
# Chạy bởi service `warehouse-db-init` mỗi lần `docker compose up`, nên phải
# IDEMPOTENT: chạy lại nhiều lần không lỗi, không mất dữ liệu.
# (Không dùng /docker-entrypoint-initdb.d vì thư mục đó chỉ chạy khi volume
#  còn trống: đổi mật khẩu trong .env về sau sẽ không có tác dụng.)
#
# `\gexec` chạy câu lệnh do SELECT sinh ra; WHERE NOT EXISTS => chỉ tạo khi chưa có.
# =============================================================================
set -euo pipefail

psql -v ON_ERROR_STOP=1 \
     -v dw_user="$WAREHOUSE_DB_USER" \
     -v dw_pw="$WAREHOUSE_DB_PASSWORD" \
     -v metabase_pw="$METABASE_DB_PASSWORD" \
<<-'EOSQL'
    SELECT format('CREATE ROLE %I LOGIN', :'dw_user')
    WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'dw_user') \gexec
    ALTER ROLE :"dw_user" WITH LOGIN PASSWORD :'dw_pw';
    SELECT format('CREATE DATABASE warehouse OWNER %I', :'dw_user')
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'warehouse') \gexec

    SELECT 'CREATE ROLE metabase LOGIN'
    WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'metabase') \gexec
    ALTER ROLE metabase WITH LOGIN PASSWORD :'metabase_pw';
    SELECT 'CREATE DATABASE metabase OWNER metabase'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'metabase') \gexec
EOSQL

echo "Database warehouse + metabase da san sang"
