"""Ghi dữ liệu GỐC (nguyên văn JSON từ API) vào schema `raw`.

Đây là chữ "L" (Load) trong ELT. Nguyên tắc của tầng raw:
  1. Lưu NGUYÊN VĂN, không sửa, không lọc. Nếu sau này phát hiện logic biến đổi
     sai, chỉ cần sửa dbt rồi chạy lại trên raw — không phải gọi lại API
     (có thể nguồn đã xoá dữ liệu cũ hoặc đổi định dạng).
  2. CHỈ THÊM (append-only), không UPDATE/DELETE. Chạy lại 1 ngày 3 lần => có 3
     bản ghi; tầng staging (dbt) sẽ chọn bản MỚI NHẤT. Như vậy task luôn an
     toàn khi chạy lại (idempotent ở đầu ra cuối cùng) mà vẫn giữ lịch sử.
  3. Kèm metadata: lấy lúc nào (fetched_at), từ URL nào, bởi lần chạy nào
     (run_id) => khi số liệu lạ, truy được nó từ đâu ra.
"""

from __future__ import annotations

import json
import logging
from datetime import date
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils.config import WAREHOUSE_CONN_ID

log = logging.getLogger(__name__)

RAW_SCHEMA = "raw"

# Chỉ chấp nhận tên bảng trong danh sách này. Tên bảng được ghép thẳng vào
# câu SQL (không truyền bằng tham số %s được), nên phải kiểm soát chặt để
# tránh SQL injection — dù ở đây tên bảng chỉ đến từ code của chính mình.
ALLOWED_TABLES = {
    "vcb_exchange_rates",
    "pnj_gold_prices",
    "world_gold_prices",
    "petrolimex_fuel_prices",  # Giai đoạn 6
    "fred_brent_oil",          # Giai đoạn 6
}


def _check_table(table: str) -> None:
    if table not in ALLOWED_TABLES:
        raise ValueError(f"Bảng raw không hợp lệ: {table}. Hãy thêm vào ALLOWED_TABLES.")


def ensure_raw_table(table: str) -> None:
    """Tạo schema + bảng raw nếu chưa có.

    TẠI SAO tạo bảng trong DAG mà không để trong script init của Postgres?
    Script init chỉ chạy MỘT LẦN khi volume còn trống. Thêm nguồn mới về sau
    thì script không chạy lại. "CREATE ... IF NOT EXISTS" chạy bao nhiêu lần
    cũng an toàn (idempotent) => tự lo được cả lần đầu lẫn các lần sau.
    """
    _check_table(table)
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    hook.run(
        f"""
        -- KHOÁ trước khi tạo. "IF NOT EXISTS" KHÔNG an toàn khi 2 task chạy CÙNG LÚC:
        -- cả hai cùng thấy "chưa có" rồi cùng tạo => 1 bên lỗi "duplicate key ...
        -- pg_namespace_nspname_index". (Lỗi này xảy ra thật khi bật DAG + trigger tay.)
        -- Advisory lock: task thứ 2 phải ĐỢI task 1 commit xong mới chạy tiếp.
        -- "xact" = khoá tự nhả khi transaction kết thúc, không lo quên mở khoá.
        SELECT pg_advisory_xact_lock(hashtext('raw_schema_ddl'));

        CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA};

        CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{table} (
            id           BIGSERIAL PRIMARY KEY,
            request_date DATE        NOT NULL,          -- ngày dữ liệu mình yêu cầu
            source_url   TEXT        NOT NULL,
            payload      JSONB       NOT NULL,          -- JSON nguyên văn từ API
            run_id       TEXT,                          -- lần chạy Airflow nào ghi
            fetched_at   TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        -- dbt hay lọc/sắp xếp theo 2 cột này => đánh index cho nhanh.
        CREATE INDEX IF NOT EXISTS {table}_request_date_idx
            ON {RAW_SCHEMA}.{table} (request_date, fetched_at DESC);
        """
    )


def insert_raw(table: str, request_date: date, source_url: str, payload: Any, run_id: str | None) -> None:
    """Thêm 1 bản ghi raw. Dùng tham số %s cho GIÁ TRỊ (không ghép chuỗi)."""
    _check_table(table)
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    # hook.run() tự COMMIT khi xong. (Lưu ý: hook.get_first()/get_records()
    # thì KHÔNG commit — dùng chúng cho INSERT sẽ "mất" dữ liệu âm thầm.)
    hook.run(
        f"""
        INSERT INTO {RAW_SCHEMA}.{table} (request_date, source_url, payload, run_id)
        VALUES (%s, %s, %s::jsonb, %s)
        """,
        parameters=(request_date, source_url, json.dumps(payload, ensure_ascii=False), run_id),
    )
    log.info("Đã ghi 1 bản ghi vào %s.%s cho ngày %s", RAW_SCHEMA, table, request_date)
