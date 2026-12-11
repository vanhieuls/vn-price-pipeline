"""Cảnh báo khi task lỗi (Giai đoạn 5).

Airflow gọi các hàm này qua `on_failure_callback` / `on_retry_callback`.

NGUYÊN TẮC VÀNG: callback KHÔNG BAO GIỜ được raise exception.
Nếu gửi Telegram lỗi (mất mạng, sai token...) mà callback ném lỗi ra ngoài,
bạn sẽ mất luôn thông tin về lỗi GỐC. Vì vậy mọi thứ bọc trong try/except.
"""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path

import requests

from pipeline_utils.config import DBT_DIR

log = logging.getLogger(__name__)

# dbt ghi kết quả từng model/test vào đây sau mỗi lần chạy.
DBT_RESULT_FILES = [Path(DBT_DIR) / "target" / "run_results.json", Path(DBT_DIR) / "target" / "sources.json"]
BAD_DBT_STATUSES = {"error", "fail", "runtime error", "warn"}


def _dbt_failure_details(max_items: int = 5) -> str:
    """Liệt kê model/test dbt bị lỗi, đọc từ file kết quả của dbt.

    TẠI SAO cần? Task dbt là BashOperator nên exception chỉ có câu vô nghĩa
    "Bash command failed. The command returned a non-zero exit code 1." — người
    nhận cảnh báo không biết model/test nào hỏng. (Code review bắt được.)

    Chỉ đọc file mới ghi trong 15 phút gần đây: file cũ hơn là của lần chạy khác.
    (Pool dbt_pool chỉ 1 slot nên file mới nhất gần như chắc chắn là của task này.)
    """
    existing = [f for f in DBT_RESULT_FILES if f.exists()]
    if not existing:
        return ""
    latest = max(existing, key=lambda f: f.stat().st_mtime)
    if time.time() - latest.stat().st_mtime > 15 * 60:
        return ""
    results = json.loads(latest.read_text(encoding="utf-8")).get("results", [])
    bad = [r for r in results if str(r.get("status", "")).lower() in BAD_DBT_STATUSES]
    if not bad:
        return ""
    lines = [
        f"- {r.get('unique_id')}: {r.get('status')} — {str(r.get('message') or '')[:150]}"
        for r in bad[:max_items]
    ]
    more = f"\n... và {len(bad) - max_items} lỗi khác" if len(bad) > max_items else ""
    return "\nChi tiết dbt:\n" + "\n".join(lines) + more


def _build_message(context, header: str) -> str:
    ti = context["ti"]
    exc = context.get("exception")
    msg = (
        f"{header}\n"
        f"DAG: {ti.dag_id}\n"
        f"Task: {ti.task_id} (lần thử {ti.try_number})\n"
        f"Run: {context.get('run_id')}\n"
        f"Lỗi: {str(exc)[:500] if exc else 'không rõ'}"
    )
    if ti.task_id.startswith("dbt"):
        try:
            msg += _dbt_failure_details()
        except Exception:  # noqa: BLE001 — đọc chi tiết hỏng thì vẫn gửi phần còn lại
            log.exception("Không đọc được kết quả dbt")
    return msg


def _send_telegram(text: str) -> None:
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        log.warning("Chưa cấu hình TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID trong .env => chỉ ghi log.")
        return
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text},
            timeout=10,
        )
        resp.raise_for_status()
        log.info("Đã gửi cảnh báo Telegram.")
    except Exception:  # noqa: BLE001 — cố ý bắt mọi lỗi, xem docstring đầu file
        # Không in token ra log: log có thể bị người khác đọc.
        log.exception("Gửi Telegram thất bại (bỏ qua, không làm hỏng task).")


def notify_failure(context) -> None:
    """Task đã hết số lần retry và FAIL hẳn => báo động."""
    try:
        msg = _build_message(context, "🔴 [vn-price-pipeline] Task FAILED")
        log.error(msg)
        _send_telegram(msg)
    except Exception:  # noqa: BLE001
        log.exception("notify_failure gặp lỗi")


def log_retry(context) -> None:
    """Task lỗi nhưng còn lượt retry => chỉ ghi log, KHÔNG gửi tin nhắn.

    Lý do: lỗi tạm thời (mạng chập chờn) rất hay xảy ra và thường tự hết.
    Báo động mỗi lần retry => "nhờn" cảnh báo, đến lúc lỗi thật lại bỏ qua.
    """
    try:
        log.warning(_build_message(context, "🟡 Task lỗi, Airflow sẽ thử lại"))
    except Exception:  # noqa: BLE001
        log.exception("log_retry gặp lỗi")
