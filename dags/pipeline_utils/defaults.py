"""default_args dùng chung cho mọi task.

`default_args` được áp vào TỪNG TASK trong DAG (không phải cho DAG).
Task nào cần khác thì truyền tham số riêng để ghi đè.
"""

from __future__ import annotations

from datetime import timedelta

from pipeline_utils.alerts import log_retry, notify_failure

DEFAULT_ARGS = {
    "owner": "data-team",
    # Thử lại 3 lần khi lỗi. Lỗi mạng/nguồn tạm thời thường tự khỏi.
    "retries": 3,
    # Exponential backoff: đợi 2 phút, rồi ~4, ~8... (tối đa 30 phút).
    # Nguồn đang quá tải mà dồn dập gọi lại chỉ làm nó tệ hơn.
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    # Task chạy quá 10 phút => coi như treo, cho fail để retry/báo động.
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": notify_failure,
    "on_retry_callback": log_retry,
}
