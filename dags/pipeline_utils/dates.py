"""Xác định "ngày dữ liệu" (target date) mà một lần chạy DAG cần lấy.

QUY ƯỚC CỦA DỰ ÁN:
  DAG chạy lúc 09:00 sáng ngày D => lấy dữ liệu của NGÀY HÔM TRƯỚC (D-1).

TẠI SAO không lấy luôn ngày D?
  - Tỷ giá/giá vàng thay đổi suốt ngày. Đến sáng hôm sau thì dữ liệu ngày
    D-1 mới "chốt" xong => lấy một lần là đủ, không phải lấy đi lấy lại.
  - Nguồn giá vàng thế giới chỉ xuất bản file ngày D sau khi ngày D kết thúc
    (theo giờ UTC). Lấy D-1 thì chắc chắn đã có.

logical_date là gì?
  Thời điểm "danh nghĩa" của lần chạy. Lịch chạy 09:00 ngày 2026-11-30
  => logical_date = 2026-11-30 09:00 (giờ VN). Khi backfill quá khứ,
  Airflow tạo các lần chạy với logical_date ở quá khứ => code dựa vào
  logical_date (chứ KHÔNG dùng datetime.now()) thì backfill mới đúng.
"""

from __future__ import annotations

from datetime import date, timedelta

import pendulum

from pipeline_utils.config import VN_TZ


def resolve_target_date(context) -> date:
    """Trả về ngày dữ liệu cần lấy cho lần chạy này.

    Thứ tự ưu tiên:
      1. Tham số `target_date` khi bạn bấm Trigger tay và điền ngày (YYYY-MM-DD).
      2. Ngày (giờ VN) của logical_date, trừ đi 1 ngày.
    """
    params = context.get("params") or {}
    override = params.get("target_date")
    if override:
        return date.fromisoformat(str(override))

    # Airflow 3 cho phép lần chạy tay KHÔNG có logical_date (None).
    # Khi đó dùng run_after (thời điểm lần chạy được phép bắt đầu).
    run_time = context.get("logical_date") or context["dag_run"].run_after

    # QUAN TRỌNG: logical_date lưu theo UTC. Phải đổi sang giờ VN rồi mới lấy
    # .date(), nếu không thì các lần chạy trước 07:00 sáng sẽ lệch 1 ngày.
    local_run_date = pendulum.instance(run_time).in_timezone(VN_TZ).date()
    return local_run_date - timedelta(days=1)
