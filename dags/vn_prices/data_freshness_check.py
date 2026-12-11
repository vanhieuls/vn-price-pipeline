"""
### DAG: data_freshness_check — Dữ liệu có bị "cũ" hoặc "rỗng" không? (Giai đoạn 5–6)

Hai task độc lập, chạy song song:

| Task | Kiểm tra | Bắt được |
|---|---|---|
| `dbt_source_freshness` | `fetched_at` mới nhất của từng bảng **raw** | nguồn ngừng được lấy (DAG tắt, scheduler chết...) |
| `dbt_test_mart_recency` | ngày dữ liệu mới nhất trong **marts** (test `has_recent_rows`) | raw vẫn về đều nhưng mart **rỗng/cũ**: vd nguồn đổi tên "TPHCM" làm bộ lọc không khớp, hay giá xăng không chụp được nữa |

Quá ngưỡng → task FAIL → callback gửi cảnh báo.

TẠI SAO cần DAG riêng, khi các DAG lấy dữ liệu đã có cảnh báo lỗi rồi?
Vì có những sự cố **không sinh ra lỗi**: DAG bị ai đó tắt (pause), scheduler chết,
nguồn đổi tên khiến bảng rỗng... Khi đó không task nào fail, nên cũng không có cảnh báo,
nhưng dữ liệu ngừng cập nhật. Kiểm tra độ tươi bắt được cả những trường hợp đó.

Vì sao chỉ kiểm tra raw là CHƯA ĐỦ: raw tươi không có nghĩa mart đúng. Phiên bản đầu
chỉ có task thứ nhất; code review chỉ ra lỗ hổng "mart rỗng mà mọi test vẫn xanh".
"""

from __future__ import annotations

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from airflow.timetables.trigger import CronTriggerTimetable

from pipeline_utils.config import DBT_DIR, DBT_POOL, VN_TZ
from pipeline_utils.defaults import DEFAULT_ARGS


@dag(
    dag_id="data_freshness_check",
    description="Cảnh báo khi bảng raw lâu không có dữ liệu mới hoặc mart bị rỗng/cũ",
    # 11:00: sau giờ các DAG lấy dữ liệu (09:00, 09:15) đủ lâu để chúng retry xong.
    schedule=CronTriggerTimetable("0 11 * * *", timezone=VN_TZ),
    start_date=pendulum.datetime(2025, 1, 1, tz=VN_TZ),
    catchup=False,
    # Kiểm tra độ tươi thì retry vô nghĩa: dữ liệu cũ vẫn cũ.
    default_args={**DEFAULT_ARGS, "retries": 0},
    tags=["monitoring"],
    doc_md=__doc__,
)
def data_freshness_check():
    BashOperator(
        task_id="dbt_source_freshness",
        bash_command="dbt source freshness",
        cwd=DBT_DIR,
        pool=DBT_POOL,
    )

    # Test has_recent_rows mặc định là WARN (không chặn pipeline khi bạn backfill dữ
    # liệu cũ). "--warn-error" biến WARN thành ERROR => riêng ở DAG giám sát này,
    # dữ liệu cũ sẽ làm task FAIL và có cảnh báo.
    BashOperator(
        task_id="dbt_test_mart_recency",
        bash_command="dbt test --select tag:recency --warn-error",
        cwd=DBT_DIR,
        pool=DBT_POOL,
    )


data_freshness_check()
