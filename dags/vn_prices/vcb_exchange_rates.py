"""
### DAG: vcb_exchange_rates — Tỷ giá Vietcombank (Giai đoạn 1–3)

Luồng: **extract_load_raw** (gọi API → lưu JSON gốc vào `raw.vcb_exchange_rates`)
→ **dbt_build** (raw → staging → marts + chạy test chất lượng dữ liệu).

- Chạy lúc 09:00 hằng ngày (giờ VN), lấy tỷ giá của **ngày hôm trước**.
- Trigger tay: có thể điền `target_date` (YYYY-MM-DD) để lấy một ngày cụ thể.
- Backfill nhiều ngày: xem mục Backfill trong README.md.
"""

from __future__ import annotations

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.trigger import CronTriggerTimetable

from pipeline_utils.assets import VCB_MARTS
from pipeline_utils.config import DBT_DIR, DBT_POOL, VN_TZ
from pipeline_utils.dates import resolve_target_date
from pipeline_utils.defaults import DEFAULT_ARGS
from pipeline_utils.http_client import SourceUnavailableError, fetch_json
from pipeline_utils.raw_store import ensure_raw_table, insert_raw

VCB_URL = "https://www.vietcombank.com.vn/api/exchangerates"
RAW_TABLE = "vcb_exchange_rates"


def validate_vcb_payload(payload: dict) -> None:
    """Kiểm tra sơ bộ TRƯỚC khi ghi vào raw.

    Chỉ kiểm tra "cấu trúc có đúng là cái mình mong đợi không", KHÔNG biến đổi
    dữ liệu (biến đổi là việc của dbt). Mục đích: phát hiện sớm khi nguồn đổi
    định dạng, thay vì ghi rác vào kho rồi dbt mới vỡ.
    """
    if not isinstance(payload, dict) or "Data" not in payload:
        # Cấu trúc thay đổi => retry vô ích => fail ngay để bạn vào xem.
        raise AirflowFailException(f"Cấu trúc JSON của VCB đã thay đổi: {str(payload)[:200]}")
    if not payload["Data"]:
        # VCB trả Data rỗng cho ngày chưa có dữ liệu => có thể thử lại sau.
        raise SourceUnavailableError("VCB trả về danh sách tỷ giá rỗng (ngày chưa có dữ liệu?)")
    missing = {"currencyCode", "cash", "transfer", "sell"} - set(payload["Data"][0])
    if missing:
        raise AirflowFailException(f"VCB thiếu trường {missing} — nguồn đã đổi định dạng?")


@dag(
    dag_id="vcb_exchange_rates",
    description="Tỷ giá Vietcombank hằng ngày: API -> raw -> dbt",
    # CronTriggerTimetable: chạy ĐÚNG giờ ghi trong cron, logical_date = giờ chạy.
    # (Khác Airflow 2, nơi logical_date là ĐẦU khoảng dữ liệu => rất dễ nhầm.)
    # "0 9 * * *" = phút 0, giờ 9, mọi ngày, mọi tháng, mọi thứ trong tuần.
    schedule=CronTriggerTimetable("0 9 * * *", timezone=VN_TZ),
    # start_date đặt ở quá khứ để backfill được từ 2025. catchup=False để khi
    # bật DAG lên, Airflow KHÔNG tự chạy bù hàng trăm ngày từ start_date.
    start_date=pendulum.datetime(2025, 1, 1, tz=VN_TZ),
    catchup=False,
    # Tối đa 3 lần chạy song song (khi backfill). Đừng để cao: gọi API dồn dập
    # dễ bị nguồn chặn.
    max_active_runs=3,
    default_args=DEFAULT_ARGS,
    params={
        "target_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Để trống = ngày hôm trước. Điền YYYY-MM-DD để lấy ngày cụ thể.",
        )
    },
    tags=["ingestion", "vcb", "exchange-rate"],
    doc_md=__doc__,
)
def vcb_exchange_rates():
    @task
    def extract_load_raw(**context) -> dict:
        """Extract + Load gộp 1 task.

        TẠI SAO không tách 'extract' và 'load' thành 2 task?
        Muốn tách thì phải truyền JSON giữa 2 task qua XCom. XCom lưu trong DB
        metadata của Airflow — nó dành cho dữ liệu NHỎ (id, đếm, đường dẫn),
        không dành cho payload. Gộp lại vừa đơn giản vừa đúng cách.
        """
        target_date = resolve_target_date(context)
        payload = fetch_json(VCB_URL, params={"date": target_date.isoformat()})
        validate_vcb_payload(payload)

        ensure_raw_table(RAW_TABLE)
        insert_raw(RAW_TABLE, target_date, VCB_URL, payload, context.get("run_id"))

        # Giá trị return được lưu vào XCom: chỉ trả về tóm tắt nhỏ để xem trên UI.
        return {"target_date": target_date.isoformat(), "currencies": len(payload["Data"])}

    # dbt build = dbt run (tạo bảng) + dbt test (kiểm tra) theo đúng thứ tự phụ thuộc.
    # "--select source:vcb+" = source vcb và MỌI model phía sau nó (dấu +).
    # "--exclude tag:cross_source": các model phía sau VCB nhưng CŨNG cần dữ liệu nguồn
    # khác (vàng, xăng...) được gắn tag cross_source và do DAG analytics_marts build.
    # Nhờ vậy DAG này không bị lỗi chỉ vì một nguồn KHÁC chưa có dữ liệu.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="dbt build --select source:vcb+ --exclude tag:cross_source",
        cwd=DBT_DIR,
        pool=DBT_POOL,
        retries=1,  # dbt lỗi thường do logic/test => retry nhiều lần vô ích
        # Thành công => phát tín hiệu cho DAG analytics_marts (xem pipeline_utils/assets.py)
        outlets=[VCB_MARTS],
    )

    # ">>" khai báo thứ tự: chỉ chạy dbt khi đã load raw thành công.
    extract_load_raw() >> dbt_build


vcb_exchange_rates()
