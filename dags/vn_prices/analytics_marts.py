"""
### DAG: analytics_marts — Bảng phân tích ghép nhiều nguồn (Giai đoạn 6)

Chạy `dbt build --select tag:cross_source`: các model trong `dbt/models/marts/analytics/`.

| Model | Ghép từ |
|---|---|
| `dim_date` | (tự sinh) bảng lịch |
| `fct_gold_premium_daily` | vàng SJC + vàng thế giới + tỷ giá USD |
| `fct_fuel_vs_oil_daily` | giá xăng + dầu Brent + tỷ giá USD |
| `fct_market_overview_daily` | mọi chỉ số, 1 dòng/ngày |
| `fct_monthly_summary` | tổng kết theo tháng từ bảng tổng quan |

**Khi nào chạy?** Không theo giờ, mà theo **Asset**: mỗi khi `dbt_build` của một DAG nguồn
(tỷ giá, vàng, xăng) chạy XONG, DAG này được kích hoạt. Mỗi ngày nó chạy khoảng 3 lần,
lần nào cũng phản ánh dữ liệu mới nhất đã thực sự sẵn sàng.

TẠI SAO tách DAG riêng?
Khi dự án chỉ có 2 nguồn, cho DAG vàng build luôn model ghép là đủ. Có 5 nguồn thì
mỗi DAG nguồn mà build model ghép sẽ phụ thuộc chéo lẫn nhau: một nguồn chậm/lỗi kéo
cả DAG khác đỏ theo. Tách ra: DAG nguồn chỉ lo nguồn của mình, DAG này chạy SAU.

TẠI SAO dùng Asset mà không dùng giờ cố định (bản đầu là 21:00)?
Xem `pipeline_utils/assets.py`: giờ cố định chỉ là "hi vọng" DAG trước đã xong.
"""

from __future__ import annotations

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

from pipeline_utils.assets import FUEL_MARTS, GOLD_MARTS, VCB_MARTS
from pipeline_utils.config import DBT_DIR, DBT_POOL
from pipeline_utils.defaults import DEFAULT_ARGS


@dag(
    dag_id="analytics_marts",
    description="Build các bảng phân tích ghép nhiều nguồn (tag:cross_source) khi có nguồn cập nhật",
    # "|" = HOẶC: bất kỳ asset nào có event mới là chạy. (Dùng "&" thì phải đợi ĐỦ cả 3.)
    # Nhiều event dồn lại trong lúc DAG đang chạy sẽ được gộp vào 1 lần chạy kế tiếp.
    schedule=(VCB_MARTS | GOLD_MARTS | FUEL_MARTS),
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    # 1 lần chạy mỗi lúc là đủ: các lần chạy đều build lại TOÀN BỘ bảng ghép.
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 1},
    tags=["transform", "analytics"],
    doc_md=__doc__,
)
def analytics_marts():
    BashOperator(
        task_id="dbt_build_cross_source",
        bash_command="dbt build --select tag:cross_source",
        cwd=DBT_DIR,
        pool=DBT_POOL,
    )


analytics_marts()
