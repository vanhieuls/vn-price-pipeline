"""
### DAG: gold_prices — Giá vàng trong nước (PNJ) & thế giới (Giai đoạn 5)

Hai nguồn chạy SONG SONG (không phụ thuộc nhau), xong cả hai mới chạy dbt:

```
extract_load_pnj ─────────┐
                          ├──> dbt_build
extract_load_world_gold ──┘
```

- **PNJ**: lịch sử giá trong ngày (nhiều lần cập nhật) của vàng miếng SJC, nhẫn PNJ...
- **Giá vàng thế giới (XAU)**: từ currency-api (mã nguồn mở), có 2 domain để dự phòng.
- DAG `analytics_marts` (Giai đoạn 6) ghép với tỷ giá USD của Vietcombank → tính
  **chênh lệch giá vàng trong nước so với thế giới** (`marts.fct_gold_premium_daily`).
"""

from __future__ import annotations

import logging

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.trigger import CronTriggerTimetable

from pipeline_utils.assets import GOLD_MARTS
from pipeline_utils.config import DBT_DIR, DBT_POOL, VN_TZ
from pipeline_utils.dates import resolve_target_date
from pipeline_utils.defaults import DEFAULT_ARGS
from pipeline_utils.http_client import SourceUnavailableError, fetch_json
from pipeline_utils.raw_store import ensure_raw_table, insert_raw

log = logging.getLogger(__name__)

PNJ_URL = "https://edge-api.pnj.io/ecom-frontend/v1/get-gold-price-history"

# Hai URL cho cùng một dữ liệu: CDN jsDelivr (chính) và Cloudflare Pages (dự phòng).
# {d} được thay bằng ngày YYYY-MM-DD.
WORLD_GOLD_URLS = [
    "https://cdn.jsdelivr.net/npm/@fawazahmed0/currency-api@{d}/v1/currencies/xau.min.json",
    "https://{d}.currency-api.pages.dev/v1/currencies/xau.min.json",
]


@dag(
    dag_id="gold_prices",
    description="Giá vàng PNJ + thế giới hằng ngày: API -> raw -> dbt",
    # 09:15 thay vì 09:00: lệch giờ với DAG tỷ giá cho đỡ tranh nhau slot dbt.
    schedule=CronTriggerTimetable("15 9 * * *", timezone=VN_TZ),
    start_date=pendulum.datetime(2025, 1, 1, tz=VN_TZ),
    catchup=False,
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
    tags=["ingestion", "gold"],
    doc_md=__doc__,
)
def gold_prices():
    @task
    def extract_load_pnj(**context) -> dict:
        target_date = resolve_target_date(context)
        # PNJ nhận ngày dạng YYYYMMDD (khác VCB dùng YYYY-MM-DD) — mỗi nguồn một kiểu,
        # nên luôn đọc kỹ định dạng của từng API.
        payload = fetch_json(PNJ_URL, params={"date": target_date.strftime("%Y%m%d")})

        if not isinstance(payload, dict) or not isinstance(payload.get("locations"), list):
            raise AirflowFailException(f"Cấu trúc JSON của PNJ đã thay đổi: {str(payload)[:200]}")

        # Chủ nhật/ngày lễ PNJ không cập nhật giá => danh sách 'data' rỗng.
        # Đây KHÔNG phải lỗi: vẫn lưu raw (để biết "đã lấy, nhưng không có giá").
        updates = sum(len(g.get("data", [])) for loc in payload["locations"] for g in loc.get("gold_type", []))
        if updates == 0:
            log.warning("PNJ không có cập nhật giá nào trong ngày %s (Chủ nhật/lễ?)", target_date)

        ensure_raw_table("pnj_gold_prices")
        insert_raw("pnj_gold_prices", target_date, PNJ_URL, payload, context.get("run_id"))
        return {"target_date": target_date.isoformat(), "price_updates": updates}

    @task
    def extract_load_world_gold(**context) -> dict:
        target_date = resolve_target_date(context)
        d = target_date.isoformat()

        # FALLBACK: thử lần lượt từng URL. URL chính lỗi thì dùng URL dự phòng ngay
        # trong cùng một lần chạy, không phải đợi Airflow retry.
        #
        # Phải bắt CẢ lỗi vĩnh viễn (AirflowFailException): "vĩnh viễn" chỉ đúng với
        # MỘT URL (vd jsDelivr gỡ gói => 403), URL dự phòng vẫn có thể khoẻ.
        # (Bản đầu chỉ bắt SourceUnavailableError => gặp 403 là fail luôn, không
        # thử URL dự phòng. Code review đã bắt được.)
        payload, used_url, errors, all_permanent = None, None, [], True
        for template in WORLD_GOLD_URLS:
            url = template.format(d=d)
            try:
                # 404 ở đây = "chưa xuất bản file ngày này" => tạm thời (xem http_client.py)
                payload, used_url = fetch_json(url, not_found_is_transient=True), url
                break
            except SourceUnavailableError as exc:
                all_permanent = False
                log.warning("Nguồn %s lỗi tạm thời, thử nguồn tiếp theo: %s", url, exc)
                errors.append(str(exc))
            except AirflowFailException as exc:
                log.warning("Nguồn %s lỗi vĩnh viễn, thử nguồn tiếp theo: %s", url, exc)
                errors.append(str(exc))
        if payload is None:
            msg = "Mọi nguồn giá vàng thế giới đều lỗi: " + " | ".join(errors)
            # Chỉ fail-ngay khi MỌI URL đều lỗi vĩnh viễn; còn một URL lỗi tạm thời
            # thì để Airflow retry cả task sau ít phút.
            if all_permanent:
                raise AirflowFailException(msg)
            raise SourceUnavailableError(msg)

        usd_per_oz = (payload.get("xau") or {}).get("usd")
        if payload.get("date") != d or not usd_per_oz or usd_per_oz <= 0:
            raise AirflowFailException(f"Dữ liệu vàng thế giới không hợp lệ: date={payload.get('date')}, usd={usd_per_oz}")

        ensure_raw_table("world_gold_prices")
        insert_raw("world_gold_prices", target_date, used_url, payload, context.get("run_id"))
        return {"target_date": d, "usd_per_oz": usd_per_oz, "source": used_url}

    dbt_build = BashOperator(
        task_id="dbt_build",
        # Chọn cả 2 source và mọi model phía sau chúng, TRỪ model ghép nhiều nguồn
        # (vd fct_gold_premium_daily cần thêm tỷ giá) — DAG analytics_marts lo phần đó.
        bash_command="dbt build --select source:pnj+ source:currency_api+ --exclude tag:cross_source",
        cwd=DBT_DIR,
        pool=DBT_POOL,
        retries=1,
        outlets=[GOLD_MARTS],  # thành công => kích hoạt DAG analytics_marts
    )

    # Danh sách [a, b] >> c: c chỉ chạy khi CẢ a và b thành công
    # (trigger_rule mặc định "all_success").
    [extract_load_pnj(), extract_load_world_gold()] >> dbt_build


gold_prices()
