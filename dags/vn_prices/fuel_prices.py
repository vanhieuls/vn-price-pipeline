"""
### DAG: fuel_prices — Giá xăng bán lẻ (Petrolimex) & giá dầu Brent thế giới (Giai đoạn 6)

```
snapshot_petrolimex ──┐
                      ├──> dbt_build   (trigger_rule = none_failed)
extract_load_brent ───┘
```

Hai nguồn có tính chất **khác hẳn nhau**:

| | Petrolimex (qua webgia.com) | Brent (FRED) |
|---|---|---|
| Định dạng | **HTML** (không có API) | CSV |
| Lịch sử | ❌ chỉ có giá **hiện tại** => chụp (snapshot) mỗi ngày | ✅ lấy theo khoảng ngày |
| Backfill | **không được** => task tự SKIP | được |
| Độ trễ | gần như tức thời | chậm ~1 tuần (dữ liệu đến muộn) |

Chạy 20:00 hằng ngày: Bộ Công Thương thường điều chỉnh giá xăng lúc 15:00,
chụp lúc 20:00 thì bắt được thay đổi ngay trong ngày.
"""

from __future__ import annotations

import csv
import io
import logging
import re
from datetime import timedelta

import pendulum
import requests
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.timetables.trigger import CronTriggerTimetable
from bs4 import BeautifulSoup

from pipeline_utils.assets import FUEL_MARTS
from pipeline_utils.config import DBT_DIR, DBT_POOL, HTTP_USER_AGENT, VN_TZ
from pipeline_utils.dates import resolve_target_date
from pipeline_utils.defaults import DEFAULT_ARGS
from pipeline_utils.http_client import SourceUnavailableError, fetch_text
from pipeline_utils.raw_store import ensure_raw_table, insert_raw

log = logging.getLogger(__name__)

PETROLIMEX_URL = "https://webgia.com/gia-xang-dau/petrolimex/"
FRED_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"
FRED_SERIES = "DCOILBRENTEU"  # Giá dầu thô Brent, USD/thùng, theo ngày giao dịch
# Từ 12/2026 FRED treo (read timeout) với User-Agent tự đặt; chỉ cho qua khi chuỗi BẮT ĐẦU
# bằng "python-requests/...". Vẫn trung thực (đúng là dùng requests) và vẫn ghi tên dự án.
FRED_USER_AGENT = f"{requests.utils.default_user_agent()} {HTTP_USER_AGENT}"

# Mỗi lần chạy lấy lại 14 ngày gần nhất của Brent. TẠI SAO không lấy đúng 1 ngày?
# FRED công bố CHẬM khoảng 1 tuần ("dữ liệu đến muộn" — late-arriving data).
# Lấy cửa sổ trượt 14 ngày => ngày nào hôm qua chưa có thì hôm nay/mai sẽ có,
# và staging chọn bản mới nhất cho mỗi ngày nên không bị trùng.
BRENT_LOOKBACK_DAYS = 14

EXPECTED_HEADER = ["Sản phẩm", "Vùng 1", "Vùng 2"]


def parse_petrolimex_html(page_html: str) -> dict:
    """Đọc bảng giá từ HTML => dict có cấu trúc.

    Đây là trường hợp NGOẠI LỆ của nguyên tắc "biến đổi để dbt làm":
    Postgres không đọc HTML được, nên Python phải bóc bảng ra. Nhưng chỉ bóc
    NHẸ: giữ nguyên chữ của nguồn ("21.050", "Xăng E10 RON 95 mức 5"), không đổi
    kiểu, không đổi tên. Đổi kiểu/đặt tên vẫn là việc của staging.
    Lưu kèm `table_html` gốc để sau này parse sai thì còn bản gốc mà làm lại.
    """
    soup = BeautifulSoup(page_html, "html.parser")

    # Tìm bảng theo NỘI DUNG tiêu đề, không theo vị trí ("bảng thứ 1").
    # Trang thêm/bớt một bảng quảng cáo thì cách theo vị trí sẽ lấy nhầm âm thầm.
    table = None
    for t in soup.find_all("table"):
        first_row = t.find("tr")
        if first_row is None:
            continue
        header = [c.get_text(strip=True) for c in first_row.find_all(["th", "td"])]
        if header[:3] == EXPECTED_HEADER:
            table = t
            break
    if table is None:
        raise AirflowFailException(f"Không thấy bảng có tiêu đề {EXPECTED_HEADER} — trang đã đổi cấu trúc?")

    rows = []
    for tr in table.find_all("tr")[1:]:
        cells = [c.get_text(strip=True) for c in tr.find_all(["th", "td"])]
        if len(cells) == 3:  # dòng ghi chú "Đơn vị: đồng / lít" chỉ có 1 ô => bỏ qua
            rows.append({"product": cells[0], "zone1": cells[1], "zone2": cells[2]})
    if len(rows) < 4:
        raise AirflowFailException(f"Bảng giá xăng chỉ có {len(rows)} dòng — bất thường: {rows}")

    match = re.search(r"Cập nhật lúc (\d{2}:\d{2}:\d{2} \d{2}/\d{2}/\d{4})", soup.get_text(" "))
    return {
        "page_updated_at": match.group(1) if match else None,
        "unit": "đồng/lít",
        "rows": rows,
        "table_html": str(table),
    }


@dag(
    dag_id="fuel_prices",
    description="Giá xăng Petrolimex (snapshot) + dầu Brent (FRED): -> raw -> dbt",
    schedule=CronTriggerTimetable("0 20 * * *", timezone=VN_TZ),
    start_date=pendulum.datetime(2025, 1, 1, tz=VN_TZ),
    catchup=False,
    max_active_runs=3,
    default_args=DEFAULT_ARGS,
    params={
        "target_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Chỉ áp dụng cho Brent. Giá xăng luôn là giá HIỆN TẠI.",
        ),
        # INITIAL LOAD vs INCREMENTAL: hằng ngày chỉ cần 14 ngày gần nhất (incremental).
        # Lần đầu muốn có lịch sử 1-2 năm thì trigger tay với số ngày lớn => 1 lần gọi
        # API thay vì backfill hàng trăm lần (nhanh hơn và lịch sự hơn với nguồn).
        "brent_lookback_days": Param(
            BRENT_LOOKBACK_DAYS,
            type="integer",
            minimum=1,
            maximum=3650,
            description="Số ngày Brent lấy lùi về trước. Lần đầu nạp lịch sử: điền 700.",
        ),
    },
    tags=["ingestion", "fuel", "oil"],
    doc_md=__doc__,
)
def fuel_prices():
    @task
    def snapshot_petrolimex(**context) -> dict:
        dag_run = context["dag_run"]
        run_type = getattr(dag_run.run_type, "value", dag_run.run_type)
        run_time = context.get("logical_date") or dag_run.run_after
        now = pendulum.now(VN_TZ)

        # BẢO VỆ BACKFILL: nguồn chỉ có giá HÔM NAY. Nếu để backfill chạy, nó sẽ
        # ghi giá hôm nay mà dán nhãn ngày 01/01/2025 => dữ liệu lịch sử SAI mà
        # trông vẫn hợp lệ. Đây là loại lỗi nguy hiểm nhất. Skip là đúng.
        if run_type == "backfill" or now - pendulum.instance(run_time) > timedelta(days=2):
            raise AirflowSkipException(
                "Nguồn giá xăng không có lịch sử: chỉ chụp được giá hiện tại, nên bỏ qua "
                f"lần chạy cho quá khứ (run_type={run_type}, logical_date={run_time})."
            )

        payload = parse_petrolimex_html(fetch_text(PETROLIMEX_URL))
        snapshot_date = now.date()  # ngày THẬT lúc chụp, không phải logical_date

        ensure_raw_table("petrolimex_fuel_prices")
        insert_raw("petrolimex_fuel_prices", snapshot_date, PETROLIMEX_URL, payload, context.get("run_id"))
        return {"snapshot_date": snapshot_date.isoformat(), "products": len(payload["rows"])}

    @task
    def extract_load_brent(**context) -> dict:
        target_date = resolve_target_date(context)
        lookback = int((context.get("params") or {}).get("brent_lookback_days") or BRENT_LOOKBACK_DAYS)
        start = target_date - timedelta(days=lookback)
        csv_text = fetch_text(
            FRED_URL,
            params={"id": FRED_SERIES, "cosd": start.isoformat(), "coed": target_date.isoformat()},
            user_agent=FRED_USER_AGENT,
        )

        # CSV là dữ liệu có cấu trúc => chuyển sang JSON để lưu chung kiểu với các
        # bảng raw khác. Giá trị giữ nguyên là CHUỖI (FRED ghi "." cho ngày nghỉ lễ).
        reader = csv.DictReader(io.StringIO(csv_text))
        if reader.fieldnames != ["observation_date", FRED_SERIES]:
            raise AirflowFailException(f"CSV của FRED đổi cột: {reader.fieldnames}")
        observations = [{"date": r["observation_date"], "value": r[FRED_SERIES]} for r in reader]
        if not observations:
            raise SourceUnavailableError(f"FRED chưa có dữ liệu Brent từ {start} đến {target_date}")

        payload = {"series": FRED_SERIES, "unit": "USD/barrel", "observations": observations}
        ensure_raw_table("fred_brent_oil")
        insert_raw("fred_brent_oil", target_date, FRED_URL, payload, context.get("run_id"))
        return {"target_date": target_date.isoformat(), "observations": len(observations)}

    dbt_build = BashOperator(
        task_id="dbt_build",
        # fuel_products = seed (bảng ánh xạ tên -> mã). Phải chọn kèm vì nó KHÔNG nằm
        # phía sau source nào: nó là "cha" của staging, chứ không phải "con" của raw.
        bash_command="dbt build --select fuel_products source:petrolimex+ source:fred+ --exclude tag:cross_source",
        cwd=DBT_DIR,
        pool=DBT_POOL,
        retries=1,
        # TRIGGER RULE: mặc định "all_success" coi SKIPPED là không thành công
        # => khi backfill (giá xăng bị skip) thì dbt cũng bị skip theo, Brent
        # không được biến đổi. "none_failed" = chạy miễn là KHÔNG có task nào FAIL
        # (thành công hoặc skip đều được).
        trigger_rule="none_failed",
        outlets=[FUEL_MARTS],  # thành công => kích hoạt DAG analytics_marts
    )

    [snapshot_petrolimex(), extract_load_brent()] >> dbt_build


fuel_prices()
