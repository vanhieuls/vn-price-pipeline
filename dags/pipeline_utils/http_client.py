"""Gọi API lấy JSON/HTML/CSV, phân loại lỗi để Airflow biết NÊN THỬ LẠI hay KHÔNG.

Hai loại lỗi rất khác nhau:
  - Lỗi TẠM THỜI (mạng chập chờn, server 5xx, bị giới hạn 429): thử lại vài
    phút sau có thể thành công
    => raise SourceUnavailableError (exception thường) => Airflow RETRY.
  - Lỗi VĨNH VIỄN (400/401/403/404/422: sai đường dẫn, tham số sai, bị cấm;
    hoặc dữ liệu sai cấu trúc): thử lại bao nhiêu lần cũng vậy
    => raise AirflowFailException => Airflow cho FAIL NGAY, không retry,
       đỡ tốn thời gian và báo động sớm cho bạn.

404 là trường hợp ĐẶC BIỆT, ý nghĩa TUỲ NGUỒN:
  - Với hầu hết nguồn (VCB, PNJ, webgia, FRED): 404 = API đã chuyển chỗ => vĩnh viễn.
  - Với currency-api: file theo ngày chỉ xuất hiện SAU khi ngày kết thúc, nên
    404 = "chưa xuất bản" => tạm thời. Nơi gọi tự khai báo not_found_is_transient=True.
  (Bản đầu của dự án coi 404 là tạm thời cho MỌI nguồn => API đổi chỗ thì task
  retry ~15 phút vô ích rồi mới báo lỗi. Code review đã bắt được.)
"""

from __future__ import annotations

import logging
from typing import Any

import requests
from airflow.sdk.exceptions import AirflowFailException

from pipeline_utils.config import HTTP_USER_AGENT

log = logging.getLogger(__name__)

# Các mã HTTP mà thử lại có thể thành công (với MỌI nguồn).
TRANSIENT_STATUS_CODES = {408, 429, 500, 502, 503, 504}


class SourceUnavailableError(Exception):
    """Lỗi tạm thời từ nguồn dữ liệu => để Airflow retry."""


def _get(
    url: str,
    params: dict[str, Any] | None,
    timeout: int,
    accept: str,
    not_found_is_transient: bool,
    user_agent: str | None = None,
) -> requests.Response:
    """GET + phân loại lỗi HTTP. Dùng chung cho JSON, HTML, CSV."""
    log.info("GET %s params=%s", url, params)
    try:
        resp = requests.get(
            url,
            params=params,
            headers={"User-Agent": user_agent or HTTP_USER_AGENT, "Accept": accept},
            timeout=timeout,
        )
    except (requests.ConnectionError, requests.Timeout) as exc:
        raise SourceUnavailableError(f"Không kết nối được {url}: {exc}") from exc

    code = resp.status_code
    if code in TRANSIENT_STATUS_CODES or (code == 404 and not_found_is_transient):
        raise SourceUnavailableError(f"{url} trả về HTTP {code} (tạm thời, sẽ thử lại): {resp.text[:200]}")
    if code >= 400:
        raise AirflowFailException(f"{url} trả về HTTP {code} (lỗi vĩnh viễn, không retry): {resp.text[:200]}")
    return resp


def fetch_text(
    url: str,
    params: dict[str, Any] | None = None,
    timeout: int = 30,
    not_found_is_transient: bool = False,
    user_agent: str | None = None,
) -> str:
    """GET trả về nội dung dạng chữ (HTML, CSV...). Dùng cho nguồn không có JSON API."""
    resp = _get(url, params, timeout, "text/html,text/csv,*/*", not_found_is_transient, user_agent)
    # Ép UTF-8: một số server không khai báo charset => requests đoán sai
    # và tiếng Việt thành chữ lỗi (mojibake) kiểu "GiÃ¡ xÄƒng".
    resp.encoding = "utf-8"
    return resp.text


def fetch_json(
    url: str,
    params: dict[str, Any] | None = None,
    timeout: int = 30,
    not_found_is_transient: bool = False,
    user_agent: str | None = None,
) -> Any:
    """GET một URL và trả về JSON đã parse.

    Luôn đặt `timeout`: thiếu nó, nếu server không trả lời thì task sẽ treo
    vô thời hạn và chiếm slot chạy của Airflow.
    """
    resp = _get(url, params, timeout, "application/json", not_found_is_transient, user_agent)

    try:
        return resp.json()
    except ValueError as exc:
        # Thường gặp khi bị chặn bot: server trả về trang HTML thay vì JSON.
        raise SourceUnavailableError(
            f"{url} không trả về JSON (có thể bị chặn hoặc đang bảo trì). "
            f"Content-Type={resp.headers.get('Content-Type')}, đầu nội dung: {resp.text[:120]!r}"
        ) from exc
