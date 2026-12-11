{#
  SINGULAR TEST (test "đơn lẻ"): 1 file SQL = 1 test, viết riêng cho 1 quy tắc nghiệp vụ.

  Quy tắc: ngân hàng luôn BÁN ra đắt hơn hoặc bằng giá MUA vào.
  Nếu sell < buy_transfer thì gần như chắc chắn ta parse nhầm cột/nhầm số.
  Trả về các dòng vi phạm => có dòng là test FAIL.
#}
select
    rate_date,
    currency_code,
    buy_transfer,
    sell
from {{ ref('fct_exchange_rates_daily') }}
where sell < buy_transfer
