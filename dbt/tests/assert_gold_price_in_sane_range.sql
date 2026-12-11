{#
  SINGULAR TEST dạng "kiểm tra hợp lý" (sanity check) với severity = WARN.

  Giá vàng SJC những năm gần đây dao động khoảng 70–200 triệu/lượng.
  Ngưỡng 30–500 triệu là rất rộng: vượt ra ngoài gần như chắc chắn là lỗi
  ĐƠN VỊ (vd quên nhân 1000, hoặc nguồn đổi từ "nghìn đồng" sang "đồng").

  TẠI SAO là WARN chứ không phải ERROR?
  Giá có thể thật sự biến động mạnh. WARN thì pipeline vẫn chạy tiếp,
  nhưng dbt in cảnh báo để mình vào kiểm tra. Còn sai cấu trúc/khoá trùng
  (chắc chắn là lỗi) thì dùng ERROR để chặn lại.
#}
{{ config(severity = 'warn') }}

select
    price_date,
    gold_type,
    close_sell
from {{ ref('fct_gold_prices_daily') }}
where close_sell not between 30000000 and 500000000
