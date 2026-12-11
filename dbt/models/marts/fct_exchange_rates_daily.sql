{#
  MART tỷ giá theo ngày — bảng cho dashboard.
  1 dòng = 1 ngoại tệ / 1 ngày, kèm các chỉ số nghiệp vụ.

  fct_ = "fact": bảng chứa số đo (giá, số lượng...) theo thời gian.
  (dim_ = "dimension": bảng mô tả, vd danh mục tiền tệ — dự án nhỏ chưa cần.)
#}

with rates as (

    select * from {{ ref('stg_vcb__exchange_rates') }}

),

with_metrics as (

    select
        rate_date,
        currency_code,
        currency_name,
        buy_cash,
        buy_transfer,
        sell,
        -- Tỷ giá trung bình giữa mua và bán: thước đo "giá thị trường" gọn nhất.
        round((buy_transfer + sell) / 2, 2)              as mid_rate,
        -- Chênh lệch mua-bán (spread): ngân hàng ăn bao nhiêu trên mỗi đơn vị.
        sell - buy_transfer                              as spread,
        -- lag() = giá trị của dòng TRƯỚC trong cùng "cửa sổ" (cùng mã tiền, theo ngày).
        lag(sell) over w                                 as prev_sell,
        extract(isodow from rate_date) in (6, 7)         as is_weekend,
        source_updated_at
    from rates
    window w as (partition by currency_code order by rate_date)

)

select
    *,
    sell - prev_sell                                     as sell_change,
    -- nullif(..., 0): tránh lỗi chia cho 0. Dòng đầu tiên không có prev_sell => NULL.
    round(100.0 * (sell / nullif(prev_sell, 0) - 1), 4)  as sell_change_pct
from with_metrics
