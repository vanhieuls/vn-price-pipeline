{#
  MART giá xăng THEO NGÀY: "trải" các khoảng hiệu lực ra thành từng ngày.
  1 dòng = 1 sản phẩm / 1 ngày (kể cả những ngày máy tắt, không chụp được).

  Đây là lợi ích của bảng khoảng hiệu lực: hỏi "ngày X giá bao nhiêu?" luôn trả
  lời được, miễn X nằm trong một khoảng. Ngày máy tắt vẫn có giá (giá đang hiệu lực).

  generate_series(từ, đến, bước) sinh ra mọi ngày trong khoảng => mỗi khoảng
  hiệu lực nở ra thành N dòng.
#}

select
    d::date                         as price_date,
    p.product_code,
    p.product_name,
    p.price_zone1_vnd_per_liter,
    p.price_zone2_vnd_per_liter,
    -- TRUE = ngày này có chụp thật; FALSE = suy ra từ khoảng hiệu lực.
    -- Minh bạch về nguồn gốc con số luôn tốt hơn để người xem tự đoán.
    exists (
        select 1 from {{ ref('stg_petrolimex__fuel_prices') }} s
        where s.snapshot_date = d::date and s.product_code = p.product_code
    )                               as is_observed
from {{ ref('fct_fuel_price_periods') }} p
cross join lateral generate_series(
    p.valid_from,
    -- Khoảng đang hiệu lực: trải đến ngày chụp gần nhất (không đoán tương lai).
    coalesce(p.valid_to, p.last_seen_date),
    interval '1 day'
) as d
