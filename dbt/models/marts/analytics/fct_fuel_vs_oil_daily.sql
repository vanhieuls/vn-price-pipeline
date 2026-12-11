{#
  MART giá xăng bán lẻ so với giá dầu thô thế giới quy đổi.
  1 dòng = 1 sản phẩm / 1 ngày.

  Quy đổi dầu thô về đồng/lít:
      USD/thùng × tỷ giá USD bán ra ÷ 158,987 lít/thùng

  ĐỌC KẾT QUẢ CẨN THẬN: giá bán lẻ = giá xăng THÀNH PHẨM nhập khẩu (không phải dầu thô)
  + thuế nhập khẩu + thuế tiêu thụ đặc biệt + thuế bảo vệ môi trường + VAT + chi phí
  + lợi nhuận định mức. Nên tỷ lệ bán lẻ / dầu thô khoảng 1,5–2 lần là BÌNH THƯỜNG.
  Chỉ số này hữu ích để xem XU HƯỚNG: dầu thô tăng mà giá xăng chưa tăng => có thể
  sắp tăng ở kỳ điều hành tới (và ngược lại).
#}

with fuel as (

    select price_date, product_code, product_name, price_zone1_vnd_per_liter, is_observed
    from {{ ref('fct_fuel_prices_daily') }}
    where product_code in ('RON95_V', 'E5_RON92', 'DO_0001S')

),

joined as (

    select
        f.price_date,
        f.product_code,
        f.product_name,
        f.price_zone1_vnd_per_liter                               as retail_vnd_per_liter,
        f.is_observed,
        brent.usd_per_barrel                                      as brent_usd_per_barrel,
        brent.brent_as_of_date,
        usd.usd_vnd_sell,
        usd.usd_as_of_date
    from fuel f
    {{ as_of(ref('stg_fred__brent_oil'), 'obs_date', ['usd_per_barrel'], 'f.price_date', 'brent') }}
    {{ as_of(ref('fct_exchange_rates_daily'), 'rate_date', ['sell as usd_vnd_sell'], 'f.price_date', 'usd', "currency_code = 'USD'") }}

)

select
    *,
    -- Dầu Brent về chậm => con số đang dùng là của bao nhiêu ngày trước?
    price_date - brent_as_of_date                                         as brent_lag_days,
    round(brent_usd_per_barrel * usd_vnd_sell / {{ var('liters_per_barrel') }})
                                                                          as crude_vnd_per_liter,
    round(
        retail_vnd_per_liter
        / nullif(brent_usd_per_barrel * usd_vnd_sell / {{ var('liters_per_barrel') }}, 0)
    , 2)                                                                  as retail_to_crude_ratio
from joined
