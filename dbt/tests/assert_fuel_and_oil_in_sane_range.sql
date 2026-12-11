{#
  SANITY CHECK (warn): giá xăng bán lẻ và giá dầu thô nằm trong khoảng hợp lý.
    - Xăng/dầu bán lẻ VN: ~10.000–60.000 đ/lít. Ra ngoài => thường là parse sai
      (vd nhầm "21.050" thành 21,05 hoặc 21050000).
    - Brent: ~10–300 USD/thùng (thấp nhất lịch sử ~10, cao nhất ~147).
#}
{{ config(severity = 'warn') }}

select 'fuel' as kind, price_date as d, product_code as item, price_zone1_vnd_per_liter as value
from {{ ref('fct_fuel_prices_daily') }}
where price_zone1_vnd_per_liter not between 10000 and 60000

union all

select 'brent', obs_date, 'BRENT', usd_per_barrel
from {{ ref('stg_fred__brent_oil') }}
where usd_per_barrel not between 10 and 300
