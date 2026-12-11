{#
  MART chênh lệch giá vàng SJC so với giá vàng thế giới.

  Đây là chỗ ELT phát huy: GHÉP 3 NGUỒN khác nhau bằng SQL.
    - Giá SJC đóng cửa (PNJ)            : đồng / lượng
    - Giá vàng thế giới (currency-api)  : USD / troy ounce
    - Tỷ giá USD bán ra (Vietcombank)   : đồng / USD

  Quy đổi giá thế giới về đồng/lượng:
      usd_per_oz × tỷ_giá × (37,5 gram/lượng ÷ 31,1034768 gram/oz)

  Lưu ý: con số này CHƯA tính thuế, phí gia công, vận chuyển... nên "chênh lệch"
  ở đây chỉ là chỉ báo tham khảo, không phải lợi nhuận thật.
#}

with sjc as (

    select price_date, close_sell, close_buy
    from {{ ref('fct_gold_prices_daily') }}
    where gold_type = 'SJC'

),

world as (

    select price_date, usd_per_troy_oz
    from {{ ref('stg_currency_api__world_gold') }}

),

usd as (

    select rate_date, sell as usd_vnd_sell
    from {{ ref('fct_exchange_rates_daily') }}
    where currency_code = 'USD'

),

joined as (

    -- INNER JOIN: chỉ giữ ngày có ĐỦ cả 3 nguồn. Thiếu một nguồn thì không tính
    -- được chênh lệch, giữ lại dòng đó chỉ gây hiểu nhầm trên dashboard.
    select
        sjc.price_date,
        sjc.close_sell                                                    as sjc_sell_vnd_per_luong,
        sjc.close_buy                                                     as sjc_buy_vnd_per_luong,
        world.usd_per_troy_oz,
        usd.usd_vnd_sell,
        round(
            world.usd_per_troy_oz * usd.usd_vnd_sell
            * {{ var('grams_per_luong') }} / {{ var('grams_per_troy_oz') }}
        )                                                                 as world_vnd_per_luong
    from sjc
    inner join world on world.price_date = sjc.price_date
    inner join usd   on usd.rate_date    = sjc.price_date

)

select
    *,
    sjc_sell_vnd_per_luong - world_vnd_per_luong                                   as premium_vnd,
    round(100.0 * (sjc_sell_vnd_per_luong / nullif(world_vnd_per_luong, 0) - 1), 2) as premium_pct
from joined
