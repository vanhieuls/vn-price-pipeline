{#
  MART TỔNG QUAN THỊ TRƯỜNG: 1 dòng = 1 ngày, mỗi cột = 1 chỉ số từ một nguồn.

  Bảng "rộng" (wide) này là thứ dashboard thích nhất: 1 câu SELECT đơn giản là vẽ
  được mọi đường lên cùng một biểu đồ, và tính được tương quan giữa các chỉ số.

  Xương sống = dim_date (đủ mọi ngày). Mỗi chỉ số gắn vào bằng as_of() => cuối tuần,
  ngày lễ vẫn có giá trị gần nhất (tối đa max_carry_forward_days ngày).
  Chỉ lấy từ ngày đầu tiên có tỷ giá trở đi, để không có hàng trăm dòng rỗng đầu bảng.
#}

with calendar as (

    select *
    from {{ ref('dim_date') }}
    where date_day >= (select min(rate_date) from {{ ref('fct_exchange_rates_daily') }})

),

joined as (

    select
        d.date_day,
        d.is_weekend,
        usd.usd_vnd_sell,
        eur.eur_vnd_sell,
        sjc.sjc_sell_vnd_per_luong,
        ring.ring_sell_vnd_per_luong,
        wg.world_gold_usd_per_oz,
        fuel.ron95_vnd_per_liter,
        brent.brent_usd_per_barrel
    from calendar d
    {{ as_of(ref('fct_exchange_rates_daily'), 'rate_date', ['sell as usd_vnd_sell'], 'd.date_day', 'usd', "currency_code = 'USD'") }}
    {{ as_of(ref('fct_exchange_rates_daily'), 'rate_date', ['sell as eur_vnd_sell'], 'd.date_day', 'eur', "currency_code = 'EUR'") }}
    {{ as_of(ref('fct_gold_prices_daily'), 'price_date', ['close_sell as sjc_sell_vnd_per_luong'], 'd.date_day', 'sjc', "gold_type = 'SJC'") }}
    {# Loại "PNJ" trong dữ liệu có giá trùng Nhẫn Trơn PNJ 999.9 => dùng làm đại diện vàng nhẫn. #}
    {{ as_of(ref('fct_gold_prices_daily'), 'price_date', ['close_sell as ring_sell_vnd_per_luong'], 'd.date_day', 'ring', "gold_type = 'PNJ'") }}
    {{ as_of(ref('stg_currency_api__world_gold'), 'price_date', ['usd_per_troy_oz as world_gold_usd_per_oz'], 'd.date_day', 'wg') }}
    {{ as_of(ref('fct_fuel_prices_daily'), 'price_date', ['price_zone1_vnd_per_liter as ron95_vnd_per_liter'], 'd.date_day', 'fuel', "product_code = 'RON95_V'") }}
    {{ as_of(ref('stg_fred__brent_oil'), 'obs_date', ['usd_per_barrel as brent_usd_per_barrel'], 'd.date_day', 'brent') }}

)

select
    *,
    round(world_gold_usd_per_oz * usd_vnd_sell
          * {{ var('grams_per_luong') }} / {{ var('grams_per_troy_oz') }})       as world_gold_vnd_per_luong,
    -- Vàng miếng SJC đắt hơn vàng thế giới bao nhiêu %
    round(100.0 * (sjc_sell_vnd_per_luong
          / nullif(world_gold_usd_per_oz * usd_vnd_sell
                   * {{ var('grams_per_luong') }} / {{ var('grams_per_troy_oz') }}, 0) - 1), 2)
                                                                                 as sjc_premium_pct,
    -- Vàng miếng SJC đắt hơn vàng nhẫn bao nhiêu (đồng/lượng)
    sjc_sell_vnd_per_luong - ring_sell_vnd_per_luong                             as sjc_vs_ring_gap_vnd,
    -- "Sức mua": 1 lượng SJC đổi được bao nhiêu lít xăng RON 95
    round(sjc_sell_vnd_per_luong / nullif(ron95_vnd_per_liter, 0))               as liters_ron95_per_luong_sjc
from joined
