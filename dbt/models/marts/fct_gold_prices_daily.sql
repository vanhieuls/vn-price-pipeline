{#
  MART giá vàng theo ngày: gom NHIỀU lần cập nhật trong ngày thành 1 dòng/ngày,
  giống nến chứng khoán: giá mở cửa, cao nhất, thấp nhất, đóng cửa.

  Chỉ giữ khu vực TP.HCM và 2 loại phổ biến nhất (giá các khu vực của PNJ
  hiện giống nhau; muốn thêm loại khác thì sửa danh sách bên dưới).
#}

with prices as (

    select
        (updated_at at time zone 'Asia/Ho_Chi_Minh')::date as price_date,
        gold_type,
        updated_at,
        buy_vnd_per_luong,
        sell_vnd_per_luong
    from {{ ref('stg_pnj__gold_prices') }}
    where location_name = 'TPHCM'
      and gold_type in ('SJC', 'PNJ')

),

ranked as (

    select
        *,
        row_number() over (partition by price_date, gold_type order by updated_at asc)  as rn_first,
        row_number() over (partition by price_date, gold_type order by updated_at desc) as rn_last
    from prices

),

daily as (

    select
        price_date,
        gold_type,
        max(case when rn_first = 1 then sell_vnd_per_luong end) as open_sell,
        max(sell_vnd_per_luong)                                 as high_sell,
        min(sell_vnd_per_luong)                                 as low_sell,
        max(case when rn_last = 1 then sell_vnd_per_luong end)  as close_sell,
        max(case when rn_last = 1 then buy_vnd_per_luong end)   as close_buy,
        count(*)                                                as num_updates
    from ranked
    group by price_date, gold_type

)

select
    price_date,
    gold_type,
    open_sell,
    high_sell,
    low_sell,
    close_sell,
    close_buy,
    close_sell - close_buy                                                       as spread,
    num_updates,
    close_sell - lag(close_sell) over w                                          as close_sell_change,
    round(100.0 * (close_sell / nullif(lag(close_sell) over w, 0) - 1), 4)       as close_sell_change_pct
from daily
window w as (partition by gold_type order by price_date)
