{#
  STAGING giá vàng thế giới: MỖI DÒNG = 1 ngày.

  payload->'xau' chứa giá 1 troy ounce vàng (XAU) quy ra ~300 loại tiền.
  Ta chỉ lấy USD — vì giá vàng thế giới được niêm yết bằng USD, và sẽ quy sang
  VND bằng tỷ giá Vietcombank (thống nhất một nguồn tỷ giá cho cả dự án).
#}

with latest_per_day as (

    select *
    from (
        select
            r.*,
            row_number() over (partition by request_date order by fetched_at desc) as rn
        from {{ source('currency_api', 'world_gold') }} r
    ) ranked
    where rn = 1

)

select
    (payload ->> 'date')::date                  as price_date,
    (payload -> 'xau' ->> 'usd')::numeric       as usd_per_troy_oz,
    source_url,
    fetched_at
from latest_per_day
