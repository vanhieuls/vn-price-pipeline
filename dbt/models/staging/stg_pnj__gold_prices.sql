{#
  STAGING giá vàng PNJ: MỖI DÒNG = 1 lần cập nhật giá của 1 loại vàng tại 1 khu vực.

  Cấu trúc JSON lồng 3 tầng:
    locations[]            (TPHCM, Hà Nội, ...)
      └─ gold_type[]       (SJC, PNJ, ...)
           └─ data[]       ({gia_mua, gia_ban, updated_at}, ...)
  => cần 3 lần "cross join lateral" để bung hết.

  Đơn vị: PNJ ghi "134.500" = 134.500 nghìn đồng/lượng = 134.500.000 đ/lượng.
  Ta đổi hết về ĐỒNG/LƯỢNG cho dễ so sánh với các nguồn khác.
#}

with latest_per_day as (

    select *
    from (
        select
            r.*,
            row_number() over (partition by request_date order by fetched_at desc) as rn
        from {{ source('pnj', 'gold_prices') }} r
    ) ranked
    where rn = 1

),

flattened as (

    select
        d.request_date,
        d.fetched_at,
        loc ->> 'name'  as location_name,
        gt  ->> 'name'  as gold_type,
        p               as price
    from latest_per_day d
    cross join lateral jsonb_array_elements(d.payload -> 'locations') as loc
    cross join lateral jsonb_array_elements(loc -> 'gold_type')       as gt
    cross join lateral jsonb_array_elements(gt -> 'data')             as p

)

select
    request_date,
    location_name,
    gold_type,
    -- Bẫy múi giờ: "27/11/2026 07:20:08" là giờ VN nhưng KHÔNG ghi múi giờ.
    -- to_timestamp() hiểu theo múi giờ của phiên Postgres (thường là UTC) => lệch 7 tiếng!
    -- Cách đúng: parse thành timestamp "trơn" rồi khẳng định nó là giờ VN.
    (to_timestamp(price ->> 'updated_at', 'DD/MM/YYYY HH24:MI:SS')::timestamp)
        at time zone 'Asia/Ho_Chi_Minh'                                     as updated_at,
    {{ vn_thousands_to_numeric("price ->> 'gia_mua'") }} * 1000             as buy_vnd_per_luong,
    {{ vn_thousands_to_numeric("price ->> 'gia_ban'") }} * 1000             as sell_vnd_per_luong,
    fetched_at
from flattened
