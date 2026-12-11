{#
  STAGING tỷ giá VCB: biến JSON gốc thành bảng, MỖI DÒNG = 1 ngoại tệ / 1 ngày.

  Quy ước tên: stg_<nguồn>__<đối tượng>  (2 dấu gạch dưới ngăn nguồn và đối tượng)

  Việc của staging (và CHỈ những việc này):
    1. Loại trùng   : 1 ngày có thể được lấy nhiều lần -> giữ bản MỚI NHẤT
    2. Bung JSON    : mảng "Data" -> nhiều dòng
    3. Đổi kiểu     : chuỗi -> numeric/date, đặt tên cột rõ nghĩa (snake_case)
  KHÔNG tính toán nghiệp vụ (% thay đổi, trung bình...) — để dành cho marts.
#}

with raw as (

    select * from {{ source('vcb', 'exchange_rates') }}

),

-- 1) Loại trùng: đánh số các lần lấy của cùng 1 ngày, mới nhất = 1.
latest_per_day as (

    select *
    from (
        select
            raw.*,
            row_number() over (
                partition by request_date
                order by fetched_at desc
            ) as rn
        from raw
    ) ranked
    where rn = 1

),

-- 2) Bung mảng JSON: mỗi phần tử trong payload->'Data' thành 1 dòng.
--    "cross join lateral" = với MỖI dòng bên trái, chạy hàm bên phải.
flattened as (

    select
        d.request_date,
        d.fetched_at,
        (d.payload ->> 'UpdatedDate')::timestamptz as source_updated_at,
        item
    from latest_per_day d
    cross join lateral jsonb_array_elements(d.payload -> 'Data') as item

)

-- 3) Đổi kiểu + đặt tên cột.
select
    request_date                                         as rate_date,
    upper(item ->> 'currencyCode')                       as currency_code,
    item ->> 'currencyName'                              as currency_name,
    -- VCB ghi "0.00" khi KHÔNG mua tiền mặt loại này => đổi thành NULL
    -- (0 nghĩa là "giá bằng 0", NULL nghĩa là "không có giá" — khác nhau!)
    nullif({{ decimal_to_numeric("item ->> 'cash'") }}, 0)     as buy_cash,
    nullif({{ decimal_to_numeric("item ->> 'transfer'") }}, 0) as buy_transfer,
    nullif({{ decimal_to_numeric("item ->> 'sell'") }}, 0)     as sell,
    source_updated_at,
    fetched_at
from flattened
