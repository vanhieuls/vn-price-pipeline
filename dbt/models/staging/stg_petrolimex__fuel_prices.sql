{#
  STAGING giá xăng: 1 dòng = 1 sản phẩm / 1 lần chụp (1 ngày).

  Khác với vàng/tỷ giá: Python đã bóc HTML thành JSON {"rows": [{product, zone1, zone2}]},
  staging chỉ việc bung mảng, đổi kiểu, và gắn MÃ sản phẩm từ seed fuel_products.

  TẠI SAO cần mã sản phẩm?
  Tên sản phẩm do Nhà nước quy định và ĐÃ TỪNG ĐỔI (vd "RON 95-IV" -> "E10 RON 95 mức 5"
  khi áp dụng xăng E10). Phân tích theo tên => đổi tên là đứt mạch lịch sử.
  Phân tích theo mã ổn định (RON95_V) => chỉ cần thêm 1 dòng ánh xạ vào seed.
#}

with latest_per_day as (

    select *
    from (
        select
            r.*,
            row_number() over (partition by request_date order by fetched_at desc) as rn
        from {{ source('petrolimex', 'fuel_prices') }} r
    ) ranked
    where rn = 1

),

flattened as (

    select
        d.request_date              as snapshot_date,
        d.payload ->> 'page_updated_at' as page_updated_at_text,
        row_data ->> 'product'      as product_name,
        row_data ->> 'zone1'        as zone1_text,
        row_data ->> 'zone2'        as zone2_text,
        d.fetched_at
    from latest_per_day d
    cross join lateral jsonb_array_elements(d.payload -> 'rows') as row_data

)

select
    f.snapshot_date,
    -- LEFT JOIN: sản phẩm chưa có trong seed vẫn giữ lại, nhưng product_code = NULL
    -- => test not_null báo lỗi => mình biết phải cập nhật seed. (INNER JOIN sẽ làm
    -- sản phẩm mới BIẾN MẤT âm thầm — tệ hơn nhiều.)
    p.product_code,
    f.product_name,
    p.fuel_group,
    -- Giá xăng ghi kiểu VN "21.050" = 21.050 đồng/lít (dấu chấm ngăn hàng nghìn)
    {{ vn_thousands_to_numeric('f.zone1_text') }} as price_zone1_vnd_per_liter,
    {{ vn_thousands_to_numeric('f.zone2_text') }} as price_zone2_vnd_per_liter,
    (to_timestamp(f.page_updated_at_text, 'HH24:MI:SS DD/MM/YYYY')::timestamp)
        at time zone 'Asia/Ho_Chi_Minh'           as page_updated_at,
    f.fetched_at
from flattened f
left join {{ ref('fuel_products') }} p
    on p.product_name = f.product_name
