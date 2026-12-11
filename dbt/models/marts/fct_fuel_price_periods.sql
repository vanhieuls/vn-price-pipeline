{#
  MART giá xăng dạng "KHOẢNG HIỆU LỰC" (kiểu SCD loại 2 — Slowly Changing Dimension).
  1 dòng = 1 mức giá của 1 sản phẩm, có hiệu lực từ valid_from đến valid_to.

  TẠI SAO không lưu mỗi ngày 1 dòng như tỷ giá?
  Giá xăng chỉ đổi theo kỳ điều hành (~1 tuần/lần). 30 lần chụp có thể chỉ là
  4 mức giá. Lưu dạng khoảng thì gọn, và trả lời đúng câu hỏi nghiệp vụ:
  "giá đã đổi bao nhiêu lần, mỗi lần tăng/giảm bao nhiêu, giữ được bao lâu?"

  KỸ THUẬT "GAPS AND ISLANDS" (đảo và khoảng trống) — 3 bước:

    ngày     giá     (1) đổi giá?  (2) cộng dồn = mã đảo
    01/11   20.500        1               1   ┐ đảo 1
    02/11   20.500        0               1   ┘
    03/11   21.050        1               2   ┐
    04/11   21.050        0               2   │ đảo 2
    05/11   21.050        0               2   ┘
    06/11   20.800        1               3   ] đảo 3

    (3) GROUP BY mã đảo => mỗi đảo = 1 khoảng giá, valid_from = ngày nhỏ nhất.

  HẠN CHẾ cần biết: valid_from là ngày MÌNH CHỤP được giá mới, không phải giờ
  Bộ Công Thương công bố. Máy tắt 3 ngày => thay đổi bị ghi nhận trễ 3 ngày.
#}

with snapshots as (

    select snapshot_date, product_code, product_name, price_zone1_vnd_per_liter, price_zone2_vnd_per_liter
    from {{ ref('stg_petrolimex__fuel_prices') }}
    where product_code is not null

),

-- (1) Đánh dấu dòng nào giá KHÁC dòng ngay trước (cùng sản phẩm).
-- "is distinct from" thay cho "<>": so sánh an toàn với NULL (dòng đầu tiên lag = NULL
-- => "<>" trả NULL (không rõ), còn "is distinct from" trả TRUE => tính là đổi giá).
flagged as (

    select
        *,
        case
            when lag(price_zone1_vnd_per_liter) over w is distinct from price_zone1_vnd_per_liter
              or lag(price_zone2_vnd_per_liter) over w is distinct from price_zone2_vnd_per_liter
            then 1 else 0
        end as is_price_change
    from snapshots
    window w as (partition by product_code order by snapshot_date)

),

-- (2) Cộng dồn cờ đổi giá => mọi ngày cùng một mức giá liên tiếp có chung period_no.
numbered as (

    select
        *,
        sum(is_price_change) over (partition by product_code order by snapshot_date) as period_no
    from flagged

),

-- (3) Gom mỗi đảo thành 1 dòng.
periods as (

    select
        product_code,
        period_no,
        max(product_name)               as product_name,
        min(snapshot_date)              as valid_from,
        max(snapshot_date)              as last_seen_date,
        count(*)                        as snapshot_count,
        max(price_zone1_vnd_per_liter)  as price_zone1_vnd_per_liter,
        max(price_zone2_vnd_per_liter)  as price_zone2_vnd_per_liter
    from numbered
    group by product_code, period_no

)

select
    product_code,
    product_name,
    period_no,
    valid_from,
    -- Khoảng hiện tại kết thúc 1 ngày trước khi khoảng tiếp theo bắt đầu.
    -- Khoảng cuối cùng (giá đang áp dụng) có valid_to = NULL.
    (lead(valid_from) over w - 1)                                as valid_to,
    lead(valid_from) over w is null                              as is_current,
    last_seen_date,
    snapshot_count,
    price_zone1_vnd_per_liter,
    price_zone2_vnd_per_liter,
    price_zone1_vnd_per_liter - lag(price_zone1_vnd_per_liter) over w as change_vnd,
    round(100.0 * (price_zone1_vnd_per_liter / nullif(lag(price_zone1_vnd_per_liter) over w, 0) - 1), 2)
                                                                 as change_pct
from periods
window w as (partition by product_code order by valid_from)
