{#
  MART TỔNG KẾT THEO THÁNG: 1 dòng = 1 chỉ số / 1 tháng.
  Trả lời nhanh: "tháng này USD tăng bao nhiêu %? giá vàng dao động trong khoảng nào?"

  KỸ THUẬT UNPIVOT (xoay cột thành dòng):
    bảng rộng : date | usd | sjc | ron95 ...          (mỗi chỉ số 1 CỘT)
    bảng dài  : date | metric | value                 (mỗi chỉ số 1 DÒNG)
  Dạng dài thì chỉ cần MỘT câu GROUP BY cho mọi chỉ số, thêm chỉ số mới không phải
  viết thêm cột. "cross join lateral (values ...)" là cách unpivot gọn nhất trong Postgres.
#}

with overview as (

    select * from {{ ref('fct_market_overview_daily') }}

),

long_format as (

    select
        date_trunc('month', o.date_day)::date as month_start,
        o.date_day,
        m.metric,
        m.unit,
        m.value
    from overview o
    cross join lateral (
        values
            ('usd_vnd_sell',               'VND',          o.usd_vnd_sell::numeric),
            ('eur_vnd_sell',               'VND',          o.eur_vnd_sell::numeric),
            ('sjc_sell_vnd_per_luong',     'VND/lượng',    o.sjc_sell_vnd_per_luong::numeric),
            ('ring_sell_vnd_per_luong',    'VND/lượng',    o.ring_sell_vnd_per_luong::numeric),
            ('world_gold_usd_per_oz',      'USD/oz',       o.world_gold_usd_per_oz::numeric),
            ('sjc_premium_pct',            '%',            o.sjc_premium_pct::numeric),
            ('ron95_vnd_per_liter',        'VND/lít',      o.ron95_vnd_per_liter::numeric),
            ('brent_usd_per_barrel',       'USD/thùng',    o.brent_usd_per_barrel::numeric)
    ) as m(metric, unit, value)
    where m.value is not null

)

select
    month_start,
    metric,
    unit,
    count(*)                                         as days_with_data,
    min(value)                                       as min_value,
    max(value)                                       as max_value,
    round(avg(value), 2)                             as avg_value,
    -- Giá đầu tháng / cuối tháng: lấy phần tử đầu của mảng đã sắp xếp theo ngày.
    (array_agg(value order by date_day asc))[1]      as first_value,
    (array_agg(value order by date_day desc))[1]     as last_value,
    -- Thay đổi tuyệt đối (cuối tháng - đầu tháng). Với chỉ số vốn đã là % (sjc_premium_pct)
    -- thì ĐỌC CỘT NÀY (đơn vị: điểm phần trăm), đừng đọc change_pct — "% thay đổi của
    -- một con số %" (vd 14% -> 18% là "+28,9%") rất dễ gây hiểu nhầm.
    (array_agg(value order by date_day desc))[1]
        - (array_agg(value order by date_day asc))[1] as change_abs,
    round(100.0 * ((array_agg(value order by date_day desc))[1]
                 / nullif((array_agg(value order by date_day asc))[1], 0) - 1), 2)
                                                     as change_pct,
    -- Biên độ dao động trong tháng so với giá trung bình
    round(100.0 * (max(value) - min(value)) / nullif(avg(value), 0), 2)
                                                     as range_pct_of_avg
from long_format
group by month_start, metric, unit
