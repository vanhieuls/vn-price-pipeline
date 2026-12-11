{#
  STAGING giá dầu Brent: 1 dòng = 1 ngày giao dịch.

  ĐIỂM KHÁC QUAN TRỌNG khi loại trùng:
  Mỗi lần chạy lấy cửa sổ 14 ngày => cùng một ngày quan sát (obs_date) xuất hiện
  trong NHIỀU bản ghi raw khác nhau. Vì vậy phải loại trùng theo obs_date (ngày của
  DỮ LIỆU), chứ không theo request_date (ngày của LẦN LẤY) như các nguồn khác.
  Bản lấy sau cùng thắng: FRED đôi khi sửa lại số liệu cũ (revision).
#}

with observations as (

    select
        r.fetched_at,
        (obs ->> 'date')::date  as obs_date,
        obs ->> 'value'         as value_text
    from {{ source('fred', 'brent_oil') }} r
    cross join lateral jsonb_array_elements(r.payload -> 'observations') as obs

),

latest_per_obs_date as (

    select
        *,
        row_number() over (partition by obs_date order by fetched_at desc) as rn
    from observations

)

select
    obs_date,
    {{ decimal_to_numeric('value_text') }} as usd_per_barrel,
    fetched_at
from latest_per_obs_date
where rn = 1
  -- Ngày không giao dịch (lễ): tài liệu cũ của FRED ghi ".", thực tế CSV hiện tại để
  -- TRỐNG "" (phát hiện nhờ test not_null FAIL 14 dòng khi xây dự án!). Bỏ cả hai.
  -- Chỉ bỏ ĐÚNG 2 giá trị "không có dữ liệu" đã biết. Giá trị lạ khác vẫn đi tiếp
  -- => macro trả NULL => test not_null báo động. Đừng lọc kiểu "where value is not null"
  -- vì sẽ nuốt luôn cả lỗi định dạng thật.
  and trim(value_text) not in ('', '.')
