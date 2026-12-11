{#
  BẢNG LỊCH (date dimension / date spine): mỗi ngày 1 dòng, không phụ thuộc nguồn nào.

  TẠI SAO cần?
  Muốn ghép nhiều nguồn theo ngày thì phải có một "xương sống" chứa ĐỦ mọi ngày.
  Lấy ngày từ một nguồn (vd tỷ giá) làm xương sống => ngày nguồn đó thiếu thì
  mọi nguồn khác cũng mất theo. Bảng lịch tự sinh thì không bao giờ thiếu ngày.
  Kèm sẵn các thuộc tính hay dùng khi lọc/gom nhóm: năm, tháng, thứ, cuối tuần...
#}

select
    d::date                                  as date_day,
    extract(year    from d)::int             as year,
    extract(month   from d)::int             as month,
    date_trunc('month', d)::date             as month_start,
    extract(isodow  from d)::int             as iso_weekday,   -- 1 = Thứ 2 ... 7 = Chủ nhật
    extract(week    from d)::int             as iso_week,
    extract(isodow  from d) in (6, 7)        as is_weekend,
    to_char(d, 'YYYY-MM')                    as year_month
from generate_series(
    '{{ var("calendar_start_date") }}'::date,
    -- BẪY MÚI GIỜ: current_date tính theo múi giờ của phiên Postgres (UTC). Từ 00:00
    -- đến 07:00 sáng giờ VN, UTC vẫn là "hôm qua" => bảng lịch thiếu mất hôm nay.
    -- (Bug này xảy ra thật khi xây dự án: giá xăng chụp ngày 30/11 không lên bảng
    -- tổng quan vì lịch chỉ đến 29/11.) Luôn quy "hôm nay" về giờ VN.
    (now() at time zone 'Asia/Ho_Chi_Minh')::date,
    interval '1 day'
) as d
