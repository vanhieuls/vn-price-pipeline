{#
  AS-OF JOIN: với mỗi ngày X, lấy dòng MỚI NHẤT có ngày <= X của một bảng khác.

  TẠI SAO cần?
  Các nguồn có lịch khác nhau: tỷ giá có mọi ngày, vàng PNJ nghỉ Chủ nhật, dầu Brent
  nghỉ cuối tuần và về chậm cả tuần. JOIN bằng "ngày = ngày" => cuối tuần toàn NULL,
  biểu đồ đứt đoạn. As-of join = "giá đang hiệu lực tại ngày X" (carry forward).

  An toàn: chỉ mang sang tối đa var('max_carry_forward_days') ngày. Nguồn chết cả tháng
  thì trả NULL, chứ không lặp mãi một con số cũ khiến người xem tưởng giá đứng yên.
  Luôn trả kèm cột <alias>_as_of_date để biết con số thật ra là của ngày nào.

  Cách dùng (trong FROM ... của một model):
      from {{ ref('dim_date') }} d
      {{ as_of(ref('fct_exchange_rates_daily'), 'rate_date', ['sell as usd_vnd_sell'],
               'd.date_day', 'usd', "currency_code = 'USD'") }}
  => thêm được các cột usd.usd_vnd_sell, usd.usd_as_of_date
#}
{% macro as_of(relation, date_column, value_columns, target_date, alias, where=none) %}
left join lateral (
    select
        {{ date_column }} as {{ alias }}_as_of_date,
        {{ value_columns | join(', ') }}
    from {{ relation }}
    where {{ date_column }} <= {{ target_date }}
      and {{ date_column }} > {{ target_date }} - {{ var('max_carry_forward_days') }}
      {% if where %}and {{ where }}{% endif %}
    order by {{ date_column }} desc
    limit 1
) as {{ alias }} on true
{% endmacro %}
