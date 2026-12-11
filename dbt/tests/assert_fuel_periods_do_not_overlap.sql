{#
  SINGULAR TEST cho bảng khoảng hiệu lực (SCD): các khoảng của CÙNG một sản phẩm
  không được CHỒNG LÊN NHAU. Chồng nhau => một ngày có 2 mức giá => mọi phép join
  theo ngày sẽ nhân đôi dòng, số liệu sai mà khó phát hiện.

  Hai khoảng [a_from, a_to] và [b_from, b_to] chồng nhau khi:
      a_from <= b_to  VÀ  b_from <= a_to
  (valid_to NULL = đang hiệu lực = coi như kéo dài đến vô tận)
#}
select
    a.product_code,
    a.valid_from as a_from, a.valid_to as a_to,
    b.valid_from as b_from, b.valid_to as b_to
from {{ ref('fct_fuel_price_periods') }} a
join {{ ref('fct_fuel_price_periods') }} b
  on  a.product_code = b.product_code
  and a.valid_from < b.valid_from
  and coalesce(a.valid_to, 'infinity'::date) >= b.valid_from
