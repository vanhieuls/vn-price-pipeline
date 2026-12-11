{#
  GENERIC TEST: giá trị phải khớp biểu thức chính quy (regex) của Postgres.
  Ví dụ mã tiền tệ: '^[A-Z]{3}$' = đúng 3 chữ cái in hoa.
  Toán tử "!~" của Postgres = "KHÔNG khớp regex".

  BẪY: ghép thẳng '{{ pattern }}' vào SQL thì pattern chứa dấu nháy đơn (vd "^[^']+$")
  sẽ làm hỏng câu lệnh. Luôn ESCAPE giá trị trước khi nhét vào chuỗi SQL: trong SQL,
  một dấu ' được viết thành hai dấu ''. (Bản đầu quên escape; code review bắt được.)
#}
{% test matches_regex(model, column_name, pattern) %}

select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null
  and {{ column_name }} !~ '{{ pattern | replace("'", "''") }}'

{% endtest %}
