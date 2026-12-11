{#
  GENERIC TEST: giá trị phải > 0. Giá, tỷ giá mà <= 0 chắc chắn là dữ liệu hỏng.
  NULL được bỏ qua (muốn cấm NULL thì thêm test not_null riêng) — tách bạch
  2 ý "không được thiếu" và "không được âm" giúp đọc báo lỗi dễ hiểu hơn.
#}
{% test positive(model, column_name) %}

select {{ column_name }}
from {{ model }}
where {{ column_name }} <= 0

{% endtest %}
