{#
  GENERIC TEST tự viết: tổ hợp nhiều cột phải là duy nhất.

  Cách dbt hiểu một test: câu SELECT trả về các dòng VI PHẠM.
    0 dòng  => PASS
    >0 dòng => FAIL (hoặc WARN nếu severity: warn)

  "Generic" = viết 1 lần, dùng cho nhiều model qua file .yml:
      data_tests:
        - unique_combination:
            arguments:
              columns: [rate_date, currency_code]
#}
{% test unique_combination(model, columns) %}

select
    {{ columns | join(', ') }},
    count(*) as so_lan_xuat_hien
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1

{% endtest %}
