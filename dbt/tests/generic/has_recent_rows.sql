{#
  GENERIC TEST: bảng phải có dữ liệu GẦN ĐÂY (trong max_age_days ngày, tính theo giờ VN).

  TẠI SAO cần, khi đã có not_null / unique?
  Các test đó đều PASS trên một bảng RỖNG (0 dòng thì không có dòng nào vi phạm!).
  Mart lọc theo chuỗi cứng (location_name = 'TPHCM', gold_type = 'SJC'...) mà nguồn đổi
  tên => mart rỗng âm thầm, mọi test vẫn xanh, dashboard trống trơn.
  (Lỗ hổng này do code review phát hiện.) Test này bắt cả 2 trường hợp:
  bảng rỗng (max = NULL) và bảng ngừng cập nhật (max quá cũ).

  Mặc định severity WARN để không chặn pipeline khi bạn mới backfill dữ liệu cũ.
  DAG data_freshness_check chạy nó với --warn-error => thành ERROR => có cảnh báo.
#}
{% test has_recent_rows(model, date_column, max_age_days) %}

{{ config(severity = 'warn', tags = ['recency']) }}

select
    max({{ date_column }})                                         as latest_date,
    (now() at time zone 'Asia/Ho_Chi_Minh')::date                  as today_vn,
    {{ max_age_days }}                                             as max_age_days
from {{ model }}
having max({{ date_column }}) is null
    or max({{ date_column }}) < (now() at time zone 'Asia/Ho_Chi_Minh')::date - {{ max_age_days }}

{% endtest %}
