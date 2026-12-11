{#
  Ghi đè cách dbt đặt tên schema.

  MẶC ĐỊNH dbt ghép: <schema trong profile>_<+schema của model>
    => model staging sẽ nằm ở schema "analytics_staging" (rất hay gây bối rối:
       "sao tôi tìm không thấy schema staging?").

  Macro này đổi thành: có +schema thì dùng ĐÚNG tên đó (staging, marts),
  không có thì dùng schema trong profile.

  (Dự án thật nhiều người dùng chung một DB thường GIỮ cách mặc định để mỗi
  người có schema riêng không đè lên nhau. Dự án cá nhân thì gọn tên hơn.)
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
