{#
  Chuyển chuỗi số từ API sang kiểu numeric một cách AN TOÀN.

  TẠI SAO không viết thẳng `cot::numeric`?
  Nếu nguồn trả về "-", "" hoặc "N/A" thì ép kiểu sẽ lỗi và CẢ model vỡ.
  Ở đây: chuỗi đúng định dạng mới ép kiểu, sai định dạng => NULL.
  Sau đó test not_null sẽ BÁO cho mình biết có giá trị lạ, thay vì sập pipeline.

  Mỗi nguồn ghi số một kiểu khác nhau:
    VCB : "26132.00"  -> dấu chấm là phần THẬP PHÂN
    PNJ : "134.500"   -> dấu chấm là dấu phân cách HÀNG NGHÌN (= 134500)
  => cần 2 macro riêng. Nhầm kiểu là sai lệch 1000 lần!
#}

{# Số kiểu quốc tế: 26132.00, 162.8 #}
{% macro decimal_to_numeric(expr) -%}
    case
        when trim({{ expr }}) ~ '^-?[0-9]+(\.[0-9]+)?$' then trim({{ expr }})::numeric
    end
{%- endmacro %}

{# Số kiểu Việt Nam: 134.500 hoặc 1.234.567 (dấu chấm ngăn hàng nghìn) #}
{% macro vn_thousands_to_numeric(expr) -%}
    case
        when trim({{ expr }}) ~ '^[0-9]{1,3}(\.[0-9]{3})*$' then replace(trim({{ expr }}), '.', '')::numeric
    end
{%- endmacro %}
