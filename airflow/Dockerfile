# =============================================================================
# Image Airflow = image chính thức 3.4.0 + dbt (project dbt vn_prices).
#
# Build 1 lần vào image thay vì _PIP_ADDITIONAL_REQUIREMENTS: biến đó cài lại
# thư viện MỖI LẦN container khởi động, chậm và hỏng khi PyPI lỗi mạng.
# =============================================================================

FROM apache/airflow:3.4.0

USER root

COPY airflow/requirements-dbt.txt /tmp/requirements-dbt.txt

# dbt nằm trong virtualenv riêng: Airflow và dbt dùng chung nhiều thư viện
# (jinja2, protobuf, sqlparse...) nhưng đòi phiên bản khác nhau.
# ln -s để gõ `dbt` ở đâu trong container cũng được.
RUN python -m venv /opt/dbt_venv \
 && /opt/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt \
 && ln -s /opt/dbt_venv/bin/dbt /usr/local/bin/dbt \
 && rm /tmp/requirements-dbt.txt

USER airflow
