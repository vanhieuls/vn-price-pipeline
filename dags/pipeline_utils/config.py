"""Hằng số dùng chung. Đổi ở đây => mọi DAG đổi theo."""

VN_TZ = "Asia/Ho_Chi_Minh"

# Phải trùng với tên trong biến môi trường AIRFLOW_CONN_WAREHOUSE
# (Airflow tự chuyển AIRFLOW_CONN_WAREHOUSE -> conn_id "warehouse").
WAREHOUSE_CONN_ID = "warehouse"

# Thư mục project dbt bên trong container (được mount từ ./dbt).
DBT_DIR = "/opt/airflow/dbt"

# Pool 1 slot được tạo trong airflow-init (docker-compose.yml).
DBT_POOL = "dbt_pool"

# Tự giới thiệu khi gọi API: lịch sự với nguồn dữ liệu, và giúp họ
# liên hệ nếu bạn gọi quá nhiều. Không giả danh trình duyệt.
HTTP_USER_AGENT = "vn-price-pipeline/1.0 (learning project)"
