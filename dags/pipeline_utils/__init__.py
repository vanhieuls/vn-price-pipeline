"""Code dùng chung cho các DAG.

TẠI SAO tách ra package riêng?
  - Các DAG đều cần: gọi API, ghi bảng raw, tính "ngày dữ liệu", gửi cảnh báo.
    Viết một lần ở đây, DAG chỉ việc import => sửa lỗi một chỗ là xong.
  - File DAG ngắn gọn, đọc vào là thấy ngay luồng chạy.

Thư mục dags/ được Airflow thêm vào sys.path, nên import được bằng
`from pipeline_utils import ...`. File `.airflowignore` bảo Airflow đừng tìm
DAG trong thư mục này (đỡ tốn công parse).
"""
