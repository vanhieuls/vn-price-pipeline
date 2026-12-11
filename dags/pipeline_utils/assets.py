"""Airflow Assets: "tín hiệu" giữa các DAG (Giai đoạn 6).

Task nào khai báo `outlets=[ASSET]` thì khi task đó THÀNH CÔNG, Airflow ghi một
"asset event". DAG nào có `schedule=ASSET` sẽ được kích hoạt bởi event đó.

TẠI SAO thay cho lịch giờ cố định?
Bản đầu, analytics_marts chạy cố định lúc 21:00 và "hi vọng" fuel_prices (20:00) đã
xong. Nhưng fuel_prices có retry với backoff + timeout 10 phút/lần => có thể kéo
qua 21:00 => bảng tổng quan thiếu giá xăng hôm đó tới tận tối hôm sau.
(Code review bắt được.) Dựa vào giờ để đoán thứ tự = điều phối "theo hi vọng".
Asset = "chạy KHI dữ liệu thật sự đã sẵn sàng".

Tên asset chỉ là nhãn để nối các DAG với nhau; chúng không tự kiểm tra bảng.
"""

from airflow.sdk import Asset

# Mỗi asset = "các bảng marts của một nguồn vừa được build lại xong".
VCB_MARTS = Asset(name="marts_vcb")
GOLD_MARTS = Asset(name="marts_gold")
FUEL_MARTS = Asset(name="marts_fuel")
