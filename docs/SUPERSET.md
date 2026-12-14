# Dashboard ngân hàng trên Apache Superset

Mở [Tổng quan điều hành](http://localhost:8088/superset/dashboard/executive-summary/) khi Docker đang chạy. Tài khoản quản trị của stack demo là `admin`. Mật khẩu thiết lập lần đầu theo `SUPERSET_ADMIN_PASSWORD` trong `docker/.env`. Giữ nguyên chính sách đăng nhập khi chia sẻ dashboard.

## Cách đọc

Sáu dashboard sử dụng bốn dataset ảo đọc trực tiếp từ Trino qua kết nối `Trino (Lakehouse)`, catalog `iceberg`, schema `serving`. Chọn giá trị ở thanh bên, bấm **Apply filters** và dùng **Clear all** để xóa bộ lọc. Các nút trên đầu trang chuyển giữa các dashboard, mỗi trang có bộ lọc riêng.

**Ngày chốt** là ngày công bố của bảng hiện hành. Bộ lọc **Thời gian giao dịch** giới hạn ngày phát sinh bên trong snapshot đó. Dữ liệu mới phụ thuộc vào DAG dbt Serving. Khi vừa công bố lại, hãy làm mới biểu đồ để tránh xem kết quả trong cache.

| Dashboard | Nguồn Serving | Chỉ tiêu chính |
| --- | --- | --- |
| [Điều hành](http://localhost:8088/superset/dashboard/executive-summary/) | `mart_customer_360_current` | Khách hàng, tài khoản, tài sản quản lý, dư nợ |
| [Khách hàng](http://localhost:8088/superset/dashboard/customer-360/) | `mart_customer_360_current` | RFM, hoạt động số, KYC, nguy cơ rời bỏ |
| [Tín dụng](http://localhost:8088/superset/dashboard/loan-portfolio/) | `loan_delinquency_current` | Hợp đồng, dư nợ, nợ xấu và nhóm quá hạn |
| [Giao dịch](http://localhost:8088/superset/dashboard/transaction-analytics/) | `fraud_risk_txn_current` | Giao dịch tài khoản, kênh, ghi nợ và ghi có |
| [Gian lận](http://localhost:8088/superset/dashboard/fraud-monitoring/) | `fraud_risk_txn_current` | Nhãn gian lận, số tiền liên quan và cờ bất thường |
| [QR / POS](http://localhost:8088/superset/dashboard/merchant-payments/) | `merchant_daily_summary_current` | Điểm bán, doanh thu thành công, lượt QR và POS |

## Đối chiếu dữ liệu demo ngày 13/12/2026

- 10.000 khách hàng có 30.000 tài khoản. Chọn phân khúc VIP để xem 788 khách hàng và 2.347 tài khoản.
- 8.504 khách hàng đã xác minh KYC, tương ứng 85,04%. Tỷ lệ nợ xấu 7,30% tính theo dư nợ của các hợp đồng mang cờ `is_npl` chia tổng dư nợ. Tỷ lệ theo số hợp đồng sẽ khác.
- Hai trang giao dịch và gian lận theo dõi 1.200.000 giao dịch tài khoản trong bộ dữ liệu 2,3 triệu giao dịch. Có 1.237 giao dịch gắn nhãn gian lận và 25.450 giao dịch mang cờ bất thường. Giá trị giao dịch liên quan không đại diện cho tổn thất thực tế.
- Bảng merchant hiện có ngày 12 và 13/12. Trong 1.384 lượt QR/POS có 1.278 giao dịch thành công. Doanh thu chỉ cộng các giao dịch thành công.

## Cài đặt và cập nhật

Với stack đang có PostgreSQL, Trino và các bảng Serving, chạy từ thư mục gốc. Lần cài mới cần tạo cấu hình và chứng chỉ Trino theo [hướng dẫn dự án](../README.vi.md).

```powershell
docker compose --env-file docker/.env -f docker/docker-compose.yml --profile bi up -d --build --no-deps superset
docker compose --env-file docker/.env -f docker/docker-compose.yml --profile bi run --rm --build --no-deps superset-init
```

Khi chỉ sửa [định nghĩa JSON](../docker/superset/dashboards), container hiện có đọc thư mục bind mount. Để cập nhật cả trình nhập mà không xây lại image, chạy hai lệnh sau.

```powershell
docker cp docker/superset/import_dashboards.py banking-superset:/tmp/import_bi.py
docker exec banking-superset python /tmp/import_bi.py
```

Trình nhập dùng UUID ổn định cho dashboard, dataset và vị trí biểu đồ. Chạy lại sẽ đồng bộ các đối tượng do dự án quản lý, bao gồm bố cục và biểu đồ. Hãy lưu bản sao với slug khác trước khi tùy chỉnh qua UI. Nếu một dashboard ngoài bộ quản lý đã dùng cùng slug, trình nhập dừng. Các tệp JSON là cấu hình của dự án, cần dùng trình nhập đi kèm.

## Ảnh chụp từ Superset

### Tổng quan điều hành

![Tổng quan điều hành](assets/superset/executive-summary.png)

### Khách hàng 360°

![Khách hàng 360°](assets/superset/customer-360.png)

### Danh mục tín dụng

![Danh mục tín dụng](assets/superset/loan-portfolio.png)

### Giao dịch tài khoản

![Giao dịch tài khoản](assets/superset/transaction-analytics.png)

### Giám sát gian lận

![Giám sát gian lận](assets/superset/fraud-monitoring.png)

### Thanh toán QR / POS

![Thanh toán QR / POS](assets/superset/merchant-payments.png)
