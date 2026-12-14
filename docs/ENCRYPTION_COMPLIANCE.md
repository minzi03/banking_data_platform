# TLS, quản lý khóa và lưu trữ nhật ký trên Docker Desktop

Phase 5.2 áp dụng cho Docker chính trên Windows, sau [phân quyền báo cáo](GOVERNED_REPORTING.md). Các biện pháp này hỗ trợ quản trị nội bộ. Chưa có đánh giá hoặc chứng nhận tuân thủ pháp lý.

## Triển khai

Chạy trong PowerShell ở thư mục gốc. Dùng Python 3.10+ có dependencies của dự án và cryptography >=46. Chọn lúc không có DAG nghiệp vụ đang chạy. Lệnh up tạo lại năm client, giữ nguyên PostgreSQL và các volume.

```powershell
$python = (Get-Command python.exe).Source
& $python -m scripts.reporting_tls
if ($LASTEXITCODE) { throw 'TLS provisioning failed' }
$stack = @('-p','docker','-f','docker/docker-compose.yml','-f','docker/docker-compose.cdc-runtime.yml','-f','docker/docker-compose.pg-tls.yml','--profile','*')
docker compose @stack config --quiet
if ($LASTEXITCODE) { throw 'Invalid stack' }
docker compose @stack up -d --no-deps --wait --wait-timeout 180 airflow-scheduler airflow-webserver superset iceberg-rest debezium
if ($LASTEXITCODE) { throw 'Inspect service health' }
docker exec banking-airflow-scheduler python /opt/project/scripts/enable_connector_tls.py
if ($LASTEXITCODE) { throw 'Inspect connector status' }
& $python -m scripts.governed_reporting run
if ($LASTEXITCODE) { throw 'Inspect contract and reconciliation results' }
& $python -m scripts.compliance benchmark
& $python -m scripts.compliance collect
docker restart docker-cdc-exporter-1
```

Dùng đủ ba tệp Compose khi tạo lại các client. Với CLI đăng ký connector chạy riêng, đặt BANK_PG_TLS=1 khi Debezium có chứng chỉ. DAG nhận biến qua overlay. Chỉ bật cấu hình này cho cụm đã triển khai TLS. Kiểm tra lại tên máy chủ và trust file trước khi dùng trên bản sao DR.

## Vòng đời khóa

- [Công cụ TLS](../scripts/reporting_tls.py) sinh khóa EC P-256 và chứng chỉ tự ký 90 ngày. PostgreSQL giữ khóa riêng trong PGDATA/banking-tls với quyền 0600. Docker chỉ mount chứng chỉ công khai từ docker/secrets/reporting vào client. Bảo vệ cả các backup volume vì có bản sao khóa riêng. Công cụ từ chối thay cấu hình chứng chỉ ngoài phạm vi quản lý.
- PostgreSQL phục vụ TLS cho Airflow, Superset, Iceberg REST, ba connector Debezium và các lệnh báo cáo. Client kiểm tra chứng chỉ và tên postgres với verify-full. Superset tiếp tục xác minh HTTPS tới Trino. Máy chủ vẫn cho phép client cũ kết nối không mã hóa. Theo dõi phiên TCP chưa mã hóa trên [Grafana](http://localhost:3000/d/banking-compliance). Giá trị 0 là quan sát tại thời điểm đo. Chưa triển khai TLS toàn mạng Kafka, Spark, MinIO hoặc ép hostssl cho mọi kết nối.
- Trước khi hết hạn, chạy `python -m scripts.reporting_tls --renew` trong cửa sổ bảo trì. Công cụ phân phối hai chứng chỉ trong lúc chuyển đổi, nạp lại PostgreSQL rồi thử kết nối bằng chứng chỉ mới. Nếu bước xác minh thất bại, công cụ phục hồi cặp cũ. Không chạy song song nhiều lần. Xác minh kết nối mới và trạng thái replication sau khi đổi. Không tự động đổi mật khẩu ứng dụng hiện hữu. Xem [công cụ luân chuyển mật khẩu](../scripts/rotate_local_secrets.py) cho quy trình riêng.
- [Bản xuất](../scripts/encrypted_export.py) dùng một khóa AES-256 mới cho mỗi tệp. Windows DPAPI bọc khóa theo tài khoản hiện tại. Không đưa khóa vào tham số lệnh hoặc Git. Mỗi khối 1 MiB có nonce 96 bit tăng dần, xác thực metadata bằng GCM và có khối kết thúc. Tệp chỉ được công bố sau khi giải mã, đối chiếu số dòng, kích thước và SHA-256. Dữ liệu nguồn đang lưu trong PostgreSQL, MinIO và các backup DR cũ không được mã hóa lại.
- Tệp .bdp nằm ở `%USERPROFILE%\.banking-data-platform\archives`. Dùng đúng tài khoản và máy Windows ban đầu. Mất hồ sơ người dùng có thể làm mất khả năng đọc các tệp. Đây là bản xuất phục vụ kiểm tra cục bộ. Khôi phục toàn hệ thống vẫn theo [quy trình DR](DISASTER_RECOVERY.md).

## Audit và retention

Đăng ký một lần với đúng Python đã cài dependencies. Tác vụ BankingDataPlatform-AuditCollector chạy 2 phút một lần trong phiên đăng nhập, không lưu mật khẩu. Docker Desktop cần hoạt động. Chỉ dùng trên checkout đáng tin cậy vì tác vụ chạy mã trong checkout.

```powershell
./scripts/schedule_compliance.ps1 -Python $python
Get-ScheduledTaskInfo -TaskName BankingDataPlatform-AuditCollector
& $python -m scripts.compliance snapshot
& $python -m scripts.compliance verify
& $python -m scripts.compliance review
```

Dùng Disable-ScheduledTask -TaskName BankingDataPlatform-AuditCollector để tạm dừng. Xem thời điểm poll gần nhất và trạng thái thành công trên dashboard. Thu thập sự kiện theo [phạm vi Phase 5.1](GOVERNED_REPORTING.md), thêm SHA-256 của membership PostgreSQL, ánh xạ user–role Superset và rules.json trên đĩa khi thay đổi. Có thể bỏ sót thay đổi giữa hai lần lấy mẫu. Mỗi 24 giờ có một bản xuất audit nếu tác vụ chạy thành công. Không tự xóa nhật ký đang hoạt động.

Ngưỡng rà soát mặc định do dự án chọn là 7 ngày cho bản xuất giao dịch và 30 ngày cho bản xuất audit. Điều chỉnh theo chính sách được phê duyệt trước khi triển khai ở môi trường khác. Grafana đếm tệp đến hạn theo mtime. Lệnh review xác minh từng tệp và tính hạn theo mốc muộn hơn giữa metadata đã xác thực và mtime. Giữ bản mới nhất từng loại và mọi tệp có tệp .hold cùng tên gốc thay cho .bdp. Lệnh prune chỉ dùng khi đã duyệt danh sách, xóa vĩnh viễn các bản xuất đủ điều kiện và không được tác vụ nền gọi.

## Kết quả ngày 14/12/2026

Một lần chạy trên 2.300.000 giao dịch ngày 13/12/2026 với 920.089.866 byte JSON. Đọc qua TLS, tính hash trong bộ nhớ mất 15,91 giây. Đọc, mã hóa, ghi và đồng bộ đĩa mất 22,04 giây. Giải mã và kiểm chứng mất 2,92 giây. Chênh lệch bao gồm chi phí tệp, DPAPI và biến động cache. Truy vấn dùng FETCH_COUNT=1024 để giới hạn bộ nhớ trong container PostgreSQL 400 MiB.

Sau luân chuyển chứng chỉ, ba connector đều chạy, không còn phiên PostgreSQL TCP bản rõ tại lần đo. Kết quả có 34 hợp đồng gốc, 173 phép kiểm tra đạt và 13 trường hợp từ chối đúng quyền. Chạy lại benchmark và kiểm tra bằng các lệnh trên khi đổi ngày hoặc dữ liệu mẫu. Các kiểm tra số lượng và ngày trong Phase 5.1 đang cố định theo snapshot này.
