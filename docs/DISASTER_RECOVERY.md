# Sao lưu và phục hồi Docker

## Phạm vi

Đây là bản sao lưu nguội cho Docker Compose của dự án. Phải ngừng ghi từ ứng dụng, JDBC, API, Kafka producer và SFTP trong cửa sổ bảo trì. Trình sao lưu dừng các dịch vụ đang chạy theo thứ tự phụ thuộc rồi khởi động lại đúng nhóm đó. Dữ liệu sao lưu nằm ngoài Git và ngoài Docker volumes. Để phục hồi khi hỏng máy, chuyển trọn bộ đã xác minh sang nơi lưu khác, mã hóa và hạn chế quyền đọc.

| Thành phần | Dữ liệu lưu |
| --- | --- |
| PostgreSQL 15 | Toàn bộ PGDATA, WAL, replication slots, nguồn, Serving, Iceberg REST catalog, metadata Airflow, Superset và MLflow |
| MinIO | Dữ liệu Iceberg, metadata, Spark checkpoints, log và artifact trong bucket |
| Kafka và ZooKeeper | Log, topic nội bộ lưu cấu hình, trạng thái và offset Kafka Connect, dữ liệu và nhật ký ZooKeeper |
| Vận hành | Spark data, CDC progress, Airflow logs, Iceberg inventory, Grafana, Prometheus, Alertmanager |
| Ứng dụng | Superset home, MySQL và Elasticsearch của OpenMetadata, thư mục upload SFTP |

Giữ riêng commit Git, Docker images tương thích, `docker/.env`, chứng chỉ, khóa Fernet, khóa Superset và các tệp trong `docker/secrets` bằng kho bí mật. Cần cùng phiên bản PostgreSQL và cấu hình để dùng bản vật lý. Tệp trong lớp ghi tạm của container ngoài upload SFTP không thuộc bản sao. Checksum SHA-256 phát hiện hỏng tệp. Chỉ phục hồi từ bộ lưu trữ tin cậy có manifest được bảo vệ độc lập.

## Tạo backup

Chạy từ gốc repo trên máy có Docker Desktop, Python 3.10+ và image `python:3.12-slim`. Kiểm tra ổ đĩa có đủ dung lượng cho cả tập tar và volume đích. Cấu hình dự án mặc định là `docker`. Kiểm tra không có task Airflow, job Spark hay tiến trình nạp ngoài đang ghi trước khi chạy. Không khởi động stack khác dùng chung volume trong thời gian này.

```powershell
$archiveRoot = 'F:\banking-backup'
py -3 scripts/disaster_recovery.py backup docker $archiveRoot --maintenance
```

Không có `--maintenance`, script từ chối dừng dịch vụ đang chạy. Tên thư mục theo UTC. Backup chỉ được đổi tên bỏ đuôi `.partial` sau kiểm tra SHA-256. Nếu host bị tắt giữa chừng, kiểm tra dịch vụ bằng `docker ps -a`, khôi phục nhóm đang hoạt động trước sự cố, giữ nguyên thư mục dở để chẩn đoán và chạy lại từ đầu. Nếu tiến trình nhận lỗi bình thường, nó sẽ cố bật lại nhóm đã dừng. Chỉ chạy một lượt trên mỗi stack tại một thời điểm.

### Lịch tùy chọn trên Windows

`scripts/schedule_dr_backup.ps1` đăng ký tác vụ hằng ngày trong Windows Task Scheduler với tài khoản hiện tại. Docker Desktop phải hoạt động. Lịch có downtime và chỉ nên bật sau khi chọn khung giờ bảo trì, xử lý xung đột với lịch CDC 10 phút và thử thủ công. Dùng `-WhatIf` để xem trước. Thay giờ ví dụ theo lịch thực tế.

```powershell
$pythonExe = py -3 -c "import sys;print(sys.executable)"
.\scripts\schedule_dr_backup.ps1 -BackupDirectory $archiveRoot -Python $pythonExe -At '01:05' -Keep 7 -WhatIf
```

CLI mặc định giữ mọi bộ. `--keep 7` chỉ luân phiên sau khi backup mới đã xác minh, giữ bảy bộ gần nhất cùng project, bỏ qua thư mục dở. Thiếu file, checksum sai hoặc có file lạ sẽ dừng luân phiên. Lịch ngày không bảo đảm RPO 5 phút. Nếu yêu cầu đó là bắt buộc, cần thêm lưu trữ WAL liên tục, sao chép đối tượng và Kafka ngoài máy cùng cơ chế xác định điểm phục hồi nhất quán.

## Diễn tập phục hồi

Chọn bộ hoàn chỉnh từ đúng nguồn. Ghi mốc incident khi bắt đầu giả lập sự cố, sau thời điểm chụp. Không dùng lại tên project đã tồn tại. Trình phục hồi kiểm tra đủ 16 archive và checksum trước khi cấp volume. Nếu thất bại, giữ volume đang có và đổi tên đích cho lần thử sau. Stack đích dùng mạng nội bộ riêng, không publish cổng hoặc mount Docker socket. Bật Airflow webserver trước. Scheduler được kiểm tra riêng với lịch tự động tắt và không có DAG đang chạy. Không chạy lại init hoặc seed.

```powershell
$set = (Get-ChildItem $archiveRoot -Directory | Where-Object Name -Match '^docker-\d{8}T\d{6}Z$' | Sort-Object Name -Descending | Select-Object -First 1).FullName
py -3 scripts/disaster_recovery.py verify $set
$incident = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
py -3 scripts/disaster_recovery.py restore $set bankdr02
if ($LASTEXITCODE) { throw 'Restore failed' }
py -3 scripts/dr_stack.py bankdr02 postgres minio zookeeper kafka iceberg-rest spark-master spark-worker-1 sftp debezium trino airflow-webserver superset cdc-runtime
if ($LASTEXITCODE) { throw 'Startup failed' }
py -3 scripts/dr_validate.py bankdr02 --day 2026-12-13 --first 2025-10-10 --expected 2300000 --incident $incident
```

Chọn ngày và số dòng đúng với bản lưu. Script chạy lại bốn lớp hợp đồng theo đồng hồ ICT thật. Nếu bản sao đã quá cũ, freshness có thể không đạt. Không sửa ngưỡng hoặc giả lập thời gian để bỏ qua. Dữ liệu log kiểm tra được cập nhật trên đích cô lập. RTO tính từ sự cố đến khi hoàn tất kiểm tra. RPO báo tuổi điểm phục hồi tại lúc xảy ra sự cố, không suy ra từ thời lượng sao chép.

## Giám sát

[Grafana Backup & recovery](http://localhost:3000/d/banking-recovery) đọc kết quả qua CDC exporter và Prometheus. Tạo lại `cdc-exporter` khi nâng cấp Compose để mount thư mục `docker/.runtime/dr` chỉ đọc. Không đưa archive hoặc credential vào thư mục này. Các báo cáo JSON trên host cho biết trạng thái, dung lượng và thời gian của từng thao tác. Dashboard tách backup máy chính và diễn tập. Khi chưa chạy backup chính, ô tuổi bản chính không có số đo. Alert kiểm tra thất bại, vượt mục tiêu phục hồi và bản chính đã ghi nhận quá 24 giờ.

## Dịch vụ bổ sung

Trước sự cố, build và giữ sẵn image bằng `docker build -t banking-mlflow:2.16.0 docker/mlflow`. MLflow cài thư viện ở bước build để không cần truy cập Internet lúc restore. Khi nhóm lõi đã sẵn sàng, dùng các lệnh dưới đây. Không kích hoạt DAG bằng tay trong môi trường cô lập.

```powershell
py -3 scripts/dr_stack.py bankdr02 om-mysql om-elasticsearch openmetadata mlflow grafana prometheus alertmanager cdc-exporter freshness-exporter
py -3 scripts/dr_stack.py bankdr02 dbt api streamlit kafka-ui
py -3 scripts/dr_stack.py bankdr02 airflow-scheduler
docker ps -a --filter name=bankdr02
```

Kiểm tra tình trạng từng dịch vụ và xác minh truy vấn ứng dụng. Khi kết thúc, dừng riêng các container của project thử nghiệm. Giữ nguyên volume để điều tra. Chuyển hướng người dùng sang hệ thống dự phòng hoặc thay thế volume của hệ thống chính là bước vận hành có phê duyệt riêng.

## Kết quả diễn tập ngày 14/12/2026

Diễn tập trên Docker Desktop với stack riêng. Nguồn thử nghiệm được chuẩn bị từ bản sao PostgreSQL đã kiểm tra bằng `pg_verifybackup` và dữ liệu dịch vụ sao chép sang volume riêng. Sau khi ba connector hoạt động và bảy luồng hết lag, tạo bản sao nguội của stack thử nghiệm. Thử nghiệm không ngắt PostgreSQL, MinIO hoặc Kafka của Docker chính.

| Mốc | Đo được |
| --- | --- |
| Backup, kiểm tra checksum và khởi động lại các dịch vụ nguồn | 268,54 giây, 16 archive, 9.257.482.240 byte |
| Tuổi bản sao tại lúc giả lập mất nguồn | 190,31 giây so với mục tiêu 300 giây |
| Kiểm tra SHA-256 và phục hồi sang volume trống | 74,81 giây |
| Từ sự cố tới khi xác minh dữ liệu xong | 424,09 giây so với mục tiêu 1.800 giây |
| Dữ liệu gốc ngày 13/12/2026 | 1.200.000 giao dịch tài khoản, 600.000 thẻ và 500.000 online khớp ở nguồn, Bronze và Silver |
| Hợp đồng gốc | 1 Bronze, 13 Silver, 11 Gold, 9 Serving. Đạt 173/173 phép kiểm tra |
| Đối soát từ 10/10/2025 tới 13/12/2026 | Đạt 36/36, không nhận lỗi. 21 bảng Serving khớp ngày chốt và OID |
| CDC | 3 slot hoạt động, 3 connector, 7 checkpoint hợp lệ và 7 luồng không còn lag |
| BI và điều phối | 6 dashboard, 48 biểu đồ, truy vấn Customer 360 qua Superset và Trino trả 10.000 dòng, Airflow có 23 DAG và không có lỗi import |

Lần ghi đầu bị gián đoạn và để lại bộ dở dang. Lần đo dùng bộ mới truyền tar nhị phân qua Docker. Thử cắt ngắn archive PostgreSQL và thử đích đã có volume đều bị chặn trước khi ghi. Thử cấu hình Spark trỏ đến checkpoint bị thiếu khiến driver dừng trước khi đọc. Để mô phỏng mất hệ thống, ngắt đột ngột PostgreSQL, Kafka và MinIO của lab, dừng các dịch vụ còn lại và phục hồi sang project mới. Hai bản ghi đánh dấu trước backup còn nguyên. Một bản ghi kiểm chứng thêm sau backup không được khôi phục, đúng với phạm vi snapshot. Không có giao dịch nghiệp vụ mới trong khoảng này.

Sau khi sửa cách đóng gói MLflow và cách truyền HOSTNAME cho healthcheck scheduler, cả 27 dịch vụ đã chạy trong mạng cô lập. Lúc 13:09:30 ICT, 25 dịch vụ có healthcheck đều khỏe. Hai dịch vụ dbt và CDC exporter không khai báo healthcheck Docker. Scheduler được kiểm tra với lịch tự động tắt, không có DAG nào tự chạy. Đây là mốc xác nhận toàn bộ dịch vụ sau khoảng 11 phút 8 giây kể từ lúc ngắt nguồn.

Thời gian 424,09 giây bao gồm kiểm tra dữ liệu và không bao gồm chuyển lưu lượng, kiểm tra scheduler bổ sung hoặc chạy lại toàn bộ DAG ngày. Mốc 190,31 giây đo một sự cố ngay sau khi backup hoàn tất, không phải cam kết liên tục. Chưa diễn tập mất toàn bộ máy vật lý hoặc khôi phục từ kho ngoài máy.
