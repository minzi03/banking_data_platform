# Diễn tập sự cố đồng thời trên PostgreSQL, Kafka và MinIO

[Trình điều phối](../scripts/chaos_drill.py) kết hợp [PostgreSQL HA](POSTGRES_HA.md), [Kafka 3 broker](KAFKA_HA.md) và [MinIO 4 node](MINIO_HA.md) trên một bản sao DR riêng. Mục tiêu là xác minh đường đi PostgreSQL → Debezium → Kafka → Spark → Iceberg khi ba thành phần cùng ngừng hoạt động. Luồng QR đi thẳng vào Kafka. Cấu hình này dùng một Docker host và mạng nội bộ không mở cổng ra host.

## Chạy từ thư mục gốc

Cần Docker Desktop, Python 3.10+, `docker/.env`, các image có sẵn theo hướng dẫn ba lab trên, và [bản sao DR](DISASTER_RECOVERY.md) có dữ liệu ngày 13/12/2026 cùng checkpoint tương ứng. Dùng tên mới bắt đầu bằng `bankdrchaos` và có thêm 2–12 chữ thường hoặc chữ số. Thay đường dẫn minh họa bằng thư mục có manifest.

```powershell
$set = 'F:\backups\bankdrseed-20261214T055352Z'
$lab = 'bankdrchaos02'
py -3 scripts/disaster_recovery.py restore $set $lab
if ($LASTEXITCODE) { throw 'Restore failed' }
py -3 -u -m scripts.chaos_drill $lab run
if ($LASTEXITCODE) { throw 'Inspect phase and logs before continuing' }
Get-Content "docker/.runtime/dr/$lab-chaos.json"
py -3 -m scripts.chaos_drill $lab stop
```

Lệnh dừng giữ lại volume và container của lab. Bảo vệ các bản sao như dữ liệu nguồn. Không dùng lệnh khởi động hàng loạt trên các volume sau khi đã promote standby.

## Quy trình và điều kiện dừng

Có thể thay `run` bằng từng bước sau theo thứ tự. Chỉ chạy một trình điều phối trên cùng project.

1. **setup** kiểm tra các volume thuộc cùng bản sao. Dựng standby đồng bộ, Kafka và MinIO trong project riêng. Volume MinIO nguồn chỉ dùng để sao chép.
2. **replicate** phân bố lại 98 partition, chờ ISR đủ ba broker và bầu leader ưu tiên. Đồng thời sao chép bucket qua S3, so sánh kích thước, tên và SHA-256 từng object.
3. **streams** khởi động Iceberg REST, Debezium và bảy truy vấn Spark từ checkpoint. Kiểm tra ba slot đang hoạt động, offset và trạng thái truy vấn.
4. **baseline** chạy tải chuẩn có điều tiết với 1.000 sự kiện mỗi luồng sau khi làm nóng. Sau đó PostgreSQL chặn ghi trên sáu bảng thử, kiểm tra lệnh ghi bị từ chối, chờ cả ba slot xác nhận WAL và kiểm tra Spark đã xử lý hết.
5. **fault** ghi marker cuối đã commit đồng bộ rồi ngắt primary, broker 1 và store4 bằng một lệnh Docker. Chỉ promote khi primary đã dừng, WAL được phát lại, marker còn nguyên và phiên bản ghi khớp. Tạo lại logical slot PostgreSQL 15 trước khi mở ghi, chuyển DNS nội bộ và khởi động lại Debezium. Đợi các leader Kafka trên hai broker còn lại. Gửi một tập 7.000 sự kiện mới, đối chiếu từng khóa Kafka và từng offset trong bảy bảng Bronze. Kiểm tra đọc và ghi 64 MiB qua S3, với 16 object. Giữ hai thành phần đã ngắt ở trạng thái dừng đến khi xong các kiểm tra này.
6. **recover** đo song song thời gian tái tạo standby, khôi phục ISR 3 và xác nhận đủ 16 phần dữ liệu trên node MinIO vừa trở lại. Kiểm tra ba marker trên standby mới và xác nhận bảy run ID không đổi.
7. **validate** chạy 34 hợp đồng gốc, đối soát từ 10/10/2025 tới 13/12/2026 và kiểm tra tệp tham chiếu bởi snapshot hiện hành. Đo lại lag và kiểm tra dự phòng lần cuối.

Nếu xảy ra lỗi sau bước chặn ghi, giữ nguồn ghi cách ly. Xem các tệp `docker/.runtime/dr/<project>-*-state.json`, trạng thái container và log trước khi tiếp tục. Không khởi động lại primary cũ, xóa checkpoint hoặc phát lại cửa sổ đã đo. Nếu chưa xác định được timeline hoặc còn nghi ngờ khoảng trống CDC, giữ bản sao để đối soát và dùng một project mới. Trình điều phối cố gắng khởi động lại broker và node lưu trữ trong khối dọn dẹp sau lỗi. Sau khi tiến trình bị ngắt từ bên ngoài, cần kiểm tra lại trạng thái thực tế.

## Cách đọc kết quả

[Grafana](http://localhost:3000/d/banking-chaos) hiển thị số đo của lần chạy lab gần nhất. Khởi động lại CDC exporter sau khi cập nhật mã để nạp các chỉ số mới.

- Mốc bắt đầu là lúc gửi lệnh ngắt ba thành phần. RPO quan sát bằng 0 khi tìm thấy marker cuối đã commit đồng bộ. Thời gian chờ chặn ghi trước sự cố không nằm trong RTO.
- Thời gian đến khi CDC bắt kịp bao gồm promote, tái kết nối, phát tải và chờ checkpoint. RTO kiểm chứng bao gồm cả kiểm tra khóa Kafka, offset Bronze và số giao dịch khi còn thiếu dự phòng. Thời gian khôi phục đủ dự phòng tính từ lúc ngắt đến khi kiểm tra xong cả ba tầng.
- Hàng thứ tư của dashboard dùng mốc riêng khi yêu cầu khởi động lại broker và node lưu trữ. Healing được xác minh trên các object thử. Thời gian đo có cả thời gian lấy mẫu và kiểm tra.
- Phép thử dùng 2,3 triệu giao dịch có sẵn. Tải mới gồm cập nhật giữ nguyên khóa ở sáu bảng và sự kiện QR. Đây là chuyển đổi có điều phối trong một máy Docker. Không suy rộng kết quả sang mất host, mất primary trước mốc xác nhận WAL hay failover tự động không chặn ghi. Các phép kiểm tra sau phục hồi không chạy lại DAG Airflow ngày.

## Kết quả ngày 14/12/2026

Bản sao ngày nghiệp vụ 13/12/2026 chứa 1.200.000 giao dịch tài khoản, 600.000 giao dịch thẻ và 500.000 giao dịch trực tuyến. Bảng dưới ghi một lần đo với tải có điều tiết, mỗi lượt 7.000 sự kiện trên 7 luồng.

| Chỉ số | Đủ dự phòng | Sau promote, thiếu một broker và một node MinIO |
| --- | ---: | ---: |
| Từ phát tải đến khi checkpoint bắt kịp | 48,95 s | 50,79 s |
| Thông lượng quan sát (sự kiện/s) | 143,00 | 137,83 |
| Lag đỉnh lấy mẫu (sự kiện) | 4.222 | 4.859 |

Tính từ khi ngắt đồng thời, PostgreSQL ghi được sau 2,35 s, Kafka có đủ leader sau 17,39 s và ba slot hoạt động sau 22,92 s. Marker cuối còn nguyên (RPO quan sát 0). Lag về 0 sau 91,96 s. Kiểm chứng đến Bronze xong sau 109,42 s và đủ dự phòng sau 135,27 s. Cả bảy truy vấn Spark giữ nguyên run ID.

Sau phục hồi, 34 hợp đồng dữ liệu với 173 phép kiểm tra đều đạt. Cả 36 phép đối chiếu không ghi nhận sai lệch. Kiểm tra Iceberg bao phủ 101 bảng, 100 snapshot hiện hành, 225 manifest và 2.789 tệp.
