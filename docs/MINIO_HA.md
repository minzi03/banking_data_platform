# Diễn tập MinIO phân tán và phục hồi Iceberg

Bài thử chạy trên một máy Docker với bốn MinIO server, mỗi server có một volume riêng. Nginx chuyển tiếp S3 ở tên mạng `minio:9000`. Cấu hình EC:2 phân bố dữ liệu và phần dự phòng trong một erasure set bốn ổ. Cần tối thiểu hai ổ để đọc và ba ổ để ghi trong bài thử này. Các node, Nginx và dịch vụ xử lý chạy trong mạng nội bộ của lab, không mở cổng ra host.

## Chạy lại

Dùng snapshot ngày 13/12/2026 có 1.200.000 giao dịch tài khoản, 600.000 giao dịch thẻ và 500.000 giao dịch online. Cần Docker Desktop, Python 3.10+, bộ image đã build của stack, `docker/.env` và [bản sao DR có manifest](DISASTER_RECOVERY.md). Chạy từ gốc repo, thay đường dẫn bằng bản sao của bạn và dùng tên project chưa tồn tại.

```powershell
$set = 'F:\backups\bankdrseed-20261214T055352Z'
$lab = 'bankdrs303'
docker pull nginx:1.28-alpine@sha256:a8b39bd9cf0f83869a2162827a0caf6137ddf759d50a171451b335cecc87d236
if ($LASTEXITCODE) { throw 'NGINX image unavailable' }
py -3 scripts/disaster_recovery.py restore $set $lab
if ($LASTEXITCODE) { throw 'Restore failed' }
py -3 -u -m scripts.minio_ha $lab run
if ($LASTEXITCODE) { throw 'Inspect the failed phase' }
Get-Content "docker/.runtime/dr/$lab-storage.json"
py -3 -m scripts.minio_ha $lab stop
```

Lệnh `stop` dừng các container thuộc project và giữ lại dữ liệu. Các volume có thể chứa thông tin xác thực. Nếu một tiến trình bị ngắt giữa bài thử, kiểm tra tên và trạng thái bằng `docker ps -a`, khởi động lại các node lab đã dừng và kiểm tra `docker exec "$lab-seed" mc admin info target`. Không sửa tệp trong volume MinIO hoặc xóa checkpoint để xử lý lag. Nếu trạng thái không khớp, diễn tập lại từ bản sao mới.

## Các bước

[Trình điều phối](../scripts/minio_ha.py) dựng cấu hình Compose trong bộ nhớ. Có thể chạy từng bước bằng cách thay `run` bằng tên bước, theo thứ tự sau.

1. **setup** xác minh nhãn của các volume được phục hồi. Giữ MinIO nguồn trong container seed và tạo bốn volume mới. Dùng [Nginx](../docker/minio-ha.conf) với DNS Docker, chia sẻ trạng thái lỗi giữa các worker và giữ Host để xác thực chữ ký S3.
2. **mirror** dùng API S3 để MinIO tự phân bố object. Giới hạn tám worker, thử lại khi lỗi truyền và đối chiếu danh sách khóa, dung lượng và SHA-256 trên toàn bucket trước khi cho phép ghi.
3. **streams** đo đọc và ghi 16 object ngẫu nhiên, 4 MiB mỗi object, bốn tác vụ đồng thời. Đo riêng MinIO nguồn và cụm sau proxy. Khởi động Iceberg REST, Debezium và Spark, chờ ba slot, kiểm tra checkpoint cùng run ID của bảy luồng.
4. **prepare** tạo bảng riêng `lakehouse.bronze.ha_storage_probe` với 10.000 dòng. Ghi nhận snapshot và đo truy vấn đếm dòng, tính tổng khóa giao dịch trên bảng Bronze tài khoản sau khi làm nóng.
5. **fault** khởi động sáu lần ghi Iceberg, phát 1.000 sự kiện trên mỗi luồng và ngắt store4 khi các tác vụ còn chạy. Kiểm tra tổng khóa và số dòng, đối chiếu khóa trong Kafka, offset ở Bronze và run ID. Bảng thử phải có 70.000 dòng. Khởi động lại store4 kể cả khi kiểm thử lỗi.
6. **heal** đo thời gian từ khi yêu cầu khởi động lại đến khi đọc đúng checksum qua node trở lại và kiểm tra có đủ metadata cùng phần dữ liệu của 16 object thử trên ổ đó. Đây là kiểm chứng trên tập mẫu, không phải thời gian sửa toàn bộ bucket.
7. **quorum** chủ động dừng CDC sau khi lag về 0, ngắt store2 và store3. Kiểm tra HTTP 200 cho đọc và 503 cho ghi, đọc lại object với checksum đúng và thử PUT. Chỉ chấp nhận mã lỗi ghi dự kiến, sau đó xác nhận không có object dở. Khôi phục node và kiểm tra bảy truy vấn tiếp tục từ checkpoint.
8. **rollback** đưa riêng bảng thử về snapshot 10.000 dòng. Không rollback các bảng nghiệp vụ.
9. **validate** chạy hợp đồng gốc và đối soát kỳ 10/10/2025–13/12/2026. [Kiểm tra Iceberg](../scripts/storage_iceberg.py) duyệt metadata từng bảng, manifest list, manifest và tệp được tham chiếu bởi snapshot hiện hành. So sánh với danh mục object không rỗng và số bảng trong PostgreSQL. Kiểm tra này không giải mã lại từng trang Parquet hay duyệt tất cả snapshot lịch sử.

## Giám sát

[Grafana MinIO & Iceberg recovery](http://localhost:3000/d/banking-storage-ha) hiển thị báo cáo lab mới nhất. Bốn ô cuối lấy trạng thái trực tiếp từ hai endpoint health của MinIO chính. Ngưỡng một ổ là dự kiến khi stack chính dùng MinIO đơn. Prometheus phân biệt mất quorum và không truy cập được endpoint. Nạp lại Prometheus và khởi động lại CDC exporter sau khi cập nhật cấu hình.

Cụm này dùng chung máy chủ, có một Nginx, một Kafka và một PostgreSQL. Bài thử tập trung vào sự cố tiến trình lưu trữ. Không suy rộng kết quả sang mất máy, mất ổ vật lý hay mất đồng thời nhiều thành phần.

## Kết quả trên Docker Desktop ngày 14/12/2026

Đã kiểm tra 19.246 object với tổng dung lượng 2.363.235.856 byte. Cả hai bản sao mới đều khớp SHA-256 của nguồn. Lượt thứ hai dùng Nginx có vùng trạng thái chung và cập nhật DNS động.

| Cấu hình ở lượt thứ hai | Ghi MiB/s | Đọc MiB/s | Truy vấn Spark |
|---|---:|---:|---:|
| MinIO đơn, kết nối trực tiếp | 211,52 | 365,17 | Không đo |
| 4 node qua Nginx | 147,88 | 280,47 | 3,31 giây |
| 3/4 node ngay sau sự cố, có tải CDC | 6,34 | 329,80 | 2,27 giây |

Mỗi phép đo S3 truyền 64 MiB mỗi chiều. Khi mất một node, tốc độ ghi tức thời giảm mạnh. Lượt đầu với cấu hình proxy cũ đạt 5,25 MiB/s ghi, 30,99 MiB/s đọc và truy vấn mất 15,94 giây. Trong một lần đo bổ sung sau khi nạp lại proxy và cụm ba node đã ổn định, ghi đạt 166,01 MiB/s và đọc đạt 304,90 MiB/s. Đây là các mẫu đơn ở các thời điểm khác nhau, chịu ảnh hưởng của cache, tải đồng thời và thời gian chờ kết nối. Không dùng chênh lệch tốc độ đọc để kết luận mất node làm tăng hiệu năng.

Lượt thứ hai xác minh đủ 7.000 khóa Kafka và 7.000 offset Bronze khi mất một node. Không có truy vấn nào trong bảy luồng đổi run ID. Tổng lag về 0 sau 45,20 giây tính từ lúc ngắt node. MinIO báo node trở lại sau 1,51 giây. Xác nhận 16 phần dữ liệu đã hiện diện trên ổ phục hồi sau 34,95 giây, gồm cả thời gian thử lại bước xác minh vì lúc đầu node báo online nhưng một số khóa chưa đọc được trực tiếp. Không coi trạng thái online là bằng chứng đã hoàn tất healing.

Bài kiểm tra hai node là bước độc lập, có dừng CDC chủ động. Không phát lại toàn bộ 2,3 triệu giao dịch trong thời gian sự cố.

Sau rollback, 34/34 hợp đồng gốc đạt đủ 173 phép kiểm tra. Cả 36 phép đối soát đều khớp trên 2.300.000 giao dịch. Đã kiểm tra 102 bảng gồm bảng thử, 101 snapshot hiện hành, 193 tham chiếu manifest và 2.760 tham chiếu tệp dữ liệu. Sau khi CDC khởi động lại từ checkpoint, cả bảy luồng có lag bằng 0 và cả bốn ổ đều online.
