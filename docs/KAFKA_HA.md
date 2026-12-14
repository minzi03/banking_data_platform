# Kafka 3 broker và khả năng phục hồi CDC

Bài diễn tập chạy trên bản sao dữ liệu ngày 13/12/2026 với 1.200.000 giao dịch tài khoản, 600.000 giao dịch thẻ và 500.000 giao dịch online. Cụm thử dùng mạng Docker riêng, không mở cổng ra máy chủ và không thay đổi số broker của stack chính.

## Chạy từ thư mục gốc

Chuẩn bị Docker Desktop, Python 3.10+, `docker/.env`, các image đã build của stack và [bản sao DR](DISASTER_RECOVERY.md) chứa PostgreSQL, Kafka, ZooKeeper, MinIO và checkpoint tương ứng. Cần đủ dung lượng cho bản sao đầy đủ và hai volume Kafka bổ sung (khoảng 4,7 GB mỗi broker trong lần đo). Thay đường dẫn mẫu bằng thư mục có manifest, chọn tên project mới.

```powershell
$set = 'F:\backups\bankdrseed-20261214T055352Z'
$lab = 'bankdrkafka02'
py -3 scripts/disaster_recovery.py restore $set $lab
if ($LASTEXITCODE) { throw 'Restore failed' }
py -3 -u -m scripts.kafka_ha $lab run
if ($LASTEXITCODE) { throw 'Inspect the failed step before retrying' }
Get-Content "docker/.runtime/dr/$lab-kafka.json"
py -3 -m scripts.kafka_ha $lab stop
```

Lệnh dừng giữ lại các volume và container của lab để điều tra. Không chạy song song hai lệnh thử trên cùng project. Nếu lượt thử bị gián đoạn sau khi ngắt broker, kiểm tra trạng thái bằng `docker ps -a`, khởi động lại đúng broker lab bằng `docker start "$lab-kafka"` nếu cần. Xác minh ISR và offset trước khi tiếp tục. Không xóa checkpoint để xử lý lỗi lag. Dùng bản sao mới khi đã phát sự kiện nhưng chưa ghi nhận xong mốc đo.

## Quy trình

Có thể thay `run` bằng từng bước sau theo thứ tự.

1. **setup** kiểm tra nhãn restore và số dòng nguồn. Tạo cấu hình Compose trong bộ nhớ từ [dr_stack.py](../scripts/dr_stack.py) và [kafka_ha.py](../scripts/kafka_ha.py). Broker 1 dùng dữ liệu phục hồi. Broker 2 và 3 có volume riêng. Đặt RF 3, min ISR 2, tắt unclean leader election và tự tạo topic.
2. **balance** phân bổ lại 98 partition của 21 topic, gồm offset consumer, các topic nội bộ Kafka Connect và heartbeat. Chờ cả ba replica trong ISR rồi chuyển leader về vị trí ưu tiên. Kiểm tra từng partition thay vì chỉ kiểm tra số broker đang chạy.
3. **streams** truyền ba địa chỉ bootstrap cho Debezium và Spark. Connect dùng `acks=all` và producer idempotent. Giữ nguyên checkpoint và kiểm tra cả ba logical slot.
4. **baseline** làm nóng 25 sự kiện mỗi luồng, sau đó đo 1.000 sự kiện mỗi luồng. Sáu bảng PostgreSQL được cập nhật giữ nguyên khóa, QR dùng producer riêng. Các khóa khác nhau trong từng lượt. Luồng nguồn được điều tiết theo lô 25 hàng mỗi bảng và QR khoảng 40 sự kiện/giây.
5. **fault** kiểm tra project, mạng, volume, trạng thái, chính sách restart và ID của broker 1. Sau khoảng 5 giây, khi hai tác vụ phát dữ liệu còn chạy và 7 truy vấn Spark vẫn hoạt động, gửi SIGKILL đến broker 1. Đợi mọi partition có leader hợp lệ và ISR gồm broker 2, 3. [Kafka probe](../scripts/kafka_probe.py) kiểm tra khóa từng sự kiện trên hai broker còn sống. Khởi động lại broker 1, đợi ISR đủ 3 rồi bầu lại leader ưu tiên.
6. **validate** kiểm tra [offset trong Iceberg Bronze](../scripts/kafka_bronze.py), chạy 34 hợp đồng gốc và đối soát từ 10/10/2025 đến 13/12/2026. Xác nhận không có sự kiện phát lại muộn và không đổi run ID của 7 truy vấn.

## Benchmark ngày 14/12/2026

| Chỉ số | Bình thường | Mất broker 1 |
|---|---:|---:|
| Số sự kiện trong cửa sổ đo | 7.000 | 7.000 |
| Thời gian từ khi bắt đầu phát đến khi checkpoint bắt kịp | 52,28 giây | 74,59 giây |
| Thông lượng toàn luồng | 133,89 sự kiện/giây | 93,85 sự kiện/giây |
| Tổng lag cao nhất quan sát được | 4.840 | 6.560 |
| Lag cuối lượt | 0 | 0 |

Phân bổ replica và cân bằng leader ban đầu mất 40,49 giây. Từ lúc ngắt broker đến khi quan sát đủ 98 partition có leader và ISR 2 mất 19,45 giây, gồm thời gian phát hiện sự cố và truy vấn metadata. Spark bắt kịp sau 69,45 giây tính từ lúc ngắt. Sau khi khởi động broker 1, ISR trở về 3 sau 8,60 giây.

Lần thử đầu gặp lỗi DNS khi client truy vấn metadata của broker đã dừng. Đã đối chiếu đủ 7.000 khóa, khôi phục broker và chạy lại với khóa mới sau khi bổ sung thử lại có giới hạn. Bảng trên dùng lần đo hoàn chỉnh. Lượt mất broker có đủ 7.000 khóa Kafka và 7.000 offset Bronze, không thiếu hay trùng trong cửa sổ đã kiểm tra.

Đây là phép đo trên một máy Docker với 2,3 triệu giao dịch có sẵn, không đo tốc độ nạp mới 2,3 triệu giao dịch hay công suất tối đa của broker. Lag được lấy mẫu theo checkpoint Spark đã commit với khoảng nghỉ 2 giây. Kết quả phụ thuộc nhịp micro-batch, tài nguyên và thời điểm lấy mẫu. ZooKeeper và máy chủ vật lý vẫn là điểm lỗi đơn. Không suy rộng sang sự cố mất hai broker.

## Giám sát

[Grafana Kafka resilience](http://localhost:3000/d/banking-kafka-ha) hiển thị báo cáo lab mới nhất ở 16 ô đầu. Bốn ô cuối đọc metadata trực tiếp từ Kafka chính. ISR nhỏ nhất bằng 1 là dự kiến trên stack chính một broker. Prometheus cảnh báo khi mất leader, thiếu replica kéo dài hoặc thu thập metadata thất bại. Sau khi cập nhật mã, khởi động lại CDC exporter và nạp lại cấu hình Prometheus để áp dụng thay đổi.
