# CDC 7 luồng và khôi phục checkpoint ngày 13/12/2026

Lượt chạy dừng sớm theo yêu cầu. **Không có kết luận độ bền 24 giờ.**
Đây là phép đo nguồn → Kafka → Bronze trên Docker cục bộ, không phải phép đo
23 triệu giao dịch mới hoặc SLA đến Silver và Serving.

## Tải và cách đo

- Từ 10:09:43 đến mẫu cuối 13:18:31 giờ Việt Nam. Đồng hồ monotonic của Linux
  ghi nhận 10.050,16 giây (2 giờ 47 phút 30 giây), không tính khoảng 1.277 giây tạm ngưng.
  Có 403 mẫu cách nhau khoảng 25 giây, 7 mã runId giữ nguyên và không có OOM kill.
- Một driver Spark local[5], heap 4.200 MiB, FAIR, 4 shuffle partitions,
  RocksDB có changelog và giới hạn bộ nhớ 1.536 MiB, giữ 64 batch checkpoint,
  trigger 30 giây. Mỗi luồng có bảng Bronze và checkpoint riêng trên MinIO.
  Đây là cấu hình lab, khác DAG Airflow chạy mỗi driver riêng.
- Sáu bảng PostgreSQL qua ba connector Debezium và một producer QR.
  Mỗi khóa phát INSERT, UPDATE, DELETE. Sáu nguồn PostgreSQL có thêm Kafka
  tombstone. Sau khởi động với 3 khóa mỗi luồng, phát 56 đợt cách nhau khoảng
  3 phút, gồm 34 × 5, 17 × 50, 4 × 250 và 1 × 1.000 khóa **mỗi luồng**.
  Dữ liệu tăng thêm dùng dải khóa riêng rồi xóa tại nguồn trong cùng giao dịch.

| Chỉ số trong cửa sổ đo | Kết quả |
|---|---:|
| Khóa thử nghiệm mỗi luồng | 3.020 |
| Sự kiện nghiệp vụ | 63.420 |
| Tombstone | 18.120 |
| Kafka offset tăng / Spark input | 81.540 / 81.540 |
| Tốc độ đầu vào trung bình kể cả thời gian chờ | 8,11 bản ghi/s |
| Micro-batch có dữ liệu | 392 |
| Thời gian trigger p50 / p95 / p99 / max | 2.221 / 2.907 / 5.162 / 7.175 ms |
| processedRowsPerSecond p95 / max của từng batch | 734,75 / 2.509,41 |
| Tổng lag cao nhất quan sát / cuối | 6.750 / 0 offset |
| Mẫu lag bằng 0 | 388 / 403 |
| Bộ nhớ anonymous cao nhất của container worker | 3.685,58 MiB |
| CPU trung bình của container worker | 0,086 core |

Phân vị dùng thứ hạng làm tròn lên trên các batch có dữ liệu. Tốc độ từng batch
không phải công suất bền vững. Lấy mẫu có thể bỏ lỡ đỉnh lag giữa hai lần đo.

| Nguồn | Kafka input | Trigger p95 (ms) |
|---|---:|---:|
| card_crm.card | 12.080 | 2.167 |
| card_crm.card_txn | 12.080 | 2.992 |
| core_banking.account | 12.080 | 3.489 |
| core_banking.customer | 12.080 | 2.290 |
| core_banking.txn_account | 12.080 | 2.708 |
| digital_banking.online_transaction | 12.080 | 2.980 |
| qr.payment.events | 9.060 | 2.907 |

## Khôi phục và đối soát

1. Kiểm tra định kỳ 55/55 lần khớp số dòng ghi và lag bằng 0 trước đợt kế.
   Sau khi dừng có kiểm soát, tính cả khởi động có 9.069 dòng mỗi bảng,
   tổng 63.483. Trên từng bảng đã so tập khóa với dải sinh, số cặp duy nhất
   (khóa, thao tác), số tọa độ (partition, offset) khác nhau, đúng topic và
   số dòng từng thao tác. Không có dòng DLQ thuộc nhóm thử nghiệm.
2. Khi driver dừng, phát thêm 10 khóa mỗi luồng. Prometheus đo 270 offset tồn
   đọng (6 × 40 + 30). Dùng cùng cấu hình RocksDB và cùng checkpoint với
   `--require-checkpoint --available-now`. Spark xác nhận cả 7 log ở batch
   57 hoặc 114, khôi phục state và kết thúc sau 20 giây tính cả khởi động.
   Lag về 0. Ghi thêm đúng 210 dòng, 60 tombstone không vào Bronze.
3. Chạy lại lần nữa không phát dữ liệu, kết thúc sau 9 giây, không ghi thêm.
   Đối soát lại 9.099 dòng mỗi bảng, 63.693 dòng tổng, mỗi loại thao tác
   3.033 dòng mỗi bảng, không trùng và không có DLQ.
4. Trỏ cấu hình thứ hai vào đường dẫn chưa có commit. Job trả mã 1 trước
   khi mở bất kỳ query nào. Guard kiểm tra metadata, commit và offset v1 của
   một nguồn Kafka. Spark vẫn chịu trách nhiệm khôi phục state RocksDB.
   Kết quả này kiểm chứng dừng sạch và chạy lại, không đảm bảo exactly-once
   nếu driver chết giữa ghi Iceberg và commit checkpoint.

## WAL và giám sát

Cả 1.209 quan sát slot đều active và reserved. WAL chưa xác nhận cao nhất
7.315.915.296 byte do tồn đọng từ lượt trước, p95 là 535.160 byte.
Dung lượng pg_wal giảm từ 16.752 xuống 2.752 MiB. Đây là kết quả bắt kịp
nguồn và tái sử dụng WAL trước khi bật heartbeat mới.

Sau lượt đo, cập nhật ba connector thử nghiệm tại chỗ, giữ nguyên slot.
Khi nguồn nghiệp vụ yên tĩnh, cả ba bảng pulse tiến từ 13:19:20–22
đến 13:20:21–23. WAL chưa xác nhận tại 13:20:27 là 4.208 byte mỗi slot.
Không suy ra tỷ lệ tăng tốc từ hai thời điểm này.

Driver ban đầu có cảnh báo Unclosed S3FileIO. Bản sửa dùng spark_catalog
cho session mặc định và giữ tên Iceberg đầy đủ. Hai lượt khôi phục ngắn
không xuất hiện cảnh báo này. Chưa kiểm tra lại trong 24 giờ.

### Áp dụng cho hệ thống hiện có

- Với database hiện hữu, chạy [09_cdc_heartbeat.sql](../../../docker/init_postgres/09_cdc_heartbeat.sql)
  bằng chủ sở hữu publication trước khi chạy lại DAG `cdc_register_connectors`.
  Script có thể chạy lại. Không xóa slot, offset hay volume.
- [Override cho lab lớn](../../../docker/docker-compose.cdc-large.yml) dùng
  kèm `-f docker/docker-compose.yml -f docker/docker-compose.cdc-large.yml`
  trên PostgreSQL 15 hỗ trợ LZ4. Cần dự trù đĩa cho 32 GiB giữ WAL và dư địa
  phát sinh. max_wal_size 8 GiB là mục tiêu mềm. Cấu hình gốc vẫn giữ 4 GiB
  cho slot. Thay đổi command cần khởi động lại PostgreSQL có kế hoạch.
- Bật profile `observability` cùng stack CDC. DAG `cdc_streaming_pipeline`
  xuất trạng thái vào volume dùng chung. Dashboard **CDC • Streaming and WAL**
  hiển thị trạng thái, tuổi heartbeat, tốc độ, lag, DLQ và WAL. Collector đọc
  offset Kafka cuối trừ offset batch đã commit. Khi collector lỗi, kiểm tra
  `cdc_collector_up` trước khi diễn giải lag. Bộ đếm DLQ theo tiến trình
  được đặt lại khi driver khởi động lại.
- Chỉ dùng `--require-checkpoint` khi khôi phục. Dừng driver cũ trước, giữ
  provider, số partition và đường dẫn cũ. Truyền một `--config` cho mỗi YAML
  vào [cdc_streaming.py](../../../code_etl/cdc/base_job/cdc_streaming.py).
  Sau khi drain, chạy `python scripts/measure_cdc_lag.py --require-drained`
  trong worker cùng mạng. Dùng `--configs` nếu YAML nằm ngoài thư mục mặc định.
  Nếu thiếu checkpoint, kiểm tra bản sao lưu và Kafka retention trước khi replay.
