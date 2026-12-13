# Vận hành CDC trên Docker chính

## Trước khi nâng cấp

Compose chính dùng ba volume riêng `kafka-data`, `zookeeper-data` và `zookeeper-log`. Khi nâng cấp một stack cũ, kiểm tra mount bằng `docker inspect banking-kafka banking-zookeeper --format '{{.Name}} {{json .Mounts}}'` trước khi tạo lại container. Nếu tên volume thay đổi, dừng tại đây và chọn một trong hai cách sau.

- Giữ lịch sử bằng cách ánh xạ cả ba volume cũ vào Compose qua `external: true` và `name` chính xác. Giữ nguyên PostgreSQL, slot, Kafka Connect offsets, Iceberg và checkpoint tương ứng.
- Khi thay toàn bộ nguồn, dừng scheduler, driver và Connect, sao lưu database, catalog, Kafka/ZooKeeper và checkpoint. Dùng database, catalog, đường dẫn warehouse và bộ volume riêng. Chỉ bỏ slot của nguồn đã ngừng sử dụng sau khi xác nhận slot bất hoạt. Khởi tạo lại snapshot và checkpoint cùng nhau. Không ghép offset của broker cũ với topic mới cùng tên.

`ICEBERG_WAREHOUSE` trong `docker/.env` ghi đè đường dẫn mặc định của REST catalog. Đổi biến này không di chuyển bảng đã tồn tại. Khi tạo catalog mới, kiểm tra cả location của namespace và metadata từng bảng. Muốn quay lại bản cũ phải khôi phục đồng bộ các thành phần trên, kể cả slot và dữ liệu phát sinh sau thời điểm sao lưu.

## Khởi động sau khi bootstrap

Stack chính phải có Iceberg DDL, ba connector đang chạy và đủ bảy topic, kể cả `qr.payment.events` do producer riêng sử dụng. Tạm dừng hai DAG thủ công `cdc_streaming_pipeline` và `cdc_streaming_stop_all`. Kiểm tra không còn driver cũ trước khi chuyển quyền ghi checkpoint. Giữ `cdc_consolidation_pipeline` chạy mỗi 10 phút để cập nhật ba bảng Silver current.

Chỉ khi khởi tạo lần đầu trên nguồn mới với checkpoint trống, nạp snapshot bằng lệnh PowerShell từ thư mục gốc. Đợi lệnh kết thúc thành công trước khi bật dịch vụ liên tục.

```powershell
docker exec -w /opt/project banking-spark-worker-1 sh -c '/opt/spark/bin/spark-submit --master local[4] --driver-memory 2700m --conf spark.sql.shuffle.partitions=12 --conf spark.scheduler.mode=FAIR code_etl/cdc/base_job/cdc_streaming.py --available-now $(for f in code_etl/cdc/config/cdc_*.yml; do echo --config "$f"; done)'
```

Với stack đang chạy và checkpoint đã có commit, bật dịch vụ từ thư mục gốc.

```powershell
$stack = @('-p','docker','--env-file','docker/.env','--profile','all','-f','docker/docker-compose.yml','-f','docker/docker-compose.cdc-runtime.yml')
docker compose @stack up -d --no-deps --build --wait cdc-runtime
docker compose @stack ps cdc-runtime
docker exec -w /opt/project banking-spark-worker-1 python3 scripts/measure_cdc_lag.py
```

Dùng cùng hai file Compose khi quản lý stack. Tránh `--remove-orphans` với riêng file chính. Driver riêng dùng một JVM, đọc bảy cấu hình `cdc_*.yml` và kiểm tra commit cùng offset từng topic trước khi chạy. Docker khởi động lại khi tiến trình thoát. `docker compose @stack stop cdc-runtime` là dừng chủ động, cần `start` để bật lại.

Healthcheck yêu cầu đủ bảy query đang chạy và heartbeat trong 60 giây. Trạng thái unhealthy chỉ báo lỗi, Docker không tự khởi động lại tiến trình còn sống chỉ vì healthcheck thất bại. Kiểm tra log, kết nối Kafka, MinIO, REST và checkpoint trước khi restart. Không xóa checkpoint để vượt kiểm tra. Xác nhận cả connector, slot, lag và ngày nghiệp vụ sau khi phục hồi.

## Lịch Airflow

Đặt `BANKING_FIRST_COB_DT=2026-12-13` trong `docker/.env` khi ngày đầu tiên của nguồn mới là 13/12/2026. Tạo lại webserver và scheduler khi thay biến. Mặc định là 2025-01-01. Tham số này giới hạn lịch tự động, không hủy lượt đã tạo.

Các DAG ngày dùng ngày đầu khoảng dữ liệu theo Asia/Ho_Chi_Minh. Ví dụ, Bronze chạy lúc 02:00 ngày 14/12 xử lý ngày 13/12. Sau khi thay nguồn, kiểm tra mục Next Run cho Bronze, Silver, Gold, dbt, kiểm tra hợp đồng và Serving. Chỉ kết thúc các lượt cũ đã xác nhận không còn tác vụ thực thi. Giữ trạng thái thất bại trong lịch sử. Không tạo cờ thành công giả để bỏ qua sensor. Dữ liệu mô phỏng cần được bổ sung cho từng ngày mới để đáp ứng độ tươi.

## Kiểm chứng trên Docker chính ngày 13/12/2026

| Hạng mục | Kết quả |
| --- | --- |
| PostgreSQL | 1.200.000 giao dịch tài khoản, 600.000 giao dịch thẻ, 500.000 giao dịch online |
| Nạp lại bằng Spark | Bronze 72 giây, Silver 76 giây, Gold 297 giây |
| Snapshot CDC sau khi Kafka nhận đủ dữ liệu | 227 giây, 2.346.000 bản ghi hợp lệ gồm 46.000 bản ghi thẻ, tài khoản và khách hàng |
| Thử dừng đột ngột JVM | Docker restart một lần, cả 7 query có run ID mới, 7 checkpoint hợp lệ, lag từng topic bằng 0 |
| Airflow | DAG hợp nhất customer, account và online_transaction thành công, 0 lỗi import |
| dbt build --select serving | 183/183 bước thành công |
| Hợp đồng gốc | Bronze 1, Silver 13, Gold 11, Serving 9. PostgreSQL ghi nhận 173 PASS trong 54 giây |

Các thời gian trên đo riêng từng tác vụ. Gold và CDC chạy đồng thời. Topic QR rỗng trong lần thử này. Kết quả phục hồi QR chỉ xác nhận query và checkpoint. Phần batch chạy bootstrap trực tiếp, không tính là một chu kỳ Airflow đầy đủ.

Để kiểm tra lại kết quả đã ghi, chạy trong database nghiệp vụ.

```sql
SELECT check_status, count(DISTINCT dataset_id) AS contracts, count(*) AS checks
FROM opslakehouse.contract_validation_log
WHERE cob_dt = DATE '2026-12-13'
GROUP BY check_status;

SELECT slot_name, active, wal_status
FROM pg_replication_slots
WHERE database = current_database();
```
