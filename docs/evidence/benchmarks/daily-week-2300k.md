# Kiểm thử nạp nền và bảy ngày tăng dần trên 2,3 triệu giao dịch

## Phạm vi đo

Stack Docker riêng `bankweek` chạy cùng máy 16 CPU logic, Docker có 23,5 GiB RAM. PostgreSQL lấy bản sao ba schema nguồn của ngày 13/12/2026. Kafka, MinIO, Iceberg và metadata Airflow dùng volume tách biệt. Không ghi các ngày tương lai vào stack chính.

- **Lượt nền** chạy thủ công qua Airflow, đặt `cob_dt=2026-12-13` và `backfill_from=2025-10-10` cho Bronze JDBC và Silver. Tắt cron trong bản thử nghiệm, dùng Spark local[3] và driver 1.800 MiB cho các lệnh submit đã chuyển từ standalone. Snapshot CDC đọc bằng AvailableNow trước bước hợp nhất. Không tính thời gian khởi tạo Docker, chờ giữa các nhóm DAG hay sao chép PostgreSQL vào thời gian tác vụ.
- **Bảy lượt tăng dần** dùng DAG `daily_demo_source` để ghi nguồn và gửi QR từng ngày. Điều phối trực tiếp các lệnh Spark, dbt và PostgreSQL cho downstream, không lặp lại 17 DAG mỗi ngày. Bronze và Silver đặt ngày đầu cửa sổ bằng ngày cuối. Các bảng snapshot vẫn đọc toàn bộ nguồn. Gold dựng lại các mart của ngày. Spark bootstrap dùng local[4], driver 2.350 MiB, 12 shuffle partitions. Các hợp đồng chạy với ngày tham chiếu giả lập bằng ngày nghiệp vụ, giữ nguyên 34 hợp đồng và ngưỡng.
- Thực hiện song song Bronze với CDC, Silver với hợp nhất CDC, Gold với SFTP và EOD, dbt với DQ, rồi hợp đồng với đồng bộ Serving. Đợi Kafka nhận đủ offset trước khi đọc và đo lại sau khi checkpoint commit. Mỗi file settlement thử nghiệm tổng hợp từ nguồn online theo merchant và tiền tệ. Đây là fixture nội bộ nên không chứng minh số liệu khớp với một bên thanh toán độc lập.
- Không lấy tỷ lệ thời gian Airflow chia cho thời gian Spark để suy ra mức tăng tốc do incremental. Hai cách chạy khác nhau về số JVM, tài nguyên và chi phí điều phối.

## Lượt nền qua Airflow

17/17 DAG thành công sau xử lý lỗi, 157 task thành công, 4 task xử lý lỗi được bỏ qua. Các thời gian dưới đây tính bằng giây, lấy từ DagRun sau cùng. Các nhánh có thể chạy đồng thời.

| Nhóm | Thời gian |
| --- | --- |
| Bronze core, card, digital, SFTP | 347, 232, 317, 235 |
| Silver, Gold | 308, 530 |
| CDC consolidation, EOD | 101, 145 |
| dbt serving, dbt quality | 166, 138 |
| Data quality, hợp đồng | 148, 139 |
| Lineage, schema drift, PII, quarantine | 160, 158, 37, 135 |
| Đồng bộ PostgreSQL và đối soát | 175 |

CDC AvailableNow mất 183 giây sau khi Kafka có đủ snapshot. Stack thử nghiệm cần bổ sung kết nối SFTP và biến Airflow `pii_hash_salt`. Khi chạy trước khi hết ngày mô phỏng, quarantine so với đồng hồ thật đã báo sai 76 giao dịch. Quy tắc mới so ngày ICT của giao dịch với partition nghiệp vụ. Kiểm tra Spark xác nhận 16:59:59.999999 UTC hợp lệ và 17:00:00 UTC thuộc ngày ICT tiếp theo.

## Bảy lượt tăng dần

Đơn vị giây. Tổng đo từ lúc khởi động Bronze đến hết đối soát, gồm dbt, các khoảng chờ và thời gian kiểm tra log. Không cộng các cột vì có chạy song song. Ngày 14/12 có một lần đọc lại kết quả dbt do trình điều phối không bắt được dòng tổng kết.

| Ngày | Bronze | CDC | Silver | Hợp nhất | Gold | SFTP | EOD | DQ | Hợp đồng | Sync | Đối soát | Tổng |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-12-14 | 38 | 32 | 57 | 67 | 173 | 16 | 40 | 57 | 52 | 98 | 59 | 529 |
| 2026-12-15 | 34 | 27 | 52 | 63 | 161 | 17 | 31 | 51 | 50 | 87 | 59 | 478 |
| 2026-12-16 | 36 | 29 | 60 | 74 | 173 | 16 | 36 | 55 | 58 | 99 | 57 | 518 |
| 2026-12-17 | 36 | 29 | 54 | 68 | 166 | 18 | 35 | 57 | 47 | 98 | 61 | 512 |
| 2026-12-18 | 36 | 30 | 54 | 69 | 153 | 17 | 29 | 49 | 45 | 82 | 53 | 463 |
| 2026-12-19 | 34 | 27 | 49 | 62 | 176 | 16 | 37 | 61 | 51 | 92 | 60 | 508 |
| 2026-12-20 | 37 | 31 | 63 | 77 | 185 | 18 | 33 | 60 | 56 | 101 | 62 | 551 |
| Trung vị | 36 | 29 | 54 | 68 | 173 | 17 | 35 | 57 | 51 | 98 | 59 | 512 |

## Kiểm tra sau cùng

- Mỗi ngày thêm 23.000 giao dịch, cập nhật 40 bản ghi dimension, thêm rồi xóa một giao dịch thử và gửi 100 QR. Ngày đầu trigger lại DAG sinh nguồn, không tăng số dòng hay offset. Mỗi lượt CDC có 23.132 sự kiện hợp lệ và không có sự kiện lỗi. Mỗi ngày topic online có thêm một tombstone. Lag sau xử lý bằng 0 trên cả 7 topic.
- PostgreSQL, Bronze batch, Bronze CDC và Silver có cùng số lượng và số khóa giao dịch phân biệt. Tài khoản 1.284.000, thẻ 642.000, online 535.000. Kiểm tra khóa nghiệp vụ dương tách riêng 7 INSERT và 7 DELETE thử nghiệm. Bảng online hiện hành không còn dòng thử. Bronze QR có 700 khóa riêng, không tính vào tổng 2.461.000 giao dịch ngân hàng.
- Cả 7 ngày đều đạt 183 bước dbt Serving, 34/34 hợp đồng với 173 PASS, 21 bảng PostgreSQL Serving và 36/36 kiểm tra đối soát ngày. Bảy lượt mô phỏng dùng dữ liệu tăng dần, không phải kiểm thử liên tục trong 168 giờ.
- PostgreSQL Serving đối soát toàn bộ lát hiện hành khi đổi ngày. Ví dụ, ngày 14/12 mỗi bảng fraud và AML đã sao chép 1.212.000 dòng. Không suy diễn rằng toàn bộ pipeline chỉ đọc hoặc ghi 23.000 dòng mỗi lượt.
- Ngày 20/12 có thêm một tác vụ kiểm toán khóa chạy đồng thời với Gold. Thời gian của ngày này phản ánh cả cạnh tranh tài nguyên.

Xem [hướng dẫn vận hành](../../DAILY_DEMO.md) và [bảng số liệu JSON](daily-week-2300k.json).
