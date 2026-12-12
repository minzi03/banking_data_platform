# Kiểm thử 2,3 triệu giao dịch ngày 12/12/2026

Ngày nghiệp vụ 11/12/2026. Dữ liệu tổng hợp từ `generate_all.py --scale 1 --as-of 2026-12-11`
trên bản thử tách từ `aae1061`, cập nhật các bản sửa trong quá trình kiểm tra.
Không chỉnh ngưỡng trong `governance/datasets` hay biến giới hạn khách hàng dbt.

## Điều kiện và cách đo

- Docker Desktop, Compose project riêng `bankfull`, PostgreSQL, MinIO, Iceberg REST,
  Kafka, Debezium, Spark 3.5.3, Airflow, SFTP, dbt và Trino. Máy ảo Docker có
  khoảng 23,5 GiB RAM và vẫn chạy các dịch vụ khác. Worker giới hạn 9.000 MiB.
- Dùng Spark submit trong worker với `local[4]`, bộ nhớ driver 3 GiB cho bootstrap.
  Chạy `code_etl/{bronze,silver,gold}/bootstrap/initial_load.py` lần lượt với
  `--cob_dt 2026-12-11`, thêm `--in-process` cho Silver và Gold. Nạp SFTP
  bằng DAG Airflow. Chạy các job kiểm tra, đồng bộ và CDC trực tiếp theo nhóm.
  Các stream chạy `local[2]`, driver 1.152 MiB. Không chạy bảy stream đồng thời.
- Thời gian dưới đây là đồng hồ thực từ trước khi gọi lệnh tới khi lệnh thoát,
  một lượt mỗi bước, có tải CDC chạy song song với batch. Không cộng các thời
  gian thành độ trễ đầu cuối. Đây là kết quả trên máy phát triển.

| Bước | Giây | Kết quả |
| --- | ---: | --- |
| Sinh dữ liệu | 203 | 1.200.000 tài khoản + 600.000 thẻ + 500.000 online (số giao dịch) |
| Bronze | 61 | 23/23 bảng |
| Silver | 75 | 18/18 job |
| Gold | 193 | 19/19 job, 10.000 khách hàng duy nhất trong Customer 360 |
| dbt build --target docker --select serving | 92 | 183/183 mục, 23 model |
| PostgreSQL serving | 194 | 21/21 bảng, 2.539.207 dòng, khớp số dòng và ngày từng bảng với Iceberg |
| Kiểm tra chất lượng sau sửa | 43 | 88/88 đạt trên 29 bảng |
| Đối soát số dòng và số dư | 16 | 7/7 đạt |
| Đối soát QR/POS và settlement | 47 | 1.440/1.440 đạt |

Hai bảng `fraud_risk_txn_current` và `aml_monitoring_current` chiếm 2,4 triệu dòng
đồng bộ. File SFTP được tổng hợp từ chính PostgreSQL thử nghiệm, không phải
sao kê độc lập. Có 351 nhóm, 343 giao dịch thành công, tổng 1.570.621.961,45
khi cộng theo kiểu DECIMAL hai chữ số thập phân. Cả 1.447 chênh lệch EOD đều bằng 0.

## Hợp đồng và chất lượng

Chạy `code_etl/shared/ops/contract_validation.py --cob_dt 2026-12-11 --layer <layer>`
với từng tầng. PostgreSQL ghi 173 PASS trên 34 dataset. Bronze 1 hợp đồng,
Silver 13, Gold 11, Serving 9. DAG cũ chỉ gọi ba tầng cuối. Sau sửa, kiểm tra
DAG đã được scheduler nạp có task Bronze. Kết quả đo là các lần chạy CLI.

Lượt DQ đầu có 87 PASS, 1 WARN. Cả 133 khoản âm trong 911 giao dịch thẻ ngày
11/12 đều là hoàn tiền (90) hoặc đảo giao dịch (43). Quy tắc mới đảo dấu hai
loại này trước khi kiểm tra cận 0. Test Spark cũng kiểm tra bốn trường hợp sai dấu.

## CDC

Ba connector Debezium tạo dữ liệu cho 12 topic PostgreSQL. Lúc đầu, các MBean
trùng tên gây retry đăng ký. Sau khi gán tag riêng cho từng nguồn, ba task trở
lại RUNNING và tiếp tục từ offset cũ, không lặp snapshot. Bảng dưới sử dụng
`__cdc_operation = 'SNAPSHOT'` để tách dữ liệu ban đầu khỏi sự kiện thử.

| Luồng | Khóa duy nhất | Tổng tiền hoặc số dư khớp nguồn |
| --- | ---: | ---: |
| core_transaction | 1.200.000 | 15.094.580.258.418,10 |
| card_transaction | 600.000 | 709.814.827.578,11 |
| online_transaction | 500.000 | 2.037.551.549.706,57 |
| core_customer | 10.000 | |
| core_account | 30.000 | 9.265.497.753.786,00 |
| card_account | 6.000 | |

- Bronze JDBC và Silver fact cũng có đủ 2.300.000 dòng với khóa duy nhất
  theo từng nguồn. Luồng tài khoản ghi 30.000 dòng enrichment.
- Trên thẻ, giao dịch thẻ và giao dịch tài khoản, thêm một khóa thử, cập nhật
  rồi xóa tại nguồn. Mỗi luồng ghi đúng một INSERT, một UPDATE, một DELETE.
  Số tiền thử chuyển từ 1.000 sang 2.000. Thẻ đọc tiếp từ checkpoint.
- Luồng thứ bảy `qr_payment` nhận trực tiếp từ Kafka. Gửi 1.000 sự kiện,
  phát lại hai lượt, một lượt sau restart. Có đúng 1.000 khóa và 1.000 dòng.
  Một JSON lỗi vào DLQ. Trước khi cache micro-batch, Spark báo 6.000 bản trùng
  cho 1.000 bản phát lại. Sau sửa, chỉ số đúng 1.000.
- Ba phép MERGE ban đầu cho khách hàng, tài khoản và giao dịch online mất
  lần lượt 31, 43 và 36 giây. Sau đối soát, thay đổi phân khúc khách hàng 1
  từ PRIORITY sang RETAIL để thử riêng snapshot khách hàng ngày 12/12.
  Spark đọc thêm một sự kiện sau restart. MERGE incremental xử lý một khóa
  trong 28 giây. SCD2 có hai phiên bản, chỉ RETAIL còn hiệu lực.
- Trung vị `durationMs.triggerExecution` của micro-batch đủ 100.000 bản ghi
  là 35,23 giây cho tài khoản (12 mẫu), 41,46 giây cho thẻ (6 mẫu) và
  31,67 giây cho online (5 mẫu). 19/23 mẫu vượt chu kỳ 30 giây khi nạp
  snapshot. Đã xử lý hết dữ liệu nhưng chưa chứng minh khả năng duy trì
  100.000 sự kiện mỗi 30 giây hoặc độ trễ ổn định khi cả bảy luồng chạy cùng lúc.

## Trino

Dùng Python client qua HTTPS, một lượt làm nóng và năm lượt đo mỗi câu,
tính từ execute đến fetchall. Kết quả mỗi lượt phải giống lượt làm nóng.

| Truy vấn | Mẫu (ms) | Trung vị (ms) |
| --- | --- | ---: |
| Customer 360 theo ID | 101,2 / 91,8 / 85,9 / 175,5 / 153,1 | 101,2 |
| Khách hàng theo phân khúc | 121,9 / 130,0 / 132,5 / 122,0 / 117,4 | 122,0 |
| Giao dịch tài khoản một ngày | 123,6 / 155,2 / 89,8 / 138,5 / 107,6 | 123,6 |
| Giao dịch online theo kênh, toàn kỳ | 376,2 / 352,2 / 502,6 / 387,1 / 339,4 | 376,2 |

```sql
SELECT customer_id, customer_segment, kyc_status FROM serving.mart_customer_360_current WHERE customer_id = 1;
SELECT customer_segment, count(*) FROM serving.mart_customer_360_current GROUP BY customer_segment;
SELECT count(*), sum(txn_amount) FROM silver.fact_txn_account WHERE cob_dt = DATE '2026-12-11';
SELECT payment_channel, count(*), sum(amount) FROM silver.fact_online_transaction GROUP BY payment_channel;
```

## Hồi quy cục bộ

2.494 test ngoài integration đạt, 1 test bỏ qua do đã có manifest. 132 test Spark
và 34 test Trino đạt. Trino dùng kết nối lab qua cổng 18453. Các lần thử được
thực hiện trong quá trình sửa, không phải mọi bước đều được đo lại sau mỗi thay đổi.
