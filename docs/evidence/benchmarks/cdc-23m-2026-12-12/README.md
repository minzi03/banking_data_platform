# CDC đồng thời 7 luồng trên 23 triệu giao dịch

Ngày 12/12/2026. Đo trong Docker Desktop ở môi trường cô lập, dựa trên `ed6bd74`.
Phạm vi gồm snapshot PostgreSQL qua Debezium, Kafka, Structured Streaming,
Iceberg Bronze và enrichment tài khoản. QR đi thẳng vào Kafka. Không chạy
lại toàn bộ Silver, Gold hay serving với 23 triệu giao dịch.

## Kết quả sau khi sửa

[82 mẫu lag](lag-replay.csv) và [237 batch có dữ liệu](batches-replay.csv).
Phát lại 23.050.021 offset Kafka từ đầu trên 7 topic cùng lúc. Từ khi chạy
script (12:09:03 UTC) đến mẫu đầu lag 0 (12:23:16,931 UTC) là 853,931 giây.
Tương đương **26.934 giao dịch snapshot/giây** hoặc **26.993 offset/giây**
nếu tính cả các bảng khác, QR, UPDATE và bản trùng. Phép đo gồm khởi động
và khoảng cách giữa các mẫu (lớn nhất 59,356 giây). Đây là tốc độ đọc tồn
Kafka đến checkpoint, không bao gồm thời gian Debezium đọc nguồn.

| Luồng | End offset | Snapshot/INSERT ở Bronze | UPDATE | Bản trùng loại bỏ | Lag cuối |
| --- | ---: | ---: | ---: | ---: | ---: |
| Core transaction | 12.000.009 | 12.000.000 | 1 | 8 | 0 |
| Card transaction | 6.000.001 | 6.000.000 | 1 | 0 | 0 |
| Online transaction | 5.000.008 | 5.000.000 | 1 | 7 | 0 |
| Account | 30.001 | 30.000 | 1 | 0 | 0 |
| Customer | 10.001 | 10.000 | 1 | 0 | 0 |
| Card | 6.001 | 6.000 | 1 | 0 | 0 |
| QR | 4.000 | 4.000 | 0 | 0 | 0 |

Đối soát Spark SQL theo `__cdc_operation`. Số dòng snapshot bằng số khóa
phân biệt, số offset phân biệt và số giá trị tiền khác null cho từng bảng
giao dịch. Khóa chạy từ 1 đến đúng số dòng. Tổng tiền khớp PostgreSQL.

| Bảng | Tổng tiền snapshot | Batch 100k | p50 (s) | p95 (s) |
| --- | ---: | ---: | ---: | ---: |
| Core | 150.596.569.464.461,20 | 120 | 5,719 | 12,082 |
| Card | 7.046.200.095.828,90 | 60 | 6,990 | 12,558 |
| Online | 20.337.706.375.680,10 | 50 | 7,578 | 14,788 |

Không có dòng vào DLQ hoặc bị loại do watermark. Bảng tài khoản enriched
có 30.001 dòng. Dùng trung vị và p95 theo thứ hạng làm tròn lên của
`triggerExecution`. Có 190/230 batch đầy vượt 5 giây. Trigger là lịch
khởi chạy khi còn tài nguyên, không bảo đảm độ trễ đầu cuối.

## So sánh riêng bước xử lý và ghi batch

Chạy `process_cdc_batch` trên cùng 100.000 bản ghi đầu của topic thẻ,
local[4], 3 GiB driver, dữ liệu đã materialize qua localCheckpoint thành
4 partition. Hai bảng Iceberg sandbox trống cùng schema. Làm nóng mỗi
phiên bản một lần rồi đảo thứ tự mỗi cặp. Cả hai ghi đủ 700.000 dòng.
Không tính Kafka, watermark, dedup hoặc checkpoint streaming trong phép đo này.

| Phiên bản | 6 lượt (giây) | Trung vị (giây) |
| --- | --- | ---: |
| ed6bd74 | 8,200 / 8,047 / 9,006 / 8,336 / 7,460 / 7,983 | 8,124 |
| Parse theo schema và cache dữ liệu đã chuyển kiểu | 1,841 / 2,271 / 2,266 / 1,768 / 1,714 / 1,645 | 1,804 |

Thời gian trung vị giảm 77,8% ở bước này. Không suy rộng tỷ lệ trên cho toàn pipeline.

## Lần nạp nguồn và phục hồi

Dùng `generate_all.py --scale 1 --as-of 2026-12-11`. Nhân 10 bộ giao dịch
bằng cách chép các dòng gốc 9 lần trong từng bảng, cộng i × số dòng gốc
vào khóa chính với i từ 1 đến 9. Giữ nguyên các thuộc tính và khóa ngoại.
Có 23 triệu mã giao dịch riêng theo từng bảng, nhưng phân bố giá trị lặp lại.

- Ba connector cùng chạy snapshot. Bảy truy vấn dùng chung một Spark driver.
  Đã gửi 1.000 QR trước snapshot và 2.000 trong lúc đọc PostgreSQL.
  Sau khi bắt kịp, chạy một transaction gồm sáu UPDATE giữ nguyên
  `last_updated` trên khóa 1 của từng bảng và đồng thời gửi 1.000 QR nữa.
  Cả sáu UPDATE đi qua WAL đến Bronze.
- [103 mẫu lag](lag.csv) và [batch có dữ liệu](batches.csv). Từ lúc bắt đầu
  đăng ký connector (10:27:28 UTC) đến mẫu đầu đủ snapshot và lag 0
  (12:06:56 UTC) là 5.968 giây, khoảng 3.854 giao dịch/giây tính cả gián đoạn.
  Hai khoảng trống giữa mẫu dài 611,8 và 4.390,5 giây. Không suy diễn lag
  trong khoảng trống. Đỉnh tổng quan sát được là 2.092.022 offset.
  Khoảng cách từ mẫu đầu nhận đủ snapshot đến mẫu đầu hết tồn là 20,1 giây.
- Worker ban đầu giới hạn 7.600 MiB, sau đó nâng lên 9.500 MiB.
  RocksDB báo `Insert failed due to LRU cache being full` với cache 384 MiB.
  Khởi động lại bảy truy vấn với cùng checkpoint, nâng lên 1.536 MiB,
  giới hạn 3 write buffer, mỗi buffer 16 MiB. Không xóa offset.
- Luồng online loại 7 bản trùng. Core nhận 12.000.008 bản snapshot với
  12 triệu khóa và tổng tiền dư 79.718.638,28. Đã bật dedup cho cả core
  và thẻ theo dấu vân tay toàn payload, gồm thao tác và timestamp, với
  watermark 10 phút. Kiểm chứng bằng cách phát lại từ đầu vào bảng trống
  và checkpoint mới. Bronze append vẫn có thể ghi trùng khi lỗi xảy ra
  giữa lúc ghi bảng và commit checkpoint. Dedup chỉ có hiệu lực trong cửa sổ
  còn lưu trạng thái.

## Cách chạy lại

Dùng stack riêng với Kafka một partition mỗi topic, broker LZ4, producer
Debezium LZ4, linger 10 ms, batch 131.072 byte. Docker có 16 CPU logic,
khoảng 23,5 GiB RAM dùng chung. Khởi tạo bảng Iceberg và nạp `silver.dim_branch`
trước khi chạy. Tạo đủ 7 topic và cấp quyền truy cập MinIO cho Spark và boto3
qua môi trường. Dùng hai terminal trong worker tại `/opt/project`.

```bash
python3 scripts/measure_cdc_lag.py --interval 10 > /tmp/lag.jsonl
# Terminal thứ hai
bash scripts/run_cdc_stress.sh
```

Script chạy local[8], driver 4.200 MiB, FAIR, RocksDB, trigger 5 giây.
Mỗi truy vấn có checkpoint riêng. Ba topic giao dịch có tối đa 100.000
offset mỗi trigger và `minPartitions=4`. Lỗi ở một truy vấn dừng cả nhóm.
Chế độ thông thường vẫn nhận một `--config`, có thể lặp cờ này để chạy
nhiều truy vấn. Không chạy hai driver trên cùng checkpoint.

Để đo replay, giữ nguyên topic và thay đích trong bản sao cấu hình sang
bảng trống cùng schema (hậu tố `_replay`, kể cả enrichment), đổi đường dẫn
`/checkpoints/cdc/` thành `/checkpoints/replay/`. Khởi chạy từ earliest.
Đối với hệ thống đã có dữ liệu, việc thêm toán tử stateful cho core và thẻ
cần kế hoạch chuyển checkpoint. Dừng writer cũ, dùng checkpoint mới và
bảng riêng, so khớp dữ liệu trước khi chuyển đọc. Chỉ replay từ earliest
nếu Kafka còn đủ lịch sử. Không đổi state store trên checkpoint đang dùng.

Lag mỗi partition bằng end offset Kafka trừ next offset của batch lớn nhất
đã có file commit trong checkpoint Spark v1. Cộng từng partition theo topic.
Không dùng offset của consumer group tạm. Mẫu cách nhau khoảng 10 giây,
không đồng bộ nguyên tử giữa Kafka và S3. Đỉnh tổng là cực đại của tổng
tại cùng mẫu. Số liệu batch lấy từ Spark progress, chỉ giữ batch có đầu vào.
