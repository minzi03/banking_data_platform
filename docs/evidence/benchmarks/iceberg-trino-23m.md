# Bảo trì Iceberg và Trino trên bộ nền 23 triệu giao dịch

Ngày 13/12/2026, lab Docker Desktop tách riêng, Iceberg REST trên MinIO, Spark
3.5.3 và Trino 443 một node. Bộ nền ngày 11/12 có 12.000.000 giao dịch tài
khoản, 6.000.000 thẻ và 5.000.000 online. Lab vẫn giữ 161.000 giao dịch tăng
thêm đến ngày nghiệp vụ mô phỏng 18/12. Các truy vấn Silver lọc trực tiếp
trên `cob_dt` đến 11/12, các truy vấn CDC và Serving giới hạn dải mã nguồn.
Nhật ký CDC chứa nhiều thao tác trên một khóa, có thêm 11 sự kiện trong
dải mã. Không cộng các tầng để tính số giao dịch.

## Kiểm kê và lựa chọn bố trí

Kiểm kê 111 bảng. Loại 15 bảng replay và soak khỏi bảo trì.
Kích thước tính từ metadata files của snapshot hiện tại, gồm cả delete file
(nếu có). Cột giữa là lượt binpack 128 MiB ban đầu chạy 278 giây với Spark
local[4], heap 3.800 MiB và 32 shuffle partition. Cột cuối thêm thử nghiệm
sắp xếp fraud theo mã giao dịch và điều chỉnh song song cho hai bảng online. Cả hai giữ nguyên lịch sử.

| Chỉ số trên 96 bảng | Trước | Binpack | Sau tối ưu online và sort fraud |
|---|---:|---:|---:|
| Data file | 3.905 | 3.013 | 3.054 |
| File dưới 32 MiB | 3.889 | 2.989 | 3.033 |
| File nhỏ cùng phân vùng có ít nhất 2 file nhỏ | 923 | 0 | 46 |
| Manifest hoạt động | 702 | 116 | 112 |
| Byte trong snapshot hiện tại | 2.967.124.778 | 2.927.470.552 | 3.113.400.406 |
| Delete file | 0 | 0 | 0 |

- Lượt đầu gộp 19 bảng từ 923 xuống 31 data file, trong đó 23 còn dưới
  32 MiB. Viết lại manifest cho 58 bảng. Hai tập giao nhau, tổng 68 bảng
  thay đổi. Bronze CDC tài khoản từ 189 xuống 4 file, thẻ từ 140 xuống 3,
  online từ 102 xuống 3. Silver online current từ 256 xuống 2 file.
- Ba fact Silver có 435 phân vùng ngày mỗi bảng, mỗi phân vùng một file.
  Không đổi phân vùng để giữ khả năng lọc theo ngày và ghi đè từng ngày.
  Mục tiêu giảm 80% file nhỏ chỉ đạt trên nhóm gộp, toàn bộ 96 bảng giảm
  23,1% ở lượt đầu. Dung lượng vật lý bucket vẫn có thể tăng vì snapshot
  cũ còn tham chiếu các file ban đầu.
- Phép thử mở rộng sort gặp áp lực RAM nên dừng sau bảng fraud. Chỉ bảng
  này có snapshot thay đổi ở lần kiểm kê đó. Không bật sort hàng loạt.
  Trên cùng dữ liệu 12.084.000 dòng, file fraud lần lượt là 5, 1 và 22.
  Dung lượng từ 80.264.844 xuống 77.129.764 rồi lên 280.126.200 byte.
  So sánh 5 lượt mỗi phương án sau warm-up, luân phiên thứ tự truy vấn.

| P50 fraud trên Trino | Gốc | Binpack | Sort theo txn_id |
|---|---:|---:|---:|
| Phân nhóm risk_level trên 12 triệu mã | 368 ms | 863 ms | 473 ms |
| Đếm và cộng tiền mã 11.000.001–11.001.000 | 231 ms | 458 ms | 107 ms |
| Input trung vị cho dải mã | 49.451.745 B | 48.503.461 B | 3.940.529 B |

Vì vậy lịch mặc định giữ bố trí fraud hiện có trong khoảng 32–320 MiB
khi không quá 48 file. Chỉ chọn `--risk-lookup` cho nhu cầu tra cứu theo
dải mã. Không áp dụng cho mọi bảng. Nếu đã có 6–48 file, job tránh sort lại.
Không có thay đổi mặc định toàn cụm Trino.

### Điều chỉnh song song cho online

Trên snapshot binpack và sort fraud, hai truy vấn online chậm hơn dù lượng
đọc giảm. Với Spark local[2], heap 1.450 MiB, 12 shuffle partition, thử
sort theo offset Kafka ở Bronze online và transaction_id ở Silver online
current. Mục tiêu 12 MiB/file, lượt này mất 48 giây. Từ 3 và 2 file lên 13
và 12 file, giúp Trino có nhiều phần việc song song hơn. Mặc định áp dụng
cho hai bảng này trong khoảng 32–320 MiB nếu ngoài dải 6–48 file.
Đã xác thực lại cả hai bằng [đối soát snapshot](../../../scripts/benchmark/verify_iceberg.py)
trong 20 giây, gồm kiểm tra không phát sinh append CDC khi đọc qua các
snapshot mới. Hai bảng này không thay đổi bảng fact_online_transaction
mà data contract kiểm tra.

Sau các điều chỉnh, 19 bảng còn 72 file, 67 dưới 32 MiB (giảm 92,7%).
Trong 96 bảng, file nhỏ giảm 22,0%, manifest giảm 84,0%. Kích thước
dữ liệu đang hoạt động tăng 4,9% do thử nghiệm sort fraud. Phép đo dưới
đây gồm cả tùy chọn đó, không phải kết quả chạy DAG mặc định từ đầu.

## Benchmark xen kẽ

Cùng 9 truy vấn trên hai snapshot cố định bằng `FOR VERSION AS OF`.
Một vòng làm nóng, sáu vòng đo mỗi bên và sáu vòng EXPLAIN ANALYZE
riêng. Đảo thứ tự trước/sau theo vòng và câu SQL. Tổng hợp 54 thời gian
server mỗi bên, phân vị theo thứ hạng làm tròn lên. Sáu mẫu mỗi câu
nên P95 của từng câu là mẫu lớn nhất. Không suy ra SLA từ một máy.
Mã [benchmark](../../../scripts/benchmark/trino_iceberg.py) so SHA-256
của các kết quả đã sắp thứ tự và kiểm tra số dòng. Không thay quyền Trino.

Lượt đo tuần tự ban đầu (45 mẫu mỗi bên) cho P95 951 → 1.571 ms sau
binpack, dù lượng đọc giảm 44,7%. Sau khi máy chịu áp lực RAM trong
thử nghiệm sort, đã tách Spark và Trino, dùng time travel để tránh so
hai khoảng tải khác nhau. Lượt xen kẽ đầu, trước khi chỉnh hai bảng
online, cho P95 699 → 617 ms, P50 338 → 383 ms. Không trộn các lượt đo.

[Số đo gốc và SHA-256 của 108 lượt](iceberg-trino-23m.json)

| SQL | P50 ms | P95 ms | Planning P50 ms | Input MiB |
|---|---:|---:|---:|---:|
| all | 396 → 373 | 764 → 630 | 39.45 → 33.54 | 5678.5 → 3299.1 |
| cdc_account | 730 → 398 | 841 → 494 | 75.33 → 29.68 | 1309.3 → 400.4 |
| cdc_card | 415 → 417 | 476 → 488 | 39.68 → 23.06 | 899.1 → 186.9 |
| cdc_online | 338 → 203 | 465 → 408 | 34.34 → 33.54 | 861.3 → 165.3 |
| day | 104 → 99 | 120 → 129 | 29.3 → 33.0 | 2.2 → 2.2 |
| online_current | 261 → 221 | 320 → 248 | 39.45 → 25.94 | 393.2 → 195.1 |
| risk | 333 → 315 | 394 → 359 | 28.17 → 26.49 | 283.2 → 419.1 |
| silver_account | 549 → 533 | 764 → 827 | 39.48 → 38.03 | 1155.6 → 1155.6 |
| silver_card | 417 → 379 | 533 → 516 | 38.27 → 38.29 | 398.5 → 398.5 |
| silver_online | 430 → 376 | 625 → 633 | 35.72 → 33.29 | 376.1 → 376.1 |

Lượt cuối so với bộ gốc cho P95 giảm 17,54%, planning P50 giảm
14,98%, lượng đọc giảm 41,90%. Cả 54 cặp khớp SHA-256 và khớp
lượt đơn ban đầu. Tổng CPU truy vấn từ 67.987 xuống 50.915 ms.
P95 nhóm CDC từ 841 xuống 494 ms (giảm 41,3%). Mục tiêu giảm 30%
cho P95 và planning toàn bộ chưa đạt. P95 tăng ở cdc_card, day,
silver_account và silver_online. Silver vẫn đọc cùng lượng dữ liệu.
Query day dùng đúng 1 ngày, còn các query silver_* đọc 428 ngày của
bộ nền. Nếu cần so lại, giữ nguyên snapshot và tắt các writer trong lab.

## Đối soát

- Toàn bộ 111 bảng giữ nguyên tổng record_count từ metadata. Với 68 bảng
  thay đổi, chạy count và tổng xxhash64 toàn bộ cột (cast decimal(38,0)
  trước khi cộng) trước và sau trên tổng cộng 297.592.904 dòng mỗi lượt.
  Khớp 68/68. Đây là kiểm tra xác suất bằng hash, không chứng minh hai
  tập dòng bằng nhau tuyệt đối.
- Đọc tăng dần từ snapshot trước tới sau của 7 bảng Bronze CDC trả 0
  sự kiện mới. Kiểm tra expiration và dò orphan trên bảng thử 4 dòng.
  Bốn file gộp thành một, không có file quá hạn hay mồ côi. Không chạy
  xóa thực trên dữ liệu nghiệp vụ.
- Các YAML gốc của `governance/datasets` khớp từng byte với commit
  `713ba0f`. Dùng `validate_contract` với `ContractEnforcer(as_of=...)`
  theo ngày nghiệp vụ mô phỏng như [kiểm thử 7 ngày](recovery-week-23m.md).
  Hai lượt trước và sau đều đạt 1 Bronze, 13 Silver, 11 Gold và 9 Serving
  ngày 18/12, không WARN/FAIL. Kiểm thêm 25 contract lịch sử ngày 11/12
  đều đạt. Chín bảng Serving là current của 18/12 nên không chấm như dữ
  liệu lịch sử 11/12. Không đổi ngưỡng hay đồng hồ production.

## Chạy lại

Thực hiện khi không có writer trong lab và giữ snapshot cho tới khi đối
soát xong. Trong Spark worker tại `/opt/project`, dùng đường dẫn chung
đọc được từ host. Thư mục kết quả nên nằm ngoài Git.

```bash
job=code_etl/shared/ops/iceberg_maintenance.py
spark-submit --master 'local[4]' --driver-memory 3800m \
  --conf spark.sql.defaultCatalog=spark_catalog "$job" \
  --mode optimize --output /opt/project/ice-result.json
spark-submit --master 'local[2]' scripts/benchmark/verify_iceberg.py \
  ice-result.json.before ice-result.json
```

Để thử riêng bố trí tra cứu, lưu kết quả lần đầu và chạy lại lệnh optimize
với `--risk-lookup` cùng output khác. Trên host tại gốc repo dùng Python có
gói trino, tài khoản manifest_collector đã bootstrap và chứng chỉ của lab.
Dùng cổng 8453 cho stack chính, 18453 cho lab này.

```bash
python -m scripts.benchmark.trino_iceberg paired.json --port 18453 \
  --pair ice-result.json.before ice-result.json --repeats 6
```

Chạy không có `--pair` để đo phiên bản hiện tại, dùng `--compare` với JSON
của lượt đơn trước đó. Mỗi tên output chỉ dùng một lần. Có thể thử
`--threshold 0B`, `1MB` hoặc `3MB` ở cấp session. Phép đo báo cáo dùng
mặc định 3MB. Dữ liệu khác bộ sinh 23M cần điều chỉnh dải mã và `--day`.

## Vận hành

- DAG `ops_maintenance_weekly_dag` chạy 03:00 Chủ nhật giờ Việt Nam.
  `--mode inventory` chỉ kiểm kê. `--mode optimize` gộp ở cấp bảng khi
  phát hiện file nhỏ chung phân vùng, Iceberg quyết định nhóm thực tế.
  Ngưỡng repack là 5 manifest. Cả hai ghi JSON nguyên tử. Sau khi cập nhật
  Compose cần build lại freshness-exporter và gắn volume iceberg-inventory
  cho worker cùng exporter trước khi chạy. Grafana **Iceberg • Table
  maintenance** hiển thị 10 ô. Cảnh báo khi thiếu kiểm kê, cũ quá 8 ngày
  hoặc có từ 100 file nhỏ chung phân vùng trong một bảng.
- Để kiểm tra orphan, dùng `--mode orphans --table lakehouse.silver.dim_product`.
  Mặc định dry-run. Chỉ thêm `--delete-orphans` sau khi xem xét vị trí
  lưu trữ, writer đang chạy, quyền sở hữu file và khả năng phục hồi.
  Không dùng trên thư mục dùng chung. Grace period 7 ngày.
- `--mode expire_only` và `--mode full` yêu cầu danh sách `--table` cụ thể.
  Hai mode này thực sự có thể xóa snapshot cũ hơn 7 ngày, giữ tối thiểu
  3 snapshot nếu có. Full chỉ dò orphan. Không dọn bảng CDC nguồn hay
  Serving qua CLI này. Kiểm tra watermark, nhánh/tag, nhu cầu time travel
  và backup trước khi dọn. Lịch mặc định không xóa lịch sử.
