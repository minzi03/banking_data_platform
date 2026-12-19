# Phase 7.8 – Kích thước nhóm dòng Parquet trên Gold

**Kết quả lab.** Giữ cách chia khoảng theo rủi ro của Phase 7.5 và giảm kích thước nhóm dòng đích từ 128 xuống 16 MiB. Với mã khách hàng trung vị, lượng đọc giảm khoảng 76% ở cả hai bảng. Thời gian trung vị giảm 33,6% cho AML và 32,7% cho Fraud. Khi lọc theo mức rủi ro cao nhất, thời gian giảm 17,9% và 35,3%. Chưa thay đổi pipeline vì cần đo thêm chi phí ghi và kiểm thử E2E.

## Phương pháp

Dùng bản sao lạnh 23.161.000 giao dịch, ngày chốt 18/12/2026, worker Spark 6 GiB không swap. [Script lab](../scripts/benchmark/parquet_groups.py) đọc một snapshot cố định mỗi bảng và lưu tạm trên đĩa cùng hai phân vùng đã sắp xếp theo rủi ro và khách hàng. Đặt thuộc tính bảng Iceberg trước từng lần ghi rồi khôi phục trong khối finally. Kiểm tra số dòng mỗi file và số offset trong metadata thay vì giả định cấu hình có hiệu lực.

- AML có 5.913.153 và 6.170.847 dòng mỗi file, Fraud có 5.969.279 và 6.114.721. Mỗi file tăng từ 1 lên 3 nhóm dòng, số file giữ nguyên. Tổng dung lượng hai file AML tăng 9,3% và Fraud tăng 12,6%.
- Đối chiếu độc lập toàn bộ cột bằng Trino cho 12.084.000 dòng mỗi bảng, checksum khớp trước và sau, AML `7BDF44A46243A50F`, Fraud `4823E262B8531746`.
- [Truy vấn Phase 7.7](GOLD_CUSTOMER_LAYOUT.md) chạy trên hai snapshot cùng bảng. Mỗi trường hợp có một cặp làm nóng và sáu cặp đo đổi thứ tự. Cả 168 truy vấn đo và 28 lượt làm nóng đều khớp số dòng, tổng tiền và checksum mã giao dịch. Bảng ghi trung vị thời gian phía client và số byte đọc vật lý.

| Bảng | Bộ lọc | ms 128 | ms 16 | Δ thời gian | MiB đọc 128 | MiB đọc 16 |
|---|---|---:|---:|---:|---:|---:|
| AML | all | 402.5 | 257.2 | -36.1% | 48.94 | 53.11 |
| AML | flag | 202.7 | 166.5 | -17.9% | 25.03 | 5.42 |
| AML | customer | 208.2 | 152.9 | -26.6% | 38.01 | 17.93 |
| AML | both | 199.0 | 140.9 | -29.2% | 25.12 | 6.45 |
| AML | customer_low | 189.3 | 138.1 | -27.0% | 38.01 | 17.93 |
| AML | customer_median | 195.7 | 130.0 | -33.6% | 49.07 | 11.38 |
| AML | customer_high | 179.3 | 125.7 | -29.9% | 25.10 | 6.45 |
| Fraud | all | 387.0 | 258.2 | -33.3% | 48.67 | 53.18 |
| Fraud | flag | 174.2 | 112.7 | -35.3% | 24.61 | 6.21 |
| Fraud | customer | 166.4 | 117.6 | -29.3% | 37.66 | 16.65 |
| Fraud | both | 228.3 | 135.3 | -40.7% | 24.74 | 6.23 |
| Fraud | customer_low | 146.1 | 162.9 | 11.5% | 37.66 | 16.65 |
| Fraud | customer_median | 174.8 | 117.6 | -32.7% | 48.88 | 11.65 |
| Fraud | customer_high | 155.1 | 116.2 | -25.1% | 24.73 | 6.23 |

`all` quét cả ngày, `flag` lọc mức rủi ro cao nhất, `customer` lọc khách hàng mẫu, `both` kết hợp hai điều kiện. Ba hậu tố low, median và high lấy mã nhỏ nhất, trung vị gần đúng theo dòng và lớn nhất. Lọc mã nhỏ nhất trên Fraud chậm hơn 11,5% dù đọc ít hơn. Quét toàn ngày đọc nhiều byte hơn. Các mẫu này chưa đại diện cho mọi truy vấn hoặc thời gian khi tải cao.

## Chạy lại

Dùng lab mới, chỉ ghi vào bản sao dùng một lần từ nguồn bankstress đã dừng. Các lệnh sau chạy từ thư mục gốc dự án.

```powershell
$lab = 'bankdrair781'
python -m scripts.benchmark.io_performance $lab clone
if ($LASTEXITCODE) { throw 'Clone failed' }
python -m scripts.benchmark.customer_layout $lab
if ($LASTEXITCODE) { throw 'Lab setup failed' }
docker exec -w /opt/project "$lab-spark-worker-1" /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1536m --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=3 --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=64 --conf spark.sql.adaptive.advisoryPartitionSizeInBytes=16m --conf spark.sql.defaultCatalog=spark_catalog /opt/project/scripts/benchmark/parquet_groups.py
if ($LASTEXITCODE) { throw 'Inspect file metadata' }
```

Chạy [bộ đo Trino](GOLD_TRINO_PRUNING.md) với tên container lab hiện tại, ID từ từng dòng PAIR, `--day 2026-12-18 --repeats 6 --stratified`. Lưu báo cáo ngoài Git, dọn tài nguyên của đúng lab. Đây là thử nghiệm vật lý trên snapshot lịch sử, không đánh giá độ mới dữ liệu theo đồng hồ hiện tại.
