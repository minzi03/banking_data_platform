# Phase 7.7 – Trino tra cứu theo khách hàng trên Gold

**Giữ cách ghi hiện tại cho pipeline.** Khi chia file theo khách hàng, Trino chỉ cần xét một trong hai file ở mọi điểm tra cứu đã đo. Với mã trung vị, số byte đọc giảm khoảng 49% ở cả hai bảng, nhưng thời gian AML tăng 29,2% và Fraud chỉ giảm 2,6%. Cấu hình này cũng làm truy vấn AML theo mức rủi ro đọc gấp đôi số byte.

## Thiết kế

Từ cùng một snapshot ngày 18/12/2026, [script lab](../scripts/benchmark/customer_layout.py) tạo hai snapshot kế tiếp trên bản sao dùng một lần. Cả hai giữ nguyên cột, dữ liệu và ngày chốt.

- **Trước** dùng hàm ghi [Phase 7.5](GOLD_PERFORMANCE.md), chia hai khoảng theo cặp mức rủi ro và mã khách hàng.
- **Sau** chia hai khoảng theo mã khách hàng, rồi sắp theo mức rủi ro và mã khách hàng trong mỗi file. Kết quả cũng có hai file. Thử truyền kích thước nhóm dòng Parquet 16 MiB qua tùy chọn ghi, nhưng metadata `$files.split_offsets` vẫn chỉ có một offset mỗi file. Chưa có bằng chứng rằng tùy chọn này tạo nhóm dòng nhỏ hơn.

Lab dùng bản sao lạnh của 23.161.000 giao dịch, trong đó 12.084.000 giao dịch tài khoản, 6.042.000 thẻ và 5.035.000 trực tuyến. Spark worker 6 GiB, không swap, JVM local hai luồng với heap 1.536 MiB. Không có OOM. Chỉ thay đổi công cụ thử nghiệm, không cập nhật DAG, cấu hình sản xuất hay ngưỡng SLA. Xem [kết quả E2E trước đó](GOLD_PERFORMANCE.md).

## Kết quả

So sánh bằng time travel trong cùng Trino. Mỗi truy vấn có một cặp làm nóng và sáu cặp đo đảo thứ tự. Tổng cộng 168 lần đo và 28 lượt làm nóng. Bảng trình bày trung vị thời gian phía client và lượng đọc vật lý. Số dòng khớp, tổng tiền và checksum mã giao dịch phải bằng nhau cho mỗi cặp.

| Bảng | Bộ lọc | Dòng khớp | ms trước | ms sau | Δ thời gian | MiB trước | MiB sau |
|---|---|---:|---:|---:|---:|---:|---:|
| AML | Toàn ngày | 12084000 | 515.7 | 610.7 | 18.4% | 48.92 | 48.94 |
| AML | Mức rủi ro | 602052 | 230.6 | 235.3 | 2.0% | 24.52 | 48.96 |
| AML | Khách mẫu | 678 | 248.3 | 300.6 | 21.1% | 37.57 | 24.98 |
| AML | Cả hai | 30 | 269.4 | 259.7 | -3.6% | 24.60 | 24.99 |
| AML | Mã nhỏ nhất | 678 | 237.2 | 243.7 | 2.8% | 37.57 | 24.98 |
| AML | Mã trung vị | 1133 | 218.5 | 282.4 | 29.2% | 49.05 | 24.98 |
| AML | Mã lớn nhất | 1807 | 204.9 | 207.4 | 1.2% | 24.59 | 24.07 |
| Fraud | Toàn ngày | 12084000 | 387.8 | 317.2 | -18.2% | 48.67 | 48.67 |
| Fraud | Mức rủi ro | 9520 | 144.0 | 162.8 | 13.0% | 23.84 | 23.93 |
| Fraud | Khách mẫu | 1973 | 171.7 | 155.4 | -9.5% | 37.01 | 23.95 |
| Fraud | Cả hai | 10 | 188.7 | 191.8 | 1.6% | 23.97 | 23.97 |
| Fraud | Mã nhỏ nhất | 678 | 153.0 | 155.5 | 1.6% | 37.01 | 23.95 |
| Fraud | Mã trung vị | 1038 | 175.3 | 170.8 | -2.6% | 48.87 | 24.91 |
| Fraud | Mã lớn nhất | 1807 | 145.0 | 146.4 | 1.0% | 23.96 | 24.91 |

Khách mẫu là khách có mã nhỏ nhất ở mức rủi ro cao nhất. Ba điểm bổ sung là min, phân vị 50% gần đúng theo dòng và max của mã khách hàng. Chúng có thể trùng với khách mẫu. Không coi các điểm này là mẫu đại diện toàn bộ người dùng. Thời gian đo trên máy dùng chung có thể biến động.

Đối chiếu riêng bằng Trino cho cả hai snapshot đạt 12.084.000 dòng mỗi bảng. Checksum trên tất cả cột khớp giữa hai cách ghi và với kết quả Phase 7.5, AML `7BDF44A46243A50F` và Fraud `4823E262B8531746`. Thử nghiệm kế tiếp nên tách tác động của kích thước nhóm dòng Parquet, giữ nguyên thứ tự và số file, xác nhận metadata vật lý trước khi đo.

## Chạy lại

Dùng máy có nguồn `bankstress` đã dừng và image của lab. Chọn tên `bankdrair` kèm số chưa sử dụng. Script chỉ ghi vào bản sao, thay partition ngày chốt hai lần. Không chạy trên stack chính hoặc tái sử dụng lab đang hoạt động.

```powershell
$lab = 'bankdrair771'
python -m scripts.benchmark.io_performance $lab clone
if ($LASTEXITCODE) { throw 'Clone failed' }
python -m scripts.benchmark.customer_layout $lab
if ($LASTEXITCODE) { throw 'Start failed' }
docker exec -w /opt/project "$lab-spark-worker-1" /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1536m --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=3 --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=64 --conf spark.sql.adaptive.advisoryPartitionSizeInBytes=16m --conf spark.sql.defaultCatalog=spark_catalog /opt/project/scripts/benchmark/customer_layout.py
if ($LASTEXITCODE) { throw 'Layout build failed' }
```

Đọc hai dòng `PAIR` để lấy tên bảng và ID trước/sau. Chạy [bộ đo Trino](GOLD_TRINO_PRUNING.md) cho từng bảng với đúng ID tương ứng, thêm `--stratified` vào sau `--repeats 6`. Lưu JSON bên ngoài repo. Sau khi xác nhận kết quả, chỉ dọn container, mạng và volume mang nhãn của lab vừa tạo.

Xem [Phase 7.8 – kiểm tra nhóm dòng Parquet](GOLD_PARQUET_GROUPS.md).
