# Phase 7.6 – Trino đọc bao nhiêu dữ liệu sau khi đổi cách ghi Gold?

**Khuyến nghị** giữ chế độ ghi theo khoảng ở dạng tùy chọn. Với hai truy vấn chỉ lọc theo mức rủi ro, Trino đọc ít hơn khoảng một nửa số byte. Truy vấn theo một khách hàng lại chậm hơn 38–47% và đọc hơn gấp đôi số byte. Cần cân nhắc tần suất của từng loại truy vấn trước khi chọn cấu hình cho dashboard.

## Kết quả ngày nghiệp vụ 18/12/2026

Đo trên một bản sao lạnh của bộ 23.161.000 giao dịch, gồm 12.084.000 giao dịch tài khoản, 6.042.000 thẻ và 5.035.000 trực tuyến. AML và Fraud đều có 12.084.000 dòng tại ngày chốt. Dùng cùng Trino, cùng dữ liệu và truy vấn từng phiên bản Iceberg bằng `FOR VERSION AS OF`. Trước là một file sau bảo trì, sau là hai file do [clustered_write](../code_etl/gold/base_job/gold_job.py) của Phase 7.5 tạo từ chính snapshot trước.

Bảng ghi trung vị thời gian phía client (ms) và `physicalInputBytes` (MiB). Mỗi trường hợp chạy một cặp làm nóng rồi sáu cặp đo, đảo thứ tự trước/sau ở mỗi cặp. Tổng cộng 96 truy vấn đo và 16 truy vấn làm nóng. Mỗi truy vấn phải trả đúng cùng số dòng khớp, tổng tiền và checksum mã giao dịch. Các phép thống kê file và chọn mẫu nằm ngoài thời gian đo.

| Bảng | Bộ lọc | Dòng khớp | ms trước | ms sau | Δ thời gian | MiB trước | MiB sau |
|---|---|---:|---:|---:|---:|---:|---:|
| AML | Toàn ngày | 12084000 | 572.3 | 353.5 | -38.2% | 47.70 | 48.92 |
| AML | Mức rủi ro | 602052 | 593.9 | 182.4 | -69.3% | 47.75 | 24.52 |
| AML | Khách hàng | 678 | 178.2 | 246.2 | 38.2% | 16.17 | 37.57 |
| AML | Cả hai | 30 | 272.2 | 213.7 | -21.5% | 16.23 | 24.60 |
| Fraud | Toàn ngày | 12084000 | 635.3 | 423.9 | -33.3% | 47.51 | 48.67 |
| Fraud | Mức rủi ro | 9520 | 657.8 | 185.3 | -71.8% | 47.57 | 23.74 |
| Fraud | Khách hàng | 1973 | 207.9 | 306.0 | 47.2% | 16.19 | 36.93 |
| Fraud | Cả hai | 10 | 483.9 | 230.9 | -52.3% | 16.26 | 23.88 |

- Mọi truy vấn đều lọc ngày chốt. Mức rủi ro là giá trị cao nhất thực có, `alert_generated = 1` cho AML và `risk_level = 3` cho Fraud. Truy vấn theo khách hàng lấy mã nhỏ nhất có mức này trong từng bảng. Mỗi bảng chỉ lấy một khách hàng, nên không suy rộng cho toàn bộ tập khách hàng.
- Với điều kiện mức rủi ro, riêng lẻ hoặc kèm khách hàng, chỉ một trong hai file mới có khoảng giá trị phù hợp. Trino báo trung vị 6.040.031 dòng xử lý cho AML và 5.888.315 cho Fraud, so với 12.084.000 trước đó. Khi chỉ lọc khách hàng, cả hai file đều có thể chứa khóa cần tìm và Trino vẫn xử lý 12.084.000 dòng.
- [Bộ đo](../scripts/benchmark/gold_pruning.py) tính số file có thể khớp bằng min/max thực tế của mỗi cột theo `"$path"`. Đây là cận trên theo miền giá trị, không phải bộ đếm lần mở file. Truy vấn kết hợp đọc ít dòng hơn nhưng nhiều byte hơn. Thời gian, số dòng xử lý và lượng đọc phản ánh các chi phí khác nhau.
- Đây là phép thử đọc sau thay đổi bố trí, không thay đổi DAG, phép tính Gold, contract hay ngưỡng kiểm tra. Kết quả xác minh E2E và checksum toàn bộ cột nằm trong [Phase 7.5](GOLD_PERFORMANCE.md).

## Chạy lại trong lab

Dùng lab cô lập với bản sao từ `python -m scripts.benchmark.io_performance bankdrair761 clone`, volume nguồn dừng và chỉ đọc. Chọn tên mới nếu lab đã tồn tại. Các dịch vụ cần thiết là PostgreSQL, MinIO, Iceberg REST, Trino, Spark master và worker. Worker giới hạn 6 GiB, không swap.

Khi đã có hai snapshot trên cùng bảng, có thể chạy trực tiếp bộ đo chỉ đọc. Nếu cần dựng snapshot sau, chỉ thực hiện trên bản sao dùng một lần. Trong Spark session của lab, lưu ID snapshot main của từng bảng trước khi ghi. Đọc đúng ID đó bằng `spark.read.option("snapshot-id", str(before)).table(target)`, lọc ngày chốt và kiểm tra 12.084.000 dòng. Dùng `clustered_write(df, target, 2)` với `local[2]`, heap 1.536 MiB và 64 phân vùng shuffle. Lấy ID main mới từ bảng metadata `.refs`. Giữ cả hai snapshot đến khi đo xong.

Đặt `$before` và `$after` theo từng bảng, không dùng ID của lab khác. Chạy từ thư mục gốc repo, thay tên bảng bằng `fraud_risk_txn` cho lượt thứ hai.

```powershell
$trino = 'bankdrair761-trino'
$table = 'aml_monitoring'
docker cp scripts/benchmark/gold_pruning.py "${trino}:/tmp/gold_pruning.py"
docker exec $trino python3 /tmp/gold_pruning.py $table $before $after --day 2026-12-18 --repeats 6
if ($LASTEXITCODE) { throw 'Inspect Trino benchmark' }
docker cp "${trino}:/tmp/$table-pruning.json" "../_bench/$table-pruning.json"
```

Bộ đo dùng TLS qua localhost trong container, kiểm tra chứng chỉ và đọc thông tin đăng nhập từ môi trường Trino. JSON lưu chỉ số từng lần đo, số dòng khớp và số file có thể khớp. Giữ báo cáo ngoài Git và chỉ dọn tài nguyên thuộc lab sau khi kiểm tra.

Xem [Phase 7.7 – tra cứu theo khách hàng](GOLD_CUSTOMER_LAYOUT.md) để so sánh hai cách chia khoảng trên cùng dữ liệu.
