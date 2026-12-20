# Phase 7.5 – Tối ưu Gold ở giới hạn 6 GiB

Hai lab Airflow HA dùng bản sao độc lập từ cùng nguồn `bankstress` đã dừng. Mỗi lab có mạng Docker nội bộ, volume riêng và giới hạn Spark worker 6.144 MiB, không swap. Mỗi ứng dụng Gold vẫn dùng `local[2]` với heap 1.536 MiB, chạy tối đa hai ứng dụng đồng thời. PostgreSQL và các dịch vụ khác có ngân sách riêng. Cả hai dùng [Serving Phase 7.4](SERVING_RECONCILIATION.md).

Dữ liệu gồm 12.084.000 giao dịch tài khoản, 6.042.000 giao dịch thẻ và 5.035.000 giao dịch trực tuyến. Bronze và Silver nạp lại 435 ngày từ 10/10/2025 đến 18/12/2026 cho ba bảng này. Gold xử lý ngày chốt 18/12, gồm cả truy vấn đọc lịch sử. Dữ liệu CDC đã được hợp nhất trước.

## Thay đổi

- [Churn](../code_etl/gold/segmentation/churn_prediction.yml) vẫn chọn phiên bản mới nhất của từng giao dịch trước khi lọc ngày và trạng thái. Sau `ROW_NUMBER() = 1`, mỗi nguồn có tối đa một dòng cho từng mã giao dịch. Bốn phép đếm 30/90 ngày dùng `COUNT(CASE … THEN txn_id END)` để bỏ bước loại trùng dư thừa và vẫn loại mã NULL. Thay đổi SQL này áp dụng cho cả cấu hình mặc định.
- [Chế độ Gold](../airflow/plugins/spark_resources.py) dùng 64 phân vùng shuffle ban đầu và kích thước đích AQE 16 MiB cho ba task Spark Gold. Chỉ bật khi chọn `BANK_SPARK_GOLD_TUNED=1` cùng cấu hình compact. Cấu hình khác giữ nguyên.
- [Ghi Iceberg](../code_etl/gold/base_job/gold_job.py) lưu tạm kết quả ba truy vấn nặng trên đĩa trong thời gian kiểm tra, lấy mẫu phân vùng và ghi. Luôn giải phóng sau mỗi bảng. Giữ kiểm tra snapshot nguồn, dữ liệu rỗng và tương thích schema. Chia khoảng rồi sắp xếp theo `(alert_generated, customer_id)` cho AML, `(risk_level, customer_id)` cho Fraud và `(churn_risk, customer_id)` cho Churn. Hai bảng rủi ro dùng hai khoảng mỗi bảng, Churn dùng một. File đích 256 MiB. Số file thực tế phụ thuộc kích thước dữ liệu và độ lệch phân bố.
- Ba bảng này ghi bằng một lần `overwritePartitions` thay cho ghi rồi chạy `rewrite_data_files` với `rewrite-all`. Thứ tự từ điển theo khoảng khác với Z-order. Hiệu quả bỏ qua file tùy thuộc điều kiện lọc, đặc biệt khi chỉ lọc theo cột thứ hai. Các bảng ngoài danh sách vẫn dùng chính sách cũ.

## Số đo trên Docker

| Chỉ số | Phase 7.4 | Phase 7.5 | Thay đổi |
|---|---:|---:|---:|
| churn_prediction (s) | 128.62 | 36.53 | -71.6% |
| fraud_risk_txn (s) | 195.40 | 147.30 | -24.6% |
| aml_monitoring (s) | 151.36 | 166.83 | +10.2% |
| Gold DAG (s) | 474.53 | 411.68 | -13.2% |
| CPU worker trong Gold (s) | 1654.49 | 1644.36 | -0.6% |
| Working set đỉnh trong Gold (GiB) | 4.43 | 4.08 | -7.9% |
| Airflow E2E (s) | 1069.35 | 1050.54 | -1.8% |

Working set lấy từ memory.current trừ inactive_file của Spark worker, lấy mẫu mỗi giây. E2E từ lúc DAG Bronze đầu tiên bắt đầu đến khi kết thúc Serving, gồm thời gian chuyển DAG. Không tính khôi phục, kiểm tra Trino, contract hay đối soát toàn lịch sử chạy độc lập.

Lượt chuẩn mất thêm 64,32 giây để viết lại Fraud, 52,55 giây cho AML và 0,77 giây cho Churn sau khi ghi ban đầu. Mỗi lần thay một file bằng một file khác. Đây là thời gian nằm trong job, các khoảng có thể chồng lấn.

## Kiểm tra đầu ra

| Bảng | Số dòng | Checksum Trino | File trước | File sau |
|---|---:|---|---:|---:|
| aml_monitoring | 12084000 | 7BDF44A46243A50F | 1 | 2 |
| fraud_risk_txn | 12084000 | 4823E262B8531746 | 1 | 2 |
| churn_prediction | 10000 | B95C323B3582F23C | 1 | 1 |

Trino so sánh schema theo thứ tự cột, số dòng và checksum không phụ thuộc thứ tự dòng trên toàn bộ cột ở ngày chốt. Đếm file dữ liệu bằng số đường dẫn khác nhau. Checksum có xác suất va chạm, nên dùng thêm contract và đối soát theo khóa.

Hai lượt đều hoàn thành 8 DAG và 47 task thành công, không retry, không OOM và không swap. Gold nhanh hơn 62,85 giây nhưng E2E chỉ giảm 18,81 giây. Riêng Bronze tăng từ 148,33 lên 186,52 giây dù cấu hình không đổi. CPU tích lũy ở Gold gần như ngang nhau. Mỗi cấu hình chỉ đo một lượt trên máy dùng chung nên chưa thể kết luận mức cải thiện ổn định.

Giữ cách ghi mới ở chế độ tùy chọn. AML chậm hơn 10,2% dù đã bỏ lượt ghi lại. Cần đo riêng chi phí lưu tạm, chia khoảng và sắp xếp của AML, cùng hiệu năng lọc khi Trino đọc hai file. Không diễn giải việc giảm lượt ghi thành giảm số file.

Kiểm tra 23 bảng JDBC và 37 đích Silver/Gold, đối chiếu số dòng và 435 phân vùng thay đổi ở từng bảng giao dịch bằng snapshot Iceberg. Sau E2E chạy 34 contract gốc với [mốc SLA lịch sử](../scripts/benchmark/replay_contracts.py) lúc 09:00 ICT ngày 19/12/2026, không đổi ngưỡng. Đối soát 36 nhóm toàn lịch sử chạy riêng sau contract.

## Chạy lại

Chuẩn bị image, nguồn dừng `bankstress` và file SFTP như [Airflow I/O](AIRFLOW_IO.md). Dùng project mới cho mỗi lượt. Để tái hiện đúng lượt chuẩn, dùng mã `f4ec739` cho E2E đầu tiên và chạy [bộ kiểm tra Trino](../scripts/benchmark/gold_layout.py) từ phiên bản Phase 7.5 sau đó, trong cùng thư mục có báo cáo lab. Nếu chạy cả hai lượt bằng phiên bản mới thì cả hai đều dùng câu SQL Churn đã đơn giản hóa.

```powershell
foreach ($profile in @('serving', 'gold')) {
    $lab = if ($profile -eq 'serving') { 'bankdrair751' } else { 'bankdrair752' }
    python -m scripts.benchmark.io_performance $lab clone
    if ($LASTEXITCODE) { throw "Inspect clone $lab" }
    python -m scripts.benchmark.spark_memory $profile $lab --large
    if ($LASTEXITCODE) { throw "Inspect E2E $lab" }
    if ($profile -eq 'serving') {
        python -m scripts.benchmark.gold_layout $lab
    } else {
        python -m scripts.benchmark.gold_layout $lab --compare bankdrair751
    }
    if ($LASTEXITCODE) { throw "Inspect Gold $lab" }
    python -m scripts.airflow_ha $lab stop
    if ($LASTEXITCODE) { throw "Stop failed $lab" }
}
```

Xem `docker/.runtime/dr/<lab>-mem<profile>large.json` và `<lab>-gold-layout.json`. Thời gian bảng lấy từ bản ghi `BATCH_JOB`, đã gồm bước bảo trì trong job. Hai nhóm chạy song song nên không cộng các thời gian bảng để suy ra thời gian DAG. Lệnh stop giữ lại dữ liệu. Sau khi kiểm tra báo cáo, chỉ xóa container, volume và mạng đã xác nhận thuộc hai lab.

Xem [Phase 7.6 – ảnh hưởng đến truy vấn Trino](GOLD_TRINO_PRUNING.md) để so sánh lọc theo mức rủi ro và theo khách hàng.

## Phase 7.10 – Thử lưu tạm hai bảng tổng hợp trên đĩa

**Giữ cấu hình hiện tại.** Với hai bảng này, `DISK_ONLY` chưa cho thấy lợi ích. DAG Gold tăng 6,34 giây và cả hai job thử nghiệm đều chậm hơn. E2E giảm 6,73 giây trong một cặp chạy, chưa đủ để kết luận có cải thiện do thời gian các DAG khác cũng dao động.

| Chỉ số | Gold mặc định của lab Phase 7.5 | Thêm DISK_ONLY |
| --- | ---: | ---: |
| mart_branch_monthly_summary (giây) | 52,160 | 66,687 |
| customer_transaction_summary (giây) | 64,148 | 66,033 |
| DAG Gold (giây) | 393,75 | 400,09 |
| CPU của Spark worker trong Gold (giây) | 1.557,91 | 1.571,86 |
| Airflow E2E (giây) | 981,35 | 974,62 |

Hai lượt độc lập ngày 20/12/2026 chạy trên bản sao lạnh 23.161.000 giao dịch, worker Spark 6 GiB, không OOM, không swap. Mỗi lượt hoàn tất 8 DAG, 47 task không retry. Ngày nghiệp vụ 18/12/2026, mốc SLA lịch sử 09:00 ngày 19/12/2026 giờ Việt Nam. Sau mỗi lượt, 34/34 contract gốc (173 phép kiểm tra) và 36/36 đối soát toàn lịch sử đều đạt.

Trino xác nhận schema, số dòng và checksum toàn cột của năm bảng trùng nhau. Bảng tháng theo chi nhánh có 1.500 dòng (`02734426648A3405`), tổng hợp giao dịch khách hàng có 10.000 dòng (`BB540A306A638ECA`). Ba bảng còn lại là AML, Fraud và Churn.

Chế độ thử nghiệm `summaries` giữ nguyên SQL, ghi Iceberg và các bước kiểm tra. Riêng hai bảng trên dùng `persist(DISK_ONLY)` trước khi kiểm tra rỗng và `unpersist(blocking=True)` trong `finally`. Lệnh `take(1)` có thể chỉ đọc một phần kết quả. Việc bật cache vì thế chưa đảm bảo mọi phân vùng đã lưu trước khi ghi. Cần đo riêng chi phí tính toán và ghi trước khi thay đổi mặc định.

### Chạy lại

Dùng hai lab mới, lần lượt lấy bản sao từ cùng nguồn bankstress đã dừng. Dừng ngay khi lệnh lỗi. Sau mỗi lượt, dừng lab và dọn riêng tài nguyên của lab đó sau khi xác minh chủ sở hữu. Giữ báo cáo JSON cục bộ để so sánh.

```powershell
$base = 'bankdrair7101'
python -m scripts.benchmark.io_performance $base clone
if ($LASTEXITCODE) { throw 'Clone failed' }
python -m scripts.benchmark.spark_memory gold $base --large
if ($LASTEXITCODE) { throw 'Baseline failed' }
python -m scripts.benchmark.gold_layout $base --summaries
if ($LASTEXITCODE) { throw 'Baseline audit failed' }
python -m scripts.airflow_ha $base stop
```

```powershell
$trial = 'bankdrair7102'
python -m scripts.benchmark.io_performance $trial clone
if ($LASTEXITCODE) { throw 'Clone failed' }
python -m scripts.benchmark.spark_memory summaries $trial --large
if ($LASTEXITCODE) { throw 'Trial failed' }
python -m scripts.benchmark.gold_layout $trial --summaries --compare $base
if ($LASTEXITCODE) { throw 'Gold comparison failed' }
python -m scripts.airflow_ha $trial stop
```

## Phase 7.11 – Lọc sớm giao dịch gian lận

Hai mart `aml_monitoring` và `fraud_risk_txn` chỉ tổng hợp giao dịch online thành công có `is_fraud = 1` trong `fraud_agg`. Trên bản sao 23.161.000 giao dịch đến 18/12/2026, số dòng đầu vào của phép nhóm giảm từ 4.635.402 xuống 37.540 (−99,19%). Đây là số dòng sau lọc, chưa phản ánh số byte Spark đọc. Phần tổng hợp địa lý AML vẫn dùng mọi giao dịch thành công.

Ràng buộc `chk_otxn_fraud` của PostgreSQL giới hạn cờ trong 0 và 1. Với mỗi khách hàng và ngày Việt Nam, nhóm có cờ 1 vẫn có cùng giá trị lớn nhất và cùng lý do gian lận. Nhóm chỉ có cờ 0 không còn dòng bên phải, nên `LEFT JOIN` và `COALESCE` trả về 0, lý do vẫn là NULL. [Kiểm thử Spark](../tests/gold/test_risk_mart_semantics.py) so sánh toàn bộ cột với SQL cũ, gồm cờ NULL, nhóm trộn, giao dịch thất bại, dữ liệu đến sau ngày chốt và mốc 17:00 UTC.

### Đo riêng SQL

Dùng cùng Spark worker 6 GiB không swap, `local[2]`, driver 1536 MiB và 64 phân vùng shuffle. Với mỗi YAML, dựng SQL cho ngày 18/12/2026 rồi bỏ riêng điều kiện `AND is_fraud = 1` để có đối chứng. Chạy nóng một lần mỗi phiên bản rồi chạy bốn cặp đảo thứ tự luân phiên. Đo từ khi gọi `spark.sql` đến khi thu xong số dòng và tổng `CAST(xxhash64(*) AS DECIMAL(38,0))` trên toàn bộ cột, không ghi Iceberg. Mỗi lần trả về 12.084.000 dòng với cùng tổng kiểm tra cho từng mart.

| Trung vị (giây) | Trước | Sau | Giảm |
| --- | ---: | ---: | ---: |
| AML | 47,851 | 39,479 | 17,5% |
| Fraud | 34,534 | 23,768 | 31,2% |

### Đo toàn luồng

So sánh lượt đối chứng Phase 7.10 (`bankdrair7101`) và bản sao mới (`bankdrair7112`) cùng cấu hình `spark_memory gold --large`, cache hai bảng tổng hợp tắt. Gold giảm từ 393,75 xuống 384,05 giây, nhưng **E2E tăng từ 981,35 lên 1.025,64 giây** (+4,51%). Đây là một cặp chạy khác thời điểm. Kết luận tăng tốc giới hạn ở hai truy vấn đã đo luân phiên.

Hai lượt đều hoàn tất 8 DAG, 47 task không retry, không OOM hay swap. Đạt 34/34 contract gốc với 173 phép kiểm tra và 36/36 đối soát toàn lịch sử, mốc SLA mô phỏng 09:00 ngày 19/12/2026 giờ Việt Nam. Trino `gold_layout --summaries` xác nhận schema, số dòng và checksum toàn cột trùng khớp cho AML, Fraud, Churn và hai bảng tổng hợp của Phase 7.10.

## Phase 7.15 – Đếm sau khi chọn phiên bản giao dịch

Trong `customer_transaction_summary` và `rfm_segment`, mỗi kênh chọn một phiên bản bằng `ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY cob_dt DESC)` rồi lọc `snapshot_rn = 1`. Lúc đếm theo khách hàng, mỗi mã giao dịch còn tối đa một lần trong từng kênh. Vì vậy dùng `COUNT(txn_id)` và `COUNT(CASE ... THEN txn_id END)` cho hai chiều ghi có, ghi nợ. Cả hai cách vẫn loại mã NULL khỏi số đếm. Không đẩy bộ lọc ngày nghiệp vụ hay trạng thái thẻ lên trước bước chọn phiên bản.

[Kiểm thử Spark](../tests/gold/test_gold_fanout_regression.py) có mã NULL, tài khoản đổi chiều, thẻ đổi trạng thái, hoàn tiền, phiên bản tương lai và giao dịch tại biên ngày ICT. Trên cùng bản sao 23.161.000 giao dịch, chạy nóng SQL cũ và mới một lần mỗi bản rồi đo bốn cặp đảo thứ tự. Tính từ lúc gọi Spark SQL đến khi thu đủ kết quả, không ghi Iceberg.

| SQL | Trung vị cũ | Trung vị mới | Cặp nhanh hơn | CPU task trung vị cũ → mới |
| --- | ---: | ---: | ---: | ---: |
| Tổng hợp giao dịch khách hàng | 21,97 s | 21,14 s | 4/4 | 37,04 → 35,09 s |
| RFM | 21,77 s | 20,38 s | 3/4 | 36,44 → 33,31 s |

Schema kết quả SQL và toàn bộ giá trị của 10.000 dòng mỗi bảng trùng nhau giữa hai phiên bản. Sau E2E, so sánh từng cột đã ghi với SQL cũ cũng khớp. Có chênh lệch kiểu từ trước giữa kết quả Spark và bảng Iceberg hiện hữu. Một số số đếm của bảng tổng hợp là BIGINT trong SQL nhưng lưu INT. Các tổng tiền DECIMAL(28–30,2) lưu DECIMAL(18,2). Chưa thay đổi kiểu lưu trữ. Kết quả trên chỉ xác minh giá trị trong bộ dữ liệu thử.

Đối chứng `bankdrair7132` và lượt mới `bankdrair7152` cùng dùng `spark_memory gold --large`, không có ba index thử nghiệm Phase 7.14. Worker Spark 6 GiB, không OOM hay swap. Ngày chốt 18/12/2026, SLA mô phỏng 09:00 ngày 19/12/2026 giờ Việt Nam. Gold giảm từ 356,81 xuống 330,38 giây, E2E từ 1.024,39 xuống 941,03 giây. CPU toàn worker tăng từ 3.130 lên 3.875 giây. Hai lượt chạy khác thời điểm nên chỉ dùng phép đo ghép cặp để kết luận về SQL. Cả hai hoàn tất 8 DAG, 47 task không retry, 34/34 contract gốc (173 phép kiểm tra), 36/36 đối soát trong DAG và 36/36 đối soát lịch sử.

## Phase 7.16 – Kiểu số khi tự tạo bảng Gold

Khi bảng chưa tồn tại, Spark từng lấy kiểu của kết quả tổng hợp làm schema Iceberg. So với `docker/init_iceberg/03_ddl_gold.sql`, bảng `customer_transaction_summary` lệch tám cột và `rfm_segment` lệch một cột. Cùng một dữ liệu có thể ghi thành công ở bảng tự tạo nhưng bị từ chối ở bảng khởi tạo bằng DDL.

Hai cấu hình YAML nay khai báo `target.creation_types` cho các cột này. Khi tạo bảng, job chỉ ép kiểu trên khung dữ liệu rỗng để xác định schema. Lúc ghi, job vẫn truyền kết quả gốc với đầy đủ độ chính xác cho Iceberg. Không sửa kiểu các bảng đã tồn tại. Bảng từng tự tạo với kiểu rộng hơn cần được kiểm tra riêng trước khi cân nhắc chuyển đổi.

### Xác minh trong lab

- Spark 3.5.3, `spark.sql.ansi.enabled=false`, `spark.sql.storeAssignmentPolicy=ANSI`. So sánh bảng thử tạo bằng DDL với bảng tạo từ SQL thật của hai mart. Sau sửa, kiểu và thứ tự cột đều trùng.
- Ghi thành công số đếm 2.147.483.647 và số tiền dương, âm có độ lớn 9.999.999.999.999.999,99. Trước sửa, bảng tự tạo chấp nhận cả số đếm 2.147.483.648 và số tiền có độ lớn 10.000.000.000.000.000,00. Sau sửa, cả năm trường hợp vượt giới hạn đều báo `CAST_OVERFLOW_IN_TABLE_INSERT` và giữ nguyên snapshot cùng giá trị đã ghi.
- Lượt đầu bị gián đoạn khi Docker dừng ở Silver. Chạy lại từ đầu trên bản sao khác có 23.161.000 giao dịch, worker 6 GiB, không swap hay OOM. Airflow hoàn thành 8 DAG và 47 task trong 920,48 giây. Đạt 34/34 contract gốc (173 phép kiểm tra), 36/36 đối soát trong DAG và 36/36 đối soát lịch sử. Ngày nghiệp vụ 18/12/2026, mốc SLA mô phỏng 09:00 ngày 19/12/2026 giờ Việt Nam.

## Phase 7.17 – Kiểm tra schema khởi tạo của 19 mart Gold

Phân tích SQL bằng Spark trên bản sao 23.161.000 giao dịch và tạo các bảng Iceberg trống trong namespace riêng. Trước thay đổi, 11 mart có 52 cột lệch kiểu so với DDL. Đã khai báo `target.creation_types` cho 48 cột số nguyên hoặc số thập phân giữ nguyên số chữ số sau dấu phẩy. Không ép kiểu trên dữ liệu đầu vào, không sửa bảng hiện hữu. Khi giá trị vượt miền lưu trữ, cần xử lý lỗi ghi theo chính sách ANSI như Phase 7.16.

Sau thay đổi, tên và thứ tự cột khớp ở cả 19 mart. 15 mart khớp toàn bộ kiểu. Bốn cột còn lại giữ kiểu của SQL khi tự khởi tạo để tránh tự quyết định quy tắc làm tròn. [Kiểm thử hồi quy](../tests/gold/test_gold_fanout_regression.py) phân tích các truy vấn trên view rỗng dựng từ DDL và kiểm tra chính xác bốn khác biệt này.

| Cột | Kiểu kết quả | Kiểu DDL | Số giá trị thay đổi khi chuyển sang DDL rồi chuyển ngược |
| --- | --- | --- | ---: |
| customer_balance_summary.avg_account_balance | DECIMAL(22,6) | DECIMAL(18,2) | 1.765 / 10.000 |
| customer_card_summary.avg_card_txn_amount_30d | DECIMAL(22,6) | DECIMAL(18,2) | 3.557 / 10.000 |
| mart_merchant_360.cash_flow_cv | DOUBLE | DECIMAL(9,4) | 0 / 2.000 |
| mart_merchant_daily_summary.refund_rate | DOUBLE | DECIMAL(9,4) | 0 / 2.674 |

Đối chiếu hai cột trung bình theo customer_id với bảng Iceberg đã ghi từ DDL trong lab cho cùng số dòng khác biệt. Cả hai khớp hoàn toàn khi đưa kết quả SQL về hai chữ số thập phân. Đây là khác biệt có sẵn giữa cách tính và cách lưu. Không thay đổi hợp đồng hoặc di chuyển dữ liệu trong thử nghiệm. Cần xác định yêu cầu lưu trữ hai hay sáu chữ số trước khi thống nhất hai cách khởi tạo.

Airflow E2E hoàn tất 8 DAG, 47 task trong 901,58 giây trên worker Spark 6 GiB không swap, không OOM. Đạt 34/34 contract gốc (173 phép kiểm tra) và 36/36 đối soát ở cả hai phạm vi. Các kiểm tra này không phát hiện chênh lệch dưới 0,01 của hai giá trị trung bình. Ngày nghiệp vụ 18/12/2026, mốc SLA mô phỏng 09:00 ngày 19/12/2026 giờ Việt Nam.
