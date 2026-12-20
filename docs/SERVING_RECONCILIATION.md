# Phase 7.4 – PostgreSQL Serving và đối soát với Spark worker 6 GiB

## Phạm vi

Hai lượt khôi phục độc lập trên Docker từ cùng bộ `bankstress` đã dừng, ngày chốt 18/12/2026. Bronze và Silver nạp lại 435 ngày cho ba bảng giao dịch (12.084.000 tài khoản, 6.042.000 thẻ, 5.035.000 trực tuyến). Các bảng snapshot, SFTP, Gold và dbt xử lý ngày chốt. Airflow đồng bộ PostgreSQL rồi đối soát dữ liệu đã xuất bản. Nguồn CDC đã được hợp nhất từ trước.

Đây là backfill 23.161.000 giao dịch và đồng bộ lại **cùng ngày** trên đích PostgreSQL đã có dữ liệu. Thời gian đồng bộ bao gồm đọc hai snapshot, tìm thay đổi và cập nhật trạng thái. Không dùng số giao dịch nguồn chia cho thời gian đồng bộ để suy ra tốc độ COPY lần đầu.

## Cấu hình thử nghiệm

Giữ giới hạn Spark worker 6.144 MiB, không swap, hai slot Airflow và Spark local trên một máy như [Phase 7.3](SPARK_MEMORY.md). PostgreSQL và các container khác có ngân sách riêng. Chỉ thay cấu hình của hai task giữ trọn hai slot trong DAG `ops_serving_sync_dag`.

| Tham số | compact | serving |
|---|---:|---:|
| Luồng JVM local | 4 | 4 |
| Heap mỗi ứng dụng (MiB) | 2.304 | 3.328 |
| Phân vùng shuffle ban đầu | 32 | 96 |
| Kích thước đích khi AQE gộp phân vùng | Mặc định | 16 MiB |

[Chính sách Airflow](../airflow/plugins/spark_resources.py) kích hoạt bằng `BANK_SPARK_SERVING_TUNED=1` trong chế độ compact. Cả hai lượt dùng cùng logic [đồng bộ](../code_etl/serving/sync_postgres.py), gồm so sánh toàn phần hai snapshot theo khóa để bắt cả dòng xóa, COPY, khóa và commit theo bảng. Tăng heap khi không có task Spark khác trong pool, đồng thời chia nhỏ phần dữ liệu mỗi task Spark phải sắp xếp.

Với `fraud_risk_txn_current` và `aml_monitoring_current`, [đối soát](../code_etl/shared/ops/e2e_reconciliation.py) phân vùng theo khóa sau khi chiếu các cột cần so sánh và hợp nhất các nguồn, trước khi đếm theo khóa. Cách này giới hạn số khóa trong mỗi nhóm dữ liệu đầu vào của phép tổng hợp. Vẫn so sánh từng khóa giữa PostgreSQL, Iceberg và Gold, kiểm tra trùng, thiếu, sai nội dung và sai ngày. Các truy vấn theo danh sách khóa thay đổi giữ nguyên đường xử lý cũ.

## Kết quả

| Giai đoạn | compact (s) | serving (s) | Thay đổi |
|---|---:|---:|---:|
| Bronze | 221.19 | 242.59 | +9.7% |
| Silver | 204.47 | 156.49 | -23.5% |
| Gold | 587.13 | 1134.86 | +93.3% |
| dbt | 126.55 | 146.79 | +16.0% |
| Đồng bộ PostgreSQL | 99.89 | 81.33 | -18.6% |
| Đối soát trong DAG | 210.77 | 189.17 | -10.2% |
| DAG Serving | 322.46 | 282.10 | -12.5% |
| Airflow E2E | 1482.19 | 1986.88 | +34.1% |

Đo một lần mỗi cấu hình. E2E tính từ DAG Bronze đầu tiên tới khi DAG Serving kết thúc, bao gồm thời gian chuyển DAG. Bronze ghi thời gian DAG dài nhất. Hai task đồng bộ và đối soát nằm trong DAG Serving. Khởi tạo, kiểm tra contract và đối soát độc lập toàn lịch sử nằm ngoài E2E.

| Bộ nhớ worker khi chạy DAG Serving | compact | serving |
|---|---:|---:|
| Đỉnh working set (GiB) | 3.94 | 2.88 |
| Đỉnh ẩn danh (GiB) | 3.24 | 2.84 |
| Đỉnh swap (GiB) | 0.00 | 0.00 |
| CPU tích lũy (s) | 969.13 | 880.50 |

Working set là memory.current trừ inactive_file, lấy mẫu cgroup mỗi giây. Giới hạn 6 GiB áp dụng cho worker, không bao gồm PostgreSQL và các dịch vụ khác.

### Cách đọc kết quả

- Tổng thời gian hai task giảm từ 310,65 xuống 270,51 giây. DAG Serving giảm 12,5% và working set đỉnh giảm 26,7%. Không có OOM hay swap. Cả hai lần worker đều chạm giới hạn 6 GiB ở các bước trước Serving.
- Trong đối soát, bảng `fraud_risk_txn_current` giảm từ 58,81 xuống 53,40 giây. Bảng `aml_monitoring_current` tăng từ 60,90 lên 65,60 giây. Mỗi bảng có 12.084.000 dòng. Số dòng cảnh báo `RowBasedKeyValueBatch` trong log task giảm từ 18 xuống 0. Số cảnh báo không đo lượng dữ liệu ghi tạm xuống đĩa.
- E2E tăng 504,69 giây. Riêng Gold tăng 547,74 giây dù cấu hình và mã Gold không đổi. Máy chủ dùng chung có lúc đạt 100% CPU và chỉ còn khoảng 1,2 GiB RAM trống trong lượt sau. Một lần đo mỗi bên không đủ để quy toàn bộ chênh lệch cho cấu hình mới. Giữ cấu hình mới ở chế độ tùy chọn.

### Kiểm tra dữ liệu

Cả hai lượt có 8 DAG, 47 task thành công ngay lần đầu. Đã kiểm tra 23 bảng JDBC, 37 đích Silver/Gold, số dòng và 435 phân vùng thay đổi của từng snapshot giao dịch. Cả 21 bảng đồng bộ qua đường delta, không có dòng nào cần sao chép. Đối soát trong DAG đạt 36/36 ở mỗi lượt. Bộ thử Spark riêng kiểm tra khóa ghép, NULL, thêm, sửa, xóa, khóa trùng hoặc thiếu, sai nội dung và sai ngày.

Sau E2E, chạy lại 34 contract gốc ở mốc 09:00 ICT ngày 19/12/2026 theo [cơ chế kiểm thử lịch sử](../scripts/benchmark/replay_contracts.py). Cả hai lượt đạt 34/34 contract và 173/173 phép kiểm, không thay đổi ngưỡng. Bước đối soát toàn lịch sử độc lập dùng cấu hình kiểm chứng chung cho cả hai lượt, không dùng kết quả lưu của DAG.

## Chạy lại

Dùng môi trường và bộ dữ liệu mô tả tại [Airflow I/O](AIRFLOW_IO.md). Chọn tên project chưa có container hay volume. Lệnh clone gắn volume nguồn ở chế độ chỉ đọc. Không chạy đồng thời hai lượt trên cùng máy.

```powershell
foreach ($mode in @('compact', 'serving')) {
    $lab = if ($mode -eq 'compact') { 'bankdrair741' } else { 'bankdrair742' }
    python -m scripts.benchmark.io_performance $lab clone
    if ($LASTEXITCODE) { throw "Clone failed $lab" }
    python -m scripts.benchmark.spark_memory $mode $lab --large
    if ($LASTEXITCODE) { throw "Inspect $lab" }
    python -m scripts.airflow_ha $lab stop
    if ($LASTEXITCODE) { throw "Stop failed $lab" }
}
```

Báo cáo tại `docker/.runtime/dr/<lab>-mem<mode>large.json` gồm thời gian của từng DAG và task, chỉ số cgroup, số bảng, số dòng, contract và đối soát. `stop` chỉ dừng dịch vụ. Sau khi lưu báo cáo, kiểm tra nhãn project, mạng nội bộ và volume trước khi xóa riêng từng lab. Giữ nguyên các volume nguồn `bankstress`.

Xem [Phase 7.5 – tối ưu Gold trên cùng cấu hình Serving](GOLD_PERFORMANCE.md).

## Phase 7.12 – Giảm lượng dữ liệu Spark trao đổi khi đối soát

Hai lượt trước ghi nhận task `reconcile_published_data` tăng từ 120,38 lên 156,02 giây. Chỉ có số đo tổng của hai task đó nên chưa xác định được nguyên nhân của lần tăng cụ thể này. Từ Phase 7.12, [benchmark stress](../scripts/benchmark/io_performance.py) lưu riêng thời gian từng phép kiểm tra trong `reconciliation_times.dag` và `reconciliation_times.history`. Phần đầu đối soát ngày nghiệp vụ trong Airflow. Phần sau kiểm tra toàn lịch sử sau khi kết thúc đo E2E.

Trong lượt đối chứng mới, hai bảng AML và Fraud chiếm 71,36 trong 124,31 giây chạy 36 phép kiểm tra của DAG. Mỗi bảng có 12.084.000 khóa từ ba phía PostgreSQL, Iceberg Serving và Gold. [Hàm compare](../code_etl/shared/ops/e2e_reconciliation.py) dùng mã số nguyên cho từng phía. Khi chia phân vùng theo khóa và đầu vào không có cột số tiền riêng hay cờ khóa ngoại, Spark kiểm tra khóa NULL sau khi nhóm và bỏ các cột hằng khỏi shuffle. Các trường tiền trong nội dung vẫn tham gia so sánh. Những phép đối soát có cột số tiền riêng hoặc cờ khóa ngoại vẫn tổng hợp các chỉ số này.

### Đo ghép cặp trên cùng bản sao

Dùng lab `bankdrair7121`, Spark local 4 luồng, heap 3.328 MiB và 96 phân vùng. Với từng bảng, chạy `mirror` toàn phần qua cùng phiên Spark, chỉ đổi phiên bản hàm `compare`. Chạy nóng mỗi phiên bản một lần, sau đó đo bốn cặp đảo thứ tự. So sánh tất cả bộ đếm với lượt đầu và yêu cầu không có lỗi. Đo số byte shuffle ghi từ sự kiện Spark TaskEnd theo nhóm job.

| Bảng | Trung vị trước (s) | Trung vị sau (s) | Shuffle trước (MiB) | Shuffle sau (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Fraud | 60,58 | 39,04 | 748,74 | 668,99 |
| AML | 38,02 | 36,40 | 748,71 | 668,98 |

Mỗi lượt vẫn ghi 36.252.096 bản ghi shuffle, dung lượng giảm 10,65%. Thời gian dao động lớn, đặc biệt Fraud trước tối ưu từ 33,31 đến 97,48 giây. Phiên bản mới nhanh hơn ở 3/4 cặp Fraud và 2/4 cặp AML. Lợi ích ổn định nhất là dung lượng shuffle.

### Kiểm thử toàn luồng

Hai bản sao riêng `bankdrair7121` và `bankdrair7122` của cùng nguồn 23.161.000 giao dịch chạy `spark_memory gold --large` trên worker 6 GiB, không swap, không OOM. Ngày nghiệp vụ 18/12/2026, mốc SLA mô phỏng 09:00 ngày 19/12/2026 giờ Việt Nam.

| Thời gian (giây) | Trước | Sau |
| --- | ---: | ---: |
| Đối soát AML trong DAG | 38,18 | 33,82 |
| Đối soát Fraud trong DAG | 33,19 | 32,37 |
| 36 phép kiểm tra trong DAG | 124,31 | 117,33 |
| Task Airflow gồm khởi động Spark | 129,50 | 122,38 |
| E2E | 956,38 | 991,49 |
| 36 phép kiểm tra toàn lịch sử sau E2E | 325,47 | 356,35 |

Task giảm 5,50% trong cặp này. E2E tăng 35,11 giây, riêng Bronze tăng 41,65 giây. Đối soát lịch sử tăng 30,88 giây, trong đó kiểm tra giao dịch online tăng 22,66 giây. Mỗi lượt hoàn tất 8 DAG, 47 task không retry, đạt 34/34 contract gốc (173 phép kiểm tra) và 36/36 đối soát ở cả hai phạm vi. Kiểm thử Spark bổ sung gồm khóa ghép NULL, khóa thiếu hoặc trùng, đổi vị trí NULL, sai tiền và khóa ngoại không hợp lệ.

## Phase 7.13 – Lọc khoảng thời gian tại PostgreSQL

Hai phép kiểm tra `transactions` và `money_buckets` đọc cột PostgreSQL kiểu `timestamp without time zone` lưu giờ UTC. Với ngày nghiệp vụ Việt Nam từ ngày đầu đến hết ngày cuối, cận dưới là 00:00 ngày đầu trừ 7 giờ, cận trên là 00:00 ngày kế sau ngày cuối trừ 7 giờ. Truy vấn lấy cả cận dưới và loại cận trên. Việc chuyển sang ngày ICT trong cột kết quả `cob_dt` vẫn giữ nguyên.

Ví dụ ngày 18/12/2026, giờ UTC từ 17:00 ngày 17/12 đến trước 17:00 ngày 18/12:

```sql
WHERE txn_date >= DATE '2026-12-18' - INTERVAL '7 hours'
  AND txn_date < (DATE '2026-12-18' + 1) - INTERVAL '7 hours'
```

### Kiểm chứng cùng bản sao

Trên lab `bankdrair7132`, so sánh hai điều kiện bằng `IS DISTINCT FROM` cho từng dòng, sau đó đối chiếu số lượng và tổng tiền theo nhóm của từng nguồn. Không có sai khác ở ngày cuối (12.000 giao dịch tài khoản, 6.000 thẻ, 5.000 online) và toàn kỳ 10/10/2025–18/12/2026 (23.161.000 giao dịch). Kiểm tra riêng trên PostgreSQL với NULL, đúng hai cận, trước mỗi cận một micro giây, qua ngày nhuận và qua năm.

Dùng `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON)` cho sáu truy vấn nguồn theo ngày. Mỗi phiên bản chạy nóng một lần, tiếp theo bốn cặp luân phiên thứ tự. Bảng ghi trung vị tổng thời gian thực thi của sáu câu SQL mỗi lượt, chưa gồm JDBC hay Spark.

| Cấu hình lab | Cộng 7 giờ rồi ép ngày trên từng dòng | So sánh trực tiếp cột UTC |
| --- | ---: | ---: |
| Index sẵn có | 5.449,56 ms | 2.538,29 ms |
| Thêm ba B-tree đơn cột thời gian sau E2E | 5.791,66 ms | 23,67 ms |

Với index sẵn có, PostgreSQL chuyển từ quét tuần tự sang dùng index ghép. Phiên bản mới nhanh hơn trong 4/4 cặp nhưng dao động từ 496 đến 4.896 ms. Ba index thử nghiệm cho kế hoạch bitmap, chiếm thêm 208,39 MiB và mất 11,15 giây để tạo. Chỉ thử sau E2E trên bản sao đã dừng ghi. Chưa đo chi phí duy trì index khi ghi dữ liệu nên không đưa DDL này vào stack chính.

### Airflow và kiểm tra lịch sử

So với lượt `bankdrair7122` của Phase 7.12, dùng cùng nguồn, `spark_memory gold --large`, worker Spark 6 GiB, không swap, không OOM. Mốc SLA lịch sử là 09:00 ngày 19/12/2026 giờ Việt Nam cho ngày nghiệp vụ 18/12/2026.

| Thời gian (giây) | Trước | Sau |
| --- | ---: | ---: |
| Sáu kiểm tra giao dịch và tiền trong DAG | 27,34 | 20,65 |
| Toàn task đối soát của DAG | 122,38 | 122,92 |
| E2E | 991,49 | 1.024,39 |
| Sáu kiểm tra giao dịch và tiền toàn lịch sử | 226,59 | 207,81 |
| Toàn bộ đối soát lịch sử sau E2E | 356,35 | 365,55 |

Sáu kiểm tra mục tiêu trong DAG giảm 24,47%. Tổng E2E tăng 32,90 giây trong cặp chạy khác thời điểm. Cả hai lượt hoàn tất 8 DAG, 47 task không retry, 34/34 contract gốc (173 phép kiểm tra) và 36/36 đối soát ở cả hai phạm vi.

## Phase 7.14 – Chi phí duy trì ba index thời gian

**Giữ nguyên DDL của stack chính.** Ba B-tree giúp PostgreSQL chạy riêng các truy vấn theo ngày nhanh hơn trong Phase 7.13. Tuy nhiên sáu phép kiểm tra tương ứng trong DAG chưa nhanh hơn khi tính cả JDBC và Spark. Index còn làm tăng chi phí INSERT và lượng WAL.

### Đo ghi trên bảng riêng

Chạy `python -m scripts.benchmark.event_indexes bankdrair7142` trên bản sao stress mới, sau khi khởi động lab và trước khi thêm index. [Script](../scripts/benchmark/event_indexes.py) tạo hai bộ bảng có ghi WAL bằng `LIKE INCLUDING ALL`, thêm index thời gian cho một bộ, kiểm tra số dòng và so sánh bằng `EXCEPT ALL`, rồi rollback. Không ghi vào bảng nguồn. Đã xác minh schema thử nghiệm không còn sau khi chạy.

Mỗi lượt sinh 12.000 giao dịch tài khoản, 6.000 thẻ và 5.000 online. Hai bộ nhận cùng dữ liệu, đảo thứ tự ghi từng cặp. Sau hai cặp làm nóng, lấy trung vị tổng ba lệnh INSERT của tám cặp đo bằng `EXPLAIN (ANALYZE, WAL, TIMING OFF, FORMAT JSON)`.

| Mỗi 23.000 dòng | Index sẵn có | Thêm ba B-tree | Tăng |
| --- | ---: | ---: | ---: |
| Thực thi INSERT (ms) | 155,28 | 174,16 | 12,15% |
| WAL (byte) | 11.441.424 | 13.148.152 | 14,92% |

Các bảng thử bắt đầu rỗng, mỗi bộ kết thúc với 230.000 dòng. Phép đo không bao gồm COMMIT, trigger hay khóa ngoại từ bảng nguồn. Đây là chi phí tương đối của index với dữ liệu mô phỏng. Trên bản sao đủ 23.161.000 giao dịch, ba index cho `txn_account.txn_date`, `card_txn.txn_date` và `online_transaction.transaction_date` chiếm tổng cộng 208,39 MiB, tạo trong 10,20 giây.

### Đo trên Airflow

So sánh `bankdrair7132` trước khi tạo index và `bankdrair7142` với index tạo trước DAG, cùng cấu hình Gold và Serving, Spark worker 6 GiB không swap. Ngày nghiệp vụ 18/12/2026, SLA mô phỏng 09:00 ngày 19/12/2026 giờ Việt Nam.

| Thời gian (giây) | Index sẵn có | Thêm ba B-tree |
| --- | ---: | ---: |
| Sáu kiểm tra giao dịch và tiền trong DAG | 20,65 | 24,66 |
| Toàn task đối soát trong DAG | 122,92 | 121,53 |
| Airflow E2E | 1.024,39 | 972,71 |
| Sáu kiểm tra giao dịch và tiền toàn lịch sử | 207,81 | 188,66 |
| Toàn bộ đối soát lịch sử sau E2E | 365,55 | 317,77 |

Mỗi cấu hình chạy một lần, ở các thời điểm khác nhau. Chưa thể quy chênh lệch E2E cho index. Hai lượt cùng hoàn tất 8 DAG, 47 task không retry, không OOM, đạt 34/34 contract gốc (173 phép kiểm tra), 36/36 đối soát trong DAG và 36/36 đối soát toàn lịch sử.
