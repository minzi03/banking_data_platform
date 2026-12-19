# Benchmark Airflow, Bronze JDBC và PostgreSQL Serving

## Cấu hình và phạm vi

[Script đo](../scripts/benchmark/io_performance.py) dùng mạng Docker nội bộ của [lab Airflow HA](AIRFLOW_HA.md). Bốn DAG Bronze chạy song song, tiếp theo là Silver, Gold, dbt và Serving. Số giây E2E lấy từ lần bắt đầu DAG đầu tiên tới lần kết thúc DAG cuối. Thời gian chờ giữa các DAG nằm trong E2E. Bước restore, kiểm tra contract và đối soát toàn lịch sử bên ngoài Airflow được đo riêng. Lab có bản CDC đã hợp nhất của ngày chốt. Luồng này kiểm tra dữ liệu CDC qua đối soát, không khởi chạy lại Kafka hay Debezium.

- Cả hai cấu hình giữ `BANK_ETL_BATCHED=1` của [Phase 7.1](ETL_PERFORMANCE.md). Đặt thêm `BANK_IO_BATCHED=1` cho các tiến trình Airflow khi DAG đã rảnh để bật tối ưu IO. Mặc định cờ này tắt. Chờ scheduler cập nhật DAG trước khi trigger. Khi rollback, chờ hết lượt chạy rồi bỏ cờ và tạo lại tiến trình.
- [Ba nhóm JDBC](../code_etl/bronze/base_job/jdbc_batch.py) dùng một driver cho từng miền, xử lý lần lượt 13, 3 và 7 bảng. Giữ nguyên kết nối từng miền và truyền mật khẩu bằng biến môi trường. Job SFTP chạy độc lập. Driver kiểm cấu hình và bảng trùng trước khi ghi. Khi lỗi, cả nhóm chạy lại. Các lần ghi partition riêng biệt không tạo thành một giao dịch xuyên bảng.
- Cửa sổ SQL ICT xác định phạm vi đọc. Khi backfill nhiều ngày, chia hai partition JDBC theo cột ngày nghiệp vụ, giữ cấu hình partition tường minh nếu có. Giới hạn fetch size ở 10.000 dòng cho nguồn incremental. Không truyền ngày bắt đầu cho full snapshot.
- [DAG Serving](../airflow/dags/ops/ops_serving_sync_dag.py) dùng Spark local[4], driver 3 GiB trên worker, 32 shuffle partitions và hai luồng ghi PostgreSQL. Giữ nguyên COPY, MERGE, watermark giao dịch và sensor CDC. Sync và đối soát chạy riêng để giữ đúng thứ tự, chỉ retry sync tối đa một lần ở chế độ tối ưu. Cấu hình local cần đủ bộ nhớ trong container worker.

## So sánh cùng bản sao 2.300.000 giao dịch

Mỗi chế độ chạy một lượt từ bản sao lạnh `bankdrseed-20261214T055352Z`, chốt ngày 13/12/2026. Đây là nạp lại ngày nghiệp vụ trên nền dữ liệu có sẵn. Ba bảng giao dịch của ngày đó có tổng 5.713 dòng. Không suy ra thông lượng backfill từ 2,3 triệu chia cho thời gian nạp ngày. Không dùng một cặp số đo để cam kết SLA.

| Chỉ số | Phase 7.1 | Phase 7.2 |
|---|---:|---:|
| Ứng dụng JDBC | 23 | 3 |
| Bronze dài nhất (giây) | 325,6 | 67,5 |
| Silver (giây) | 74,4 | 77,7 |
| Gold (giây) | 186,9 | 182,2 |
| dbt (giây) | 67,0 | 65,2 |
| Serving, gồm thời gian chờ (giây) | 162,2 | 79,9 |
| Trong đó đồng bộ PostgreSQL (giây) | 59,6 | 22,5 |
| Trong đó đối soát ngày (giây) | 93,1 | 48,2 |
| **E2E 8 DAG (giây)** | **845,2** | **494,0** |
| Task thành công | 67 | 47 |
| CPU tích luỹ của Spark worker (giây CPU) | 4.171,8 | 2.154,3 |
| Đỉnh bộ nhớ cgroup của Spark worker (GiB) | 7,46 | 6,59 |

Thời gian E2E giảm 41,5%, Bronze giảm 79,3% và Serving giảm 50,8%. Mỗi lượt chạy đủ 23 bảng JDBC, 1 tệp SFTP, 37 job Silver và Gold, không cần retry. Cgroup tính từ lúc container khởi động đến cuối E2E, gồm cả cache và các tiến trình khác trên worker. CPU tích luỹ không phải thời gian tường.

### Độ mới của bản sao lịch sử

Đồng hồ thật khi kiểm tra lại ngày 13/12 cho kết quả quá hạn 136,7 giờ so với SLA 24 giờ. Lượt kiểm trực tiếp dừng ở Gold với 10 lỗi freshness trên 11 contract Gold. Không coi snapshot này là dữ liệu mới ở hiện tại. Khi phát lại lịch sử, [script riêng của lab](../scripts/benchmark/replay_contracts.py) đặt mốc 09:00 ICT hôm sau, tương ứng 9 giờ sau cuối ngày. CLI sản xuất và scheduler vẫn dùng thời gian thực. Không thay đổi YAML, ngưỡng hay tập kiểm tra. Cả hai lượt đạt 34/34 contract (173 phép kiểm) tại mốc mô phỏng và 36/36 đối soát từ 10/10/2025.

### Thử phục hồi sau khi đã ghi một phần

Trên lab tối ưu 2,3 triệu, [adapter riêng](../scripts/airflow_dispatch.py) ngắt nhóm tiến trình Spark sau sự kiện JDBC đầu tiên và sau commit bảng PostgreSQL đầu tiên của lần đồng bộ toàn phần. Mỗi marker chỉ được sử dụng một lần. Tính từ log IO_FAULT của lần đầu tới end_date của task thành công lần hai, bao gồm thời gian đợi retry.

| Điểm ngắt | Thời gian phục hồi task |
|---|---:|
| Bronze core banking | 92,643 giây |
| PostgreSQL Serving | 57,326 giây |

Cả hai DAG thành công sau retry tự động. Kiểm lại sau hai lỗi đạt 34 contract, 173 phép kiểm và 36 nhóm đối soát. Thời gian phục hồi là của task, không tính thêm thời gian chạy các tác vụ phía sau.

## Chạy lại

Chuẩn bị Docker và dbt packages theo hướng dẫn lab HA. Chọn tên project mới cho từng lần đo. Kiểm tra mã thoát trước khi chạy tiếp. Lưu log ngoài Git và chỉ dọn đúng tên project sau khi kiểm tra kết quả.

```powershell
$backup = 'F:\backups\bankdrseed-20261214T055352Z'
foreach ($mode in 'base','tuned') {
    $lab = 'bankdrair72' + $mode
    python scripts/disaster_recovery.py restore $backup $lab
    if ($LASTEXITCODE) { throw 'Restore failed' }
    python -m scripts.benchmark.io_performance $lab $mode
    if ($LASTEXITCODE) { throw 'Inspect DAG logs' }
    if ($mode -eq 'tuned') {
        python -m scripts.benchmark.io_performance $lab fault
        if ($LASTEXITCODE) { throw 'Inspect retry logs' }
    }
    python -m scripts.airflow_ha $lab stop
    if ($LASTEXITCODE) { throw 'Stop failed' }
}
```

Bộ stress yêu cầu bản [bảy ngày](evidence/benchmarks/recovery-week-23m.md) đã dừng, có tệp settlement ngày 18/12 trong container SFTP và đủ dung lượng để sao chép PostgreSQL, MinIO. Lệnh clone chỉ gắn nguồn đọc, dùng volume mới có nhãn riêng. Dùng `--resume` chỉ trên đúng lab còn hoạt động để thu lại bằng chứng cho lượt đã chạy. Không dùng lại DAG run cũ cho phép đo mới.

```powershell
$lab = 'bankdrair72large'
python -m scripts.benchmark.io_performance $lab clone
if ($LASTEXITCODE) { throw 'Clone failed' }
python -m scripts.benchmark.io_performance $lab stress
if ($LASTEXITCODE) { throw 'Inspect stress lab' }
python -m scripts.airflow_ha $lab stop
```

[Dashboard](../docker/monitoring/grafana/dashboards/airflow-io.json) có UID `banking-airflow-io`. [Exporter](../scripts/cdc_exporter.py) đọc JSON mới nhất theo chế độ từ `docker/.runtime/dr/bankdrair*-io*.json`. Lượt lỗi chỉ xuất trạng thái và thời điểm kết thúc. Các ô tốc độ tính theo thời gian DAG Bronze dài nhất. Nạp lại exporter khi cập nhật mã giám sát.

## Backfill 23 triệu giao dịch qua Airflow

Bản sao của bộ 23 triệu giao dịch nền cộng với 161.000 giao dịch của bảy ngày tiếp theo có ngày chốt 18/12/2026. Cả 8 DAG và 47 task đạt ngay lần đầu. Task cảnh báo lỗi được bỏ qua đúng điều kiện. Đã chạy lại 435 ngày cho ba bảng giao dịch ở Bronze lẫn Silver. Các bảng snapshot, SFTP, Gold và dbt xử lý ngày chốt. Đây là một lượt backfill và xuất bản cuối kỳ, không phải 435 lượt Airflow độc lập.

| Bước | Giây |
|---|---:|
| Bronze dài nhất | 138,4 |
| Silver | 139,5 |
| Gold | 438,9 |
| dbt | 83,7 |
| Serving | 185,3 |
| **E2E** | **1.009,7** |
| Đối soát toàn lịch sử sau E2E | 312,5 |

Trino xác minh application ID của 6 snapshot mới nhất, số partition thay đổi và số dòng ghi. Ở mỗi tầng có 12.084.000 dòng tài khoản, 6.042.000 dòng thẻ và 5.035.000 dòng trực tuyến. Tốc độ quy đổi 167.380 giao dịch/giây lấy số dòng ba nguồn chia cho thời gian DAG Bronze dài nhất, không phải thông lượng CDC. PostgreSQL ghi nhận 21 bảng trong `serving._sync_state`, tổng 24.313.276 dòng. Sync mất 47,6 giây, đối soát trong DAG mất 130,1 giây. Đỉnh cgroup Spark worker 8,64 GiB trên giới hạn 8,79 GiB, bộ đếm OOM bằng 0. Cần đo lại nếu tăng số job đồng thời.

Đối soát toàn lịch sử đạt 36/36 nhóm. Bộ contract với thời điểm mô phỏng đạt 34/34 contract và 173/173 phép kiểm. Đã truy vấn đủ 48 ô qua Grafana và Prometheus trên một mạng thử riêng với collector IO đọc báo cáo đã lưu.

Chạy thêm CLI gốc `code_etl/shared/ops/contract_validation.py` lần lượt cho Bronze, Silver, Gold và Serving với `--cob_dt 2026-12-18` trên cùng lab, dùng đồng hồ thật ngày 19/12 ICT. Kết quả 34 contract, 173 phép kiểm, 0 lỗi. Dữ liệu này còn trong SLA 24 giờ khi đo.
