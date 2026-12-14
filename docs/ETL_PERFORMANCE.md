# Hiệu năng Spark ETL trên Docker cô lập

## Phạm vi và cách bật

Mặc định Airflow tiếp tục gửi một ứng dụng Spark cho mỗi bảng. Đặt `BANK_ETL_BATCHED=1` cho cả scheduler, webserver và worker của lab trước khi tạo DAG run. Chờ hết các lượt cũ trước khi thay đổi cờ vì ID task thay đổi. Để quay về cấu hình cũ, tạo lại các tiến trình Airflow với cờ bằng 0 khi không còn lượt chạy dở.

Hai DAG [Silver](../airflow/dags/silver/silver_all_dag.py) và [Gold](../airflow/dags/gold/gold_mart360_dag.py) dùng [hàm chia nhóm](../airflow/plugins/spark_batches.py) để phân xen kẽ danh sách YAML trong từng tầng. Hai nhóm dimension (6 + 6) phải xong trước hai nhóm fact (3 + 3). Hai nhóm Gold (9 + 9) phải xong trước `campaign_target`. Mỗi nhóm dùng một driver và một executor hai lõi. Giới hạn hai ứng dụng song song trong mỗi DAG. Spark dùng AQE, gộp partition và xử lý skew. Lượt so sánh đo tác động tổng hợp của cách gom việc, cấu hình Spark và đồng thời, không tách riêng từng yếu tố.

[Runner](../code_etl/shared/spark/batch_jobs.py) kiểm tra cấu hình trước khi ghi, gọi lại code gốc trong từng SparkSession con, dọn cache và đóng REST catalog qua [helper bootstrap](../code_etl/shared/spark/in_process.py). Chỉ ba fact giao dịch nhận ngày bắt đầu backfill. Log `BATCH_JOB` ghi bảng, Spark application ID và số giây. Khi lỗi, nhóm dừng tại bảng lỗi. Airflow retry cả nhóm, kể cả những bảng đã ghi thành công. Không có giao dịch nguyên tử xuyên bảng.

## Tái hiện hai lượt Airflow

Chuẩn bị image, dbt packages, tệp môi trường và bản sao lưu như [lab HA](AIRFLOW_HA.md). Mỗi lượt dùng một project mới, cùng bản sao dữ liệu và ngày nghiệp vụ 13/12/2026. Mạng nội bộ không công bố cổng, không gắn Docker socket. Dừng lần lượt để tránh tranh tài nguyên. Các volume được giữ lại.

```powershell
$backup = 'F:\backups\bankdrseed-20261214T055352Z'
foreach ($mode in 'base', 'tuned') {
    $lab = 'bankdrair7' + $mode
    python scripts/disaster_recovery.py restore $backup $lab
    if ($LASTEXITCODE) { throw 'Restore failed' }
    python -m scripts.benchmark.etl_performance $lab $mode
    if ($LASTEXITCODE) { throw 'Inspect lab logs before continuing' }
    python -m scripts.airflow_ha $lab stop
}
```

[Trình đo](../scripts/benchmark/etl_performance.py) đợi Airflow cập nhật đúng sơ đồ task trước khi kích hoạt bốn DAG Bronze, Silver, Gold, dbt và đồng bộ Serving. Thời gian E2E tính từ lúc DAG Bronze đầu tiên bắt đầu đến lúc DAG cuối kết thúc, gồm các khoảng chờ. Bronze trong bảng là thời gian DAG dài nhất. Sau E2E, chạy riêng bộ contract gốc và đối soát toàn bộ lịch sử từ 10/10/2025. Dùng `--resume` khi cần thu lại kết quả từ cùng lượt `ha_base`. Chỉ dùng bản restore mới để đo lại thời gian.

## Stress test

Dùng bản sao ngoại tuyến của [fixture bảy ngày](evidence/benchmarks/recovery-week-23m.md), bao gồm PostgreSQL, MinIO và trạng thái CDC đã chốt. Sao chép hai volume nguồn đã dừng vào volume mới có nhãn `bank.etl7=stress`. Ví dụ PowerShell dưới đây yêu cầu nguồn đã dừng và từ chối tên đích đã tồn tại.

```powershell
$lab = 'bankdrair7stress'
foreach ($v in 'postgres-data','minio-data') {
    $src = "bankstress_$v"
    $dst = "${lab}_$v"
    docker volume inspect $src | Out-Null
    if ($LASTEXITCODE -or (docker ps -q --filter "volume=$src")) { throw 'Source missing or running' }
    if ((docker volume ls -q) -contains $dst) { throw 'Destination exists' }
    docker volume create --label bank.etl7=stress $dst
    if ($LASTEXITCODE) { throw 'Cannot create volume' }
    docker run --rm --network none -v "${src}:/from:ro" -v "${dst}:/to" alpine sh -ec 'cp -a /from/. /to/'
    if ($LASTEXITCODE) { throw 'Copy failed' }
}
foreach ($v in 'airflow-logs','spark-data','cdc-progress','iceberg-inventory','sftp-upload') {
    docker volume create "${lab}_$v"
}
python -m scripts.benchmark.etl_stress $lab
if ($LASTEXITCODE) { throw 'Inspect stress logs' }
python -m scripts.airflow_ha $lab stop
```

[Stress test](../scripts/benchmark/etl_stress.py) chạy tuần tự bảy nhóm trên Spark local[6], driver 5 GiB. Ba fact giao dịch ghi lại toàn lịch sử, các bảng khác chạy theo logic ngày 18/12/2026. Trino kiểm mã ứng dụng Spark, số dòng ghi và 435 phân vùng thay đổi trên mỗi snapshot fact mới nhất, sau đó đếm riêng phần nền đến 11/12 và toàn bộ dữ liệu đến 18/12. Bronze, CDC và Serving được đối chiếu từ bản sao có sẵn. Đây là phép đo tải Silver và Gold riêng, không cộng vào thời gian Airflow. [Đồng hồ mô phỏng](../scripts/benchmark/fixture_contracts.py) chỉ áp dụng cho fixture 18/12, giữ nguyên các ngưỡng contract.

## Quan sát

Báo cáo cục bộ nằm trong `docker/.runtime/dr/bankdrair*-etl*.json`. [Exporter](../scripts/cdc_exporter.py) chọn kết quả kết thúc gần nhất cho từng chế độ base, tuned và stress. Lượt lỗi chỉ công bố trạng thái và thời điểm kết thúc. [Dashboard Grafana](../docker/monitoring/grafana/dashboards/etl-performance.json) có UID `banking-etl-performance`. Nạp lại exporter sau khi cập nhật mã.

## Kết quả

Đo ngày 14/12/2026 trên Docker Desktop. Mỗi cấu hình chạy một lần, cùng bản sao `bankdrseed-20261214T055352Z`, cùng giới hạn container. Thời gian tính bằng giây, làm tròn đến 0,1 giây.

| Chỉ số | Gốc | Gom nhóm |
|---|---:|---:|
| Bronze dài nhất | 380,2 | 328,5 |
| Silver | 494,9 | 86,4 |
| Gold | 1.112,5 | 246,1 |
| Silver + Gold | 1.607,4 | 332,5 |
| dbt | 83,1 | 82,2 |
| Đồng bộ Serving và kiểm tra cuối luồng | 208,9 | 148,4 |
| Từ lúc Silver bắt đầu đến khi Serving xong | 1.934,4 | 576,0 |
| **Toàn bộ 8 DAG** | **2.323,2** | **908,6** |
| Task thành công | 97 | 67 |
| Ứng dụng Spark trong Silver và Gold | 37 | 7 |

Cả hai lần đạt 8/8 DAG trên 2.300.000 giao dịch, không phải retry Silver hay Gold. Task cảnh báo lỗi được bỏ qua đúng điều kiện. Cả hai lần đạt 34/34 contract với 173/173 phép kiểm và 36/36 nhóm đối soát toàn bộ lịch sử.

Tổng thời gian hai DAG được tối ưu giảm 79,3%, E2E giảm 60,9%. Bronze và Serving cũng có dao động dù mã không đổi. Bộ kiểm thử ngoài integration chạy trên máy chủ trong một phần lượt Bronze gốc. Đây là số đo của hai lượt cụ thể. Không suy rộng thành SLA hoặc quy toàn bộ chênh lệch E2E cho thay đổi Spark. Ví dụ `branch_monthly_summary` mất 202 giây tính cả task ban đầu, so với 32,3 giây trong log job con sau gom nhóm. Mốc sau không bao gồm chi phí khởi động ứng dụng chung.

### Stress trên 23.161.000 giao dịch

Silver mất 128,4 giây và Gold mất 413,5 giây, tổng cộng 541,8 giây trước khi làm tròn. Đủ 37 bảng trong 7 ứng dụng. Đã kiểm tra riêng snapshot Iceberg mới nhất theo application ID của lượt này. Cả ba fact đều thay thế 435 phân vùng.

| Kênh | Đến 11/12 | Đến 18/12 | Dòng ghi vào snapshot mới |
|---|---:|---:|---:|
| Tài khoản | 12.000.000 | 12.084.000 | 12.084.000 |
| Thẻ | 6.000.000 | 6.042.000 | 6.042.000 |
| Trực tuyến | 5.000.000 | 5.035.000 | 5.035.000 |
| **Tổng** | **23.000.000** | **23.161.000** | **23.161.000** |

Đạt 34/34 contract và 173/173 phép kiểm với ngày tham chiếu ICT mô phỏng 18/12/2026. Đối soát toàn lịch sử mất 305,3 giây, đạt 36/36 nhóm. Phép đo này không bao gồm chạy lại Airflow, dbt hoặc ghi PostgreSQL Serving trên bộ stress.
