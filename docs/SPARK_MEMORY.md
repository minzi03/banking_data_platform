# Phase 7.3 – RAM của Spark trên Airflow HA

## Cấu hình

So sánh cấu hình [Phase 7.2](AIRFLOW_IO.md) với chế độ `compact` trên cùng máy Docker, mỗi lượt dùng một lab mới có mạng nội bộ và volume riêng. Cấu hình mặc định giữ nguyên. Chỉ bật `BANK_SPARK_COMPACT=1` trong lab đã bật cả `BANK_ETL_BATCHED=1` và `BANK_IO_BATCHED=1`.

[Chính sách tài nguyên](../airflow/plugins/spark_resources.py) dùng chung pool `bank_spark_batch` gồm hai slot cho 13 task Spark. Mỗi ứng dụng chạy một JVM ở chế độ local trong container Spark worker. Cách này giảm chi phí tạo executor riêng trên một máy. Khi đồng bộ PostgreSQL hoặc đối soát, một task giữ cả hai slot. Giới hạn cgroup của worker giảm từ 9.000 MiB xuống 6.144 MiB và tắt swap cho worker. Heap chỉ chiếm một phần RAM vì còn Python, bộ nhớ ngoài heap, tiến trình worker và cache.

| Công việc | Slot | Luồng local | Heap mỗi ứng dụng (MiB) |
|---|---:|---:|---:|
| Bronze JDBC | 1 | 2 | 1.152 |
| Bronze SFTP | 1 | 2 | 768 |
| Silver, Gold | 1 | 2 | 1.536 |
| Serving, đối soát | 2 | 4 | 2.304 |

## Phương pháp đo

- **Ngày 13/12/2026** – Chạy lại ngày chốt có 5.713 giao dịch trên snapshot 2.300.000 giao dịch.
- **Ngày 18/12/2026** – Nạp lại 435 ngày từ 10/10/2025 cho ba bảng giao dịch Bronze và Silver. Tổng 23.161.000 giao dịch gồm 12.084.000 tài khoản, 6.042.000 thẻ và 5.035.000 trực tuyến. Các bảng snapshot, SFTP và lớp tổng hợp xử lý ngày chốt.
- Mỗi cấu hình chạy một lần ở mỗi quy mô. Thời gian tính từ lúc DAG Bronze đầu tiên bắt đầu đến khi DAG Serving kết thúc, gồm các khoảng chờ giữa DAG. Khôi phục, khởi tạo lab, kiểm tra contract và đối soát toàn lịch sử độc lập nằm ngoài thời gian này. CDC đã hợp nhất trên bản sao. Phép thử không đo Kafka hoặc tải CDC trực tiếp.
- [Bộ đo](../scripts/benchmark/spark_memory.py) lấy mẫu cgroup v2 mỗi giây, ghép với thời gian DAG từ Airflow. `memory.peak` là mức cao nhất từ lúc tạo container đến sau E2E, tính cả cache. Working set ước lượng bằng `memory.current - inactive_file`. `anon` là RAM ẩn danh. Đỉnh từng chỉ số có thể khác thời điểm. Đây là số đo riêng của worker, không đại diện cho toàn bộ Docker hoặc cụm Spark phân tán.

## Kết quả trên Docker

| Lượt | E2E (s) | Đỉnh cgroup (GiB) | Working set (GiB) | Anon (GiB) | Swap (MiB) | CPU (s) | Task Spark đồng thời |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ngày, chuẩn | 552.19 | 6.73 | 6.45 | 6.34 | 37.98 | 2331.16 | 4 |
| Ngày, compact | 551.73 | 4.46 | 3.86 | 3.77 | 0.00 | 1587.40 | 2 |
| 435 ngày, chuẩn | 1252.41 | 8.38 | 7.06 | 6.75 | 164.23 | 4669.23 | 4 |
| 435 ngày, compact | 1607.18 | 6.00 | 5.66 | 4.31 | 0.00 | 4758.94 | 2 |

| DAG | Ngày, chuẩn | Ngày, compact | 435 ngày, chuẩn | 435 ngày, compact |
|---|---:|---:|---:|---:|
| bronze | 55.77 / 4.92 | 72.91 / 1.36 | 177.83 / 6.29 | 142.87 / 2.50 |
| silver | 75.04 / 4.14 | 74.09 / 2.50 | 187.66 / 6.85 | 253.91 / 5.66 |
| gold | 214.35 / 6.45 | 191.86 / 3.86 | 515.88 / 7.06 | 511.08 / 4.41 |
| dbt | 75.03 / 0.30 | 87.47 / 0.25 | 109.54 / 0.20 | 111.22 / 0.26 |
| serving | 108.29 / 3.04 | 104.11 / 2.30 | 238.30 / 3.99 | 562.83 / 3.68 |

Mỗi ô theo DAG ghi thời gian (giây) / đỉnh working set của Spark worker (GiB). Bronze lấy DAG dài nhất. dbt chạy ở container riêng.

- Nạp ngày giảm 33.6% RAM đỉnh, 40.2% working set. CPU tích lũy giảm 31.9%. Thời gian E2E giảm 0.1%.
- Backfill giảm 28.4% RAM đỉnh, 19.8% working set. CPU tích lũy tăng 1.9%. Thời gian E2E tăng 28.3%.

**Lựa chọn cấu hình.** Dùng compact cho nạp ngày khi cần tiết kiệm RAM. Ưu tiên cấu hình chuẩn cho backfill nếu máy đủ RAM và thời gian xử lý quan trọng. Trong lượt backfill compact, Silver và Gold chạm trần cgroup, `memory.events.max` tăng 35.797 lần, không có OOM. Bộ đếm này phản ánh áp lực cấp phát, không phải số task lỗi. Cả bốn lượt đều không bị OOM.

Serving chiếm 324,53 giây trong 354,77 giây tăng thêm của backfill. Đồng bộ PostgreSQL tăng từ 65,64 lên 213,39 giây và đối soát trong DAG tăng từ 162,00 lên 323,05 giây. Spark ghi nhận cảnh báo spill trong bước đối soát. Cấu hình thay đổi đồng thời heap, cách triển khai và số ứng dụng chạy song song. Một cặp số đo chưa đủ để tách ảnh hưởng của từng yếu tố hoặc cam kết SLA.

## Kiểm chứng

Mỗi lượt hoàn tất 8 DAG, 47 task thành công ngay lần đầu, nhánh cảnh báo lỗi được bỏ qua đúng điều kiện. Kiểm tra 23 bảng JDBC qua ba task và 37 đích Silver/Gold qua bảy task. Từng snapshot giao dịch của backfill phải khớp ID ứng dụng, số dòng và 435 phân vùng thay đổi cho từng bảng ở cả Bronze và Silver.

Hai tiến trình JDBC local ở lượt cuối cùng nhận ID `local-1797685591508` do khởi động cùng mili giây. Bước hậu kiểm ban đầu đếm thiếu một ứng dụng. [Bộ kiểm tra](../scripts/benchmark/etl_performance.py) phân biệt tiến trình local bằng cặp ID và đường dẫn log của lần chạy task, đồng thời kiểm tra một ID duy nhất trong từng lần chạy. Đã chạy lại hậu kiểm trên log gốc và snapshot của cùng lab, giữ nguyên số đo E2E.

Cả bốn lượt đều đạt 34/34 contract với 173/173 phép kiểm. Dùng [mốc SLA lịch sử](../scripts/benchmark/replay_contracts.py) lúc 09:00 ICT ngày kế tiếp, giữ nguyên ngưỡng gốc. Kết quả không chứng minh bản sao cũ ngày 13/12 còn mới ở thời điểm chạy. Đối soát toàn lịch sử được thực hiện độc lập sau bước kiểm tra contract, bao gồm 36 nhóm kiểm tra.

## Chạy lại

Cần Docker với cgroup v2 và các image, dữ liệu SFTP, thông tin đăng nhập theo [Airflow HA](AIRFLOW_HA.md) và [hướng dẫn chuẩn bị nguồn](AIRFLOW_IO.md). Đặt `$backup` trỏ đến bản sao DR ngày 13/12. Chuẩn bị nguồn `bankstress` đã dừng với ngày chốt 18/12. Lệnh clone đọc volume nguồn ở chế độ chỉ đọc. Dùng tên lab mới cho mỗi lần đo.

```powershell
foreach ($run in @('baseline', 'compact')) {
    $lab = if ($run -eq 'baseline') { 'bankdrair731' } else { 'bankdrair732' }
    python scripts/disaster_recovery.py restore $backup $lab
    if ($LASTEXITCODE) { throw "Restore failed $lab" }
    python -m scripts.benchmark.spark_memory $run $lab
    if ($LASTEXITCODE) { throw "Inspect $lab" }
    python -m scripts.airflow_ha $lab stop
    if ($LASTEXITCODE) { throw "Stop failed $lab" }
}
foreach ($run in @('baseline', 'compact')) {
    $lab = if ($run -eq 'baseline') { 'bankdrair733' } else { 'bankdrair734' }
    python -m scripts.benchmark.io_performance $lab clone
    if ($LASTEXITCODE) { throw "Clone failed $lab" }
    python -m scripts.benchmark.spark_memory $run $lab --large
    if ($LASTEXITCODE) { throw "Inspect $lab" }
    python -m scripts.airflow_ha $lab stop
    if ($LASTEXITCODE) { throw "Stop failed $lab" }
}
```

Lệnh stop giữ lại dữ liệu để điều tra. Sau khi lưu báo cáo, chỉ xóa container, volume và mạng đã xác nhận thuộc lab vừa chạy. Giữ nguyên nguồn DR và bankstress.

## Grafana

[Dashboard Spark](../docker/monitoring/grafana/dashboards/spark-memory.json) dùng UID `banking-spark-memory`. [Exporter](../scripts/cdc_exporter.py) đọc báo cáo `docker/.runtime/dr/bankdrair*-mem*.json`. Tệp `*-usage.json` lưu thêm số liệu theo giai đoạn. Nạp lại exporter và dashboard khi cập nhật. Các ô so sánh cần có đủ hai lượt thành công cùng quy mô.

Xem [Phase 7.4 – benchmark PostgreSQL và đối soát](SERVING_RECONCILIATION.md) để so sánh hai cấu hình Serving ở cùng giới hạn 6 GiB.
