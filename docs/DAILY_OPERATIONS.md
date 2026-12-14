# Vận hành hằng ngày trên Docker

## Khởi động và nâng cấp

Dùng stack chính với các profile orchestration, observability và [CDC runtime](CDC_RUNTIME.md). Các lệnh dưới đây chạy từ thư mục gốc trên stack đã bootstrap. Cấu hình `BANKING_FIRST_COB_DT` trong `docker/.env` bằng ngày nghiệp vụ đầu tiên cần theo dõi. Dùng cùng giá trị cho scheduler và exporter. Với demo, đặt `banking_demo_first_day` trong Airflow vào ngày kế tiếp như [hướng dẫn sinh dữ liệu](DAILY_DEMO.md). Không bật demo khi nhận dữ liệu từ bên ngoài.

Kiểm tra `postgres-etl` và `sftp_settlement` trong Airflow Connections. `airflow-init` tạo hai kết nối khi cài mới. Nếu thiếu kết nối SFTP trên Docker cũ, tạo kết nối loại SFTP đến host `sftp`, cổng 22, user `sftp_user`, mật khẩu theo `SFTP_PASSWORD`. Tạo file giả lập cho ngày nền trước lần nạp đầu nếu cần. Không dùng mật khẩu mẫu hoặc bỏ qua xác minh host key với máy chủ bên ngoài.

Khi không có task đang chạy, cập nhật các dịch vụ sau. Scheduler cần khởi động lại để nạp plugin. Kiểm tra lại trạng thái sau khi webserver sẵn sàng.

```powershell
docker compose -p docker --env-file docker/.env -f docker/docker-compose.yml -f docker/docker-compose.cdc-runtime.yml --profile all up -d --no-deps airflow-scheduler airflow-webserver cdc-exporter prometheus alertmanager grafana
docker restart banking-airflow-scheduler
docker exec banking-prometheus promtool check rules /etc/prometheus/alert_rules.yml
docker exec banking-alertmanager amtool check-config /etc/alertmanager/alertmanager.yml
docker kill --signal HUP banking-prometheus banking-alertmanager
Invoke-RestMethod http://localhost:8080/health
docker exec banking-airflow-scheduler airflow dags list-import-errors
```

## Lịch theo giờ Việt Nam

Với ngày nghiệp vụ D, các DAG chạy vào D+1 trừ khi ghi rõ. Bật các DAG tương ứng trong Airflow. Kiểm tra Next Run sau khi chuyển nguồn. Lịch độc lập, các sensor và cờ ETL ràng buộc thứ tự xử lý. Nếu mất lịch, chạy bù theo ngày từ cũ tới mới.

| Công đoạn | Giờ chạy | Hạn hoàn tất |
| --- | --- | --- |
| Sinh giao dịch demo, QR và SFTP nếu bật | 00:30 | 02:00 |
| Ba nguồn JDBC và SFTP | 02:00 | 04:00 |
| Silver | 04:00 | 06:00 |
| Gold | 06:00 | 07:00 |
| dbt Serving | 07:00 | 08:00 |
| dbt và Spark kiểm tra chất lượng | 08:00 | 10:00 |
| Che PII, kiểm tra schema, cách ly, hợp đồng | 08:00–09:00 | 11:00 |
| Đối soát cuối ngày | 22:00 | 23:00 |
| Đồng bộ PostgreSQL Serving | 23:00 | 01:00 ngày D+2 |

CDC hợp nhất mỗi 10 phút. Lineage phụ thuộc OpenMetadata và được vận hành riêng. Bộ thu đọc metadata Airflow và PostgreSQL ở chế độ chỉ đọc. `bank_daily_overdue` kiểm tra đúng kỳ đã đến hạn của lượt scheduled. Lượt manual không thay thế lượt scheduled. Khi sửa lỗi, clear các task lỗi trong lượt gốc để khôi phục đúng trạng thái. Nếu không có lượt gốc, xác minh kết quả chạy bù và ghi nhận việc lỡ lịch.

## Quan sát và khôi phục

- [Grafana](http://localhost:3000/d/banking-daily-ops) hiển thị 16 ô. [Prometheus](http://localhost:9095/alerts) đánh giá [quy tắc](../docker/monitoring/alert_rules.yml) mỗi 30 giây. [Alertmanager](http://localhost:9093) gửi trạng thái firing và resolved đến bộ nhận nội bộ. Kiểm tra bằng `docker logs --since 1h docker-cdc-exporter-1`. Log chỉ chứa trạng thái, số lượng, tên rule. Khi exporter dừng, kiểm tra trực tiếp Alertmanager. Muốn trực ca qua kênh ngoài cần cấu hình receiver riêng.
- **AirflowUnavailable / DailyPipelineLate**. Xem heartbeat, lỗi import và lịch theo bảng trên. Khi cập nhật plugin, khởi động lại scheduler sau khi kết thúc task. PID webserver nằm trong bộ nhớ tạm của container để tránh kẹt khi restart.
- **DailyPartitionMissing / DailyChecksMissing / DQFailure**. Đối chiếu partition với báo cáo row_count của ba hợp đồng fact Silver, sau đó kiểm tra log DQ và hợp đồng. Giá trị trên Grafana lấy từ lần xác thực, không truy vấn trực tiếp Iceberg. Khi nguồn thiếu, nạp bù trước khi chạy lại kiểm tra. Không hạ ngưỡng.
- **ServingPublicationIncomplete**. Kiểm tra 21 bảng đích trong `serving._sync_state`, ngày công bố và OID thực tế. Chạy lại DAG sync cho đúng ngày sau khi xác minh dbt.
- **CDC**. Kiểm tra đồng thời lag, heartbeat, checkpoint, WAL và lần hợp nhất gần nhất. Các dòng không đổi có thể mang timestamp cũ. Rule freshness kiểm tra cả thời điểm hợp nhất, vẫn cảnh báo khi truy vấn trả giá trị lỗi. Xem [hướng dẫn CDC](CDC_RUNTIME.md).
- **SFTP**. Kiểm tra tên file và quyền thư mục. Nếu việc phát file lỗi, sửa kết nối và chạy lại riêng `publish_settlement`. Giữ nguyên file đã có khi nội dung xung đột.

## Autovacuum PostgreSQL

Hai bảng Fraud và AML thay dữ liệu theo ngày. Bảng mới tự nhận cấu hình. Với bảng đã có, chạy một lần khi ít tải. Script dùng transaction và giới hạn chờ khóa 5 giây.

```powershell
Get-Content code_etl/serving/tune_autovacuum.sql | docker exec -i banking-postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d banking_db'
```

Với 1,2 triệu dòng, ngưỡng VACUUM xấp xỉ 25.000 dòng chết và ANALYZE khoảng 12.500 thay đổi. Cost limit 400 và delay 2 ms chỉ áp dụng trên hai bảng. Đây là điều kiện kích hoạt, thời gian chạy còn tùy worker và các transaction đang mở. Nếu tỷ lệ dòng chết vượt 10% liên tục 30 phút, kiểm tra transaction dài và tiến trình vacuum trước khi can thiệp.

```sql
SELECT relname, n_live_tup, n_dead_tup, last_autovacuum, autovacuum_count, last_autoanalyze
FROM pg_stat_user_tables WHERE schemaname='serving'
AND relname IN ('aml_monitoring_current','fraud_risk_txn_current');
SELECT pid, relid::regclass, phase FROM pg_stat_progress_vacuum;
```

Kiểm thử cảnh báo độc lập với dữ liệu đang chạy.

```powershell
docker run --rm --entrypoint /bin/promtool -v "${PWD}/docker/monitoring:/rules:ro" -w /rules prom/prometheus:v2.51.0 test rules test_daily_alerts.yml
```
## Kiểm chứng ngày 14/12/2026

Chạy scheduler Airflow thật trên stack Docker riêng, với `cob_dt=2026-12-13`, nạp bù từ 10/10/2025. Kích hoạt thủ công theo phụ thuộc, tắt cron trên bản thử nghiệm và dùng Spark `local[3]`. Nguồn gồm 1.200.000 giao dịch tài khoản, 600.000 giao dịch thẻ và 500.000 giao dịch online. Khoảng gián đoạn hơn 10 giờ trùng với dbt và các DAG vận hành, nên thời gian tổng không đại diện cho hiệu năng.

| Phép đo | Kết quả |
| --- | --- |
| Airflow | 17/17 DAG thành công, 157 task thành công, 4 nhánh ghi lỗi được bỏ qua |
| Bronze JDBC và SFTP | 4 DAG thành công, DAG lâu nhất 390 giây |
| Silver và Gold | 339 và 556 giây |
| CDC AvailableNow | 203 giây, cả 7 luồng hết lag, topic QR chưa có sự kiện ở snapshot ban đầu |
| Quy tắc DQ và hợp đồng gốc | 88/88 kiểm tra DQ, 173/173 kiểm tra trên 34 hợp đồng |
| PostgreSQL Serving | 21 bảng, 2.540.087 dòng, 115 giây cho task đồng bộ |
| Đối soát ngày | 36/36 trong 153,5 giây |
| Đối soát toàn kỳ riêng | 36/36, 174,1 giây kiểm tra, 183 giây gồm khởi động Spark. Số dòng Silver khớp nguồn cho cả 2,3 triệu giao dịch |

### Thử lỗi và phục hồi

- Gửi nội dung mâu thuẫn với file 466 dòng đã có trên SFTP. Hệ thống từ chối và kiểm tra lại bản gốc thành công.
- Gửi cảnh báo thử đến Alertmanager. Bộ nhận nội bộ ghi nhận cả `firing` và `resolved`. Kiểm tra 16 truy vấn trên Prometheus đều có dữ liệu.
- Khi khởi động lại, webserver từng bị chặn bởi file PID cũ. Sau khi đổi vị trí PID, lần restart tiếp theo trả về trạng thái khỏe ở cả scheduler và metadata DB.
- Trước khi sinh ngày mới, ba DAG JDBC đều chặn ngày chưa ghi nhận trong sổ demo và cho phép ngày nền.
- Dừng SFTP riêng của lab, chạy `daily_demo_source` ngày 14/12. Task tạo nguồn hoàn tất một lần, task phát file chuyển sang `up_for_retry`. Sau khi bật lại SFTP, lần thử thứ hai thành công. Chạy lại cùng ngày vẫn có 2.323.000 giao dịch tổng cộng, 100 sự kiện QR và một file 1.351 dòng dữ liệu. Ba DAG JDBC đều cho phép ngày đã hoàn tất.
- Khởi động lại Spark với `--available-now --require-checkpoint`. Sau 33 giây, tổng lag từ 23.133 offset về 0 trên bảy luồng. Chạy lại bộ sinh không tăng offset.
- Cập nhật giữ nguyên giá trị trên 35.000 dòng mỗi bảng trong lab. Sau khoảng 30 giây, cả AML và Fraud giảm từ 35.000 xuống 0 dòng chết theo `pg_stat_user_tables`, `autovacuum_count` và `autoanalyze_count` cùng tăng từ 1 lên 2. Không chạy VACUUM thủ công.
