# PostgreSQL HA, PITR và chuyển đổi CDC

Bài diễn tập dùng PostgreSQL 15 với bộ dữ liệu ngày 13/12/2026. Mỗi lần chạy cần một project riêng trên mạng Docker nội bộ, không mở cổng ra host. Tên bắt đầu bằng `bankdrha` và có thêm 2–16 chữ thường hoặc chữ số. Dịch vụ chính vẫn dùng cấu hình hiện tại.

## Chạy trên bản sao cô lập

Cần Docker Desktop, Python 3.10+, `docker/.env`, các image của stack và [bản sao DR](DISASTER_RECOVERY.md) chứa PostgreSQL, Kafka, MinIO, Iceberg và checkpoint Spark tương ứng. Chọn tên chưa dùng và thay đường dẫn ví dụ bằng thư mục có `manifest.json`. Chạy từ gốc repo trong PowerShell.

```powershell
$set = 'F:\backups\bankdrseed-20261214T055352Z'
$lab = 'bankdrha03'
py -3 scripts/disaster_recovery.py restore $set $lab
if ($LASTEXITCODE) { throw 'Restore failed' }
py -3 -u -m scripts.postgres_ha $lab run
if ($LASTEXITCODE) { throw 'HA drill failed' }
```

Lệnh `run` thực hiện tuần tự các bước dưới đây. Có thể thay `run` bằng tên từng bước để quan sát riêng. Không chạy hai lệnh đồng thời cho cùng project.

1. **setup** kiểm tra nhãn restore và số dòng từng nguồn. Tạo tài khoản replication, lưu WAL vào volume riêng, chạy `pg_basebackup -X stream` và `pg_verifybackup`. Standby dùng mật khẩu ngẫu nhiên trong tệp quyền 0600. Chỉ bật `FIRST 1 (ha_replica)` khi đã streaming. Với `synchronous_commit=on`, primary chờ standby ghi WAL xuống đĩa.
2. **point** tạo mốc `ha_before_delete`, xóa một bản ghi kiểm chứng và chèn một bản khác. Sau khi lưu WAL, một container không có mạng đọc bản sao gốc và WAL tới đúng mốc. Bài kiểm tra yêu cầu chỉ còn bản ghi trước khi xóa và số dòng ba bảng giao dịch khớp. Container PITR được dừng sau kiểm tra.
3. **barrier** cập nhật giữ nguyên khóa ở sáu bảng nguồn và gửi một sự kiện QR độc lập. Yêu cầu end offset từng topic tăng đúng một và checkpoint Spark đã commit hết. Trigger cấp câu lệnh dùng chung một hàng kiểm soát để chặn ghi khi chuyển đổi. Lệnh cập nhật trong giai đoạn này phải bị từ chối. Cả ba slot phải xác nhận WAL tới mốc đã ghi nhận.
4. **failover** kiểm tra đồng bộ, tạo marker cuối, gửi SIGKILL và loại container primary cũ khỏi lab sau khi xác nhận đã dừng. Giữ nguyên volume cũ. Kiểm tra WAL đã nhận và phát lại, marker và trạng thái chặn ghi trước khi promote. Tạo ba slot pgoutput trên timeline mới trước khi chuyển alias `postgres`, mở ghi và khởi động lại Debezium. Chạy lại bảy sự kiện và kiểm tra offset, checkpoint, tổng số giao dịch.
5. **rejoin** lấy bản sao vật lý mới từ primary vừa promote, kiểm tra checksum, bật standby đồng bộ và kiểm tra marker mới đã được phát lại.
6. **validate** chạy bốn tác vụ Spark của Bronze, Silver, Gold, Serving với hợp đồng gốc và đối soát từ 10/10/2025 đến 13/12/2026. Kiểm tra lại slot và offset để phát hiện phát lại muộn.

### Kiểm tra và dừng lab

```powershell
docker exec "$lab-postgres" psql -U banking_admin -d banking_db -c "SELECT application_name, state, sync_state, pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) AS lag_bytes FROM pg_stat_replication"
docker exec "$lab-spark-worker-1" sh -c 'cd /opt/project && python3 scripts/measure_cdc_lag.py --require-drained'
Get-ChildItem "docker/.runtime/dr/$lab-*.json"
py -3 -m scripts.postgres_ha $lab stop
```

Lệnh dừng giữ lại volume, WAL và container để điều tra. Bảo vệ các volume như dữ liệu nguồn vì chúng có thể chứa thông tin xác thực. Không khởi động primary cũ sau promote. Nếu thiếu marker, lệch phiên bản ghi, thiếu offset hoặc bước promote dở dang, giữ nguồn ghi cách ly và đối soát trước khi cho phép ghi. Để diễn tập lại từ đầu, dùng tên mới và bản sao đã xác minh.

## Giám sát và giới hạn

[Grafana PostgreSQL HA](http://localhost:3000/d/banking-postgres-ha) hiển thị kết quả gần nhất theo từng thao tác trong lab. Các ô `main` đọc trực tiếp trạng thái đồng bộ, độ trễ phát lại WAL và archive của PostgreSQL chính. Không có mẫu replay khi không có standby. Prometheus cảnh báo thiếu standby khi đã bật đồng bộ, lỗi archive, RPO vượt 5 giây hoặc RTO cơ sở dữ liệu hay thời gian xử lý hết CDC vượt 60 giây.

PostgreSQL 15 không tự chuyển logical slot theo bản sao vật lý này. Phương án chỉ dùng cho cửa sổ chuyển đổi đã chặn ghi trên sáu bảng CDC. Luồng QR đi thẳng vào Kafka. Nếu primary mất trước khi xác nhận mốc WAL, cần khôi phục lịch sử còn thiếu hoặc đối soát và nạp bù nguồn trước khi nối lại CDC. Tạo slot mới không khôi phục các sự kiện cũ.

Bài diễn tập có điều phối trên một máy Docker, chưa có cơ chế bầu primary tự động giữa nhiều máy. Khi standby đồng bộ mất kết nối, commit trên primary có thể phải chờ. Từ lúc promote đến khi rejoin hoàn tất, primary mới chạy một mình. Kho WAL cục bộ không bảo vệ trước sự cố mất máy và không tự xoay vòng trong lab. Không đưa trigger kiểm thử có hàng khóa dùng chung vào tải nghiệp vụ.

## Kết quả ngày 14/12/2026

Cả hai lượt dùng bản sao riêng từ cùng snapshot, mỗi bản có 1.200.000 giao dịch tài khoản, 600.000 giao dịch thẻ và 500.000 giao dịch online. Lượt thứ hai bổ sung chặn ghi bằng trigger và kiểm tra lệnh ghi bị từ chối. Thời gian dưới đây tính theo giây.

| Phép đo | Lượt 1 | Lượt 2 |
|---|---:|---:|
| PITR từ lúc xóa đến khi xác minh marker và số dòng | 9,11 | 8,93 |
| RPO quan sát theo marker đã commit đồng bộ | 0 | 0 |
| RTO PostgreSQL từ SIGKILL đến khi ghi được và kết nối qua alias | 2,01 | 2,04 |
| Từ SIGKILL đến khi ba slot hoạt động | 15,38 | 16,83 |
| Từ SIGKILL đến khi Spark commit hết bảy sự kiện mới | 43,25 | 47,97 |
| Thời gian dựng lại standby sau khi CDC bắt kịp | 12,83 | 14,32 |

RTO PostgreSQL không bao gồm thời gian chuẩn bị chặn ghi, chờ Kafka xác nhận, kiểm tra chất lượng hay định tuyến ứng dụng bên ngoài. RPO bằng 0 nghĩa là tìm thấy marker cuối đã được xác nhận trên standby sau khi mất primary. Đây là phép thử có kiểm soát trên snapshot, không phải tải ghi liên tục 2,3 triệu giao dịch qua cửa sổ sự cố. Kiểm tra offset phát hiện thừa hoặc thiếu sự kiện theo từng topic trong cửa sổ thử, không chứng minh exactly-once cho mọi tình huống.

Kết quả kiểm tra sau chuyển đổi trên bộ dữ liệu gốc đạt 34 hợp đồng (1 Bronze, 13 Silver, 11 Gold, 9 Serving), 173 phép kiểm tra và 36 phép đối soát. Không sửa ngưỡng hợp đồng.
