# Kiểm thử Airflow HA trên bản sao Docker cô lập

[Trình điều phối](../scripts/airflow_ha.py) chạy lại ngày nghiệp vụ 13/12/2026 trên dữ liệu đã có, gồm 1.200.000 giao dịch tài khoản, 600.000 thẻ và 500.000 trực tuyến. Mục đích là kiểm tra lập lịch, phân công task, đồng bộ và đối soát dưới tải ETL thật.

## Kiến trúc

- Hai scheduler Airflow 2.10.0 dùng chung PostgreSQL metadata. CeleryExecutor dùng Redis với AOF và hai worker, mỗi worker có hai tiến trình. Hàng đợi default phục vụ ETL. Mỗi worker có thêm một hàng đợi riêng cho [DAG thử lỗi](../scripts/airflow_probe.py).
- [Nginx](../docker/airflow-ha.conf) phân phối yêu cầu tới hai webserver. Cụm không công bố cổng ra máy chủ. Truy vấn /health đi qua gateway nội bộ.
- Chỉ dùng một Docker host, một PostgreSQL, một Redis và một gateway. Thử nghiệm dừng rồi khởi động lại Redis đo khả năng phục hồi sau gián đoạn. Mất toàn bộ host, failover PostgreSQL và Redis Sentinel nằm ngoài phạm vi.
- Các DAG chạy BashOperator như trên stack chính. Trong hai worker, [adapter](../scripts/airflow_dispatch.py) chuyển đối số spark-submit và dbt qua Unix socket trên volume riêng. Lab không mount Docker socket. Spark và dbt chạy trong container riêng. Chỉ chạy mã DAG và package tin cậy. Khả năng đọc ổ đĩa dự án và biến cấu hình trong lab vẫn cần được bảo vệ.
- Dùng mạng internal và volume khôi phục riêng. dbt tái sử dụng các package cục bộ, bao gồm dbt_utils mà codegen phụ thuộc. Tệp cấu hình dbt được sao chép vào lớp ghi riêng của container. Không thay đổi dự án dbt trên host.
- Không bật lịch tự động hoặc chạy bộ sinh dữ liệu. Nguồn là snapshot đã có các bảng CDC, cờ hoàn tất CDC và tệp settlement. Không khởi chạy producer Kafka hoặc Spark Streaming trực tiếp trong bài kiểm tra này.

## Chuẩn bị và chạy

Từ thư mục gốc, cần Docker Desktop, Python, docker/.env, chứng chỉ Trino, image đã build của stack chính và bản [sao lưu DR](DISASTER_RECOVERY.md) đã kiểm chứng. Nạp sẵn các thư viện dbt theo package-lock trước khi vào mạng cô lập. Chọn tên mới bắt đầu bằng bankdrair và thêm 2–12 chữ thường hoặc chữ số. Tên project chỉ dùng một lần. Đặt đường dẫn bản sao phù hợp máy.

```powershell
$lab = 'bankdrair02'
$backup = 'F:\backups\bankdrseed-20261214T055352Z'
docker pull public.ecr.aws/docker/library/redis:7.4-alpine
docker pull nginx:1.28-alpine
py -3 scripts/disaster_recovery.py restore $backup $lab
if ($LASTEXITCODE) { throw 'Restore failed' }
py -3 -u -m scripts.airflow_ha $lab run
if ($LASTEXITCODE) { throw 'Review the failed phase' }
Get-Content "docker/.runtime/dr/$lab-airflowha.json"
py -3 -m scripts.airflow_ha $lab stop
```

Giữ máy hoạt động trong suốt lượt chạy. Dùng một trình điều phối tại mỗi thời điểm. Lệnh stop từ chối dừng khi vẫn còn DAG đang chạy hoặc đang chờ. Sau khi dừng, dữ liệu và container lab được giữ lại.

## Các bước và cách đọc kết quả

Có thể chạy từng bước bằng cách thay run bằng tên bước.

1. **setup** kiểm tra nhãn cùng bản sao, metadata không còn DAG đang chạy, rồi dựng cụm. Dùng pool bốn slot, giới hạn hai lõi cho các ứng dụng Spark thông thường và sáu lõi khi đối soát.
2. **base** dùng mã ha_base. Bốn DAG Bronze chạy song song cho Core Banking, Card CRM, Digital Banking và settlement qua SFTP. Sau đó chạy Silver, Gold, dbt_serving_publish và ops_serving_sync_dag theo thứ tự. Chờ mỗi nhóm đạt success trước khi kích hoạt nhóm sau.
3. **probes** chạy DAG hai task riêng khi không có ETL. Task đầu chờ 12 giây trên worker1, task sau chờ một giây trên worker2. Đo từ lúc quan sát task đầu chạy đến lúc DAG thành công. Chạy đối chứng, ngắt worker1 năm giây và ngắt Redis 14 giây ở ba lượt riêng. Worker được khởi động lại trước khi thử lại task. Không suy ra thời gian tự chuyển một job Spark đang ghi dở sang máy khác.
4. **fault** dùng mã ha_fault cho cùng tám DAG. Ngắt scheduler đã giao một task Bronze đang chạy. Thời gian tiếp quản tính từ lệnh ngắt tới lúc số task được scheduler còn lại đưa vào hàng đợi tăng. Sau đó ngắt web1 và kiểm tra năm yêu cầu qua Nginx. Số đo web bao gồm cả 5 yêu cầu và lệnh Docker. Các mục tiêu được kiểm tra tên, nhãn Compose, network và ID container trước khi ngắt. Trình điều phối khởi động lại dịch vụ trong finally.
5. **validate** xác minh cả hai worker đã nhận việc, các scheduler gửi heartbeat, hai webserver hoạt động, không có lỗi import và không có task ngoài dự kiến bị bỏ qua. Task audit_pipeline_failed chỉ chạy khi có lỗi nên phải được bỏ qua trên lượt thành công. Chạy lại 34 hợp đồng và đối soát toàn kỳ từ 10/10/2025 bằng [validator của DR](../scripts/dr_validate.py), gồm khóa, số dòng, số tiền và mirror Serving.

Nếu chỉ bị gián đoạn khi theo dõi, kiểm tra trạng thái DAG trước khi chạy lại bước base hoặc fault. Trình điều phối nhận diện DAG đã chạy theo run_id. Khi DAG thất bại, kiểm tra log trên volume airflow-logs, khắc phục lỗi trước khi chạy lại task. Không sửa trạng thái trực tiếp để vượt kiểm tra. Bước probes giữ số đo đã đạt và cấp ID thử mới cho trường hợp cần thử lại.

[Grafana Airflow HA](http://localhost:3000/d/banking-airflow-ha) trên stack chính hiển thị báo cáo gần nhất từ docker/.runtime/dr. Khởi động lại exporter chính sau khi cập nhật mã. Các số đo mô tả một lượt kiểm thử đã hoàn tất, không phải trạng thái tức thời của container.

## Kết quả ngày 14/12/2026

Mỗi lượt có 8 DAG nghiệp vụ và 97 task thành công. Trong lượt có sự cố, 47 task có hostname worker1, 49 có hostname worker2 và 1 task thành công không ghi hostname. Không có task nghiệp vụ nào phải retry. Task ghi nhận thất bại được Airflow bỏ qua đúng điều kiện.

| Chỉ số | Lượt chuẩn | Lượt ngắt scheduler và webserver |
| --- | ---: | ---: |
| Bronze, tính từ đầu đến khi đủ bốn DAG | Không dùng | 282 s |
| Silver | 448 s | 411 s |
| Gold | 775 s | 748 s |
| dbt Serving | 62 s | 58 s |
| Đồng bộ PostgreSQL và đối soát ngày | 152 s | 162 s |
| Từ lúc bắt đầu Silver đến hết Serving, gồm khoảng chờ giữa DAG | 1.452,02 s | 1.400,50 s |
| Từ đầu Bronze đến hết Serving | Không dùng | 1.689,14 s |

Khi chạy Bronze ở lượt chuẩn, phiên theo dõi bị gián đoạn, một số task đầu chạy trước khi giới hạn hai lõi được áp dụng. Airflow tiếp tục trên cùng run_id. Không dùng tổng thời gian lượt chuẩn để suy ra chi phí failover. Hai lượt xử lý cùng ngày và có thể khác nhau về cache. Không kết luận sự cố làm ETL nhanh hơn.

Trong lúc Bronze chạy, sched1 bị ngắt. Sau 2,94 s quan sát được sched2 đã đưa task mới vào hàng đợi. Cả năm lần gọi qua gateway đều thành công trong 4,36 s khi web1 dừng. Hai scheduler và hai webserver trở lại trạng thái khỏe.

Phép thử hai task mất 15,03 s khi bình thường, 57,72 s khi ngắt worker1 và 26,52 s khi ngắt Redis. Task đầu được chạy lại ở lần 2 khi mất worker. Khi Redis dừng, lần thử đầu tiên lỗi gửi task kế tiếp. Sau khi bổ sung retry cho task nhận, phép thử lại hoàn tất ở lần gửi thứ 2. Giữ lịch sử lần thử hỏng trong metadata lab.

Sau phục hồi, 34 hợp đồng và 173 phép kiểm tra đều đạt. Đối soát toàn kỳ 2.300.000 giao dịch hoàn tất trong 79,03 s với 36/36 hạng mục đạt. Không phát hiện khóa giao dịch trùng hay thiếu ở ba bảng nguồn.
