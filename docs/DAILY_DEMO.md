# Sinh dữ liệu hằng ngày trên Docker

DAG `daily_demo_source` chỉ dùng cho dữ liệu giả lập. DAG chạy lúc 00:30 giờ Việt Nam và sinh giao dịch cho ngày vừa kết thúc. Ba DAG Bronze JDBC chạy lúc 02:00. Bộ sinh dùng ngày nghiệp vụ ICT và ghi thời gian giao dịch theo UTC.

## Bật sau khi nạp nền

Kiểm tra cả ba nguồn có cùng ngày cuối. Ví dụ, với snapshot đến 13/12/2026, đặt ngày đầu là 14/12/2026. Lần chạy theo lịch đầu tiên xử lý ngày này lúc 00:30 ngày 15/12. Cần PostgreSQL, Kafka, topic `qr.payment.events`, các connector và worker có thư viện kafka-python. Xem [cách chạy CDC](CDC_RUNTIME.md).

```powershell
docker exec banking-airflow-scheduler airflow variables set banking_demo_first_day 2026-12-14
docker exec banking-airflow-scheduler airflow dags unpause daily_demo_source
```

Mặc định DAG tạm dừng. Nếu chưa đặt biến hoặc ngày yêu cầu sớm hơn mốc đã chọn, task sẽ bỏ qua. Để ngừng sinh dữ liệu, chạy `docker exec banking-airflow-scheduler airflow dags pause daily_demo_source`.

## Chạy lại một ngày

Trong Airflow, trigger DAG với cấu hình `{"cob_dt":"2026-12-14"}`. Nếu lỡ nhiều ngày, chạy từng ngày theo thứ tự, hoàn tất cả pipeline trước khi sinh ngày tiếp theo vì nguồn dimension lưu trạng thái hiện hành. DAG không tự chạy bù. Có thể dùng CLI trong scheduler để chạy một ngày với quy mô tùy chọn.

```powershell
docker exec -w /opt/project banking-airflow-scheduler python -m data_generator.daily --day 2026-12-14 --rows 23000 --qr-worker banking-spark-worker-1
```

CLI ghi trực tiếp vào DB được cấu hình và không đọc biến Airflow. Bỏ `--qr-worker` nếu chỉ cần PostgreSQL. Gọi lại cùng ngày, cùng số dòng và thêm cờ để gửi QR còn thiếu.

- Mặc định sinh 12.000 giao dịch tài khoản, 6.000 giao dịch thẻ và 5.000 giao dịch online. CLI nhận 10.000–30.000 dòng. Mẫu sao chép từ nguồn, cấp ID mới và thay mốc thời gian. Số dư mô phỏng không phải sổ cái kế toán.
- Mỗi ngày cập nhật 10 khách hàng, 10 tài khoản, 10 thẻ tín dụng và 10 khoản vay. Một dòng online tạm có ID âm được tạo rồi xóa để kiểm tra CDC. Sự kiện cuối ngày có giờ giao dịch sớm hơn các sự kiện trước trong cùng lô.
- PostgreSQL khóa các bảng giao dịch trong lúc cấp ID. Ba nguồn, cập nhật dimension và dấu ngày được commit cùng nhau. Nếu dữ liệu của ngày đã có nhưng thiếu dấu hoặc bị đứt ngày, bộ sinh từ chối ghi. Khi thay toàn bộ nguồn phải thay cả bảng `opslakehouse.demo_day` theo đúng snapshot.
- 100 sự kiện QR riêng mỗi ngày có khóa, thời gian, payload cố định khi chạy lại. Kafka xác nhận trước khi ghi `qr_sent`. Lỗi giữa hai bước có thể làm phát lại sự kiện. Downstream sử dụng dedup có watermark. Tránh chạy lại các ngày đã nằm ngoài cửa sổ khử trùng lặp khi chưa kiểm tra offset.
- Lịch Bronze độc lập với DAG sinh dữ liệu. Khi bộ sinh lỗi, xử lý lỗi và chạy lại trước Bronze hoặc chạy bù downstream. Dữ liệu settlement SFTP cần được cung cấp riêng.

## Kiểm tra

```sql
SELECT cob_dt, transactions, qr_sent
FROM opslakehouse.demo_day
ORDER BY cob_dt DESC LIMIT 7;

SELECT cob_dt, check_status, count(DISTINCT dataset_id) AS contracts, count(*) AS checks
FROM opslakehouse.contract_validation_log
GROUP BY cob_dt, check_status
ORDER BY cob_dt DESC LIMIT 14;
```

Đối chiếu ngày trong PostgreSQL với các partition Bronze và Silver, kết quả đối soát và độ trễ của cả bảy topic. `qr_sent` chỉ xác nhận phía producer.

[Xem benchmark 7 ngày trên nền 2,3 triệu giao dịch](evidence/benchmarks/daily-week-2300k.md).
