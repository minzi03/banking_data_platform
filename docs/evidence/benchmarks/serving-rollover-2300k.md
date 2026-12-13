# PostgreSQL Serving khi chuyển ngày nghiệp vụ

## Cách chọn đường ghi

Hai mirror `fraud_risk_txn_current` và `aml_monitoring_current` có `replace_day: true` trong [serving_sync.yml](../../../code_etl/serving/config/serving_sync.yml). Mỗi giao dịch trong lát mới đều có `cob_dt` mới. Với cách cũ, PostgreSQL phải so sánh toàn bảng rồi cập nhật gần như mọi dòng. Khi có mốc ngày cũ hơn, cùng OID bảng và cùng chữ ký nguồn, kiểu và khóa, worker mới bỏ qua hai bảng tạm, FULL JOIN và MERGE cho hai mirror này.

1. Lấy advisory lock theo tên bảng, cố định snapshot Iceberg, lọc đúng ngày và từ chối lát rỗng. Spark chuẩn bị CSV trước khi khóa bảng. Từ một triệu dòng trở lên, sắp theo khóa chính.
2. Lấy khóa `SHARE ROW EXCLUSIVE` với thời gian chờ khóa 5 giây, kiểm tra lại khóa ngoại tham chiếu đến bảng. Nếu có, hủy giao dịch trước khi xóa để tránh tác động dây chuyền. Dùng `--full` để quay về đối soát bằng MERGE khi phù hợp.
3. Chạy DELETE và COPY trực tiếp trong một giao dịch. So số dòng COPY và số dòng đích với nguồn, rồi commit cùng `_sync_state`. OID, khóa, grant và trigger giữ nguyên. Một lỗi chỉ rollback bảng đang ghi. Lượt chạy lại bỏ qua các bảng đã commit thành công.

### Điều kiện vận hành

- Chỉ dùng cho bảng mirror do pipeline sở hữu toàn bộ. Trigger nhận DELETE và INSERT thay vì UPDATE. Không bật cho bảng có ghi ngoài, quan hệ phụ thuộc, chính sách lọc theo dòng hoặc trigger có tác dụng nghiệp vụ. Nhật ký đối soát của hai bảng sẽ yêu cầu kiểm tra lại sau khi đổi ngày.
- SELECT thông thường có thể đọc bản đã commit trong khi ghi. DELETE tạo phiên bản dòng cũ, cần đủ dung lượng cho WAL, index và autovacuum. Theo dõi `pg_stat_user_tables.n_dead_tup` và dung lượng từng bảng, đặc biệt nếu có giao dịch đọc dài.
- Cùng ngày và cùng snapshot thì bỏ qua. Cùng ngày và còn snapshot cũ thì tính delta theo khóa. Mất snapshot cũ, chạy lùi ngày hoặc thiếu mốc phù hợp thì đối soát đầy đủ. 19 bảng còn lại giữ cơ chế cũ.
- Airflow dùng cấu hình mặc định. Để tắt đường ghi mới, bỏ `replace_day` hoặc đặt thành `false`. Có thể dùng `full_sync: true` trong cấu hình DAG cho một lượt. Cờ CLI `--reload-day` vẫn dành riêng cho cửa sổ bảo trì có thể chặn người đọc, sử dụng TRUNCATE khi đủ điều kiện.

## Thiết kế phép đo

Dùng lại stack Docker riêng và lịch sử Gold của [bảy ngày tăng dần](daily-week-2300k.md). Nền 13/12/2026 có 2.300.000 giao dịch. Từ 14 đến 20/12, mỗi ngày tăng 23.000 giao dịch, trong đó thêm 12.000 giao dịch tài khoản xuất hiện trong mỗi bảng Fraud và AML.

- Mỗi ngày chạy `dbt build --target docker --select serving` với ngày tương ứng đúng một lần. Phiên bản trước và sau đọc cùng snapshot Iceberg. Hai schema PostgreSQL riêng bắt đầu từ cùng ngày nền và giữ mốc qua các ngày. Cả hai cài trigger nhật ký đối soát sau lượt nạp nền.
- Dùng Spark local[4], driver 2.350 MiB, 12 shuffle partitions và `--workers 2`. Chạy tuần tự hai phiên bản và đảo thứ tự theo ngày. Thời gian tính từ lúc gọi spark-submit đến lúc tiến trình kết thúc cho toàn bộ 21 bảng. Không tính dbt hay SQL kiểm chứng. Lượt khởi tạo ngày nền không tính vào tốc độ chuyển ngày.
- So từng bảng bằng FULL JOIN trên đầy đủ khóa chính và so từng cột bằng IS DISTINCT FROM, kể cả giá trị NULL. Kiểm tra số dòng thực, ngày, ID snapshot, chữ ký và OID của từng bảng so với mốc tương ứng. Chỉ chuyển ngày sau khi cả 21 bảng khớp.

## Kết quả

| Ngày | Giao dịch nguồn | Dòng Serving | Trước (s) | Sau (s) | Giảm thời gian |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2026-12-14 | 2.323.000 | 2.568.994 | 74 | 59 | 20,3% |
| 2026-12-15 | 2.346.000 | 2.593.938 | 77 | 42 | 45,5% |
| 2026-12-16 | 2.369.000 | 2.617.871 | 61 | 46 | 24,6% |
| 2026-12-17 | 2.392.000 | 2.642.003 | 66 | 60 | 9,1% |
| 2026-12-18 | 2.415.000 | 2.665.885 | 72 | 41 | 43,1% |
| 2026-12-19 | 2.438.000 | 2.689.974 | 62 | 37 | 40,3% |
| 2026-12-20 | 2.461.000 | 2.713.931 | 110 | 42 | 61,8% |

Tổng bảy lượt giảm từ 522 xuống 327 giây, tiết kiệm 195 giây (37,4%). Trung vị giảm từ 72 xuống 42 giây. Đây là kết quả cục bộ cho một tuần mô phỏng. Mỗi ngày có một cặp đo, thời gian có thể thay đổi theo cache, I/O và autovacuum.

Cả hai phiên bản đều chuyển cùng số dòng qua COPY. Phần tiết kiệm đến từ xử lý tại PostgreSQL. Lượt thử này phát lại từ Gold đã lưu và chỉ đo downstream. Không dựng lại bảy ngày CDC hay chạy lại toàn bộ lịch Airflow.

[Xem số liệu từng lượt](serving-rollover-2300k.json).

## Kiểm thử lỗi và đọc đồng thời

Trên một bảng thử riêng trong cùng stack, dùng Spark và pgJDBC để chuyển hai dòng ngày 13/12 (khóa 1 và 2) sang hai dòng ngày 14/12 (khóa 1 và 3).

| Thử nghiệm | Kết quả |
| --- | --- |
| Ràng buộc CHECK từ chối khóa 3 trong COPY | Giao dịch rollback, hai dòng cũ và mốc 13/12 còn nguyên |
| Tạo bảng con với ON DELETE CASCADE | Từ chối thay dữ liệu trước DELETE, dòng con còn nguyên |
| Dùng trigger dừng writer sau DELETE, trước COPY | SELECT trên kết nối khác đọc đủ dữ liệu ngày 13/12 |
| Commit writer trong khi giữ snapshot REPEATABLE READ | Reader cũ vẫn thấy khóa 1 và 2, reader mới thấy khóa 1 và 3 |
| Chạy lại snapshot 20/12 trên toàn bộ 21 bảng | 10 giây, 21 bảng bỏ qua, không ghi lại bảng nào |

Cả tám lần dựng dbt, gồm ngày nền và bảy ngày tiếp theo, đều đạt 183/183 bước. Đối chiếu hai phiên bản khớp 21/21 bảng cho ngày nền và 147/147 lượt bảng trong tuần.
