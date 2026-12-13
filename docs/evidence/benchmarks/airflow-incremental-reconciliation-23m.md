# Airflow E2E và đối soát gia tăng trên 23.161.000 giao dịch

Lab Docker riêng ngày 13/12/2026. Ngày nghiệp vụ mô phỏng 18/12/2026.
Dùng lại [23 triệu dòng nền và bảy ngày tăng thêm](recovery-week-23m.md).
Airflow xử lý lại lát cắt ngày cuối, kiểm tra lịch sử riêng từ 10/10/2025.
Không tạo lại toàn bộ lịch sử từ cơ sở dữ liệu trống.

## Cơ chế đối soát

- CLI mặc định vẫn đọc toàn bộ phạm vi yêu cầu. DAG đồng bộ PostgreSQL
  truyền `--incremental`. Có thể yêu cầu đọc toàn bộ mirror bằng
  `{"full_reconciliation":true}`. `full_sync` điều khiển bước ghi độc lập.
- Tối ưu tập trung vào `fraud_risk_txn_current` và `aml_monitoring_current`.
  Khi kiểm toàn bảng, chia JDBC theo phạm vi khóa trên ba phân vùng.
  So sánh theo khóa, băm trực tiếp cột cùng kiểu với dấu vị trí null.
  Nếu kiểu khác nhau, dùng JSON giữ null để so sánh như bản trước.
  Tiền trên giao dịch vẫn được so riêng bằng DECIMAL.
- Sau lần xuất bản đầu, có thể cài [nhật ký PostgreSQL](../../../code_etl/serving/reconciliation_journal.sql)
  trên database đích bằng tài khoản sở hữu hai bảng. Chạy trong cửa sổ
  bảo trì vì bước cài lấy khóa bảng. Cài lại sẽ hủy mốc xác nhận cũ.
  Nếu chưa cài, DAG vẫn kiểm toàn bộ hai bảng. Nếu đã cài nhưng thiếu
  trigger, tác vụ báo lỗi. Tài khoản ghi cần quyền đọc, cập nhật nhật ký.
- Trigger theo câu lệnh lưu khóa cũ và mới cùng giao dịch ghi. Khi
  TRUNCATE hoặc vượt 1.024 phần tử, nhật ký buộc quét lại. Các thay đổi
  lớn vẫn có chi phí tạo bảng chuyển tiếp ở PostgreSQL. Chỉ dùng trong
  môi trường kiểm soát được DDL và quyền vô hiệu hóa trigger.
- Lần đầu, đổi ngày, đổi snapshot Gold hoặc Serving, thay đổi cấu trúc,
  mốc cũ quá bảy ngày hoặc yêu cầu quét lịch sử đều dẫn đến quét đầy đủ.
  Mốc gồm ngày, định danh hai snapshot, schema và thông tin bảng đích.
  Khi mốc còn hợp lệ, so ba bên theo các khóa PostgreSQL bị tác động,
  gồm cả khóa đã xóa. Không phát sinh thay đổi thì đọc 0 khóa trên hai
  bảng này. Các kiểm tra khác vẫn chạy như cũ.
- Chỉ cập nhật mốc của từng bảng sau khi bảng đó đạt, snapshot ổn định
  và revision PostgreSQL không đổi. Lỗi bảng khác vẫn chặn cờ thành công
  của DAG. Lượt dùng lại không gia hạn tuổi kiểm tra toàn phần.
  Không có giao dịch nguyên tử liên hệ giữa Iceberg và PostgreSQL.
  Khi khôi phục dữ liệu, thay trigger hoặc ghi ngoài cơ chế theo dõi,
  cài lại nhật ký và chạy quét đầy đủ.
- Grafana hiển thị số khóa thực sự kiểm tra và metric
  `bank_reconciliation_snapshot_reused`. Cần xem hai chỉ số cùng nhau.

## Vận hành

Sau khi tạo các bảng Serving, từ thư mục repo, với kết nối psql được
cấu hình trỏ tới database đích:

```bash
psql -v ON_ERROR_STOP=1 -f code_etl/serving/reconciliation_journal.sql
```

Trong Spark worker, từ /opt/project, với các biến môi trường của Compose:

```bash
job=code_etl/shared/ops/e2e_reconciliation.py
/opt/spark/bin/spark-submit --master 'local[3]' --driver-memory 2400m \
  --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=4 \
  --conf spark.sql.defaultCatalog=spark_catalog \
  --conf spark.sql.shuffle.partitions=96 \
  --conf spark.sql.adaptive.coalescePartitions.enabled=false \
  "$job" --cob_dt 2026-12-18 --incremental
```

Để đo lịch sử, thêm `--from-date 2025-10-10 --baseline 2026-12-11`.
Giữ nguyên [các điều kiện của phép đối soát gốc](reconciliation-23m.md).

## Kết quả

[Chi tiết các lượt chạy](airflow-incremental-reconciliation-23m.json).
Cả 17 DAG trong nhóm `manual__ready18` đạt sau retry và chạy lại
có chọn lọc. Trạng thái cuối gồm 157 task thành công, 4 nhánh audit lỗi
bị bỏ qua. Thời gian từng DAG trong JSON do Airflow ghi nhận sau lần
mở lại gần nhất. Không cộng các thời gian này vì có chạy song song.

| Đối soát lịch sử | Trước (giây) | Sau (giây) |
|---|---:|---:|
| Theo khóa giao dịch | 180,184 | 156,203 |
| Theo nhóm tiền | 38,860 | 38,833 |
| Gold, CDC và SCD2 | 14,598 | 15,078 |
| Serving | 280,936 | 143,053 |
| Trong Spark | 514,583 | 353,170 |
| Từ lúc gọi spark-submit đến lúc thoát | 519 | 357 |

Cả 43 nhóm đạt, bao gồm 23.161.000 giao dịch và 24.313.276 dòng
Serving. Hai bảng Fraud và AML lần lượt mất 58,508 và 67,058 giây.
Thời gian toàn trình giảm 31,2%. Mốc trước là lần đo đã công bố với
cùng số lượng và phạm vi, trước khi sửa ba số dư giả lập. Cùng lệnh
Spark local[3] 2.400 MiB, 96 phân vùng, tắt gộp phân vùng thích ứng cho
lượt lịch sử. Mỗi cấu hình đo một lượt. Tải máy, cache và bố trí file
có thể khác nhau. Thời gian dưới đây chỉ áp dụng khi chạy cùng ngày.

| Trường hợp | Trong Spark (giây) | Task đối soát (giây) | Cả DAG sync (giây) |
|---|---:|---:|---:|
| Lần đầu, kiểm toàn bộ mirror | 263,452 | 268,777 | 441 |
| Chạy lại trước tối ưu phân vùng | 60,345 | 67,432 | 91 |
| Phục hồi một khóa AML | 44,983 | 49,036 | 67 |
| Không đổi sau tối ưu | 45,894 | 49,943 | 67 |

DAG cuối bật gộp phân vùng thích ứng và kiểm ngày trong cùng phép tổng
hợp. Cả hai lần sau tối ưu đều kiểm 36 nhóm, trong đó 23.000 giao dịch
ngày 18/12. Chỉ dùng lại kết quả cho các dòng đã xác nhận của hai bảng
lớn. PostgreSQL không phải đồng bộ lại 21 bảng có cùng snapshot.
Mục tiêu dưới 60 giây áp dụng cho tác vụ đối soát, không bao gồm thời
gian chờ, sync, sensor và audit. Khi sang ngày hoặc dbt xuất snapshot
mới, không giả định chi phí như lần chạy lại.

## Kiểm thử vận hành

Chạy thủ công theo nhóm trên Airflow LocalExecutor, parallelism 3. Đổi
tên container theo lab, dùng Spark local[3] với driver 2.300 MiB cho DAG.
Các task nạp và biến đổi dùng ngày 18/12. Spark Structured Streaming
được gọi trực tiếp với bảy cấu hình và checkpoint có sẵn. Airflow đảm
nhận hợp nhất CDC. Không mô phỏng bảy luồng bằng bảy DAG.

- Image cũ thiếu Paramiko, task SFTP lỗi một lần. Sau khi cài đúng
  requirements, Airflow tự retry thành công. Build lại worker từ
  Dockerfile và kiểm tra import để container tạo mới có đủ thư viện.
- Dừng Debezium trong lab, ghi ba UPDATE giữ nguyên giá trị giao dịch
  rồi khởi động lại. Ba slot của bộ connector đang sử dụng còn WAL.
  Cả ba topic đều tăng một offset trong khoảng 24 giây tính từ lần đo
  lúc Debezium dừng. Bảy luồng xử lý tổng cộng 81.897 sự kiện tồn trong
  32 giây, bao gồm traffic thử cũ. Lần chạy lại mất 13 giây, không đọc
  thêm. Lag là chênh lệch end offset và offset checkpoint đã commit.
- Đối soát cuối ngày sau sửa đạt 4.935 kiểm tra merchant QR/POS,
  1.337 kiểm tra settlement và 7 kiểm tra streaming so với batch.
  dbt build đạt 183/183. Kiểm tra 34 contract gốc gồm Bronze 1,
  Silver 13, Gold 11 và Serving 9. Dùng as_of 18/12 trong bản chạy lab.
- Quarantine lần đầu báo 12.000 giao dịch tương lai do ngày mô phỏng
  sau ngày máy. Bản sao quy tắc trong lab dùng ngày 18/12 và thời điểm
  cuối ngày ICT thay cho đồng hồ thật. Không đổi các ngưỡng trong repo.
  Ba tài khoản CLOSED từng được cộng 1 mỗi ngày trong fixture bảy ngày.
  Đã trả ba số dư về 0 tại nguồn lab, nạp lại Bronze, bắt đủ ba sự kiện
  tài khoản rồi cập nhật CDC Current và SCD2 cùng ngày qua Airflow.
  Chỉ tổng hợp số dư ACTIVE ở Gold. Không sửa ngược các ngày lịch sử.
  Khi sinh dữ liệu tiếp, chỉ cộng số dư trên tài khoản ACTIVE.
- Lần kiểm tra lại hết lỗi chặn. Còn 4.556 tài khoản đóng, 8 chi nhánh
  không hoạt động và 24 trường hợp thiếu quản lý thuộc nhóm cảnh báo.
  Nhật ký quarantine lưu lịch sử các lần thử, kể cả lần lỗi.
- Trong transaction đã rollback, thử đổi khóa, xóa, vượt ngưỡng nhật ký
  và TRUNCATE. Với lỗi ghi thật ở lab, tăng một điểm AML trên một dòng
  trong PostgreSQL. Cả hai snapshot đều không đổi. Job phát hiện lỗi
  payload trên một khóa, trả mã 1 và giữ khóa để kiểm tra lại. Sau khi
  hoàn nguyên, Airflow chạy lại và chỉ xóa danh sách khóa sau khi khớp.
  Prometheus đã chuyển sang firing và tự hết cảnh báo sau phục hồi.
