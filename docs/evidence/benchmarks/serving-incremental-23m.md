# PostgreSQL Serving trên 23 triệu giao dịch

## Đọc kết quả

Dữ liệu tổng hợp của [lượt batch](batch-23m-2026-12-12.md) có 12 triệu
giao dịch tài khoản, 6 triệu thẻ và 5 triệu online. Mỗi nhóm nhân 10 từ
bộ gốc bằng cách đổi mã giao dịch. Phạm vi lịch sử là 10/10/2025 đến
11/12/2026, ngày chốt 11/12/2026. Tầng Serving có 24.139.041 dòng trên
21 bảng PostgreSQL. Fraud và AML mỗi bảng có 12 triệu dòng cho cùng tập
giao dịch tài khoản.

| Kịch bản | Thời gian | Kết quả |
| --- | ---: | --- |
| Nạp mới theo cách cũ | 1.293 s | JDBC batch rồi upsert, gồm cả index phụ trùng khóa chính |
| Nạp mới bằng COPY | 162 s | 21 bảng mới, 24.139.041 dòng, tạo PK sau khi nạp |
| Chạy lại cùng snapshot | 12 s | Hai luồng, bỏ qua cả 21 bảng, không COPY |
| Ép đối soát đầy đủ với `--full --workers 2` | 148 s | COPY toàn bộ vào bảng tạm, không có thay đổi ở đích |

Tính từ khi chạy spark-submit đến khi kết thúc, gồm cả khởi động Spark.
Nạp mới đạt khoảng 149.006 dòng/giây và giảm 87,5% thời gian so với lượt
cũ. Cả ba kịch bản mới đều dưới 5 phút trong môi trường thử nghiệm.
Thời gian là số đo từng lượt, không phải trung bình. Nạp mới dùng một
luồng đồng bộ, Spark local[6] với driver 5 GiB. Lượt replay một luồng
ban đầu mất 26 giây. Đo lại replay và đối soát với hai luồng sau E2E,
trong đó đối soát dùng bản sao PostgreSQL ở schema riêng. Tải nền khác
nhau giữa các lượt nên không thể quy toàn bộ chênh lệch cho số luồng.

Trước khi lọc thay đổi, một lượt đối soát mất 467 giây khi có tải khác.
Trong một lượt chuyển đổi, hai lệnh MERGE trên bảng lớn chạy quá lâu.
Sau khoảng 977 giây đã hủy hai lệnh trong môi trường thử nghiệm. Hai
transaction rollback, 19 bảng đã commit được bỏ qua khi chạy lại.
Bản sửa dùng FULL JOIN để lấy riêng các dòng khác biệt trước MERGE.
Lượt thử lại hai bảng mất 209 giây. Lượt 148 giây trong bảng trên chạy
lại đủ 21 bảng trên dữ liệu đã đồng nhất.

Đã so số dòng và min/max ngày chốt của từng bảng với Iceberg.
Kiểm tra thêm tổng tiền, tổng mã, min/max mã trên Fraud và AML.

## Đo delta có thay đổi thật

Để kiểm soát chính xác số thay đổi, tạo một bảng thử Iceberg gồm ba cột
`id, amount, cob_dt` với 23 triệu dòng lấy từ ba fact Silver. Cộng lần lượt
0, 12 triệu và 18 triệu vào mã để không trùng giữa các nguồn. Đặt cùng ngày
chốt, chia 16 bucket theo mã. Đây là phép thử riêng, không phải thời gian
cập nhật toàn bộ các mart.

1. Nạp mới trong 51,05 giây.
2. Tăng amount thêm 1 cho mã 1–10.000, xóa mã 10.001–20.000 và thêm
   10.000 mã từ 23.000.001 với amount bằng 1.
3. Đồng bộ trong 23,89 giây. COPY và MERGE đúng 30.000 dòng, tương đương
   0,13% kích thước bảng. Không có thay đổi tiếp theo, chạy lại mất 0,144 giây.

Đồng hồ tính trong ứng dụng Spark đã khởi động, không tính lúc tạo dữ liệu
thử. Spark và PostgreSQL đều trả về 23.000.000 dòng, tổng mã 264.729.911.500.000,
tổng tiền 177.847.590.541.962,37. PostgreSQL xác nhận đủ 10.000 dòng sửa đúng,
10.000 mã mới và không còn mã đã xóa. Trên bảng thử khóa ghép, kiểm tra cả
giá trị null, chuỗi rỗng, Unicode, xuống dòng, dấu ngoặc kép và timestamp
microsecond. Khóa trùng và snapshot rỗng làm giao dịch thất bại, giữ nguyên
dữ liệu cùng mốc cũ. Chạy trên local và Spark Standalone với MinIO.

## Cách vận hành

Yêu cầu PostgreSQL 15+, pgJDBC, Spark 3.5 với Iceberg và Trino hỗ trợ
`CREATE OR REPLACE TABLE`. Đã kiểm tra Trino 443. dbt dùng
`on_table_exists: replace` cho nhóm serving để giữ lịch sử snapshot.
Chạy sau khi dbt build và test thành công.

```bash
# Trong worker tại /opt/project
/opt/spark/bin/spark-submit --master 'local[6]' --driver-memory 5g \
  code_etl/serving/sync_postgres.py --cob_dt 2026-12-11 --workers 2
```

- Mặc định một bảng mỗi lần, DAG dùng hai. Giới hạn bằng `--workers 1`
  khi thiếu RAM hoặc I/O. Dùng `--only mart_customer_360_current` để giới
  hạn bảng. DAG `ops_serving_sync_dag` nhận `{"cob_dt":"2026-12-11","full_sync":true}`
  để ép đối soát như `--full`.
- Mỗi transaction lấy advisory lock theo bảng đích, đọc mã snapshot hiện
  tại và ghim lượt đọc vào mã đó. `serving._sync_state` lưu mốc cùng
  transaction với bảng. Nếu lỗi, có thể retry. Các bảng đã commit vẫn có
  hiệu lực. Không có transaction chung cho toàn bộ 21 bảng.
- Dùng cùng snapshot, ngày, schema, khóa và bảng đích thì bỏ qua. Cần
  `--full` nếu sửa dữ liệu thủ công ngoài job. Cùng ngày nhưng snapshot
  mới, Spark so hai phiên bản bằng full outer join trên khóa và so sánh
  null-safe. Chỉ các dòng thay đổi đi qua COPY. Spark vẫn có thể quét cả
  hai phiên bản. Đổi ngày, hết lịch sử hoặc không có mốc thì đối soát đầy
  đủ. Job chỉ dành cho bảng current do pipeline quản lý.
- Nạp mới bằng COPY trong transaction rồi tạo khóa chính. Với bảng đã có,
  dùng bảng tạm theo kết nối và MERGE. Bản ghi vắng mặt được xóa. Nguồn
  thiếu hoặc rỗng làm task lỗi. Khi schema đích thay đổi cần migration
  tương ứng trước khi chạy.
- File CSV trung gian nằm dưới `/tmp/_serving_transfer` khi chạy local,
  hoặc prefix `_serving_transfer` trong warehouse dùng chung khi chạy
  cluster. Mỗi lần ghi dùng thư mục riêng, dọn ở finally. Hạn chế quyền
  đọc như dữ liệu nguồn và kiểm tra file còn sót nếu JVM bị dừng cưỡng bức.

## Airflow E2E

Ngày 12/12/2026, từ 22:43:21 đến 23:41:27 (UTC+7), 17/17 DAG
thành công trong 58 phút 06 giây tính cả thời gian chờ giữa các nhóm.
Airflow ghi nhận 155 task thành công, 4 task `audit_pipeline_failed` được
bỏ qua đúng điều kiện. Riêng `ops_serving_sync_dag` mất 189 giây gồm cả
sensor và audit.

- Chạy bằng scheduler và LocalExecutor trong Compose riêng, kích hoạt
  thủ công theo nhóm với run ID `manual__stress23`. Dùng `cob_dt=2026-12-11`
  và `backfill_from=2025-10-10` cho ba DAG Bronze JDBC và Silver.
  Đổi tên container theo stack thử nghiệm, dùng Spark `local[3]`,
  driver 2300 MiB và giới hạn parallelism Airflow ở 3.
- Bronze Core Banking, Card/CRM, Digital Banking và SFTP → hợp nhất CDC
  → Silver (23 task) → Gold (24 task) → dbt và PostgreSQL Serving.
  Chạy cả lineage, schema drift, quarantine, che PII, kiểm tra chất lượng,
  hợp đồng dữ liệu và đối soát cuối ngày. dbt build đạt 183/183
  (23 model và 160 test).
- Log theo ngày chốt có 173 kiểm tra đạt trên 34 dataset theo hợp đồng
  gốc, 88 kiểm tra chất lượng đạt trên 29 bảng và 1.289 kết quả đối soát
  đạt, sai lệch lớn nhất bằng 0.
- Sau khi dbt tạo snapshot mới, cả 21 bảng chạy chế độ delta, tổng
  24.139.041 dòng. Không có thay đổi nội dung, số dòng COPY và MERGE
  đều bằng 0. Đối chiếu lại số dòng, ngày và các tổng như trên đều khớp.
- Phạm vi là chuỗi batch hằng ngày. Bước hợp nhất CDC dùng sự kiện
  có sẵn, không đo lại tốc độ streaming liên tục. Không chạy các DAG
  bảo trì định kỳ hoặc huấn luyện ML.
