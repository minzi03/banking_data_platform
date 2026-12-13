# Đối soát từ nguồn đến Serving trên 23 triệu giao dịch

Ngày đo 13/12/2026. Dữ liệu giả lập của [bộ nền 23M](batch-23m-2026-12-12.md)
và [bảy ngày tăng thêm](recovery-week-23m.md) trên lab Docker riêng. Lượt
đối soát đọc dữ liệu đã công bố khi không có tiến trình ghi. Không chạy lại
ETL và không gửi giao dịch thật.

## Phạm vi kiểm soát

- Cửa sổ đầu từ 10/10/2025 đến 11/12/2026 gồm 12 triệu giao dịch tài khoản,
  6 triệu thẻ và 5 triệu online. Cửa sổ sau từ 12 đến 18/12/2026 có thêm
  84.000, 42.000 và 35.000 dòng tương ứng. Ngày chốt là ngày nghiệp vụ
  mô phỏng, theo UTC+7. Kiểm tra uniqueness trong từng cửa sổ.
- Gộp dữ liệu theo khóa nghiệp vụ, đếm số bản ghi từng bên. So số tiền
  DECIMAL(38,2) trực tiếp và checksum xxhash64 trên JSON giữ cả null cho
  các thuộc tính trong [YAML](../../../code_etl/shared/ops/e2e_reconciliation.yml).
  Checksum có xác suất va chạm. Cùng số dòng không đủ để vượt qua đối soát.
  So ngày ICT của sự kiện nguồn với cob_dt Bronze, Silver và ngày quy đổi
  từ epoch microsecond trên CDC online. Không kiểm tra thời điểm tới từng giây.
- Tổng hợp độc lập số dòng và tổng tiền có dấu theo từng loại debit/credit,
  loại giao dịch thẻ, cờ refund và tiền tệ tại PostgreSQL, Bronze và Silver.
  Bộ tài khoản không có currency trên từng giao dịch nên dùng VND theo
  dữ liệu mẫu. Không cộng tiền qua các tầng.
- Đối chiếu CDC Current với batch và nguồn trên 5.035.000 giao dịch online,
  10.000 khách hàng và 30.000 tài khoản. Giao dịch thẻ và tài khoản chưa có
  bảng CDC Current tương ứng. Không so số dòng log append với snapshot.
- Kiểm khóa tham chiếu như khai báo trong YAML. Với customer_sk và
  account_sk nếu có, kiểm cả khóa tự nhiên và thời hạn có hiệu lực tại
  ngày giao dịch, dùng mốc đầu tiên khi giao dịch có trước lần bootstrap
  dimension. Kiểm tra 6 bảng SCD2 về ngày hiệu lực bao gồm cả hai đầu,
  chồng lấn, phiên bản mở và tập khóa đang hoạt động so với Bronze ngày chốt.
  Khóa cũ đã đóng do xóa được phép không có phiên bản hiện tại.
- Tính lại 8 KPI giao dịch tài khoản và thẻ theo khách hàng từ Silver
  cho cả hai mốc. Cửa sổ thực tế của model mang tên 30d gồm D−30 đến D,
  tính cả hai ngày. Dùng trị tuyệt đối cho tiền tài khoản, thẻ chỉ lấy
  SUCCESS và loại REFUND/REVERSAL khi tính tiền. Kiểm Gold ở cả hai
  mốc, dbt current ở mốc cuối. Không tính lại tất cả KPI của mọi mart.
- 18 model dbt lấy trực tiếp lát cắt Gold. Ba bảng thanh toán merchant
  được biến đổi riêng. Đối soát toàn bộ 21 bảng trong
  [serving_sync.yml](../../../code_etl/serving/config/serving_sync.yml)
  theo khóa, số dòng và checksum các cột còn lại, chuẩn hóa kiểu theo
  Iceberg trước khi so với PostgreSQL. Hai model loan không nằm trong
  danh sách mirror. Kiểm tra chéo với 18 lát cắt Gold ở ngày chốt.

## Kiểm thử lỗi

[Chương trình kiểm thử](../../../scripts/benchmark/reconciliation_faults.py)
chỉ thay đổi DataFrame trong bộ nhớ. Dùng tối đa 1.000 giao dịch tài khoản,
20 dòng dimension hoặc 20 dòng KPI ở ngày 18/12. Không ghi lỗi vào nguồn,
Kafka, checkpoint hay bảng nghiệp vụ. Mô phỏng CDC trễ bằng cách giữ lại
một bản ghi rồi so lại tập đầy đủ. Đây là kiểm tra khả năng phát hiện sai
lệch, không phải diễn tập khởi động lại connector.

| Lỗi chủ động | Dấu hiệu phải phát hiện |
|---|---|
| Thiếu một giao dịch | missing_silver |
| Lặp một giao dịch | duplicate_silver |
| Thay một khóa bằng khóa trùng, giữ số dòng | missing_silver và duplicate_silver |
| Cộng 1 và trừ 1 ở hai giao dịch | amount_errors dù tổng không đổi |
| Số tiền null | nulls |
| Đảo thông tin hướng giao dịch | payload |
| Lệch một ngày | payload |
| Sai customer_sk | orphans |
| Lặp phiên bản SCD2 đang mở | overlap và multiple_current |
| CDC thiếu một tài khoản | missing_cdc |
| Sai KPI Gold | amount_errors và payload |
| Sai KPI từ bản đọc PostgreSQL Serving | amount_errors và payload |



## Kết quả đo

[Chi tiết từng kiểm tra](reconciliation-23m.json) chỉ chứa số đếm và thời
gian, đã loại tổng tiền. Cột khóa trong bảng sau là tổng trong từng nhóm.
Khóa kiểm tiền là tổ hợp phân loại, không phải giao dịch. Một giao dịch
có thể xuất hiện ở nhiều bảng, không cộng số khóa giữa các nhóm.

Cả 43 nhóm đạt. Đo từ lúc gọi spark-submit đến khi thoát mất 519 giây,
trong đó các kiểm tra mất 514,583 giây. Các số đếm và tổng tiền chung
với lượt chạy tách bước đều khớp khi chạy lại.

| Nhóm | Kiểm tra | Khóa | Giây |
|---|---:|---:|---:|
| Giao dịch | 6 | 23.161.000 | 180,184 |
| Nhóm tiền | 6 | 16 | 38,860 |
| KPI Gold | 2 | 20.000 | 5,271 |
| SCD2 | 6 | 44.799 | 7,567 |
| CDC khách hàng và tài khoản | 2 | 40.000 | 1,760 |
| Serving | 21 | 24.313.276 | 280,936 |

Riêng đối soát giao dịch đạt khoảng 128.541 khóa/giây, tính mỗi khóa
nguồn một lần. Hai bảng lớn nhất cùng có 12.084.000 dòng mỗi bảng.
`fraud_risk_txn_current` mất 122,418 giây và `aml_monitoring_current`
mất 138,651 giây. Hai kiểm tra này chiếm 50,7% thời gian kiểm tra.
Máy chạy đồng thời một số test hồi quy trong lúc đo.

Chạy Spark local[3] trên Docker, driver 2.400 MiB, 96 phân vùng shuffle.
Thời gian từng nhóm gồm đọc, tính toán và kiểm tra. Các lượt đọc trước
có thể đã làm nóng cache. Đây là chi phí đối soát dữ liệu đã có sẵn.

Kiểm thử lỗi mất 16,428 giây trong Spark. Cả 12 trường hợp bất thường
đều bị phát hiện, 4 trường hợp sạch hoặc đã phục hồi đều đạt.

### Data contract gốc

Đã đối chiếu nội dung 35 tệp định nghĩa (gồm cả tệp khởi tạo) với
`713ba0f`. Dùng ContractEnforcer với as_of bằng ngày nghiệp vụ mô phỏng,
giữ nguyên các ngưỡng. Thời gian cả hai lượt là 93 giây.

| Ngày | Bronze | Silver | Gold | Serving | Lỗi | Cảnh báo |
|---|---:|---:|---:|---:|---:|---:|
| 11/12/2026 | 1 | 13 | 11 | — | 0 | 0 |
| 18/12/2026 | 1 | 13 | 11 | 9 | 0 | 0 |

Serving current chỉ còn trạng thái ngày cuối, nên không dùng bản đó
để xác nhận 9 contract Serving tại ngày 11/12. Số contract khác nhau
là 34. Các lượt kiểm tra này độc lập với job đối soát.
## Vận hành

DAG [ops_serving_sync_dag](../../../airflow/dags/ops/ops_serving_sync_dag.py)
chạy tác vụ đối soát sau khi đồng bộ và nhận cờ CDC thành công mới nhất
của ngày chốt. Lịch mặc định chỉ kiểm giao dịch ngày D cùng trạng thái
current, SCD, KPI và các bảng Serving. Dùng CLI để kiểm lịch sử. Nếu
một kiểm tra lỗi, Spark tiếp tục thu thập các kiểm tra độc lập rồi trả mã
1, chặn cờ hoàn thành. Đây là kiểm tra sau khi ghi, không rollback dữ
liệu PostgreSQL đã công bố. Cờ CDC không đảm bảo lag bằng 0. Nếu nguồn
đang thay đổi, cần ổn định writer và kiểm tra lag trước khi kết luận có
lỗi dữ liệu. Không có transaction phân tán giữa PostgreSQL và Iceberg.

Chạy khi có đủ snapshot tại ngày chốt, CDC đã bắt kịp và PostgreSQL
Serving đã đồng bộ. Từ thư mục /opt/project trong Spark worker có biến
môi trường kết nối, dùng cấu hình lab sau.

```bash
/opt/spark/bin/spark-submit --master 'local[3]' --driver-memory 2400m \
  --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=4 \
  --conf spark.sql.defaultCatalog=spark_catalog \
  --conf spark.sql.shuffle.partitions=96 \
  --conf spark.sql.adaptive.coalescePartitions.enabled=false \
  code_etl/shared/ops/e2e_reconciliation.py \
  --from-date 2025-10-10 --baseline 2026-12-11 --cob_dt 2026-12-18 \
  --output /tmp/reconciliation.json

/opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1450m \
  --conf spark.sql.shuffle.partitions=12 \
  scripts/benchmark/reconciliation_faults.py --cob_dt 2026-12-18
```

Không truyền `--output` để xuất báo cáo nguyên tử tại
`/var/run/iceberg/reconciliation.json` cho freshness-exporter. Báo cáo
cục bộ gồm tổng tiền theo nhóm. Prometheus chỉ đọc trạng thái, thời gian
và số khóa. Build lại exporter và nạp lại cấu hình giám sát sau cập nhật.
Dashboard **Banking • End-to-end reconciliation** có tám ô. Cảnh báo
khi có kiểm tra thất bại hoặc báo cáo không hợp lệ, thiếu hay quá 30 giờ.

Trong lab, một bản sao báo cáo có lỗi đã kích hoạt
`EndToEndReconciliationFailed` trên Prometheus. Cảnh báo tự hết khi
thay bằng bản sạch. Đã kiểm tra nạp DAG và thứ tự phụ thuộc trong
scheduler. Lượt benchmark gọi Spark trực tiếp, chưa chạy toàn bộ DAG.
Với container tạo trước khi thêm volume `iceberg-inventory`, cần tạo
lại Spark worker và exporter theo Compose mới trong cửa sổ bảo trì để
cả hai cùng thấy báo cáo. Không xóa volume.

Khi lỗi, xem stage, name, scope, errors trong báo cáo. Kiểm tra mốc công
bố, partition và watermark trước khi chạy lại phần xử lý bị ảnh hưởng.
Chạy lại đối soát trên cùng ngày, không thay ngưỡng để bỏ qua chênh lệch.
Nếu job chết trước khi xuất báo cáo, kiểm tra trạng thái Airflow và tuổi
báo cáo gần nhất.
