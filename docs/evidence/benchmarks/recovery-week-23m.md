# Kiểm thử phục hồi và bảy ngày nghiệp vụ trên nền 23 triệu giao dịch

## Môi trường và cách đo

Chạy trên Docker Desktop với 16 CPU logic, 23,5 GiB RAM, stack `bankstress`
riêng. Dữ liệu tổng hợp lấy từ [lượt 23M](batch-23m-2026-12-12.md), ngày
chốt ban đầu 11/12/2026. Các mốc 12–18/12/2026 là ngày nghiệp vụ mô phỏng.
Đây là bảy lượt batch nối tiếp, không phải bảy ngày chạy liên tục.

- Mỗi ngày sao chép thêm 12.000 giao dịch tài khoản, 6.000 thẻ, 5.000
  online từ các dải khóa kế tiếp của bộ nền, cấp khóa mới, đổi ngày giao
  dịch và thời gian tạo, cập nhật. Đổi phân khúc 10 khách hàng, cộng 1 vào
  số dư 10 tài khoản. Tạo CSV settlement theo merchant, tiền tệ và ngày ICT.
- Giữ lại khóa cuối mỗi nguồn của ngày 1 và ghi khi Debezium dừng trước
  ngày 2. Nạp lại cửa sổ 12–13/12 của ba fact ở Bronze và Silver. Tạo
  lại file settlement 12/12 vì một giao dịch là POS thành công, chạy lại
  SFTP và đối soát Merchant ngày đó. Không dựng lại các mart đã xuất của
  ngày 1. Các mart ngày 2 trở đi đọc lịch sử đã sửa.
- Ngày 1 chạy bốn DAG Bronze qua Airflow LocalExecutor và thử lỗi.
  Các ngày sau chạy CLI với Spark local, cùng các job của dự án. Silver
  và Gold dùng `--in-process`, local[6], driver 5 GiB. dbt chạy trên Trino.
  Kiểm thử này không chạy lại cả 17 DAG Airflow mỗi ngày. Xem thêm
  [lượt Airflow đầy đủ](serving-incremental-23m.md).
- Chạy bảy truy vấn CDC đồng thời bằng `--available-now` với checkpoint
  riêng từng topic. Năm topic có dữ liệu mới. Card và QR không phát sinh
  sự kiện mới. Đo lag bằng `scripts/measure_cdc_lag.py` sau commit.
  Đối soát CDC current cho khách hàng, tài khoản và online qua ba job
  consolidation. Lag 0 tự nó không chứng minh Debezium đã đọc hết WAL.
- Ngày 2 ban đầu có 10 lỗi Gold do Spark đã lấy ngày UTC vào đầu ngày
  ICT. Sau sửa, CLI dùng ngày thực tại Việt Nam. Từ ngày 3, gọi
  `contract_validation.main(argv, as_of=ngay_mo_phong)` trong lab để
  truyền đồng hồ thử nghiệm. Không sửa YAML hoặc ngưỡng. Kiểm tra âm
  bằng Spark với mốc 13/12 cho kết quả 13/12 PASS và 14/12 FAIL.

## Kết quả sau xử lý lỗi

| Ngày (12/2026) | JDBC | SFTP | CDC | Hợp nhất | Silver | Gold | dbt | PG | Dòng PG | Đối soát |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 12 | 460 | 30 | 19 | 57 | 50 | 440 | 61,99 | 934 | 24.168.281 | 6.377 |
| 13 | 27 | 14 | 17 | 71 | 62 | 387 | 55,22 | 255 | 24.193.529 | 6.532 |
| 14 | 31 | 17 | 19 | 64 | 53 | — | 104,48 | 355 | 24.217.406 | 6.334 |
| 15 | 114 | 40 | 17 | 46 | 88 | 511 | 57,40 | 259 | 24.241.515 | 6.521 |
| 16 | 28 | 15 | 18 | 62 | 51 | 357 | 57,38 | 257 | 24.265.435 | 6.494 |
| 17 | 32 | 18 | 18 | 61 | 50 | 381 | 53,60 | 239 | 24.289.414 | 6.336 |
| 18 | 31 | 16 | 18 | 65 | 53 | — | 59,94 | 291 | 24.313.276 | 6.279 |

Thời gian tính bằng giây, từ lúc khởi chạy đến khi kết thúc ứng dụng.
dbt dùng thời gian do dbt báo. Các cột có chạy song song nên không cộng
để tính thời gian đầu cuối. Bảng dùng lần chạy thành công sau cùng của
từng bước. Ngày 12 cột JDBC là thời gian DAG dài nhất gồm retry. SFTP là
lần thử gián đoạn MinIO riêng. Gold ngày 14 và 18 đều hoàn tất 19/19 nhưng máy bị
gián đoạn, loại thời gian này khỏi thống kê. Hai sự cố khi chạy:

- Ngày 15, Spark đọc đến cuối Kafka trước khi Debezium bắt kịp. Lượt đầu
  mất 25 giây CDC và 73 giây hợp nhất, đối soát phát hiện 3.250 lỗi.
  Chạy lại sau khi nhận thêm 23.020 sự kiện rồi đối soát lại đạt 6.521/6.521.
  Từ ngày 16, kiểm end offset trước và lag sau mỗi lượt.
- Ngày 17, Trino bị OOM kill (137) trong lúc build dbt. Khởi động lại
  Trino và hạ từ 4 xuống 2 luồng dbt trên Docker. Build lại đạt 183/183.
  Profile production giữ nguyên. Chưa có phép đo dài hạn về bộ nhớ.

PG là thời gian chuyển ngày trên bảng current. Ngày đầu COPY không
sắp khóa. Từ ngày 2, sắp theo khóa trước khi ghi bảng từ một triệu dòng
và đọc các file theo thứ tự. Trung vị sáu ngày sau là 258 giây.
Mục tiêu dưới 300 giây đạt 5/7 lượt. Không thể tách riêng tác động của
sắp xếp, WAL và tải nền từ các phép đo này.

### Toàn vẹn dữ liệu

| Nhóm | Dòng và khóa riêng biệt | Tổng tiền |
| --- | ---: | ---: |
| Tài khoản | 12.084.000 | 151.643.698.582.121,90 |
| Thẻ | 6.042.000 | 7.095.136.800.131,00 |
| Online | 5.035.000 | 20.486.077.520.808,78 |

- Chốt 23.161.000 giao dịch. Số dòng, số tiền khác null, tổng tiền và
  khoảng khóa Bronze/Silver khớp nguồn. Mỗi bảng có số khóa phân biệt
  bằng số dòng. Đối chiếu FULL JOIN theo khóa giữa Bronze CDC và fact
  Silver cho riêng 161.000 giao dịch mới, không có khóa thiếu, trùng
  hay khác tiền. Online current cũng khớp toàn bộ 5.035.000 dòng theo
  các chỉ tiêu trên.
- 10.000 khách hàng và 30.000 tài khoản hiện hành khớp CDC về phân
  khúc và số dư, không có khoảng hở hoặc chồng lấn giữa các phiên bản
  SCD2. Mỗi khóa được thay đổi có 8 phiên bản gồm cả ngày nền. Kiểm
  ngày hiệu lực của khóa thay thế trên từng nhóm giao dịch mới.
- Mỗi ngày đạt 173 kiểm tra trên 34 hợp đồng, 88 kiểm tra chất lượng
  và 183 bước dbt (23 model và 160 test). Tổng 44.873 kết quả đối soát
  cuối ngày với độ lệch lớn nhất bằng 0. So sánh số dòng và ngày chốt
  của 21 bảng PostgreSQL với Iceberg, cộng thêm tổng tiền, tổng mã và
  khoảng mã cho Fraud và AML. Đây là các kiểm tra theo chỉ tiêu, không
  so từng cột của mọi dòng Serving. Chạy lại bảy luồng CDC mất 28 giây, không ghi thêm sự kiện. Chạy lại PostgreSQL cùng snapshot mất 12 giây, bỏ qua 21 bảng.

## Lỗi và phục hồi

| Thử nghiệm | Quan sát và kết quả |
| --- | --- |
| Restart Spark Worker giữa lần chạy Bronze | 3 task ghi nhận lỗi, retry thành công lần 2. Các task có đủ log dùng cấu hình cũ mất 319 giây tính từ lỗi đến thành công. |
| Restart Airflow Scheduler | LocalExecutor gián đoạn 2 task, scheduler tiếp tục DAG sau khởi động lại. Cả hai task đạt ở lần 2. |
| Restart PostgreSQL trong lab | Một task JDBC tự retry. Cần khởi động lại Iceberg REST vì kết nối catalog cũ lỗi. |
| Thử lại với cấu hình mới | Giảm chờ retry Bronze từ 5 phút xuống 45 giây, dùng exponential backoff giới hạn 3 phút. Ngắt Spark driver của task SFTP, task đạt ở lần 2 sau 107 giây. Đây là thử nghiệm SFTP, chưa đo lại cả ba sự cố với cấu hình mới. |
| Dừng MinIO 20 giây | Job SFTP ghi Iceberg thành công trong 30 giây, không cần chạy lại ứng dụng. |
| Kafka ngừng khi nguồn commit | Sau restart, 6.518 bản ghi thẻ cho 5.999 khóa, trong đó 519 lần phát lại chỉ khác `__ts_ms`. Bảng thử replay trước sửa nhận cả 6.518 dòng. Khi chạy lại trên đích chính của lab sau sửa chỉ ghi 5.999. |
| Dừng Debezium rồi ghi dữ liệu muộn | Sau khoảng 265 giây tính từ lúc dừng, Kafka có đủ ba sự kiện mới. Batch kế tiếp nhận 12.001, 6.001, 5.001 sự kiện giao dịch, cả bảy lag về 0. |
| Cắt kết nối PostgreSQL trong COPY | Ngắt riêng backend giữ advisory lock trên bản thử Fraud 12 triệu dòng. Job lỗi sau 51 giây, giữ nguyên snapshot, số dòng, tổng mã và tổng tiền. Ép đối soát lại trong 166 giây, kết quả khớp. |
| Hết hạn snapshot | Xóa snapshot cũ trên bảng thử bốn dòng. Job tự đối soát đầy đủ, sửa đúng ba thay đổi và bỏ qua lần chạy lại. |
| Sự kiện lỗi trên Kafka | Topic thử riêng, 1 dòng hợp lệ vào bảng sandbox, 5 dòng vào DLQ gồm 1 lỗi parse, 2 lỗi operation, 1 timestamp sai và 1 khóa không hợp lệ. |

### Giới hạn phục hồi

Ba slot cũ đã mất WAL trước thử nghiệm. Kafka báo lag 0 trong khi
`pg_replication_slots.wal_status` là `lost`. Không thể đọc lại WAL đã mất.
Tạm dừng connector cũ, tạo ba connector và slot riêng. Vì biết chính xác
tập thay đổi trong lab, phát lại trạng thái của các khóa đã đổi khi tạo
ngày 1 bằng UPDATE, gồm 22.997 giao dịch và 20 dòng dimension. Cách này
không phục hồi được lịch sử trung gian hay các DELETE chưa được lưu.
Khi không biết đầy đủ chênh lệch cần đối chiếu nguồn và snapshot lại.

Bộ checkpoint gốc thiếu tệp changelog RocksDB. Sau khi kiểm tra offset
đã commit và các bảng đích, dùng thư mục checkpoint mới, truyền offset
theo từng partition vào `starting_offsets`, giữ nguyên checkpoint cũ.
Việc này không phục hồi state chống trùng cũ. Dấu vân tay mới loại thời
gian xử lý khi có thời gian nguồn hợp lệ, giữ nội dung và thao tác.
Hai sự kiện giống hệt cùng thời điểm nguồn có thể bị gộp nếu không có
định danh riêng. Ghi append vào Bronze vẫn có thể trùng nếu tiến trình
chết sau ghi nhưng trước commit checkpoint.

## Vận hành lại trong môi trường thử

1. Xác nhận trạng thái các slot, dung lượng trống và khoảng WAL giữ lại
   trước khi ghi nhiều. Lab tăng `max_replication_slots` từ 4 lên 8 để
   giữ các slot cũ, tăng trần WAL từ 4 lên 16 rồi 32 GiB khi đo ngày đầu.
   Từ cuối lượt đó dùng `max_wal_size=8GB`, `checkpoint_timeout=15min`
   và `wal_compression=lz4`. Không thay cấu hình mặc định của dự án.
2. Trước khi tạo dữ liệu, ghi tổng end offset của từng topic. Cộng số
   sự kiện dự kiến để đặt mốc tối thiểu. Lệnh dưới minh họa mốc tài
   khoản ngày 5, gồm offset ban đầu 12.000.009 và 60.000 sự kiện mới.
   Lặp tham số cho từng topic có thay đổi. Chạy trong worker tại
   `/opt/project`, có truy cập Kafka và MinIO.

```bash
python3 scripts/measure_cdc_lag.py \
  --min-end postgresql.banking.core_banking.txn_account=12060009 --timeout 600
```

3. Chạy `cdc_streaming.py` với `--available-now` và bảy tham số `--config`
   như [bài đo CDC](cdc-23m-2026-12-12/README.md). Không truyền
   `--trigger` cùng lúc. Chạy lại lệnh đo với cùng các mốc và thêm
   `--require-drained`. Đây là phép kiểm tổng offset trên tập partition
   cố định. Vẫn cần kiểm khóa và tiền vì replay có thể tăng offset.
4. Với Bronze JDBC và Silver, truyền `--cob_dt D --backfill_from D` cho
   `bootstrap/initial_load.py`. Dùng ngày bắt đầu sớm hơn để sửa sự kiện
   muộn. Bỏ tham số này vẫn nạp toàn bộ lịch sử. Silver chọn phiên bản
   dimension hiệu lực tại ngày của giao dịch, dùng ngày đầu có lịch sử
   nếu giao dịch có trước lúc khởi tạo dimension.
5. Sau consolidation, Gold và dbt, đối soát theo ngày bằng
   `eod_reconciliation.py --cob_dt D --merchant-eod --merchant-settlement`.
   Chạy thêm không có hai cờ để đối soát dimension và số dư khi nguồn
   còn ở cùng ngày. Phép kiểm bổ sung này chạy các ngày 2–7. Kiểm tra
   quality và contract trong từng lượt.
6. Trong cửa sổ bảo trì riêng, chạy `sync_postgres.py --cob_dt D --workers 2 --reload-day`.
   Chỉ đổi sang TRUNCATE và COPY khi có mốc cũ hơn, cùng bảng và cấu hình.
   Dữ liệu và checkpoint commit theo từng bảng. TRUNCATE giữ khóa độc
   quyền trong lúc nạp, có thể chặn truy vấn đọc và không an toàn với
   snapshot MVCC cũ. Không dùng cho bảng có người đọc liên tục.
   Airflow và CLI mặc định vẫn đối soát khi đổi ngày. Cùng ngày vẫn
   so snapshot hoặc bỏ qua theo [cơ chế incremental](serving-incremental-23m.md).
