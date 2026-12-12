# Kiểm tra hai ngày nghiệp vụ trên Docker và Airflow

Ngày chạy 12/12/2026. Bản thử tách từ `d67d5e9` và cập nhật các bản sửa trong
commit này. Đây là dữ liệu tổng hợp, không thay thế manifest hay benchmark quy mô đầy đủ.

## Điều kiện chạy

- Compose project riêng `bankp0`, volume riêng, DAG kích hoạt thủ công với
  `dag_run.conf.cob_dt`. Giới hạn một core mỗi ứng dụng Spark và tăng giới hạn
  tác vụ đồng thời cho Silver và Gold lên ba trong bản thử. Cài Paramiko trên
  worker dùng lại từ image cũ. Trino HTTPS ở cổng 18453 của máy chủ.
- Sinh dữ liệu với `generate_all.py --scale 0.01 --as-of 2026-12-10`.
  Chạy Bronze với `backfill_from=2025-10-01`, sau đó Silver, Gold, dbt và
  đồng bộ PostgreSQL. Dùng `append_day.py --day 2026-12-11`, đổi email
  khách hàng số 1 và chạy tiếp ngày 11/12. File SFTP tổng hợp từ chính nhóm
  giao dịch QR/POS dùng để đối soát, không phải sao kê độc lập từ ngân hàng.
- Ba connector Debezium. Chạy riêng ba ứng dụng Spark Structured Streaming
  cho khách hàng, tài khoản và giao dịch online. Không kiểm thử toàn bộ
  các luồng CDC hay toàn bộ DAG vận hành định kỳ.
- Bản thử đặt `customer_360_min_customers: 100` trong vars của dbt. Mức
  mặc định 1.000 đã chặn mẫu 100 khách hàng đúng như dự kiến. Kiểm tra
  số khách hàng giữa Gold và Serving vẫn áp dụng.

## Kết quả

| Chỉ số | 10/12 | 11/12 |
| --- | ---: | ---: |
| Khách hàng trong Customer 360 từng ngày | 100 | 100 |
| Giao dịch tài khoản Silver lũy kế | 12.000 | 12.031 |
| Giao dịch thẻ Silver lũy kế | 6.000 | 6.018 |
| Giao dịch online Silver lũy kế | 5.000 | 5.013 |
| Nhóm đối soát SFTP | 7 | 4 |
| Kiểm tra EOD đạt, chênh lệch bằng 0 | 35/35 | 23/23 |
| dbt build, gồm model và test | 183/183 | 183/183 |
| Bảng đồng bộ PostgreSQL | 21/21 | 21/21 |

- CDC nhận INSERT và UPDATE cùng mã thử, giá trị hiện hành đổi từ 1.000
  sang 2.000. Sau khi dừng stream, xóa bản ghi thử ở nguồn rồi khởi động lại
  từ checkpoint, cả hai bản ghi thử đều biến mất khỏi Silver Current.
  Một lần retry JDBC đọc trúng dòng thử trước khi xóa. Đã nạp lại partition
  18/04/2026 và chạy lại fact online từ ngày đó để loại dòng thử khỏi batch.
  Đây là bước sửa dữ liệu thủ công trong lab.
- Một thay đổi tài khoản sau restart tạo một dòng enrichment có thông tin
  chi nhánh. Khách hàng số 1 có hai phiên bản SCD2, chỉ phiên bản từ
  11/12 còn hiệu lực. Test Trino so Gold ngày mới nhất với Silver cùng ngày.
- Ngày 11/12, 25.632 tổ hợp khóa nghiệp vụ và ngày của 21 bảng PostgreSQL
  khớp Iceberg. Bảng doanh thu theo phút chuyển từ 8 xuống 4 dòng.
  So checksum toàn bộ dòng JSONB theo thứ tự hash từng bảng trước và sau
  lần chạy lại `p0_2026-12-11_1797061918`, cả 21 bảng không đổi.
  Bảng tạm PostgreSQL xác nhận lỗi khóa trùng rollback cả thao tác loại khóa cũ.
- DAG dbt Data Quality đạt 160 kiểm tra ở bước generic và 5 ở bước singular.
  API trả HTTP 200 cho health và bốn endpoint của khách hàng số 1 trên cả hai ngày.

## Hợp đồng dữ liệu và giới hạn

Lượt `p0_2026-12-11_1797061573` dùng ngưỡng gốc, đạt 141/169 kiểm tra.
Cả 28 lỗi đều ở `row_count`. Trong bản thử riêng, đặt mỗi `min_row_count`
bằng `max(1, ceil(min_row_count / 100))`, giữ nguyên các quy tắc khác.
Lượt `p0_2026-12-11_1797061887` đạt 169/169 kiểm tra trên 33 hợp đồng
(13 Silver, 11 Gold, 9 Serving). Không sửa ngưỡng trong kho mã nguồn.
Chưa xác nhận ngưỡng gốc trên bộ dữ liệu đầy đủ.

## Hồi quy

- 2.488 test ngoài integration đạt, một test dành cho manifest chưa sinh được bỏ qua.
- 131 test Spark và 34 test Trino đạt. Trino dùng kết nối xác thực tới lab.
- Ruff và Docker Compose config đạt.
