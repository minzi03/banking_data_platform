# Phân quyền báo cáo theo chi nhánh và rủi ro

Phase 5.1 áp dụng cho hai bảng Serving của Docker chính. [Danh mục cột và quyền](../governance/rbac.py) phân loại 39 cột Customer 360 và 20 cột Fraud Risk. Các định danh, tài khoản đối ứng và nội dung giao dịch thuộc nhóm restricted. Tuổi, ngày liên quan đến khách hàng và số dư sau giao dịch thuộc nhóm confidential. Các trường còn lại thuộc nhóm internal. Không có dữ liệu công khai trong hai bảng.

| Vai trò | Phạm vi | Quyền |
| --- | --- | --- |
| branch_br030 | BR030 | Customer 360 |
| branch_br090 | BR090 | Customer 360 |
| risk_review | Mức rủi ro từ 2 | Fraud Risk |
| governance_auditor | PostgreSQL | Nhật ký và số lượng, tổng tiền theo nguồn |

- [PostgreSQL](../docker/init_postgres/25_governed_reporting.sql) dùng nhóm NOLOGIN, cấp quyền thực thi hàm có danh sách cột cố định và điều kiện dòng theo vai trò. RLS gốc trên governed.access_event giới hạn người đọc theo phiên và vai trò. Hàm truy vấn ghi nhật ký nên cần giao dịch cho phép ghi. Hàm tham chiếu Serving khi chạy để theo kịp việc đổi schema ngày nghiệp vụ.
- [Trino](../scripts/generate_trino_access_control.py) cấp SELECT đúng một bảng cho mỗi tài khoản báo cáo, lọc dòng và từ chối hai nhóm cột restricted, confidential. Tài khoản dùng HTTPS và mật khẩu riêng. Phải phân loại cột mới trước khi thay đổi bảng. Trino 443 liệt kê cột bị chặn, cột mới chưa phân loại có thể đọc được cho tới khi cập nhật luật. Lệnh kiểm tra dừng khi phát hiện thay đổi danh mục.
- [Superset](../docker/superset/import_dashboards.py) dùng tài khoản Trino dịch vụ hiện hữu. Gán Gamma cùng đúng một vai trò báo cáo cho người dùng chuyên biệt. Bộ lọc Regular áp dụng trên dataset ảo, loại định danh và chỉ công bố nhóm tuổi, tháng đăng ký thay cho giá trị gốc. Không cấp thêm quyền SQL Lab, sửa dataset, quyền database hoặc vai trò rộng cho người dùng này. Việc kiểm tra chạy query builder với các vai trò thực trong Flask và kết nối Trino, không tạo tài khoản đăng nhập. Nếu thêm mức rủi ro ngoài 0–3, cập nhật biểu thức risk_band và bộ lọc cùng lúc.
- Các quyền cũ của ETL, quản trị và tài khoản dịch vụ vẫn giữ nguyên. Người đã có quyền rộng cần tài khoản báo cáo riêng. Không tự động gán quyền cho người dùng hiện hữu.

## Triển khai trên Docker chính

Dùng Python của dự án tại thư mục gốc, sau khi Serving, Trino và sáu dashboard đã sẵn sàng. Các bước dưới dùng dữ liệu ngày 13/12/2026. Đảm bảo không chạy song song với chuyển ngày. Đối với lần cài mới, PostgreSQL nạp SQL từ init và Superset provision quyền khi import dashboard.

```powershell
py -3 scripts/bootstrap_trino_auth.py
py -3 scripts/generate_trino_access_control.py --check
py -3 scripts/generate_rbac_matrix.py --check
# Trino tải lại luật theo chu kỳ 60 giây
py -3 -m scripts.governed_reporting apply
py -3 -m scripts.governed_reporting run
docker restart docker-cdc-exporter-1
```

Lệnh apply áp dụng lại DDL và đồng bộ ba vai trò Superset do dự án quản lý. Lệnh run chạy Spark với bốn tầng và kiểm tra kết quả gốc 34 hợp đồng, 173 phép kiểm tra. Lệnh verify chỉ đọc kết quả hợp đồng đã lưu và chạy lại các kiểm tra quyền, đối chiếu và benchmark. Nếu cần thu hồi quyền, gỡ vai trò Superset và membership PostgreSQL, vô hiệu hóa tài khoản Trino tương ứng ở nguồn cấu hình và cập nhật luật cùng thông tin xác thực. Đừng xóa bảng nhật ký.

```sql
SET ROLE branch_br030;
SELECT primary_branch_code, count(*) FROM governed.customer_metrics() GROUP BY 1;
RESET ROLE;
SET ROLE governance_auditor;
SELECT * FROM governed.source_totals();
SELECT engine, outcome, count(*) FROM governed.access_event GROUP BY 1, 2;
RESET ROLE;
```

## Nhật ký và giám sát

Lệnh `py -3 -m scripts.governed_reporting audit` thu thập metadata từ system.runtime.queries còn lưu và tối đa 1.000 sự kiện Superset gần nhất thuộc các action được chọn. Lệnh verify và run cũng thực hiện thu thập. ID ngoài dùng chống ghi trùng. Trino phân biệt FINISHED và FAILED, FAILED có thể do lỗi thực thi. Superset dùng ID người dùng và tên action. Không sao chép câu SQL hoặc nội dung request. Thời điểm observed_at là thời điểm thu thập. PostgreSQL ghi log máy chủ và thêm bản ghi cùng giao dịch khi gọi hàm thành công.

Đây là thu thập theo đợt, có thể thiếu sự kiện giữa hai lần chạy. Bản ghi PostgreSQL có thể rollback theo giao dịch. Nhật ký chưa bao phủ toàn bộ DDL, thay đổi quyền hoặc truy cập ngoài phạm vi này. [Grafana](http://localhost:3000/d/banking-governance) hiển thị báo cáo gần nhất từ docker/.runtime/dr/docker-governance.json. Luôn xem trạng thái và thời gian kiểm tra trước khi đọc các chỉ số.

## Số đo ngày 14/12/2026

Sau một lượt làm nóng, lấy trung vị năm lượt. PostgreSQL đo bằng psql timing trong container, Trino đo từ created đến end trên coordinator. So sánh trong từng engine. Kết quả một lần chạy chịu ảnh hưởng cache và tải Docker.

| Phép đo | Gốc | Qua chính sách |
| --- | ---: | ---: |
| PostgreSQL tổng theo ba nguồn | 220,762 ms | 209,175 ms |
| PostgreSQL Fraud Risk | 63,102 ms | 66,686 ms |
| Trino Fraud Risk | 62 ms | 60 ms |

Trino Silver đối chiếu ba nguồn trong 638 ms. Số lượng và tổng tiền theo nguồn khớp PostgreSQL trong mọi lượt trên 1.200.000 giao dịch tài khoản, 600.000 thẻ và 500.000 trực tuyến. Fraud Risk dùng riêng 1.200.000 giao dịch tài khoản, trả 21.478 dòng sau lọc. Số khách hàng BR030 và BR090 lần lượt là 1.037 và 315. Kiểm tra độc lập 13 truy vấn phải bị từ chối trên PostgreSQL và Trino, cùng kiểm tra quyền dataset chéo trên Superset.
