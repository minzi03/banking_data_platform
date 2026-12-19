# Banking Data Platform

[English](README.md) · [Sơ đồ kiến trúc](ARCHITECTURE.md) · [Hướng dẫn demo](DEMO_GUIDE.md) · [Vận hành](RUNBOOK.md) · [Dashboard Superset](docs/SUPERSET.md)

Nền tảng lakehouse mô phỏng dữ liệu của một ngân hàng bán lẻ Việt Nam. Dự án dùng dữ liệu giả lập để triển khai xử lý theo ngày chốt sổ, thu thập thay đổi gần thời gian thực, công bố dữ liệu phân tích và đối soát giữa các đường xử lý.

- **Phân tích khách hàng và rủi ro.** Tổng hợp Customer 360, AUM, hành vi giao dịch, phân khúc RFM, nguy cơ rời bỏ, chỉ báo gian lận và chất lượng danh mục vay.
- **Phân tích merchant QR/POS.** Theo dõi doanh thu, số giao dịch, hoàn tiền, xếp hạng và giờ cao điểm. Đối soát dữ liệu giữa nguồn, batch, CDC và file settlement.
- **Kiểm chứng dữ liệu.** Kiểm tra ngày chốt, khóa và grain của bảng, schema, chất lượng dữ liệu, quyền truy cập và khả năng khôi phục sau khi chạy lại.

## Dashboard Superset

Sáu dashboard sử dụng dữ liệu ngân hàng mô phỏng chốt ngày 13/12/2026. Nhấn vào ảnh để xem kích thước đầy đủ. [Hướng dẫn sử dụng](docs/SUPERSET.md)

| Tổng quan điều hành | Khách hàng 360° |
| :---: | :---: |
| [![Tổng quan điều hành](docs/assets/superset/executive-summary.png)](docs/assets/superset/executive-summary.png) | [![Khách hàng 360°](docs/assets/superset/customer-360.png)](docs/assets/superset/customer-360.png) |

| Danh mục tín dụng | Giao dịch tài khoản |
| :---: | :---: |
| [![Danh mục tín dụng](docs/assets/superset/loan-portfolio.png)](docs/assets/superset/loan-portfolio.png) | [![Giao dịch tài khoản](docs/assets/superset/transaction-analytics.png)](docs/assets/superset/transaction-analytics.png) |

| Giám sát gian lận | Thanh toán QR/POS |
| :---: | :---: |
| [![Giám sát gian lận](docs/assets/superset/fraud-monitoring.png)](docs/assets/superset/fraud-monitoring.png) | [![Thanh toán QR/POS](docs/assets/superset/merchant-payments.png)](docs/assets/superset/merchant-payments.png) |

## Kiến trúc

```mermaid
flowchart LR
    PG["PostgreSQL nghiệp vụ"] -->|Spark JDBC| B["Bronze batch"]
    SFTP["SFTP settlement CSV"] --> B
    B --> S["Silver dimensions và facts"]
    S --> G["Gold lịch sử"]
    G --> DBT["dbt qua Trino"]
    S --> DBT
    DBT --> SERV["Iceberg serving"]
    SERV --> BI["FastAPI, Streamlit, Superset"]
    SERV --> MIRROR["PostgreSQL serving"]
    MIRROR --> GF["Grafana merchant"]
    PG -->|WAL| DEB["Debezium"]
    DEB --> K["Kafka"]
    K --> SP["Spark Structured Streaming"]
    SP --> BC["Bronze CDC"]
    SP --> DLQ["Dead Letter Queue"]
    BC --> CC["Silver CDC Current"]
    PG --> R["Đối soát cuối ngày"]
    B --> R
    S --> R
    CC --> R
```

Airflow điều phối pipeline và chờ cờ hoàn thành theo ngày nghiệp vụ. Spark xử lý dữ liệu trên Iceberg, Iceberg REST Catalog quản lý bảng và MinIO lưu file. Trino truy vấn cùng các bảng Iceberg qua catalog `iceberg`, còn Spark dùng tên `lakehouse`. Docker Compose có các profile cho batch, streaming, ứng dụng, giám sát và quản trị. [Kiến trúc chi tiết](docs/02-architecture/architecture.md) · [Docker Compose](docker/docker-compose.yml)

## Dữ liệu nghiệp vụ

| Phân hệ | Dữ liệu |
| --- | --- |
| Core Banking | Khách hàng, chi nhánh, sản phẩm, tài khoản, tiền gửi, khoản vay, kỳ trả nợ và giao dịch tài khoản |
| Card và CRM | Thẻ, giao dịch thẻ và lịch sử tương tác khách hàng |
| Digital Banking | Giao dịch online, thiết bị, vị trí, yêu cầu hỗ trợ, merchant, cửa hàng và mã ngành hàng MCC |
| Settlement | File CSV từ SFTP phục vụ đối soát tiền và số lượt giao dịch theo merchant, ngày quyết toán và tiền tệ |

Generator hỗ trợ `--as-of` để neo trục thời gian và `--scale` để thay đổi quy mô. Các bảng giao dịch lớn được sinh và ghi theo khối. [Generator](data_generator/generate_all.py) · [Cấu hình dữ liệu mẫu](data_generator/config/seed_config.yaml) · [Từ điển dữ liệu](docs/03-data/DATA_DICTIONARY.md)

## Đường batch

1. **Bronze** đọc PostgreSQL qua JDBC và đọc file settlement qua SFTP. YAML định nghĩa nguồn, SQL, bảng đích và cách nạp. Các bảng tham chiếu thường được chụp theo ngày. Ba bảng giao dịch tài khoản, thẻ và online nạp tăng dần theo ngày nghiệp vụ của giao dịch.
2. **Silver** chuẩn hóa dữ liệu thành dimension và fact. SCD1 cập nhật thuộc tính theo khóa nghiệp vụ. SCD2 mở phiên bản mới khi thuộc tính được theo dõi thay đổi, đồng thời đóng phiên bản trước bằng `effective_to`. Các fact có grain rõ ràng, chẳng hạn một giao dịch online hoặc một kỳ trả nợ.
3. **Gold** xây mart lịch sử theo `cob_dt`. Job kiểm tra snapshot nguồn được khai báo, kết quả rỗng ở model có yêu cầu và tương thích schema trước khi ghi. Customer 360 tổng hợp các bảng con về grain khách hàng trước khi join để tránh nhân số dòng hoặc số tiền.
4. **Serving** lấy lát cắt theo ngày được chỉ định. DAG hằng ngày chạy dbt qua Trino và ghi cờ hoàn thành sau khi build thành công. Một số model merchant đọc trực tiếp từ Silver. [Job đồng bộ](code_etl/serving/sync_postgres.py) dùng COPY và MERGE trên PostgreSQL 15 trở lên. Khi còn snapshot Iceberg trước của cùng ngày, job chỉ chuyển dòng thêm, sửa, xóa. Xem [cách chạy và benchmark](docs/evidence/benchmarks/serving-incremental-23m.md) và [kiểm thử phục hồi trong bảy ngày nghiệp vụ](docs/evidence/benchmarks/recovery-week-23m.md).

### Ngày nghiệp vụ

Timestamp được lưu theo UTC. Ngày nghiệp vụ tính theo `Asia/Ho_Chi_Minh`. Ví dụ, giao dịch lúc 01:30 ngày 2 tại Việt Nam được lưu là 18:30 UTC ngày 1 và thuộc partition giao dịch ngày 2. Đối với bảng snapshot, `cob_dt` biểu thị ngày chốt dữ liệu. Đối với ba bảng giao dịch incremental, `cob_dt` là ngày nghiệp vụ của từng giao dịch. Lần nạp đầu dùng `backfill_from` để mở rộng khoảng lịch sử.

Airflow lấy ngày ICT từ `data_interval_start`. Lượt chạy thủ công có thể truyền `cob_dt` trong cấu hình trigger. Dùng cùng ngày cho seed, batch và dbt giúp các chỉ số theo cửa sổ 30 hoặc 90 ngày đọc đúng dữ liệu. [Quy ước ngày trong Airflow](airflow/plugins/cob_dt.py) · [ADR về incremental](docs/02-architecture/adr/0018-incremental-transaction-facts.md)

### Mart và bảng phục vụ

| Nhóm | Bảng hoặc mô hình tiêu biểu | Câu hỏi nghiệp vụ |
| --- | --- | --- |
| Khách hàng | `mart_customer_360_current`, các bảng tổng hợp số dư, giao dịch, thẻ, vay và sản phẩm | Khách đang dùng sản phẩm gì, có bao nhiêu tài sản và hoạt động qua kênh nào? |
| Marketing | `rfm_segment_current`, `churn_prediction_current`, `campaign_target_current` | Khách thuộc phân khúc nào và nên nhận chiến dịch nào? |
| Rủi ro | `fraud_risk_txn_current`, `aml_monitoring_current`, các model delinquency, roll rate và vintage | Giao dịch nào cần xem xét, danh mục vay quá hạn đang biến động ra sao? |
| Merchant | `merchant_360_current`, `merchant_daily_summary_current`, `merchant_ranking_current` | Merchant có doanh thu bao nhiêu, đứng ở vị trí nào trong nhóm ngành hàng, giao dịch tập trung vào lúc nào? |

Mart churn dùng quy tắc theo thời gian kể từ giao dịch cuối. Các script trong `ml/` cung cấp luồng thử nghiệm riêng cho churn, credit scoring và drift. [Mô hình dbt](dbt/README.md) · [Tài liệu đầu ra](docs/03-data/data-output-documentation.md) · [FastAPI](api/README.md)

## Bảo trì Iceberg và truy vấn Trino

Airflow kiểm kê bốn tầng, gộp file cùng phân vùng và viết lại manifest lúc 03:00 Chủ nhật. [Kết quả trên 23 triệu giao dịch và hướng dẫn vận hành](docs/evidence/benchmarks/iceberg-trino-23m.md) mô tả cấu hình đọc Trino, đối soát và điều kiện dọn snapshot.

## Đường CDC và đối soát

[Benchmark chuyển ngày PostgreSQL Serving](docs/evidence/benchmarks/serving-rollover-2300k.md) so sánh hai cách đồng bộ Fraud và AML trên cùng bảy snapshot.

[Bộ sinh dữ liệu hằng ngày](docs/DAILY_DEMO.md) bổ sung 23.000 giao dịch và 100 sự kiện QR mỗi ngày và gửi file đối soát SFTP mô phỏng, có kiểm tra khi chạy lại. Xem [lịch vận hành, cảnh báo và autovacuum](docs/DAILY_OPERATIONS.md).

[Sao lưu và phục hồi Docker](docs/DISASTER_RECOVERY.md) hướng dẫn kiểm tra checksum, diễn tập phục hồi cô lập và đo RPO/RTO.

[PostgreSQL HA và chuyển đổi CDC](docs/POSTGRES_HA.md) hướng dẫn dựng standby đồng bộ, phục hồi theo thời điểm và kiểm tra dữ liệu sau khi chuyển primary.

[Diễn tập mất broker Kafka](docs/KAFKA_HA.md) mô tả cụm ba broker, bầu leader, đo lag và đối chiếu bảy luồng CDC đến Iceberg.

[MinIO phân tán và phục hồi Iceberg](docs/MINIO_HA.md) hướng dẫn thử mất node lưu trữ, kiểm tra quorum, phục hồi dữ liệu và rollback snapshot.

[Diễn tập sự cố đồng thời](docs/CHAOS_DRILL.md) đo thời gian khôi phục CDC và dự phòng khi mất cùng lúc PostgreSQL primary, một broker Kafka và một node MinIO.

[Phân quyền báo cáo](docs/GOVERNED_REPORTING.md) mô tả quyền chi nhánh và rủi ro, giới hạn cột, nhật ký truy cập và benchmark PostgreSQL/Trino.

[TLS và mã hóa bản xuất](docs/ENCRYPTION_COMPLIANCE.md) mô tả luân chuyển chứng chỉ, thu thập audit, thời hạn lưu trữ và benchmark 2,3 triệu giao dịch.

[Kiểm thử Airflow HA](docs/AIRFLOW_HA.md) đo chuyển giao lập lịch, phục hồi worker, gián đoạn Redis và định tuyến webserver trên bản sao cô lập.

[Benchmark Spark ETL](docs/ETL_PERFORMANCE.md) so sánh hai lượt Airflow trên 2,3 triệu giao dịch và kiểm thử tải Silver, Gold trên bộ dữ liệu bảy ngày.

[Benchmark Bronze và Serving trên Airflow](docs/AIRFLOW_IO.md) đo nạp JDBC theo nhóm, đồng bộ PostgreSQL, phục hồi sau khi ghi một phần và nạp lại lịch sử.

[Benchmark RAM của Spark worker](docs/SPARK_MEMORY.md) so sánh cấu hình mặc định và cấu hình tiết kiệm RAM khi chạy lại một ngày và nạp lại 435 ngày.

[Vận hành CDC trên Docker chính](docs/CDC_RUNTIME.md) hướng dẫn chuyển volume, phục hồi bảy luồng từ checkpoint và kiểm tra lịch Airflow.

Sau khi đồng bộ sang PostgreSQL, Airflow kiểm tra cờ CDC và chạy [đối soát xuyên suốt từ nguồn đến Serving](docs/evidence/benchmarks/reconciliation-23m.md). Sai lệch sẽ chặn cờ hoàn thành. Báo cáo mô tả kiểm tra trên 23 triệu giao dịch, các tình huống lỗi và cách chạy lại.

[Airflow E2E, đối soát gia tăng và phục hồi trên 23 triệu giao dịch](docs/evidence/benchmarks/airflow-incremental-reconciliation-23m.md).

[Benchmark 7 luồng và hướng dẫn khôi phục checkpoint](docs/evidence/benchmarks/cdc-runtime.md) · Đã đo 2 giờ 47 phút, dừng trước mốc 24 giờ.

DAG chính có 7 luồng và 3 bảng current. Cấu hình E2E riêng nâng tổng số lên 8 và 4. Online và QR dùng watermark 10 phút và SHA-256 của payload để loại bản phát lại giống hệt, giữ các thay đổi khác nhau cùng mã giao dịch. Khi nâng cấp, khóa cũ còn trong checkpoint có thể khiến một bản phát lại lọt qua.

Debezium đọc WAL của PostgreSQL, đưa sự kiện vào Kafka và để Spark xử lý theo micro-batch. Bronze CDC giữ lịch sử dạng append-only. Bản ghi lỗi được đưa sang DLQ. Checkpoint giữ tiến độ đọc Kafka. DAG consolidation chạy mỗi 10 phút, cập nhật `dim_customer_current`, `dim_account_current` và `fact_online_transaction_current`.

Engine consolidation lưu snapshot Iceberg cuối đã xử lý và chỉ tiến watermark sau khi ghi đích thành công. Trong mỗi lượt, job chọn sự kiện mới nhất theo khóa trước khi `MERGE` vào bảng current. Event contract có topic registry, JSON Schema, kiểm tra tương thích và ledger cho luồng governed event. [Thiết kế CDC](docs/02-architecture/cdc-pipeline.md) · [Engine consolidation](code_etl/cdc/consolidation/cdc_consolidation.py) · [Event contract](docs/03-data/event-contract-rollout.md)

| Đối soát | Các phía được so sánh | Chỉ số |
| --- | --- | --- |
| EOD merchant QR/POS | PostgreSQL nguồn, Silver batch, Silver CDC Current | Số giao dịch thành công, tổng tiền và số hoàn tiền theo merchant, kênh và tiền tệ |
| Settlement | Giao dịch thành công và dữ liệu settlement đã quyết toán | Tổng tiền, số giao dịch, khóa trùng hoặc thiếu theo merchant, ngày quyết toán và tiền tệ |

Đối soát EOD chạy trong DAG riêng lúc 22:00. DAG dbt chờ Gold, còn DAG đồng bộ PostgreSQL chờ dbt. Bằng chứng đối soát merchant dùng fixture Docker cô lập. Fixture settlement seed dữ liệu quyết toán trực tiếp vào PostgreSQL. [Bằng chứng EOD](docs/evidence/td22-merchant-eod-three-way.md) · [Bằng chứng settlement](docs/evidence/td22-merchant-settlement-reconciliation.md)

## Chạy thử trên máy local

Cần Docker và Compose v2, Git, GNU Make, Bash và Python 3.10 trở lên. Dùng Git Bash hoặc WSL trên Windows. Bắt đầu với profile batch khi cần Spark, Airflow, Trino và dbt.

```bash
git clone https://github.com/minzi03/banking_data_platform.git
cd banking_data_platform
cp docker/.env.example docker/.env
# Điền các giá trị CHANGE_ME trong docker/.env trước khi khởi động.
make up-batch
make status
```

Nếu môi trường thiếu lệnh `python3`, chạy `make PYTHON="py -3" up-batch` khi đã cài Python Launcher. Phần cấu hình quyền Docker socket cho Airflow có trong [Runbook](RUNBOOK.md).

Khi PostgreSQL, Airflow và các job khởi tạo đã sẵn sàng, tạo dữ liệu mẫu rồi nạp Bronze, Silver và Gold theo thứ tự. Dừng nếu một bước lỗi. Sau đó, dùng dbt để tạo bảng serving cho cùng ngày. [Makefile](Makefile) · [Cấu hình dbt](dbt/profiles.yml)

```bash
COB=2026-09-29
make seed AS_OF="$COB"
make bronze-bootstrap COB_DT="$COB"
make silver-bootstrap COB_DT="$COB"
make gold-bootstrap COB_DT="$COB"
make validate-pipeline COB_DT="$COB"
docker exec banking-dbt dbt deps
docker exec banking-dbt dbt build --target docker --select serving --vars "{\"cob_dt\": \"$COB\"}"
make trino
```

Trong Trino, kiểm tra grain Customer 360 và ngày dữ liệu đang được phục vụ.

```sql
SELECT
    cob_dt,
    count(*) AS row_count,
    count(DISTINCT customer_id) AS customer_count
FROM iceberg.serving.mart_customer_360_current
GROUP BY cob_dt
ORDER BY cob_dt DESC;
```

Sau khi nạp thành công, truy vấn kỳ vọng một ngày dữ liệu và hai phép đếm bằng nhau. Để demo chuỗi DAG, publish qua dbt, kiểm tra chuyển phiên bản SCD2 hoặc chạy CDC, làm theo [Demo Guide](DEMO_GUIDE.md). Dùng `make up` khi muốn dựng đầy đủ các profile.

## Quản trị, kiểm thử và vận hành

- **Chất lượng dữ liệu.** Data contract mô tả schema, chủ sở hữu, SLA và quy tắc chất lượng. Các job kiểm tra null, khóa trùng, khoảng giá trị, khóa tham chiếu, schema drift và freshness. Bản ghi vi phạm có thể được đưa vào quarantine. [Data contracts](docs/03-data/DATA_CONTRACTS.md) · [Data Quality](docs/05-quality/DATA_QUALITY.md)
- **Truy cập và theo dõi.** Trino có xác thực qua HTTPS, chính sách sinh từ RBAC và che cột PII. OpenMetadata phục vụ catalog và lineage. Prometheus, Grafana và freshness exporter theo dõi trạng thái hệ thống và độ mới của dữ liệu. [Ma trận RBAC](docs/06-security-compliance/RBAC_MATRIX.md) · [Thiết kế giám sát](docs/02-architecture/observability-design.md)
- **Kiểm thử.** CI kiểm tra mã nguồn, YAML, hợp đồng và bất biến dữ liệu. Gate tích hợp dựng topology Docker với Trino/Iceberg để kiểm trên đầu ra pipeline. Evidence manifest ghi ngày đo, nguồn đo và phạm vi xác minh. [CI](.github/workflows/ci.yml) · [Chiến lược test](docs/05-quality/TESTING_STRATEGY.md) · [Evidence manifest](docs/evidence/metrics-manifest.yaml)
- **Xử lý sự cố.** Cờ ETL phục vụ điều phối. `pipeline_run_log` ghi vòng đời thực thi. `reconciliation_log` ghi kết quả đối soát nghiệp vụ. Runbook có lệnh đọc báo cáo, kiểm tra freshness, backfill, replay CDC và rollback snapshot Iceberg. [Runbook](RUNBOOK.md) · [Incident Runbook](docs/04-operations/INCIDENT_RUNBOOK.md)

```bash
python -m pytest -m "not integration"
python scripts/verify_readme_metrics.py
```

Lệnh kiểm chứng README đối chiếu các chỉ số trong bản tiếng Anh với manifest. Để chạy 34 test Trino trên stack chính đã có dữ liệu Bronze, Silver và Gold, dùng môi trường Python đã cài `trino` và chứng chỉ trong `docker/secrets/trino`. Các test đọc bằng tài khoản `manifest_collector`. Chạy trong PowerShell tại thư mục gốc dự án.

```powershell
$env:BANKING_TEST_STACK = "full"
python -m pytest tests/integration -m integration -q
Remove-Item Env:BANKING_TEST_STACK
```

Mặc định bộ test dùng container `ci-trino` của CI. Nhóm Spark chạy riêng trên Linux với PySpark 3.5.3, Java 17 và dữ liệu kiểm thử cục bộ.

```bash
python -m pytest tests/bronze tests/cdc tests/silver tests/gold -m integration -q
```

## Phạm vi hiện tại

- Dữ liệu là dữ liệu mô phỏng và stack hướng đến phát triển local. Nhịp micro-batch, cron consolidation và lịch đồng bộ PostgreSQL quyết định độ trễ từng tầng.
- CDC hỗ trợ replay theo checkpoint và watermark. Bảng current-state xóa dòng khi nhận delete, nên sự kiện cũ đến muộn có thể tạo lại khóa đã xóa. Phạm vi bảo đảm replay được mô tả trong [ADR về thứ tự CDC](docs/02-architecture/adr/0010-cdc-event-ordering.md).
- Giao dịch có `merchant_id`. KPI theo cửa hàng cần thêm liên kết giao dịch với `store_id`. Bằng chứng settlement hiện tập trung vào số lượt và tổng tiền ở grain tổng hợp.
- [Manifest](docs/evidence/metrics-manifest.yaml) ngày 23/11/2026 tại `3d4313f` ghi nhận **23.000 giao dịch phân biệt** cho `cob_dt=2026-10-16`, gồm 12.000 tài khoản, 6.000 thẻ và 5.000 online. Trino thấy 23 bảng serving. Hai bảng CDC current của khách hàng và tài khoản đều có 0 dòng. Trạng thái `warning` do số liệu README lệch tại thời điểm đo.

## Cấu trúc repo

| Đường dẫn | Vai trò |
| --- | --- |
| [`data_generator/`](data_generator) | Sinh và nạp dữ liệu mô phỏng |
| [`code_etl/`](code_etl) | Job Bronze, Silver, Gold, CDC, serving và vận hành dữ liệu |
| [`airflow/`](airflow) | DAG, sensor, cờ ETL và quy ước ngày chốt |
| [`dbt/`](dbt) | Model serving, test, exposure và định nghĩa metric |
| [`governance/`](governance), [`schemas/`](schemas) | Hợp đồng dữ liệu, RBAC, lineage, schema drift và event contract |
| [`docker/`](docker) | Compose, Dockerfile, DDL, cấu hình Spark, Trino và monitoring |
| [`api/`](api), [`streamlit/`](streamlit), [`ml/`](ml) | API, ứng dụng phân tích và thử nghiệm mô hình |
| [`scripts/`](scripts), [`tests/`](tests) | Công cụ vận hành, verifier và kiểm thử |
| [`docs/`](docs/INDEX.md) | Kiến trúc, từ điển dữ liệu, quy trình vận hành và bằng chứng chạy |

Đóng góp theo [CONTRIBUTING.md](CONTRIBUTING.md). Dự án dùng [giấy phép MIT](LICENSE).
