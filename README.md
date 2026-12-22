# TMDB ELT Warehouse

Dự án xây dựng kho dữ liệu phim, chương trình truyền hình, thể loại và diễn viên từ **The Movie Database (TMDB)**. Airflow điều phối việc lấy dữ liệu bằng Python, lưu bản gốc dưới dạng Parquet trên MinIO, nạp vào PostgreSQL và chạy dbt để tạo **7 bảng báo cáo**.

Từ kho này, bạn có thể xem điểm đánh giá của một phim thay đổi qua từng ngày thu thập, so sánh doanh thu với ngân sách, hoặc tìm những diễn viên thường xuất hiện trong các phim được đánh giá cao.

[Kiến trúc](#kien-truc) · [Chạy thử](#chay-thu) · [Chế độ lấy dữ liệu](#che-do) · [Truy vấn báo cáo](#bao-cao) · [Vận hành](#van-hanh) · [Xử lý lỗi](TONG_HOP_LOI.md)

<a id="kien-truc"></a>

## Dữ liệu đi qua những đâu?

```mermaid
flowchart TD
    A["Airflow · tmdb_elt_pipeline"]
    A -->|source=api| B["Python lấy dữ liệu từ TMDB"]
    A -->|source=parquet| R["Quét các đợt đã chốt trên MinIO"]
    B --> C["MinIO · Parquet và _SUCCESS"]
    C --> D["Python kiểm tra và nạp bằng COPY"]
    R --> D
    subgraph PG["PostgreSQL · kho dữ liệu"]
        E["Bronze · JSONB"] -->|dbt| F["Silver · chuẩn hóa và khử trùng"]
        F --> G["Gold Core · mô hình sao"]
        G --> H["Gold Analytics · 7 bảng báo cáo"]
        M["Metadata · tiến độ và lịch sử nạp"]
    end
    D --> E
    B -.-> M
    D -.-> M
    H --> I["SQL và công cụ BI"]
```

Dự án dùng quy trình **ELT**. Python lấy dữ liệu và nạp các bản ghi gốc vào kho. Sau đó dbt chạy SQL ngay trong PostgreSQL để chuẩn hóa dữ liệu và tính các chỉ số phân tích. Nếu cần nạp lại một đợt đã chốt, Airflow có thể đọc trực tiếp từ MinIO và bỏ qua bước gọi TMDB.

| Tầng | Nơi lưu | Công việc chính |
|---|---|---|
| Raw | Bucket `tmdb-raw` trên MinIO | Chia dữ liệu thành các file Parquet nén Snappy, đọc lại để kiểm tra và ghi manifest `_SUCCESS` khi chốt đợt. |
| Bronze | `bronze` · 4 bảng | Nạp bằng `COPY`, giữ `payload` dạng JSONB, ID nguồn, cờ xóa, mã đợt và thời điểm lấy, nạp dữ liệu. |
| Silver Staging | `silver_stg` · 4 model | Tách trường JSON thành cột, đổi kiểu dữ liệu, chuẩn hóa ngày và giá trị thiếu. |
| Silver Intermediate | `silver_int` · 7 model | Chọn bản mới nhất, khử trùng theo ngày, tách mảng thể loại và diễn viên, bổ sung hồ sơ người từ danh sách diễn viên. |
| Gold Core | `gold_core` · 9 model | Tạo 5 bảng chiều, 2 bảng lưu chỉ số theo ngày và 2 bảng nối quan hệ nhiều-nhiều. |
| Gold Analytics | `gold_analytics` · 7 model | Kết hợp các bảng theo từng nhu cầu báo cáo để truy vấn trực tiếp. |

**Ví dụ với một phim.** Giả sử phim số 42 được lấy ba lần, đạt 7,8 điểm ngày 20/12, rồi 8,2 và 8,4 điểm ngày 21/12. Bronze giữ cả ba phiên bản nếu chúng thuộc ba đợt khác nhau. `int_movies_daily_dedup` giữ 7,8 và 8,4 cho hai ngày. `mart_movie_analytics` hiển thị 8,4. Ngày ghi nhận lấy từ `extracted_at` theo UTC, vì vậy ngày không thu thập phim đó sẽ không tự có thêm một bản ghi.

<a id="chay-thu"></a>

## Chạy thử từ TMDB đến Gold

Các lệnh dưới đây dùng PowerShell tại thư mục gốc dự án. Để chạy bằng Airflow, chuẩn bị Docker Compose, token đọc TMDB và một database PostgreSQL dành cho kho dữ liệu. Có thể dùng PostgreSQL 16 cho kho.

**Chuẩn bị database trước khi chạy.** [Docker Compose](docker-compose.yml) khởi động MinIO, Airflow và `airflow-db`. Dịch vụ `airflow-db` chỉ lưu trạng thái điều phối của Airflow. Hãy tạo sẵn database đích, ví dụ `tmdb_warehouse`, và cấp cho tài khoản pipeline quyền kết nối, tạo schema, bảng và ghi dữ liệu. Bước `init_infra` sẽ tạo các bảng Bronze, metadata và bucket cần thiết.

### 1. Cấu hình kết nối

Tạo `.env` từ [file mẫu](.env.example) nếu chưa có.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

| Nhóm | Biến cần điền |
|---|---|
| TMDB | `ACCESS_TOKEN` là API Read Access Token. Giữ `API_BASE_URL` theo file mẫu. |
| Kho PostgreSQL | `DB_USER`, `DB_PASSWORD`, `DB_PORT=5432`. Khi dùng chung kho, đặt `DB_NAME` và `WAREHOUSE_DB_NAME` cùng tên, ví dụ `tmdb_warehouse`. |
| Địa chỉ kho | Nếu PostgreSQL chạy trên máy cá nhân, dùng `DB_HOST=localhost` cho CLI và `AIRFLOW_WAREHOUSE_DB_HOST=host.docker.internal` cho Airflow trong Docker. |
| MinIO | Đặt `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `MINIO_ENDPOINT=localhost:9000`, `MINIO_SECURE=false`, `MINIO_BUCKET=tmdb-raw`. Airflow dùng `minio:9000` trong mạng Compose. Tên bucket trong YAML được ưu tiên. |
| Airflow | Đặt `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_DB_USER`, `AIRFLOW_DB_PASSWORD` và `AIRFLOW_DB_NAME`. Ví dụ dùng `airflow` cho tên database nội bộ. |
| Khóa Airflow | Điền `AIRFLOW_FERNET_KEY` và `AIRFLOW_JWT_SECRET`. Giữ nguyên các khóa của môi trường đã có dữ liệu. |

Nếu tạo môi trường mới và máy có Python, có thể tạo hai giá trị cuối bằng lệnh sau. Lưu chúng trong `.env` và giữ file này ngoài Git.

```powershell
python -c "import base64, secrets; print('AIRFLOW_FERNET_KEY=' + base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()); print('AIRFLOW_JWT_SECRET=' + secrets.token_hex(32))"
```

### 2. Chọn phạm vi rồi khởi động

> **Lưu ý cho lần chạy đầu** — [ingestion.yaml](src/config/ingestion.yaml) mặc định đặt `extract.default_mode: incremental` cho các lượt chạy lịch hằng ngày và CLI. Khi cần quét toàn bộ dữ liệu gốc, chọn `mode=full` trong Trigger DAG (mỗi phiên full tự chốt `_SUCCESS` theo giới hạn `extract.full.max_batches_per_run` / `max_duration_minutes`). Giữ nguyên `strategy` của từng nhóm.

```powershell
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

Mở [Airflow](http://localhost:8080) và đăng nhập bằng tài khoản `AIRFLOW_ADMIN_*`. [MinIO Console](http://localhost:9001) dùng `MINIO_ACCESS_KEY` và `MINIO_SECRET_KEY`. Image [Dockerfile.airflow](Dockerfile.airflow) đã cài Python 3.12, Airflow 3.4.1, dbt và thư viện của pipeline.

### 3. Chạy DAG đầu tiên

DAG [`tmdb_elt_pipeline`](dags/DAG_pipeline.py) khởi tạo ở trạng thái tạm dừng. Khi bật, DAG có lịch **00:00 UTC, tức 07:00 Việt Nam** và `catchup=False`. Nếu đã có lượt theo lịch đang chạy, hãy đợi lượt đó kết thúc trước khi trigger thủ công.

Trong **Trigger DAG**, chọn các giá trị sau để lấy danh mục thể loại và các phim thay đổi gần đây, rồi chạy đến Gold.

```json
{
  "source": "api",
  "mode": "incremental",
  "entities": ["movie_genres", "movies"],
  "stop_after": "gold"
}
```

Khi chưa có mốc đồng bộ, cấu hình hiện tại lấy thay đổi của một ngày. Nếu có batch được nạp, DAG chạy đủ 11 model Silver và 16 model Gold vì các bảng dùng chung dữ liệu. Các nhánh Raw không được chọn sẽ hiện `skipped`. Các bảng báo cáo TV có thể trống nếu chưa lấy dữ liệu TV.

### 4. Kiểm tra kết quả

Trong MinIO, mở `tmdb-raw/movies/run_id=<run_id>/` và tìm `_SUCCESS`. Trong PostgreSQL, kết nối tới database đích rồi kiểm tra các đợt đã nạp và những phim có nhiều lượt đánh giá nhất.

```sql
SELECT entity, batch_id, status, records_loaded, updated_at
FROM metadata.ingestion_batches
ORDER BY updated_at DESC
LIMIT 10;

SELECT movie_id, title, vote_average, vote_count, snapshot_date_key
FROM gold_analytics.mart_movie_analytics
ORDER BY vote_count DESC NULLS LAST, movie_id
LIMIT 10;
```

`_SUCCESS` xác nhận đợt trên MinIO đã được chốt. Trạng thái `SUCCESS` ở `metadata.ingestion_batches` xác nhận đợt đã được nạp vào Bronze. Kiểm tra thêm các task dbt để biết báo cáo đã được cập nhật hay chưa.

<a id="che-do"></a>

## Chọn cách lấy và nạp dữ liệu

| Nhu cầu | Cấu hình trong Airflow | Cách xử lý |
|---|---|---|
| Đồng bộ thay đổi hằng ngày | `source=api`, `mode=incremental` | Lấy ID thay đổi từ Changes API, chia khoảng tối đa 14 ngày, gộp ID trùng và gọi API chi tiết. |
| Quét danh sách ID | `source=api`, `mode=full` | Đọc [TMDB Daily ID Exports](https://developer.themoviedb.org/docs/daily-id-exports), loại bỏ ID có `adult=true`, sắp theo độ phổ biến giảm dần rồi lấy chi tiết từng ID. |
| Nạp lại dữ liệu đã trích xuất | `source=parquet` | Quét manifest trên MinIO, đối chiếu các batch trong PostgreSQL và nạp theo phạm vi đã chọn. |

`movie_genres` luôn gọi `/genre/movie/list`. Ba nhóm `movies`, `tv` và `people` dùng `strategy: incremental` ở cả hai chế độ để chọn đúng API chi tiết. Thay đổi `mode` để chọn phạm vi thu thập.

### Lấy dữ liệu theo khoảng ngày

Ví dụ lấy thay đổi của phim và TV trong một tuần UTC, chỉ ghi file và metadata. Khoảng ngày dùng để tìm ID đã thay đổi. API chi tiết trả về dữ liệu tại thời điểm gọi nên việc lấy lại một khoảng ngày cũ không tái tạo được điểm số lịch sử của từng ngày.

```json
{"source":"api","mode":"incremental","entities":["movies","tv"],"start_date":"2026-12-01","end_date":"2026-12-07","stop_after":"extract"}
```

### Chạy full, dừng và tiếp tục

```json
{"source":"api","mode":"full","entities":["movies"],"force":false,"stop_after":"gold"}
```

1. Để trống `run_id`, `start_date` và `end_date`. Với giới hạn 5 request/giây cho mỗi client, riêng một triệu request chi tiết đã cần ít nhất khoảng 56 giờ. Mỗi phiên `full` tự chốt `_SUCCESS` khi chạm `extract.full.max_batches_per_run` (mặc định `100` batch = 10.000 ID) hoặc `extract.full.max_duration_minutes` (nếu cấu hình).
2. Để dừng sớm sau batch đang xử lý, vào **Admin → Variables** và đặt `tmdb_extract_stop=true`, hoặc gửi `SIGINT`/`SIGTERM` (ví dụ `Ctrl+C` trên CLI hay `docker compose stop airflow`). Task sẽ hoàn tất batch hiện tại, ghi `_SUCCESS`, cập nhật checkpoint `COMPLETED` và trả ID batch qua XCom. Nếu chưa ghi được part nào, đợt đó sẽ không có manifest.
3. Để `clear_stop` tự đặt lại cờ. Tránh dùng **Mark Success** để dừng extract vì thao tác đó không tạo XCom hay manifest. Khi `stop_after` cho phép, DAG nạp phần đã chốt.
4. Trigger lại với `force=false` để tiếp tục. Giữ các file `full_ids.json` và `ids-*.json` ở thư mục của đợt đầu. Muốn quét lại từ danh sách ID mới, dùng `force=true` và để hệ thống sinh mã đợt mới.

### Nạp từ MinIO

Xem trước các đợt chờ nạp trên kho đã khởi tạo. `dry_run` chỉ áp dụng cho nguồn Parquet.

```json
{"source":"parquet","scope":"pending_only","dry_run":true}
```

Nạp một đợt cụ thể đến Bronze. Thay `demo_01` bằng ID có thật trong đường dẫn MinIO.

```json
{"source":"parquet","entities":["movies"],"scope":"specific_runs","run_ids":["demo_01"],"stop_after":"bronze"}
```

| Tham số | Ý nghĩa |
|---|---|
| `stop_after` | Dừng ở `extract` (chỉ API), `bronze`, `silver` hoặc `gold` (mặc định). |
| `scope` | `pending_only` chọn batch chờ nạp. `specific_runs` dùng `run_ids`. `date_range` lọc theo ngày UTC ghi `_SUCCESS` với `from_date` hoặc `to_date`. `all` quét mọi đợt có manifest. |
| `replace` | Với Parquet, thay đúng batch trong một giao dịch. Không kết hợp với `pending_only`. Nếu chỉ muốn retry, giữ `false`. |
| `force` | Với API incremental, xóa checkpoint và marker của đợt đã chọn rồi nạp thay thế. Với full, yêu cầu danh sách ID mới. |
| `update_watermark` | `auto` chỉ cập nhật cho API incremental không chỉ định ngày. Parquet có thể chọn `yes` nếu có ngày kết thúc trong checkpoint hoặc truyền `synced_date`. Đợt full không đẩy mốc incremental. |

Nếu không có batch nào thực sự được nạp, DAG bỏ qua dbt. Khi thay thế Bronze bằng cùng `batch_id`, lưu ý các model staging incremental lọc những batch đã xử lý. Hãy kiểm tra lại Silver và các bảng phụ thuộc trước khi dùng số liệu đã sửa.

<a id="bao-cao"></a>

## Dùng bảng nào để phân tích?

Trong [Gold Core](dbt_transform/models/marts/core), `dim_movie`, `dim_tv`, `dim_genre`, `dim_person` và `dim_date` mô tả đối tượng. Hai bảng `fct_movie_daily_snapshot` và `fct_tv_daily_snapshot` lưu chỉ số theo ngày. `bridge_movie_genre` và `bridge_movie_cast` nối phim với nhiều thể loại hoặc diễn viên.

Các bảng [Gold Analytics](dbt_transform/models/marts/analytics) đã kết hợp dữ liệu để dùng trực tiếp trong SQL hay công cụ BI.

| Bảng trong `gold_analytics` | Mỗi dòng đại diện cho | Ví dụ phân tích |
|---|---|---|
| `mart_movie_analytics` | Một phim | So sánh điểm và số lượt đánh giá gần nhất giữa các phim. |
| `mart_genre_analytics` | Một phim và một thể loại | Đếm phim theo thể loại, năm phát hành. |
| `mart_rating_analytics` | Một phim và một thể loại kèm điểm | So sánh điểm trung bình giữa các thể loại. |
| `mart_revenue_analytics` | Một phim | So sánh ngân sách, doanh thu, chênh lệch và ROI. |
| `mart_tv_analytics` | Một chương trình TV | Tính số tập trung bình mỗi mùa. |
| `mart_people_analytics` | Một người và một phim | Tra cứu phim đã tham gia, vai diễn và hồ sơ diễn viên. |
| `mart_cast_analytics` | Một người và một phim kèm chỉ số phim | Tìm phim có điểm cao nhất của từng diễn viên. |

Ví dụ tìm 10 phim có tỷ lệ doanh thu vượt ngân sách cao nhất trong số các phim có đủ dữ liệu. Model tính `roi = (revenue - budget) / budget`. Chỉ số này chỉ dùng hai trường do TMDB cung cấp.

```sql
SELECT title, release_year, budget, revenue, profit, round(roi * 100, 2) AS roi_pct
FROM gold_analytics.mart_revenue_analytics
WHERE budget > 0 AND revenue IS NOT NULL
ORDER BY roi DESC, movie_id
LIMIT 10;
```

Khi tính tổng doanh thu, dùng bảng ở mức một dòng mỗi phim. Nếu nối với thể loại trước khi cộng, một phim thuộc hai thể loại có thể bị tính hai lần.

<a id="van-hanh"></a>

## Vận hành và kiểm thử

### Chạy Python cục bộ

CLI dùng cùng cấu hình và chạy đến Bronze. Chuẩn bị `.env`, PostgreSQL và MinIO như phần trên.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m src.cli --help
```

CLI hỗ trợ đúng 8 lệnh:

| # | Lệnh CLI | Chức năng |
|---|---|---|
| 1 | `python -m src.cli extract` | Extract API → MinIO cho tất cả entity |
| 2 | `python -m src.cli extract --entity <entity>` | Extract API → MinIO cho 1 entity |
| 3 | `python -m src.cli load` | Tự quét MinIO và nạp các batch chưa `SUCCESS` vào PostgreSQL cho tất cả entity |
| 4 | `python -m src.cli load --entity <entity>` | Tự quét MinIO và nạp các batch chưa `SUCCESS` vào PostgreSQL cho 1 entity |
| 5 | `python -m src.cli load --entity <entity> --run-id <id1,id2>` | Nạp đúng `run_id` từ MinIO → PostgreSQL cho 1 entity |
| 6 | `python -m src.cli all` | Extract xong Load cho tất cả entity |
| 7 | `python -m src.cli all --entity <entity>` | Extract xong Load cho 1 entity |
| 8 | `python -m src.cli all --entity <entity> --run-id <id>` | Extract xong Load theo 1 `run_id` cho 1 entity |

Quy tắc cờ:
- Khi dùng `--run-id` với `load` hoặc `all`, bắt buộc truyền đúng **1** `--entity`.
- Lệnh `extract` không nhận `--run-id`.
- Chạy `load` tự quét MinIO sẽ giữ nguyên rule watermark chặt: batch `incremental` thiếu checkpoint `end_date` trong PostgreSQL sẽ báo lỗi và dừng batch đó.
- Chế độ lấy dữ liệu của CLI đọc từ YAML. Dùng Airflow cho các tùy chọn theo ngày, `dry_run`, `force` và `replace`.

### Theo dõi tiến độ và khôi phục

- **Tiến độ extract** — `metadata.pipeline_checkpoints` lưu giai đoạn, vị trí tiếp tục và đường dẫn MinIO. `metadata.extract_batches` ghi trạng thái từng part. Cấu hình mặc định lấy 100 ID mỗi part.
- **Nạp an toàn** — `metadata.ingestion_batches` theo dõi cặp `(entity, batch_id)`. Loader bỏ qua batch đã thành công, đối soát số dòng sau `COPY` và rollback nếu lỗi. Khi entity đang bận, bước load qua Airflow chờ khóa tối đa 300 giây mỗi lần xin khóa.
- **Đồng bộ hằng ngày** — `metadata.pipeline_watermarks` lưu ngày đồng bộ từng entity. Nếu API chi tiết trả HTTP 404, cấu hình hiện tại ghi `is_deleted=true` để Silver xử lý phiên bản đã xóa.
- **Theo dõi trên Graph** — Ví dụ đường đi của phim là `raw_layer.movies.extract_api` → `bronze_layer.load_tables.movies` → `silver_layer.silver_staging.stg_movies` → `gold_layer.gold_core.dim_movie`. Mỗi model dbt có một task `dbt build` riêng.
- **Log** — Airflow ghi `logs/ingestion.log`, CLI ghi `logs/cli/ingestion.log`. Log dùng UTC. Tìm theo `entity` và `run_id` để đối chiếu đúng đợt.

```powershell
Get-Content .\logs\ingestion.log -Encoding utf8 -Tail 100 -Wait | Select-String 'entity=movies'
```

DAG thử lại tối đa 5 lần, cách nhau 2 phút. Xem [tổng hợp lỗi và cách khôi phục](TONG_HOP_LOI.md) để kiểm tra XCom, manifest, khóa PostgreSQL và đối soát batch.

### Kiểm thử và cập nhật

Chạy các test về CLI, lập kế hoạch và quét MinIO giả lập sau khi cài dependencies.

```powershell
python -m unittest tests.test_cli_flags tests.test_ops_plan_and_discovery -v
```

Bộ test tích hợp tạo và xóa schema tạm. Hãy cấu hình một database kiểm thử riêng trước khi chạy `python -m unittest discover -s tests -v`. Một số kiểm thử DAG cần môi trường Airflow. Khi pipeline chạy, dbt kiểm tra các ràng buộc như giá trị bắt buộc, tính duy nhất và quan hệ giữa bảng.

Compose gắn trực tiếp `dags/` và `src/config/ingestion.yaml`. Khi chỉnh hai vị trí này, chờ Airflow đọc lại DAG. Khi thay đổi mã Python khác trong `src/`, thư viện hoặc model dbt, chạy `docker compose up -d --build airflow` sau khi các task đang chạy đã kết thúc.

## Bản đồ mã nguồn

| Đường dẫn | Nội dung |
|---|---|
| [dags/DAG_pipeline.py](dags/DAG_pipeline.py) | Lịch chạy, tham số, phân nhánh và thứ tự các task. |
| [src/config/](src/config/) | Cấu hình nguồn, đích, giới hạn request và kiểm tra biến môi trường. |
| [src/cli.py](src/cli.py) và [src/pipeline/](src/pipeline/) | Giao diện dòng lệnh, lập kế hoạch, khởi tạo hạ tầng và điều phối extract/load. |
| [src/extract/](src/extract/) và [src/common/](src/common/) | TMDB client, lấy ID và chi tiết, Parquet, MinIO, kiểm tra dữ liệu và retry. |
| [src/load/](src/load/) và [src/sql/](src/sql/) | Kết nối PostgreSQL, giao dịch nạp, trạng thái đồng bộ, tạo và nâng cấp schema. |
| [dbt_transform/](dbt_transform/) | 27 model SQL, macro, cấu hình kết nối và kiểm thử dữ liệu. |
| [tests/](tests/) | Kiểm thử Python, DAG, xử lý lỗi, chạy tiếp và chống nạp trùng. |
