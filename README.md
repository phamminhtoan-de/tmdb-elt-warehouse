# TMDB ELT Warehouse

> Kho dữ liệu phim, chương trình truyền hình, thể loại và diễn viên xây từ The Movie Database (TMDB), phục vụ phân tích xu hướng điểm đánh giá và doanh thu theo thời gian.

[![Python](https://img.shields.io/badge/Python-3.12-3776AB.svg?style=flat&logo=python&logoColor=white)](https://www.python.org/)
[![Airflow](https://img.shields.io/badge/Apache_Airflow-3.4.1-017CEE.svg?style=flat&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1.svg?style=flat&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![dbt Core](https://img.shields.io/badge/dbt_Core-1.10.15-FF694B.svg?style=flat&logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![MinIO](https://img.shields.io/badge/MinIO-S3--Compatible-C72E49.svg?style=flat&logo=minio&logoColor=white)](https://min.io/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED.svg?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)

---

## 1. Tổng quan (Overview)

- **Tên dự án:** TMDB ELT Warehouse
- **Mục tiêu:** Xây dựng pipeline ELT tự động thu thập dữ liệu từ TMDB hằng ngày, lưu trữ thô dạng Parquet trên MinIO, nạp vào PostgreSQL và biến đổi bằng dbt qua các tầng Bronze → Silver → Gold.
- **Vấn đề cần giải quyết:** API TMDB chỉ trả điểm đánh giá, lượt bình chọn và doanh thu tại thời điểm gọi, không cung cấp lịch sử thay đổi theo ngày. Hệ thống tự thu thập định kỳ, lưu từng phiên bản, khử trùng theo ngày và cho phép chạy lại an toàn mà không nạp trùng dữ liệu.
- **Đối tượng sử dụng:** Data Engineer, Data Analyst / người dùng SQL và công cụ BI phân tích dữ liệu phim, TV và diễn viên.
- **Trạng thái:** Đã hoàn thành

### Tính năng chính
- [x] Thu thập tự động 4 nhóm dữ liệu (`movie_genres`, `movies`, `tv`, `people`) theo lịch hằng ngày trên Airflow.
- [x] Chế độ `full` mặc định đọc TMDB Daily ID Exports theo độ phổ biến giảm dần. Chế độ `incremental` gọi Changes API theo cửa sổ ngày UTC.
- [x] Chốt đợt dữ liệu trên MinIO bằng file Parquet nén Snappy và manifest `_SUCCESS`.
- [x] Dừng và tiếp tục an toàn ở chế độ `full` nhờ checkpoint trong PostgreSQL, giới hạn mỗi phiên (`max_batches_per_run`, `max_duration_minutes`), biến Airflow `tmdb_extract_stop` và bắt tín hiệu `SIGINT`/`SIGTERM`.
- [x] Nạp dữ liệu idempotent bằng PostgreSQL `COPY`, đối soát số dòng với manifest và rollback nếu lỗi.
- [x] Nạp lại các đợt đã chốt từ MinIO (`source=parquet`) theo `pending_only`, `specific_runs`, `date_range` hoặc `all` kèm chế độ `dry_run`.
- [x] Xử lý bản ghi bị xóa trên TMDB (HTTP 404 → cờ `is_deleted=true`) để tầng Silver lọc bỏ.
- [x] Khóa theo entity (PostgreSQL advisory lock) tránh hai tiến trình ghi chồng nhau.
- [x] Biến đổi dữ liệu 27 model dbt qua Silver (staging, intermediate) và Gold (Star Schema + 7 bảng báo cáo OBT) kèm kiểm thử chất lượng dữ liệu.
- [x] Giao diện CLI cục bộ hỗ trợ `extract`, `load` (tự quét batch pending hoặc chỉ định `--run-id`) và `all`.

---

## 2. Kiến trúc hệ thống (Architecture)

Hệ thống áp dụng kiến trúc **ELT**. Airflow điều phối Python lấy dữ liệu từ TMDB API, ghi Parquet kèm manifest `_SUCCESS` lên MinIO, sau đó nạp nguyên trạng vào schema `bronze` của PostgreSQL bằng `COPY`. Tầng biến đổi dbt chạy SQL trực tiếp trong PostgreSQL để làm sạch, khử trùng và tổng hợp dữ liệu thành Star Schema (`gold_core`) và các bảng báo cáo (`gold_analytics`). Khi chọn `source=parquet`, Airflow bỏ qua bước gọi TMDB và đọc thẳng các đợt đã chốt trên MinIO.

```mermaid
flowchart TD
    A["Airflow · tmdb_elt_pipeline"]
    A -->|source=api| B["Python Extract (TMDB API)"]
    A -->|source=parquet| R["Quét đợt _SUCCESS trên MinIO"]
    B --> C["MinIO · Parquet + _SUCCESS"]
    C --> D["Python Load (PostgreSQL COPY)"]
    R --> D
    subgraph PG["PostgreSQL · kho dữ liệu"]
        E["bronze (4 bảng JSONB)"] -->|dbt| F["silver_stg (4) → silver_int (7)"]
        F --> G["gold_core (9 bảng Star Schema)"]
        G --> H["gold_analytics (7 bảng OBT)"]
        M["metadata · 3 bảng vận hành và 3 bảng chất lượng dữ liệu"]
    end
    D --> E
    B -.-> M
    D -.-> M
    F & G & H -.->|dbt tests| M
    M -.->|Dữ liệu vi phạm| Q["MinIO · quarantine/"]
    H --> I["SQL / BI"]
```

| Tầng | Nơi lưu | Số bảng / model | Vai trò |
|------|---------|-----------------|---------|
| Raw | MinIO (`tmdb-raw`) | Parquet + `_SUCCESS` | Lưu bản gốc nén Snappy, mặc định 100 ID/part |
| Bronze | `bronze` | 4 bảng | Lưu nguyên `payload` JSONB, ID nguồn, cờ xóa, `batch_id`, thời điểm lấy/nạp |
| Silver Staging | `silver_stg` | 4 model | Tách cột từ JSONB, ép kiểu, chuẩn hóa ngày và giá trị thiếu |
| Silver Intermediate | `silver_int` | 7 model | Chọn bản mới nhất, khử trùng theo ngày, tách mảng cast/genre, hợp nhất people |
| Gold Core | `gold_core` | 9 model | 5 bảng chiều, 2 bảng fact snapshot theo ngày, 2 bảng bridge nhiều-nhiều |
| Gold Analytics | `gold_analytics` | 7 model | 7 bảng OBT phẳng sẵn sàng cho truy vấn và BI |

---

## 3. Công nghệ sử dụng (Tech Stack)

| Thành phần | Công nghệ / Phiên bản | Vai trò |
|------------|-----------------------|---------|
| Orchestration | Apache Airflow 3.4.1 (`LocalExecutor`) | Điều phối DAG `tmdb_elt_pipeline` hằng ngày, quản lý task extract/load/dbt và theo dõi log |
| Data Extraction & CLI | Python 3.12, `requests`, `pyarrow`, `PyYAML`, `python-dotenv` | Gọi TMDB API, ghi Parquet nén Snappy, vận hành CLI (`extract`/`load`/`all`/`logs`) và kiểm thử `unittest` |
| Object Storage (Raw) | MinIO (S3-compatible) | Lưu trữ dữ liệu thô Parquet + manifest `_SUCCESS` và xuất bản ghi vi phạm `quarantine/` |
| Data Warehouse | PostgreSQL 16, `psycopg2-binary` | Lưu trữ các tầng `bronze`, `silver_*`, `gold_*`, `metadata` và nạp dữ liệu nhanh bằng `COPY` |
| Transformation | `dbt-core` 1.10.15, `dbt-postgres` 1.10.2 | Biến đổi 27 model SQL qua Silver/Gold, hook ghi transform/DQ và kiểm thử chất lượng dữ liệu |
| Deployment | Docker Compose | Đóng gói và vận hành đồng bộ MinIO, Airflow DB và Airflow |

---

## 4. Nguồn dữ liệu (Data Sources)

Dự án không cung cấp REST API server riêng mà gọi các endpoint công khai của TMDB sau:

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/genre/movie/list` | Lấy toàn bộ danh mục thể loại phim (`movie_genres`) |
| `GET` | `/movie/changes` | Lấy danh sách ID phim thay đổi theo cửa sổ ngày |
| `GET` | `/movie/{id}` | Chi tiết phim kèm `append_to_response=credits,translations,reviews,watch/providers` |
| `GET` | `/tv/changes` | Lấy danh sách ID chương trình TV thay đổi |
| `GET` | `/tv/{id}` | Chi tiết TV kèm `append_to_response=credits` |
| `GET` | `/person/changes` | Lấy danh sách ID nhân sự/diễn viên thay đổi |
| `GET` | `/person/{id}` | Chi tiết người kèm `append_to_response=combined_credits,images` |
| `GET` | `https://files.tmdb.org/p/exports/{name}_ids_{MM_DD_YYYY}.json.gz` | Daily ID Exports dùng cho chế độ `full` (`movie`, `tv_series`, `person`) |

---

## 5. Cấu trúc dự án (Project Structure)

```text
tmdb-elt-warehouse/
├── dags/
│   └── tmdb_elt_dag.py                # DAG chính tmdb_elt_pipeline
├── dbt_transform/
│   ├── dbt_project.yml                # Cấu hình schema và materialization
│   ├── macros/
│   │   ├── data_quality.sql           # Kết quả và liên kết với transform
│   │   ├── dq_failures.sql            # Mẫu lỗi và dữ liệu chờ xuất Parquet
│   │   ├── transform_log.sql          # Trạng thái model theo batch
│   │   └── generate_schema_name.sql   # Đặt tên schema và đồng bộ batch Silver, Gold
│   └── models/
│       ├── staging/                   # 4 model stg_* (silver_stg)
│       ├── intermediate/              # 7 model int_* (silver_int)
│       └── marts/
│           ├── core/                  # 9 model dim_*, fct_*, bridge_* (gold_core)
│           └── analytics/             # 7 model mart_*_analytics (gold_analytics)
├── src/
│   ├── cli.py                         # Giao diện dòng lệnh extract / load / all / logs
│   ├── data_quality.py                # Chạy dbt và lưu lỗi trên MinIO
│   ├── logger.py                      # Logging UTC JSONL có xoay vòng file
│   ├── runner.py                      # Lập kế hoạch (DAG) và điều phối pipeline
│   ├── tasks.py                       # Khởi tạo hạ tầng, chạy extract và load
│   ├── common/                        # db_client, minio_client, parquet_io
│   ├── config/
│   │   ├── ingestion.yaml             # Cấu hình entity, mode, giới hạn phiên, retry
│   │   └── settings.py                # Đọc .env và kiểm tra cấu hình
│   ├── extract/                       # api_client, extract_tmdb
│   ├── load/                          # load_bronze, state_store
│   └── sql/                           # 001_init_metadata_and_targets.sql
├── tests/                             # Unit tests thuần (unittest, không cần DB/Airflow)
├── .env.example                       # Biến môi trường mẫu
├── docker-compose.yml                 # MinIO, Airflow DB, Airflow
├── Dockerfile.airflow                 # Image Airflow 3.4.1 + Python 3.12 + dbt
├── requirements.txt                   # Thư viện Python của pipeline
└── README.md
```

### Quy ước lập trình (Coding Conventions)

- **Đặt tên model dbt theo tầng:** `stg_*` (staging), `int_*` (intermediate), `dim_*` / `fct_*` / `bridge_*` (gold core), `mart_*_analytics` (gold analytics).
- **Tổ chức mã nguồn:** Tách rõ trách nhiệm trong `src/`: `cli.py`, `logger.py`, `runner.py`, `tasks.py`, cùng các package `config/`, `common/`, `extract/`, `load/`, `sql/`.
- **Logging và retry:** Ghi mỗi sự kiện thành một dòng JSON theo UTC vào `logs/ingestion.log` (Airflow) và `logs/cli/ingestion.log` (CLI). File xoay vòng ở 5 MiB, giữ 5 bản sao. Lần ghi đầu tiên sau nâng cấp chuyển log văn bản cũ sang bản sao .1 theo quy tắc xoay vòng. Retry có backoff cho HTTP, MinIO và PostgreSQL.
- **Git commit:** Theo định dạng Conventional Commits nhỏ gọn theo từng tác vụ (`feat(scope):`, `fix:`, `refactor:`, `test:`, `chore:`, `docs:`).
- **Kiểm thử:** Viết test bằng thư viện chuẩn `unittest` trong `tests/` và khai báo `data_tests` (`not_null`, `unique`, `relationships`, `unique_combination_of_columns`) trong các file `*.yml` của dbt.

---

## 6. Luồng xử lý dữ liệu (Data Pipeline & Workflow)

### 6.1. Đồng bộ incremental hằng ngày (`source=api`, `mode=incremental`)
1. `execution_plan` sinh mã đợt (`run_id`) và lập kế hoạch chạy theo danh sách `entities`.
2. `init_infra` đảm bảo bucket MinIO, schema `bronze` và các bảng `metadata` đã tồn tại.
3. Với `movie_genres`, pipeline gọi thẳng `/genre/movie/list`. Với `movies`, `tv`, `people`, pipeline đọc mốc watermark từ `metadata.batch_log`, chia cửa sổ tối đa 14 ngày để gọi `/changes`, gộp ID trùng và gọi API chi tiết theo batch 100 ID.
4. Mỗi batch được ghi thành `part-*.parquet`, đọc lại để kiểm tra schema/số dòng/dung lượng và cập nhật `metadata.file_log`.
5. Khi xong toàn bộ batch, pipeline ghi manifest `_SUCCESS`, lưu checkpoint JSONB và đánh dấu `metadata.batch_log` là `SUCCESS`.
6. `load_bronze` đọc danh sách file từ `metadata.file_log` (tự đồng bộ từ `_SUCCESS` nếu chưa có trong DB), nạp bằng `COPY` vào `bronze`, đối soát số dòng, cập nhật `metadata.file_log` (`LOADED`), `metadata.transform_log` (`raw → bronze`) và bật `watermark_applied=true` trên `metadata.batch_log`.
7. Nếu có ít nhất một batch thực sự được nạp và `stop_after` cho phép, Airflow chạy tiếp từng model `silver_layer` rồi `gold_layer` bằng `dbt build`.

### 6.2. Thu thập toàn bộ (`source=api`, `mode=full`)
1. Pipeline tải file TMDB Daily ID Exports (`.json.gz`), loại bỏ bản ghi `adult=true`, sắp theo `popularity` giảm dần và đóng băng thành `full_ids.json` + các trang `ids-*.json`.
2. Fetch chi tiết theo từng batch và ghi `part-*.parquet` lên MinIO.
3. Phiên dừng khi đạt giới hạn số batch hoặc thời gian đã đặt, khi CLI nhận `SIGINT`/`SIGTERM` hoặc khi Airflow Variable `tmdb_extract_stop=true`.
4. Pipeline hoàn tất batch hiện tại, ghi `_SUCCESS` cho phần đã tải, cập nhật checkpoint và chuyển sang nạp `bronze` → `silver` → `gold`.
5. Với `force=false`, phiên mới tiếp tục danh sách còn dở kể cả khi đã sang ngày khác. Khi một entity đã xử lý hết 100% danh sách export (`movies`, `tv`, `people`) hoặc `movie_genres` đã nạp xong tầng Bronze, các phiên `mode=full` tiếp theo với `force=false` sẽ tự động chuyển riêng entity đó sang chế độ `incremental` (`movies`/`tv`/`people` gọi `/changes` từ ngày export hoặc mốc watermark mới nhất; `movie_genres` vẫn làm mới qua `/genre/movie/list` do TMDB không có endpoint changes) và cập nhật watermark sau khi nạp Bronze. Chạy lại cùng `run_id` vẫn dùng checkpoint. Với `force=true`, DAG tải danh sách export mới và chạy lại `full` từ đầu.

### 6.3. Nạp lại từ MinIO (`source=parquet`)
1. `scan_minio` liệt kê các thư mục có `_SUCCESS` theo phạm vi `scope` (`pending_only`, `specific_runs`, `date_range`, `all`).
2. `pending_only` chỉ xét các đợt chưa nạp. `all` quét mọi đợt và chỉ nạp lại đợt đã thành công khi bật `replace=true`.
3. Nếu `dry_run=true`, DAG chỉ liệt kê danh sách mà không ghi dữ liệu; ngược lại tiếp tục `load_bronze` → `silver` → `gold`.

### 6.4. Chạy CLI cục bộ
1. `python -m src.cli extract` chỉ thực hiện bước API → MinIO (dùng `default_mode` trong `ingestion.yaml`).
2. `python -m src.cli load` tự quét MinIO và nạp các batch chưa `SUCCESS` vào `bronze`, hoặc nạp đúng `--run-id` cho 1 `--entity`.
3. `python -m src.cli all` chạy nối tiếp extract và load vào PostgreSQL.

### Quy tắc nghiệp vụ (Business Rules)

- **Chốt đợt bằng `_SUCCESS`:** `load` và `scan_minio` chỉ nhận các thư mục trên MinIO đã có manifest `_SUCCESS`; dữ liệu đang ghi dở không được nạp.
- **Chống nạp trùng:** Mỗi batch `bronze_<entity>` đã có `status = 'SUCCESS'` trong `metadata.transform_log` (`target_layer = 'bronze'`) sẽ được bỏ qua, trừ khi bật `replace=true` (với nguồn Parquet) hoặc `force=true` (với API incremental). Khi `replace=true`, các dòng downstream của batch đó sẽ bị đánh dấu `STALE`.
- **Watermark chặt:** Chỉ bật `watermark_applied = true` trên `metadata.batch_log` cho API incremental không chỉ định `start_date`/`end_date` (hoặc Parquet khi bật `update_watermark=yes` và có `end_date`/`synced_date`). Chế độ `full` không đẩy watermark incremental.
- **Xử lý bản ghi xóa & nội dung người lớn:** HTTP 404 khi gọi API chi tiết ghi `is_deleted=true` (theo `load.append.soft_delete_on_404: true`) để Silver loại khỏi bảng active. Chế độ `full` bỏ qua mọi ID có `adult=true`.
- **Khử trùng theo ngày:** Ngày snapshot lấy từ `extracted_at` theo UTC; mỗi phim/TV có tối đa một bản ghi mỗi ngày trong `fct_*_daily_snapshot` (bản mới nhất trong ngày đó).
- **Giới hạn phiên `full`** mặc định không giới hạn số batch hoặc thời lượng. Compose đặt `stop_grace_period: 60s`.
- **Thay thế batch** dùng `batch_id` và `loaded_at` để phát hiện phiên bản cũ. Với phim và TV, dbt tính lại các bảng intermediate liên quan khi thay batch hoặc nâng cấp bảng theo dõi lần đầu. Gold loại bỏ các snapshot đã mất. Các đợt chỉ thêm mới vẫn chạy incremental.
- **Quy tắc tính doanh thu/ROI:** `roi = (revenue - budget) / budget`. Khi cộng tổng doanh thu, phải dùng bảng mức 1 dòng/phim (`mart_revenue_analytics` hoặc `mart_movie_analytics`), tránh nối với thể loại gây tính trùng.
- **Ràng buộc cờ CLI:** Truyền `--run-id` cho `load` hoặc `all` bắt buộc kèm đúng 1 `--entity`; lệnh `extract` không chấp nhận `--run-id`.
- **Thứ tự điều phối:** Khi chạy `load` mà không có batch mới nào được nạp, DAG bỏ qua Silver và Gold.

---

## 7. Mô hình hóa dữ liệu (Data Modeling)

### 7.1. Schema `metadata` (6 bảng)

```mermaid
erDiagram
    batch_log ||--o{ file_log : batch_id
    batch_log ||--o{ transform_log : batch_id
    transform_log ||--o{ data_quality_transforms : transform_id
    data_quality_results ||--o{ data_quality_transforms : result_id
    data_quality_results ||--o{ data_quality_failures : result_id
    batch_log o|--o{ data_quality_failures : source_batch_id
```

Khi nâng cấp từ 4 bảng cũ, hãy sao lưu metadata và đợi các task đang chạy kết thúc. Lần khởi tạo đầu tiên chuyển các bảng gốc và 4 bảng theo dõi batch của Silver sang `metadata_legacy`, rồi nhập dữ liệu vào 3 bảng mới trong cùng một giao dịch PostgreSQL. Nếu có lỗi, PostgreSQL hoàn tác toàn bộ giao dịch. Các lần khởi tạo sau bỏ qua những bảng đã chuyển.

Checkpoint của từng phase nằm trong `batch_log.checkpoint`. Chỉ các mốc có trong `pipeline_watermarks` cũ được đánh dấu `watermark_applied`. File chưa nạp giữ trạng thái `PENDING` hoặc `EXTRACTED`. Dung lượng file cũ chưa biết được ghi là 0. Lịch sử các model dbt chưa có trong 4 bảng Silver sẽ được ghi từ lần build thành công tiếp theo.

**`metadata.batch_log`** (quản lý đợt extract, watermark, checkpoint JSONB và retry)

| Field | Type | Description |
|-------|------|-------------|
| `batch_id` | `TEXT` | Khóa chính dạng `{entity}:{run_id}` (VD: `movies:tmdb_20261223`) |
| `run_id` | `TEXT` | Mã đợt chạy, khớp đường dẫn MinIO và cột `bronze.*.batch_id` (`UNIQUE(entity_name, run_id)`) |
| `source_name` | `TEXT` | Tên nguồn (`tmdb`) |
| `entity_name` | `TEXT` | Tên entity (`movie_genres`, `movies`, `tv`, `people`) |
| `source_type` | `TEXT` | `api_incremental`, `api_full_export`, `api_full_refresh`, `parquet_sync`, `legacy_bronze` |
| `extract_mode` | `TEXT` | `incremental` hoặc `full` |
| `watermark_start`, `watermark_end` | `TIMESTAMPTZ` | Cửa sổ ngày UTC của đợt |
| `watermark_applied` | `BOOLEAN` | `TRUE` chỉ sau khi Load Bronze thành công và `update_watermark=true` |
| `checkpoint` | `JSONB` | Trạng thái resume (`change_list`, `detail_fetch`, hoặc `full_ids` kèm `offset`, `has_remaining_ids`) |
| `status` | `TEXT` | `RUNNING`, `SUCCESS`, `STOPPED`, `FAILED` |
| `total_records`, `total_files`, `total_bytes` | `BIGINT`, `INT`, `BIGINT` | Tổng số dòng, số file Parquet và dung lượng của batch |
| `retry_count` | `INT` | Số lần chạy lại batch từng `FAILED` |
| `started_at`, `finished_at` | `TIMESTAMPTZ` | Thời điểm bắt đầu / kết thúc |
| `error_message` | `TEXT` | Thông báo lỗi gần nhất (nếu `FAILED`) |

**`metadata.file_log`** (quản lý chi tiết từng file Parquet trên MinIO)

| Field | Type | Description |
|-------|------|-------------|
| `file_id` | `BIGSERIAL` | Khóa chính tự tăng |
| `batch_id` | `TEXT` | Khóa ngoại tham chiếu `metadata.batch_log(batch_id)` (`ON DELETE CASCADE`) |
| `bucket_name`, `object_path` | `TEXT` | Bucket và đường dẫn file `part-*.parquet` trên MinIO (`UNIQUE`) |
| `file_number` | `INT` | Thứ tự file trong batch (`UNIQUE(batch_id, file_number)`) |
| `row_count` | `BIGINT` | Số bản ghi trong file |
| `soft_deleted_count` | `INT` | Số bản ghi HTTP 404 (đánh dấu xóa) |
| `file_size_bytes` | `BIGINT` | Dung lượng file Parquet (bytes) |
| `schema_version` | `INT` | Phiên bản schema Parquet (mặc định `1`) |
| `status` | `TEXT` | `PENDING`, `EXTRACTED`, `LOADED`, `FAILED` |
| `created_at`, `updated_at` | `TIMESTAMPTZ` | Thời điểm tạo / cập nhật |

**`metadata.transform_log`** (quản lý toàn bộ luồng `raw → bronze → silver → gold`)

| Field | Type | Description |
|-------|------|-------------|
| `transform_id` | `BIGSERIAL` | Khóa chính tự tăng |
| `batch_id` | `TEXT` | Khóa ngoại tham chiếu `metadata.batch_log(batch_id)` (`ON DELETE CASCADE`) |
| `model_name` | `TEXT` | Tên model (`bronze_<entity>`, `stg_*`, `int_*`, `dim_*`, `fct_*`, `bridge_*`, `mart_*`) |
| `source_layer`, `target_layer` | `TEXT` | Lớp nguồn/đích (`raw`, `bronze`, `silver_stg`, `silver_int`, `gold_core`, `gold_analytics`) |
| `source_loaded_at` | `TIMESTAMPTZ` | Mốc `MAX(bronze.loaded_at)` để phát hiện batch bị replace |
| `last_invocation_id` | `UUID` | Lần dbt gần nhất ghi trạng thái transform này. Có thể NULL với Bronze và lịch sử cũ |
| `input_records`, `output_records`, `inserted_records`, `updated_records`, `rejected_records` | `BIGINT` | Số dòng đầu vào, đầu ra, chèn, cập nhật, bị loại |
| `status` | `TEXT` | `PENDING`, `RUNNING`, `SUCCESS`, `FAILED`, `STALE` |
| `started_at`, `finished_at` | `TIMESTAMPTZ` | Thời điểm bắt đầu / kết thúc |
| `error_message` | `TEXT` | Thông báo lỗi (nếu `FAILED`) |

### 7.2. Schema `bronze` (4 bảng: `movie_genres`, `movies`, `tv`, `people`)

| Field | Type | Description |
|-------|------|-------------|
| `id` | `BIGINT` | ID gốc từ TMDB |
| `payload` | `JSONB` | Dữ liệu JSON gốc trả về từ API |
| `is_deleted` | `BOOLEAN` | `TRUE` nếu API chi tiết trả HTTP 404 |
| `batch_id` | `TEXT` | Mã đợt (`run_id`) |
| `extracted_at` | `TIMESTAMPTZ` | Thời điểm trích xuất (UTC) |
| `loaded_at` | `TIMESTAMPTZ` | Thời điểm nạp vào PostgreSQL |

### 7.3. Quan hệ Star Schema (`gold_core`)

```mermaid
erDiagram
    dim_movie ||--o{ fct_movie_daily_snapshot : "movie_key"
    dim_date ||--o{ fct_movie_daily_snapshot : "snapshot_date_key / release_date_key"
    dim_tv ||--o{ fct_tv_daily_snapshot : "tv_key"
    dim_date ||--o{ fct_tv_daily_snapshot : "snapshot_date_key / first_air_date_key"
    dim_movie ||--o{ bridge_movie_genre : "movie_key"
    dim_genre ||--o{ bridge_movie_genre : "genre_key"
    dim_movie ||--o{ bridge_movie_cast : "movie_key"
    dim_person ||--o{ bridge_movie_cast : "person_key"
```

- `dim_movie`, `dim_tv`, `dim_genre`, `dim_person` theo SCD Type 1 (chỉ giữ bản ghi còn active sau khi lọc 404; `dim_person` có thêm `is_inferred_member` bổ sung từ cast của phim).
- `dim_date` sinh lịch liên tục từ `1870-01-01` đến hiện tại + 10 năm.
- `fct_movie_daily_snapshot` và `fct_tv_daily_snapshot` là incremental merge/upsert theo `(movie_key/tv_key, snapshot_date_key)`.

### 7.4. Bảng báo cáo (`gold_analytics`)

| Bảng | Mức chi tiết (grain) | Mục đích phân tích |
|------|----------------------|--------------------|
| `mart_movie_analytics` | 1 phim | So sánh độ phổ biến, điểm và lượt đánh giá gần nhất |
| `mart_genre_analytics` | 1 phim × 1 thể loại | Đếm số lượng phim theo thể loại, năm phát hành |
| `mart_rating_analytics` | 1 phim × 1 thể loại | So sánh điểm trung bình theo từng thể loại |
| `mart_revenue_analytics` | 1 phim | Ngân sách, doanh thu, lợi nhuận, ROI và cờ đủ dữ liệu |
| `mart_tv_analytics` | 1 chương trình TV | Số mùa, số tập và trung bình tập mỗi mùa |
| `mart_people_analytics` | 1 người × 1 phim | Tra cứu phim tham gia, vai diễn và hồ sơ diễn viên |
| `mart_cast_analytics` | 1 người × 1 phim | Tìm diễn viên thường xuất hiện trong phim điểm cao |

---

## 8. Chất lượng dữ liệu & Kiểm thử (Data Quality & Testing)

### Khung ghi nhận Data Quality (`metadata.data_quality_*`)

Task `init_infra` áp dụng DDL trong `src/sql/001_init_metadata_and_targets.sql` cho cả kho mới và kho đã có dữ liệu. Cần khởi tạo trước khi chạy dbt. Hai hook `on-run-end` lần lượt ghi transform và kết quả test.

| Bảng | Dữ liệu được lưu |
|---|---|
| `metadata.data_quality_results` | Một dòng cho mỗi cặp `invocation_id, test_unique_id`, gồm trạng thái, phiên bản rule, tham số, cột, ngưỡng, số vi phạm, SQL và thời gian kiểm tra. Dùng `airflow_run_id` để gom các task cùng DAG run. Retry có invocation mới. |
| `metadata.data_quality_failures` | Tối đa 100 mẫu mỗi kết quả. `record_key` và `raw_data` dùng JSONB. `source_batch_id` có thể NULL nếu model không giữ batch nguồn. |
| `metadata.data_quality_transforms` | Liên kết từng kết quả với các transform thành công cùng model và invocation, kèm mốc `source_loaded_at`. Chạy riêng `dbt test` hoặc build không xử lý batch mới sẽ không có liên kết mới. |

Quy tắc được quản lý trong YAML của dbt. Mặc định dùng ID test của dbt và phiên bản `1`. Khi sửa quy tắc, giữ ổn định `config.meta.rule_id` và tăng `config.meta.rule_version`. Với `stg_movies`, R01 kiểm tra ID trên mọi dòng. R02 kiểm tra tiêu đề, R03 kiểm tra điểm từ 0 đến 10, R04 kiểm tra số lượt vote không âm và R05 kiểm tra điểm khác NULL trên các phim chưa bị xóa. R03 bỏ qua điểm NULL để R05 xử lý. R04 chỉ xét số lượt vote đã biết.

`evaluated_rows` lấy từ model khi chạy hook, có xét điều kiện lọc của test. `failure_count` do dbt trả về. Với kiểm tra duy nhất, đơn vị là nhóm khóa trùng. Không cộng số vi phạm để suy ra số phim lỗi. Khi tổng hợp, đếm kết quả trước khi nối bảng mẫu hoặc bảng liên kết để tránh nhân số liệu.

```sql
SELECT invocation_id, airflow_run_id, max(executed_at) AS last_test,
       count(*) AS tests, count(*) FILTER (WHERE status = 'PASS') AS passed,
       count(*) FILTER (WHERE status IN ('FAIL','ERROR')) AS failed,
       count(*) FILTER (WHERE status = 'WARN') AS warnings,
       count(*) FILTER (WHERE status = 'SKIPPED') AS skipped
FROM metadata.data_quality_results
GROUP BY invocation_id, airflow_run_id
ORDER BY last_test DESC LIMIT 20;

SELECT r.executed_at, r.model_name, r.rule_id, r.status, r.failure_count,
       f.source_batch_id, f.record_key, f.invalid_value, f.expected_value, r.failure_path
FROM metadata.data_quality_results r
LEFT JOIN metadata.data_quality_failures f USING (result_id)
WHERE r.status IN ('FAIL','WARN','ERROR')
ORDER BY r.result_id DESC LIMIT 100;
```

### Kiểm thử tự động & xuất dữ liệu vi phạm (Quarantine)

Chạy toàn bộ bộ unit test offline (không cần PostgreSQL, MinIO hay image Airflow):

```powershell
python -m unittest discover -s tests -v
```

Chạy riêng từng nhóm (`test_cli_and_plan`, `test_extract`, `test_logger`):

```powershell
python -m unittest tests.test_cli_and_plan tests.test_extract tests.test_logger -v
```

Airflow chạy `dbt build` qua `src.data_quality`. Để kiểm tra Silver và Gold độc lập, ghi kết quả vào PostgreSQL và xuất dữ liệu vi phạm sang MinIO, dùng lệnh sau.

```powershell
docker compose exec -T airflow /opt/venvs/pipeline/bin/python -m src.data_quality test --project-dir /opt/tmdb/dbt_transform --profiles-dir /opt/tmdb/dbt_transform --target-path /tmp/dbt_target/dq_check --log-path /tmp/dbt_logs/dq_check
```

Chạy trực tiếp `dbt test` vẫn ghi kết quả và mẫu vào PostgreSQL. Khi dùng `src.data_quality`, hook chạy lại SQL của các test có vi phạm để lấy dữ liệu tại thời điểm kết thúc, lưu tạm vào `dq_work.failed_<result_id>` rồi xuất Parquet có cột `raw_data` dạng chuỗi JSON. Với test unique, file chứa các nhóm trùng do test trả về. Tránh ghi đồng thời vào model đang kiểm tra. Nếu số dòng xuất khác số vi phạm, hệ thống báo lỗi và giữ bảng tạm để điều tra.

Đường dẫn MinIO có dạng `quarantine/<model>/dt=<ngày UTC>/invocation_id=<uuid>/rule_id=<rule>/failures.parquet`. Sau khi kiểm tra kích thước file, hệ thống cập nhật `failure_path` và xóa bảng tạm trong cùng giao dịch. Nếu MinIO gián đoạn, dùng UUID trong `data_quality_results` để thử lại các file chưa xuất.

```powershell
docker compose exec -T airflow /opt/venvs/pipeline/bin/python -m src.data_quality archive --invocation-id <UUID>
```

---

## 9. Cài đặt & Cấu hình (Installation & Configuration)

### Yêu cầu môi trường

- Docker và Docker Compose
- PostgreSQL >= 16 (dịch vụ `airflow-db` trong Compose chỉ lưu metadata Airflow; cần tạo sẵn database đích cho kho dữ liệu, ví dụ `tmdb_warehouse`, với tài khoản có quyền tạo schema và bảng)
- TMDB API Read Access Token
- Python 3.12 (nếu chạy CLI hoặc kiểm thử cục bộ)

### Cài đặt

```powershell
git clone https://github.com/phamminhtoan-de/tmdb-elt-warehouse.git
cd tmdb-elt-warehouse
Copy-Item .env.example .env
```

Nếu chạy CLI cục bộ:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### Cấu hình biến môi trường

Điền các giá trị trong `.env` (tham khảo `.env.example`):

```env
API_BASE_URL=https://api.themoviedb.org/3
ACCESS_TOKEN=<tmdb_read_access_token>

DB_HOST=localhost
DB_PORT=5432
DB_NAME=tmdb_warehouse
DB_USER=<db_user>
DB_PASSWORD=<db_password>

MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=<minio_user>
MINIO_SECRET_KEY=<minio_password>
MINIO_BUCKET=tmdb-raw
MINIO_SECURE=false

WAREHOUSE_DB_NAME=tmdb_warehouse
AIRFLOW_WAREHOUSE_DB_HOST=host.docker.internal
AIRFLOW_DB_NAME=airflow
AIRFLOW_DB_USER=<airflow_db_user>
AIRFLOW_DB_PASSWORD=<airflow_db_password>
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=<admin_password>
AIRFLOW_FERNET_KEY=<fernet_key>
AIRFLOW_JWT_SECRET=<jwt_secret>
```

Có thể sinh nhanh `AIRFLOW_FERNET_KEY` và `AIRFLOW_JWT_SECRET`:

```powershell
python -c "import base64, secrets; print('AIRFLOW_FERNET_KEY=' + base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()); print('AIRFLOW_JWT_SECRET=' + secrets.token_hex(32))"
```

---

## 10. Hướng dẫn chạy & Giám sát (Execution & Monitoring)

### Cách 1: Chạy qua Apache Airflow + Docker Compose (Khuyến nghị)

```powershell
docker compose config --quiet
docker compose up -d --build
```

1. Mở Airflow tại <http://localhost:8080>, bật DAG `tmdb_elt_pipeline` (lịch chạy mặc định `0 0 * * *` UTC).
2. Trigger DAG với JSON mẫu:

```json
{"source": "api", "mode": "incremental", "entities": ["movie_genres", "movies"], "stop_after": "gold"}
```

3. Kiểm tra file `_SUCCESS` trên MinIO Console (<http://localhost:9001>) và trạng thái nạp trong `metadata.transform_log` (`target_layer = 'bronze'`).

### Cách 2: Chạy trực tiếp qua CLI cục bộ

Chỉ chạy đến tầng Bronze:

| Lệnh | Chức năng |
|------|-----------|
| `python -m src.cli extract [--entity <e>]` | Extract từ TMDB ra MinIO |
| `python -m src.cli load [--entity <e>]` | Tự quét MinIO, nạp các batch chưa `SUCCESS` |
| `python -m src.cli load --entity <e> --run-id <id1,id2>` | Nạp đúng các `run_id` chỉ định |
| `python -m src.cli all [--entity <e>] [--run-id <id>]` | Chạy nối tiếp extract và load |

### Giám sát & Nhật ký (Monitoring & Logging)

Chạy từ thư mục gốc dự án để xem chung log ingestion của Airflow và CLI. Lệnh `logs` chỉ đọc hai file log hiện tại, không chạy pipeline. Dùng `Ctrl+C` để ngừng theo dõi.

```bash
python -m src.cli logs -f
python -m src.cli logs --tail 100 --origin airflow
python -m src.cli logs --entity people --all-batches
python -m src.cli logs --level ERROR
python -m src.cli logs --run-id a8f1c2
```

- Terminal hiển thị giờ Việt Nam (UTC+7). Mặc định, lệnh hiển thị 30 sự kiện gần nhất sau khi lọc. Dùng `--tail 0 -f` để chỉ xem các sự kiện mới. Đặt biến môi trường `NO_COLOR` để tắt màu.
- Mỗi phiên có mã ngắn `run`. Bộ lọc `--run-id` nhận mã ngắn, `run_id` đầy đủ hoặc `dag_run_id`. Dùng ID đầy đủ để phân biệt các mã ngắn trùng nhau. Với Airflow, `run_id` dùng mã phiên DAG. Khi nạp lại dữ liệu cũ, `batch_id` xác định đợt dữ liệu gốc.
- Console hiển thị batch đầu tiên, mỗi 10 batch và tiến độ cuối. Tốc độ tính theo số ID thực sự xử lý trong phiên. File JSON Lines ghi từng batch và traceback khi có lỗi. `STOPPED` là dừng có kiểm soát. `FAILED` là lỗi.
- Với Airflow, `SUMMARY` của từng task ghi thời lượng riêng. Khi các task load thành công, `SUMMARY | bronze` ghi tổng số dòng và thời gian từ lúc bắt đầu task load đầu tiên tới lúc kết thúc task cuối cùng. Log scheduler và dbt vẫn xem trong Airflow.
- Compose gắn trực tiếp `dags/`, `src/` và các model, macro, test, cấu hình dbt vào Airflow ở chế độ chỉ đọc. Áp dụng thay đổi mount lần đầu bằng `docker compose up -d --no-deps airflow`. Khi đổi thư viện Python hoặc package dbt, chạy `docker compose up -d --build airflow`.

---

## 11. Kết quả & Hướng phát triển (Results & Future Improvements)

### Kết quả đầu ra

- Kho dữ liệu đầu-cuối vận hành hoàn chỉnh giữa **MinIO (`tmdb-raw`)** và **PostgreSQL** với đầy đủ các schema: `bronze`, `silver_stg`, `silver_int`, `gold_core`, `gold_analytics` và `metadata` (6 bảng vận hành & chất lượng dữ liệu).
- **27 model dbt** hoàn thiện từ làm sạch JSONB, khử trùng theo ngày đến Star Schema và **7 bảng báo cáo OBT** (`gold_analytics`), đi kèm cơ chế xuất dữ liệu vi phạm dạng Parquet lên `quarantine/` trên MinIO và bộ unit test offline bằng `unittest`.
- Ví dụ truy vấn 10 phim có ROI cao nhất:

```sql
SELECT title, release_year, budget, revenue, profit, round(roi * 100, 2) AS roi_pct
FROM gold_analytics.mart_revenue_analytics
WHERE budget > 0 AND revenue IS NOT NULL
ORDER BY roi DESC, movie_id
LIMIT 10;
```

### Hướng phát triển tiếp theo

- **Thiết lập CI/CD trên GitHub Actions**: Tự động chạy `unittest`, kiểm tra cú pháp DAG và biên dịch/test dbt khi có Pull Request.
- **Kết nối BI Dashboard & xuất bản dbt Docs**: Tích hợp trực tiếp các bảng `gold_analytics` với Metabase / Apache Superset / Power BI và tự động publish tài liệu dbt Docs.
- **Mở rộng cảnh báo vận hành**: Bổ sung webhook alert (Slack/Discord) khi task Airflow thất bại hoặc xuất hiện lỗi `FAIL`/`ERROR` trong `metadata.data_quality_results`.

---

## 12. Tài liệu tham khảo & Tác giả (References & Author)

### Tài liệu tham khảo

- [TMDB API Documentation](https://developer.themoviedb.org/docs/getting-started)
- [TMDB Daily ID Exports](https://developer.themoviedb.org/docs/daily-id-exports)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [dbt Core Documentation](https://docs.getdbt.com/docs/introduction)
- [MinIO Documentation](https://min.io/docs/minio/container/index.html)

### Tác giả

- **Tác giả:** Toan Pham (`phamminhtoan318@gmail.com`)
