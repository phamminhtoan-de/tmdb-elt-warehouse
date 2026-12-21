# TMDB ELT Warehouse

Pipeline ELT thu thập dữ liệu từ TMDB API (`movie_genres`, `movies`, `tv`, `people`), lưu tạm dạng Parquet trên MinIO theo từng `run_id` và nạp append-only vào tầng `bronze` của PostgreSQL kèm quản lý checkpoint & watermark trong schema `metadata`.

## Kiến trúc & Dòng dữ liệu

1. **Extract (`src/extract/`)**:
   - Entity `full` (`movie_genres`): gọi API lấy toàn bộ danh sách thể loại.
   - Entity `incremental` (`movies`, `tv`, `people`): đọc watermark từ `metadata.pipeline_watermarks`, tính cửa sổ ngày (chia chunk tối đa 14 ngày theo giới hạn TMDB `/changes`), lấy danh sách ID thay đổi và gọi API chi tiết song song có rate-limit & retry.
   - Nếu bật `max_ids_per_run` và số ID vượt giới hạn, phần ID chưa xử lý được lưu vào `<entity>/run_id=<run_id>/remaining_ids.json` trên MinIO kèm checkpoint `phase='remaining_ids', status='IN_PROGRESS'` để các lần chạy sau drain tiếp mà chưa advance watermark.
   - Ghi dữ liệu dạng Parquet (`part-00001.parquet`, ...) và manifest `_SUCCESS` lên MinIO.
2. **Load (`src/load/`)**:
   - Đọc manifest `_SUCCESS` và các file Parquet từ MinIO, khóa batch theo `(batch_id, entity)` trong `metadata.ingestion_batches` để chống nạp trùng.
   - Nạp dữ liệu vào các bảng `bronze.*` (append-only; việc khử trùng theo `id` và `extracted_at` thực hiện ở tầng Silver/dbt).
   - Cập nhật watermark khi toàn bộ ID của cửa sổ đã được xử lý xong (`remaining_ids` không còn `IN_PROGRESS`).

## Chuẩn bị môi trường

1. Tạo file `.env` từ mẫu:
   ```powershell
   Copy-Item .env.example .env
   ```
   Điền đầy đủ `ACCESS_TOKEN`, thông tin PostgreSQL (`DB_*`), và thông tin MinIO (`MINIO_*`, bao gồm `MINIO_ROOT_USER` và `MINIO_ROOT_PASSWORD`).

2. Khởi động MinIO bằng Docker Compose:
   ```powershell
   docker compose up -d
   ```

3. Tạo virtualenv và cài dependencies:
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```

## Cách chạy

- **Chạy thủ công từ thư mục gốc qua `src/cli.py`**
  ```powershell
  # Chạy đầy đủ Extract -> Load cho toàn bộ entity trong run_order
  python -m src.cli
  python -m src.cli all

  # Chỉ khởi tạo schema/bảng DB và bucket MinIO
  python -m src.cli init

  # Chỉ chạy Extract (hỗ trợ lọc entity, mode, cửa sổ ngày)
  python -m src.cli extract --entity movies,tv --mode incremental --start-date 2026-12-01 --end-date 2026-12-08

  # Chỉ chạy Load từ MinIO vào PostgreSQL (tự tra parquet_path từ checkpoint theo run_id)
  python -m src.cli load --run-id run_2026-12-14T120000Z --entity movies

  # Hoặc nạp toàn bộ các bản extract cũ đã COMPLETED nhưng chưa load SUCCESS vào DB
  python -m src.cli load --all-pending

  # Extract lại qua API dù run_id đã COMPLETED (xoá checkpoint + _SUCCESS cũ), nạp lại bằng replace
  python -m src.cli all --entity movies --run-id tmdb_bf_manual --start-date 2026-11-01 --end-date 2026-11-03 --force --no-watermark

  # Replay từ MinIO (quét marker _SUCCESS, không cần checkpoint, vẫn cần kết nối PostgreSQL). Xem trước bằng --dry-run
  python -m src.cli load --discover-from-minio --entity movies --dry-run
  python -m src.cli load --discover-from-minio --entity movies --run-id run_a,run_b --replace
  python -m src.cli load --discover-from-minio --from-date 2026-12-01 --to-date 2026-12-07 --replace
  ```
  - `--replace`: xoá dòng `bronze.*` theo `batch_id` rồi nạp lại trong 1 transaction (idempotent); lỗi giữa chừng thì rollback, giữ nguyên dữ liệu cũ.
  - `--discover-from-minio` chỉ cập nhật watermark khi truyền `--synced-date`; `--from-date/--to-date` lọc theo ngày ghi `_SUCCESS` (UTC).
  - Nếu bronze còn dữ liệu của run nhưng mất metadata `ingestion_batches`, nạp không `--replace` sẽ bị đối soát số dòng chặn (không sinh trùng).

## Airflow

DAG duy nhất `tmdb_elt_pipeline` chạy lúc 00:00 UTC (07:00 Việt Nam), mặc định dùng API cho mọi entity đến Gold. DAG khởi tạo ở trạng thái tạm dừng. Sau khi cập nhật code, chạy `docker compose up -d --build airflow` và bật DAG mới trên Airflow. Lịch sử ba DAG cũ vẫn thuộc các ID cũ.

Lịch tự động và form **Trigger DAG** lấy `mode` từ `extract.default_mode` trong `src/config/ingestion.yaml`. Docker Compose gắn file này ở chế độ chỉ đọc. Khi chỉ đổi YAML, chờ Airflow nạp lại DAG để nhận giá trị mới. Đặt `incremental` để lấy thay đổi hằng ngày hoặc `full` để quét toàn bộ ID. Giữ `strategy: incremental` cho `movies`, `tv` và `people` ở cả hai chế độ để các entity này dùng đúng API.

Airflow gọi trực tiếp các hàm Python trong `src/pipeline/runner.py`. Task extract chạy trong worker Airflow để đọc Variable giữa các batch. Init, scan và load dùng `/opt/venvs/pipeline`. Chạy `docker compose up -d --build airflow` sau khi cập nhật image. CLI chỉ dùng để chạy thủ công đến Bronze.

### Lấy toàn bộ ID, dừng và chạy tiếp

1. Trong **Trigger DAG**, chọn `source=api`, `mode=full`, để trống `run_id` và hai ngày. Chọn `stop_after=gold` nếu muốn chạy đủ các tầng. Ví dụ

   ```json
   {"source":"api","mode":"full","entities":["movies","tv","people","movie_genres"],"force":false,"stop_after":"gold"}
   ```

2. Khi cần dừng, vào **Admin → Variables**, đặt `tmdb_extract_stop` thành `true`. DAG tạo biến này trong lần chạy full đầu tiên. Mỗi bảng hoàn tất part đang lấy (mặc định 100 ID), xác minh Parquet rồi ghi `_SUCCESS` cho phần đã xong. Bảng chưa có part nào sẽ không tạo batch rỗng. Sau khi tất cả task extract kết thúc, DAG đặt lại biến về `false`. Nếu không có lỗi, DAG nạp các batch chưa nạp của danh sách hiện tại theo `stop_after`. Bấm Pause DAG hoặc hủy task sẽ không thực hiện quy trình STOP này.
3. Trigger lại với `force=false` để tiếp tục từ vị trí kế tiếp. Khi đã hết ID, chọn `force=true` để tải danh sách mới. Khi dùng force, tên `run_id` tùy chỉnh được thêm hậu tố thời gian để giữ nguyên dữ liệu cũ. Sau khi STOP hoặc hoàn tất, một đợt mới cần ID mới. Để trống cho hệ thống tự tạo.

CLI chạy cùng logic cho từng entity tuần tự. Nhấn **Ctrl+C** một lần để kết thúc sau part hiện tại. Lệnh `extract` dừng ở MinIO. Lệnh `all` nạp Bronze sau khi các bước extract đã chạy thành công.

```powershell
python -m src.cli extract --mode full --entity movies
python -m src.cli all --mode full --entity movies
python -m src.cli all --mode full --entity movies --force
```

Full lấy các file chuẩn [TMDB Daily ID Exports](https://developer.themoviedb.org/docs/daily-id-exports) của movies, tv và people, thử ngày UTC hôm trước nếu file hôm nay trả 404. Movie genres dùng API danh sách. Hệ thống lọc ID có `adult=true`, xếp popularity giảm dần rồi ID tăng dần, và lưu thứ tự này theo trang trong thư mục `<entity>/run_id=.../` trên MinIO. Giữ các file `full_ids.json` và `ids-*.json` của run đầu tiên cho đến khi quét xong. Cột `chunk_index` của phase `full_ids` trong `metadata.pipeline_checkpoints` là vị trí bắt đầu khi đang chạy, vị trí tiếp tục khi đã đóng đợt. Nếu lỗi, lần thử sau dùng lại các part đã ghi thành công. Full không cập nhật watermark incremental, kể cả khi nạp lại từ MinIO.

Airflow cho phép tối đa hai DAG run để phiên full nhường tài nguyên cho lịch daily. Tránh trigger thêm một phiên thủ công khi DAG đang chạy. Sensor full kiểm tra STOP sau từng part và nhường worker sau khoảng 4 phút xử lý hoặc khi có run khác. Trạng thái `up_for_reschedule` chưa kết thúc extract. Mỗi lượt có timeout 30 phút, sensor có giới hạn 365 ngày. Mỗi task được thử lại tối đa hai lần, cách nhau hai phút. Với 5 request/giây mỗi entity, một triệu ID cần ít nhất khoảng 56 giờ. Nên thử một entity và dừng sau vài part để kiểm tra dung lượng trước.

### Xem từng bảng trong Graph

Mở tầng rồi mở nhóm mang tên bảng để xem trạng thái, log và retry từng task. Ví dụ với dữ liệu phim

| Tầng | Đường dẫn đến task |
|---|---|
| Raw | `raw_layer → movies → prepare_api → extract_api` hoặc `raw_layer → movies → scan_minio` |
| Bronze | `bronze_layer → movies → load_bronze` |
| Silver | `silver_layer → silver_staging → stg_movies → dbt_build` |
| Gold | `gold_layer → gold_core → dim_movie → dbt_build` |

Raw và Bronze tạo nhóm theo `pipeline.run_order` trong `ingestion.yaml`. Bảng ngoài danh sách chọn vẫn hiện trong Graph với trạng thái `skipped`. Silver và Gold giữ các nhóm staging, intermediate, core và analytics. Mỗi model có một nhóm riêng chứa lệnh `dbt build` để chạy model cùng các kiểm thử liên quan.

### Trigger DAG

Chọn `source`, `entities` và `stop_after`. Các tham số của nguồn còn lại được bỏ qua. Ví dụ JSON khi trigger thủ công

```json
{"source":"api","mode":"incremental","entities":["movies","tv"],"start_date":"2026-12-01","end_date":"2026-12-07","stop_after":"extract"}
```

```json
{"source":"parquet","scope":"pending_only","dry_run":true}
```

```json
{"source":"parquet","entities":["movies"],"scope":"specific_runs","run_ids":["run_a","run_b"],"replace":true,"stop_after":"bronze"}
```

| Tham số | Cách dùng |
|---|---|
| `stop_after` | `extract` chỉ dành cho API. Cả hai nguồn hỗ trợ `bronze`, `silver` và `gold` (mặc định). |
| `mode` | Mặc định theo `extract.default_mode`. Có thể chọn lại khi trigger thủ công. `incremental` dùng Changes API. `full` dùng Daily ID Exports, không nhận khoảng ngày. |
| `start_date`, `end_date` | Với incremental, đặt một trong hai ngày UTC để backfill. Có thể chỉ định `run_id` hoặc dùng ID tự sinh. `force=true` xóa checkpoint và marker trước extract, thay thế batch khi load. Retry extract dùng lại checkpoint. |
| `scope` | Parquet mặc định `pending_only`. `specific_runs` lọc theo `run_ids`, mỗi ID phải xuất hiện ở ít nhất một entity đã chọn. `date_range` lọc theo ngày ghi marker UTC, gồm cả hai đầu `from_date`, `to_date`. `all` quét mọi run hoàn tất. |
| `replace` | Mặc định bỏ qua batch SUCCESS. Bật để thay thế từng batch trong transaction, trừ phạm vi `pending_only`. |
| `dry_run` | Parquet mặc định **false**. Bật để kiểm tra manifest và xem log nạp/bỏ qua. Không chạy init, ghi DB hay chạy dbt. |
| `update_watermark` | `auto` chỉ cập nhật với API incremental không chỉ định ngày. Chọn `no` hoặc `yes` để ghi đè cho dữ liệu incremental. Parquet với `yes` dùng ngày kết thúc từ checkpoint hoặc `synced_date` nhập thủ công. Không lùi watermark hoặc cập nhật khi còn ID chưa xử lý. |

Airflow quét các marker `_SUCCESS` theo entity, đối chiếu trạng thái trong PostgreSQL và chỉ chuyển ID batch qua XCom. Nếu không có batch cần nạp, DAG kết thúc thành công và bỏ qua dbt. Lỗi ở một entity chặn tầng tiếp theo. Khi có dữ liệu được nạp, Silver chạy đủ 11 model và Gold chạy đủ 16 model nếu được chọn, kể cả khi chỉ nạp một entity vì các model dùng chung dữ liệu.

- **Các task entrypoint cho Airflow / orchestrator (`src/pipeline/tasks.py`):**
  - `init_db_task()`: khởi tạo schema/bảng `metadata.*`, `bronze.*` và bucket MinIO.
  - `run_extract_task(entity, run_id, ..., force=False)`: chạy extract (hoặc tái sử dụng dataset đã `COMPLETED`, trừ khi `force`) cho 1 entity.
  - `run_load_task(entity, run_id, parquet_path, synced_date=..., replace=False, update_watermark=True)`: nạp Parquet từ MinIO vào Postgres Bronze và cập nhật watermark khi không còn `remaining_ids`.

> Lưu ý trên Windows PowerShell: nếu log tiếng Việt hiển thị sai dấu, chạy `$env:PYTHONUTF8=1` trước khi thực thi.

### Theo dõi tiến độ ingestion

| Nguồn | File mặc định |
| --- | --- |
| Airflow trong Docker Compose | `logs/ingestion.log` |
| CLI chạy bằng `python -m src.cli` | `logs/cli/ingestion.log` |
| Test tích hợp | Thư mục tạm, tự dọn sau mỗi module |

Đọc log Airflow của riêng bảng phim trong PowerShell bằng lệnh sau.

```powershell
Get-Content .\logs\ingestion.log -Encoding utf8 -Tail 100 -Wait | Select-String 'entity=movies'
```

Với full extract, `progress` và `percent` tính trên danh sách ID đã cố định.
`elapsed_s` tính bằng giây từ đầu lượt xử lý hiện tại và bắt đầu lại khi sensor chạy lượt tiếp theo.
`DEFERRED` nghĩa là nhường lượt, `RESUMED` là tiếp tục từ checkpoint, `STOPPED` là dừng sớm.
Chỉ khi xử lý hết ID và hoàn tất checkpoint, full extract mới ghi `COMPLETED`.
Dòng `event=SUMMARY` đếm riêng số lượt hoàn tất, nhường lượt và dừng.

Mỗi bản ghi trong file chiếm một dòng. Ký tự xuống dòng trong lỗi được ghi thành `\n`.
Các tiến trình cùng hệ điều hành dùng file `.lock` khi ghi và xoay log.
Có thể đặt `TMDB_LOG_DIR` trước khi chạy để đổi thư mục. Hãy giữ đường dẫn riêng cho CLI Windows và Airflow Linux vì hai hệ điều hành sử dụng cơ chế khóa khác nhau.
