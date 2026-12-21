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

DAG duy nhất `tmdb_elt_pipeline` chạy lúc 00:00 UTC (07:00 Việt Nam), mặc định dùng API incremental cho mọi entity đến Gold. DAG khởi tạo ở trạng thái tạm dừng. Sau khi cập nhật code, chạy `docker compose up -d --build airflow` và bật DAG mới trên Airflow. Lịch sử ba DAG cũ vẫn thuộc các ID cũ.

Airflow gọi hàm Python trong `src/pipeline/runner.py` bằng môi trường `/opt/venvs/pipeline`. CLI chỉ dùng để chạy thủ công đến Bronze. Cả hai dùng chung khóa theo entity và logic kết nối lại. Airflow thử lại từng task tối đa hai lần, cách nhau hai phút. Mỗi lần chỉ chạy một DAG run, giới hạn 12 giờ.

### Trigger DAG

Chọn `source`, `entities` và `stop_after`. Các tham số của nguồn còn lại được bỏ qua. Ví dụ JSON khi trigger thủ công

```json
{"source":"api","entities":["movies","tv"],"start_date":"2026-12-01","end_date":"2026-12-07","stop_after":"extract"}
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
| `mode` | API mặc định `incremental`. Với movies, tv, people, `full` bỏ qua watermark nhưng vẫn đọc API changes theo khoảng ngày. Nếu thiếu ngày bắt đầu, full dùng `initial_backfill_days` (hiện là 1 ngày). Movie genres luôn lấy toàn bộ. |
| `start_date`, `end_date` | Đặt một trong hai ngày UTC để backfill. Có thể chỉ định `run_id` hoặc dùng ID tự sinh. `force=true` xóa checkpoint và marker trước extract, thay thế batch khi load. Retry extract dùng lại checkpoint. |
| `scope` | Parquet mặc định `pending_only`. `specific_runs` lọc theo `run_ids`, mỗi ID phải xuất hiện ở ít nhất một entity đã chọn. `date_range` lọc theo ngày ghi marker UTC, gồm cả hai đầu `from_date`, `to_date`. `all` quét mọi run hoàn tất. |
| `replace` | Mặc định bỏ qua batch SUCCESS. Bật để thay thế từng batch trong transaction, trừ phạm vi `pending_only`. |
| `dry_run` | Parquet mặc định **false**. Bật để kiểm tra manifest và xem log nạp/bỏ qua. Không chạy init, ghi DB hay chạy dbt. |
| `update_watermark` | `auto` chỉ cập nhật với API incremental không chỉ định ngày. Chọn `no` hoặc `yes` để ghi đè. Parquet với `yes` dùng ngày kết thúc từ checkpoint hoặc `synced_date` nhập thủ công. Không lùi watermark hoặc cập nhật khi còn ID chưa xử lý. |

Airflow quét các marker `_SUCCESS` theo entity, đối chiếu trạng thái trong PostgreSQL và chỉ chuyển ID batch qua XCom. Nếu không có batch cần nạp, DAG kết thúc thành công và bỏ qua dbt. Lỗi ở một entity chặn tầng tiếp theo. Khi có dữ liệu được nạp, Silver chạy đủ 11 model và Gold chạy đủ 16 model nếu được chọn, kể cả khi chỉ nạp một entity vì các model dùng chung dữ liệu.

- **Các task entrypoint cho Airflow / orchestrator (`src/pipeline/tasks.py`):**
  - `init_db_task()`: khởi tạo schema/bảng `metadata.*`, `bronze.*` và bucket MinIO.
  - `run_extract_task(entity, run_id, ..., force=False)`: chạy extract (hoặc tái sử dụng dataset đã `COMPLETED`, trừ khi `force`) cho 1 entity.
  - `run_load_task(entity, run_id, parquet_path, synced_date=..., replace=False, update_watermark=True)`: nạp Parquet từ MinIO vào Postgres Bronze và cập nhật watermark khi không còn `remaining_ids`.

> Lưu ý trên Windows PowerShell: nếu log tiếng Việt hiển thị sai dấu, chạy `$env:PYTHONUTF8=1` trước khi thực thi.
