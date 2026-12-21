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

- **Chạy local qua CLI (`main.py`):**
  ```powershell
  # Chạy đầy đủ Extract -> Load cho toàn bộ entity trong run_order
  python main.py
  python main.py all

  # Chỉ khởi tạo schema/bảng DB và bucket MinIO
  python main.py init

  # Chỉ chạy Extract (hỗ trợ lọc entity, mode, cửa sổ ngày)
  python main.py extract --entity movies,tv --mode incremental --start-date 2026-12-01 --end-date 2026-12-08

  # Chỉ chạy Load từ MinIO vào PostgreSQL (tự tra parquet_path từ checkpoint theo run_id)
  python main.py load --run-id run_2026-12-14T120000Z --entity movies

  # Hoặc nạp toàn bộ các bản extract cũ đã COMPLETED nhưng chưa load SUCCESS vào DB
  python main.py load --all-pending
  ```
- **Các task entrypoint cho Airflow / orchestrator (`src/pipeline/tasks.py`):**
  - `init_db_task()`: khởi tạo schema/bảng `metadata.*`, `bronze.*` và bucket MinIO.
  - `run_extract_task(entity, run_id, ...)`: chạy extract (hoặc tái sử dụng dataset đã `COMPLETED`) cho 1 entity.
  - `run_load_task(entity, run_id, parquet_path, synced_date=...)`: nạp Parquet từ MinIO vào Postgres Bronze và cập nhật watermark khi không còn `remaining_ids`.

> Lưu ý trên Windows PowerShell: nếu log tiếng Việt hiển thị sai dấu, chạy `$env:PYTHONUTF8=1` trước khi thực thi.
