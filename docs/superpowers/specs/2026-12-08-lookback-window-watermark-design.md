# Thiết kế: Lookback Window & Monotonic Watermark

## Mục tiêu & Lý do
- Thay thế cấu hình cắt khúc thủ công (`max_chunk_days`) bằng cơ chế **Lookback Window** cấu hình gọn qua `lookback_days` (mặc định `1`) trong `src/config/ingestion.yaml`.
- Lưu tệp metadata JSON của từng đợt Extract ngay cạnh file Parquet để khi Retry Extract hoặc Retry Load luôn giữ nguyên đúng `end_date` của đợt Extract ban đầu (không dùng ngày chạy hiện tại).
- Khóa **Watermark chỉ tiến, không lùi** trong cùng Database Transaction với bước Blind Append và `metadata.ingestion_batches`.

## Phạm vi & Ngoài phạm vi
- **Trong phạm vi:** `src/config/ingestion.yaml`, `src/sql/init_metadata_and_targets.sql`, `src/store.py`, `src/extract/extractor.py`, `src/tasks.py`, `src/load/loader.py`.
- **Ngoài phạm vi:** Giữ nguyên kiến trúc Blind Append + 0 index trên `bronze.*`, bảng `metadata.ingestion_batches`, Validation kỹ thuật và các chiến lược Extract (`full`, `incremental`, `cascading`).

## Ràng buộc
- Giờ UTC cố định toàn bộ pipeline.
- TMDB `/changes` giới hạn cứng tối đa **14 ngày/request** (vượt quá trả HTTP 400).
- `bronze.*`, `metadata.ingestion_batches` và `metadata.pipeline_watermarks` nằm cùng PostgreSQL nên bắt buộc `COMMIT`/`ROLLBACK` trong **1 transaction duy nhất**.
- Quy chuẩn mã nguồn hiện tại trong `src/`: Python 3.14 (`.venv`), không type hints, không comment thừa, commit kiểu atomic Conventional Commits.

## Các hướng tiếp cận đã cân nhắc
1. **Hướng 1 — Bỏ hẳn cắt khúc & báo lỗi khi >14 ngày:** Gọn nhưng phải backfill tay mỗi khi pipeline nghỉ dài ngày.
2. **Hướng 2 — Tự kẹp tối đa 14 ngày:** Không báo lỗi HTTP 400 nhưng có rủi ro sót dữ liệu âm thầm.
3. **Hướng 3 (Đã chọn) — Lookback Window gọn + lưới an toàn 14 ngày nội bộ:** Xóa `max_chunk_days` khỏi `ingestion.yaml`, chạy thường ngày ≤14 ngày chỉ gọi 1 khoảng duy nhất; nếu nghỉ dài >14 ngày thì tự chia khúc ≤14 ngày ngầm trong `extractor.py` để tránh HTTP 400 và không sót dữ liệu.

## Thiết kế chốt
1. **Config (`src/config/ingestion.yaml`):** Xóa `extract.incremental.max_chunk_days`; giữ `lookback_days: 1`, `initial_backfill_days: 1`; giữ tên chiến lược rút gọn `full` và `incremental`.
2. **DDL Watermark (`src/sql/init_metadata_and_targets.sql`):**
   - `metadata.pipeline_watermarks`: `entity TEXT PRIMARY KEY`, `sync_date DATE NOT NULL`, `sync_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`, `run_id TEXT NOT NULL`.
3. **Monotonic Watermark (`src/store.py`):**
   - `get_watermark(entity)` đọc cột `sync_date`.
   - `update_watermark(entity, sync_date, run_id, cur=None)` dùng `INSERT ... ON CONFLICT (entity) DO UPDATE SET sync_date = EXCLUDED.sync_date, sync_at = NOW(), run_id = EXCLUDED.run_id WHERE {schema}.pipeline_watermarks.sync_date IS NULL OR {schema}.pipeline_watermarks.sync_date < EXCLUDED.sync_date`.
4. **Cửa sổ ngày & Metadata JSON (`src/extract/extractor.py`):**
   - Cố định `end_date` theo đợt Extract: `parse_utc_date(end_date_override) or parse_utc_date(run_date_utc) or utc_today()`.
   - Tính `start_date`: từ `watermark_date - lookback_days` (khi `incremental` và có watermark), hoặc `end_date - (initial_backfill_days - 1)` (khi chưa có watermark hoặc `mode == "full"`).
   - Chia khúc ngầm theo hằng nội bộ `TMDB_MAX_CHANGES_WINDOW_DAYS = 14` khi cần.
   - Ghi atomic file `{entity}_metadata.json` ngay cạnh `{entity}.parquet` với nội dung:
     ```json
     {
       "run_id": "scheduled__2026-12-08",
       "entity": "movies",
       "start_date": "2026-12-07",
       "end_date": "2026-12-08"
     }
     ```
   - Cung cấp `extract_metadata_path(parquet_path)`, `write_extract_metadata(...)`, `read_extract_metadata(parquet_path)`.
5. **Retry dùng lại Metadata (`src/tasks.py` & `src/load/loader.py`):**
   - `run_extract_task`: khi tái sử dụng Parquet đã `COMPLETED`, đọc lại `start_date`/`end_date` từ `{entity}_metadata.json` cạnh file Parquet thay vì rơi về ngày hiện tại.
   - `run_load_task`: cho phép `synced_date=None` — tự đọc `end_date` từ `{entity}_metadata.json` cạnh `parquet_path` (nếu thiếu cả hai thì báo `ValueError`, tuyệt đối không rơi về `utc_today()`), rồi cập nhật Watermark trong cùng transaction Load.
