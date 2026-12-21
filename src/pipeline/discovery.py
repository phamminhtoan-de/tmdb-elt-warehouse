import re
from urllib.parse import unquote

from src.extract.minio_writer import run_prefix

_RUN_KEY_RE = re.compile(r"^(?P<entity>[^/]+)/run_id=(?P<run_id>[^/]+)/_SUCCESS$")


def split_csv(values):
    """Chuẩn hoá giá trị lặp/phân tách dấu phẩy thành danh sách không trùng, giữ thứ tự."""
    items = []
    for raw in values or []:
        for part in str(raw).split(","):
            name = part.strip()
            if name and name not in items:
                items.append(name)
    return items


def discover_runs(storage, entity, run_ids=None, from_date=None, to_date=None):
    """Quét MinIO tìm các run đã extract xong (có `_SUCCESS`) của entity.

    Nguồn sự thật là MinIO nên chạy được cả khi metadata DB bị mất. Bộ lọc ngày dựa vào
    thời điểm ghi marker `_SUCCESS` (UTC) vì manifest không lưu cửa sổ extract.
    Kết quả sắp xếp từ cũ đến mới.
    """
    wanted = set(run_ids or [])
    items = []
    for key, last_modified in storage.list_success_markers(f"{entity}/"):
        match = _RUN_KEY_RE.match(key)
        if match is None or match.group("entity") != entity:
            continue
        run_id = unquote(match.group("run_id"))
        if wanted and run_id not in wanted:
            continue
        modified_date = last_modified.date() if last_modified is not None else None
        if from_date is not None and (modified_date is None or modified_date < from_date):
            continue
        if to_date is not None and (modified_date is None or modified_date > to_date):
            continue
        items.append(
            {
                "entity": entity,
                "run_id": run_id,
                "parquet_path": storage.build_uri(run_prefix(entity, run_id)),
                "end_date": None,
                "last_modified": last_modified,
            }
        )
    items.sort(key=lambda item: (item["last_modified"] is None, item["last_modified"], item["run_id"]))
    return items
