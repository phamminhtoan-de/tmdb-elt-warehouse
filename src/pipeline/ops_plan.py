from datetime import date
import re

VALID_MODES = ("incremental", "full")
VALID_RELOAD_SCOPES = ("pending_only", "specific_runs", "date_range", "all")
RUN_ID_RE = re.compile(r"^[A-Za-z0-9_.:=-]+$")


class PlanError(ValueError):
    pass


def parse_entities(raw, valid_entities):
    selected = []
    for item in raw or []:
        name = str(item).strip()
        if name and name not in selected:
            selected.append(name)
    if not selected:
        raise PlanError("Param 'entities' không được rỗng")
    invalid = [name for name in selected if name not in valid_entities]
    if invalid:
        raise PlanError(f"Entity không hợp lệ: {', '.join(invalid)}")
    return selected


def parse_date(value, name):
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise PlanError(f"Param '{name}' phải có dạng YYYY-MM-DD, nhận: {text!r}") from exc


def parse_run_id(value, name="run_id"):
    text = str(value or "").strip()
    if not RUN_ID_RE.match(text):
        raise PlanError(f"Param '{name}' chứa ký tự không hợp lệ: {text!r}")
    return text


def build_api_plan(params, plan, policy, stamp, run_date):
    mode = params.get("mode")
    if mode not in VALID_MODES:
        raise PlanError("mode bắt buộc là 'incremental' hoặc 'full'")
    start = parse_date(params.get("start_date"), "start_date")
    end = parse_date(params.get("end_date"), "end_date")
    if start and start > (end or date.fromisoformat(run_date)):
        raise PlanError("start_date phải <= end_date")
    if mode == "full":
        if start or end:
            raise PlanError("Full dùng Daily ID Exports. Chọn incremental để backfill theo ngày.")
        plan["update_watermark"] = False
    elif policy == "auto":
        plan["update_watermark"] = not (start or end)
    run_id = parse_run_id(params.get("run_id") or f"tmdb_{stamp}")
    if mode == "full" and params.get("force") and params.get("run_id"):
        run_id = f"{run_id}_{stamp}"
    plan.update(
        mode=mode, start_date=start and start.isoformat(), end_date=end and end.isoformat(),
        run_date=run_date, force=bool(params.get("force")),
        run_id=run_id,
    )
    return plan


def build_parquet_plan(params, plan, policy, stop):
    if stop == "extract":
        raise PlanError("Parquet không hỗ trợ stop_after=extract")
    scope = params.get("scope", "pending_only")
    if scope not in VALID_RELOAD_SCOPES:
        raise PlanError("scope không hợp lệ")
    replace = bool(params.get("replace"))
    if scope == "pending_only" and replace:
        raise PlanError("Chọn scope khác pending_only để replace")
    ids = []
    start = end = None
    if scope == "specific_runs":
        ids = list(dict.fromkeys(parse_run_id(r, "run_ids") for r in params.get("run_ids") or []))
        if not ids:
            raise PlanError("Thiếu run_ids")
    if scope == "date_range":
        start = parse_date(params.get("from_date"), "from_date")
        end = parse_date(params.get("to_date"), "to_date")
        if not (start or end) or (start and end and start > end):
            raise PlanError("Khoảng ngày quét không hợp lệ")
    synced = parse_date(params.get("synced_date"), "synced_date") if policy == "yes" else None
    plan.update(scope=scope, run_ids=ids, replace=replace, dry_run=bool(params.get("dry_run")),
                from_date=start and start.isoformat(), to_date=end and end.isoformat(),
                synced_date=synced and synced.isoformat())
    return plan


def build_plan(params, valid_entities, stamp, run_date):
    source = params.get("source", "api")
    stop = params.get("stop_after", "gold")
    policy = params.get("update_watermark", "auto")
    if source not in ("api", "parquet") or stop not in ("extract", "bronze", "silver", "gold"):
        raise PlanError("source hoặc stop_after không hợp lệ")
    if policy not in ("auto", "yes", "no"):
        raise PlanError("update_watermark phải là auto, yes hoặc no")
    plan = {
        "source": source, "stop_after": stop,
        "entities": parse_entities(params.get("entities", valid_entities), valid_entities),
        "update_watermark": policy == "yes", "dry_run": False,
    }
    if source == "api":
        return build_api_plan(params, plan, policy, stamp, run_date)
    return build_parquet_plan(params, plan, policy, stop)


def build_bronze_inputs(plan, outputs):
    items = list(outputs)
    expected = set(plan["entities"])
    received = {item["entity"] for item in items}
    if missing := expected - received:
        step = "extract_api" if plan["source"] == "api" else "scan_minio"
        tasks = ", ".join(f"raw_layer.{entity}.{step}" for entity in sorted(missing))
        raise PlanError(f"Thiếu XCom từ {tasks}. Kiểm tra và chạy lại các task này trước plan_bronze. "
                        "Mark Success thủ công không tạo kết quả XCom.")
    if unexpected := received - expected:
        raise PlanError(f"Nhận kết quả ngoài danh sách entity đã chọn: {sorted(unexpected)}")
    if plan["source"] == "parquet":
        found = {rid for item in items for rid in item["matched"]}
        missing = set(plan["run_ids"]) - found
        if missing:
            raise PlanError(f"Không tìm thấy run_id: {sorted(missing)}")
    if plan["dry_run"] or plan["stop_after"] == "extract":
        return []
    return [{"entity": i["entity"], "ids": i["ids"]} for i in items if i["ids"]]
