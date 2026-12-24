import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
from heapq import heappush, heappushpop
import json
import os
import signal
import sys
import threading
from pathlib import Path
import time

from src.config.settings import LOG_DIR
from src.logger import INGESTION_LOG_FILENAME, redact, render_event, short_id, show_progress
from src import runner
from src.runner import split_csv


def get_cli_exit_code(run_results):
    if isinstance(run_results, dict) and any(
        isinstance(item, dict) and item.get("status") in {"FAILED", "BUSY"}
        for item in run_results.values()
    ):
        return 1
    return 0


def parse_entities(raw_entities, config):
    run_order = list(config["pipeline"]["run_order"])
    if not raw_entities:
        return run_order

    selected = split_csv(raw_entities)
    if not selected:
        return run_order

    valid_entities = set(config["extract"]["entities"].keys()) | set(config["load"]["entities"].keys())
    invalid = [name for name in selected if name not in valid_entities]
    if invalid:
        raise ValueError(f"Entity không hợp lệ: {', '.join(invalid)}")
    return selected


def build_parser():
    entity_parser = argparse.ArgumentParser(add_help=False, argument_default=argparse.SUPPRESS)
    entity_parser.add_argument(
        "--entity",
        action="append",
        help="Tên entity cần chạy (lặp lại hoặc phân tách dấu phẩy; mặc định toàn bộ run_order).",
    )

    run_id_parser = argparse.ArgumentParser(add_help=False, argument_default=argparse.SUPPRESS)
    run_id_parser.add_argument(
        "--run-id",
        help="Load và all cần 1 --entity. Với logs, dùng mã phiên đầy đủ hoặc mã ngắn.",
    )

    parser = argparse.ArgumentParser(
        description="TMDB ELT Pipeline CLI (extract / load / all / logs).",
        parents=[entity_parser, run_id_parser],
    )
    subparsers = parser.add_subparsers(dest="command", help="Bước cần thực thi (mặc định: all)")
    subparsers.add_parser("all", parents=[entity_parser, run_id_parser], help="Chạy Extract rồi Load vào PostgreSQL.")
    subparsers.add_parser("extract", parents=[entity_parser], help="Chạy Extract từ TMDB API ra Parquet trên MinIO.")
    subparsers.add_parser("load", parents=[entity_parser, run_id_parser], help="Đọc các đợt Parquet từ MinIO vào PostgreSQL (mặc định tự quét batch pending).")
    logs = subparsers.add_parser("logs", parents=[entity_parser, run_id_parser],
                                 help="Xem log ingestion của CLI và Airflow theo thời gian.")
    logs.add_argument("-f", "--follow", action="store_true")
    logs.add_argument("--tail", type=int, default=30)
    logs.add_argument("--origin", type=str.upper, choices=("AIRFLOW", "CLI"))
    logs.add_argument("--level", type=str.upper, choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    logs.add_argument("--stage", type=str.upper,
                      help="Lọc theo stage (VD: PIPELINE, EXTRACT, LOAD, SILVER, GOLD, DQ, SUMMARY).")
    logs.add_argument("--all-batches", action="store_true")
    return parser


def legacy_event(line, origin):
    stamp, level, stage, message = line.split(" | ", 3)
    when = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
    message = redact(message).partition(r"\n")[0]
    fields = dict(part.split("=", 1) for part in message.split(" | ") if "=" in part)
    data = dict(timestamp=when.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                level=level.strip(), stage=stage.upper(), origin=origin, event=message)
    if "run_id" in fields:
        data.update(run_id=fields["run_id"], run_short=short_id(fields["run_id"]))
    if "status" in fields:
        for key in ("entity", "status", "reason", "phase", "target"):
            if key in fields:
                data[key] = fields[key]
        if "loaded" in fields:
            data["rows_loaded"] = int(fields["loaded"])
        if "progress" in fields and "percent" in fields:
            done, total = fields["progress"].split("/")
            data.update(processed=int(done), total=int(total), percent=float(fields["percent"].rstrip("%")))
        if "batch" in fields:
            data["batch"] = int(fields["batch"])
            if fields["status"] == "RUNNING":
                data.update(event="batch_processed", first_batch=data["batch"] == 1)
    elif fields.get("event") == "SUMMARY":
        data.update(stage="SUMMARY", command=fields.get("command", stage))
        for key in ("completed", "failed", "stopped", "skipped", "busy", "partial", "unstarted"):
            if key in fields:
                data[key] = int(fields[key])
        if "elapsed_s" in fields:
            data["duration_s"] = float(fields["elapsed_s"])
    return data


def _iter_events(stream, origin, remaining):
    invalid = 0
    while remaining > 0:
        raw = stream.readline(remaining)
        if not raw.endswith(b"\n"):
            # Leave the incomplete record for the next --follow poll.
            stream.seek(-len(raw), os.SEEK_CUR)
            break
        remaining -= len(raw)
        for line in raw.decode("utf8", errors="replace").splitlines():
            try:
                data = json.loads(line) if line.startswith("{") else legacy_event(line, origin)
            except ValueError:
                data = None
            if isinstance(data, dict) and all(isinstance(data.get(k), str)
                                              for k in ("timestamp", "level", "stage", "origin", "event")):
                yield data
            else:
                invalid += 1
    if invalid:
        print(f"Cảnh báo {origin}: bỏ qua {invalid} dòng log sai định dạng.", file=sys.stderr)


def read_events(path, position, origin, *, matches=None, tail=None):
    events = []
    try:
        with path.open("rb") as stream:
            stat = os.fstat(stream.fileno())
            inode, offset = position
            if stat.st_ino == inode and offset <= stat.st_size:
                stream.seek(offset)
            remaining = stat.st_size - stream.tell()
            for index, data in enumerate(_iter_events(stream, origin, remaining)):
                if tail == 0 or (matches and not matches(data)):
                    continue
                if tail is None:
                    events.append(data)
                    continue
                # Keep the latest matches per file, breaking timestamp ties by input order.
                item = (data["timestamp"], index, data)
                if len(events) < tail:
                    heappush(events, item)
                else:
                    heappushpop(events, item)
            position = (stat.st_ino, stream.tell())
    except FileNotFoundError:
        return position, []
    if tail is not None:
        events = [data for _, _, data in sorted(events)]
    return position, events


def view_logs(args):
    cli_dir = Path(os.getenv("TMDB_LOG_DIR") or LOG_DIR / "cli")
    paths = {LOG_DIR / INGESTION_LOG_FILENAME: "AIRFLOW", cli_dir / INGESTION_LOG_FILENAME: "CLI"}
    positions = dict.fromkeys(paths, (None, 0))
    denied = set()
    entities = split_csv(args.entity)

    def matches(data):
        if args.origin and data["origin"] != args.origin:
            return False
        if args.level and data["level"] != args.level:
            return False
        if args.stage and data["stage"] != args.stage:
            return False
        if entities and data.get("entity") not in entities and data.get("model") not in entities:
            return False
        if args.run_id and args.run_id not in (
            data.get("run_id"), data.get("run_short"), data.get("dag_run_id"), data.get("batch_id")
        ):
            return False
        return args.all_batches or show_progress(data)

    tail = args.tail
    color = sys.stdout.isatty() and "NO_COLOR" not in os.environ
    while True:
        rows = []
        for path, origin in paths.items():
            try:
                positions[path], events = read_events(path, positions[path], origin, matches=matches, tail=tail)
            except PermissionError:
                if path not in denied:
                    print(f"Cảnh báo {origin}: không có quyền đọc {path}.", file=sys.stderr)
                    denied.add(path)
                continue
            denied.discard(path)
            rows.extend(events)
        rows.sort(key=lambda row: row["timestamp"])
        if tail is not None:
            rows = rows[-tail:] if tail else []
            tail = None
        invalid = 0
        for row in rows:
            try:
                line = render_event(row, color=color, merged=True)
            except (KeyError, ValueError, TypeError, ZeroDivisionError, OverflowError):
                invalid += 1
                continue
            print(line, flush=True)
        if invalid:
            print(f"Cảnh báo: không thể hiển thị {invalid} dòng log.", file=sys.stderr)
        if not args.follow:
            return
        time.sleep(0.5)


@contextmanager
def stop_on_interrupt():
    stop_event = threading.Event()
    if threading.current_thread() is not threading.main_thread():
        yield stop_event.is_set
        return

    previous = {}

    def handle_stop(signum, frame):
        if stop_event.is_set():
            raise KeyboardInterrupt
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        previous[sig] = signal.getsignal(sig)
        signal.signal(sig, handle_stop)
    try:
        yield stop_event.is_set
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def main(argv=None):
    parser = build_parser()
    defaults = argparse.Namespace(entity=None, run_id=None, command=None)
    args = parser.parse_args(argv, namespace=defaults)
    command = args.command or "all"

    if command == "logs":
        if args.tail < 0:
            parser.error("--tail phải >= 0.")
        try:
            return view_logs(args)
        except KeyboardInterrupt:
            return

    config = runner.load_ingestion_config()
    entities = parse_entities(args.entity, config)

    if command == "extract":
        if args.run_id is not None:
            parser.error("Lệnh 'extract' không hỗ trợ --run-id.")
        with stop_on_interrupt() as should_stop:
            return runner.execute_pipeline(
                "extract", entities, runner.Options(should_stop=should_stop), config=config
            )

    if command == "load":
        if args.run_id is None:
            return runner.execute_pipeline("load", entities, runner.Options(), config=config, planned_ids=None)
        if not args.entity or len(entities) != 1:
            parser.error("Khi dùng --run-id với 'load', bắt buộc truyền đúng 1 --entity.")
        run_ids = split_csv([args.run_id])
        if not run_ids:
            parser.error("Tham số --run-id không được rỗng.")
        return runner.execute_pipeline("load", entities, runner.Options(), config=config, planned_ids=run_ids)

    if args.run_id is not None:
        if not args.entity or len(entities) != 1:
            parser.error("Khi dùng --run-id với 'all', bắt buộc truyền đúng 1 --entity.")
        run_id = args.run_id.strip()
        if not run_id:
            parser.error("Tham số --run-id không được rỗng.")
        if "," in run_id:
            parser.error("Lệnh 'all' chỉ nhận 1 --run-id.")
    else:
        run_id = None
    with stop_on_interrupt() as should_stop:
        return runner.execute_pipeline(
            "all", entities, runner.Options(run_id=run_id, should_stop=should_stop), config=config
        )


if __name__ == "__main__":
    os.environ.setdefault("TMDB_LOG_DIR", str(LOG_DIR / "cli"))
    try:
        run_results = main()
    except Exception as exc:
        message = redact(str(exc)).partition("\n")[0]
        sys.exit(f"{type(exc).__name__} | {message}")
    sys.exit(get_cli_exit_code(run_results))
