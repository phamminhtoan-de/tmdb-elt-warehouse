import argparse
import sys

from src.extract.extractor import parse_utc_date
from src.pipeline import runner


def get_cli_exit_code(run_results):
    if isinstance(run_results, dict) and any(
        isinstance(item, dict) and item.get("status") in {"FAILED", "BUSY"}
        for item in run_results.values()
    ):
        return 1
    return 0


def _parse_entities(raw_entities, config):
    run_order = list(config["pipeline"]["run_order"])
    if not raw_entities:
        return run_order

    selected = []
    for item in raw_entities:
        for part in str(item).split(","):
            name = part.strip()
            if name and name not in selected:
                selected.append(name)

    if not selected:
        return run_order

    valid_entities = set(config["extract"]["entities"].keys()) | set(config["load"]["entities"].keys())
    invalid = [name for name in selected if name not in valid_entities]
    if invalid:
        raise ValueError(f"Entity không hợp lệ: {', '.join(invalid)}")
    return selected


def build_parser():
    common = argparse.ArgumentParser(add_help=False, argument_default=argparse.SUPPRESS)
    common.add_argument(
        "--entity",
        action="append",
        help="Tên entity cần chạy (lặp lại hoặc phân tách dấu phẩy, mặc định chạy toàn bộ run_order).",
    )
    common.add_argument(
        "--run-id",
        help="Run ID dùng cho extract/load (bắt buộc với lệnh load; mặc định tự sinh với extract/all).",
    )
    common.add_argument(
        "--run-date",
        help="Ngày chạy UTC (YYYY-MM-DD), mặc định là ngày UTC hôm nay.",
    )
    common.add_argument(
        "--mode",
        choices=["incremental", "full"],
        help="Chế độ extract (incremental hoặc full), mặc định theo ingestion.yaml.",
    )
    common.add_argument(
        "--start-date",
        help="Ghi đè ngày bắt đầu cửa sổ extract (YYYY-MM-DD UTC).",
    )
    common.add_argument(
        "--end-date",
        help="Ghi đè ngày kết thúc cửa sổ extract (YYYY-MM-DD UTC).",
    )
    common.add_argument(
        "--parquet-path",
        help="MinIO URI (s3://...) cho lệnh load (chỉ dùng khi load 1 entity; mặc định tra từ checkpoint).",
    )
    common.add_argument(
        "--synced-date",
        help="Ghi đè ngày watermark (YYYY-MM-DD UTC) cho lệnh load.",
    )
    common.add_argument(
        "--all-pending",
        action="store_true",
        help="Nạp toàn bộ các bản extract COMPLETED chưa được load SUCCESS vào DB (chỉ dùng với lệnh load).",
    )
    common.add_argument(
        "--force",
        action="store_true",
        help="Extract lại qua API dù run_id đã COMPLETED: xoá checkpoint + _SUCCESS cũ (extract/all). "
        "Với lệnh all sẽ tự bật --replace khi nạp.",
    )
    common.add_argument(
        "--replace",
        action="store_true",
        help="Nạp lại batch đã SUCCESS: xoá dòng bronze theo batch_id rồi nạp lại trong 1 transaction (load/all).",
    )
    common.add_argument(
        "--dry-run",
        action="store_true",
        help="Chỉ liệt kê run/Parquet sẽ nạp, không ghi DB (load với --all-pending hoặc --discover-from-minio).",
    )
    common.add_argument(
        "--discover-from-minio",
        action="store_true",
        help="Quét MinIO (marker _SUCCESS) làm nguồn danh sách run để load, không cần metadata DB. "
        "--run-id nhận danh sách phân tách dấu phẩy để lọc. Mặc định không đụng watermark trừ khi có --synced-date.",
    )
    common.add_argument(
        "--from-date",
        help="Với --discover-from-minio: chỉ lấy run có _SUCCESS ghi từ ngày này (YYYY-MM-DD UTC).",
    )
    common.add_argument(
        "--to-date",
        help="Với --discover-from-minio: chỉ lấy run có _SUCCESS ghi đến ngày này (YYYY-MM-DD UTC).",
    )
    common.add_argument(
        "--no-watermark",
        action="store_true",
        help="Không cập nhật watermark sau khi load (load/all), dùng cho backfill/replay.",
    )

    parser = argparse.ArgumentParser(
        description="TMDB ELT Pipeline CLI (init / extract / load / all).",
        parents=[common],
    )
    subparsers = parser.add_subparsers(dest="command", help="Bước cần thực thi (mặc định: all)")
    subparsers.add_parser("all", parents=[common], help="Chạy Extract rồi Load vào PostgreSQL.")
    subparsers.add_parser("extract", parents=[common], help="Chỉ chạy Extract từ TMDB lên MinIO.")
    subparsers.add_parser("load", parents=[common], help="Chỉ chạy Load từ MinIO vào PostgreSQL.")
    subparsers.add_parser("init", parents=[common], help="Khởi tạo schema/bảng DB và bucket MinIO.")
    return parser


def main(argv=None):
    parser = build_parser()
    defaults = argparse.Namespace(entity=None, **vars(runner.Options()))
    args = parser.parse_args(argv, namespace=defaults)
    command = args.command or "all"

    config = runner.load_ingestion_config()

    entities = _parse_entities(args.entity, config)

    if args.all_pending and command != "load":
        parser.error("--all-pending chỉ dùng với lệnh 'load'.")
    if args.discover_from_minio and command != "load":
        parser.error("--discover-from-minio chỉ dùng với lệnh 'load'.")
    if args.discover_from_minio and (args.all_pending or args.parquet_path):
        parser.error("--discover-from-minio không dùng chung với --all-pending hoặc --parquet-path.")
    if (args.from_date or args.to_date) and not args.discover_from_minio:
        parser.error("--from-date/--to-date chỉ dùng với --discover-from-minio.")
    if args.dry_run and not (command == "load" and (args.all_pending or args.discover_from_minio)):
        parser.error("--dry-run chỉ dùng với 'load' kèm --all-pending hoặc --discover-from-minio.")
    if args.force and command not in {"extract", "all"}:
        parser.error("--force chỉ dùng với lệnh 'extract' hoặc 'all'.")
    if (args.replace or args.no_watermark) and command not in {"load", "all"}:
        parser.error("--replace/--no-watermark chỉ dùng với lệnh 'load' hoặc 'all'.")
    if command == "load":
        if args.all_pending and (args.run_id or args.parquet_path):
            parser.error("Không dùng --all-pending chung với --run-id hoặc --parquet-path.")
        if not args.all_pending and not args.discover_from_minio and not args.run_id:
            parser.error(
                "Lệnh 'load' bắt buộc phải truyền --run-id, --all-pending hoặc --discover-from-minio."
            )
    if args.parquet_path and len(entities) > 1:
        parser.error("--parquet-path chỉ dùng được khi chọn 1 entity.")

    try:
        discover_from = parse_utc_date(args.from_date)
        discover_to = parse_utc_date(args.to_date)
    except ValueError:
        parser.error("--from-date/--to-date không hợp lệ (YYYY-MM-DD).")
    if args.from_date and discover_from is None:
        parser.error("--from-date không hợp lệ (YYYY-MM-DD).")
    if args.to_date and discover_to is None:
        parser.error("--to-date không hợp lệ (YYYY-MM-DD).")
    if discover_from and discover_to and discover_from > discover_to:
        parser.error("--from-date phải <= --to-date.")
    options = vars(args).copy()
    options.pop("entity")
    options.pop("command")
    return runner.execute(command, entities, runner.Options(**options), config=config)


if __name__ == "__main__":
    run_results = main()
    sys.exit(get_cli_exit_code(run_results))
