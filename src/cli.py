import argparse
import os
import sys

from src.config.settings import LOG_DIR
from src.pipeline import runner
from src.pipeline.runner import split_csv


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
    common = argparse.ArgumentParser(add_help=False, argument_default=argparse.SUPPRESS)
    common.add_argument(
        "--entity",
        action="append",
        help="Tên entity cần chạy (lặp lại hoặc phân tách dấu phẩy; mặc định toàn bộ run_order).",
    )
    common.add_argument(
        "--run-id",
        help="Run ID (extract/all: 1 mã, mặc định tự sinh; load: bắt buộc, 1 hoặc nhiều mã phân tách dấu phẩy).",
    )

    parser = argparse.ArgumentParser(
        description="TMDB ELT Pipeline CLI (extract / load / all).",
        parents=[common],
    )
    subparsers = parser.add_subparsers(dest="command", help="Bước cần thực thi (mặc định: all)")
    subparsers.add_parser("all", parents=[common], help="Chạy Extract rồi Load vào PostgreSQL.")
    subparsers.add_parser("extract", parents=[common], help="Chạy Extract từ TMDB API ra Parquet trên MinIO.")
    subparsers.add_parser("load", parents=[common], help="Đọc các đợt Parquet từ MinIO vào PostgreSQL.")
    return parser


def main(argv=None):
    parser = build_parser()
    defaults = argparse.Namespace(entity=None, run_id=None, command=None)
    args = parser.parse_args(argv, namespace=defaults)
    command = args.command or "all"

    config = runner.load_ingestion_config()
    entities = parse_entities(args.entity, config)

    if command == "load":
        run_ids = split_csv([args.run_id]) if args.run_id else []
        if not run_ids:
            parser.error("Lệnh 'load' bắt buộc phải truyền --run-id.")
        return runner.execute_pipeline("load", entities, runner.Options(), config=config, planned_ids=run_ids)

    run_id = args.run_id.strip() if args.run_id else None
    if run_id and "," in run_id:
        parser.error("Lệnh 'extract'/'all' chỉ nhận 1 --run-id.")
    return runner.execute_pipeline(command, entities, runner.Options(run_id=run_id), config=config)


if __name__ == "__main__":
    os.environ.setdefault("TMDB_LOG_DIR", str(LOG_DIR / "cli"))
    run_results = main()
    sys.exit(get_cli_exit_code(run_results))
