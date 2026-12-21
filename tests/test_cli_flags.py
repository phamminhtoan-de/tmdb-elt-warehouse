import contextlib
import io
import unittest

from src import cli as cli_main


class TestCliFlagValidation(unittest.TestCase):
    def assert_rejected(self, argv):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                cli_main.main(argv)
        self.assertEqual(ctx.exception.code, 2, argv)

    def test_invalid_flag_combinations_are_rejected_before_any_io(self):
        for argv in (
            ["load", "--run-id", "x", "--dry-run"],
            ["load", "--discover-from-minio", "--all-pending"],
            ["load", "--discover-from-minio", "--entity", "movies", "--parquet-path", "s3://b/p/"],
            ["extract", "--discover-from-minio"],
            ["load", "--run-id", "x", "--from-date", "2026-12-01"],
            ["load", "--discover-from-minio", "--from-date", "bad"],
            ["load", "--discover-from-minio", "--from-date", "2026-12-05", "--to-date", "2026-12-01"],
            ["load", "--run-id", "x", "--force"],
            ["extract", "--run-id", "x", "--replace"],
            ["extract", "--run-id", "x", "--no-watermark"],
            ["load"],
        ):
            with self.subTest(argv=argv):
                self.assert_rejected(argv)

    def test_parser_accepts_new_flags(self):
        args = cli_main.build_parser().parse_args(
            ["load", "--discover-from-minio", "--replace", "--dry-run", "--no-watermark",
             "--from-date", "2026-12-01", "--to-date", "2026-12-02", "--run-id", "a,b"]
        )
        self.assertTrue(args.discover_from_minio and args.replace and args.dry_run and args.no_watermark)
        self.assertEqual((args.from_date, args.to_date, args.run_id), ("2026-12-01", "2026-12-02", "a,b"))


if __name__ == "__main__":
    unittest.main()
