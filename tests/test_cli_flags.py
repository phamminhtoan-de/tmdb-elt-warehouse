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
            ["load"],
            ["load", "--run-id", " , "],
            ["extract", "--run-id", "a,b"],
            ["all", "--run-id", "a,b"],
            ["init"],
            ["extract", "--mode", "full"],
            ["extract", "--start-date", "2026-12-01"],
            ["extract", "--end-date", "2026-12-02"],
            ["extract", "--run-date", "2026-12-02"],
            ["load", "--run-id", "x", "--synced-date", "2026-12-01"],
            ["extract", "--force"],
            ["load", "--run-id", "x", "--replace"],
            ["load", "--run-id", "x", "--no-watermark"],
            ["load", "--all-pending"],
            ["load", "--discover-from-minio"],
            ["load", "--run-id", "x", "--dry-run"],
            ["load", "--run-id", "x", "--parquet-path", "s3://b/p/"],
        ):
            with self.subTest(argv=argv):
                self.assert_rejected(argv)

    def test_parser_accepts_minimal_commands_and_flags(self):
        parser = cli_main.build_parser()

        extract_args = parser.parse_args(["extract", "--entity", "movies,tv", "--run-id", "r1"])
        self.assertEqual((extract_args.command, extract_args.entity, extract_args.run_id), ("extract", ["movies,tv"], "r1"))

        load_args = parser.parse_args(["load", "--entity", "movies", "--run-id", "r1,r2"])
        self.assertEqual((load_args.command, load_args.entity, load_args.run_id), ("load", ["movies"], "r1,r2"))

        all_args = parser.parse_args(["all"])
        self.assertEqual(all_args.command, "all")

        default_args = parser.parse_args([])
        self.assertIsNone(default_args.command)


if __name__ == "__main__":
    unittest.main()
