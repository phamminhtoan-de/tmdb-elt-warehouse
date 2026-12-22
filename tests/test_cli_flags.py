import contextlib
import io
import unittest
from unittest.mock import patch

from src import cli as cli_main
from src.pipeline import runner


FAKE_CONFIG = {
    "pipeline": {"run_order": ["movie_genres", "movies", "tv", "people"]},
    "extract": {"entities": {"movie_genres": {}, "movies": {}, "tv": {}, "people": {}}},
    "load": {"entities": {"movie_genres": {}, "movies": {}, "tv": {}, "people": {}}},
}


class TestCliFlagValidation(unittest.TestCase):
    def assert_rejected(self, argv):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                cli_main.main(argv)
        self.assertEqual(ctx.exception.code, 2, argv)

    def test_invalid_flag_combinations_are_rejected_before_any_io(self):
        for argv in (
            ["extract", "--run-id", "r1"],
            ["extract", "--entity", "movies", "--run-id", "r1"],
            ["--run-id", "r1", "extract"],
            ["load", "--run-id", "r1"],
            ["load", "--entity", "movies,tv", "--run-id", "r1"],
            ["load", "--entity", "movies", "--run-id", " , "],
            ["all", "--run-id", "r1"],
            ["all", "--entity", "movies,tv", "--run-id", "r1"],
            ["all", "--entity", "movies", "--run-id", "a,b"],
            ["all", "--entity", "movies", "--run-id", "   "],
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

        extract_args = parser.parse_args(["extract", "--entity", "movies,tv"])
        self.assertEqual((extract_args.command, extract_args.entity), ("extract", ["movies,tv"]))

        load_all_args = parser.parse_args(["load"])
        self.assertEqual(load_all_args.command, "load")

        load_entity_args = parser.parse_args(["load", "--entity", "movies"])
        self.assertEqual((load_entity_args.command, load_entity_args.entity), ("load", ["movies"]))

        load_args = parser.parse_args(["load", "--entity", "movies", "--run-id", "r1,r2"])
        self.assertEqual((load_args.command, load_args.entity, load_args.run_id), ("load", ["movies"], "r1,r2"))

        all_args = parser.parse_args(["all"])
        self.assertEqual(all_args.command, "all")

        default_args = parser.parse_args([])
        self.assertIsNone(default_args.command)

    def test_eight_cli_commands_dispatch_expected_pipeline_calls(self):
        all_entities = ["movie_genres", "movies", "tv", "people"]
        cases = [
            (["extract"], ("extract", all_entities, runner.Options()), {"config": FAKE_CONFIG}),
            (["extract", "--entity", "movies"], ("extract", ["movies"], runner.Options()), {"config": FAKE_CONFIG}),
            (["load"], ("load", all_entities, runner.Options()), {"config": FAKE_CONFIG, "planned_ids": None}),
            (["load", "--entity", "movies"], ("load", ["movies"], runner.Options()), {"config": FAKE_CONFIG, "planned_ids": None}),
            (["load", "--entity", "movies", "--run-id", "r1,r2"], ("load", ["movies"], runner.Options()), {"config": FAKE_CONFIG, "planned_ids": ["r1", "r2"]}),
            (["all"], ("all", all_entities, runner.Options()), {"config": FAKE_CONFIG}),
            (["all", "--entity", "movies"], ("all", ["movies"], runner.Options()), {"config": FAKE_CONFIG}),
            (["all", "--entity", "movies", "--run-id", "r1"], ("all", ["movies"], runner.Options(run_id="r1")), {"config": FAKE_CONFIG}),
        ]
        for argv, expected_args, expected_kwargs in cases:
            with self.subTest(argv=argv):
                with (
                    patch.object(runner, "load_ingestion_config", return_value=FAKE_CONFIG),
                    patch.object(runner, "execute_pipeline", return_value={}) as exec_mock,
                ):
                    cli_main.main(argv)
                exec_mock.assert_called_once_with(*expected_args, **expected_kwargs)


if __name__ == "__main__":
    unittest.main()
