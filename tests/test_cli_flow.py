"""End-to-end characterization of the interactive CLI flow.

Each test scripts the answers a user would type, runs ``dimer.cli.main()``
against fake connectors, and checks which comparison configs reach
``Diffcheck``.  Nothing here depends on how the CLI is split into modules:
only library-level seams are patched (``builtins.input``, the connector
factory, ``Diffcheck.compare``).
"""

from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest
import structlog

from dimer.core.base import DataSourceConnector
from dimer.core.compare import (
    BISECTION_DEFAULT_THRESHOLD,
    BLOOM_DEFAULT_FPR,
    PROFILE_DEFAULT_NUMERIC_TOLERANCE,
    Diffcheck,
)
from dimer.core.factory import ConnectorFactory
from dimer.core.models import DiffRun, SearchMode, SearchRun
from dimer.core.search import ValueSearch

pytestmark = pytest.mark.unit

SNOWFLAKE, POSTGRES = "1", "2"  # positions in the source menu

_ENV = {
    "SNOWFLAKE_ACCOUNT": "acct",
    "SNOWFLAKE_USER": "u",
    "SNOWFLAKE_PASSWORD": "p",
    "SNOWFLAKE_DATABASE": "ANALYTICS",
    "POSTGRES_HOST": "pg.internal",
    "POSTGRES_USER": "u",
    "POSTGRES_PASSWORD": "p",
    "POSTGRES_DATABASE": "app",
}


class FakeConnector:
    SUPPORTS_SQL = True
    DIALECTS = {"aggregate_hash": "BIT_XOR({COL})"}
    connection_method_used = None

    # The real reach rule, so these sessions exercise it
    JOIN_SCOPE = "database"
    connected_database = DataSourceConnector.connected_database
    join_blocker = DataSourceConnector.join_blocker
    get_metadata_in_database = DataSourceConnector.get_metadata_in_database
    _server_id = DataSourceConnector._server_id

    def __init__(self, host: str, database: str, row_count: Optional[int] = 10):
        self.connection_config = SimpleNamespace(host=host, database=database, port=None)
        self._row_count = row_count

    def connect(self) -> None:
        pass

    def close(self) -> None:
        pass

    def get_table_metadata(self, table: str, schema_name: Optional[str] = None):
        return SimpleNamespace(
            columns=[
                SimpleNamespace(name="id", is_primary_key=True),
                SimpleNamespace(name="amount", is_primary_key=False),
            ],
            row_count=self._row_count,
        )


class Session:
    """What happened during one scripted run of the CLI."""

    def __init__(self) -> None:
        self.prompts: List[str] = []
        self.compare_calls: List[Dict[str, Any]] = []
        self.search_calls: List[Any] = []
        self.configs: List[Any] = []
        self.output = ""

    @property
    def db1(self) -> Dict[str, Any]:
        assert len(self.compare_calls) == 1, f"expected one diff, got {len(self.compare_calls)}"
        return self.compare_calls[0]["db1"]

    @property
    def db2(self) -> Dict[str, Any]:
        return self.compare_calls[0]["db2"]

    def asked(self, text: str) -> bool:
        return any(text in p for p in self.prompts)


@pytest.fixture
def run_cli(monkeypatch, capsys):
    """Run ``main()`` with scripted answers and fake connectors."""

    def _run(answers: List[str], connectors: List[FakeConnector], compare_error: Optional[Exception] = None) -> Session:
        session = Session()
        script = iter(answers)

        def fake_input(prompt: str = "") -> str:
            session.prompts.append(prompt)
            try:
                return next(script)
            except StopIteration:
                raise AssertionError(f"unscripted prompt: {prompt!r}")

        pending = list(connectors)

        def fake_compare(self) -> DiffRun:
            session.compare_calls.append(
                {"db1": dict(self._left_config), "db2": dict(self._right_config)}
            )
            if compare_error is not None:
                raise compare_error
            return DiffRun(match=True)

        def fake_search(self) -> SearchRun:
            session.search_calls.append(self)
            return SearchRun(
                source_table="s", source_column="c", target_table="t", mode=SearchMode.EXACT
            )

        for name, value in _ENV.items():
            monkeypatch.setenv(name, value)
        # Keep the developer's real .env out of the test.
        monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
        monkeypatch.setattr("dotenv.main.find_dotenv", lambda *a, **k: "")
        monkeypatch.setattr("sys.argv", ["dimer-diff"])
        monkeypatch.setattr("builtins.input", fake_input)

        def fake_create(source_type, cfg, *a, **k):
            session.configs.append(cfg)
            return pending.pop(0)

        monkeypatch.setattr(ConnectorFactory, "create_connector", staticmethod(fake_create))
        monkeypatch.setattr(Diffcheck, "compare", fake_compare)
        monkeypatch.setattr(ValueSearch, "search", fake_search)

        from dimer.cli import main

        try:
            main()
        finally:
            structlog.reset_defaults()

        session.output = capsys.readouterr().out
        leftover = list(script)
        assert not leftover, f"answers never asked for: {leftover}"
        return session

    return _run


def same_instance_pair() -> List[FakeConnector]:
    return [FakeConnector("acct", "ANALYTICS"), FakeConnector("acct", "ANALYTICS")]


def cross_engine_pair(row_count: Optional[int] = 10) -> List[FakeConnector]:
    return [FakeConnector("pg.internal", "app", row_count), FakeConnector("acct", "ANALYTICS", row_count)]


# Answer fragments, in the order the CLI asks.
SF_TO_SF = [SNOWFLAKE, SNOWFLAKE, "", ""]  # Enter twice: keep the .env database
PG_TO_PG = [POSTGRES, POSTGRES]
PG_TO_SF = [POSTGRES, SNOWFLAKE]
DIFF_TASK = [""]
TABLES = ["public.orders", "PUBLIC.ORDERS"]
NO_SCHEMA_DIFF = [""]
NO_AGGREGATE = [""]
DETECTED_KEYS = ["", ""]
NO_EMBEDDING = [""]
ROW_LEVEL = NO_SCHEMA_DIFF + NO_AGGREGATE + DETECTED_KEYS + NO_EMBEDDING
RUN_NO_SAVE_AND_QUIT = ["", "n", "n"]  # run diff, don't save, don't compare another

BASE_1 = {"fq_table_name": "public.orders", "keys": ["id"]}
BASE_2 = {"fq_table_name": "PUBLIC.ORDERS", "keys": ["id"]}


class TestSameInstance:
    def test_default_sends_plain_config_and_skips_cross_database_prompts(self, run_cli):
        s = run_cli(SF_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + RUN_NO_SAVE_AND_QUIT, same_instance_pair())

        assert s.db1 == BASE_1
        assert s.db2 == BASE_2
        assert not s.asked("BLOOM")
        assert not s.asked("BISECTION")
        assert not s.asked("SAMPLED")

    def test_embedding_is_offered_on_the_same_instance(self, run_cli):
        embedding = ["y", "emb", "l2", "0.2"]
        s = run_cli(
            SF_TO_SF + DIFF_TASK + TABLES + NO_SCHEMA_DIFF + NO_AGGREGATE + DETECTED_KEYS + embedding
            + RUN_NO_SAVE_AND_QUIT,
            same_instance_pair(),
        )

        assert s.db1 == {
            **BASE_1,
            "use_embedding": True,
            "vector_column": "emb",
            "distance_metric": "l2",
            "distance_threshold": 0.2,
        }
        assert "Algorithm: EMBEDDING_SIMILARITY  (column=emb, metric=l2, threshold=0.2)" in s.output

    def test_same_host_different_database_is_not_the_same_instance(self, run_cli):
        pair = [FakeConnector("acct", "ANALYTICS"), FakeConnector("acct", "STAGING")]
        s = run_cli(SF_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + ["", "", ""] + RUN_NO_SAVE_AND_QUIT, pair)

        assert s.db1 == BASE_1
        assert s.asked("BLOOM") and s.asked("BISECTION") and s.asked("SAMPLED")


    def test_default_algorithm_is_announced(self, run_cli):
        s = run_cli(SF_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + RUN_NO_SAVE_AND_QUIT, same_instance_pair())
        assert "Algorithm: JOIN_DIFF  (automatic: same server and database)" in s.output


class TestDatabasePerTarget:
    PAIR = staticmethod(lambda: [FakeConnector("pg.internal", "source_a"), FakeConnector("pg.internal", "source_b")])

    def test_each_target_connects_to_its_own_database(self, run_cli):
        s = run_cli(PG_TO_PG + ["source_a", "source_b"] + DIFF_TASK + TABLES + ROW_LEVEL + ["", "", ""]
                    + RUN_NO_SAVE_AND_QUIT, self.PAIR())

        assert [c.database for c in s.configs] == ["source_a", "source_b"]
        assert "Algorithm: HASH_DIFF  (automatic: different databases)" in s.output
        assert "(database source_a)" in s.output and "(database source_b)" in s.output

    def test_enter_keeps_the_env_database(self, run_cli):
        s = run_cli(SF_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + RUN_NO_SAVE_AND_QUIT, same_instance_pair())
        assert [c.database for c in s.configs] == ["ANALYTICS", "ANALYTICS"]

    def test_not_asked_for_different_source_types(self, run_cli):
        s = run_cli(PG_TO_SF + DIFF_TASK + TABLES + ["y", ""] + RUN_NO_SAVE_AND_QUIT, cross_engine_pair())
        assert not s.asked("Target 1") and not s.asked("Target 2")

    def test_name_in_another_database_is_reported_and_the_loop_continues(self, run_cli):
        tables = ["source_b.public.customer", "public.customer"]
        s = run_cli(PG_TO_PG + ["source_a", "source_b"] + DIFF_TASK + tables + NO_SCHEMA_DIFF + NO_AGGREGATE + ["n"],
                    self.PAIR())

        assert "Connect this target to 'source_b'" in s.output
        assert s.compare_calls == []

    def test_bisection_is_not_offered_without_a_segment_hash(self, run_cli):
        pair = self.PAIR()
        pair[1].DIALECTS = {}
        s = run_cli(PG_TO_PG + ["source_a", "source_b"] + DIFF_TASK + TABLES + ROW_LEVEL + ["", ""]
                    + RUN_NO_SAVE_AND_QUIT, pair)
        assert s.asked("BLOOM") and s.asked("SAMPLED")
        assert not s.asked("BISECTION")


class TestCrossDatabase:
    def test_declining_everything_sends_plain_config(self, run_cli):
        s = run_cli(PG_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + ["", "", ""] + RUN_NO_SAVE_AND_QUIT,
                    cross_engine_pair())

        assert s.db1 == BASE_1
        assert s.db2 == BASE_2
        assert s.asked("BLOOM") and s.asked("BISECTION") and s.asked("SAMPLED")

    def test_bloom_ends_the_algorithm_questions(self, run_cli):
        s = run_cli(PG_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + ["y", ""] + RUN_NO_SAVE_AND_QUIT,
                    cross_engine_pair())

        assert s.db1 == {**BASE_1, "use_bloom": True, "bloom_fpr": BLOOM_DEFAULT_FPR}
        assert not s.asked("BISECTION")
        assert not s.asked("SAMPLED")
        assert f"Algorithm: BLOOM prefilter  (fpr={BLOOM_DEFAULT_FPR})" in s.output

    def test_bisection_with_default_key(self, run_cli):
        s = run_cli(PG_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + ["", "y", "", "5000"] + RUN_NO_SAVE_AND_QUIT,
                    cross_engine_pair())

        assert s.db1 == {**BASE_1, "use_bisection": True, "bisection_threshold": 5000}
        assert not s.asked("SAMPLED")
        assert "Algorithm: BISECTION  (key=id, threshold=5000)" in s.output

    def test_bisection_with_key_override(self, run_cli):
        s = run_cli(PG_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + ["", "y", "order_id", ""] + RUN_NO_SAVE_AND_QUIT,
                    cross_engine_pair())

        assert s.db1 == {
            **BASE_1,
            "use_bisection": True,
            "bisection_threshold": BISECTION_DEFAULT_THRESHOLD,
            "bisection_key": "order_id",
        }

    def test_large_table_makes_bisection_the_default_answer(self, run_cli):
        s = run_cli(PG_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + ["", "", "", ""] + RUN_NO_SAVE_AND_QUIT,
                    cross_engine_pair(row_count=2_000_000))

        assert s.db1 == {**BASE_1, "use_bisection": True, "bisection_threshold": BISECTION_DEFAULT_THRESHOLD}

    def test_sampling(self, run_cli):
        s = run_cli(PG_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + ["", "", "y", "500", "0.99"] + RUN_NO_SAVE_AND_QUIT,
                    cross_engine_pair())

        assert s.db1 == {**BASE_1, "use_sampling": True, "sample_size": 500, "confidence": 0.99}
        assert "Algorithm: SAMPLED  (n=500, confidence=0.99)" in s.output


class TestKeylessAlgorithms:
    def test_schema_diff_skips_keys_and_every_later_question(self, run_cli):
        s = run_cli(PG_TO_SF + DIFF_TASK + TABLES + ["y", "y"] + RUN_NO_SAVE_AND_QUIT, cross_engine_pair())

        assert s.db1 == {
            "fq_table_name": "public.orders", "keys": [], "use_schema_diff": True, "schema_strict": True,
        }
        assert s.db2 == {"fq_table_name": "PUBLIC.ORDERS", "keys": []}
        assert not s.asked("join keys")
        assert not s.asked("BLOOM")
        assert "Algorithm: SCHEMA_DIFF  (structure only, strict; no data read)" in s.output

    def test_profile_diff(self, run_cli):
        s = run_cli(PG_TO_SF + DIFF_TASK + TABLES + NO_SCHEMA_DIFF + ["1", ""] + RUN_NO_SAVE_AND_QUIT,
                    cross_engine_pair())

        assert s.db1 == {
            "fq_table_name": "public.orders",
            "keys": [],
            "use_profile_diff": True,
            "profile_numeric_tolerance": PROFILE_DEFAULT_NUMERIC_TOLERANCE,
        }
        assert not s.asked("vector column")
        assert not s.asked("BLOOM")

    def test_sketch_diff(self, run_cli):
        s = run_cli(SF_TO_SF + DIFF_TASK + TABLES + NO_SCHEMA_DIFF + ["2", "0.1"] + RUN_NO_SAVE_AND_QUIT,
                    same_instance_pair())

        assert s.db1 == {
            "fq_table_name": "public.orders",
            "keys": [],
            "use_sketch_diff": True,
            "sketch_relative_tolerance": 0.1,
        }
        assert "Algorithm: SKETCH_DIFF  (relative tolerance=0.1; no row data read)" in s.output


class TestLoop:
    def test_declining_the_run_compares_nothing(self, run_cli):
        s = run_cli(SF_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + ["n", "n"], same_instance_pair())

        assert s.compare_calls == []
        assert "Skipped." in s.output

    def test_manual_keys_when_detected_keys_are_rejected(self, run_cli):
        keys = ["n", "order_id, line_no", "n", "order_id,line_no"]
        s = run_cli(SF_TO_SF + DIFF_TASK + TABLES + NO_SCHEMA_DIFF + NO_AGGREGATE + keys + NO_EMBEDDING
                    + RUN_NO_SAVE_AND_QUIT, same_instance_pair())

        assert s.db1["keys"] == ["order_id", "line_no"]
        assert s.db2["keys"] == ["order_id", "line_no"]

    def test_second_comparison_starts_from_a_clean_slate(self, run_cli):
        first = DIFF_TASK + TABLES + ROW_LEVEL + ["y", ""] + ["", "n", ""]  # bloom; run; don't save; another
        second = DIFF_TASK + TABLES + ROW_LEVEL + ["", "", ""] + RUN_NO_SAVE_AND_QUIT
        s = run_cli(PG_TO_SF + first + second, cross_engine_pair())

        assert [c["db1"] for c in s.compare_calls] == [
            {**BASE_1, "use_bloom": True, "bloom_fpr": BLOOM_DEFAULT_FPR},
            BASE_1,
        ]

    def test_value_search_task_runs_a_search_not_a_diff(self, run_cli):
        search = ["2", "public.customers", "email", "PUBLIC.USERS", "", "", "", "", "n"]
        s = run_cli(PG_TO_SF + search, cross_engine_pair())

        assert len(s.search_calls) == 1
        assert s.compare_calls == []

    def test_failed_comparison_is_reported_and_the_loop_continues(self, run_cli):
        answers = SF_TO_SF + DIFF_TASK + TABLES + ROW_LEVEL + ["", "n"]  # run (fails); don't compare another
        s = run_cli(answers, same_instance_pair(), compare_error=RuntimeError("warehouse suspended"))

        assert "Comparison failed:" in s.output
        assert "warehouse suspended" in s.output
