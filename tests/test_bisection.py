"""BISECTION results, checked against the changes made to a real (DuckDB) table."""

import pytest

from dimer.connectors.duckdb.connector import DuckDBConnector
from dimer.connectors.mysql.connector import MySQLConnector
from dimer.connectors.postgresql.connector import PostgreSQLConnector
from dimer.connectors.yugabyte.connector import YugabyteConnector
from dimer.core.compare import Diffcheck
from dimer.core.models import ConnectionConfig, DiffAlgorithm

pytestmark = pytest.mark.unit


@pytest.fixture
def duck():
    connector = DuckDBConnector(ConnectionConfig(host=":memory:"))
    connector.connect()
    for table in ("t_a", "t_b"):
        connector.connection.execute(
            f"CREATE TABLE {table} AS SELECT i::INT AS id, 'n' || i AS note FROM range(1, 1001) r(i)"
        )
    yield connector
    connector.close()


def bisect(connector):
    result = Diffcheck(
        connector, connector,
        {"fq_table_name": "main.t_a", "keys": ["id"], "use_bisection": True},
        {"fq_table_name": "main.t_b", "keys": ["id"]},
    ).compare()
    assert result.error is None and result.algorithm == DiffAlgorithm.BISECTION
    return result


def keys(rows):
    return sorted(r.key_values["id"] for r in rows)


def test_a_local_change_fetches_one_segment(duck):
    duck.connection.execute("UPDATE t_b SET note = 'x' WHERE id = 500")
    result = bisect(duck)
    assert keys(result.modified_rows()) == [500]
    assert result.metadata["segments_differing"] == 1


@pytest.mark.parametrize("change, added, deleted", [
    ("DELETE FROM t_b WHERE id = 500", [], [500]),
    ("DELETE FROM t_b WHERE id IN (1, 400, 1000)", [], [1, 400, 1000]),
    ("INSERT INTO t_b VALUES (0, 'new'), (2000, 'new')", [0, 2000], []),
    ("DELETE FROM t_b WHERE id = 10; INSERT INTO t_b VALUES (2000, 'new')", [2000], [10]),
])
def test_rows_pushed_into_a_neighbouring_segment_are_not_reported(duck, change, added, deleted):
    duck.connection.execute(change)
    result = bisect(duck)
    assert keys(result.added_rows()) == added
    assert keys(result.deleted_rows()) == deleted
    assert result.modified_rows() == []


def test_conv_is_only_used_by_mysql():
    assert "CONV(" in MySQLConnector.DIALECTS["aggregate_hash"]
    assert "CONV(" not in PostgreSQLConnector.DIALECTS["aggregate_hash"]
    assert "aggregate_hash" not in YugabyteConnector.DIALECTS  # may lack the BIT_XOR aggregate
