"""Which tables one connection can query, and how table names resolve to them."""

import re

import duckdb
import pandas as pd
import pytest

from dimer.connectors.cockroachdb.connector import CockroachDBConnector
from dimer.connectors.databricks.connector import DatabricksConnector
from dimer.connectors.duckdb.connector import DuckDBConnector
from dimer.connectors.mongodb.connector import MongoDBConnector
from dimer.connectors.mysql.connector import MySQLConnector
from dimer.connectors.postgresql.connector import PostgreSQLConnector
from dimer.connectors.snowflake.connector import SnowflakeConnector
from dimer.connectors.tidb.connector import TiDBConnector
from dimer.connectors.yugabyte.connector import YugabyteConnector
from dimer.core.compare import Diffcheck, automatic_choice
from dimer.core.models import ColumnMetadata, ConnectionConfig, DiffAlgorithm, TableMetadata
from dimer.core.table_names import TableNameError, get_sql_table_metadata, split_table_name

pytestmark = pytest.mark.unit

JOIN, HASH = DiffAlgorithm.JOIN_DIFF, DiffAlgorithm.HASH_DIFF


def make(cls, database="db", host="h", port=None, **kwargs):
    return cls(ConnectionConfig(
        host=host, port=port, database=database, username="u", password="p", max_retries=1, **kwargs
    ))


class TestAutomaticChoice:
    @pytest.mark.parametrize("cls", [
        PostgreSQLConnector, YugabyteConnector, CockroachDBConnector,
        MySQLConnector, TiDBConnector, SnowflakeConnector,
    ])
    def test_same_server_and_database_joins(self, cls):
        assert automatic_choice(make(cls), make(cls)) == (JOIN, "same server and database")

    @pytest.mark.parametrize("cls", [PostgreSQLConnector, YugabyteConnector])
    def test_database_scope_does_not_join_across_databases(self, cls):
        assert automatic_choice(make(cls, "a"), make(cls, "b")) == (HASH, "different databases")

    @pytest.mark.parametrize("cls", [CockroachDBConnector, MySQLConnector, TiDBConnector, SnowflakeConnector])
    def test_server_scope_joins_across_databases(self, cls):
        assert automatic_choice(make(cls, "a"), make(cls, "b")) == (JOIN, "same server, joined across databases")

    def test_different_server_port_or_engine(self):
        pg = make(PostgreSQLConnector)
        assert automatic_choice(pg, make(PostgreSQLConnector, host="other")) == (HASH, "different servers")
        assert automatic_choice(pg, make(PostgreSQLConnector, port=5433)) == (HASH, "different servers")
        assert automatic_choice(pg, make(PostgreSQLConnector, port=5432)).algorithm == JOIN  # default filled in
        assert automatic_choice(pg, make(YugabyteConnector, port=5432)) == (HASH, "different database types")
        assert automatic_choice(pg, make(MySQLConnector)) == (HASH, "different database types")

    def test_non_sql_never_joins(self):
        a, b = make(MongoDBConnector), make(MongoDBConnector)
        assert automatic_choice(a, b).algorithm == HASH
        assert not a.can_join_with(b)

    def test_databricks_catalogs(self):
        def dbx(catalog):
            return make(DatabricksConnector, None, extra_params={"token": "t", "http_path": "p", "catalog": catalog})
        assert automatic_choice(dbx("main"), dbx("main")).algorithm == JOIN
        assert automatic_choice(dbx("main"), dbx("dev")) == (HASH, "different databases")

    def test_duckdb(self, tmp_path):
        def duck(path):
            return DuckDBConnector(ConnectionConfig(host=str(path)))
        memory = duck(":memory:")
        assert memory.can_join_with(memory)
        assert automatic_choice(memory, duck(":memory:")) == (HASH, "separate in-memory databases")
        assert duck(tmp_path / "a.db").can_join_with(duck(tmp_path / "x" / ".." / "a.db"))
        assert not duck(tmp_path / "a.db").can_join_with(duck(tmp_path / "b.db"))


class TestTableNames:
    @pytest.mark.parametrize("name, expected", [
        ("t", (None, None, "t")),
        ("s.t", (None, "s", "t")),
        ('"d"."s"."t"', ("d", "s", "t")),
        ("`d`.s.t", ("d", "s", "t")),
    ])
    def test_split(self, name, expected):
        assert split_table_name(name) == expected

    @pytest.mark.parametrize("name", ["a.b.c.d", "a..b", "", "a."])
    def test_malformed(self, name):
        with pytest.raises(TableNameError):
            split_table_name(name)

    def test_connected_database_may_be_named(self, monkeypatch):
        pg, asked = make(PostgreSQLConnector, "source_a"), []

        def metadata(table, schema=None):
            asked.append((schema, table))
            return TableMetadata(columns=[ColumnMetadata(name="id", data_type="integer", nullable=False)])

        monkeypatch.setattr(pg, "get_table_metadata", metadata)
        get_sql_table_metadata(pg, "source_a.public.customer")
        assert asked == [("public", "customer")]
        with pytest.raises(TableNameError, match="Connect this target to 'source_b'"):
            get_sql_table_metadata(pg, "source_b.public.customer")

    def test_missing_table_is_named_in_the_result(self, monkeypatch):
        pg = make(PostgreSQLConnector)
        monkeypatch.setattr(pg, "get_table_metadata", lambda *a: TableMetadata(columns=[]))
        for flag in ("use_schema_diff", "use_profile_diff"):
            result = Diffcheck(pg, pg, {"fq_table_name": "public.nope", "keys": [], flag: True},
                               {"fq_table_name": "public.nope", "keys": []}).compare()
            assert not result.match
            assert "no permission to read it: public.nope (database 'db', user 'u')" in result.error

    def test_qualified_names(self):
        assert make(PostgreSQLConnector, "d").qualified_name("t") == "d.public.t"
        assert make(SnowflakeConnector, "d").qualified_name("t") == "D.PUBLIC.t"
        assert make(SnowflakeConnector, "d").qualified_name("x.s.t") == "x.s.t"
        assert make(MySQLConnector, "d").qualified_name("t") == "d.t"
        assert make(MySQLConnector, "d").qualified_name("other.t") == "other.t"

    def test_bisection_reports_it_is_unsupported(self):
        a, b = make(YugabyteConnector, "a"), make(YugabyteConnector, "b")
        result = Diffcheck(a, b, {"fq_table_name": "t", "keys": ["id"], "use_bisection": True},
                           {"fq_table_name": "t", "keys": ["id"]}).compare()
        assert "BISECTION is not supported by" in result.error


class FakeSnowflake(SnowflakeConnector):
    """Snowflake's SQL generation, executed by DuckDB with DB1 and DB2 attached."""

    def attach(self, engine, denied=None):
        self.engine, self.denied, self.queries = engine, denied, []
        self.connection = engine
        return self

    def _execute_query_internal(self, query, params=None):
        self.queries.append(query)
        if "INFORMATION_SCHEMA" in query:
            if "COLUMN_NAME" not in query:
                return pd.DataFrame()
            prefix = re.search(r'FROM (?:"(\w+)"\.)?INFORMATION_SCHEMA', query).group(1)
            assert params == ["PUBLIC", "ORDERS"], (prefix, params)
            return pd.DataFrame([
                {"COLUMN_NAME": n, "DATA_TYPE": "NUMBER", "IS_NULLABLE": "YES", "COLUMN_DEFAULT": None,
                 "CHARACTER_MAXIMUM_LENGTH": None, "NUMERIC_PRECISION": 38, "NUMERIC_SCALE": 0, "COMMENT": None}
                for n in ("ID", "AMOUNT")
            ])
        if self.denied and self.denied in query:
            raise RuntimeError("Object does not exist or not authorized")
        return self.engine.execute(query).df()


class TestSnowflakeAcrossDatabases:
    @pytest.fixture
    def engine(self):
        con = duckdb.connect()
        for db, rows in (("DB1", "(1, 10), (2, 20), (3, 30)"), ("DB2", "(1, 10), (2, 99), (4, 40)")):
            con.execute(f"ATTACH ':memory:' AS {db}")
            con.execute(f"CREATE SCHEMA {db}.PUBLIC")
            con.execute(f"CREATE TABLE {db}.PUBLIC.ORDERS (ID INT, AMOUNT INT)")
            con.execute(f"INSERT INTO {db}.PUBLIC.ORDERS VALUES {rows}")
        yield con
        con.close()

    @staticmethod
    def diff(a, b, name_a="PUBLIC.ORDERS", name_b="PUBLIC.ORDERS"):
        return Diffcheck(a, b, {"fq_table_name": name_a, "keys": ["ID"]},
                         {"fq_table_name": name_b, "keys": ["ID"]}).compare()

    @pytest.mark.parametrize("names", [
        ("PUBLIC.ORDERS", "PUBLIC.ORDERS"), ("orders", "orders"), ("DB1.PUBLIC.ORDERS", "DB2.PUBLIC.ORDERS"),
    ])
    def test_joins_the_two_tables_not_one_with_itself(self, engine, names):
        a, b = make(FakeSnowflake, "db1").attach(engine), make(FakeSnowflake, "db2").attach(engine)
        result = self.diff(a, b, *names)
        assert result.error is None and result.algorithm == JOIN
        s = result.summary
        assert (s.added_count, s.deleted_count, s.modified_count) == (1, 1, 1)
        assert any('"DB1"."PUBLIC"."ORDERS"' in q and '"DB2"."PUBLIC"."ORDERS"' in q for q in a.queries)

    def test_one_connection_reads_metadata_from_a_named_database(self, engine):
        a = make(FakeSnowflake, "db1").attach(engine)
        result = self.diff(a, a, "DB1.PUBLIC.ORDERS", "DB2.PUBLIC.ORDERS")
        assert result.summary.modified_count == 1
        assert any('FROM "DB2".INFORMATION_SCHEMA.COLUMNS' in q for q in a.queries)

    def test_unreadable_target_is_an_access_error_not_a_fallback(self, engine):
        a = make(FakeSnowflake, "db1").attach(engine, denied='"DB2"')
        b = make(FakeSnowflake, "db2").attach(engine)
        result = self.diff(a, b)
        assert result.algorithm == JOIN and not result.match
        assert "source connection can't read DB2.PUBLIC.ORDERS" in result.error
        assert "not authorized" in result.error
