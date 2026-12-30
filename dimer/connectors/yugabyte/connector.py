"""YugabyteDB connector — PostgreSQL-fork NewSQL/Distributed SQL (YSQL)."""

import structlog

from dimer.connectors.postgresql.connector import PostgreSQLConnector

logger = structlog.get_logger(__name__)


class YugabyteConnector(PostgreSQLConnector):
    """YugabyteDB YSQL implementation.

    YSQL is a fork of the actual PostgreSQL query layer, so every connection
    method, metadata query, and SQL dialect entry is inherited from the
    PostgreSQL connector, except the segment hash: it needs the BIT_XOR
    aggregate from PostgreSQL 14, and clusters may be based on an older
    version. BISECTION is therefore unsupported here.

    SKETCH_FUNCS (UC3) is also inherited unchanged: YugabyteDB's ``hll``
    extension *can* be installed (`CREATE EXTENSION hll`, unlike
    CockroachDB where the statement is a no-op), but nothing guarantees a
    given cluster has actually done so — DiMer cannot assume server-side
    admin actions it didn't perform. Detecting the extension at connect time
    and opportunistically using it is tracked as a follow-up in
    TODO_FOR_LATER.md; for now Yugabyte gets the same exact-fallback
    behavior as PostgreSQL (median via PERCENTILE_CONT, which YSQL supports
    natively; distinct-count via exact COUNT(DISTINCT)).
    """

    DEFAULT_PORT = 5433
    DIALECTS = {k: v for k, v in PostgreSQLConnector.DIALECTS.items() if k != "aggregate_hash"}
