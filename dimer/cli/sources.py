"""Data sources the CLI knows: required env vars, config building and connecting."""

import os
import traceback
from typing import Dict, List, Tuple

from dotenv import load_dotenv

from dimer.core.factory import ConnectorFactory
from dimer.core.models import ConnectionConfig
from dimer.cli.console import _bold, _cyan, _dim, _green, _red, _yellow, dev_mode


SUPPORTED_SOURCES: List[str] = [
    "snowflake",
    "postgresql",
    "mysql",
    "bigquery",
    "databricks",
    "duckdb",
    "cockroachdb",
    "yugabyte",
    "tidb",
    "mongodb",
    "redis",
    "cassandra",
    "elasticsearch",
    "neo4j",
    "qdrant",
    "pinecone",
    "milvus",
    "weaviate",
    "chromadb",
    "influxdb",
]

REQUIRED_VARS: Dict[str, List[str]] = {
    "snowflake": [
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_PASSWORD",
        "SNOWFLAKE_DATABASE",
    ],
    "postgresql": [
        "POSTGRES_HOST",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_DATABASE",
    ],
    "mysql": [
        "MYSQL_HOST",
        "MYSQL_USER",
        "MYSQL_PASSWORD",
        "MYSQL_DATABASE",
    ],
    "bigquery": [
        "BIGQUERY_PROJECT_ID",
        "BIGQUERY_DATASET",
        "BIGQUERY_CREDENTIALS_PATH",
    ],
    "databricks": [
        "DATABRICKS_HOST",
        "DATABRICKS_TOKEN",
        "DATABRICKS_HTTP_PATH",
    ],
    "duckdb": [
        "DUCKDB_DATABASE",
    ],
    "cockroachdb": [
        "COCKROACH_HOST",
        "COCKROACH_USER",
        "COCKROACH_PASSWORD",
        "COCKROACH_DATABASE",
    ],
    "yugabyte": [
        "YUGABYTE_HOST",
        "YUGABYTE_USER",
        "YUGABYTE_PASSWORD",
        "YUGABYTE_DATABASE",
    ],
    "tidb": [
        "TIDB_HOST",
        "TIDB_USER",
        "TIDB_PASSWORD",
        "TIDB_DATABASE",
    ],
    "mongodb": [
        "MONGODB_HOST",
        "MONGODB_DATABASE",
    ],
    "redis": [
        "REDIS_HOST",
    ],
    "cassandra": [
        "CASSANDRA_HOST",
        "CASSANDRA_DATABASE",
    ],
    "elasticsearch": [
        "ELASTICSEARCH_HOST",
    ],
    "neo4j": [
        "NEO4J_HOST",
        "NEO4J_USER",
        "NEO4J_PASSWORD",
    ],
    "qdrant": [
        "QDRANT_HOST",
    ],
    "pinecone": [
        "PINECONE_API_KEY",
    ],
    "milvus": [
        "MILVUS_HOST",
    ],
    "weaviate": [
        "WEAVIATE_HOST",
    ],
    "chromadb": [
        "CHROMADB_HOST",
    ],
    "influxdb": [
        "INFLUXDB_HOST",
        "INFLUXDB_DATABASE",
    ],
}

# Sources whose connections are tied to one database that table names don't carry.
# Comparing two databases of one of these needs a database per target.
DATABASE_PER_TARGET: Dict[str, str] = {
    "snowflake": "SNOWFLAKE_DATABASE",
    "postgresql": "POSTGRES_DATABASE",
    "cockroachdb": "COCKROACH_DATABASE",
    "yugabyte": "YUGABYTE_DATABASE",
}

# Shown to the user when they are asked to enter the FQ table name
FQ_HINTS: Dict[str, str] = {
    "snowflake": (
        "SCHEMA.TABLE              e.g. PUBLIC.ORDERS\n"
        "                          or   DATABASE.SCHEMA.TABLE"
    ),
    "postgresql": "schema.table              e.g. public.orders",
    "mysql": "database.table            e.g. mydb.customers",
    "bigquery": (
        "dataset.table             e.g. my_dataset.orders\n"
        "                          or   project.dataset.table"
    ),
    "databricks": (
        "schema.table              e.g. default.orders\n"
        "                          or   catalog.schema.table"
    ),
    "duckdb": "schema.table              e.g. main.orders",
    "cockroachdb": "schema.table              e.g. public.orders",
    "yugabyte": "schema.table              e.g. public.orders",
    "tidb": "database.table            e.g. mydb.customers",
    "mongodb": (
        "collection                e.g. orders\n"
        "                          or   database.collection"
    ),
    "redis": "key namespace pattern     e.g. user  (expands to user:*) or user:*",
    "cassandra": "keyspace.table            e.g. app.orders",
    "elasticsearch": "index                     e.g. orders",
    "neo4j": "node label                e.g. Order",
    "qdrant": "collection                e.g. orders",
    "pinecone": (
        "index                     e.g. orders\n"
        "                          or   index.namespace"
    ),
    "milvus": "collection                e.g. orders",
    "weaviate": "collection                e.g. Order",
    "chromadb": "collection                e.g. orders",
    "influxdb": "measurement               e.g. orders",
}


# ---------------------------------------------------------------------------
# ConnectionConfig builders
# ---------------------------------------------------------------------------


def build_config(source_type: str) -> ConnectionConfig:
    """Build a ConnectionConfig from environment variables for the given source."""
    if source_type == "snowflake":
        return ConnectionConfig(
            host=os.getenv("SNOWFLAKE_ACCOUNT"),
            username=os.getenv("SNOWFLAKE_USER"),
            password=os.getenv("SNOWFLAKE_PASSWORD"),
            database=os.getenv("SNOWFLAKE_DATABASE"),
            schema_name=os.getenv("SNOWFLAKE_SCHEMA", "PUBLIC"),
            extra_params={
                "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
                "role": os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
                "authenticator": os.getenv("SNOWFLAKE_AUTHENTICATOR", "snowflake"),
            },
        )
    if source_type == "postgresql":
        return ConnectionConfig(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            username=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD"),
            database=os.getenv("POSTGRES_DATABASE"),
            schema_name=os.getenv("POSTGRES_SCHEMA", "public"),
            extra_params={
                "ssl_mode": os.getenv("POSTGRES_SSL_MODE", "prefer"),
            },
        )
    if source_type == "mysql":
        return ConnectionConfig(
            host=os.getenv("MYSQL_HOST", "localhost"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            username=os.getenv("MYSQL_USER"),
            password=os.getenv("MYSQL_PASSWORD"),
            database=os.getenv("MYSQL_DATABASE"),
            extra_params={
                "charset": os.getenv("MYSQL_CHARSET", "utf8mb4"),
            },
        )
    if source_type == "bigquery":
        return ConnectionConfig(
            database=os.getenv("BIGQUERY_PROJECT_ID"),
            schema_name=os.getenv("BIGQUERY_DATASET"),
            extra_params={
                "credentials_path": os.getenv("BIGQUERY_CREDENTIALS_PATH"),
                "location": os.getenv("BIGQUERY_LOCATION", "US"),
            },
        )
    if source_type == "databricks":
        return ConnectionConfig(
            host=os.getenv("DATABRICKS_HOST"),
            extra_params={
                "token": os.getenv("DATABRICKS_TOKEN"),
                "http_path": os.getenv("DATABRICKS_HTTP_PATH"),
                "catalog": os.getenv("DATABRICKS_CATALOG", "main"),
                "schema": os.getenv("DATABRICKS_SCHEMA", "default"),
            },
        )
    if source_type == "duckdb":
        return ConnectionConfig(
            host=os.getenv("DUCKDB_DATABASE", ":memory:"),
            schema_name=os.getenv("DUCKDB_SCHEMA", "main"),
        )
    if source_type == "cockroachdb":
        return ConnectionConfig(
            host=os.getenv("COCKROACH_HOST", "localhost"),
            port=int(os.getenv("COCKROACH_PORT", "26257")),
            username=os.getenv("COCKROACH_USER"),
            password=os.getenv("COCKROACH_PASSWORD"),
            database=os.getenv("COCKROACH_DATABASE"),
            schema_name=os.getenv("COCKROACH_SCHEMA", "public"),
            extra_params={
                "ssl_mode": os.getenv("COCKROACH_SSL_MODE", "prefer"),
            },
        )
    if source_type == "yugabyte":
        return ConnectionConfig(
            host=os.getenv("YUGABYTE_HOST", "localhost"),
            port=int(os.getenv("YUGABYTE_PORT", "5433")),
            username=os.getenv("YUGABYTE_USER"),
            password=os.getenv("YUGABYTE_PASSWORD"),
            database=os.getenv("YUGABYTE_DATABASE"),
            schema_name=os.getenv("YUGABYTE_SCHEMA", "public"),
            extra_params={
                "ssl_mode": os.getenv("YUGABYTE_SSL_MODE", "prefer"),
            },
        )
    if source_type == "tidb":
        return ConnectionConfig(
            host=os.getenv("TIDB_HOST", "localhost"),
            port=int(os.getenv("TIDB_PORT", "4000")),
            username=os.getenv("TIDB_USER"),
            password=os.getenv("TIDB_PASSWORD"),
            database=os.getenv("TIDB_DATABASE"),
            extra_params={
                "charset": os.getenv("TIDB_CHARSET", "utf8mb4"),
            },
        )
    if source_type == "mongodb":
        return ConnectionConfig(
            host=os.getenv("MONGODB_HOST", "localhost"),
            port=int(os.getenv("MONGODB_PORT", "27017")),
            username=os.getenv("MONGODB_USER"),
            password=os.getenv("MONGODB_PASSWORD"),
            database=os.getenv("MONGODB_DATABASE"),
            extra_params={
                "uri": os.getenv("MONGODB_URI"),
                "auth_source": os.getenv("MONGODB_AUTH_SOURCE", "admin"),
            },
        )
    if source_type == "redis":
        return ConnectionConfig(
            host=os.getenv("REDIS_HOST", "localhost"),
            port=int(os.getenv("REDIS_PORT", "6379")),
            password=os.getenv("REDIS_PASSWORD"),
            extra_params={
                "db": int(os.getenv("REDIS_DB", "0")),
            },
        )
    if source_type == "cassandra":
        return ConnectionConfig(
            host=os.getenv("CASSANDRA_HOST", "localhost"),
            port=int(os.getenv("CASSANDRA_PORT", "9042")),
            username=os.getenv("CASSANDRA_USER"),
            password=os.getenv("CASSANDRA_PASSWORD"),
            database=os.getenv("CASSANDRA_DATABASE"),
        )
    if source_type == "elasticsearch":
        return ConnectionConfig(
            host=os.getenv("ELASTICSEARCH_HOST", "localhost"),
            port=int(os.getenv("ELASTICSEARCH_PORT", "9200")),
            username=os.getenv("ELASTICSEARCH_USER"),
            password=os.getenv("ELASTICSEARCH_PASSWORD"),
            extra_params={
                "scheme": os.getenv("ELASTICSEARCH_SCHEME", "https"),
                "api_key": os.getenv("ELASTICSEARCH_API_KEY"),
            },
        )
    if source_type == "neo4j":
        return ConnectionConfig(
            host=os.getenv("NEO4J_HOST", "localhost"),
            port=int(os.getenv("NEO4J_PORT", "7687")),
            username=os.getenv("NEO4J_USER"),
            password=os.getenv("NEO4J_PASSWORD"),
            extra_params={
                "scheme": os.getenv("NEO4J_SCHEME", "bolt"),
            },
        )
    if source_type == "qdrant":
        return ConnectionConfig(
            host=os.getenv("QDRANT_HOST", "localhost"),
            port=int(os.getenv("QDRANT_PORT", "6333")),
            extra_params={
                "api_key": os.getenv("QDRANT_API_KEY"),
            },
        )
    if source_type == "pinecone":
        return ConnectionConfig(
            password=os.getenv("PINECONE_API_KEY"),
            extra_params={
                "namespace": os.getenv("PINECONE_NAMESPACE", ""),
            },
        )
    if source_type == "milvus":
        return ConnectionConfig(
            host=os.getenv("MILVUS_HOST", "localhost"),
            port=int(os.getenv("MILVUS_PORT", "19530")),
            database=os.getenv("MILVUS_DATABASE", "default"),
            extra_params={
                "token": os.getenv("MILVUS_TOKEN"),
            },
        )
    if source_type == "weaviate":
        return ConnectionConfig(
            host=os.getenv("WEAVIATE_HOST", "localhost"),
            port=int(os.getenv("WEAVIATE_PORT", "8080")),
            password=os.getenv("WEAVIATE_API_KEY"),
            extra_params={
                "grpc_port": int(os.getenv("WEAVIATE_GRPC_PORT", "50051")),
            },
        )
    if source_type == "chromadb":
        return ConnectionConfig(
            host=os.getenv("CHROMADB_HOST", "localhost"),
            port=int(os.getenv("CHROMADB_PORT", "8000")),
            password=os.getenv("CHROMADB_API_KEY"),
        )
    if source_type == "influxdb":
        return ConnectionConfig(
            host=os.getenv("INFLUXDB_HOST", "localhost"),
            port=int(os.getenv("INFLUXDB_PORT", "8086")),
            username=os.getenv("INFLUXDB_USER"),
            password=os.getenv("INFLUXDB_PASSWORD"),
            database=os.getenv("INFLUXDB_DATABASE"),
        )
    raise ValueError(f"Unknown source type: {source_type!r}")


# ---------------------------------------------------------------------------
# .env verification
# ---------------------------------------------------------------------------


def check_env(source_type: str) -> Tuple[bool, List[str]]:
    """
    Reload .env and check required vars for source_type.
    Prints a ✓/✗ line for each variable.
    Returns (all_ok, missing_vars).
    """
    load_dotenv(override=True)
    missing: List[str] = []
    for var in REQUIRED_VARS[source_type]:
        if os.getenv(var):
            print(f"    {_green('✓')}  {var}")
        else:
            print(f"    {_red('✗')}  {var}  {_dim('(not set)')}")
            missing.append(var)
    return len(missing) == 0, missing


def verify_config_loop(source_type: str, label: str) -> None:
    """
    Verify .env config for source_type, looping until all required
    variables are present (user updates .env and presses Enter to retry).
    """
    while True:
        print(f"\n  Checking {_bold(label)} ({_cyan(source_type)}) configuration...")
        ok, missing = check_env(source_type)
        if ok:
            print(f"    {_green('All required variables are set.')}")
            return
        print(
            f"\n    {_yellow('⚠')}  Missing: {_bold(', '.join(missing))}\n"
            f"    Please set the above variables in your {_bold('.env')} file\n"
            f"    then press {_bold('Enter')} to re-check (or Ctrl+C to exit)."
        )
        input()


def prompt_database(source_type: str, label: str) -> str:
    """Ask which database a target connects to; Enter keeps the .env value."""
    default = os.getenv(DATABASE_PER_TARGET[source_type], "")
    return input(f"\n  {_bold(label)} database [{_dim(default)}]: ").strip() or default


def connect_with_retry(source_type: str, label: str, ask_database: bool = False):
    """
    Build config, create connector, and connect — retrying on failure.
    With ``ask_database``, first ask which database to use (again on each retry).
    Returns a connected connector, or None if the user declines to retry.
    """
    while True:
        database = prompt_database(source_type, label) if ask_database else None
        print(f"\n  Connecting to {_cyan(source_type)} ({label})...", end=" ", flush=True)
        try:
            cfg = build_config(source_type)
            if database:
                cfg.database = database
            connector = ConnectorFactory.create_connector(source_type, cfg)
            connector.connect()
            method = (
                connector.connection_method_used.value
                if connector.connection_method_used
                else "unknown"
            )
            print(_green(f"✓  {source_type} (via {method})"))
            return connector
        except Exception as exc:
            print(_red(f"✗\n    {exc}"))
            if dev_mode():
                traceback.print_exc()
            ans = input("    Retry? [Y/n]: ").strip().lower()
            if ans not in ("", "y", "yes"):
                return None
