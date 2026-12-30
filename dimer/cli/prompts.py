"""Every question the CLI asks. Each function prompts, validates and returns the answer."""

from typing import List, Optional, Tuple

from dimer.core.compare import (
    BISECTION_DEFAULT_THRESHOLD,
    BLOOM_DEFAULT_FPR,
    EMBEDDING_DEFAULT_METRIC,
    EMBEDDING_DEFAULT_THRESHOLD,
    PROFILE_DEFAULT_NUMERIC_TOLERANCE,
    SAMPLED_DEFAULT_CONFIDENCE,
    SAMPLED_DEFAULT_SIZE,
    SKETCH_DEFAULT_RELATIVE_TOLERANCE,
)
from dimer.core.models import SearchMode, TableMetadata
from dimer.core.table_names import TableNameError, get_sql_table_metadata
from dimer.cli.sources import FQ_HINTS, SUPPORTED_SOURCES
from dimer.cli.console import _bold, _cyan, _dim, _green, _red, _yellow


def select_source(label: str) -> str:
    """Display a numbered menu of supported sources and return the chosen one."""
    print(f"\n  {_bold(label + ':')} ")
    for i, src in enumerate(SUPPORTED_SOURCES, 1):
        print(f"    {_cyan(str(i))}.  {src}")
    while True:
        raw = input(f"\n    Enter number (1–{len(SUPPORTED_SOURCES)}): ").strip()
        if raw.isdigit():
            idx = int(raw) - 1
            if 0 <= idx < len(SUPPORTED_SOURCES):
                chosen = SUPPORTED_SOURCES[idx]
                print(f"    → {_green(chosen)}")
                return chosen
        print(f"    {_red('Invalid choice.')}  Please enter a number between 1 and {len(SUPPORTED_SOURCES)}.")


def prompt_fq_table(source_type: str, label: str) -> str:
    """
    Prompt for a fully-qualified table name, showing a source-specific
    format hint.  Returns the raw string entered by the user.
    """
    hint = FQ_HINTS[source_type]
    print(f"\n  {_bold(label)} ({_cyan(source_type)}) — table name")
    for line in hint.splitlines():
        print(f"    {_dim(line)}")
    while True:
        raw = input("    > ").strip()
        if raw:
            return raw
        print(f"    {_red('Table name cannot be empty.')}")


def _parse_non_sql_name(fq_table: str) -> Tuple[Optional[str], str]:
    """
    Split a non-SQL source's name into (schema, table).

    Handles:
      - "table"              → (None, "table")
      - "schema.table"       → ("schema", "table")
      - "cat.schema.table"   → ("schema", "table")   ← last two parts used
    Strips surrounding quotes/backticks from each part.
    """
    parts = [p.strip().strip('"').strip("`") for p in fq_table.split(".")]
    if len(parts) == 1:
        return None, parts[0]
    return parts[-2], parts[-1]


def detect_or_prompt_keys(connector, fq_table: str, label: str) -> Tuple[List[str], TableMetadata]:
    """
    Try to detect primary key columns from table metadata.
    If found, ask the user to confirm or override.
    If not found (or metadata unavailable), prompt for manual entry.

    Raises if get_table_metadata() fails — metadata is mandatory.

    Returns:
        (keys, metadata)
    """
    detected: List[str] = []

    print(f"\n  Detecting join keys for {_bold(label)} ({_cyan(fq_table)})...")
    try:
        if getattr(connector, "SUPPORTS_SQL", True):
            metadata = get_sql_table_metadata(connector, fq_table)
        else:
            schema, table = _parse_non_sql_name(fq_table)
            metadata = connector.get_table_metadata(table, schema_name=schema)
        detected = [col.name for col in metadata.columns if col.is_primary_key]
    except TableNameError:
        raise  # the caller reports it and lets the user try again
    except Exception as e:
        print(f"    {_red('✗')}  Could not read table metadata for {fq_table}: {e}")
        raise

    if detected:
        print(f"    {_green('✓')}  Primary keys detected: {_bold(', '.join(detected))}")
        ans = input("    Use these as join keys? [Y/n]: ").strip().lower()
        if ans in ("", "y", "yes"):
            return detected, metadata

    # Manual entry
    print(f"    {_dim('Enter the column(s) to use as join keys (comma-separated).')}")
    while True:
        raw = input("    > ").strip()
        keys = [k.strip() for k in raw.split(",") if k.strip()]
        if keys:
            return keys, metadata
        print(f"    {_red('At least one key column is required.')}")


# ---------------------------------------------------------------------------
# Bisection prompt
# ---------------------------------------------------------------------------


def prompt_bisection(
    fq1: str,
    fq2: str,
    keys1: List[str],
    row_count1: Optional[int],
    row_count2: Optional[int],
) -> Tuple[bool, Optional[str], int]:
    """Prompt the user about whether to use the BISECTION algorithm.

    Uses pre-fetched row counts from table metadata; auto-suggests bisection
    when either table exceeds 1 million rows.

    Returns:
        (use_bisection, bisection_key_override, threshold)
    """
    ROW_SUGGEST_THRESHOLD = 1_000_000

    print(f"\n  {_bold('Algorithm selection')}")

    if row_count1 is not None:
        print(f"  Source row count from {fq1}: {row_count1:,}")
    else:
        print(f"  {_yellow('⚠')}  Row count unavailable for {fq1} — auto-suggest disabled.")
    if row_count2 is not None:
        print(f"  Source row count from {fq2}: {row_count2:,}")
    else:
        print(f"  {_yellow('⚠')}  Row count unavailable for {fq2} — auto-suggest disabled.")

    row_count_threshold_exceeded1 = (row_count1 is not None and row_count1 > ROW_SUGGEST_THRESHOLD) 
    row_count_threshold_exceeded2 = (row_count2 is not None and row_count2 > ROW_SUGGEST_THRESHOLD)
    auto_suggest = row_count_threshold_exceeded1 or row_count_threshold_exceeded2
    if auto_suggest:
        print(
            f"  {_yellow('⚠')}  Large table detected ({row_count1 if row_count_threshold_exceeded1 else row_count2:,} rows). "
            f"BISECTION algorithm recommended."
        )

    prompt = "  Use BISECTION algorithm? [Y/n]: " if auto_suggest else "  Use BISECTION algorithm? [y/N]: "
    ans = input(prompt).strip().lower()

    if auto_suggest:
        use_bisection = ans not in ("n", "no")
    else:
        use_bisection = ans in ("y", "yes")

    if not use_bisection:
        return False, None, BISECTION_DEFAULT_THRESHOLD

    # Optional bisection key override
    default_key = keys1[0] if keys1 else ""
    raw_key = input(
        f"  Bisection key column [{_dim(default_key)}]: "
    ).strip()
    bisection_key: Optional[str] = raw_key if raw_key else None

    # Optional threshold override
    raw_threshold = input(
        f"  Threshold rows/segment [{_dim(str(BISECTION_DEFAULT_THRESHOLD))}]: "
    ).strip()
    threshold = int(raw_threshold) if raw_threshold.isdigit() and int(raw_threshold) > 0 else BISECTION_DEFAULT_THRESHOLD

    return True, bisection_key, threshold


def prompt_schema_diff() -> "Tuple[bool, bool]":
    """Prompt the user about running a schema-only (structure) diff.

    Compares catalog metadata — column sets, types, nullability, primary
    keys — without reading any data rows.  No join keys are needed.

    Returns:
        (use_schema_diff, schema_strict)
    """
    print(f"\n  {_bold('Schema-only diff')} {_dim('(structure compare; no data read)')}")
    print(f"  {_dim('Compares column sets, types, nullability and primary keys')}")
    print(f"  {_dim('from catalog metadata. Useful as a CI/CD gate before a data diff.')}")

    ans = input("  Compare schemas only (no data)? [y/N]: ").strip().lower()
    if ans not in ("y", "yes"):
        return False, False

    strict = input(
        "  Strict mode — also compare length/precision/scale? "
        f"{_dim('(noisy across engines)')} [y/N]: "
    ).strip().lower() in ("y", "yes")

    return True, strict


def prompt_aggregate_diff() -> "Tuple[bool, bool, float]":
    """Prompt the user to choose between PROFILE_DIFF, SKETCH_DIFF, or neither.

    Both algorithms compare per-column aggregates instead of row data (no
    join keys needed) — the choice is exact-but-heavier vs. approximate-
    but-cheap-at-scale.

    Returns:
        (use_profile_diff, use_sketch_diff, tolerance) — tolerance is
        PROFILE_DEFAULT_NUMERIC_TOLERANCE / SKETCH_DEFAULT_RELATIVE_TOLERANCE
        for whichever mode was chosen (unused for the other).
    """
    print(f"\n  {_bold('Aggregate diff')} {_dim('(per-column stats instead of row data; cheap triage)')}")
    print(f"    {_cyan('1')}. {_bold('PROFILE_DIFF')}  {_dim('— exact count/nulls/distinct/min/max/avg/sum per column')}")
    print(f"    {_cyan('2')}. {_bold('SKETCH_DIFF')}   {_dim('— approximate cardinality (HLL-family) + approximate median; cheaper at huge scale')}")
    print(f"    {_cyan('3')}. {_dim('Skip — use a row-level diff instead')}")

    raw = input("  Enter number (1-3) [3]: ").strip()

    if raw == "1":
        print(f"  {_dim('Equal profiles do NOT prove equal rows — this is a triage signal.')}")
        raw_tol = input(
            f"  Numeric tolerance (relative) [{_dim(str(PROFILE_DEFAULT_NUMERIC_TOLERANCE))}]: "
        ).strip()
        try:
            tolerance = float(raw_tol) if raw_tol else PROFILE_DEFAULT_NUMERIC_TOLERANCE
            if tolerance < 0:
                tolerance = PROFILE_DEFAULT_NUMERIC_TOLERANCE
        except ValueError:
            tolerance = PROFILE_DEFAULT_NUMERIC_TOLERANCE
        return True, False, tolerance

    if raw == "2":
        print(f"  {_dim('Uses each engine native sketch function where available')}")
        print(f"  {_dim('(HyperLogLog-family / t-Digest / Greenwald-Khanna); falls back to')}")
        print(f"  {_dim('exact COUNT(DISTINCT)/PERCENTILE_CONT where an engine has none.')}")
        raw_tol = input(
            f"  Relative tolerance [{_dim(str(SKETCH_DEFAULT_RELATIVE_TOLERANCE))}]: "
        ).strip()
        try:
            tolerance = float(raw_tol) if raw_tol else SKETCH_DEFAULT_RELATIVE_TOLERANCE
            if tolerance < 0:
                tolerance = SKETCH_DEFAULT_RELATIVE_TOLERANCE
        except ValueError:
            tolerance = SKETCH_DEFAULT_RELATIVE_TOLERANCE
        return False, True, tolerance

    return False, False, PROFILE_DEFAULT_NUMERIC_TOLERANCE


def prompt_embedding() -> "Tuple[bool, Optional[str], str, float]":
    """Prompt the user about whether to use the EMBEDDING_SIMILARITY algorithm.

    Intended for vector sources (e.g. pgvector columns) where float noise
    between index builds makes row-hash equality meaningless.

    Returns:
        (use_embedding, vector_column, distance_metric, distance_threshold)
    """
    print(f"\n  {_bold('Embedding similarity')} {_dim('(vector columns, e.g. pgvector)')}")
    print(f"  {_dim('Rows are MODIFIED when the vector distance exceeds a tolerance,')}")
    print(f"  {_dim('instead of exact value equality.')}")

    ans = input("  Compare an embedding/vector column? [y/N]: ").strip().lower()
    if ans not in ("y", "yes"):
        return False, None, EMBEDDING_DEFAULT_METRIC, EMBEDDING_DEFAULT_THRESHOLD

    vector_column = ""
    while not vector_column:
        vector_column = input("  Vector column name: ").strip()
        if not vector_column:
            print(f"    {_red('Vector column is required for embedding similarity.')}")

    raw_metric = input(f"  Distance metric (cosine / l2) [{_dim(EMBEDDING_DEFAULT_METRIC)}]: ").strip().lower()
    metric = raw_metric if raw_metric in ("cosine", "l2") else EMBEDDING_DEFAULT_METRIC

    raw_thresh = input(f"  Distance threshold [{_dim(str(EMBEDDING_DEFAULT_THRESHOLD))}]: ").strip()
    try:
        threshold = float(raw_thresh) if raw_thresh else EMBEDDING_DEFAULT_THRESHOLD
    except ValueError:
        threshold = EMBEDDING_DEFAULT_THRESHOLD

    return True, vector_column, metric, threshold


def prompt_bloom() -> "Tuple[bool, float]":
    """Prompt the user about whether to run the BLOOM prefilter.

    Returns:
        (use_bloom, bloom_fpr)
    """
    print(f"\n  {_bold('Bloom prefilter')} {_dim('(cheap definitely-differs signal; not an exact diff)')}")
    print(f"  {_dim('Fetches only keys + row hashes; reported differences are certain,')}")
    print(f"  {_dim('but up to the false-positive rate of real differences may be missed.')}")

    ans = input("  Run BLOOM prefilter instead of a full diff? [y/N]: ").strip().lower()
    if ans not in ("y", "yes"):
        return False, BLOOM_DEFAULT_FPR

    raw_fpr = input(f"  Target false-positive rate [{_dim(str(BLOOM_DEFAULT_FPR))}]: ").strip()
    try:
        fpr = float(raw_fpr) if raw_fpr else BLOOM_DEFAULT_FPR
        if not (0.0 < fpr < 1.0):
            print(f"  {_yellow('⚠')}  FPR must be between 0 and 1; defaulting to {BLOOM_DEFAULT_FPR}.")
            fpr = BLOOM_DEFAULT_FPR
    except ValueError:
        fpr = BLOOM_DEFAULT_FPR

    return True, fpr


def prompt_sampling() -> "Tuple[bool, int, float]":
    """Prompt the user about whether to use the SAMPLED algorithm.

    Only offered for cross-database comparisons.

    Returns:
        (use_sampling, sample_size, confidence)
    """
    print(f"\n  {_bold('Sampling')} {_dim('(statistical alternative to full table fetch)')}")
    print(f"  {_dim('Samples source rows → fetches matching rows in target → estimates diff rate.')}")
    print(f"  {_yellow('⚠')}  {_dim('ADDED rows in target are not detected (source-perspective only).')}")

    ans = input("  Use SAMPLED algorithm? [y/N]: ").strip().lower()
    if ans not in ("y", "yes"):
        return False, SAMPLED_DEFAULT_SIZE, SAMPLED_DEFAULT_CONFIDENCE

    # Sample size
    print(f"  {_dim('Guidance — rows needed for target margin of error at 95% confidence:')}")
    print(f"  {_dim('  ±5% → 385   ±2% → 2,401   ±1% → 9,604   ±0.5% → 38,416')}")
    raw_n = input(f"  Sample size [{_dim(str(SAMPLED_DEFAULT_SIZE))}]: ").strip()
    sample_size = int(raw_n) if raw_n.isdigit() and int(raw_n) > 0 else SAMPLED_DEFAULT_SIZE

    # Confidence level
    raw_conf = input(f"  Confidence level (0.90 / 0.95 / 0.99) [{_dim('0.95')}]: ").strip()
    try:
        conf = float(raw_conf) if raw_conf else SAMPLED_DEFAULT_CONFIDENCE
        if conf not in (0.90, 0.95, 0.99):
            print(f"  {_yellow('⚠')}  Unrecognised confidence level; defaulting to 0.95.")
            conf = SAMPLED_DEFAULT_CONFIDENCE
    except ValueError:
        conf = SAMPLED_DEFAULT_CONFIDENCE

    return True, sample_size, conf


# ---------------------------------------------------------------------------
# Value search prompts (UC10)
# ---------------------------------------------------------------------------


def prompt_task() -> str:
    """Ask whether to run a diff or a value search. Returns 'diff' or 'search'."""
    print(f"\n  {_bold('Task:')}")
    print(f"    {_cyan('1')}. {_bold('Data diff')}     {_dim('— compare two assets (rows, schema, or aggregates)')}")
    print(f"    {_cyan('2')}. {_bold('Value search')}  {_dim('— find where one column values occur in another table')}")
    raw = input("  Enter number (1-2) [1]: ").strip()
    return "search" if raw == "2" else "diff"


def prompt_match_mode() -> SearchMode:
    """Ask which matching type to use for a value search.

    Shows a one-liner per mode so the user can weigh precision vs cost.
    """
    print(f"\n  {_bold('Matching type:')}")
    print(f"    {_cyan('1')}. {_bold('EXACT')}    {_dim('— value must equal a target cell exactly (pushdown IN semi-join; fast, index-friendly)')}")
    print(f"    {_cyan('2')}. {_bold('PATTERN')}  {_dim('— value matches anywhere inside a target cell (LIKE %value%; full column scan, slower)')}")
    raw = input("  Enter number (1-2) [1]: ").strip()
    return SearchMode.PATTERN if raw == "2" else SearchMode.EXACT
