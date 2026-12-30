"""The CLI's flow: the four steps and the comparison loop, top to bottom.

Read this file to follow what the user is asked and in what order.  The
rules behind each branch live in ``decisions.py``; question wording is in
``prompts.py`` and output formatting in ``display.py``.
"""

import sys
import traceback
from typing import Any

from dotenv import load_dotenv

from dimer.core.compare import Diffcheck, automatic_choice
from dimer.core.models import DiffRun
from dimer.core.search import VALUE_SEARCH_DEFAULT_MAX_VALUES, ValueSearch
from dimer.core.table_names import TableNameError
from dimer.cli.console import _bold, _cyan, _dim, _red, configure_logging, dev_mode
from dimer.cli.decisions import (
    DiffChoices,
    build_comparison_configs,
    needs_join_keys,
    offers_bisection,
    offers_cross_database_options,
)
from dimer.cli.display import (
    display_banner,
    display_diff_plan,
    display_result,
    display_search_result,
    display_step,
)
from dimer.cli.prompts import (
    detect_or_prompt_keys,
    prompt_aggregate_diff,
    prompt_bisection,
    prompt_bloom,
    prompt_embedding,
    prompt_fq_table,
    prompt_match_mode,
    prompt_sampling,
    prompt_schema_diff,
    prompt_task,
    select_source,
)
from dimer.cli.saving import save_run
from dimer.cli.sources import DATABASE_PER_TARGET, connect_with_retry, verify_config_loop


def _yes(prompt: str) -> bool:
    """Ask a [Y/n] question; Enter means yes."""
    return input(prompt).strip().lower() in ("", "y", "yes")


def main() -> None:
    """Entry point for the DiMer interactive data diff CLI."""
    configure_logging(debug="-dev" in sys.argv)
    load_dotenv()
    display_banner()

    connector1 = None
    connector2 = None

    try:
        display_step("── Step 1: Select data sources ───────────────────────────")
        src1 = select_source("Target 1 source")
        src2 = select_source("Target 2 source")

        display_step("\n── Step 2: Verify .env configuration ─────────────────────")
        verify_config_loop(src1, "Target 1")
        if src2 != src1:
            verify_config_loop(src2, "Target 2")
        else:
            print(
                f"\n  {_dim('Both targets use the same source type')} ({_cyan(src1)})"
                f"{_dim(' — configuration already verified.')}"
            )

        display_step("\n── Step 3: Establish connections ──────────────────────────")
        # Both targets read the same .env variables, so let each pick its own database
        ask_database = src1 == src2 and src1 in DATABASE_PER_TARGET
        connector1 = connect_with_retry(src1, "Target 1", ask_database)
        if connector1 is None:
            print(_dim("  Exiting."))
            return

        connector2 = connect_with_retry(src2, "Target 2", ask_database)
        if connector2 is None:
            print(_dim("  Exiting."))
            return

        comparison_loop(connector1, src1, connector2, src2)

    except KeyboardInterrupt:
        print(f"\n\n  {_dim('Goodbye!')}")
    finally:
        for conn in (connector1, connector2):
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


def comparison_loop(connector1: Any, src1: str, connector2: Any, src2: str) -> None:
    """Step 4: run diffs or value searches until the user is done."""
    while True:
        display_step("\n── Step 4: Asset comparison ───────────────────────────────")

        if prompt_task() == "search":
            run_value_search(connector1, src1, connector2, src2)
            again = "\n  Run another comparison or search? [Y/n]: "
        else:
            run_diff(connector1, src1, connector2, src2)
            again = "\n  Compare another table? [Y/n]: "

        if not _yes(again):
            break


def collect_diff_choices(connector1: Any, src1: str, connector2: Any, src2: str) -> DiffChoices:
    """Ask the diff questions in order; each answer can close off later questions."""
    c = DiffChoices(
        fq1=prompt_fq_table(src1, "Target 1"),
        fq2=prompt_fq_table(src2, "Target 2"),
    )

    # Schema-only and aggregate-only diffs need no join keys, so they are offered first.
    c.use_schema_diff, c.schema_strict = prompt_schema_diff()
    if not c.use_schema_diff:
        c.use_profile_diff, c.use_sketch_diff, c.aggregate_tolerance = prompt_aggregate_diff()

    if not needs_join_keys(c):
        return c

    c.keys1, meta1 = detect_or_prompt_keys(connector1, c.fq1, "Target 1")
    c.keys2, meta2 = detect_or_prompt_keys(connector2, c.fq2, "Target 2")

    # Embedding similarity applies to vector columns regardless of topology.
    c.use_embedding, c.vector_column, c.embedding_metric, c.embedding_threshold = prompt_embedding()

    if not offers_cross_database_options(c, automatic_choice(connector1, connector2).algorithm):
        return c

    # Each of these is an alternative to the default full diff; the first "yes" ends the questions.
    c.use_bloom, c.bloom_fpr = prompt_bloom()
    if c.use_bloom:
        return c

    if offers_bisection(connector1, connector2):
        c.use_bisection, c.bisection_key, c.bisection_threshold = prompt_bisection(
            c.fq1, c.fq2, c.keys1, meta1.row_count, meta2.row_count
        )
    if c.use_bisection:
        return c

    c.use_sampling, c.sample_size, c.sample_confidence = prompt_sampling()
    return c


def run_diff(connector1: Any, src1: str, connector2: Any, src2: str) -> None:
    """Collect the choices for one diff, confirm, run it, show it and offer to save it."""
    try:
        choices = collect_diff_choices(connector1, src1, connector2, src2)
    except TableNameError as exc:
        print(f"    {_red('✗')}  {exc}")
        return

    display_diff_plan(
        src1, src2, choices, automatic_choice(connector1, connector2),
        connector1.connection_config.database, connector2.connection_config.database,
    )

    if not _yes("\n  Run diff? [Y/n]: "):
        print(_dim("  Skipped."))
        return

    print("\n  Running comparison...", flush=True)
    try:
        db1, db2 = build_comparison_configs(choices)
        result: DiffRun = Diffcheck(connector1, connector2, db1, db2).compare()
        display_result(result)

        if _yes("  Save results? [Y/n]: "):
            sov = input("  Save original values for modified rows? [y/N]: ").strip().lower()
            save_run(
                result,
                src1, connector1,
                src2, connector2,
                choices.fq1, choices.keys1, choices.fq2, choices.keys2,
                save_original_values=sov in ("y", "yes"),
            )
    except Exception as exc:
        print(f"\n  {_red('✗  Comparison failed:')} {exc}")
        if dev_mode():
            traceback.print_exc()


def run_value_search(connector1, src1: str, connector2, src2: str) -> None:
    """Interactive UC10 flow: prompt, run the search, and display the result.

    Target 1 is the *source of values*; Target 2 is the table searched.
    """
    if not (getattr(connector1, "SUPPORTS_SQL", True) and getattr(connector2, "SUPPORTS_SQL", True)):
        print(f"\n  {_red('✗')}  Value search requires SQL sources on both sides "
              f"(non-SQL connectors are not supported yet).")
        return

    print(f"\n  {_dim('Target 1 provides the values; Target 2 is searched for them.')}")
    fq_source = prompt_fq_table(src1, "Target 1 (source of values)")

    source_column = ""
    while not source_column:
        source_column = input("    Column whose values to search for: ").strip()
        if not source_column:
            print(f"    {_red('A source column is required.')}")

    fq_target = prompt_fq_table(src2, "Target 2 (searched table)")

    raw_cols = input(
        f"    Target columns to search {_dim('(comma-separated; empty = all searchable columns)')}: "
    ).strip()
    target_columns = [c.strip() for c in raw_cols.split(",") if c.strip()] or None

    mode = prompt_match_mode()

    raw_max = input(
        f"  Max distinct source values [{_dim(str(VALUE_SEARCH_DEFAULT_MAX_VALUES))}]: "
    ).strip()
    max_values = (
        int(raw_max) if raw_max.isdigit() and int(raw_max) > 0
        else VALUE_SEARCH_DEFAULT_MAX_VALUES
    )

    # Confirmation summary
    print()
    print("  " + "─" * 54)
    print(f"  Values  : {_cyan(src1):<20} {_bold(fq_source)}.{_bold(source_column)}")
    print(f"  Search  : {_cyan(src2):<20} {_bold(fq_target)}"
          f"  ({', '.join(target_columns) if target_columns else 'all searchable columns'})")
    print(f"  Mode    : {mode}  (max {max_values:,} values)")
    print("  " + "─" * 54)

    ans = input("\n  Run search? [Y/n]: ").strip().lower()
    if ans not in ("", "y", "yes"):
        print(_dim("  Skipped."))
        return

    print("\n  Running value search...", flush=True)
    try:
        run = ValueSearch(
            connector1,
            connector2,
            {"fq_table_name": fq_source, "source_column": source_column, "max_values": max_values},
            {"fq_table_name": fq_target, **({"target_columns": target_columns} if target_columns else {})},
            mode=mode,
        ).search()
        display_search_result(run)
        print(f"  {_dim('Search runs are not persisted yet (search_run tables are on the backlog).')}")
    except Exception as exc:
        print(f"\n  {_red('✗  Value search failed:')} {exc}")
        if dev_mode():
            traceback.print_exc()
