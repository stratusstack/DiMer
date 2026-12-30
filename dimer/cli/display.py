"""Everything the CLI prints about a run: banner, confirmation summary and results."""

from typing import Optional

from dimer.core.compare import AutomaticChoice
from dimer.core.models import Assurance, ComparisonPurpose, DiffAlgorithm, DiffRun, SearchRun
from dimer.cli.console import _bold, _cyan, _dim, _green, _red, _yellow
from dimer.cli.decisions import DiffChoices, needs_join_keys, requested_algorithm


def display_banner() -> None:
    print()
    print(_bold(_cyan("  ╔══════════════════════════════╗")))
    print(_bold(_cyan("  ║    DiMer  —  Data Diff CLI   ║")))
    print(_bold(_cyan("  ╚══════════════════════════════╝")))
    print()
    print(_dim("  Compare tables across any two supported data sources."))
    print(_dim("  Press Ctrl+C at any time to exit.\n"))


def display_step(title: str) -> None:
    """Print a step heading."""
    print(_bold(title))


def _algorithm_line(c: DiffChoices) -> Optional[str]:
    """One-line description of the requested algorithm; None when the library chooses."""
    algorithm = requested_algorithm(c)
    if algorithm == DiffAlgorithm.SCHEMA_DIFF:
        return f"SCHEMA_DIFF  (structure only{', strict' if c.schema_strict else ''}; no data read)"
    if algorithm == DiffAlgorithm.PROFILE_DIFF:
        return f"PROFILE_DIFF  (numeric tolerance={c.aggregate_tolerance}; no row data read)"
    if algorithm == DiffAlgorithm.SKETCH_DIFF:
        return f"SKETCH_DIFF  (relative tolerance={c.aggregate_tolerance}; no row data read)"
    if algorithm == DiffAlgorithm.EMBEDDING_SIMILARITY:
        return (f"EMBEDDING_SIMILARITY  (column={c.vector_column}, metric={c.embedding_metric}, "
                f"threshold={c.embedding_threshold})")
    if algorithm == DiffAlgorithm.BLOOM:
        return f"BLOOM prefilter  (fpr={c.bloom_fpr})"
    if algorithm == DiffAlgorithm.BISECTION:
        return f"BISECTION  (key={c.bisection_key or c.keys1[0]}, threshold={c.bisection_threshold})"
    if algorithm == DiffAlgorithm.SAMPLED:
        return f"SAMPLED  (n={c.sample_size:,}, confidence={c.sample_confidence})"
    return None


def _database_note(database: Optional[str]) -> str:
    return f"  {_dim(f'(database {database})')}" if database else ""


def display_diff_plan(
    src1: str,
    src2: str,
    c: DiffChoices,
    default: AutomaticChoice,
    database1: Optional[str] = None,
    database2: Optional[str] = None,
) -> None:
    """Confirmation summary shown before the user is asked to run the diff."""
    print()
    print("  " + "─" * 54)
    print(f"  Source  : {_cyan(src1):<20} {_bold(c.fq1)}{_database_note(database1)}")
    print(f"  Target  : {_cyan(src2):<20} {_bold(c.fq2)}{_database_note(database2)}")
    if needs_join_keys(c):
        print(f"  Keys    : {', '.join(c.keys1)}  ←→  {', '.join(c.keys2)}")
    else:
        print(f"  Keys    : {_dim('— (not needed for this algorithm)')}")
    algorithm_line = _algorithm_line(c) or f"{default.algorithm.value}  (automatic: {default.reason})"
    print(f"  Algorithm: {algorithm_line}")
    print("  " + "─" * 54)


def display_search_result(run: SearchRun) -> None:
    """Print a human-readable summary of a SearchRun."""
    print()
    print("  " + "─" * 54)

    if run.error:
        print(f"  {_red('✗  ERROR')}  {run.error}")
        print("  " + "─" * 54)
        return

    if run.values_found == run.values_searched:
        headline = _green(f"✓  ALL {run.values_searched:,} values found")
    elif run.values_found:
        headline = _yellow(f"◐  {run.values_found:,} of {run.values_searched:,} values found")
    else:
        headline = _red(f"✗  none of {run.values_searched:,} values found")
    print(f"  {headline}  in {_bold(run.target_table)}")

    print(f"  Mode           : {run.mode}")
    if run.execution_time_seconds is not None:
        print(f"  Elapsed        : {run.execution_time_seconds:.2f}s")
    m = run.metadata or {}
    truncated_note = _dim(" (value cap hit — results are a lower bound)") if m.get("source_values_truncated") else ""
    print(f"  Source values  : {run.values_searched:,} distinct from "
          f"{run.source_table}.{run.source_column}{truncated_note}")
    skipped = m.get("columns_skipped") or []
    skipped_note = _dim(f" (skipped unsearchable: {', '.join(skipped)})") if skipped else ""
    print(f"  Columns        : {len(run.columns_searched)} searched{skipped_note}")

    hit_stats = [s for s in run.column_stats if s.values_matched]
    if hit_stats:
        print(f"\n  {_bold('Per-column hits')} {_dim('(highest hit-rate column likely corresponds to the source column)')}")
        print(f"  {'Column':<28} {'Values matched':>14} {'Occurrences':>12} {'Hit rate':>9}")
        print(f"  {'─'*28} {'─'*14} {'─'*12} {'─'*9}")
        for s in hit_stats[:10]:
            print(f"  {s.column:<28} {s.values_matched:>14,} {s.total_occurrences:>12,} {s.hit_rate:>8.0%}")

    if run.matches:
        show = run.matches[:10]
        print(f"\n  {_bold('Top matches')} (showing {len(show)} of {len(run.matches)}):")
        for match in show:
            print(f"    {_bold(match.value)} → {match.column}  ×{match.occurrence_count:,}")
        evidenced = [mt for mt in show if mt.evidence_rows]
        if evidenced:
            first = evidenced[0]
            row = first.evidence_rows[0]
            sample = ", ".join(f"{k}={v}" for k, v in list(row.items())[:6])
            print(f"  {_dim('Evidence (first row for ' + first.value + ' in ' + first.column + '): ' + sample)}")

    if run.values_not_found:
        total_missing = m.get("values_not_found_count", len(run.values_not_found))
        shown = ", ".join(run.values_not_found[:8])
        suffix = ", ..." if total_missing > 8 else ""
        print(f"\n  {_yellow('Not found')} ({total_missing:,} values): {shown}{suffix}")

    print()
    print("  " + "─" * 54)


def _match_phrase(result: DiffRun) -> str:
    """Verdict wording for a match — claims only what the run proved (ADR-0001 §D2)."""
    purpose = result.purpose
    if purpose == ComparisonPurpose.SAMPLED_VALIDATION:
        return "no differences in the sampled rows (target-only rows not checked)"
    if purpose == ComparisonPurpose.PREFILTER:
        return "no definite differences found (prefilter, not an equality check)"
    if purpose == ComparisonPurpose.SCHEMA:
        return "schemas match"
    if purpose == ComparisonPurpose.PROFILE:
        approx = " (approximate)" if result.assurance == Assurance.APPROXIMATE else ""
        return f"column profiles agree{approx}; rows not compared"
    if purpose == ComparisonPurpose.VECTOR_SIMILARITY:
        return "all vectors within the distance threshold"
    if result.assurance == Assurance.PROBABILISTIC:
        return "tables are identical (unchanged rows confirmed by hash)"
    return "tables are identical"


def _mismatch_phrase(result: DiffRun) -> str:
    if result.purpose == ComparisonPurpose.SCHEMA:
        return "schemas differ"
    if result.purpose == ComparisonPurpose.PROFILE:
        return "column profiles differ"
    return "tables differ"


def display_result(result: DiffRun) -> None:
    """Print a human-readable summary of a DiffRunResult."""
    print()
    print("  " + "─" * 54)

    if result.error:
        print(f"  {_red('✗  ERROR')}  {result.error}")
    elif result.match:
        print(f"  {_green('✓  MATCH')}  — {_match_phrase(result)}")
    else:
        print(f"  {_red('✗  MISMATCH')}  — {_mismatch_phrase(result)}")

    if result.algorithm:
        print(f"  Algorithm      : {result.algorithm}")
    if result.purpose and result.assurance and result.coverage:
        print(f"  Guarantee      : {result.purpose.value} · {result.assurance.value} · {result.coverage.value}")
    excluded = (result.metadata or {}).get('excluded_columns')
    if excluded:
        print(f"  {_yellow('⚠')}  Not compared (incompatible types): {', '.join(excluded)}")
    if result.execution_time_seconds is not None:
        print(f"  Elapsed        : {result.execution_time_seconds:.2f}s")
    if result.algorithm == DiffAlgorithm.BISECTION and result.metadata:
        m = result.metadata
        print(f"  Segments       : {m.get('segment_count', '?')} initial, {m.get('segments_differing', '?')} differing")
        print(f"  Depth          : {m.get('depth_reached', '?')}")

    if result.algorithm == DiffAlgorithm.SCHEMA_DIFF and result.metadata:
        m = result.metadata
        print(f"  Mode           : structure only, no data read"
              f"{' (strict: length/precision/scale compared)' if m.get('strict') else ''}")
        pk_a = m.get('primary_key_source') or []
        pk_b = m.get('primary_key_target') or []
        pk_flag = _green('✓') if m.get('primary_key_match') else _red('✗')
        print(f"  Primary keys   : {pk_flag}  source=({', '.join(pk_a) or '—'})  target=({', '.join(pk_b) or '—'})")
        rc_a = m.get('table_row_count_source')
        rc_b = m.get('table_row_count_target')
        if rc_a is not None or rc_b is not None:
            fmt = lambda v: f"{v:,}" if isinstance(v, int) else "?"
            print(f"  Table rows     : source≈{fmt(rc_a)}  target≈{fmt(rc_b)}  {_dim('(catalog estimate)')}")

    if result.algorithm == DiffAlgorithm.PROFILE_DIFF and result.metadata:
        m = result.metadata
        print(f"  Mode           : per-column aggregate profile, no row data read")
        print(f"  Numeric tol.   : ±{m.get('numeric_tolerance', '?')} (relative)")
        print(f"  Columns        : {m.get('columns_profiled', '?')} profiled")
        rc_a = m.get('table_row_count_source')
        rc_b = m.get('table_row_count_target')
        if rc_a is not None or rc_b is not None:
            fmt = lambda v: f"{v:,}" if isinstance(v, int) else "?"
            print(f"  Table rows     : source={fmt(rc_a)}  target={fmt(rc_b)}")
        print(f"  {_yellow('⚠')}  Triage signal only: equal profiles do NOT prove equal rows")

    if result.algorithm == DiffAlgorithm.SKETCH_DIFF and result.metadata:
        m = result.metadata
        print(f"  Mode           : approximate per-column cardinality/median, no row data read")
        print(f"  Relative tol.  : ±{m.get('relative_tolerance', '?')}")
        print(f"  Columns        : {m.get('columns_profiled', '?')} profiled")
        print(f"  Distinct algo  : source={m.get('distinct_algorithm_source', '?')}  "
              f"target={m.get('distinct_algorithm_target', '?')}")
        print(f"  Median algo    : source={m.get('median_algorithm_source', '?')}  "
              f"target={m.get('median_algorithm_target', '?')}")
        rc_a = m.get('table_row_count_source')
        rc_b = m.get('table_row_count_target')
        if rc_a is not None or rc_b is not None:
            fmt = lambda v: f"{v:,}" if isinstance(v, int) else "?"
            print(f"  Table rows     : source={fmt(rc_a)}  target={fmt(rc_b)}")
        print(f"  {_yellow('⚠')}  Triage signal only — estimates are approximate by design")

    if result.algorithm == DiffAlgorithm.BLOOM and result.metadata:
        m = result.metadata
        comparable = m.get('hash_comparable', False)
        print(f"  Prefilter      : FPR={m.get('bloom_fpr', '?')}, "
              f"{m.get('bloom_bits_per_side', '?'):,} bits/side, "
              f"{m.get('bloom_hash_count', '?')} hash fns")
        print(f"  Definite diffs : +{m.get('definite_added', 0):,} added, "
              f"-{m.get('definite_deleted', 0):,} deleted, "
              f"~{m.get('definite_modified', 0):,} modified")
        if not comparable:
            print(f"  {_yellow('⚠')}  Different source types — key membership only (MODIFIED not detectable)")
        if m.get('unhashed_columns'):
            print(f"  {_yellow('⚠')}  Not checked (declared types differ): {', '.join(m['unhashed_columns'])}")
        print(f"  {_yellow('⚠')}  Prefilter result: differences shown are certain; a clean result")
        print(f"     may still hide up to ~{m.get('bloom_fpr', 0):.0%} of real diffs — verify with HASH_DIFF/BISECTION")

    if result.algorithm == DiffAlgorithm.EMBEDDING_SIMILARITY and result.metadata:
        m = result.metadata
        print(f"  Vector column  : {m.get('vector_column', '?')}")
        print(f"  Metric         : {m.get('distance_metric', '?')} (threshold {m.get('distance_threshold', '?')})")
        print(f"  Compared pairs : {m.get('compared_pairs', 0):,}")
        if m.get('mean_distance') is not None:
            print(f"  Distance       : mean {m.get('mean_distance')}, max {m.get('max_distance')}")
        if m.get('over_threshold'):
            print(f"  Over threshold : {m.get('over_threshold'):,}")
        if m.get('dimension_mismatches'):
            print(f"  {_yellow('Dim mismatches')} : {m.get('dimension_mismatches'):,}")
        if m.get('parse_failures'):
            print(f"  {_yellow('Parse failures')} : {m.get('parse_failures'):,}")

    if result.algorithm == DiffAlgorithm.SAMPLED and result.metadata:
        m = result.metadata
        n = m.get('sample_size', 0)
        full = m.get('source_row_count_full', 0)
        conf_pct = int(m.get('confidence_level', 0.95) * 100)
        n_str = f"{n:,}" if isinstance(n, int) else str(n)
        full_str = f"{full:,}" if isinstance(full, int) else str(full)
        print(f"  Sample size    : {n_str} of {full_str} source rows")
        print(f"  Observed diff  : {m.get('estimated_diff_pct', 0):.2f}% in sample")
        print(f"  {conf_pct}% CI          : [{m.get('ci_lower', 0):.2f}%, {m.get('ci_upper', 0):.2f}%]")
        print(f"  Margin of error: ±{m.get('margin_of_error', 0):.2f}%")
        est = m.get('estimated_total_diffs', 0)
        print(f"  Est. total diffs: ~{est:,} rows (extrapolated)")
        print(f"  {_yellow('⚠')}  ADDED rows in target are not detected (source-perspective only)")

    # Row count summary (SCHEMA_DIFF / PROFILE_DIFF / SKETCH_DIFF count columns, not rows)
    s = result.summary
    if s is not None:
        column_mode = result.algorithm in (
            DiffAlgorithm.SCHEMA_DIFF, DiffAlgorithm.PROFILE_DIFF, DiffAlgorithm.SKETCH_DIFF
        )
        unit_src = "Source columns" if column_mode else "Source rows   "
        unit_tgt = "Target columns" if column_mode else "Target rows   "
        if result.algorithm == DiffAlgorithm.PROFILE_DIFF:
            modified_hint = "(profile stats differ)"
        elif result.algorithm == DiffAlgorithm.SKETCH_DIFF:
            modified_hint = "(estimates differ)"
        elif column_mode:
            modified_hint = "(attributes differ)"
        else:
            modified_hint = "(values differ)"
        print(f"  {unit_src} : {s.source_row_count:,}")
        print(f"  {unit_tgt} : {s.target_row_count:,}")
        if not result.match:
            if s.added_count:
                print(f"  {_green('Added')}          : {s.added_count:,}  (in target, not in source)")
            if s.deleted_count:
                print(f"  {_red('Deleted')}        : {s.deleted_count:,}  (in source, not in target)")
            if s.modified_count:
                print(f"  {_yellow('Modified')}       : {s.modified_count:,}  {modified_hint}")
            print(f"  Matched        : {s.matched_count:,}")

    if result.common_columns:
        print(f"  Common columns : {len(result.common_columns)}")

    # Schema differences
    diff = result.schema_differences or {}
    only_a = diff.get("columns_only_in_a", [])
    only_b = diff.get("columns_only_in_b", [])
    type_diffs = diff.get("column_type_differences", [])
    rc_delta = diff.get("row_count_difference")

    if only_a:
        print(f"  {_yellow('Cols only in source:')} {', '.join(only_a)}")
    if only_b:
        print(f"  {_yellow('Cols only in target:')} {', '.join(only_b)}")
    if type_diffs:
        print(f"  {_yellow('Type differences:')}")
        for td in type_diffs:
            col = td.get("column", "?")
            ta = td.get("table_a", {})
            tb = td.get("table_b", {})
            print(f"    {col}: source={ta.get('type')}  target={tb.get('type')}")
    if rc_delta is not None:
        sign = "+" if rc_delta > 0 else ""
        print(f"  Row Δ (schema) : {sign}{rc_delta}")

    # Modified row detail (show up to 5 in the CLI)
    modified = result.modified_rows()
    detailed = [r for r in modified if r.source_values is not None]
    if detailed:
        show = detailed[:5]
        print(f"\n  {_yellow('Modified row details')} (showing {len(show)} of {len(modified)}):")
        for row_diff in show:
            key_str = ", ".join(f"{k}={v}" for k, v in row_diff.key_values.items())
            print(f"\n  {_bold('Key:')} {key_str}")
            print(f"  {'Column':<28} {'Source':<20} {'Target'}")
            print(f"  {'─'*28} {'─'*20} {'─'*20}")
            for col in (row_diff.mismatched_columns or []):
                src_val = str(row_diff.source_values.get(col, '')) if row_diff.source_values else ''
                tgt_val = str(row_diff.target_values.get(col, '')) if row_diff.target_values else ''
                flag = _red("←")
                print(f"  {col:<28} {src_val:<20} {tgt_val}  {flag}")

    print()
    print("  " + "─" * 54)
