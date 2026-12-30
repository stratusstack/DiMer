"""Saving a finished diff run to the history database."""

import traceback
from typing import List

from dimer.core.models import DiffRun
from dimer.cli.console import _dim, _green, _yellow, dev_mode


def save_run(
    result: DiffRun,
    src1_type: str,
    connector1,
    src2_type: str,
    connector2,
    fq1: str,
    keys1: List[str],
    fq2: str,
    keys2: List[str],
    save_original_values: bool,
) -> None:
    """Persist a completed DiffRun to the configured database."""
    from dimer.persistence.config import get_db_url
    from dimer.persistence.repository import (
        delete_old_runs,
        ensure_defaults,
        get_db,
        get_or_create_diff_job,
        get_or_create_project_source,
        save_diff_run,
    )

    db_url = get_db_url()
    try:
        with get_db(db_url) as db:
            project_id, user_id = ensure_defaults(db)

            cfg1 = connector1.connection_config
            src_a_id = get_or_create_project_source(
                db,
                project_id=project_id,
                source_type=src1_type,
                source_name=f"{src1_type}:{cfg1.host or ''}:{cfg1.database or ''}",
                host=cfg1.host,
                port=cfg1.port,
                db_name=cfg1.database,
                user_id=user_id,
            )

            cfg2 = connector2.connection_config
            src_b_id = get_or_create_project_source(
                db,
                project_id=project_id,
                source_type=src2_type,
                source_name=f"{src2_type}:{cfg2.host or ''}:{cfg2.database or ''}",
                host=cfg2.host,
                port=cfg2.port,
                db_name=cfg2.database,
                user_id=user_id,
            )

            job_id = get_or_create_diff_job(
                db, project_id, src_a_id, fq1, src_b_id, fq2, keys1,
            )

            run_id = save_diff_run(
                db, result, job_id, fq1, fq2, save_original_values,
            )

        print(f"  {_green('✓')}  Saved  run {_dim(run_id[:8] + '...')}  job {_dim(job_id[:8] + '...')}")
        print(f"  DB     : {_dim(db_url)}")

        # Retention prompt
        ans = input("  Clean up old runs for this job? [y/N]: ").strip().lower()
        if ans in ("y", "yes"):
            raw = input("  Keep how many recent runs? [10]: ").strip()
            keep = int(raw) if raw.isdigit() and int(raw) > 0 else 10
            with get_db(db_url) as db:
                deleted = delete_old_runs(db, job_id, keep)
            if deleted:
                print(f"  {_dim(f'Removed {deleted} old run(s).')}")
            else:
                print(f"  {_dim('Nothing to remove.')}")

    except Exception as exc:
        print(f"\n  {_yellow('⚠')}  Could not save results: {exc}")
        if dev_mode():
            traceback.print_exc()
