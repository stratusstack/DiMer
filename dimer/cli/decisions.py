"""How the user's answers become a diff run — the CLI's decision rules.

Nothing here prompts or prints, so every rule can be read and tested on its
own.  ``app.py`` asks the questions in order and fills in a ``DiffChoices``;
the functions below say which questions apply and what is sent to
``Diffcheck``.

When no algorithm is requested, the library picks one with
``automatic_choice()``: JOIN_DIFF if one connection can query both tables,
HASH_DIFF otherwise.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from dimer.core.algorithms.bisection import supports_bisection
from dimer.core.compare import (
    BISECTION_DEFAULT_THRESHOLD,
    BLOOM_DEFAULT_FPR,
    EMBEDDING_DEFAULT_METRIC,
    EMBEDDING_DEFAULT_THRESHOLD,
    PROFILE_DEFAULT_NUMERIC_TOLERANCE,
    SAMPLED_DEFAULT_CONFIDENCE,
    SAMPLED_DEFAULT_SIZE,
)
from dimer.core.models import ComparisonConfig, DiffAlgorithm


@dataclass
class DiffChoices:
    """Everything the user answered for one diff, in the order it is asked."""

    fq1: str
    fq2: str
    keys1: List[str] = field(default_factory=list)
    keys2: List[str] = field(default_factory=list)

    use_schema_diff: bool = False
    schema_strict: bool = False

    use_profile_diff: bool = False
    use_sketch_diff: bool = False
    aggregate_tolerance: float = PROFILE_DEFAULT_NUMERIC_TOLERANCE

    use_embedding: bool = False
    vector_column: Optional[str] = None
    embedding_metric: str = EMBEDDING_DEFAULT_METRIC
    embedding_threshold: float = EMBEDDING_DEFAULT_THRESHOLD

    use_bloom: bool = False
    bloom_fpr: float = BLOOM_DEFAULT_FPR

    use_bisection: bool = False
    bisection_key: Optional[str] = None
    bisection_threshold: int = BISECTION_DEFAULT_THRESHOLD

    use_sampling: bool = False
    sample_size: int = SAMPLED_DEFAULT_SIZE
    sample_confidence: float = SAMPLED_DEFAULT_CONFIDENCE


def needs_join_keys(choices: DiffChoices) -> bool:
    """Schema and aggregate diffs compare columns, not rows, so they need no keys."""
    return not (choices.use_schema_diff or choices.use_profile_diff or choices.use_sketch_diff)


def offers_cross_database_options(choices: DiffChoices, default: DiffAlgorithm) -> bool:
    """BLOOM, BISECTION and SAMPLED are offered only as alternatives to a default HASH_DIFF."""
    return (
        needs_join_keys(choices)
        and not choices.use_embedding
        and default == DiffAlgorithm.HASH_DIFF
    )


def offers_bisection(connector1: Any, connector2: Any) -> bool:
    """BISECTION needs both sides to hash whole segments in SQL, with the same engine.

    Hashes from different engines never match, so every segment would be fetched.
    """
    return (
        type(connector1) is type(connector2)
        and supports_bisection(connector1)
        and supports_bisection(connector2)
    )


def requested_algorithm(choices: DiffChoices) -> Optional[DiffAlgorithm]:
    """The algorithm the user opted into, or None to let the library choose.

    If several flags are set, the one asked about first wins.
    """
    if choices.use_schema_diff:
        return DiffAlgorithm.SCHEMA_DIFF
    if choices.use_profile_diff:
        return DiffAlgorithm.PROFILE_DIFF
    if choices.use_sketch_diff:
        return DiffAlgorithm.SKETCH_DIFF
    if choices.use_embedding:
        return DiffAlgorithm.EMBEDDING_SIMILARITY
    if choices.use_bloom:
        return DiffAlgorithm.BLOOM
    if choices.use_bisection:
        return DiffAlgorithm.BISECTION
    if choices.use_sampling:
        return DiffAlgorithm.SAMPLED
    return None


def _algorithm_options(choices: DiffChoices) -> Dict[str, Any]:
    """Config flags that opt into the requested algorithm (empty for the default)."""
    algorithm = requested_algorithm(choices)
    if algorithm == DiffAlgorithm.SCHEMA_DIFF:
        return {"use_schema_diff": True, "schema_strict": choices.schema_strict}
    if algorithm == DiffAlgorithm.PROFILE_DIFF:
        return {"use_profile_diff": True, "profile_numeric_tolerance": choices.aggregate_tolerance}
    if algorithm == DiffAlgorithm.SKETCH_DIFF:
        return {"use_sketch_diff": True, "sketch_relative_tolerance": choices.aggregate_tolerance}
    if algorithm == DiffAlgorithm.EMBEDDING_SIMILARITY:
        return {
            "use_embedding": True,
            "vector_column": choices.vector_column,
            "distance_metric": choices.embedding_metric,
            "distance_threshold": choices.embedding_threshold,
        }
    if algorithm == DiffAlgorithm.BLOOM:
        return {"use_bloom": True, "bloom_fpr": choices.bloom_fpr}
    if algorithm == DiffAlgorithm.BISECTION:
        options: Dict[str, Any] = {"use_bisection": True, "bisection_threshold": choices.bisection_threshold}
        if choices.bisection_key:
            options["bisection_key"] = choices.bisection_key
        return options
    if algorithm == DiffAlgorithm.SAMPLED:
        return {
            "use_sampling": True,
            "sample_size": choices.sample_size,
            "confidence": choices.sample_confidence,
        }
    return {}


def build_comparison_configs(choices: DiffChoices) -> Tuple[ComparisonConfig, ComparisonConfig]:
    """The two configs handed to ``Diffcheck``; algorithm options ride on the source side."""
    db1: ComparisonConfig = {"fq_table_name": choices.fq1, "keys": choices.keys1}
    db2: ComparisonConfig = {"fq_table_name": choices.fq2, "keys": choices.keys2}
    db1.update(_algorithm_options(choices))  # type: ignore[typeddict-item]
    return db1, db2
