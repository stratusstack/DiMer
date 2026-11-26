"""Unit tests for the CLI's decision rules (``dimer.cli.decisions``) — no prompts, no I/O."""

from types import SimpleNamespace

import pytest

from dimer.cli.decisions import (
    DiffChoices,
    build_comparison_configs,
    is_same_instance,
    needs_join_keys,
    offers_cross_database_options,
    requested_algorithm,
)
from dimer.core.models import DiffAlgorithm

pytestmark = pytest.mark.unit


def connector(host, database):
    return SimpleNamespace(connection_config=SimpleNamespace(host=host, database=database))


def choices(**overrides) -> DiffChoices:
    return DiffChoices(fq1="a.t", fq2="b.t", keys1=["id"], keys2=["id"], **overrides)


class TestSameInstance:
    def test_same_host_and_database(self):
        assert is_same_instance(connector("h", "db"), connector("h", "db"))

    @pytest.mark.parametrize("other", [connector("h", "other"), connector("other", "db")])
    def test_different_host_or_database(self, other):
        assert not is_same_instance(connector("h", "db"), other)


class TestWhichQuestionsAreAsked:
    @pytest.mark.parametrize("flag", ["use_schema_diff", "use_profile_diff", "use_sketch_diff"])
    def test_keyless_algorithms_need_no_join_keys(self, flag):
        assert not needs_join_keys(choices(**{flag: True}))

    def test_row_level_diffs_need_join_keys(self):
        assert needs_join_keys(choices())

    def test_cross_database_options_only_across_instances(self):
        assert offers_cross_database_options(choices(), same_instance=False)
        assert not offers_cross_database_options(choices(), same_instance=True)

    @pytest.mark.parametrize(
        "flag", ["use_schema_diff", "use_profile_diff", "use_sketch_diff", "use_embedding"]
    )
    def test_an_earlier_choice_closes_the_cross_database_options(self, flag):
        assert not offers_cross_database_options(choices(**{flag: True}), same_instance=False)


class TestRequestedAlgorithm:
    def test_no_opt_in_leaves_the_choice_to_the_library(self):
        assert requested_algorithm(choices()) is None

    @pytest.mark.parametrize(
        "flag, algorithm",
        [
            ("use_schema_diff", DiffAlgorithm.SCHEMA_DIFF),
            ("use_profile_diff", DiffAlgorithm.PROFILE_DIFF),
            ("use_sketch_diff", DiffAlgorithm.SKETCH_DIFF),
            ("use_embedding", DiffAlgorithm.EMBEDDING_SIMILARITY),
            ("use_bloom", DiffAlgorithm.BLOOM),
            ("use_bisection", DiffAlgorithm.BISECTION),
            ("use_sampling", DiffAlgorithm.SAMPLED),
        ],
    )
    def test_each_opt_in_maps_to_its_algorithm(self, flag, algorithm):
        assert requested_algorithm(choices(**{flag: True})) == algorithm

    def test_earlier_question_wins_if_several_are_set(self):
        both = choices(use_schema_diff=True, use_sampling=True)
        assert requested_algorithm(both) == DiffAlgorithm.SCHEMA_DIFF


class TestBuildComparisonConfigs:
    def test_default_is_just_table_and_keys(self):
        db1, db2 = build_comparison_configs(choices())
        assert db1 == {"fq_table_name": "a.t", "keys": ["id"]}
        assert db2 == {"fq_table_name": "b.t", "keys": ["id"]}

    def test_options_ride_on_the_source_config_only(self):
        _, db2 = build_comparison_configs(choices(use_bloom=True, bloom_fpr=0.05))
        assert db2 == {"fq_table_name": "b.t", "keys": ["id"]}

    def test_only_the_requested_algorithms_options_are_sent(self):
        db1, _ = build_comparison_configs(choices(use_bloom=True, bloom_fpr=0.05, sample_size=7))
        assert db1 == {"fq_table_name": "a.t", "keys": ["id"], "use_bloom": True, "bloom_fpr": 0.05}

    def test_bisection_key_is_omitted_unless_overridden(self):
        db1, _ = build_comparison_configs(choices(use_bisection=True, bisection_threshold=5000))
        assert db1 == {
            "fq_table_name": "a.t", "keys": ["id"], "use_bisection": True, "bisection_threshold": 5000,
        }
        db1, _ = build_comparison_configs(
            choices(use_bisection=True, bisection_threshold=5000, bisection_key="order_id")
        )
        assert db1["bisection_key"] == "order_id"

    def test_schema_profile_sketch_embedding_and_sampling_options(self):
        cases = [
            (dict(use_schema_diff=True, schema_strict=True),
             {"use_schema_diff": True, "schema_strict": True}),
            (dict(use_profile_diff=True, aggregate_tolerance=0.01),
             {"use_profile_diff": True, "profile_numeric_tolerance": 0.01}),
            (dict(use_sketch_diff=True, aggregate_tolerance=0.1),
             {"use_sketch_diff": True, "sketch_relative_tolerance": 0.1}),
            (dict(use_embedding=True, vector_column="emb", embedding_metric="l2", embedding_threshold=0.2),
             {"use_embedding": True, "vector_column": "emb", "distance_metric": "l2", "distance_threshold": 0.2}),
            (dict(use_sampling=True, sample_size=500, sample_confidence=0.99),
             {"use_sampling": True, "sample_size": 500, "confidence": 0.99}),
        ]
        for overrides, expected in cases:
            db1, _ = build_comparison_configs(choices(**overrides))
            assert db1 == {"fq_table_name": "a.t", "keys": ["id"], **expected}
