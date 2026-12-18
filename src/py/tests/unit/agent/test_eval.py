"""Unit tests for vertebra.agent.eval reliability, trajectory matching, and threshold tuning."""

import math
import re
from collections.abc import Callable, Sequence
from typing import Any, Literal

import pytest

from vertebra.agent.core.schema import ToolCall
from vertebra.agent.eval import (
    PassAtKResult,
    ThresholdSample,
    ThresholdTuneResult,
    ToolArgsMatcher,
    ToolArgsMatchResult,
    evaluate_pass_at_k,
    evaluate_pass_pow_k,
    tune_classifier_threshold,
)


@pytest.mark.parametrize(
    ("trials", "k", "expected_score"),
    [
        ([True, True, True], 1, 1.0),
        ([True, True, True], 3, 1.0),
        ([False, False, False], 1, 0.0),
        ([False, False, False, False], 2, 0.0),
        ([True, False, True, False], 3, 1.0),
        ([True, False, False, True, False], 2, 0.7),
        ([True, False, False, False], 2, 0.5),
        ((False, True, False), 1, 1.0 / 3.0),
    ],
)
def test_evaluate_pass_at_k_exact_values(
    trials: Sequence[bool],
    k: int,
    expected_score: float,
) -> None:
    """Verify exact unbiased pass@k values across all-pass, all-fail, n-c<k, and combinatorial cases."""
    result = evaluate_pass_at_k(trials, k)
    assert isinstance(result, PassAtKResult)
    assert result.k == k
    assert result.total_trials == len(trials)
    assert result.passed_trials == sum(1 for item in trials if item)
    assert result.metric == "pass_at_k"
    assert result.score == pytest.approx(expected_score)


@pytest.mark.parametrize(
    ("trials", "k", "expected_score"),
    [
        ([True, True, True], 1, 1.0),
        ([True, True, True], 3, 1.0),
        ([False, False, False], 2, 0.0),
        ([True, True, True, False], 3, 0.421875),
        ([True, False], 2, 0.25),
        ((True, False, True, False), 2, 0.25),
    ],
)
def test_evaluate_pass_pow_k_exact_values(
    trials: Sequence[bool],
    k: int,
    expected_score: float,
) -> None:
    """Verify exact pass^k consistency values (c / n) ** k."""
    result = evaluate_pass_pow_k(trials, k)
    assert isinstance(result, PassAtKResult)
    assert result.k == k
    assert result.total_trials == len(trials)
    assert result.passed_trials == sum(1 for item in trials if item)
    assert result.metric == "pass_pow_k"
    assert result.score == pytest.approx(expected_score)


@pytest.mark.parametrize(
    "evaluator",
    [evaluate_pass_at_k, evaluate_pass_pow_k],
)
@pytest.mark.parametrize(
    ("trials", "k"),
    [
        ([], 1),
        ([True], 0),
        ([True], -1),
        ([True, False], True),
        ([True, False], 3),
        ([1, 0], 1),
        ([True, 1], 1),
        (["true"], 1),
    ],
)
def test_pass_metrics_reject_invalid_inputs(
    evaluator: Callable[[Sequence[bool], int], PassAtKResult],
    trials: Any,
    k: Any,
) -> None:
    """Reject empty trials, invalid k values, k > len(trials), and non-bool trial entries."""
    with pytest.raises(ValueError):
        evaluator(trials, k)


def _calls_fixture() -> list[ToolCall]:
    return [
        ToolCall(
            id="c1",
            name="search_docs",
            arguments={"query": "vertebra-eval-42", "filters": {"env": "prod", "region": "us"}, "limit": 5},
        ),
        ToolCall(
            id="c2",
            name="write_report",
            arguments={"path": "reports/summary.md", "overwrite": True},
        ),
        ToolCall(
            id="c3",
            name="search_docs",
            arguments={"query": "other", "limit": 1},
        ),
    ]


@pytest.mark.parametrize(
    ("case_name", "matcher_kwargs", "call_index", "expected_matched"),
    [
        (
            "exact_match",
            {
                "tool_name": "write_report",
                "exact": {"path": "reports/summary.md", "overwrite": True},
            },
            1,
            True,
        ),
        (
            "exact_mismatch_extra_key",
            {
                "tool_name": "write_report",
                "exact": {"path": "reports/summary.md"},
            },
            1,
            False,
        ),
        (
            "nested_subset_match",
            {
                "tool_name": "search_docs",
                "subset": {"filters": {"env": "prod"}},
            },
            0,
            True,
        ),
        (
            "nested_subset_mismatch_missing_key",
            {
                "tool_name": "search_docs",
                "subset": {"filters": {"tier": "gold"}},
            },
            0,
            False,
        ),
        (
            "nested_subset_mismatch_non_mapping",
            {
                "tool_name": "search_docs",
                "subset": {"query": {"nested": "value"}},
            },
            0,
            False,
        ),
        (
            "regex_string_match",
            {
                "tool_name": "search_docs",
                "regex": {"query": r"^vertebra-eval-\d+$"},
            },
            0,
            True,
        ),
        (
            "regex_compiled_match",
            {
                "tool_name": "write_report",
                "regex": {"path": re.compile(r"^reports/.*\.md$")},
            },
            1,
            True,
        ),
        (
            "regex_mismatch_non_str",
            {
                "tool_name": "search_docs",
                "regex": {"limit": r"\d+"},
            },
            0,
            False,
        ),
        (
            "regex_mismatch_missing_key",
            {
                "tool_name": "write_report",
                "regex": {"missing": r".*"},
            },
            1,
            False,
        ),
        (
            "predicate_match",
            {
                "tool_name": "search_docs",
                "predicate": lambda args: int(args["limit"]) >= 5,
            },
            0,
            True,
        ),
        (
            "predicate_mismatch",
            {
                "tool_name": "search_docs",
                "predicate": lambda args: int(args["limit"]) > 10,
            },
            0,
            False,
        ),
        (
            "tool_name_mismatch",
            {
                "tool_name": "other_tool",
                "subset": {"limit": 5},
            },
            0,
            False,
        ),
    ],
)
def test_tool_args_matcher_modes_and_sequences(
    case_name: str,
    matcher_kwargs: dict[str, Any],
    call_index: int,
    expected_matched: bool,
) -> None:
    """Verify exact, recursive subset, regex, predicate, and tool name matching modes."""
    calls = _calls_fixture()
    matcher = ToolArgsMatcher(**matcher_kwargs)
    result = matcher.matches_call(calls[call_index])
    assert isinstance(result, ToolArgsMatchResult), case_name
    assert result.matched is expected_matched, case_name
    if not expected_matched:
        assert result.reason, case_name


@pytest.mark.parametrize(
    ("ordered_index", "expected_matched", "expected_index"),
    [
        (None, True, 0),
        (0, True, 0),
        (1, False, None),
        (2, True, 2),
        (5, False, None),
    ],
)
def test_tool_args_matcher_sequence_and_ordered_index(
    ordered_index: int | None,
    expected_matched: bool,
    expected_index: int | None,
) -> None:
    """Verify match_sequence scanning, ordered_index isolation, and out-of-bounds handling."""
    calls = _calls_fixture()
    matcher = ToolArgsMatcher("search_docs")
    result = matcher.match_sequence(calls, ordered_index=ordered_index)
    assert result.matched is expected_matched
    assert result.matched_index == expected_index
    if not expected_matched:
        assert result.reason


@pytest.mark.parametrize(
    ("matcher_names", "in_order", "expected_all_matched", "expected_indices"),
    [
        (["search_docs", "write_report"], True, True, [0, 1]),
        (["write_report", "search_docs"], True, True, [1, 2]),
        (["write_report", "search_docs", "write_report"], True, False, [1, 2, None]),
        (["write_report", "search_docs"], False, True, [1, 0]),
        (["search_docs", "missing_tool"], False, False, [0, None]),
    ],
)
def test_tool_args_matcher_sequence_all(
    matcher_names: list[str],
    in_order: bool,
    expected_all_matched: bool,
    expected_indices: list[int | None],
) -> None:
    """Verify match_sequence_all in strict advancing order and unordered mode."""
    calls = _calls_fixture()
    matchers = [ToolArgsMatcher(name) for name in matcher_names]
    all_matched, results = ToolArgsMatcher.match_sequence_all(calls, matchers, in_order=in_order)
    assert all_matched is expected_all_matched
    assert [item.matched_index for item in results] == expected_indices


@pytest.mark.parametrize(
    ("bad_tool_name", "bad_ordered_index"),
    [
        ("", None),
        ("   ", None),
        ("search_docs", -1),
        ("search_docs", True),
    ],
)
def test_tool_args_matcher_rejects_invalid_inputs(
    bad_tool_name: str,
    bad_ordered_index: Any,
) -> None:
    """Reject empty/whitespace tool_name and negative or boolean ordered_index."""
    if bad_ordered_index is None:
        with pytest.raises(ValueError):
            ToolArgsMatcher(bad_tool_name)
    else:
        matcher = ToolArgsMatcher(bad_tool_name)
        with pytest.raises(ValueError):
            matcher.match_sequence(_calls_fixture(), ordered_index=bad_ordered_index)


@pytest.mark.parametrize(
    (
        "samples",
        "metric",
        "min_precision",
        "min_recall",
        "candidate_thresholds",
        "expected_threshold",
        "expected_score",
        "expected_counts",
    ),
    [
        (
            [(0.1, False), (0.3, False), (0.6, True), (0.9, True)],
            "f1",
            None,
            None,
            None,
            0.6,
            1.0,
            (2, 0, 0, 2),
        ),
        (
            [(0.2, False), (0.55, True), (0.7, False), (0.9, True)],
            "precision",
            None,
            None,
            None,
            0.9,
            1.0,
            (1, 0, 1, 2),
        ),
        (
            [
                ThresholdSample(probability=0.2, label=False),
                ThresholdSample(probability=0.4, label=False),
                ThresholdSample(probability=0.6, label=True),
                ThresholdSample(probability=0.9, label=True),
            ],
            "recall",
            None,
            None,
            None,
            0.6,
            1.0,
            (2, 0, 0, 2),
        ),
        (
            [(0.2, False), (0.4, True), (0.6, False), (0.9, True)],
            "recall",
            0.9,
            None,
            None,
            0.9,
            0.5,
            (1, 0, 1, 2),
        ),
        (
            [(0.2, False), (0.4, True), (0.6, False), (0.9, True)],
            "precision",
            None,
            0.9,
            None,
            0.4,
            2.0 / 3.0,
            (2, 1, 0, 1),
        ),
        (
            [(0.2, False), (0.4, False), (0.8, True)],
            "f1",
            None,
            None,
            [0.5, 0.7],
            0.7,
            1.0,
            (1, 0, 0, 2),
        ),
    ],
)
def test_tune_classifier_threshold_metrics_and_constraints(
    samples: Sequence[ThresholdSample | tuple[float, bool]],
    metric: Literal["f1", "precision", "recall"],
    min_precision: float | None,
    min_recall: float | None,
    candidate_thresholds: Sequence[float] | None,
    expected_threshold: float,
    expected_score: float,
    expected_counts: tuple[int, int, int, int],
) -> None:
    """Verify F1/precision/recall optimization, floors, explicit candidates, and tie-breaking."""
    result = tune_classifier_threshold(
        samples,
        metric=metric,
        min_precision=min_precision,
        min_recall=min_recall,
        candidate_thresholds=candidate_thresholds,
    )
    assert isinstance(result, ThresholdTuneResult)
    assert result.metric == metric
    assert result.threshold == pytest.approx(expected_threshold)
    assert result.score == pytest.approx(expected_score)
    assert (
        result.true_positives,
        result.false_positives,
        result.false_negatives,
        result.true_negatives,
    ) == expected_counts


@pytest.mark.parametrize(
    ("samples", "kwargs"),
    [
        ([], {}),
        ([(0.2, False), (0.8, True)], {"metric": "accuracy"}),
        ([(0.2, False), (0.4, True), (0.6, False)], {"min_precision": 0.9, "min_recall": 0.9}),
        ([(0.2, False), (0.4, True)], {"min_precision": 0.9, "min_recall": 0.9, "candidate_thresholds": [0.1]}),
        ([(1.2, True)], {}),
        ([(-0.1, False)], {}),
        ([(math.nan, True)], {}),
        ([(True, True)], {}),
        ([(0.5, 1)], {}),
        ([(0.5, True)], {"min_precision": 1.5}),
        ([(0.5, True)], {"min_recall": -0.1}),
        ([(0.5, True)], {"candidate_thresholds": []}),
        ([(0.5, True)], {"candidate_thresholds": [1.1]}),
    ],
)
def test_tune_classifier_threshold_rejects_invalid_inputs_and_unsatisfied_constraints(
    samples: Any,
    kwargs: dict[str, Any],
) -> None:
    """Reject malformed samples, invalid floors/candidates, and unsatisfiable constraints."""
    with pytest.raises(ValueError):
        tune_classifier_threshold(samples, **kwargs)
