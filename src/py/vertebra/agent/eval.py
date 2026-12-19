"""Evaluation helpers for pass@k, pass^k, tool trajectory matching, and classifier threshold tuning."""

import math
import re
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal

import msgspec

from vertebra.agent.core.schema import ToolCall
from vertebra.agent.core.validation import (
    require_non_negative_finite,
    require_non_negative_int,
    require_positive_int,
)

__all__ = (
    "PassAtKResult",
    "ThresholdSample",
    "ThresholdTuneResult",
    "ToolArgsMatchResult",
    "ToolArgsMatcher",
    "evaluate_pass_at_k",
    "evaluate_pass_pow_k",
    "tune_classifier_threshold",
)

_VALID_TUNE_METRICS: tuple[str, ...] = ("f1", "precision", "recall")


class PassAtKResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Result summary for multi-trial ``pass@k`` or ``pass^k`` reliability evaluation."""

    k: int
    """Number of draws or consecutive passes evaluated."""
    total_trials: int
    """Total number of trials observed."""
    passed_trials: int
    """Number of passing trials observed."""
    score: float
    """Estimated probability score in ``[0.0, 1.0]``."""
    metric: Literal["pass_at_k", "pass_pow_k"]
    """Metric identifier (``"pass_at_k"`` or ``"pass_pow_k"``)."""


def evaluate_pass_at_k(trials: Sequence[bool], k: int) -> PassAtKResult:
    """Compute the exact unbiased ``pass@k`` estimator across boolean trial outcomes."""
    total, passed, k_int = _validate_trials_and_k(trials, k)
    score = 1.0 if total - passed < k_int else 1.0 - (math.comb(total - passed, k_int) / math.comb(total, k_int))
    return PassAtKResult(
        k=k_int,
        total_trials=total,
        passed_trials=passed,
        score=score,
        metric="pass_at_k",
    )


def evaluate_pass_pow_k(trials: Sequence[bool], k: int) -> PassAtKResult:
    """Compute the ``pass^k`` consistency estimator ``(passed / total) ** k``."""
    total, passed, k_int = _validate_trials_and_k(trials, k)
    return PassAtKResult(
        k=k_int,
        total_trials=total,
        passed_trials=passed,
        score=(passed / total) ** k_int,
        metric="pass_pow_k",
    )


class ToolArgsMatchResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Outcome of matching a ``ToolCall`` or call trajectory against ``ToolArgsMatcher``."""

    matched: bool
    """Whether the tool call or sequence satisfied all configured assertions."""
    matched_index: int | None = None
    """Zero-based index of the matching call when evaluating a sequence."""
    reason: str = ""
    """Human-readable explanation when ``matched`` is ``False``."""


class ToolArgsMatcher:
    """Declarative matcher for ``ToolCall`` names, arguments, and multi-step trajectories."""

    def __init__(
        self,
        tool_name: str,
        *,
        exact: Mapping[str, Any] | None = None,
        subset: Mapping[str, Any] | None = None,
        regex: Mapping[str, str | re.Pattern[str]] | None = None,
        predicate: Callable[[Mapping[str, Any]], bool] | None = None,
    ) -> None:
        """Initialize a matcher targeting ``tool_name`` with optional argument constraints."""
        self.tool_name: str = _require_non_empty_str(tool_name, "tool_name")
        self.exact: dict[str, Any] | None = dict(exact) if exact is not None else None
        self.subset: dict[str, Any] | None = dict(subset) if subset is not None else None
        self.regex: dict[str, re.Pattern[str]] | None = (
            {key: pattern if isinstance(pattern, re.Pattern) else re.compile(pattern) for key, pattern in regex.items()}
            if regex is not None
            else None
        )
        self.predicate: Callable[[Mapping[str, Any]], bool] | None = predicate

    def matches_call(self, call: ToolCall) -> ToolArgsMatchResult:
        """Evaluate whether a single ``ToolCall`` satisfies all configured criteria."""
        if call.name != self.tool_name:
            return ToolArgsMatchResult(
                matched=False,
                reason=f"expected tool {self.tool_name!r}, got {call.name!r}",
            )
        if self.exact is not None and dict(call.arguments) != dict(self.exact):
            return ToolArgsMatchResult(
                matched=False,
                reason="arguments did not match exact expectation",
            )
        if self.subset is not None:
            mismatch = _find_subset_mismatch(call.arguments, self.subset)
            if mismatch is not None:
                return ToolArgsMatchResult(matched=False, reason=mismatch)
        if self.regex is not None:
            for key, pattern in self.regex.items():
                if key not in call.arguments:
                    return ToolArgsMatchResult(
                        matched=False,
                        reason=f"missing argument {key!r} for regex match",
                    )
                value = call.arguments[key]
                if not isinstance(value, str):
                    return ToolArgsMatchResult(
                        matched=False,
                        reason=f"argument {key!r} must be a str for regex match",
                    )
                if pattern.search(value) is None:
                    return ToolArgsMatchResult(
                        matched=False,
                        reason=f"argument {key!r} did not match pattern {pattern.pattern!r}",
                    )
        if self.predicate is not None and not self.predicate(call.arguments):
            return ToolArgsMatchResult(
                matched=False,
                reason="argument predicate returned False",
            )
        return ToolArgsMatchResult(matched=True)

    def match_sequence(
        self,
        calls: Sequence[ToolCall],
        *,
        ordered_index: int | None = None,
    ) -> ToolArgsMatchResult:
        """Match against ``calls`` at ``ordered_index`` or scan for the first matching call."""
        if ordered_index is not None:
            index = require_non_negative_int(ordered_index, "ordered_index")
            if index >= len(calls):
                return ToolArgsMatchResult(
                    matched=False,
                    reason=f"ordered_index {index} is out of bounds for {len(calls)} call(s)",
                )
            result = self.matches_call(calls[index])
            if result.matched:
                return ToolArgsMatchResult(matched=True, matched_index=index)
            return result
        for idx, call in enumerate(calls):
            result = self.matches_call(call)
            if result.matched:
                return ToolArgsMatchResult(matched=True, matched_index=idx)
        return ToolArgsMatchResult(
            matched=False,
            reason=f"no call matched {self.tool_name!r}",
        )

    @staticmethod
    def match_sequence_all(
        calls: Sequence[ToolCall],
        matchers: Sequence["ToolArgsMatcher"],
        *,
        in_order: bool = True,
    ) -> tuple[bool, list[ToolArgsMatchResult]]:
        """Match all ``matchers`` against ``calls``, either in strict order or at any position."""
        if not in_order:
            unordered_results = [matcher.match_sequence(calls) for matcher in matchers]
            return all(item.matched for item in unordered_results), unordered_results

        results: list[ToolArgsMatchResult] = []
        cursor = 0
        all_matched = True
        for matcher in matchers:
            matched_result: ToolArgsMatchResult | None = None
            for idx in range(cursor, len(calls)):
                candidate = matcher.matches_call(calls[idx])
                if candidate.matched:
                    matched_result = ToolArgsMatchResult(matched=True, matched_index=idx)
                    cursor = idx + 1
                    break
            if matched_result is None:
                all_matched = False
                matched_result = ToolArgsMatchResult(
                    matched=False,
                    reason=f"no call at or after index {cursor} matched {matcher.tool_name!r}",
                )
            results.append(matched_result)
        return all_matched, results


class ThresholdSample(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Single probability prediction paired with its ground-truth boolean label."""

    probability: float
    """Predicted positive-class probability in ``[0.0, 1.0]``."""
    label: bool
    """Ground-truth binary outcome."""

    def __post_init__(self) -> None:
        """Validate that ``probability`` is finite in ``[0.0, 1.0]`` and ``label`` is a ``bool``."""
        _require_unit_float(self.probability, "probability")
        _require_bool(self.label, "label")


class ThresholdTuneResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Optimal classification threshold and confusion-matrix metrics from threshold tuning."""

    threshold: float
    """Selected decision threshold in ``[0.0, 1.0]``."""
    metric: Literal["f1", "precision", "recall"]
    """Primary optimization metric requested."""
    score: float
    """Value of the primary optimization metric at ``threshold``."""
    f1: float
    """F1 score at ``threshold``."""
    precision: float
    """Precision score at ``threshold``."""
    recall: float
    """Recall score at ``threshold``."""
    true_positives: int
    """Count of positive samples with probability ``>= threshold``."""
    false_positives: int
    """Count of negative samples with probability ``>= threshold``."""
    false_negatives: int
    """Count of positive samples with probability ``< threshold``."""
    true_negatives: int
    """Count of negative samples with probability ``< threshold``."""


def tune_classifier_threshold(
    samples: Sequence[ThresholdSample | tuple[float, bool]],
    *,
    metric: Literal["f1", "precision", "recall"] = "f1",
    min_precision: float | None = None,
    min_recall: float | None = None,
    candidate_thresholds: Sequence[float] | None = None,
) -> ThresholdTuneResult:
    """Find the threshold optimizing ``metric`` subject to optional precision and recall floors."""
    _validate_metric(metric)
    _require_non_empty_sequence(samples, "samples")
    min_prec_val = _require_unit_float(min_precision, "min_precision") if min_precision is not None else None
    min_rec_val = _require_unit_float(min_recall, "min_recall") if min_recall is not None else None
    normalized = [_normalize_sample(entry) for entry in samples]

    if candidate_thresholds is not None:
        _require_non_empty_sequence(candidate_thresholds, "candidate_thresholds")
        thresholds = sorted(
            {_require_unit_float(value, "candidate_thresholds entry") for value in candidate_thresholds}
        )
    else:
        thresholds = sorted({0.0, 1.0, *(float(sample.probability) for sample in normalized)})

    best: ThresholdTuneResult | None = None
    best_rank: tuple[float, float, float] | None = None
    for threshold in thresholds:
        candidate = _score_threshold(normalized, threshold, metric)
        if min_prec_val is not None and candidate.precision < min_prec_val:
            continue
        if min_rec_val is not None and candidate.recall < min_rec_val:
            continue
        rank = (candidate.score, candidate.f1, candidate.threshold)
        if best_rank is None or rank > best_rank:
            best = candidate
            best_rank = rank

    if best is None:
        msg = "no candidate threshold satisfies min_precision and min_recall constraints"
        raise ValueError(msg)
    return best


def _require_bool(value: Any, name: str) -> bool:
    if type(value) is not bool:
        msg = f"{name} must be a bool"
        raise ValueError(msg)
    return value


def _require_non_empty_str(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        msg = f"{name} must be a non-empty string"
        raise ValueError(msg)
    return value


def _require_unit_float(value: Any, name: str) -> float:
    numeric = require_non_negative_finite(value, name)
    if numeric > 1.0:
        msg = f"{name} must be within [0.0, 1.0]"
        raise ValueError(msg)
    return numeric


def _require_non_empty_sequence(value: Any, name: str) -> None:
    if isinstance(value, (str, bytes)) or not value:
        msg = f"{name} must be a non-empty sequence"
        raise ValueError(msg)


def _validate_metric(metric: Any) -> None:
    if not isinstance(metric, str) or metric not in _VALID_TUNE_METRICS:
        msg = f"metric must be one of {_VALID_TUNE_METRICS}, got {metric!r}"
        raise ValueError(msg)


def _validate_trials_and_k(trials: Sequence[bool], k: int) -> tuple[int, int, int]:
    k_int = require_positive_int(k, "k")
    if isinstance(trials, (str, bytes)) or not trials:
        msg = "trials must be a non-empty sequence of bools"
        raise ValueError(msg)
    passed = 0
    for item in trials:
        if _require_bool(item, "trial entry"):
            passed += 1
    total = len(trials)
    if k_int > total:
        msg = f"k ({k_int}) cannot exceed total trials ({total})"
        raise ValueError(msg)
    return total, passed, k_int


def _find_subset_mismatch(
    actual: Mapping[str, Any],
    expected: Mapping[str, Any],
    prefix: str = "",
) -> str | None:
    for key, expected_value in expected.items():
        path = f"{prefix}.{key}" if prefix else str(key)
        if key not in actual:
            return f"missing subset key {path!r}"
        actual_value = actual[key]
        if isinstance(expected_value, Mapping):
            if not isinstance(actual_value, Mapping):
                return f"expected mapping for subset key {path!r}"
            nested = _find_subset_mismatch(actual_value, expected_value, path)
            if nested is not None:
                return nested
        elif actual_value != expected_value:
            return f"subset key {path!r} expected {expected_value!r}, got {actual_value!r}"
    return None


def _normalize_sample(entry: ThresholdSample | tuple[float, bool]) -> ThresholdSample:
    if isinstance(entry, ThresholdSample):
        return entry
    return ThresholdSample(probability=entry[0], label=entry[1])


def _score_threshold(
    samples: Sequence[ThresholdSample],
    threshold: float,
    metric: Literal["f1", "precision", "recall"],
) -> ThresholdTuneResult:
    tp = 0
    fp = 0
    fn = 0
    tn = 0
    for sample in samples:
        predicted_positive = sample.probability >= threshold
        if predicted_positive and sample.label:
            tp += 1
        elif predicted_positive:
            fp += 1
        elif sample.label:
            fn += 1
        else:
            tn += 1
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2.0 * precision * recall) / (precision + recall) if (precision + recall) > 0.0 else 0.0
    if metric == "f1":
        score = f1
    elif metric == "precision":
        score = precision
    else:
        score = recall
    return ThresholdTuneResult(
        threshold=threshold,
        metric=metric,
        score=score,
        f1=f1,
        precision=precision,
        recall=recall,
        true_positives=tp,
        false_positives=fp,
        false_negatives=fn,
        true_negatives=tn,
    )
