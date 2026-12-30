"""Graph workflow node primitives: ``@node``, ``FunctionNode``, ``ClassifierNode``, ``JoinNode``, and ``ToolNode``."""

import inspect
import math
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Literal, cast, overload

from vertebra.agent.classifiers.types import (
    Binary,
    BinaryAnswer,
    Choice,
    ChoiceAnswer,
    Classifier,
    ClassifierInput,
    ClassifierResponse,
    Question,
    RefusalAnswer,
    Score,
    ScoreAnswer,
    validate_questions,
)
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.schema import Tool
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.agent.workflow.graph import (
    DEFAULT_ROUTE,
    RetryConfig,
    RouteKey,
    RouteResult,
    WorkflowContext,
    route_token,
)
from vertebra.utils.concurrency import run_sync

__all__ = (
    "ClassifierNode",
    "FunctionNode",
    "JoinNode",
    "ToolNode",
    "node",
)


class FunctionNode:
    """Workflow node wrapping a sync or async callable with pre-inspected arity."""

    def __init__(
        self,
        fn: Callable[..., Any],
        *,
        name: str | None = None,
        rerun_on_resume: bool = False,
        parallel_worker: bool = False,
        max_parallel_workers: int | None = None,
        retry_config: RetryConfig | None = None,
        timeout_seconds: float | None = None,
        description: str = "",
    ) -> None:
        if not callable(cast("object", fn)):
            msg = f"FunctionNode fn must be callable, got {type(fn).__name__}"
            raise TypeError(msg)
        resolved_name = _validate_node_name(
            name if name is not None else getattr(fn, "__name__", ""),
            "FunctionNode",
        )
        if max_parallel_workers is not None:
            require_positive_int(max_parallel_workers, "FunctionNode.max_parallel_workers")
        validated_timeout = (
            require_positive_finite(timeout_seconds, "FunctionNode.timeout_seconds")
            if timeout_seconds is not None
            else None
        )
        self.fn: Callable[..., Any] = fn
        self.name: str = resolved_name
        self.rerun_on_resume: bool = bool(rerun_on_resume)
        self.parallel_worker: bool = bool(parallel_worker)
        self.max_parallel_workers: int | None = max_parallel_workers
        self.retry_config: RetryConfig | None = retry_config
        self.timeout_seconds: float | None = validated_timeout
        self.description: str = description
        self._is_async: bool = _is_async_callable(fn)
        self._accepts_input: bool = self._inspect_accepts_input(fn)

    async def run(self, ctx: WorkflowContext, node_input: Any = None) -> Any:
        """Invoke the wrapped callable, awaiting coroutines and offloading blocking sync functions."""
        if self._is_async:
            if self._accepts_input:
                return await self.fn(ctx, node_input)
            return await self.fn(ctx)
        if self._accepts_input:
            outcome = await run_sync(self.fn, ctx, node_input)
        else:
            outcome = await run_sync(self.fn, ctx)
        return await maybe_await(outcome)

    @staticmethod
    def _inspect_accepts_input(fn: Callable[..., Any]) -> bool:
        try:
            sig = inspect.signature(fn)
        except (TypeError, ValueError):
            return False
        positional = [
            param
            for param in sig.parameters.values()
            if param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        has_var_positional = any(param.kind is inspect.Parameter.VAR_POSITIONAL for param in sig.parameters.values())
        return len(positional) >= 2 or has_var_positional


@overload
def node(fn: Callable[..., Any], /) -> FunctionNode: ...


@overload
def node(
    fn: None = None,
    /,
    *,
    name: str | None = None,
    rerun_on_resume: bool = False,
    parallel_worker: bool = False,
    max_parallel_workers: int | None = None,
    retry_config: RetryConfig | None = None,
    timeout_seconds: float | None = None,
    description: str = "",
) -> Callable[[Callable[..., Any]], FunctionNode]: ...


def node(
    fn: Callable[..., Any] | None = None,
    /,
    *,
    name: str | None = None,
    rerun_on_resume: bool = False,
    parallel_worker: bool = False,
    max_parallel_workers: int | None = None,
    retry_config: RetryConfig | None = None,
    timeout_seconds: float | None = None,
    description: str = "",
) -> FunctionNode | Callable[[Callable[..., Any]], FunctionNode]:
    """Decorate a sync or async callable as a ``FunctionNode``."""

    def _wrap(target: Callable[..., Any]) -> FunctionNode:
        return FunctionNode(
            target,
            name=name,
            rerun_on_resume=rerun_on_resume,
            parallel_worker=parallel_worker,
            max_parallel_workers=max_parallel_workers,
            retry_config=retry_config,
            timeout_seconds=timeout_seconds,
            description=description,
        )

    if fn is not None:
        if not callable(cast("object", fn)):
            msg = f"@node target must be callable, got {type(fn).__name__}"
            raise TypeError(msg)
        return _wrap(fn)
    return _wrap


class ClassifierNode:
    """Routing node backed by a ``Classifier`` evaluating static or dynamic questions."""

    def __init__(
        self,
        name: str,
        *,
        classifier: Classifier,
        questions: (
            Question
            | Mapping[str, Question]
            | Callable[
                [WorkflowContext], Question | Mapping[str, Question] | Awaitable[Question | Mapping[str, Question]]
            ]
        ),
        input_fn: Callable[[WorkflowContext, Any], ClassifierInput | Awaitable[ClassifierInput]] | None = None,
        route_question: str | None = None,
        route_fn: Callable[[ClassifierResponse], RouteKey | Awaitable[RouteKey]] | None = None,
        routes: Sequence[RouteKey] | None = None,
        threshold: float | None = None,
        answer_key: str | None = None,
        retry_config: RetryConfig | None = None,
        timeout_seconds: float | None = None,
    ) -> None:
        resolved_name = _validate_node_name(name, "ClassifierNode")
        if not isinstance(cast("object", classifier), Classifier):
            msg = f"ClassifierNode.classifier must satisfy the Classifier protocol, got {type(classifier).__name__}"
            raise TypeError(msg)
        if route_question is not None and (
            not isinstance(cast("object", route_question), str) or not route_question.strip()
        ):
            msg = "ClassifierNode.route_question must be a non-empty string when provided"
            raise ValueError(msg)
        if answer_key is not None and (not isinstance(cast("object", answer_key), str) or not answer_key.strip()):
            msg = "ClassifierNode.answer_key must be a non-empty string when provided"
            raise ValueError(msg)
        validated_threshold: float | None = None
        if threshold is not None:
            raw_threshold = cast("object", threshold)
            if (
                isinstance(raw_threshold, bool)
                or not isinstance(raw_threshold, (int, float))
                or not math.isfinite(raw_threshold)
            ):
                msg = "ClassifierNode.threshold must be a finite number"
                raise ValueError(msg)
            validated_threshold = float(raw_threshold)
        validated_timeout = (
            require_positive_finite(timeout_seconds, "ClassifierNode.timeout_seconds")
            if timeout_seconds is not None
            else None
        )
        validated_routes: tuple[RouteKey, ...] | None = None
        if routes is not None:
            raw_routes = cast("object", routes)
            if not isinstance(raw_routes, Sequence) or isinstance(raw_routes, (str, bytes, bytearray)):
                msg = "ClassifierNode.routes must be a sequence of route keys"
                raise TypeError(msg)
            for item in raw_routes:
                route_token(item)
            validated_routes = tuple(raw_routes)

        self.name: str = resolved_name
        self.classifier: Classifier = classifier
        self.input_fn = input_fn
        self.route_question: str | None = route_question
        self.route_fn = route_fn
        self.routes: tuple[RouteKey, ...] | None = validated_routes
        self.threshold: float | None = validated_threshold
        self.answer_key: str | None = answer_key
        self.rerun_on_resume: bool = False
        self.parallel_worker: bool = False
        self.max_parallel_workers: int | None = None
        self.retry_config: RetryConfig | None = retry_config
        self.timeout_seconds: float | None = validated_timeout

        if callable(questions):
            self._questions_fn: (
                Callable[
                    [WorkflowContext],
                    Question | Mapping[str, Question] | Awaitable[Question | Mapping[str, Question]],
                ]
                | None
            ) = questions
            self._static_questions: dict[str, Question] | None = None
        else:
            self._questions_fn = None
            self._static_questions = self._normalize_questions(questions)

    async def run(self, ctx: WorkflowContext, node_input: Any = None) -> RouteResult:
        """Classify ``node_input``, persist ``ClassifierResponse``, and return a pass-through ``RouteResult``."""
        resolved_questions = await self._resolve_questions(ctx)
        classifier_input: ClassifierInput
        if self.input_fn is not None:
            classifier_input = await maybe_await(self.input_fn(ctx, node_input))
        else:
            classifier_input = "" if node_input is None else str(node_input)
        response = await self.classifier.classify(input=classifier_input, questions=resolved_questions)
        state_key = self.answer_key or f"{self.name}_classification"
        ctx.state[state_key] = response
        resolved_route = await self._resolve_route(response, resolved_questions)
        return RouteResult(route=resolved_route, output=node_input)

    async def _resolve_questions(self, ctx: WorkflowContext) -> dict[str, Question]:
        if self._questions_fn is not None:
            dynamic_raw: Any = self._questions_fn(ctx)
            if inspect.isawaitable(dynamic_raw):
                dynamic_raw = await dynamic_raw
            return self._normalize_questions(dynamic_raw)
        if self._static_questions is None:
            msg = "ClassifierNode has neither dynamic questions_fn nor static questions configured"
            raise RuntimeError(msg)
        return dict(self._static_questions)

    def _normalize_questions(self, raw_questions: Question | Mapping[str, Question]) -> dict[str, Question]:
        raw = cast("object", raw_questions)
        mapping: dict[str, Question]
        if isinstance(raw, (Choice, Binary, Score)):
            key = self.route_question or self.name
            mapping = {key: raw}
        elif isinstance(raw, Mapping):
            mapping = dict(raw)
        else:
            msg = (
                "ClassifierNode.questions must be a Choice, Binary, Score, Mapping[str, Question], "
                f"or callable returning one; got {type(raw_questions).__name__}"
            )
            raise TypeError(msg)
        validate_questions(mapping)
        if len(mapping) > 1 and self.route_question is None and self.route_fn is None:
            msg = f"ClassifierNode '{self.name}' with multiple questions requires route_question or route_fn"
            raise ValueError(msg)
        if self.route_question is not None and self.route_question not in mapping:
            msg = f"ClassifierNode '{self.name}' route_question '{self.route_question}' is not present in questions"
            raise ValueError(msg)
        return mapping

    async def _resolve_route(self, response: ClassifierResponse, questions: Mapping[str, Question]) -> RouteKey:
        if self.route_fn is not None:
            custom_route: Any = self.route_fn(response)
            if inspect.isawaitable(custom_route):
                custom_route = await custom_route
            return route_token(custom_route)[1]
        question_key = self.route_question if self.route_question is not None else next(iter(questions))
        answer: Any = response.answers.get(question_key)
        if answer is None or isinstance(answer, RefusalAnswer):
            return DEFAULT_ROUTE
        if isinstance(answer, ChoiceAnswer):
            if self.threshold is not None:
                confidence = (
                    answer.confidence if answer.confidence is not None else answer.probabilities.get(answer.choice)
                )
                if confidence is None or not math.isfinite(confidence) or confidence < self.threshold:
                    return DEFAULT_ROUTE
            return answer.choice
        if isinstance(answer, BinaryAnswer):
            if self.threshold is not None:
                return bool(answer.probability >= self.threshold)
            return answer.value
        if isinstance(answer, ScoreAnswer):
            if self.threshold is not None:
                return bool(answer.score >= self.threshold)
            if not math.isfinite(answer.score) or not float(answer.score).is_integer():
                msg = (
                    f"ClassifierNode '{self.name}' received fractional score {answer.score!r} "
                    "without threshold or route_fn"
                )
                raise ValueError(msg)
            return int(answer.score)
        return DEFAULT_ROUTE


class JoinNode:
    """Barrier or first-arrival join node combining incoming upstream branch outputs."""

    def __init__(
        self,
        name: str,
        *,
        mode: Literal["all", "any"] = "all",
        reducer: Callable[[Mapping[str, Any], WorkflowContext], Any] | None = None,
        retry_config: RetryConfig | None = None,
        timeout_seconds: float | None = None,
    ) -> None:
        resolved_name = _validate_node_name(name, "JoinNode")
        raw_mode: object = mode
        if raw_mode not in ("all", "any"):
            msg = f"JoinNode.mode must be 'all' or 'any', got {mode!r}"
            raise ValueError(msg)
        validated_timeout = (
            require_positive_finite(timeout_seconds, "JoinNode.timeout_seconds")
            if timeout_seconds is not None
            else None
        )
        self.name: str = resolved_name
        self.mode: Literal["all", "any"] = mode
        self.reducer: Callable[[Mapping[str, Any], WorkflowContext], Any] | None = reducer
        self.rerun_on_resume: bool = False
        self.parallel_worker: bool = False
        self.max_parallel_workers: int | None = None
        self.retry_config: RetryConfig | None = retry_config
        self.timeout_seconds: float | None = validated_timeout

    async def run(self, ctx: WorkflowContext, node_input: Any = None) -> Any:
        """Reduce arrived upstream outputs via ``reducer`` or return a shallow ``dict`` copy."""
        if node_input is None:
            arrivals: Mapping[str, Any] = {}
        elif isinstance(node_input, Mapping):
            arrivals = node_input
        else:
            msg = f"JoinNode '{self.name}' expected a mapping of upstream arrivals, got {type(node_input).__name__}"
            raise TypeError(msg)
        if self.reducer is not None:
            return await maybe_await(self.reducer(arrivals, ctx))
        return dict(arrivals)


class ToolNode:
    """Workflow node invoking an authorized ``Tool`` from mapping input or an ``input_mapper``."""

    def __init__(
        self,
        tool: Tool,
        *,
        name: str | None = None,
        input_mapper: Callable[[WorkflowContext, Any], Mapping[str, Any] | Awaitable[Mapping[str, Any]]] | None = None,
        rerun_on_resume: bool = False,
        parallel_worker: bool = False,
        max_parallel_workers: int | None = None,
        retry_config: RetryConfig | None = None,
        timeout_seconds: float | None = None,
    ) -> None:
        if not isinstance(cast("object", tool), Tool):
            msg = f"ToolNode.tool must be a Tool instance, got {type(tool).__name__}"
            raise TypeError(msg)
        resolved_name = _validate_node_name(name if name is not None else tool.name, "ToolNode")
        if max_parallel_workers is not None:
            require_positive_int(max_parallel_workers, "ToolNode.max_parallel_workers")
        validated_timeout = (
            require_positive_finite(timeout_seconds, "ToolNode.timeout_seconds")
            if timeout_seconds is not None
            else None
        )
        self.tool: Tool = tool
        self.name: str = resolved_name
        self.input_mapper = input_mapper
        self.rerun_on_resume: bool = bool(rerun_on_resume)
        self.parallel_worker: bool = bool(parallel_worker)
        self.max_parallel_workers: int | None = max_parallel_workers
        self.retry_config: RetryConfig | None = retry_config
        self.timeout_seconds: float | None = validated_timeout

    async def run(self, ctx: WorkflowContext, node_input: Any = None) -> Any:
        """Bind mapping arguments and invoke ``self.tool.invoke`` with ``ctx.agent_context``."""
        raw_arguments: Any
        if self.input_mapper is not None:
            raw_arguments = await maybe_await(self.input_mapper(ctx, node_input))
        elif node_input is None:
            raw_arguments = {}
        else:
            raw_arguments = node_input
        if not isinstance(raw_arguments, Mapping):
            msg = f"ToolNode '{self.name}' requires mapping tool arguments, got {type(raw_arguments).__name__}"
            raise TypeError(msg)
        return await self.tool.invoke(dict(raw_arguments), context=ctx.agent_context)


def _validate_node_name(name: object, owner: str) -> str:
    if not isinstance(name, str) or not name.strip():
        msg = f"{owner} name must be a non-empty string"
        raise ValueError(msg)
    return name


def _is_async_callable(fn: Callable[..., Any]) -> bool:
    if inspect.iscoroutinefunction(fn):
        return True
    return not inspect.isfunction(fn) and not inspect.ismethod(fn) and inspect.iscoroutinefunction(type(fn).__call__)
