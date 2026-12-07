"""In-process synchronous and asynchronous HTTP test clients driving Vertebra's real dispatch pipeline."""

from __future__ import annotations

import asyncio
import functools
import inspect
import urllib.parse
from collections.abc import Callable, Coroutine, Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, Self

import msgspec

from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_HEADERS_SENT,
    Request,
    Response,
)
from vertebra.framework._exceptions import (
    HTTPException,
    MethodNotAllowedException,
    NotFoundException,
)
from vertebra.server._exception_policy import (
    ExceptionDispatchContext,
    apply_before_send_async,
    apply_before_send_sync,
    handle_exception_async,
    handle_exception_sync,
)
from vertebra.server._fastpath import serialize_fastpath_special_result
from vertebra.server._handler_spec import HandlerSpec, compile_handler_table
from vertebra.server._responses import (
    _RAW_BUFFER_TYPES,
    _direct_submit_status,
    _dispatch_special_return,
    _extract_unary_tuple_response,
    _is_potential_special_return,
    _notify_direct_submit,
    _runs_before_send,
    _stream_sync_iterable,
    _to_str_header_pairs,
)
from vertebra.server.worker import _build_exception_context
from vertebra.testing._response import TestResponse, parse_set_cookie
from vertebra.testing._routing import (
    DiscoveryMatch,
    MethodNotAllowedMatch,
    RouteMatch,
    RouteResolution,
    TestRouter,
)
from vertebra.utils.serializers import encode_json_bytes, encode_json_bytes_with_encoders

if TYPE_CHECKING:
    from vertebra.framework._app import Vertebra

__all__ = (
    "AsyncTestClient",
    "TestClient",
    "create_async_test_client",
    "create_test_client",
)

type QueryParamsInput = Mapping[str, Any] | Sequence[tuple[str, Any]] | str | None
type HeadersInput = Mapping[str, str] | Sequence[tuple[str, str]] | None
type CookiesInput = Mapping[str, str] | None
type BodyContentInput = bytes | bytearray | memoryview | str | None
type FormDataInput = Mapping[str, Any] | bytes | bytearray | memoryview | str | None


class _CoroRunner(Protocol):
    """Callable executing a coroutine and returning its typed result."""

    def __call__[T](self, coro: Coroutine[Any, Any, T], /) -> T: ...


class _BaseTestClient:
    """Shared compilation, URL/header/cookie assembly, and dispatch logic for test clients."""

    __slots__ = (
        "_app",
        "_base_netloc",
        "_base_path",
        "_base_scheme",
        "_base_url",
        "_compiled_handlers",
        "_cookies",
        "_exception_context",
        "_headers",
        "_lifespan_entered",
        "_raise_server_exceptions",
        "_router",
        "_run_lifespan",
        "_table_signature",
    )

    def __init__(
        self,
        app: Vertebra,
        *,
        base_url: str = "http://testserver",
        headers: Mapping[str, str] | None = None,
        cookies: Mapping[str, str] | None = None,
        raise_server_exceptions: bool = False,
        run_lifespan: bool = True,
    ) -> None:
        """Initialize shared client state and compile the application's handler and route tables."""
        parsed = urllib.parse.urlsplit(base_url)
        self._app: Vertebra = app
        self._base_url: str = base_url
        self._base_scheme: str = (parsed.scheme or "http").lower()
        self._base_netloc: str = parsed.netloc
        self._base_path: str = parsed.path.rstrip("/") if parsed.path not in {"", "/"} else ""
        self._headers: dict[str, str] = {str(k): str(v) for k, v in headers.items()} if headers else {}
        self._cookies: dict[str, str] = {str(k): str(v) for k, v in cookies.items()} if cookies else {}
        self._raise_server_exceptions: bool = bool(raise_server_exceptions)
        self._run_lifespan: bool = bool(run_lifespan)
        self._lifespan_entered: bool = False
        self._exception_context: ExceptionDispatchContext = _build_exception_context(app, None)
        self._compiled_handlers: dict[int, HandlerSpec] = {}
        self._router: TestRouter = TestRouter.from_app(app)
        self._table_signature: tuple[int, int] = (-1, -1)
        self._compile_tables()

    @property
    def app(self) -> Vertebra:
        """Target ``Vertebra`` application bound to this client."""
        return self._app

    @property
    def base_url(self) -> str:
        """Default base URL used to resolve relative request paths."""
        return self._base_url

    @property
    def cookies(self) -> dict[str, str]:
        """Mutable per-client cookie jar updated from ``Set-Cookie`` headers."""
        return self._cookies

    @property
    def headers(self) -> dict[str, str]:
        """Mutable default headers applied to every outbound request."""
        return self._headers

    def _compile_tables(self) -> None:
        """Compile exception context, handler specs, and route trie once from the target app."""
        self._exception_context = _build_exception_context(self._app, None)
        self._compiled_handlers = compile_handler_table(
            self._app._handlers,
            exception_context=self._exception_context,
        )
        self._router = TestRouter.from_app(self._app)
        self._table_signature = (len(self._app._handlers), len(self._app.discovery_documents))

    def _refresh_tables_if_changed(self) -> None:
        """Recompile dispatch tables if routes or discovery documents changed (for example in startup)."""
        current_signature = (len(self._app._handlers), len(self._app.discovery_documents))
        if current_signature != self._table_signature:
            self._compile_tables()

    def _should_reraise(self, exc: Exception) -> bool:
        """Return ``True`` when ``raise_server_exceptions`` should propagate ``exc`` directly."""
        if not self._raise_server_exceptions:
            return False
        collapsed: BaseException = exc
        while isinstance(collapsed, BaseExceptionGroup) and len(collapsed.exceptions) == 1:
            collapsed = collapsed.exceptions[0]
        return not isinstance(collapsed, (HTTPException, msgspec.ValidationError))

    def _prepare_request(
        self,
        method: str,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> tuple[str, RouteResolution, Request]:
        """Build the resolved route match and native ``Request`` for one HTTP call."""
        self._refresh_tables_if_changed()
        method_upper = method.upper()
        scheme, netloc, path, path_with_query = self._resolve_url(url, params=params)
        body_bytes, default_content_type = _encode_request_body(content=content, data=data, json=json)
        merged_headers = self._merge_headers(
            netloc=netloc,
            request_headers=headers,
            request_cookies=cookies,
            default_content_type=default_content_type,
        )
        resolution = self._router.resolve(method_upper, path)
        if isinstance(resolution, RouteMatch):
            handler_id = resolution.handler_id
            raw_path_params: dict[str, str] | None = resolution.raw_path_params or None
        else:
            handler_id = 0
            raw_path_params = None

        request = Request.from_parts(
            method_upper,
            path_with_query,
            body=body_bytes,
            handler_id=handler_id,
            headers=merged_headers,
            tls=(scheme == "https"),
            path_params=raw_path_params,
            app=self._app,
        )
        return method_upper, resolution, request

    def _resolve_url(self, url: str, *, params: QueryParamsInput) -> tuple[str, str, str, str]:
        """Resolve a relative or absolute URL against ``base_url`` and merge query parameters."""
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme:
            scheme = parsed.scheme.lower()
            netloc = parsed.netloc
            path = parsed.path or "/"
        else:
            scheme = self._base_scheme
            netloc = self._base_netloc
            raw_path = parsed.path
            if not raw_path:
                path = self._base_path or "/"
            else:
                normalized = raw_path if raw_path.startswith("/") else f"/{raw_path}"
                path = f"{self._base_path}{normalized}" if self._base_path else normalized

        query_pairs: list[tuple[str, str]] = (
            urllib.parse.parse_qsl(parsed.query, keep_blank_values=True) if parsed.query else []
        )
        if params is not None:
            query_pairs.extend(_normalize_query_params(params))
        encoded_query = urllib.parse.urlencode(query_pairs, doseq=True) if query_pairs else ""
        path_with_query = f"{path}?{encoded_query}" if encoded_query else path
        return scheme, netloc, path, path_with_query

    def _merge_headers(
        self,
        *,
        netloc: str,
        request_headers: HeadersInput,
        request_cookies: CookiesInput,
        default_content_type: str | None,
    ) -> list[tuple[str, str]]:
        """Combine host, default client headers, body content-type, cookies, and per-request headers."""
        req_pairs = _normalize_request_headers(request_headers)
        req_lower_keys = {name.lower() for name, _ in req_pairs}

        merged: list[tuple[str, str]] = []
        seen_defaults: set[str] = set()

        if netloc and "host" not in req_lower_keys and not any(k.lower() == "host" for k in self._headers):
            merged.append(("host", netloc))
            seen_defaults.add("host")

        for name, value in self._headers.items():
            lower = name.lower()
            if lower in req_lower_keys:
                continue
            merged.append((name, value))
            seen_defaults.add(lower)

        if (
            default_content_type is not None
            and "content-type" not in req_lower_keys
            and "content-type" not in seen_defaults
        ):
            merged.append(("content-type", default_content_type))

        effective_cookies: dict[str, str] = dict(self._cookies)
        if request_cookies:
            for name, value in request_cookies.items():
                effective_cookies[str(name)] = str(value)

        if effective_cookies and "cookie" not in req_lower_keys:
            merged = [(k, v) for k, v in merged if k.lower() != "cookie"]
            merged.append(("cookie", "; ".join(f"{name}={value}" for name, value in effective_cookies.items())))

        merged.extend(req_pairs)
        return merged

    def _finalize_native_response(self, response: Response, *, method: str) -> TestResponse:
        """Convert a native ``Response`` into a ``TestResponse`` and update the cookie jar."""
        str_headers = _decode_native_headers(response.headers)
        body = b"" if method == "HEAD" else bytes(response.body)
        return self._build_test_response(response.status, str_headers, body, None)

    def _finalize_capture(self, capture: _ResponseCapture, *, method: str) -> TestResponse:
        """Convert an in-memory ``_ResponseCapture`` into a ``TestResponse`` and update the cookie jar."""
        if capture.response is not None:
            return self._finalize_native_response(capture.response, method=method)
        if method == "HEAD":
            return self._build_test_response(capture.status, capture.headers, b"", ())
        return self._build_test_response(capture.status, capture.headers, b"", capture.chunks)

    def _build_test_response(
        self,
        status_code: int,
        headers: Sequence[tuple[str, str]],
        content: bytes,
        chunks: Sequence[bytes] | None,
    ) -> TestResponse:
        """Instantiate a ``TestResponse`` and apply ``Set-Cookie`` mutations to the client jar."""
        test_response = TestResponse(status_code, content=content, headers=headers, chunks=chunks)
        for header_value in test_response.get_headers("set-cookie"):
            parsed = parse_set_cookie(header_value)
            if parsed is None:
                continue
            cookie_name, cookie_value, expired = parsed
            if expired:
                self._cookies.pop(cookie_name, None)
            else:
                self._cookies[cookie_name] = cookie_value
        return test_response

    async def _dispatch_async(
        self,
        method_upper: str,
        resolution: RouteResolution,
        request: Request,
    ) -> TestResponse:
        """Execute one request asynchronously through the full Vertebra dispatch pipeline."""
        if isinstance(resolution, DiscoveryMatch):
            if_none_match = request.headers.get("if-none-match") or ""
            status, doc_headers, doc_body = resolution.document.response(method_upper, if_none_match)
            response: Any = Response(
                status=status,
                body=doc_body,
                headers=list(doc_headers.items()),
                request_id=request.request_id,
            )
            if self._exception_context.before_send:
                response = await self._run_before_send_async(response, request, self._exception_context)
            return self._finalize_native_response(response, method=method_upper)

        if isinstance(resolution, MethodNotAllowedMatch):
            exc: Exception = MethodNotAllowedException(headers={"allow": ", ".join(resolution.allowed)})
            coercer = functools.partial(_coerce_buffered_response, type_encoders=self._exception_context.type_encoders)
            err_response = await handle_exception_async(exc, request, self._exception_context, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        if not isinstance(resolution, RouteMatch):
            exc = NotFoundException()
            coercer = functools.partial(_coerce_buffered_response, type_encoders=self._exception_context.type_encoders)
            err_response = await handle_exception_async(exc, request, self._exception_context, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        spec = self._compiled_handlers[resolution.handler_id]
        effective_ctx = spec.exception_context if spec.exception_context is not None else self._exception_context
        coercer = functools.partial(_coerce_buffered_response, type_encoders=effective_ctx.type_encoders)

        try:
            raw = spec.invoker(request)
            if inspect.isawaitable(raw):
                raw = await raw
        except Exception as exc:
            if self._should_reraise(exc):
                raise
            err_response = await handle_exception_async(exc, request, effective_ctx, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        return await self._handle_raw_result_async(
            raw,
            request=request,
            spec=spec,
            effective_ctx=effective_ctx,
            method=method_upper,
        )

    async def _handle_raw_result_async(
        self,
        raw: Any,
        *,
        request: Request,
        spec: HandlerSpec,
        effective_ctx: ExceptionDispatchContext,
        method: str,
    ) -> TestResponse:
        """Materialize or stream a handler return value asynchronously."""
        req_id = request.request_id
        status_code = spec.status_code

        if inspect.isgenerator(raw):
            capture = _ResponseCapture(default_status=status_code)
            try:
                _stream_sync_iterable(req_id, status_code, [], raw, stream_submitter=capture.submit_frame)
            finally:
                if effective_ctx.before_send:
                    _notify_direct_submit(effective_ctx, request, capture.status)
            return self._finalize_capture(capture, method=method)

        if effective_ctx.before_send and _runs_before_send(raw):
            materialized = _coerce_buffered_response(
                raw,
                req_id,
                status_code=status_code,
                type_encoders=effective_ctx.type_encoders,
            )
            final_response = await self._run_before_send_async(materialized, request, effective_ctx)
            return self._finalize_native_response(final_response, method=method)

        if isinstance(raw, Response):
            if raw.request_id == 0:
                raw.request_id = req_id
            return self._finalize_native_response(raw, method=method)

        if _is_potential_special_return(raw):
            capture = _ResponseCapture(default_status=status_code)
            outcome = _dispatch_special_return(
                raw,
                req_id,
                capture.submit_response,
                status_code=status_code,
                stream_submitter=capture.submit_frame,
            )
            if outcome is True:
                if effective_ctx.before_send:
                    _notify_direct_submit(effective_ctx, request, _direct_submit_status(raw, status_code))
                return self._finalize_capture(capture, method=method)
            if inspect.iscoroutine(outcome):
                try:
                    await outcome
                finally:
                    if effective_ctx.before_send:
                        _notify_direct_submit(effective_ctx, request, _direct_submit_status(raw, status_code))
                return self._finalize_capture(capture, method=method)

        response = _coerce_buffered_response(
            raw,
            req_id,
            status_code=status_code,
            type_encoders=effective_ctx.type_encoders,
        )
        return self._finalize_native_response(response, method=method)

    def _dispatch_sync(
        self,
        method_upper: str,
        resolution: RouteResolution,
        request: Request,
        run_coro: _CoroRunner,
    ) -> TestResponse:
        """Execute one request synchronously when possible, delegating async pipelines to ``run_coro``."""
        if isinstance(resolution, DiscoveryMatch):
            if self._exception_context.has_async_before_send:
                return run_coro(self._dispatch_async(method_upper, resolution, request))
            if_none_match = request.headers.get("if-none-match") or ""
            status, doc_headers, doc_body = resolution.document.response(method_upper, if_none_match)
            response: Any = Response(
                status=status,
                body=doc_body,
                headers=list(doc_headers.items()),
                request_id=request.request_id,
            )
            if self._exception_context.before_send:
                response = self._run_before_send_sync(response, request, self._exception_context)
            return self._finalize_native_response(response, method=method_upper)

        if isinstance(resolution, MethodNotAllowedMatch):
            if self._exception_context.has_async_exception_hooks:
                return run_coro(self._dispatch_async(method_upper, resolution, request))
            exc: Exception = MethodNotAllowedException(headers={"allow": ", ".join(resolution.allowed)})
            coercer = functools.partial(_coerce_buffered_response, type_encoders=self._exception_context.type_encoders)
            err_response = handle_exception_sync(exc, request, self._exception_context, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        if not isinstance(resolution, RouteMatch):
            if self._exception_context.has_async_exception_hooks:
                return run_coro(self._dispatch_async(method_upper, resolution, request))
            exc = NotFoundException()
            coercer = functools.partial(_coerce_buffered_response, type_encoders=self._exception_context.type_encoders)
            err_response = handle_exception_sync(exc, request, self._exception_context, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        spec = self._compiled_handlers[resolution.handler_id]
        effective_ctx = spec.exception_context if spec.exception_context is not None else self._exception_context
        if spec.is_async or effective_ctx.has_async_exception_hooks or effective_ctx.has_async_before_send:
            return run_coro(self._dispatch_async(method_upper, resolution, request))

        coercer = functools.partial(_coerce_buffered_response, type_encoders=effective_ctx.type_encoders)
        try:
            raw = spec.invoker(request)
        except Exception as exc:
            if self._should_reraise(exc):
                raise
            err_response = handle_exception_sync(exc, request, effective_ctx, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        if inspect.isawaitable(raw):

            async def _finish_awaitable(awaitable: Any) -> TestResponse:
                try:
                    resolved = await awaitable
                except Exception as exc:
                    if self._should_reraise(exc):
                        raise
                    err_resp = await handle_exception_async(exc, request, effective_ctx, coerce_response=coercer)
                    return self._finalize_native_response(err_resp, method=method_upper)
                return await self._handle_raw_result_async(
                    resolved,
                    request=request,
                    spec=spec,
                    effective_ctx=effective_ctx,
                    method=method_upper,
                )

            return run_coro(_finish_awaitable(raw))

        return self._handle_raw_result_sync(
            raw,
            request=request,
            spec=spec,
            effective_ctx=effective_ctx,
            method=method_upper,
            run_coro=run_coro,
        )

    def _handle_raw_result_sync(
        self,
        raw: Any,
        *,
        request: Request,
        spec: HandlerSpec,
        effective_ctx: ExceptionDispatchContext,
        method: str,
        run_coro: _CoroRunner,
    ) -> TestResponse:
        """Materialize or stream a synchronous handler return value, running async streams via ``run_coro``."""
        req_id = request.request_id
        status_code = spec.status_code

        if inspect.isgenerator(raw):
            capture = _ResponseCapture(default_status=status_code)
            try:
                _stream_sync_iterable(req_id, status_code, [], raw, stream_submitter=capture.submit_frame)
            finally:
                if effective_ctx.before_send:
                    _notify_direct_submit(effective_ctx, request, capture.status)
            return self._finalize_capture(capture, method=method)

        if effective_ctx.before_send and _runs_before_send(raw):
            materialized = _coerce_buffered_response(
                raw,
                req_id,
                status_code=status_code,
                type_encoders=effective_ctx.type_encoders,
            )
            final_response = self._run_before_send_sync(materialized, request, effective_ctx)
            return self._finalize_native_response(final_response, method=method)

        if isinstance(raw, Response):
            if raw.request_id == 0:
                raw.request_id = req_id
            return self._finalize_native_response(raw, method=method)

        if _is_potential_special_return(raw):
            capture = _ResponseCapture(default_status=status_code)
            outcome = _dispatch_special_return(
                raw,
                req_id,
                capture.submit_response,
                status_code=status_code,
                stream_submitter=capture.submit_frame,
            )
            if outcome is True:
                if effective_ctx.before_send:
                    _notify_direct_submit(effective_ctx, request, _direct_submit_status(raw, status_code))
                return self._finalize_capture(capture, method=method)
            if inspect.iscoroutine(outcome):
                try:
                    run_coro(outcome)
                finally:
                    if effective_ctx.before_send:
                        _notify_direct_submit(effective_ctx, request, _direct_submit_status(raw, status_code))
                return self._finalize_capture(capture, method=method)

        response = _coerce_buffered_response(
            raw,
            req_id,
            status_code=status_code,
            type_encoders=effective_ctx.type_encoders,
        )
        return self._finalize_native_response(response, method=method)

    async def _run_before_send_async(
        self,
        response: Response,
        request: Request,
        ctx: ExceptionDispatchContext,
    ) -> Response:
        """Run ``before_send`` hooks asynchronously, routing hook errors through exception policy."""
        try:
            updated: Response = await apply_before_send_async(response, request, ctx.before_send)
        except Exception as exc:
            if self._should_reraise(exc):
                raise
            coercer = functools.partial(_coerce_buffered_response, type_encoders=ctx.type_encoders)
            fallback: Response = await handle_exception_async(
                exc,
                request,
                ctx,
                coerce_response=coercer,
                run_before_send=False,
            )
            return fallback
        else:
            return updated

    def _run_before_send_sync(
        self,
        response: Response,
        request: Request,
        ctx: ExceptionDispatchContext,
    ) -> Response:
        """Run ``before_send`` hooks synchronously, routing hook errors through exception policy."""
        try:
            updated: Response = apply_before_send_sync(response, request, ctx.before_send)
        except Exception as exc:
            if self._should_reraise(exc):
                raise
            coercer = functools.partial(_coerce_buffered_response, type_encoders=ctx.type_encoders)
            fallback: Response = handle_exception_sync(
                exc,
                request,
                ctx,
                coerce_response=coercer,
                run_before_send=False,
            )
            return fallback
        else:
            return updated


class TestClient(_BaseTestClient):
    """Synchronous in-process HTTP test client driving Vertebra's compiled dispatch pipeline."""

    __test__: ClassVar[bool] = False
    __slots__ = ("_runner",)

    def __init__(
        self,
        app: Vertebra,
        *,
        base_url: str = "http://testserver",
        headers: Mapping[str, str] | None = None,
        cookies: Mapping[str, str] | None = None,
        raise_server_exceptions: bool = False,
        run_lifespan: bool = True,
    ) -> None:
        """Initialize a synchronous ``TestClient`` for ``app``."""
        super().__init__(
            app,
            base_url=base_url,
            headers=headers,
            cookies=cookies,
            raise_server_exceptions=raise_server_exceptions,
            run_lifespan=run_lifespan,
        )
        self._runner: asyncio.Runner | None = None

    def __enter__(self) -> Self:
        """Start the dedicated event loop runner and execute ``app.startup()`` when ``run_lifespan=True``."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            msg = "Cannot enter synchronous TestClient inside a running event loop; use AsyncTestClient instead"
            raise RuntimeError(msg)
        if self._runner is None:
            runner = asyncio.Runner()
            runner.__enter__()
            self._runner = runner
        if self._run_lifespan and not self._lifespan_entered:
            try:
                self._runner.run(self._app.startup())
            except BaseException:
                self._runner.close()
                self._runner = None
                raise
            self._lifespan_entered = True
            self._refresh_tables_if_changed()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Run ``app.shutdown()`` (if started) and close the dedicated event loop runner."""
        del exc_type, exc, tb
        self.close()

    def close(self) -> None:
        """Shut down the application lifespan (if entered) and release the event loop runner."""
        runner = self._runner
        lifespan_entered = self._lifespan_entered
        self._lifespan_entered = False
        self._runner = None
        try:
            if lifespan_entered:
                if runner is not None:
                    runner.run(self._app.shutdown())
                else:
                    asyncio.run(self._app.shutdown())
        finally:
            if runner is not None:
                runner.close()

    def request(
        self,
        method: str,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> TestResponse:
        """Dispatch a single HTTP request synchronously and return a ``TestResponse``."""
        method_upper, resolution, request = self._prepare_request(
            method,
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
        )
        return self._dispatch_sync(method_upper, resolution, request, self._run_coro)

    def get(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
    ) -> TestResponse:
        """Send an HTTP ``GET`` request."""
        return self.request("GET", url, params=params, headers=headers, cookies=cookies)

    def post(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> TestResponse:
        """Send an HTTP ``POST`` request."""
        return self.request(
            "POST",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
        )

    def put(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> TestResponse:
        """Send an HTTP ``PUT`` request."""
        return self.request(
            "PUT",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
        )

    def patch(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> TestResponse:
        """Send an HTTP ``PATCH`` request."""
        return self.request(
            "PATCH",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
        )

    def delete(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> TestResponse:
        """Send an HTTP ``DELETE`` request."""
        return self.request(
            "DELETE",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
        )

    def head(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
    ) -> TestResponse:
        """Send an HTTP ``HEAD`` request."""
        return self.request("HEAD", url, params=params, headers=headers, cookies=cookies)

    def options(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
    ) -> TestResponse:
        """Send an HTTP ``OPTIONS`` request."""
        return self.request("OPTIONS", url, params=params, headers=headers, cookies=cookies)

    def _run_coro[T](self, coro: Coroutine[Any, Any, T], /) -> T:
        """Run ``coro`` on the context-scoped ``asyncio.Runner`` or an ephemeral loop outside ``with``."""
        if self._runner is not None:
            return self._runner.run(coro)
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(coro)
        coro.close()
        msg = "Cannot run async handler via synchronous TestClient inside an active event loop; use AsyncTestClient"
        raise RuntimeError(msg)


class AsyncTestClient(_BaseTestClient):
    """Asynchronous in-process HTTP test client driving Vertebra's compiled dispatch pipeline."""

    __slots__ = ()

    async def __aenter__(self) -> Self:
        """Execute ``app.startup()`` when ``run_lifespan=True`` and return ``self``."""
        if self._run_lifespan and not self._lifespan_entered:
            await self._app.startup()
            self._lifespan_entered = True
            self._refresh_tables_if_changed()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Execute ``app.shutdown()`` when lifespan was entered."""
        del exc_type, exc, tb
        await self.aclose()

    async def aclose(self) -> None:
        """Shut down the application lifespan if it was entered by this client."""
        if self._lifespan_entered:
            self._lifespan_entered = False
            await self._app.shutdown()

    async def request(
        self,
        method: str,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> TestResponse:
        """Dispatch a single HTTP request asynchronously and return a ``TestResponse``."""
        method_upper, resolution, request = self._prepare_request(
            method,
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
        )
        return await self._dispatch_async(method_upper, resolution, request)

    async def get(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``GET`` request."""
        return await self.request("GET", url, params=params, headers=headers, cookies=cookies)

    async def post(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``POST`` request."""
        return await self.request(
            "POST",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
        )

    async def put(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``PUT`` request."""
        return await self.request(
            "PUT",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
        )

    async def patch(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``PATCH`` request."""
        return await self.request(
            "PATCH",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
        )

    async def delete(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
        content: BodyContentInput = None,
        data: FormDataInput = None,
        json: Any = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``DELETE`` request."""
        return await self.request(
            "DELETE",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
        )

    async def head(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``HEAD`` request."""
        return await self.request("HEAD", url, params=params, headers=headers, cookies=cookies)

    async def options(
        self,
        url: str,
        *,
        params: QueryParamsInput = None,
        headers: HeadersInput = None,
        cookies: CookiesInput = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``OPTIONS`` request."""
        return await self.request("OPTIONS", url, params=params, headers=headers, cookies=cookies)


def create_test_client(
    app: Vertebra,
    *,
    base_url: str = "http://testserver",
    headers: Mapping[str, str] | None = None,
    cookies: Mapping[str, str] | None = None,
    raise_server_exceptions: bool = False,
    run_lifespan: bool = True,
) -> TestClient:
    """Create a synchronous in-process ``TestClient`` bound to ``app``."""
    return TestClient(
        app,
        base_url=base_url,
        headers=headers,
        cookies=cookies,
        raise_server_exceptions=raise_server_exceptions,
        run_lifespan=run_lifespan,
    )


def create_async_test_client(
    app: Vertebra,
    *,
    base_url: str = "http://testserver",
    headers: Mapping[str, str] | None = None,
    cookies: Mapping[str, str] | None = None,
    raise_server_exceptions: bool = False,
    run_lifespan: bool = True,
) -> AsyncTestClient:
    """Create an asynchronous in-process ``AsyncTestClient`` bound to ``app``."""
    return AsyncTestClient(
        app,
        base_url=base_url,
        headers=headers,
        cookies=cookies,
        raise_server_exceptions=raise_server_exceptions,
        run_lifespan=run_lifespan,
    )


class _ResponseCapture:
    """In-memory sink capturing direct-submitted native responses and progressive stream frames."""

    __slots__ = ("chunks", "errored", "headers", "response", "status")

    def __init__(self, default_status: int = 200) -> None:
        self.response: Response | None = None
        self.status: int = default_status
        self.headers: list[tuple[str, str]] = []
        self.chunks: list[bytes] = []
        self.errored: bool = False

    def submit_response(self, response: Response) -> None:
        """Record a materialized native ``Response``."""
        self.response = response

    def submit_frame(
        self,
        request_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]] | None,
        payload: bytes,
    ) -> None:
        """Record a progressive stream frame emitted by ``_stream_sync_iterable`` or ``_stream_async_iterable``."""
        del request_id
        self.status = status
        if flags & STREAM_FLAG_HEADERS_SENT and headers:
            self.headers.extend((key.decode("latin-1"), value.decode("latin-1")) for key, value in headers)
        if flags & STREAM_FLAG_ERROR:
            self.errored = True
        if payload:
            self.chunks.append(bytes(payload))


def _coerce_buffered_response(
    raw: Any,
    request_id: int,
    *,
    status_code: int = 200,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
) -> Response:
    """Materialize a buffered handler return value into a native ``Response`` with custom ``type_encoders``."""
    if isinstance(raw, Response):
        if raw.request_id == 0:
            raw.request_id = request_id
        return raw
    if isinstance(raw, bytes):
        return Response(status=status_code, body=raw, request_id=request_id)
    if isinstance(raw, _RAW_BUFFER_TYPES):
        return Response.from_buffer(status_code, raw, None, request_id)
    if isinstance(raw, str):
        return Response(status=status_code, body=raw.encode("utf-8"), request_id=request_id)
    if raw is None and status_code in {204, 304}:
        return Response(status=status_code, body=b"", request_id=request_id)

    unary_tuple = _extract_unary_tuple_response(raw)
    if unary_tuple is not None:
        tup_status, tup_headers, tup_body = unary_tuple
        return Response(status=tup_status, body=tup_body, headers=tup_headers or None, request_id=request_id)

    special = serialize_fastpath_special_result(raw, default_status=status_code)
    if special is not None:
        sp_status, sp_headers, sp_body = special
        sp_str_headers = _to_str_header_pairs(list(sp_headers)) if sp_headers else None
        if isinstance(sp_body, memoryview):
            return Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id)
        return Response(status=sp_status, body=sp_body, headers=sp_str_headers, request_id=request_id)

    body = encode_json_bytes_with_encoders(raw, type_encoders)
    return Response(
        status=status_code,
        body=body,
        headers=[("content-type", "application/json")],
        request_id=request_id,
    )


def _encode_request_body(
    *,
    content: BodyContentInput,
    data: FormDataInput,
    json: Any,
) -> tuple[bytes, str | None]:
    """Encode request body bytes and return an optional default ``content-type`` header."""
    provided = sum(item is not None for item in (content, data, json))
    if provided > 1:
        msg = "Specify at most one of 'content', 'data', or 'json'"
        raise ValueError(msg)
    if json is not None:
        return encode_json_bytes(json), "application/json"
    if content is not None:
        if isinstance(content, str):
            return content.encode("utf-8"), None
        return bytes(content), None
    if data is not None:
        if isinstance(data, Mapping):
            return urllib.parse.urlencode(data, doseq=True).encode("utf-8"), "application/x-www-form-urlencoded"
        if isinstance(data, str):
            return data.encode("utf-8"), None
        return bytes(data), None
    return b"", None


def _normalize_query_params(params: Mapping[str, Any] | Sequence[tuple[str, Any]] | str) -> list[tuple[str, str]]:
    """Normalize mapping, pair sequence, or query string parameters into ``(key, value)`` string pairs."""
    if isinstance(params, str):
        return urllib.parse.parse_qsl(params, keep_blank_values=True)
    pairs: list[tuple[str, str]] = []
    items = params.items() if isinstance(params, Mapping) else params
    for key, value in items:
        if isinstance(value, (list, tuple)):
            pairs.extend((str(key), str(item)) for item in value)
        else:
            pairs.append((str(key), str(value)))
    return pairs


def _normalize_request_headers(headers: HeadersInput) -> list[tuple[str, str]]:
    """Normalize a mapping or pair sequence of request headers into ``(name, value)`` string tuples."""
    if headers is None:
        return []
    if isinstance(headers, Mapping):
        return [(str(name), str(value)) for name, value in headers.items()]
    return [(str(name), str(value)) for name, value in headers]


def _decode_native_headers(raw_headers: Sequence[tuple[bytes, bytes]]) -> list[tuple[str, str]]:
    """Decode raw latin-1 byte header pairs from a native ``Response`` into string pairs."""
    return [(name.decode("latin-1"), value.decode("latin-1")) for name, value in raw_headers]
