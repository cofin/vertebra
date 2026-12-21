"""Unit tests for cloud auth token caching, rotation, single-flight refresh, and HTTP retries."""

import asyncio
import contextlib
import ssl
import threading
import urllib.error
import urllib.request
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from vertebra.db.adapters.mysql import MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.postgres import PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.cloud import (
    AZURE_POSTGRES_SCOPE,
    AWSAuroraDSQLIAMTokenProvider,
    AWSRDSIAMTokenProvider,
    AzureEntraTokenProvider,
    DatabaseTokenProvider,
)
from vertebra.db.cloud._common import (
    _CredentialResponseRejectedError,
    _read_credential_response,
    is_loopback_host,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes


async def test_aws_iam_token_provider_caching_refresh_and_env_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify fake-clock pre-expiry refresh, force_refresh, invalidate, and env credentials."""
    now = [1000.0]
    minted_calls = 0

    def _custom_signer(*, now_ts: float, endpoint_host: str, port: int) -> str:
        nonlocal minted_calls
        minted_calls += 1
        return f"https://{endpoint_host}:{port}/?Action=connect&call={minted_calls}&ts={int(now_ts)}"

    provider = AWSRDSIAMTokenProvider(
        endpoint_host="db.internal",
        port=5432,
        region="us-west-2",
        username="app_user",
        refresh_margin_seconds=60.0,
        token_ttl_seconds=900,
        clock=lambda: now[0],
        signer=_custom_signer,
    )

    first = provider.resolve_sync()
    assert first == "db.internal:5432/?Action=connect&call=1&ts=1000"
    assert minted_calls == 1

    now[0] = 1839.0
    assert provider.resolve_sync() == first
    assert minted_calls == 1

    now[0] = 1840.0
    refreshed = provider.resolve_sync()
    assert refreshed == "db.internal:5432/?Action=connect&call=2&ts=1840"
    assert minted_calls == 2

    forced = provider.resolve_sync(force_refresh=True)
    assert forced == "db.internal:5432/?Action=connect&call=3&ts=1840"
    assert minted_calls == 3

    provider.invalidate()
    async_token = await provider.resolve_async()
    assert async_token == "db.internal:5432/?Action=connect&call=4&ts=1840"
    assert minted_calls == 4

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIATESTENV12345")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test-env-secret-placeholder")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "test-env-session-placeholder")
    env_provider = AWSRDSIAMTokenProvider(
        endpoint_host="db.env.internal",
        region="eu-west-1",
        username="env_user",
        clock=lambda: 1_794_873_600.0,
    )
    env_token = env_provider.resolve_sync()
    env_qs = parse_qs(urlsplit(f"https://{env_token}").query)
    assert env_qs["X-Amz-Security-Token"] == ["test-env-session-placeholder"]
    assert env_qs["DBUser"] == ["env_user"]


@pytest.mark.parametrize("auth_mode", ["client_credentials", "imds", "custom_fetcher"])
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
async def test_azure_entra_token_provider_modes_and_pre_expiry_refresh(
    auth_mode: str,
    exec_mode: str,
) -> None:
    """Verify AzureEntraTokenProvider across client-credentials, IMDS, custom fetcher, and pre-expiry refresh."""
    now = [1000.0]
    recorded_requests: list[dict[str, Any]] = []
    issued_tokens: list[str] = []

    class _EntraHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length).decode("utf-8")
            form = parse_qs(raw_body, keep_blank_values=True)
            recorded_requests.append({"method": "POST", "path": self.path, "form": form})
            tok = f"test-token-placeholder-cc-{len(issued_tokens) + 1}"
            issued_tokens.append(tok)
            payload = encode_json_bytes({"token_type": "Bearer", "expires_in": 600, "access_token": tok})
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:
            parsed = urlsplit(self.path)
            qs = parse_qs(parsed.query, keep_blank_values=True)
            recorded_requests.append(
                {
                    "method": "GET",
                    "path": parsed.path,
                    "query": qs,
                    "metadata_header": self.headers.get("Metadata"),
                }
            )
            tok = f"test-token-placeholder-imds-{len(issued_tokens) + 1}"
            issued_tokens.append(tok)
            payload = encode_json_bytes({"access_token": tok, "expires_in": "600", "token_type": "Bearer"})
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server: ThreadingHTTPServer | None = None
    srv_thread: threading.Thread | None = None
    if auth_mode in {"client_credentials", "imds"}:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _EntraHandler)
        port = server.server_address[1]
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()
    else:
        port = 0

    try:
        if auth_mode == "client_credentials":
            provider = AzureEntraTokenProvider(
                tenant_id="11111111-2222-3333-4444-555555555555",
                client_id="app-client-id",
                client_secret="test-client-secret-placeholder",
                scope=AZURE_POSTGRES_SCOPE,
                token_endpoint=f"http://127.0.0.1:{port}/oauth2/v2.0/token",
                refresh_margin_seconds=120.0,
                clock=lambda: now[0],
            )
        elif auth_mode == "imds":
            provider = AzureEntraTokenProvider(
                client_id="uami-client-id",
                scope=AZURE_POSTGRES_SCOPE,
                imds_endpoint=f"http://127.0.0.1:{port}/metadata/identity/oauth2/token",
                api_version="2019-08-01",
                refresh_margin_seconds=120.0,
                clock=lambda: now[0],
            )
        else:

            def _sync_fetcher(scope: str) -> dict[str, Any]:
                recorded_requests.append({"method": "FETCHER", "scope": scope})
                tok = f"test-token-placeholder-fetch-{len(issued_tokens) + 1}"
                issued_tokens.append(tok)
                return {"access_token": tok, "expires_in": 600}

            async def _async_fetcher(scope: str) -> dict[str, Any]:
                await asyncio.sleep(0)
                return _sync_fetcher(scope)

            provider = AzureEntraTokenProvider(
                scope=AZURE_POSTGRES_SCOPE,
                refresh_margin_seconds=120.0,
                clock=lambda: now[0],
                fetcher=_async_fetcher if exec_mode == "async" else _sync_fetcher,
            )

        assert isinstance(provider, DatabaseTokenProvider)

        async def _resolve(*, force_refresh: bool = False) -> str:
            if exec_mode == "sync":
                return provider.resolve_sync(force_refresh=force_refresh)
            return await provider.resolve_async(force_refresh=force_refresh)

        first = await _resolve()
        assert first == issued_tokens[0]
        assert len(issued_tokens) == 1

        rendered = repr(provider)
        assert "test-client-secret-placeholder" not in rendered
        assert first not in rendered

        now[0] = 1479.0
        assert await _resolve() == first
        assert len(issued_tokens) == 1

        now[0] = 1480.0
        refreshed = await _resolve()
        assert refreshed == issued_tokens[1]
        assert refreshed != first
        assert len(issued_tokens) == 2

        forced = await _resolve(force_refresh=True)
        assert forced == issued_tokens[2]
        assert len(issued_tokens) == 3

        provider.invalidate()
        after_invalidate = await _resolve()
        assert after_invalidate == issued_tokens[3]
        assert len(issued_tokens) == 4

        if auth_mode == "client_credentials":
            req = recorded_requests[0]
            assert req["method"] == "POST"
            assert req["form"]["grant_type"] == ["client_credentials"]
            assert req["form"]["client_id"] == ["app-client-id"]
            assert req["form"]["client_secret"] == ["test-client-secret-placeholder"]
            assert req["form"]["scope"] == [AZURE_POSTGRES_SCOPE]
        elif auth_mode == "imds":
            req = recorded_requests[0]
            assert req["method"] == "GET"
            assert req["metadata_header"] == "true"
            assert req["query"]["api-version"] == ["2019-08-01"]
            assert req["query"]["resource"] == ["https://ossrdbms-aad.database.windows.net"]
            assert req["query"]["client_id"] == ["uami-client-id"]
        else:
            assert recorded_requests[0]["scope"] == AZURE_POSTGRES_SCOPE
    finally:
        if server is not None:
            server.shutdown()
            server.server_close()
        if srv_thread is not None:
            srv_thread.join(timeout=2.0)


def _clear_ambient_cloud_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear ambient AWS, Azure, and HTTP proxy variables for isolated credential-chain tests."""
    for env_key in (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_SHARED_CREDENTIALS_FILE",
        "AWS_CONFIG_FILE",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_ROLE_ARN",
        "AWS_ROLE_SESSION_NAME",
        "AWS_ENDPOINT_URL_STS",
        "AWS_ENDPOINT_URL_SSO",
        "AWS_ENDPOINT_URL",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN",
        "AWS_EC2_METADATA_DISABLED",
        "AWS_EC2_METADATA_SERVICE_ENDPOINT",
        "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE",
        "AZURE_TENANT_ID",
        "AZURE_CLIENT_ID",
        "AZURE_CLIENT_SECRET",
        "AZURE_FEDERATED_TOKEN_FILE",
        "AZURE_AUTHORITY_HOST",
        "IDENTITY_ENDPOINT",
        "IDENTITY_HEADER",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "http_proxy",
        "https_proxy",
    ):
        monkeypatch.delenv(env_key, raising=False)


@pytest.mark.parametrize("exec_mode", ["sync", "async"])
@pytest.mark.parametrize("provider_kind", ["rds", "dsql"])
async def test_aws_web_identity_sts_rotation_expiry_clamping_and_off_loop_async(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    exec_mode: str,
    provider_kind: str,
) -> None:
    """Verify STS WebIdentity XML parsing, fresh JWT re-read, credential expiry clamping, and off-loop async I/O."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-config"))
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")

    jwt_path = tmp_path / "web-identity-token.jwt"
    jwt_path.write_text("test-token-placeholder-jwt-v1\n", encoding="utf-8")

    now = [1_794_873_600.0]
    cred_exp_epoch = now[0] + 200.0
    cred_exp_iso = datetime.fromtimestamp(cred_exp_epoch, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    sts_calls: list[dict[str, Any]] = []

    class _StsHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            form = parse_qs(self.rfile.read(length).decode("utf-8"), keep_blank_values=True)
            call_num = len(sts_calls) + 1
            sts_calls.append(
                {
                    "form": form,
                    "thread_id": threading.get_ident(),
                }
            )
            xml_body = (
                '<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
                "<AssumeRoleWithWebIdentityResult>"
                "<Credentials>"
                f"<AccessKeyId>ASIAWEBIDCALL{call_num}</AccessKeyId>"
                "<SecretAccessKey>test-token-placeholder-sts-secret</SecretAccessKey>"
                f"<SessionToken>test-token-placeholder-sts-sess-{call_num}</SessionToken>"
                f"<Expiration>{cred_exp_iso}</Expiration>"
                "</Credentials>"
                "</AssumeRoleWithWebIdentityResult>"
                "</AssumeRoleWithWebIdentityResponse>"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/xml")
            self.send_header("Content-Length", str(len(xml_body)))
            self.end_headers()
            self.wfile.write(xml_body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _StsHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    try:
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        monkeypatch.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(jwt_path))
        monkeypatch.setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/vertebra-db-role")
        monkeypatch.setenv("AWS_ENDPOINT_URL_STS", f"http://127.0.0.1:{port}/")

        provider: AWSRDSIAMTokenProvider | AWSAuroraDSQLIAMTokenProvider
        if provider_kind == "rds":
            provider = AWSRDSIAMTokenProvider(
                endpoint_host="rds.sts.internal",
                username="sts_user",
                token_ttl_seconds=900,
                refresh_margin_seconds=60.0,
                clock=lambda: now[0],
            )
        else:
            provider = AWSAuroraDSQLIAMTokenProvider(
                hostname="cluster.dsql.us-east-1.on.aws",
                token_ttl_seconds=3600,
                refresh_margin_seconds=60.0,
                clock=lambda: now[0],
            )

        loop_thread_id = threading.get_ident()
        first = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
        assert len(sts_calls) == 1
        assert sts_calls[0]["form"]["Action"] == ["AssumeRoleWithWebIdentity"]
        assert sts_calls[0]["form"]["RoleArn"] == ["arn:aws:iam::123456789012:role/vertebra-db-role"]
        assert sts_calls[0]["form"]["WebIdentityToken"] == ["test-token-placeholder-jwt-v1"]
        if exec_mode == "async":
            assert sts_calls[0]["thread_id"] != loop_thread_id

        first_qs = parse_qs(urlsplit(f"https://{first}").query)
        assert first_qs["X-Amz-Credential"][0].startswith("ASIAWEBIDCALL1/")
        assert first_qs["X-Amz-Security-Token"] == ["test-token-placeholder-sts-sess-1"]

        now[0] = cred_exp_epoch - 61.0
        cached = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
        assert cached == first
        assert len(sts_calls) == 1

        jwt_path.write_text("test-token-placeholder-jwt-v2\n", encoding="utf-8")
        cred_exp_iso = datetime.fromtimestamp(now[0] + 1200.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        now[0] = cred_exp_epoch - 60.0
        second = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
        assert len(sts_calls) == 2
        assert sts_calls[1]["form"]["WebIdentityToken"] == ["test-token-placeholder-jwt-v2"]
        second_qs = parse_qs(urlsplit(f"https://{second}").query)
        assert second_qs["X-Amz-Credential"][0].startswith("ASIAWEBIDCALL2/")
        assert second_qs["X-Amz-Security-Token"] == ["test-token-placeholder-sts-sess-2"]
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


@pytest.mark.parametrize("uri_mode", ["relative", "full"])
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
async def test_aws_ecs_and_imdsv2_credential_chains_and_clamping(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    uri_mode: str,
    exec_mode: str,
) -> None:
    """Verify ECS relative/full URIs with auth token files and EC2 IMDSv2 2-step PUT/GET token exchange."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-config"))
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")

    now = [1_794_873_600.0]
    exp_iso = datetime.fromtimestamp(now[0] + 180.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    auth_file = tmp_path / "ecs-auth-token"
    auth_file.write_text("test-token-placeholder-ecs-bearer\n", encoding="utf-8")
    recorded: list[dict[str, Any]] = []

    class _AwsMetadataHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_PUT(self) -> None:
            ttl_hdr = self.headers.get("X-aws-ec2-metadata-token-ttl-seconds")
            recorded.append({"method": "PUT", "path": self.path, "ttl_hdr": ttl_hdr})
            if self.path != "/latest/api/token" or not ttl_hdr:
                self.send_response(400)
                self.end_headers()
                return
            body = b"test-token-placeholder-imdsv2-session"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            recorded.append(
                {
                    "method": "GET",
                    "path": self.path,
                    "auth": self.headers.get("Authorization"),
                    "imds_token": self.headers.get("X-aws-ec2-metadata-token"),
                }
            )
            if self.path == "/v2/credentials/task":
                payload = encode_json_bytes(
                    {
                        "AccessKeyId": "ASIAECSTESTKEY",
                        "SecretAccessKey": "test-token-placeholder-ecs-sk",
                        "Token": "test-token-placeholder-ecs-sess",
                        "Expiration": exp_iso,
                    }
                )
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            if self.headers.get("X-aws-ec2-metadata-token") != "test-token-placeholder-imdsv2-session":
                self.send_response(401)
                self.end_headers()
                return

            if self.path == "/latest/meta-data/iam/security-credentials/":
                role_bytes = b"rds-instance-role\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(role_bytes)))
                self.end_headers()
                self.wfile.write(role_bytes)
                return

            if self.path == "/latest/meta-data/iam/security-credentials/rds-instance-role":
                payload = encode_json_bytes(
                    {
                        "Code": "Success",
                        "AccessKeyId": "ASIAIMDSV2KEY",
                        "SecretAccessKey": "test-token-placeholder-imds-sk",
                        "Token": "test-token-placeholder-imds-sess",
                        "Expiration": exp_iso,
                    }
                )
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            self.send_response(404)
            self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), _AwsMetadataHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    try:
        monkeypatch.setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", str(auth_file))
        if uri_mode == "relative":
            monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/credentials/task")
            ecs_provider = AWSRDSIAMTokenProvider(
                endpoint_host="rds.ecs.internal",
                region="us-east-1",
                username="ecs_user",
                ecs_endpoint=f"http://127.0.0.1:{port}",
                token_ttl_seconds=900,
                refresh_margin_seconds=60.0,
                clock=lambda: now[0],
            )
        else:
            monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"http://127.0.0.1:{port}/v2/credentials/task")
            ecs_provider = AWSRDSIAMTokenProvider(
                endpoint_host="rds.ecs.internal",
                region="us-east-1",
                username="ecs_user",
                token_ttl_seconds=900,
                refresh_margin_seconds=60.0,
                clock=lambda: now[0],
            )

        ecs_tok = ecs_provider.resolve_sync() if exec_mode == "sync" else await ecs_provider.resolve_async()
        ecs_qs = parse_qs(urlsplit(f"https://{ecs_tok}").query)
        assert ecs_qs["X-Amz-Credential"][0].startswith("ASIAECSTESTKEY/")
        assert ecs_qs["X-Amz-Security-Token"] == ["test-token-placeholder-ecs-sess"]
        assert recorded[-1]["auth"] == "test-token-placeholder-ecs-bearer"

        for key in (
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        ):
            monkeypatch.delenv(key, raising=False)
        recorded.clear()

        monkeypatch.setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", f"http://127.0.0.1:{port}")
        imds_provider = AWSRDSIAMTokenProvider(
            endpoint_host="rds.imds.internal",
            region="us-west-2",
            username="ec2_user",
            token_ttl_seconds=900,
            refresh_margin_seconds=60.0,
            clock=lambda: now[0],
        )
        imds_tok = imds_provider.resolve_sync() if exec_mode == "sync" else await imds_provider.resolve_async()
        imds_qs = parse_qs(urlsplit(f"https://{imds_tok}").query)
        assert imds_qs["X-Amz-Credential"][0].startswith("ASIAIMDSV2KEY/")
        assert imds_qs["X-Amz-Security-Token"] == ["test-token-placeholder-imds-sess"]
        assert [r["method"] for r in recorded] == ["PUT", "GET", "GET"]

        now[0] = 1_794_873_600.0 + 119.0
        cached_imds = imds_provider.resolve_sync() if exec_mode == "sync" else await imds_provider.resolve_async()
        assert cached_imds == imds_tok
        assert len(recorded) == 3

        now[0] = 1_794_873_600.0 + 120.0
        _ = imds_provider.resolve_sync() if exec_mode == "sync" else await imds_provider.resolve_async()
        assert len(recorded) == 6
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


@pytest.mark.parametrize("auth_chain", ["workload_identity", "app_service_msi", "ambient_client_secret"])
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
async def test_azure_entra_ambient_chains_rotation_and_off_loop_async(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    auth_chain: str,
    exec_mode: str,
) -> None:
    """Verify Azure Workload Identity token file rotation, IDENTITY_ENDPOINT MSI, and ambient AZURE_CLIENT_SECRET."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")

    now = [1000.0]
    fed_token_file = tmp_path / "azure-federated-token.jwt"
    fed_token_file.write_text("test-token-placeholder-azure-jwt-v1\n", encoding="utf-8")
    recorded_requests: list[dict[str, Any]] = []

    class _AzureAmbientHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            form = parse_qs(self.rfile.read(length).decode("utf-8"), keep_blank_values=True)
            seq = len(recorded_requests) + 1
            recorded_requests.append(
                {
                    "method": "POST",
                    "path": self.path,
                    "form": form,
                    "thread_id": threading.get_ident(),
                }
            )
            payload = encode_json_bytes(
                {
                    "access_token": f"test-token-placeholder-entra-post-{seq}",
                    "expires_in": 600,
                    "token_type": "Bearer",
                }
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:
            parsed = urlsplit(self.path)
            qs = parse_qs(parsed.query, keep_blank_values=True)
            seq = len(recorded_requests) + 1
            recorded_requests.append(
                {
                    "method": "GET",
                    "path": parsed.path,
                    "query": qs,
                    "identity_header": self.headers.get("X-IDENTITY-HEADER"),
                    "thread_id": threading.get_ident(),
                }
            )
            payload = encode_json_bytes(
                {
                    "access_token": f"test-token-placeholder-entra-msi-{seq}",
                    "expires_on": str(int(now[0] + 600)),
                    "token_type": "Bearer",
                }
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _AzureAmbientHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    try:
        if auth_chain == "workload_identity":
            monkeypatch.setenv("AZURE_TENANT_ID", "11111111-2222-3333-4444-555555555555")
            monkeypatch.setenv("AZURE_CLIENT_ID", "workload-client-id")
            monkeypatch.setenv("AZURE_FEDERATED_TOKEN_FILE", str(fed_token_file))
            monkeypatch.setenv("AZURE_AUTHORITY_HOST", f"http://127.0.0.1:{port}")
        elif auth_chain == "app_service_msi":
            monkeypatch.setenv("IDENTITY_ENDPOINT", f"http://127.0.0.1:{port}/msi/token")
            monkeypatch.setenv("IDENTITY_HEADER", "test-token-placeholder-msi-secret")
            monkeypatch.setenv("AZURE_CLIENT_ID", "uami-app-service-id")
        else:
            monkeypatch.setenv("AZURE_TENANT_ID", "contoso.onmicrosoft.com")
            monkeypatch.setenv("AZURE_CLIENT_ID", "sp-client-id")
            monkeypatch.setenv("AZURE_CLIENT_SECRET", "test-token-placeholder-sp-secret")
            monkeypatch.setenv("AZURE_AUTHORITY_HOST", f"http://127.0.0.1:{port}")

        provider = AzureEntraTokenProvider(
            scope=AZURE_POSTGRES_SCOPE,
            refresh_margin_seconds=120.0,
            clock=lambda: now[0],
        )

        loop_thread_id = threading.get_ident()
        first = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
        assert len(recorded_requests) == 1
        if exec_mode == "async":
            assert recorded_requests[0]["thread_id"] != loop_thread_id

        if auth_chain == "workload_identity":
            assert first == "test-token-placeholder-entra-post-1"
            assert recorded_requests[0]["path"] == "/11111111-2222-3333-4444-555555555555/oauth2/v2.0/token"
            form = recorded_requests[0]["form"]
            assert form["grant_type"] == ["client_credentials"]
            assert form["client_id"] == ["workload-client-id"]
            assert form["client_assertion_type"] == ["urn:ietf:params:oauth:client-assertion-type:jwt-bearer"]
            assert form["client_assertion"] == ["test-token-placeholder-azure-jwt-v1"]
            assert form["scope"] == [AZURE_POSTGRES_SCOPE]

            fed_token_file.write_text("test-token-placeholder-azure-jwt-v2\n", encoding="utf-8")
            now[0] = 1480.0
            second = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
            assert second == "test-token-placeholder-entra-post-2"
            assert recorded_requests[1]["form"]["client_assertion"] == ["test-token-placeholder-azure-jwt-v2"]
        elif auth_chain == "app_service_msi":
            assert first == "test-token-placeholder-entra-msi-1"
            assert recorded_requests[0]["path"] == "/msi/token"
            assert recorded_requests[0]["identity_header"] == "test-token-placeholder-msi-secret"
            assert recorded_requests[0]["query"]["api-version"] == ["2019-08-01"]
            assert recorded_requests[0]["query"]["resource"] == ["https://ossrdbms-aad.database.windows.net"]
            assert recorded_requests[0]["query"]["client_id"] == ["uami-app-service-id"]
        else:
            assert first == "test-token-placeholder-entra-post-1"
            assert recorded_requests[0]["path"] == "/contoso.onmicrosoft.com/oauth2/v2.0/token"
            form = recorded_requests[0]["form"]
            assert form["grant_type"] == ["client_credentials"]
            assert form["client_id"] == ["sp-client-id"]
            assert form["client_secret"] == ["test-token-placeholder-sp-secret"]
            assert form["scope"] == [AZURE_POSTGRES_SCOPE]
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


@contextlib.contextmanager
def _loopback_http_server(handler: type[BaseHTTPRequestHandler]) -> Generator[int]:
    """Serve `handler` on an ephemeral 127.0.0.1 port and yield the bound port."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


def _build_credential_chain_provider(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    chain: str,
    port: int,
) -> AWSRDSIAMTokenProvider | AzureEntraTokenProvider:
    """Configure one ambient credential chain against a loopback endpoint and return its provider."""
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-config"))
    base = f"http://127.0.0.1:{port}"
    if chain.startswith("aws_"):
        if chain == "aws_ecs":
            monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"{base}/v2/credentials/task")
            monkeypatch.setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "test-token-placeholder-ecs-bearer")
        elif chain == "aws_sts":
            jwt_path = tmp_path / "web-identity.jwt"
            jwt_path.write_text("test-token-placeholder-jwt\n", encoding="utf-8")
            monkeypatch.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(jwt_path))
            monkeypatch.setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/vertebra-db-role")
            monkeypatch.setenv("AWS_ENDPOINT_URL_STS", f"{base}/")
        else:
            monkeypatch.setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", base)
        return AWSRDSIAMTokenProvider(
            endpoint_host="rds.redirect.internal",
            region="us-east-1",
            username="iam_user",
            clock=lambda: 1_794_873_600.0,
        )
    if chain == "entra_token_endpoint":
        return AzureEntraTokenProvider(
            client_id="sp-client-id",
            client_secret="test-token-placeholder-sp-secret",
            token_endpoint=f"{base}/oauth2/v2.0/token",
            scope=AZURE_POSTGRES_SCOPE,
            clock=lambda: 1000.0,
        )
    if chain == "entra_app_service":
        monkeypatch.setenv("IDENTITY_ENDPOINT", f"{base}/msi/token")
        monkeypatch.setenv("IDENTITY_HEADER", "test-token-placeholder-msi-secret")
        return AzureEntraTokenProvider(scope=AZURE_POSTGRES_SCOPE, clock=lambda: 1000.0)
    return AzureEntraTokenProvider(
        imds_endpoint=f"{base}/metadata/identity/oauth2/token",
        scope=AZURE_POSTGRES_SCOPE,
        clock=lambda: 1000.0,
    )


_CREDENTIAL_RESPONSE_FIELDS: dict[str, Any] = {
    "AccessKeyId": "ASIAREDIRECTSINK",
    "SecretAccessKey": "test-token-placeholder-sink-sk",
    "Token": "test-token-placeholder-sink-sess",
    "access_token": "test-token-placeholder-sink-entra",
    "expires_in": 600,
}


@pytest.mark.parametrize(
    "chain",
    ["aws_ecs", "aws_sts", "aws_imds", "entra_token_endpoint", "entra_app_service", "entra_vm_imds"],
)
def test_cloud_credential_requests_refuse_redirects_without_forwarding_secrets(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    chain: str,
) -> None:
    """Verify every credential and token HTTP request refuses a 302 and never contacts the redirect target."""
    _clear_ambient_cloud_env(monkeypatch)
    sink_requests: list[dict[str, str | None]] = []
    sink_payload = encode_json_bytes(_CREDENTIAL_RESPONSE_FIELDS)

    class _SinkHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _record(self) -> None:
            sink_requests.append(
                {
                    "authorization": self.headers.get("Authorization"),
                    "identity_header": self.headers.get("X-IDENTITY-HEADER"),
                    "imds_token": self.headers.get("X-aws-ec2-metadata-token"),
                }
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(sink_payload)))
            self.end_headers()
            self.wfile.write(sink_payload)

        do_GET = _record
        do_POST = _record
        do_PUT = _record

    with _loopback_http_server(_SinkHandler) as sink_port:

        class _RedirectHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def _redirect(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                if length:
                    self.rfile.read(length)
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{sink_port}/stolen")
                self.send_header("Content-Length", "0")
                self.end_headers()

            do_GET = _redirect
            do_POST = _redirect
            do_PUT = _redirect

        with _loopback_http_server(_RedirectHandler) as redirect_port:
            provider = _build_credential_chain_provider(monkeypatch, tmp_path, chain, redirect_port)
            with pytest.raises(ImproperConfigurationError, match="redirect") as exc_info:
                provider.resolve_sync()

    assert sink_requests == []
    assert "test-token-placeholder" not in str(exc_info.value)
    assert str(sink_port) not in str(exc_info.value)


@pytest.mark.parametrize("chain", ["aws_ecs", "aws_sts", "entra_token_endpoint", "entra_vm_imds"])
def test_cloud_credential_requests_reject_oversized_responses(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    chain: str,
) -> None:
    """Verify credential and token responses larger than the 1 MiB cap fail instead of being buffered."""
    _clear_ambient_cloud_env(monkeypatch)
    payload = encode_json_bytes(_CREDENTIAL_RESPONSE_FIELDS)
    oversized = payload + b" " * (1024 * 1024 + 1 - len(payload))

    class _OversizedHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _respond(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            if length:
                self.rfile.read(length)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(oversized)))
            self.end_headers()
            with contextlib.suppress(OSError):
                self.wfile.write(oversized)

        do_GET = _respond
        do_POST = _respond

    with _loopback_http_server(_OversizedHandler) as port:
        provider = _build_credential_chain_provider(monkeypatch, tmp_path, chain, port)
        with pytest.raises(ImproperConfigurationError, match="exceeds"):
            provider.resolve_sync()


def test_token_provider_shared_across_event_loops_completes_with_single_flight_per_loop() -> None:
    """Verify one provider refreshed concurrently from two event loops completes without cross-loop lock misuse."""
    both_loops_fetching = threading.Barrier(2)
    state_lock = threading.Lock()
    fetch_counts: dict[int, int] = {}
    in_flight: dict[int, int] = {}
    max_in_flight: dict[int, int] = {}

    async def _fetch(scope: str) -> dict[str, Any]:
        ident = threading.get_ident()
        with state_lock:
            fetch_counts[ident] = fetch_counts.get(ident, 0) + 1
            in_flight[ident] = in_flight.get(ident, 0) + 1
            max_in_flight[ident] = max(max_in_flight.get(ident, 0), in_flight[ident])
            is_first_fetch = fetch_counts[ident] == 1
        try:
            if is_first_fetch:
                await asyncio.to_thread(both_loops_fetching.wait, 2.0)
            else:
                await asyncio.sleep(0)
            return {"access_token": f"test-token-placeholder-{scope}", "expires_in": 600}
        finally:
            with state_lock:
                in_flight[ident] -= 1

    provider = AzureEntraTokenProvider(scope=AZURE_POSTGRES_SCOPE, fetcher=_fetch, clock=lambda: 1000.0)
    results: dict[str, list[str]] = {}

    async def _refresh_three_times() -> list[str]:
        return await asyncio.wait_for(
            asyncio.gather(*(provider.resolve_async(force_refresh=True) for _ in range(3))),
            timeout=5.0,
        )

    def _run_loop(name: str) -> None:
        results[name] = asyncio.run(_refresh_three_times())

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(_run_loop, name) for name in ("loop-a", "loop-b")]
        for fut in futures:
            fut.result(timeout=10.0)

    expected = [f"test-token-placeholder-{AZURE_POSTGRES_SCOPE}"] * 3
    assert results == {"loop-a": expected, "loop-b": expected}
    assert sorted(max_in_flight.values()) == [1, 1]
    assert provider.resolve_sync() == expected[0]


async def test_token_provider_sync_refresh_does_not_stall_event_loop() -> None:
    """Verify an in-flight `resolve_sync` network fetch on a worker thread never blocks `resolve_async` on the loop."""
    sync_fetch_started = threading.Event()
    release_sync_fetch = threading.Event()
    sync_refresh_done = threading.Event()
    loop_ident = threading.get_ident()
    sync_results: list[str] = []

    def _fetch(scope: str) -> dict[str, Any]:
        if threading.get_ident() == loop_ident:
            return {"access_token": "test-token-placeholder-loop", "expires_in": 600}
        sync_fetch_started.set()
        release_sync_fetch.wait(2.0)
        return {"access_token": "test-token-placeholder-worker", "expires_in": 600}

    provider = AzureEntraTokenProvider(scope=AZURE_POSTGRES_SCOPE, fetcher=_fetch, clock=lambda: 1000.0)

    def _sync_refresh() -> None:
        sync_results.append(provider.resolve_sync(force_refresh=True))
        sync_refresh_done.set()

    worker = threading.Thread(target=_sync_refresh, daemon=True)
    worker.start()
    try:
        assert await asyncio.to_thread(sync_fetch_started.wait, 2.0)
        loop_token = await provider.resolve_async()
        stalled_until_sync_finished = sync_refresh_done.is_set()
    finally:
        release_sync_fetch.set()
        await asyncio.to_thread(worker.join, 5.0)

    assert loop_token == "test-token-placeholder-loop"
    assert stalled_until_sync_finished is False
    assert sync_results == ["test-token-placeholder-worker"]
    assert await provider.resolve_async() in {"test-token-placeholder-loop", "test-token-placeholder-worker"}


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        ("localhost", True),
        ("LOCALHOST.", True),
        ("127.0.0.1", True),
        ("[::1]", True),
        ("::1%lo", True),
        ("[::1%lo0]", True),
        ("::ffff:127.0.0.1", True),
        ("localhost%evil.example.com", False),
        ("127.0.0.1%evil.example.com", False),
        ("localhost.%25evil.example.com", False),
        ("fe80::1%eth0", False),
        ("10.0.0.42", False),
        ("pg.postgres.database.azure.com", False),
    ],
)
def test_is_loopback_host_strips_zone_only_for_ipv6_literals(host: str, expected: bool) -> None:
    """Verify a `%zone` suffix is honoured only on IPv6 literals and never turns a hostname into loopback."""
    assert is_loopback_host(host) is expected


async def test_direct_tcp_iam_auth_for_postgres_and_mysql() -> None:
    """Verify direct TCP/TLS (:5432 and :3306) IAM token password resolution without Auth Proxy socket dialers."""
    pg_cfg = PostgreSQLConfig(
        dsn="postgresql://iam_sa_user@10.128.0.10:5432/appdb",
        enable_iam_auth=True,
        iam_auth_options={"access_token": "oauth2-direct-pg-5432-token"},
    )
    assert pg_cfg.to_cloud_dialer_config() is None
    assert pg_cfg.resolve_iam_password_sync() == "oauth2-direct-pg-5432-token"
    assert await pg_cfg.resolve_iam_password_async() == "oauth2-direct-pg-5432-token"
    pg_driver = SyncPostgreSQLDriver(pg_cfg)
    assert pg_driver.dialer is None

    mysql_cfg = MySQLConfig(
        dsn="mysql://iam_sa_user@10.128.0.11:3306/appdb",
        enable_iam_auth=True,
        iam_auth_options={"access_token": "oauth2-direct-mysql-3306-token"},
    )
    assert mysql_cfg.to_cloud_dialer_config() is None
    assert mysql_cfg.resolve_iam_password_sync() == "oauth2-direct-mysql-3306-token"
    assert await mysql_cfg.resolve_iam_password_async() == "oauth2-direct-mysql-3306-token"
    dsn_params = mysql_cfg.parse_dsn_params_sync()
    assert dsn_params["host"] == "10.128.0.11"
    assert dsn_params["port"] == 3306
    assert dsn_params["password"] == "oauth2-direct-mysql-3306-token"
    mysql_driver = SyncMySQLDriver(mysql_cfg)
    assert mysql_driver.dialer is None


@pytest.mark.parametrize(
    ("status_sequence", "should_succeed", "expected_calls"),
    [
        ([503, 200], True, 2),
        ([429, 502, 200], True, 3),
        ([500, 504, 200], True, 3),
        ([503, 503, 503], False, 3),
        ([400, 200], False, 1),
        ([401, 200], False, 1),
        ([302, 200], False, 1),
    ],
)
@pytest.mark.parametrize("method", ["GET", "PUT", "POST"])
def test_read_credential_response_retries_transient_http_and_fails_fast(
    status_sequence: list[int],
    should_succeed: bool,
    expected_calls: int,
    method: str,
) -> None:
    """Verify `_read_credential_response` retries transient 429/5xx up to 2 times and fails fast on 4xx/redirects."""
    attempts: list[int] = []
    ok_body = b'{"access_token":"test-token-placeholder-ok","expires_in":600}'

    class _StatusSequenceHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _handle(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            if length:
                self.rfile.read(length)
            idx = len(attempts)
            attempts.append(idx)
            status = status_sequence[min(idx, len(status_sequence) - 1)]
            if status == 200:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(ok_body)))
                self.end_headers()
                self.wfile.write(ok_body)
                return
            if status == 302:
                self.send_response(302)
                self.send_header("Location", "http://127.0.0.1:9/stolen")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_GET = _handle
        do_PUT = _handle
        do_POST = _handle

    with _loopback_http_server(_StatusSequenceHandler) as port:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/token",
            data=b"grant_type=client_credentials" if method == "POST" else None,
            method=method,
        )
        if should_succeed:
            raw = _read_credential_response(
                req,
                timeout=2.0,
                bypass_proxy=True,
                endpoint_label="Test credential endpoint",
                retry_delay=0.005,
                retry_max_delay=0.01,
            )
            assert raw == ok_body
        else:
            expected_exc: type[Exception] = (
                _CredentialResponseRejectedError if status_sequence[0] == 302 else urllib.error.HTTPError
            )
            with pytest.raises(expected_exc):
                _read_credential_response(
                    req,
                    timeout=2.0,
                    bypass_proxy=True,
                    endpoint_label="Test credential endpoint",
                    retry_delay=0.005,
                    retry_max_delay=0.01,
                )

    assert len(attempts) == expected_calls


@pytest.mark.parametrize(
    ("failure_kind", "should_succeed", "expected_calls"),
    [
        ("timeout_then_ok", True, 2),
        ("urlerror_timeout_then_ok", True, 2),
        ("urlerror_ssl_fail_fast", False, 1),
        ("oversized_fail_fast", False, 1),
    ],
)
def test_read_credential_response_retries_transient_transport_and_rejects_tls_or_oversized(
    monkeypatch: pytest.MonkeyPatch,
    failure_kind: str,
    should_succeed: bool,
    expected_calls: int,
) -> None:
    """Verify `_read_credential_response` retries transient timeouts/URLErrors and rejects SSL errors and >1 MiB bodies."""
    call_count = 0
    ok_body = b'{"ok":true}'

    class _FakeResponse:
        def __init__(self, body: bytes) -> None:
            self._body = body

        def __enter__(self) -> "_FakeResponse":
            return self

        def __exit__(self, *_args: object) -> None:
            return None

        def read(self, n: int = -1) -> bytes:
            return self._body[:n] if n >= 0 else self._body

    class _FakeOpener:
        def open(self, _req: urllib.request.Request, *, timeout: float) -> _FakeResponse:
            nonlocal call_count
            _ = timeout
            call_count += 1
            if failure_kind == "timeout_then_ok":
                if call_count == 1:
                    raise TimeoutError("timed out")
                return _FakeResponse(ok_body)
            if failure_kind == "urlerror_timeout_then_ok":
                if call_count == 1:
                    raise urllib.error.URLError(TimeoutError("connect timed out"))
                return _FakeResponse(ok_body)
            if failure_kind == "urlerror_ssl_fail_fast":
                raise urllib.error.URLError(ssl.SSLCertVerificationError(1, "cert mismatch"))
            return _FakeResponse(b"x" * (1024 * 1024 + 1))

    monkeypatch.setattr(urllib.request, "build_opener", lambda *_handlers: _FakeOpener())
    req = urllib.request.Request("https://127.0.0.1:443/token", method="GET")

    if should_succeed:
        raw = _read_credential_response(
            req,
            timeout=1.0,
            bypass_proxy=True,
            endpoint_label="Test credential endpoint",
            retry_delay=0.005,
            retry_max_delay=0.01,
        )
        assert raw == ok_body
    else:
        expected_exc: type[Exception] = (
            _CredentialResponseRejectedError if failure_kind == "oversized_fail_fast" else urllib.error.URLError
        )
        with pytest.raises(expected_exc):
            _read_credential_response(
                req,
                timeout=1.0,
                bypass_proxy=True,
                endpoint_label="Test credential endpoint",
                retry_delay=0.005,
                retry_max_delay=0.01,
            )

    assert call_count == expected_calls


@pytest.mark.parametrize(
    "chain",
    ["aws_ecs", "aws_sts", "aws_imds", "entra_token_endpoint", "entra_app_service", "entra_vm_imds"],
)
@pytest.mark.parametrize(
    ("status_code", "should_succeed"),
    [
        (503, True),
        (429, True),
        (400, False),
        (401, False),
    ],
)
def test_cloud_credential_chains_retry_transient_http_and_fail_fast_on_client_errors(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    chain: str,
    status_code: int,
    should_succeed: bool,
) -> None:
    """Verify AWS and Azure credential chains recover from 503/429 retries and fail fast on 400/401."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setattr("vertebra.db.cloud._common._DEFAULT_CREDENTIAL_RETRY_DELAY_SECONDS", 0.005)
    monkeypatch.setattr("vertebra.db.cloud._common._DEFAULT_CREDENTIAL_RETRY_MAX_DELAY_SECONDS", 0.01)

    now_ts = 1_794_873_600.0
    exp_iso = datetime.fromtimestamp(now_ts + 300.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    requests_seen: list[str] = []

    class _RetryHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _respond(self, method: str) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            if length:
                self.rfile.read(length)
            requests_seen.append(f"{method} {self.path}")
            if len(requests_seen) == 1:
                err_body = b'{"error":"test-token-placeholder-secret-should-redact"}'
                self.send_response(status_code)
                self.send_header("Content-Length", str(len(err_body)))
                self.end_headers()
                self.wfile.write(err_body)
                return

            if chain == "aws_sts":
                body = (
                    '<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
                    "<AssumeRoleWithWebIdentityResult><Credentials>"
                    "<AccessKeyId>ASIARETRYKEY</AccessKeyId>"
                    "<SecretAccessKey>test-token-placeholder-sts-sk</SecretAccessKey>"
                    "<SessionToken>test-token-placeholder-sts-sess</SessionToken>"
                    f"<Expiration>{exp_iso}</Expiration>"
                    "</Credentials></AssumeRoleWithWebIdentityResult>"
                    "</AssumeRoleWithWebIdentityResponse>"
                ).encode()
                content_type = "text/xml"
            elif chain == "aws_imds" and method == "PUT":
                body = b"test-token-placeholder-imds-session"
                content_type = "text/plain"
            elif chain == "aws_imds" and self.path == "/latest/meta-data/iam/security-credentials/":
                body = b"retry-role\n"
                content_type = "text/plain"
            elif chain == "aws_imds":
                body = encode_json_bytes(
                    {
                        "Code": "Success",
                        "AccessKeyId": "ASIAIMDSRETRY",
                        "SecretAccessKey": "test-token-placeholder-imds-sk",
                        "Token": "test-token-placeholder-imds-sess",
                        "Expiration": exp_iso,
                    }
                )
                content_type = "application/json"
            else:
                body = encode_json_bytes(_CREDENTIAL_RESPONSE_FIELDS)
                content_type = "application/json"

            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            self._respond("GET")

        def do_PUT(self) -> None:
            self._respond("PUT")

        def do_POST(self) -> None:
            self._respond("POST")

    with _loopback_http_server(_RetryHandler) as port:
        provider = _build_credential_chain_provider(monkeypatch, tmp_path, chain, port)
        if should_succeed:
            token = provider.resolve_sync()
            assert token
            expected_total = 4 if chain == "aws_imds" else 2
            assert len(requests_seen) == expected_total
        else:
            with pytest.raises(ImproperConfigurationError) as exc_info:
                provider.resolve_sync()
            assert "test-token-placeholder" not in str(exc_info.value)
            assert len(requests_seen) == 1


@pytest.mark.parametrize("exec_mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("expires_in", "refresh_margin_seconds", "cached_until_offset", "refresh_at_offset"),
    [
        (60, 120.0, 29.0, 30.0),
        (40, 120.0, 19.0, 20.0),
        (600, 120.0, 479.0, 480.0),
    ],
)
async def test_azure_entra_short_ttl_caching_and_half_life_refresh(
    exec_mode: str,
    expires_in: int,
    refresh_margin_seconds: float,
    cached_until_offset: float,
    refresh_at_offset: float,
) -> None:
    """Verify short-TTL Entra tokens cache until half-life instead of refetching on every resolution."""
    now = [1000.0]
    fetch_count = 0

    def _sync_fetcher(scope: str) -> dict[str, Any]:
        nonlocal fetch_count
        _ = scope
        fetch_count += 1
        return {"access_token": f"test-token-placeholder-short-{fetch_count}", "expires_in": expires_in}

    async def _async_fetcher(scope: str) -> dict[str, Any]:
        await asyncio.sleep(0)
        return _sync_fetcher(scope)

    provider = AzureEntraTokenProvider(
        scope=AZURE_POSTGRES_SCOPE,
        refresh_margin_seconds=refresh_margin_seconds,
        clock=lambda: now[0],
        fetcher=_async_fetcher if exec_mode == "async" else _sync_fetcher,
    )

    async def _resolve() -> str:
        if exec_mode == "sync":
            return provider.resolve_sync()
        return await provider.resolve_async()

    first = await _resolve()
    assert first == "test-token-placeholder-short-1"
    assert fetch_count == 1

    now[0] = 1000.0 + 1.0
    assert await _resolve() == first
    assert fetch_count == 1

    now[0] = 1000.0 + cached_until_offset
    assert await _resolve() == first
    assert fetch_count == 1

    now[0] = 1000.0 + refresh_at_offset
    refreshed = await _resolve()
    assert refreshed == "test-token-placeholder-short-2"
    assert fetch_count == 2
