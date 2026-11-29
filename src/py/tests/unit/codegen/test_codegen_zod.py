"""Tests for Zod generation from route metadata."""

from dataclasses import dataclass

import msgspec

from vertebra.build.codegen._metadata import RouteCollector
from vertebra.build.codegen._typescript import TypeScriptGenerator
from vertebra.build.codegen.zod import ZodGenerator
from vertebra.framework._app import App


class User(msgspec.Struct):
    id: int
    name: str


@dataclass
class Payload:
    value: int


class ZCredentialData(msgspec.Struct, rename="camel"):
    client_data_json: str = msgspec.field(name="clientDataJSON")
    user_handle: str | None = None


class CredentialEnvelope(msgspec.Struct, rename="camel"):
    auth_response: ZCredentialData


def test_generated_validation_uses_encoded_fields_and_initializes_children_first() -> None:
    app = App()

    @app.post("/check")
    def verify(credential: CredentialEnvelope) -> CredentialEnvelope:
        return credential

    routes = RouteCollector().collect(app)
    output = ZodGenerator().generate(routes)
    assert output.index("const ZCredentialDataSchema") < output.index("const CredentialEnvelopeSchema")
    assert "authResponse: ZCredentialDataSchema" in output
    assert "clientDataJSON: z.string()" in output
    assert "userHandle: z.union([z.string(), z.null()]).optional()" in output
    declarations = TypeScriptGenerator().generate(routes)
    assert "clientDataJSON: string" in declarations and "authResponse: ZCredentialData" in declarations


def test_generate_zod_named_schemas() -> None:
    app = App()

    @app.get("/users/{user_id}")
    def get_user(user_id: int) -> User:
        return User(id=user_id, name="Ada")

    routes = RouteCollector().collect(app)
    output = ZodGenerator().generate(routes)

    assert 'from "zod"' in output
    assert "export const UserSchema = z.object" in output
    assert "export const get_users_by_user_idParams" in output
    assert "z.number()" in output


def test_generate_zod_for_dataclass_payload() -> None:
    app = App()

    @app.post("/payload")
    def create_payload(payload: Payload) -> Payload:
        return payload

    routes = RouteCollector().collect(app)
    output = ZodGenerator().generate(routes)

    assert "PayloadSchema" in output
    assert "z.object" in output
    assert "post_payloadResponse" in output
