"""`api` (plain, API key or bearer token) and `oauth` (OAuth 2.0 client credentials)."""
from typing import Any, Literal, Optional

import pandas as pd
from pydantic import Field, model_validator

from .base import Connector, EnvName, SourceError, Strict, dig, register, require, secret


class Pagination(Strict):
    next_url_field: str          # dot path to the next-page URL in each response, e.g. "links.next"
    max_pages: int = Field(100, ge=1)


class ApiConfig(Strict):
    type: Literal["api"]
    url: str = Field(pattern=r"^https?://")
    record_path: Optional[str] = None          # dot path to the records list in the JSON
    params: dict[str, Any] = {}
    headers: dict[str, str] = {}
    api_key_env: Optional[EnvName] = None
    api_key_header: str = "X-API-Key"
    bearer_token_env: Optional[EnvName] = None
    pagination: Optional[Pagination] = None
    timeout_seconds: int = Field(30, ge=1)

    @model_validator(mode="after")
    def one_auth(self):
        if self.api_key_env and self.bearer_token_env:
            raise ValueError("use api_key_env or bearer_token_env, not both")
        return self


class OAuthConfig(Strict):
    type: Literal["oauth"]
    token_url: str = Field(pattern=r"^https://")
    client_id_env: EnvName
    client_secret_env: EnvName
    scope: Optional[str] = None
    audience: Optional[str] = None
    url: str = Field(pattern=r"^https?://")
    record_path: Optional[str] = None
    params: dict[str, Any] = {}
    pagination: Optional[Pagination] = None
    timeout_seconds: int = Field(30, ge=1)


class _RestConnector(Connector):
    """Shared paging logic; subclasses only decide how the session is authenticated."""

    def authenticate(self, session) -> None:
        raise NotImplementedError

    def read(self, schema: dict) -> pd.DataFrame:
        requests = require("requests", "requests")
        session = requests.Session()
        self.authenticate(session)
        return pd.json_normalize(self._fetch_pages(session))

    def _fetch_pages(self, session) -> list:
        c = self.config
        records, url, params = [], c.url, dict(c.params)
        max_pages = c.pagination.max_pages if c.pagination else 1
        for _ in range(max_pages):
            resp = session.get(url, params=params, timeout=c.timeout_seconds)
            if resp.status_code >= 400:
                raise SourceError(f"GET {url} returned HTTP {resp.status_code}")
            body = resp.json()
            page = dig(body, c.record_path)
            if not isinstance(page, list):
                raise SourceError("records are not a list; set record_path to the list in the response")
            records.extend(page)
            if not c.pagination:
                break
            try:
                url = dig(body, c.pagination.next_url_field)
            except SourceError:
                url = None
            if not url:
                break
            params = {}  # the next-page URL already carries its query string
        return records


@register
class ApiConnector(_RestConnector):
    type = "api"
    name = "REST API"
    Config = ApiConfig

    def authenticate(self, session) -> None:
        c = self.config
        session.headers.update(c.headers)
        if c.api_key_env:
            session.headers[c.api_key_header] = secret(c.api_key_env)
        if c.bearer_token_env:
            session.headers["Authorization"] = f"Bearer {secret(c.bearer_token_env)}"

    def describe(self) -> dict:
        c = self.config
        auth = "api_key" if c.api_key_env else "bearer" if c.bearer_token_env else "none"
        return {"url": c.url, "auth": auth}


@register
class OAuthConnector(_RestConnector):
    type = "oauth"
    name = "OAuth 2.0 REST API"
    Config = OAuthConfig

    def authenticate(self, session) -> None:
        session.headers["Authorization"] = f"Bearer {self.get_token(session)}"

    def get_token(self, session) -> str:
        c = self.config
        data = {"grant_type": "client_credentials",
                "client_id": secret(c.client_id_env), "client_secret": secret(c.client_secret_env)}
        if c.scope:
            data["scope"] = c.scope
        if c.audience:
            data["audience"] = c.audience
        resp = session.post(c.token_url, data=data, timeout=c.timeout_seconds)
        if resp.status_code >= 400:
            raise SourceError(f"token request to {c.token_url} returned HTTP {resp.status_code}")
        token = resp.json().get("access_token")
        if not token:
            raise SourceError("token response has no access_token")
        return token

    def describe(self) -> dict:
        return {"url": self.config.url, "auth": "oauth2_client_credentials"}
