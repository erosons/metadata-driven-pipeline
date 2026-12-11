"""REST APIs: plain or key/bearer auth (`api`) and OAuth 2.0 client credentials (`oauth`)."""
import pandas as pd

from .base import SourceError, dig, require, secret


def _fetch_pages(session, source: dict) -> list:
    records, url, params = [], source["url"], dict(source.get("params", {}))
    pagination = source.get("pagination")
    max_pages = pagination["max_pages"] if pagination else 1
    for _ in range(max_pages):
        resp = session.get(url, params=params, timeout=source.get("timeout_seconds", 30))
        if resp.status_code >= 400:
            raise SourceError(f"GET {url} returned HTTP {resp.status_code}")
        body = resp.json()
        page = dig(body, source.get("record_path"))
        if not isinstance(page, list):
            raise SourceError("records are not a list; set record_path to the list in the response")
        records.extend(page)
        if not pagination:
            break
        try:
            url = dig(body, pagination["next_url_field"])
        except SourceError:
            url = None
        if not url:
            break
        params = {}  # the next-page URL already carries its query string
    return records


def read_api(source: dict, schema: dict) -> pd.DataFrame:
    requests = require("requests", "requests")
    session = requests.Session()
    session.headers.update(source.get("headers", {}))
    if source.get("api_key_env"):
        session.headers[source.get("api_key_header", "X-API-Key")] = secret(source["api_key_env"])
    if source.get("bearer_token_env"):
        session.headers["Authorization"] = f"Bearer {secret(source['bearer_token_env'])}"
    return pd.json_normalize(_fetch_pages(session, source))


def get_oauth_token(session, source: dict) -> str:
    data = {"grant_type": "client_credentials",
            "client_id": secret(source["client_id_env"]),
            "client_secret": secret(source["client_secret_env"])}
    for key in ("scope", "audience"):
        if source.get(key):
            data[key] = source[key]
    resp = session.post(source["token_url"], data=data, timeout=source.get("timeout_seconds", 30))
    if resp.status_code >= 400:
        raise SourceError(f"token request to {source['token_url']} returned HTTP {resp.status_code}")
    token = resp.json().get("access_token")
    if not token:
        raise SourceError("token response has no access_token")
    return token


def read_oauth(source: dict, schema: dict) -> pd.DataFrame:
    requests = require("requests", "requests")
    session = requests.Session()
    session.headers["Authorization"] = f"Bearer {get_oauth_token(session, source)}"
    return pd.json_normalize(_fetch_pages(session, source))


def describe(source: dict) -> dict:
    return {"url": source["url"], "auth": "oauth2_client_credentials" if source["type"] == "oauth"
            else "api_key" if source.get("api_key_env")
            else "bearer" if source.get("bearer_token_env") else "none"}
