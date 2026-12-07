"""Where a dataset lives: its database connection, read from moma-management.

A dataset in moma describes its database with a ``dg:DatabaseConnection`` node,
for example::

    {"labels": ["RelationalDatabase", "Data", "dg:DatabaseConnection"],
     "properties": {"engine": "PostgreSQL",
                    "connectionString": "postgresql://postgres:5432/mathe",
                    "schema": "mathe"}}

moma holds no secrets, so the credentials are the executor's own, from its
environment (``DATASET_DB_USERNAME`` / ``DATASET_DB_PASSWORD``).
"""
import os
from typing import Mapping, Optional, Protocol
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel

from ap_executor.services.auth import TokenProvider

CONNECTION_LABEL = "dg:DatabaseConnection"


class DatasetError(RuntimeError):
    """A dataset could not be turned into a usable connection."""


class DatabaseConnection(BaseModel):
    """Everything needed to open a connection to a dataset's database."""
    dataset_id: str
    engine: str
    host: str
    port: Optional[int] = None
    database: str
    schema_name: str
    username: str
    password: str


class DatasetCatalog(Protocol):
    async def connection(self, dataset_id: str) -> Optional[DatabaseConnection]:
        """The dataset's database connection, or ``None`` if it has no database."""
        ...


class MomaDatasetCatalog:
    """Reads datasets from moma-management's ``GET /api/v1/datasets/{id}``."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        base_url: str,
        username: str,
        password: str,
        token_provider: Optional[TokenProvider] = None,
    ) -> None:
        self._http = http
        self._base_url = base_url.rstrip("/")
        self._username = username
        self._password = password
        self._token_provider = token_provider

    @classmethod
    def from_env(
        cls,
        http: httpx.AsyncClient,
        token_provider: Optional[TokenProvider] = None,
        env: Optional[Mapping[str, str]] = None,
    ) -> "MomaDatasetCatalog":
        env = env if env is not None else os.environ
        missing = [name for name in (
            "MOMA_MANAGEMENT_URL", "DATASET_DB_USERNAME", "DATASET_DB_PASSWORD")
            if not env.get(name)]
        if missing:
            raise DatasetError(
                f"binding a dataset needs {', '.join(missing)} in the executor's environment")
        return cls(
            http,
            env["MOMA_MANAGEMENT_URL"],
            env["DATASET_DB_USERNAME"],
            env["DATASET_DB_PASSWORD"],
            token_provider,
        )

    async def connection(self, dataset_id: str) -> Optional[DatabaseConnection]:
        headers = {}
        if self._token_provider is not None:
            headers["Authorization"] = f"Bearer {await self._token_provider.token()}"
        resp = await self._http.get(
            f"{self._base_url}/api/v1/datasets/{dataset_id}", headers=headers, timeout=10.0)
        if resp.is_error:
            raise DatasetError(
                f"moma-management returned HTTP {resp.status_code} for dataset {dataset_id}")

        node = next((n for n in resp.json().get("nodes", [])
                     if CONNECTION_LABEL in n.get("labels", [])), None)
        if node is None:
            return None

        props = node.get("properties") or {}
        url = urlsplit(props.get("connectionString") or "")
        if not (url.hostname and url.path.strip("/")):
            raise DatasetError(
                f"dataset {dataset_id} has no usable connectionString: "
                f"{props.get('connectionString')!r}")
        return DatabaseConnection(
            dataset_id=dataset_id,
            engine=props.get("engine") or url.scheme,
            host=url.hostname,
            port=url.port,
            database=url.path.strip("/"),
            schema_name=props.get("schema") or "public",
            username=self._username,
            password=self._password,
        )
