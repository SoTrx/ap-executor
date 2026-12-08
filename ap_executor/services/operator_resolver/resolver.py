"""Find an operator: one healthy instance in Consul, then the manifest it serves.

The AP operator node's ``name`` is the only link between an AP and an operator:
"Text to SQL" is looked up as the Consul service ``text-to-sql``. Operators
register themselves (consul-k8s Service Sync, or a Consul agent beside them);
the executor only reads Consul.
"""
import os
import random
import re
from dataclasses import dataclass
from typing import Dict, List, Optional

import httpx
import yaml
from pydantic import BaseModel

from .manifest import OperatorManifest

MANIFEST_PATH = "/.well-known/operator.yaml"

# A version goes into a Consul filter expression, so it must not carry quotes.
_VERSION_RE = re.compile(r"^[\w.+-]+$")


class OperatorNotFoundError(Exception):
    """No healthy Consul instance matches the operator's name (and version)."""


class ServiceInstance(BaseModel):
    """One healthy operator instance, as registered in Consul."""
    service_id: str
    service_name: str
    address: str
    port: int
    meta: Dict[str, str] = {}

    @property
    def base_url(self) -> str:
        return f"http://{self.address}:{self.port}"


@dataclass
class ResolvedOperator:
    """Everything needed to call an operator: where it runs and its contract."""
    instance: ServiceInstance
    manifest: OperatorManifest


async def fetch_manifest(http: httpx.AsyncClient, base_url: str) -> OperatorManifest:
    """The manifest an operator instance serves at ``/.well-known/operator.yaml``."""
    resp = await http.get(f"{base_url}{MANIFEST_PATH}", timeout=15.0)
    resp.raise_for_status()
    return OperatorManifest.model_validate(yaml.safe_load(resp.text))


def consul_service_name(operator_name: str) -> str:
    """The Consul service an AP operator node resolves to: "Text to SQL" -> "text-to-sql"."""
    return re.sub(r"[^a-z0-9]+", "-", operator_name.strip().lower()).strip("-")


class OperatorResolver:
    """Resolves an operator name (and optional version) through Consul."""

    def __init__(self, http: httpx.AsyncClient, consul_addr: str):
        self._http = http
        self._consul_addr = consul_addr.rstrip("/")

    @classmethod
    def from_env(cls, http: httpx.AsyncClient) -> "OperatorResolver":
        return cls(http, os.getenv("CONSUL_HTTP_ADDR", "http://localhost:8500"))

    async def resolve(self, name: str, version: Optional[str] = None) -> ResolvedOperator:
        instance = await self.find_instance(name, version)
        return ResolvedOperator(instance, await fetch_manifest(self._http, instance.base_url))

    async def find_instance(self, name: str, version: Optional[str] = None) -> ServiceInstance:
        """Pick one healthy instance at random (trivial load balancing).

        Raises:
            OperatorNotFoundError: naming the Consul service that was queried, and
                saying so when instances exist but the version filter removed them.
        """
        if version and not _VERSION_RE.match(version):
            raise OperatorNotFoundError(f"operator '{name}' has an invalid version {version!r}")
        service = consul_service_name(name)
        entries = await self._healthy(service, version)
        if not entries:
            message = f"no healthy Consul service '{service}' (from operator name '{name}')"
            if version:
                message += f" with Meta.version == '{version}'"
                unversioned = await self._healthy(service, None)
                if unversioned:
                    message += (f"; {len(unversioned)} healthy instance(s) exist without that "
                                "version: drop the AP node's 'version' or register Meta.version")
            raise OperatorNotFoundError(message)

        entry = random.choice(entries)
        svc = entry["Service"]
        return ServiceInstance(
            service_id=svc["ID"],
            service_name=svc["Service"],
            address=svc.get("Address") or entry.get("Node", {}).get("Address"),
            port=svc["Port"],
            meta=svc.get("Meta") or {},
        )

    async def _healthy(self, service: str, version: Optional[str]) -> List[dict]:
        params = {"passing": "true"}
        if version:
            params["filter"] = f'Service.Meta.version == "{version}"'
        resp = await self._http.get(
            f"{self._consul_addr}/v1/health/service/{service}", params=params)
        resp.raise_for_status()
        return resp.json()
