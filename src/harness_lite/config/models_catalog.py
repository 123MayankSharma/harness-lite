"""Dynamic model catalog (`models.json`), strict credential isolation, and cost/context honesty."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
from pydantic import BaseModel, Field

from harness_lite.config.settings import HarnessSettings, ModelOverride
from harness_lite.domain.errors import ConfigurationError
from harness_lite.domain.models import ContextWindowProvenance, PricingStatus

_ENV_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")

LOOPBACK_HOSTS: frozenset[str] = frozenset(
    {"localhost", "127.0.0.1", "::1", "host.docker.internal"}
)

# Known built-in cloud model pricing (USD per 1M tokens) and context windows
KNOWN_CLOUD_MODELS: dict[str, dict[str, Any]] = {
    "anthropic:claude-sonnet-4-5": {
        "context_window": 200_000,
        "input_price_per_1m": 3.0,
        "output_price_per_1m": 15.0,
    },
    "anthropic:claude-3-7-sonnet-latest": {
        "context_window": 200_000,
        "input_price_per_1m": 3.0,
        "output_price_per_1m": 15.0,
    },
    "anthropic:claude-3-5-haiku-latest": {
        "context_window": 200_000,
        "input_price_per_1m": 0.80,
        "output_price_per_1m": 4.0,
    },
    "openai:gpt-4o": {
        "context_window": 128_000,
        "input_price_per_1m": 2.5,
        "output_price_per_1m": 10.0,
    },
    "openai:gpt-4o-mini": {
        "context_window": 128_000,
        "input_price_per_1m": 0.15,
        "output_price_per_1m": 0.60,
    },
    "openai:o3-mini": {
        "context_window": 200_000,
        "input_price_per_1m": 1.10,
        "output_price_per_1m": 4.40,
    },
}

DEFAULT_FALLBACK_CONTEXT_WINDOW = 128_000


def expand_env_vars(value: str, env: dict[str, str]) -> str:
    """Expand `${ENV_VAR}` placeholders using the supplied environment mapping."""
    return _ENV_VAR_RE.sub(lambda m: env.get(m.group(1), ""), value)


def is_loopback_url(url: str | None) -> bool:
    if not url:
        return False
    host = (urlparse(url).hostname or "").lower()
    return host in LOOPBACK_HOSTS


class EndpointConfig(BaseModel):
    name: str
    provider: str = "openai-compat"  # anthropic | openai | openai-compat | ollama
    base_url: str
    api_key_env: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)
    enabled: bool = True
    models: list[str] = Field(default_factory=list)  # Optional static seed list


class EndpointError(BaseModel):
    endpoint_name: str
    base_url: str
    error: str


class ModelSpec(BaseModel):
    provider: str
    model_id: str
    endpoint_name: str = "default"
    base_url: str | None = None
    api_key_env: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)
    context_window: int = DEFAULT_FALLBACK_CONTEXT_WINDOW
    context_provenance: ContextWindowProvenance = ContextWindowProvenance.FALLBACK
    pricing_status: PricingStatus = PricingStatus.UNKNOWN
    input_price_per_1m: float | None = None
    output_price_per_1m: float | None = None

    @property
    def ref(self) -> str:
        return f"{self.provider}:{self.model_id}"

    def estimate_cost(self, input_tokens: int, output_tokens: int) -> tuple[float | None, PricingStatus]:
        if self.pricing_status == PricingStatus.FREE:
            return 0.0, PricingStatus.FREE
        if (
            self.pricing_status == PricingStatus.PRICED
            and self.input_price_per_1m is not None
            and self.output_price_per_1m is not None
        ):
            cost = (
                (input_tokens / 1_000_000.0) * self.input_price_per_1m
                + (output_tokens / 1_000_000.0) * self.output_price_per_1m
            )
            return cost, PricingStatus.PRICED
        return None, PricingStatus.UNKNOWN

    def resolve_api_key(self, env: dict[str, str] | None = None) -> str | None:
        """Strictly isolated API key lookup.

        CRITICAL INVARIANT:
        - If `api_key_env` is explicitly set, ONLY read that env var; NEVER fall through to another provider's key.
        - NEVER forward OPENAI_API_KEY or ANTHROPIC_API_KEY to third-party/custom openai-compat endpoints.
        """
        environ = env if env is not None else dict(os.environ)
        if self.api_key_env:
            return environ.get(self.api_key_env) or None
        if self.provider == "anthropic" and not self.base_url:
            return environ.get("ANTHROPIC_API_KEY") or None
        if self.provider == "openai" and not self.base_url:
            return environ.get("OPENAI_API_KEY") or None
        if self.provider in ("openai-compat", "ollama"):
            if is_loopback_url(self.base_url):
                return environ.get("HARNESS_API_KEY") or "local-no-key-required"
            return environ.get("HARNESS_API_KEY") or None
        return None

    def context_hint(self) -> str:
        if self.context_provenance == ContextWindowProvenance.FALLBACK:
            return (
                f"{self.context_window:,} (fallback — configure "
                f"[model_overrides.\"{self.model_id}\"] context_window in config.toml)"
            )
        return f"{self.context_window:,} ({self.context_provenance.value})"


def format_cost_summary(
    priced_total_usd: float,
    *,
    has_priced: bool,
    has_free: bool,
    has_unknown: bool,
) -> str:
    """Honest cost formatting: never misleads with fake $0.00000 on unknown remote endpoints."""
    if has_priced and has_unknown:
        return f"${priced_total_usd:.5f} (+ unknown)"
    if has_priced:
        return f"${priced_total_usd:.5f}"
    if has_unknown:
        return "unknown"
    if has_free:
        return "free"
    return "unknown"


class ModelCatalog:
    """Dynamic model registry merging models.json files, provider env vars, and live endpoint queries."""

    def __init__(
        self,
        settings: HarnessSettings,
        *,
        env: dict[str, str] | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._settings = settings
        self._env = env if env is not None else dict(os.environ)
        self._http_client = http_client
        self.endpoints: list[EndpointConfig] = []
        self.models: dict[str, ModelSpec] = {}
        self.errors: list[EndpointError] = []

    def _load_endpoint_configs(self) -> list[EndpointConfig]:
        paths: list[Path] = [
            self._settings.harness_home / "models.json",
            self._settings.workspace_root / ".harness-lite" / "models.json",
        ]
        if self._settings.models_config:
            paths.append(self._settings.models_config)

        merged_by_name: dict[str, EndpointConfig] = {}
        for p in paths:
            if not p.exists():
                continue
            try:
                doc = json.loads(p.read_text(encoding="utf-8"))
            except Exception as exc:
                self.errors.append(
                    EndpointError(endpoint_name=p.name, base_url=str(p), error=f"Malformed JSON: {exc}")
                )
                continue
            raw_endpoints = doc.get("endpoints", doc) if isinstance(doc, dict) else doc
            if not isinstance(raw_endpoints, list):
                self.errors.append(
                    EndpointError(
                        endpoint_name=p.name, base_url=str(p), error="Expected 'endpoints' list"
                    )
                )
                continue
            for item in raw_endpoints:
                if not isinstance(item, dict) or "name" not in item or "base_url" not in item:
                    self.errors.append(
                        EndpointError(
                            endpoint_name=p.name,
                            base_url=str(p),
                            error="Endpoint entry missing required 'name' or 'base_url'",
                        )
                    )
                    continue
                expanded_url = expand_env_vars(str(item["base_url"]), self._env).rstrip("/")
                expanded_headers = {
                    str(k): expand_env_vars(str(v), self._env)
                    for k, v in (item.get("headers") or {}).items()
                }
                ep = EndpointConfig(
                    name=str(item["name"]),
                    provider=str(item.get("provider", "openai-compat")),
                    base_url=expanded_url,
                    api_key_env=item.get("api_key_env"),
                    headers=expanded_headers,
                    enabled=bool(item.get("enabled", True)),
                    models=[str(m) for m in (item.get("models") or [])],
                )
                merged_by_name[ep.name] = ep

        # Include ad-hoc base_url configured via CLI / HARNESS_BASE_URL
        if self._settings.base_url:
            ep_provider = self._settings.provider or "openai-compat"
            merged_by_name["cli-endpoint"] = EndpointConfig(
                name="cli-endpoint",
                provider=ep_provider,
                base_url=self._settings.base_url.rstrip("/"),
                api_key_env="HARNESS_API_KEY" if self._env.get("HARNESS_API_KEY") else None,
            )

        return [ep for ep in merged_by_name.values() if ep.enabled]

    def _build_spec(
        self,
        *,
        provider: str,
        model_id: str,
        endpoint_name: str = "default",
        base_url: str | None = None,
        api_key_env: str | None = None,
        headers: dict[str, str] | None = None,
        reported_context_window: int | None = None,
    ) -> ModelSpec:
        override: ModelOverride | None = (
            self._settings.model_overrides.get(model_id)
            or self._settings.model_overrides.get(f"{provider}:{model_id}")
        )
        known = KNOWN_CLOUD_MODELS.get(f"{provider}:{model_id}")

        # Context window precedence: configured > reported > known cloud > fallback
        if override and override.context_window:
            ctx_win = override.context_window
            ctx_prov = ContextWindowProvenance.CONFIGURED
        elif reported_context_window and reported_context_window > 0:
            ctx_win = reported_context_window
            ctx_prov = ContextWindowProvenance.REPORTED
        elif known:
            ctx_win = int(known["context_window"])
            ctx_prov = ContextWindowProvenance.REPORTED
        else:
            ctx_win = DEFAULT_FALLBACK_CONTEXT_WINDOW
            ctx_prov = ContextWindowProvenance.FALLBACK

        # Pricing honesty: override > known official cloud > confirmed loopback free > unknown
        in_price: float | None = None
        out_price: float | None = None
        if override and override.input_price_per_1m is not None and override.output_price_per_1m is not None:
            pricing = PricingStatus.PRICED
            in_price = override.input_price_per_1m
            out_price = override.output_price_per_1m
        elif known and not base_url:
            pricing = PricingStatus.PRICED
            in_price = float(known["input_price_per_1m"])
            out_price = float(known["output_price_per_1m"])
        elif is_loopback_url(base_url):
            pricing = PricingStatus.FREE
            in_price = 0.0
            out_price = 0.0
        else:
            pricing = PricingStatus.UNKNOWN

        return ModelSpec(
            provider=provider,
            model_id=model_id,
            endpoint_name=endpoint_name,
            base_url=base_url,
            api_key_env=api_key_env,
            headers=dict(headers or {}),
            context_window=ctx_win,
            context_provenance=ctx_prov,
            pricing_status=pricing,
            input_price_per_1m=in_price,
            output_price_per_1m=out_price,
        )

    async def discover(self) -> list[ModelSpec]:
        """Discover models from configured provider credentials and dynamic endpoints."""
        self.models.clear()
        self.errors.clear()
        self.endpoints = self._load_endpoint_configs()

        # Register official cloud defaults ONLY when their corresponding credentials exist
        if self._env.get("ANTHROPIC_API_KEY"):
            for key in KNOWN_CLOUD_MODELS:
                if key.startswith("anthropic:"):
                    mid = key.split(":", 1)[1]
                    spec = self._build_spec(provider="anthropic", model_id=mid, endpoint_name="anthropic")
                    self.models[spec.ref] = spec

        if self._env.get("OPENAI_API_KEY"):
            for key in KNOWN_CLOUD_MODELS:
                if key.startswith("openai:"):
                    mid = key.split(":", 1)[1]
                    spec = self._build_spec(provider="openai", model_id=mid, endpoint_name="openai")
                    self.models[spec.ref] = spec

        # Query dynamic endpoints from models.json / HARNESS_BASE_URL
        owns_client = self._http_client is None
        client = self._http_client or httpx.AsyncClient(timeout=5.0)
        try:
            for ep in self.endpoints:
                await self._discover_endpoint(client, ep)
        finally:
            if owns_client:
                await client.aclose()

        return list(self.models.values())

    async def _discover_endpoint(self, client: httpx.AsyncClient, ep: EndpointConfig) -> None:
        # Static seed models declared directly in models.json
        for mid in ep.models:
            spec = self._build_spec(
                provider=ep.provider,
                model_id=mid,
                endpoint_name=ep.name,
                base_url=ep.base_url,
                api_key_env=ep.api_key_env,
                headers=ep.headers,
            )
            self.models[spec.ref] = spec

        headers = dict(ep.headers)
        if ep.api_key_env:
            key = self._env.get(ep.api_key_env)
            if key and "Authorization" not in headers and "x-api-key" not in headers:
                headers["Authorization"] = f"Bearer {key}"

        # Ollama /api/tags + /api/ps + /api/show (handles both :11434 and :11434/v1)
        ollama_root = ep.base_url[:-3] if ep.base_url.endswith("/v1") else ep.base_url
        if ep.provider == "ollama" or ollama_root.endswith(":11434"):
            try:
                resp = await client.get(f"{ollama_root}/api/tags", headers=headers)
                resp.raise_for_status()
                data = resp.json()
                ps_ctx_map = await self._fetch_ollama_running_contexts(client, ollama_root, headers)
                for m in data.get("models", []):
                    mid = str(m.get("name") or m.get("model") or "").strip()
                    if not mid:
                        continue
                    reported_ctx = ps_ctx_map.get(mid) or await self._fetch_ollama_context_window(
                        client, ollama_root, mid, headers
                    )
                    spec = self._build_spec(
                        provider="openai-compat",
                        model_id=mid,
                        endpoint_name=ep.name,
                        base_url=f"{ollama_root}/v1",
                        api_key_env=ep.api_key_env,
                        headers=ep.headers,
                        reported_context_window=reported_ctx,
                    )
                    self.models[spec.ref] = spec
                return
            except Exception as exc:
                self.errors.append(EndpointError(endpoint_name=ep.name, base_url=ep.base_url, error=str(exc)))
                return

        # Standard OpenAI / Anthropic-compatible /v1/models
        models_url = f"{ep.base_url}/models" if ep.base_url.endswith("/v1") else f"{ep.base_url}/v1/models"
        try:
            resp = await client.get(models_url, headers=headers)
            resp.raise_for_status()
            payload = resp.json()
            entries = payload.get("data", []) if isinstance(payload, dict) else []
            for item in entries:
                if not isinstance(item, dict) or not item.get("id"):
                    continue
                mid = str(item["id"])
                reported_ctx = item.get("context_length") or item.get("context_window") or item.get("max_model_len")
                spec = self._build_spec(
                    provider=ep.provider,
                    model_id=mid,
                    endpoint_name=ep.name,
                    base_url=ep.base_url,
                    api_key_env=ep.api_key_env,
                    headers=ep.headers,
                    reported_context_window=int(reported_ctx) if reported_ctx else None,
                )
                self.models[spec.ref] = spec
        except Exception as exc:
            self.errors.append(EndpointError(endpoint_name=ep.name, base_url=ep.base_url, error=str(exc)))

    async def _fetch_ollama_running_contexts(
        self, client: httpx.AsyncClient, base_url: str, headers: dict[str, str]
    ) -> dict[str, int]:
        """Query Ollama /api/ps to get the real loaded runtime context_length (e.g. 4096)."""
        result: dict[str, int] = {}
        try:
            resp = await client.get(f"{base_url}/api/ps", headers=headers)
            if resp.status_code != 200:
                return result
            data = resp.json()
            for item in data.get("models") or []:
                if not isinstance(item, dict):
                    continue
                ctx = item.get("context_length")
                if isinstance(ctx, int) and ctx > 0:
                    for key in ("name", "model"):
                        val = item.get(key)
                        if isinstance(val, str) and val.strip():
                            result[val.strip()] = ctx
        except Exception:
            return result
        return result

    async def _fetch_ollama_context_window(
        self, client: httpx.AsyncClient, base_url: str, model_id: str, headers: dict[str, str]
    ) -> int | None:
        try:
            resp = await client.post(f"{base_url}/api/show", json={"name": model_id}, headers=headers)
            if resp.status_code != 200:
                return None
            info = resp.json()
            # Prefer explicit num_ctx in Modelfile parameters if present
            params_text = str(info.get("parameters") or "")
            m = re.search(r"(?m)^\s*num_ctx\s+(\d+)\s*$", params_text)
            if m:
                val = int(m.group(1))
                if val > 0:
                    return val
            model_info = info.get("model_info") or {}
            for k, v in model_info.items():
                if k.endswith(".context_length") and isinstance(v, int) and v > 0:
                    return v
        except Exception:
            return None
        return None

    def resolve_initial_model(self) -> ModelSpec:
        """Fail-fast model selection guaranteeing zero silent mismatches or broken startups."""
        req_provider = self._settings.provider
        req_model = self._settings.model

        # Handle explicit provider:model notation
        if req_model and ":" in req_model and not req_provider:
            maybe_p, maybe_m = req_model.split(":", 1)
            if maybe_p in ("anthropic", "openai", "openai-compat", "ollama", "mock"):
                req_provider, req_model = maybe_p, maybe_m

        if req_provider == "mock":
            return self._build_spec(
                provider="mock",
                model_id=req_model or "mock-1",
                endpoint_name="mock",
                base_url="http://localhost",
            )

        # No silent model mismatch for openai-compat!
        if req_provider == "openai-compat":
            compat_models = [m for m in self.models.values() if m.provider == "openai-compat"]
            if req_model:
                for m in compat_models:
                    if m.model_id == req_model:
                        return m
                if self._settings.base_url:
                    return self._build_spec(
                        provider="openai-compat",
                        model_id=req_model,
                        endpoint_name="cli-endpoint",
                        base_url=self._settings.base_url.rstrip("/"),
                    )
                raise ConfigurationError(
                    f"Model {req_model!r} not found among discovered openai-compat endpoints "
                    "and no --base-url / HARNESS_BASE_URL was supplied."
                )
            if compat_models:
                return compat_models[0]
            raise ConfigurationError(
                "No models discovered for --provider openai-compat. "
                "Start your local server or define an endpoint in .harness-lite/models.json "
                "(harness-lite will never silently send a cloud default model to a local server)."
            )

        # Match explicit model request across catalog
        if req_model:
            if req_provider:
                exact = self.models.get(f"{req_provider}:{req_model}")
                if exact:
                    return exact
            for m in self.models.values():
                if m.model_id == req_model and (not req_provider or m.provider == req_provider):
                    return m
            # If user explicitly set provider + model and has credentials for it, construct spec
            if req_provider == "anthropic" and self._env.get("ANTHROPIC_API_KEY"):
                return self._build_spec(provider="anthropic", model_id=req_model, endpoint_name="anthropic")
            if req_provider == "openai" and self._env.get("OPENAI_API_KEY"):
                return self._build_spec(provider="openai", model_id=req_model, endpoint_name="openai")
            raise ConfigurationError(
                f"Requested model {req_model!r} (provider={req_provider or 'any'}) is unavailable. "
                "Verify API credentials or add an endpoint to .harness-lite/models.json."
            )

        # Filter by provider if specified
        if req_provider:
            candidates = [m for m in self.models.values() if m.provider == req_provider]
            if candidates:
                return candidates[0]
            raise ConfigurationError(
                f"Provider {req_provider!r} has no configured credentials or discovered models."
            )

        # Pick first healthy discovered model, or FAIL FAST clearly!
        if self.models:
            return next(iter(self.models.values()))

        raise ConfigurationError(
            "No registered models and no valid provider credentials found.\n"
            "Configure one of:\n"
            "  1. Set ANTHROPIC_API_KEY or OPENAI_API_KEY in your environment\n"
            "  2. Create ~/.harness-lite/models.json or .harness-lite/models.json\n"
            "  3. Target a local server via --provider openai-compat --base-url http://localhost:11434/v1"
        )
