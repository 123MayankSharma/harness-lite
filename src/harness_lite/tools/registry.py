"""Typed ToolRegistry with a single Pydantic validation & local-LLM coercion middleware."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, get_args, get_origin

from pydantic import BaseModel, ValidationError

from harness_lite.domain.errors import ToolValidationError
from harness_lite.domain.models import PermissionScope
from harness_lite.runtime.providers.base import ToolSchema


def coerce_local_llm_arguments(
    args_model: type[BaseModel], raw_args: dict[str, Any]
) -> dict[str, Any]:
    """Coerce common local-LLM JSON quirks once at the dispatch boundary.

    Handles:
    - Boolean strings: "True"/"False"/"true"/"false" -> bool
    - JSON-stringified lists/dicts: '["15", "16"]' -> ["15", "16"]
    """
    coerced = dict(raw_args)
    for field_name, field_info in args_model.model_fields.items():
        if field_name not in coerced:
            continue
        val = coerced[field_name]
        ann = field_info.annotation
        origin = get_origin(ann)
        union_args = get_args(ann)

        expects_bool = ann is bool or (bool in union_args)
        expects_list_or_dict = (
            origin in (list, dict)
            or ann in (list, dict)
            or any(get_origin(a) in (list, dict) or a in (list, dict) for a in union_args)
        )

        if expects_bool and isinstance(val, str):
            low = val.strip().lower()
            if low == "true":
                coerced[field_name] = True
            elif low == "false":
                coerced[field_name] = False
        elif expects_list_or_dict and isinstance(val, str):
            stripped = val.strip()
            if (stripped.startswith("[") and stripped.endswith("]")) or (
                stripped.startswith("{") and stripped.endswith("}")
            ):
                try:
                    coerced[field_name] = json.loads(stripped)
                except json.JSONDecodeError:
                    pass
    return coerced


@dataclass
class ToolDefinition:
    name: str
    description: str
    args_model: type[BaseModel]
    handler: Callable[..., Awaitable[Any]]
    is_read_only: bool = False
    is_mutating: bool = False
    is_idempotent: bool = False


def compact_json_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Strip redundant Pydantic boilerplate (`title`, nullable `anyOf`, null defaults) to save tokens."""
    out: dict[str, Any] = {}
    for k, v in schema.items():
        if k == "title":
            continue
        if k == "default" and v is None:
            continue
        if k == "anyOf" and isinstance(v, list):
            non_null = [item for item in v if not (isinstance(item, dict) and item.get("type") == "null")]
            if len(non_null) == 1 and isinstance(non_null[0], dict):
                out.update(compact_json_schema(non_null[0]))
                continue
            out[k] = [compact_json_schema(i) if isinstance(i, dict) else i for i in v]
            continue
        if k == "properties" and isinstance(v, dict):
            out[k] = {
                pname: compact_json_schema(pval) if isinstance(pval, dict) else pval
                for pname, pval in v.items()
            }
            continue
        if isinstance(v, dict):
            out[k] = compact_json_schema(v)
        elif isinstance(v, list):
            out[k] = [compact_json_schema(i) if isinstance(i, dict) else i for i in v]
        else:
            out[k] = v
    return out


class ToolRegistry:
    """Single validation boundary for all built-in and MCP tools."""

    def __init__(self) -> None:
        self._tools: dict[str, ToolDefinition] = {}

    def register(self, tool_def: ToolDefinition) -> None:
        self._tools[tool_def.name] = tool_def

    def get(self, name: str) -> ToolDefinition | None:
        return self._tools.get(name)

    def names(self) -> list[str]:
        return sorted(self._tools.keys())

    def validate_args(self, name: str, raw_args: dict[str, Any]) -> BaseModel:
        tool_def = self._tools.get(name)
        if tool_def is None:
            raise ToolValidationError(f"Unknown tool: {name!r}")
        coerced = coerce_local_llm_arguments(tool_def.args_model, raw_args)
        try:
            return tool_def.args_model.model_validate(coerced)
        except ValidationError as exc:
            raise ToolValidationError(f"Invalid arguments for tool {name!r}: {exc}") from exc

    def list_schemas(self, scope: PermissionScope | None = None) -> list[ToolSchema]:
        import fnmatch

        schemas: list[ToolSchema] = []
        for name, td in sorted(self._tools.items()):
            if scope is not None:
                if any(fnmatch.fnmatch(name, pat) for pat in scope.denied_tools):
                    continue
                if scope.allowed_tools is not None and not any(
                    fnmatch.fnmatch(name, pat) for pat in scope.allowed_tools
                ):
                    continue
            schemas.append(
                ToolSchema(
                    name=td.name,
                    description=td.description,
                    input_schema=compact_json_schema(td.args_model.model_json_schema()),
                )
            )
        return schemas
