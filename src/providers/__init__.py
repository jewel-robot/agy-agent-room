"""Registry and auto-discovery for local Coding Agent CLI providers."""
from __future__ import annotations

import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .base import AgentAdapter, AgentMeta, StreamParser, UnifiedEvent, build_child_env
from .claude import ClaudeAdapter
from .codex import CodexAdapter
from .opencode import OpenCodeAdapter
from .pi import PiAdapter

__all__ = [
    "AgentAdapter",
    "AgentMeta",
    "AgentRegistry",
    "ClaudeAdapter",
    "CodexAdapter",
    "OpenCodeAdapter",
    "PiAdapter",
    "StreamParser",
    "UnifiedEvent",
    "build_child_env",
    "default_adapters",
]


def default_adapters() -> List[AgentAdapter]:
    """Return built-in Coding Agent adapters in default priority order."""
    return [
        CodexAdapter(),
        ClaudeAdapter(),
        OpenCodeAdapter(),
        PiAdapter(),
    ]


class AgentRegistry:
    """Declarative provider registry supporting canonical IDs, aliases, path overrides, and probing."""

    def __init__(
        self,
        adapters: Optional[Sequence[AgentAdapter]] = None,
        *,
        path_overrides: Optional[Dict[str, Optional[str]]] = None,
        default_agent: Optional[str] = None,
    ) -> None:
        self._adapters: Dict[str, AgentAdapter] = {}
        self._alias_map: Dict[str, str] = {}
        for adapter in (adapters if adapters is not None else default_adapters()):
            cid = adapter.meta.id.lower()
            self._adapters[cid] = adapter
            self._alias_map[cid] = cid
            for alias in adapter.meta.aliases:
                self._alias_map[alias.lower()] = cid

        self._path_overrides: Dict[str, str] = {}
        if path_overrides:
            for raw_key, raw_path in path_overrides.items():
                if not raw_path:
                    continue
                canonical = self.normalize_id(raw_key)
                self._path_overrides[canonical] = raw_path

        self._explicit_default: Optional[str] = None
        if default_agent:
            self._explicit_default = self.normalize_id(default_agent)

    def supported_ids(self) -> Tuple[str, ...]:
        return tuple(self._adapters.keys())

    def list_metas(self) -> List[AgentMeta]:
        return [adapter.meta for adapter in self._adapters.values()]

    def normalize_id(self, raw: str) -> str:
        if not isinstance(raw, str) or not raw.strip():
            raise ValueError("agent must be a non-empty string.")
        key = raw.strip().lower()
        canonical = self._alias_map.get(key)
        if canonical is None:
            choices = ", ".join(self._adapters.keys())
            raise ValueError(f"Unsupported agent `{raw}`. Supported agents: {choices}.")
        return canonical

    def get(self, agent_id: str) -> AgentAdapter:
        canonical = self.normalize_id(agent_id)
        return self._adapters[canonical]

    def set_path_override(self, agent_id: str, binary_path: Optional[str]) -> None:
        canonical = self.normalize_id(agent_id)
        if binary_path:
            self._path_overrides[canonical] = binary_path
        else:
            self._path_overrides.pop(canonical, None)

    def get_path_override(self, agent_id: str) -> Optional[str]:
        canonical = self.normalize_id(agent_id)
        return self._path_overrides.get(canonical)

    def find_binary(self, agent_id: str) -> str:
        adapter = self.get(agent_id)
        return adapter.find_binary(self._path_overrides.get(adapter.meta.id))

    def _is_available(self, agent_id: str) -> Optional[str]:
        try:
            return self.find_binary(agent_id)
        except ValueError:
            return None

    def default_agent_id(self) -> str:
        """Resolve default agent: explicit -> AGENT_ROOM_DEFAULT_AGENT -> first installed -> codex."""
        if self._explicit_default and self._explicit_default in self._adapters:
            return self._explicit_default
        env_raw = (os.environ.get("AGENT_ROOM_DEFAULT_AGENT") or "").strip()
        if env_raw:
            try:
                return self.normalize_id(env_raw)
            except ValueError:
                pass
        for cid in self._adapters:
            if self._is_available(cid) is not None:
                return cid
        return next(iter(self._adapters.keys()))

    def resolve(self, agent_id: Optional[str] = None, *, room_default: Optional[str] = None) -> AgentAdapter:
        """Resolve an adapter following explicit -> room_default -> env/auto precedence."""
        if agent_id is not None:
            return self.get(agent_id)
        if room_default:
            try:
                return self.get(room_default)
            except ValueError:
                pass
        return self._adapters[self.default_agent_id()]

    def probe_all(self, *, include_version: bool = True) -> List[Dict[str, Any]]:
        """Probe availability, binary path, and version for all registered Coding Agents."""
        default_id = self.default_agent_id()
        results: List[Dict[str, Any]] = []
        for cid, adapter in self._adapters.items():
            binary_path = self._is_available(cid)
            available = binary_path is not None
            version = ""
            if available and include_version and binary_path:
                version = adapter.probe_version(binary_path)
            entry = adapter.meta.to_dict()
            entry.update(
                {
                    "available": available,
                    "binary_path": binary_path,
                    "version": version or None,
                    "default": cid == default_id,
                }
            )
            results.append(entry)
        return results
