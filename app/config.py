from __future__ import annotations

import os
import ssl
from dataclasses import dataclass, field
from io import StringIO
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import yaml
from dotenv import dotenv_values

PROJECT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Settings:
    root: Path
    values: dict[str, str | None] = field(repr=False)

    @classmethod
    def load(cls, root: Path = PROJECT) -> Settings:
        root = root.resolve()
        env_file = root / ".env"
        try:
            content = env_file.read_text(encoding="utf-8")
        except FileNotFoundError:
            return cls(root, dict(os.environ))
        values = dotenv_values(stream=StringIO(content))
        if "${" in content:
            # Telegram credentials entered in the Web settings are opaque, including proxy userinfo.
            literal = dotenv_values(stream=StringIO(content), interpolate=False)
            for key in ("TG_API_HASH", "TG_PROXY_URL"):
                if key in literal:
                    values[key] = literal[key]
        return cls(root, {**values, **os.environ})

    def get(self, name: str, default: str = "") -> str:
        value = self.values.get(name)
        return default if value is None else value

    def flag(self, name: str, default: bool = False) -> bool:
        raw = self.get(name).strip()
        return default if not raw else raw.lower() in {"true", "1", "yes"}

    def integer(self, name: str, default: int) -> int:
        raw = self.get(name).strip()
        return int(raw) if raw else default

    def llm_concurrency(self, name: str, override: int | None = None) -> int:
        try:
            workers = self.integer(name, 4) if override is None else override
        except ValueError:
            workers = 4
        return max(1, min(10, workers))

    def llm_reasoning_effort(self, thinking: bool | None = None) -> str:
        if thinking is None:
            thinking = self.flag("LLM_THINKING_ENABLED", True)
        if not thinking:
            return "low"
        effort = self.get("LLM_REASONING_EFFORT", "high").strip().lower()
        return effort if effort in {"low", "high", "max"} else "high"

    def llm_timeout(self, name: str, default: int) -> int:
        try:
            seconds = self.integer(name, default)
        except ValueError:
            seconds = default
        return max(15, min(600, seconds))

    def csv(self, name: str, default: str = "") -> tuple[str, ...]:
        return tuple(entry.strip() for entry in self.get(name, default).split(",") if entry.strip())

    def path(self, name: str, default: str) -> Path:
        raw = self.get(name).strip() or default
        return self.root / Path(raw).expanduser()

    @property
    def data(self) -> Path:
        return self.path("INFO_RADAR_DATA_DIR", "data")

    @property
    def memory(self) -> Path:
        return self.path("MEMORY_DIR", str(self.data / "memory"))

    def yaml(self, name: str) -> dict:
        file = self.root / "config" / name
        if file.is_file():
            return yaml.safe_load(file.read_text(encoding="utf-8")) or {}
        return {}

    def http_proxy(self, scheme: str, host: str) -> str | None:
        excluded = self.csv("NO_PROXY", "localhost,127.0.0.1,::1,.ts.net")
        if host in {"localhost", "127.0.0.1", "::1"} or host in excluded or any(
            host.endswith(rule) for rule in excluded if rule.startswith(".")
        ):
            return None
        return self.get("HTTPS_PROXY" if scheme == "https" else "HTTP_PROXY") or None

    def outbound_ssl_context(self, host: str) -> ssl.SSLContext | None:
        if host not in self.csv("OUTBOUND_CA_HOSTS", ""):
            return None
        ca_raw = self.get("OUTBOUND_CA_FILE").strip()
        if not ca_raw:
            return None
        extra_ca = self.path("OUTBOUND_CA_FILE", ca_raw)
        if not extra_ca.is_file():
            return None
        context = ssl.create_default_context()
        context.load_verify_locations(cafile=extra_ca)
        return context

    def http(self, url: str, timeout: float = 20) -> httpx.Client:
        target = urlsplit(url)
        host = target.hostname or ""
        context = self.outbound_ssl_context(host) if target.scheme == "https" else None
        return httpx.Client(timeout=timeout, trust_env=False, proxy=self.http_proxy(target.scheme, host),
                            verify=context or True)
