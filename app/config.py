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
        return max(1, min(8, workers))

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

    def http(self, url: str, timeout: float = 20) -> httpx.Client:
        target = urlsplit(url)
        host = target.hostname or ""
        excluded = self.csv("NO_PROXY", "localhost,127.0.0.1,::1,.ts.net")
        proxy = None
        if host not in {"localhost", "127.0.0.1", "::1"} and host not in excluded and not any(
            host.endswith(rule) for rule in excluded if rule.startswith(".")
        ):
            proxy = self.get("HTTPS_PROXY" if target.scheme == "https" else "HTTP_PROXY")
        trust: bool | ssl.SSLContext = True
        extra_hosts = self.csv("OUTBOUND_CA_HOSTS", "")
        ca_raw = self.get("OUTBOUND_CA_FILE").strip()
        extra_ca = self.path("OUTBOUND_CA_FILE", ca_raw) if ca_raw else None
        if target.scheme == "https" and host in extra_hosts and extra_ca and extra_ca.is_file():
            trust = ssl.create_default_context()
            trust.load_verify_locations(cafile=extra_ca)
        return httpx.Client(timeout=timeout, trust_env=False, proxy=proxy or None, verify=trust)
