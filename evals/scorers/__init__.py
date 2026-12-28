"""Deterministic offline semantic gate scorers and CLI runner for InfoRadar2."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class GateResult:
    """Structured outcome of a single semantic evaluation gate."""

    gate_id: str
    passed: bool
    metrics: dict[str, float | int | bool | str]
    failures: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, object]:
        return {
            "gate_id": self.gate_id,
            "passed": self.passed,
            "metrics": dict(self.metrics),
            "failures": list(self.failures),
        }


__all__ = ["GateResult"]
