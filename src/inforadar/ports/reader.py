"""Cognitive stage ports (strictly separating blind read from intent matching)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol

from inforadar.contracts.artifact import Segment
from inforadar.contracts.coverage import CoverageSnapshot
from inforadar.contracts.evidence import Counterclaim, DisputeEntry
from inforadar.contracts.intent import IntentMatch, IntentRecord, WatchSpec
from inforadar.contracts.issue import Card, CardTier
from inforadar.contracts.observation import Observation
from inforadar.contracts.topic import Topic


class BlindReaderPort(Protocol):
    """Stage-1 preference-blind reader. Must NEVER accept user intent/watch params."""

    def read(
        self,
        segments: Sequence[Segment],
        glossary: Mapping[str, str],
    ) -> Sequence[Observation]: ...


class IntentMatcherPort(Protocol):
    """Stage-2 lightweight matching against active user intents and watches."""

    def match(
        self,
        observation: Observation,
        intents: Sequence[IntentRecord],
        watches: Sequence[WatchSpec],
    ) -> Sequence[IntentMatch]: ...


class TopicDiscoveryPort(Protocol):
    """Stage-3 open-world topic assignment and 5-tuple discovery."""

    def discover(
        self,
        observations: Sequence[Observation],
        existing_topics: Sequence[Topic],
    ) -> Sequence[Topic]: ...


class CardSynthesizerPort(Protocol):
    """Stage-6 cross-community card synthesis, compression, and Q&A."""

    def synthesize(
        self,
        topic: Topic,
        observations: Sequence[Observation],
        disputes: Sequence[DisputeEntry],
        required_counterclaims: Sequence[Counterclaim],
        coverage: CoverageSnapshot,
        target_tier: CardTier,
        target_chars: int,
    ) -> Card: ...

    def compress(self, card: Card, target_chars: int) -> Card: ...

    def answer_question(
        self,
        question: str,
        evidence_cards: Sequence[Card],
        evidence_observations: Sequence[Observation],
    ) -> str: ...
