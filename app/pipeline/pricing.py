from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

if TYPE_CHECKING:
    from ..config import Settings

BEIJING_ZONE = ZoneInfo("Asia/Shanghai")


def is_deepseek_peak(moment: datetime | None = None) -> bool:
    if moment is None:
        moment = datetime.now(BEIJING_ZONE)
    elif moment.utcoffset() is None:
        moment = moment.replace(tzinfo=BEIJING_ZONE)
    else:
        moment = moment.astimezone(BEIJING_ZONE)
    return moment.weekday() < 5 and (9 <= moment.hour < 12 or 14 <= moment.hour < 18)


def allow_scheduled_llm(settings: Settings, moment: datetime | None = None, *, allow_peak: bool = False) -> bool:
    return (allow_peak or not settings.flag("LLM_OFFPEAK_ONLY_SCHEDULED", True)
            or not is_deepseek_peak(moment))
