from __future__ import annotations

import base64
import json
import logging
from urllib.parse import urlsplit

import requests
from py_vapid import Vapid, VapidException
from pywebpush import WebPushException, webpush

from ..config import Settings
from ..db import Database

log = logging.getLogger(__name__)


def validate_subscription(data: dict) -> dict:
    endpoint = data["endpoint"]
    target = urlsplit(endpoint)
    host = target.hostname or ""
    allowed = (host.endswith(".push.apple.com")
               or host in {"fcm.googleapis.com", "updates.push.services.mozilla.com"})
    if (not allowed or target.scheme != "https" or target.username is not None
            or target.password is not None or target.port not in (443, None)
            or not target.path or len(endpoint) > 4000):
        raise ValueError("Unsupported Web Push endpoint")
    keys = data["keys"]
    for key, length in (("p256dh", 65), ("auth", 16)):
        value = keys[key]
        if len(value) > 128:
            raise ValueError("Unsupported Web Push key")
        raw = base64.b64decode(value + "=" * (-len(value) % 4), altchars=b"-_", validate=True)
        if len(raw) != length:
            raise ValueError("Invalid Web Push key")
    return {"endpoint": endpoint, "keys": {name: keys[name] for name in ("p256dh", "auth")}}


class _NoRedirectSession(requests.Session):
    def request(self, method, url, **kwargs):
        kwargs["allow_redirects"] = False
        return super().request(method, url, **kwargs)


def notify(settings: Settings, db: Database, title: str, body: str, actor: str | None = None) -> int:
    key = settings.get("VAPID_PRIVATE_KEY").strip()
    if not key:
        return 0
    try:
        vapid = Vapid.from_string(key)
    except (ValueError, TypeError, VapidException) as error:
        log.warning("Invalid VAPID_PRIVATE_KEY (%s)", type(error).__name__)
        return 0
    subject = settings.get("VAPID_SUBJECT").strip() or settings.get("PUBLIC_BASE_URL").strip()
    if not subject.startswith(("mailto:", "https://")):
        log.warning("Invalid VAPID subject configuration")
        return 0
    subscription_query = "SELECT endpoint, subscription FROM push_subscriptions"
    rows = db.rows(subscription_query + " WHERE actor=?" if actor else subscription_query,
                   (actor,) if actor else ())
    total = 0
    for row in rows:
        try:
            sub = validate_subscription(json.loads(row["subscription"]))
            with _NoRedirectSession() as session:
                session.trust_env = False
                response = webpush(
                    subscription_info=sub,
                    data=json.dumps({"title": title, "body": body, "url": "/"}, ensure_ascii=False),
                    vapid_private_key=vapid,
                    vapid_claims={"sub": subject},
                    ttl=3600, timeout=12, requests_session=session,
                )
            if 200 <= response.status_code < 300:
                total += 1
            else:
                log.warning("Web Push returned HTTP %s", response.status_code)
        except WebPushException as error:
            status = error.response.status_code if error.response is not None else None
            if status in {404, 410}:
                db.execute("DELETE FROM push_subscriptions WHERE endpoint=?", (row["endpoint"],))
            else:
                log.warning("Web Push failed (status=%s)", status)
        except (ValueError, KeyError, TypeError, VapidException, requests.RequestException) as error:
            log.warning("Web Push delivery skipped (%s)", type(error).__name__)
            continue
    return total
