from __future__ import annotations

import io
import json
import re
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from PIL import Image

from app import media_cache, security
from app.collectors import email_imap
from app.jobs import digest
from app.main import create_app
from app.memory.retriever import MemoryRetriever
from app.memory.markdown_store import MarkdownStore
from app.pipeline.analyze import Analyzer, REPORT_SYSTEM
from app.pipeline.consolidate import consolidate_events
from app.pipeline import ingest as ingest_module, ocr
from app.pipeline.email_triage import (
    EMAIL_CLASSIFY_SYSTEM,
    EMAIL_EVAL_A_SYSTEM,
    EMAIL_EVAL_B_SYSTEM,
    EMAIL_EVAL_C_SYSTEM,
    hydrate_email_remote_images,
)
from app.pipeline.sanitize import llm_content
from app.schemas import CollectedItem


@pytest.fixture
def moment():
    return datetime.now(timezone.utc).replace(microsecond=0)


def _configure(settings, **values):
    return replace(settings, values={**settings.values, **values})


def _ingest_emails(db, *items: tuple[str, datetime, str, str, dict]):
    rows = [
        (
            CollectedItem(
                source="email",
                channel_id="qq_main/INBOX",
                channel_name="qq_main",
                message_id=msg_id,
                author=author,
                timestamp=ts,
                content=content,
                extra=extra,
            ),
            "",
        )
        for msg_id, ts, author, content, extra in items
    ]
    return db.ingest(rows)


def _install_magpie(monkeypatch, respond):
    def send(_analyzer, request):
        system, user = request["messages"]
        if system["content"] == REPORT_SYSTEM:
            result = {"highlights": [], "by_source": []}
        else:
            result = respond(system["content"], json.loads(user["content"]), request["reasoning_effort"])
        content = result if isinstance(result, str) else json.dumps(result, ensure_ascii=False)
        return {"finish_reason": "stop", "message": {"content": content}}

    monkeypatch.setattr(digest.Analyzer, "_send", send)
    monkeypatch.setattr(digest, "notify", lambda *_: None)


def _reviewed(db):
    return {
        row["message_id"]: row["disposition"]
        for row in db.rows(
            "SELECT r.message_id,ri.disposition FROM reviewed_items ri JOIN raw_items r ON r.memory_id=ri.item_id"
        )
    }


def _latest_report(db):
    return json.loads(db.rows("SELECT content FROM reports ORDER BY rowid DESC LIMIT 1")[0]["content"])


def _png(size=(80, 200)):
    output = io.BytesIO()
    Image.new("RGB", size, "white").save(output, "PNG")
    return output.getvalue()


def test_email_imap_embedded_images_and_remote_metadata(settings, db, monkeypatch):
    class Mailbox:
        def __init__(self, *_args, **_kwargs):
            self.folder = self

        def login(self, *_args, **_kwargs):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def set(self, _folder, readonly):
            assert readonly

        def status(self, *_args):
            return {"UIDVALIDITY": 1}

        def fetch(self, *_args, **_kwargs):
            yield SimpleNamespace(
                uid="1", subject="Receipt", from_="bank@example.com", text="", date=datetime.now(timezone.utc),
                html='<img src="http://bank.example/receipt.png" alt="receipt">'
                     '<img src="http://bank.example/track.gif" width="1" height="1">',
                attachments=[
                    SimpleNamespace(filename="broken.png", content_type="image/png", payload=b"bad"),
                    SimpleNamespace(filename="receipt.png", content_type="image/png", payload=_png()),
                    SimpleNamespace(filename="receipt2.png", content_type="image/png", payload=_png((90, 200))),
                ],
            )

    monkeypatch.setattr(ocr, "apple_vision", lambda _: [("Receipt amount 42", 0.99)])
    monkeypatch.setattr(media_cache, "_request_image", lambda *_: pytest.fail("Unexpected network request"))
    monkeypatch.setattr(ingest_module, "MAX_INLINE_CHARS", 4 * ((len(_png()) + 2) // 3) + 10)
    cfg = _configure(settings, IMAP_PASSWORD="secret")
    spec = {"id": "bank", "host": "imap.example.test", "password_env": "IMAP_PASSWORD", "username": "me@example.test"}
    assert email_imap.collect_account(cfg, db, spec, {}, connect=Mailbox, allow_vision=False) == 1
    row = db.rows("SELECT * FROM raw_items WHERE source='email'")[0]
    assert row["content"] == "Receipt\n"
    assert row["ocr_text"] == "Receipt amount 42"
    assert len(json.loads(row["media_json"])) == 2
    assert json.loads(row["extra_json"])["remote_images"] == [
        {"url": "http://bank.example/receipt.png", "alt": "receipt"}
    ]


def test_email_image_ref_accepts_exact_15_mb_limit():
    image = email_imap._image_ref("image/jpeg", bytes(security.MAX_IMAGE_BYTES))
    assert image is not None
    assert len(image.ref) == security.MAX_INLINE_CHARS + len("data:image/jpeg;base64,")
    assert email_imap._image_ref("image/png", bytes(security.MAX_IMAGE_BYTES + 1)) is None


def test_public_image_download_http_redirects_and_ssrf(monkeypatch):
    resolved = []
    requested = []

    def resolve(host):
        resolved.append(host)
        if host == "private.example":
            raise security.MediaRejected("Image host resolves outside public unicast space")
        return ("8.8.8.8",)

    def request(scheme, host, addresses, path):
        requested.append((scheme, host, path))
        assert addresses == ("8.8.8.8",)
        return {
            "bank.example": "https://airline.example/next",
            "airline.example": "https://newsletter.example/next",
            "newsletter.example": "https://last.example/image.png",
            "last.example": b"image bytes",
            "redirect.example": "http://private.example/image.png",
        }[host]

    monkeypatch.setattr(media_cache.security, "public_addresses", resolve)
    monkeypatch.setattr(media_cache, "_request_image", request)
    assert media_cache.download_public_image("http://bank.example/start") == b"image bytes"
    assert resolved == ["bank.example", "airline.example", "newsletter.example", "last.example"]
    assert requested[0] == ("http", "bank.example", "/start")
    with pytest.raises(security.MediaRejected):
        media_cache.download_public_image("https://redirect.example/start")
    assert resolved[-1] == "private.example"
    assert all(host != "private.example" for _, host, _ in requested)
    monkeypatch.setattr(media_cache, "_request_image", lambda *_args, **_kwargs: "/again")
    with pytest.raises(security.MediaRejected, match="redirect limit"):
        media_cache.download_public_image("https://bank.example/start")
    monkeypatch.setattr(media_cache, "_request_image", request)
    monkeypatch.setattr(media_cache, "MAX_IMAGE_BYTES", 3)
    with pytest.raises(security.MediaRejected, match="15 MB"):
        media_cache.download_public_image("https://last.example/image.png")


def test_public_image_http_nondefault_port_and_no_content_length(monkeypatch):
    requests = []

    class Response:
        status = 200

        def getheader(self, _name):
            return None

        def read(self, limit):
            assert limit == media_cache.MAX_IMAGE_BYTES + 1
            return b"image bytes"

    class Connection:
        def __init__(self, host, address, *, port):
            assert (host, address, port) == ("bank.example", "8.8.8.8", 8080)

        def request(self, method, path, headers):
            requests.append((method, path, headers))

        def getresponse(self):
            return Response()

        def close(self):
            pass

    monkeypatch.setattr(media_cache.security, "public_addresses", lambda _: ("8.8.8.8",))
    monkeypatch.setattr(media_cache.security, "_PinnedHTTP", Connection)
    assert media_cache.download_public_image("http://bank.example:8080/receipt") == b"image bytes"
    assert requests[0][:2] == ("GET", "/receipt")


def test_email_remote_hydration_skips_existing_media_and_long_bodies(settings, db, monkeypatch, moment):
    _ingest_emails(
        db,
        ("existing", moment, "", "Existing\n", {"email_subject": "Existing", "remote_images": [{"url": "https://a.test/a"}]}),
        ("long", moment, "", "Long\n" + "x" * 120, {"email_subject": "Long", "remote_images": [{"url": "https://b.test/b"}]}),
    )
    db.execute("UPDATE raw_items SET media_json=? WHERE message_id='existing'", (json.dumps([{"media_id": "known"}]),))
    rows = db.rows("SELECT * FROM raw_items WHERE source='email'")
    monkeypatch.setattr(media_cache, "download_public_image", lambda *_: pytest.fail("Ineligible image downloaded"))
    hydrate_email_remote_images(settings, db, rows)


def test_email_triage_hydrates_only_a_b_and_rescued_before_evaluation(settings, db, monkeypatch, moment):
    cfg = _configure(settings, MAGPIE_API_KEY="test-key", MAGPIE_BASE_URL="https://magpie.example.test",
                     CONSOLIDATE_ENABLED="false", LLM_ANALYZE_CONCURRENCY="1")
    remote = {
        "Bank statement": ["https://bank.example/broken", "https://bank.example/tiny", "https://bank.example/bill"],
        "Weekly news": ["https://news.example/edition"],
        "Account notice": ["https://account.example/notice"],
        "Sale": ["https://spam.example/tracker"],
    }
    _ingest_emails(db, *(
        (subject, moment - timedelta(minutes=4-index), "sender@example.test", subject + "\n",
         {"email_subject": subject, "remote_images": [{"url": url, "alt": ""} for url in urls]})
        for index, (subject, urls) in enumerate(remote.items())
    ))
    calls = []
    stages = []
    payloads = []

    def download(url):
        assert stages == ["classify", "review"]
        calls.append(url)
        if url.endswith("broken"):
            raise OSError("image unavailable")
        return _png((1, 1)) if url.endswith("tiny") else _png()

    monkeypatch.setattr(media_cache, "download_public_image", download)
    monkeypatch.setattr(ocr, "apple_vision", lambda _: [("Payment due December first", 0.99)])

    def respond(system, payload, _thinking):
        if system in (EMAIL_CLASSIFY_SYSTEM, EMAIL_EVAL_C_SYSTEM):
            blocks = payload["emails"].split("\n\n")
            refs = {re.search(r"^主题：(.+)$", block, re.M)[1]: re.match(r"^\[(M\d+)\]", block)[1]
                    for block in blocks}
            if system == EMAIL_CLASSIFY_SYSTEM:
                stages.append("classify")
                categories = {"Bank statement": "A", "Weekly news": "B", "Account notice": "C", "Sale": "C"}
                return {"items": [{"id": ref, "category": categories[subject]} for subject, ref in refs.items()]}
            stages.append("review")
            return {"rescued": [{"id": refs["Account notice"], "rescue_as": "A"}],
                    "archived_ids": [refs["Sale"]]}
        if system in (EMAIL_EVAL_A_SYSTEM, EMAIL_EVAL_B_SYSTEM):
            payloads.append((system, payload["items"]))
            assert "Payment due December first" in payload["items"]
            title = next(subject for subject in remote if subject in payload["items"])
            return {"title": title, "summary": "Payment due December first", "key_points": [], "score": 0.8,
                    "entities": [], "reclassified_to": "A" if system == EMAIL_EVAL_A_SYSTEM else "B"}
        raise AssertionError("Unexpected prompt")

    _install_magpie(monkeypatch, respond)
    digest.run(cfg, edition="am")
    assert len(payloads) == 3
    assert set(calls) == set(remote["Bank statement"] + remote["Weekly news"] + remote["Account notice"])
    assert remote["Sale"][0] not in calls
    rows = {row["message_id"]: row for row in db.rows("SELECT * FROM raw_items WHERE source='email'")}
    for subject in ("Bank statement", "Weekly news", "Account notice"):
        row = rows[subject]
        assert row["ocr_text"] == "Payment due December first"
        assert json.loads(row["media_json"])
        assert json.loads(row["extra_json"])["image_notes"][0]["ocr_text"] == row["ocr_text"]
    assert not json.loads(rows["Sale"]["media_json"])
    assert _reviewed(db)["Sale"] == "email_noise"


def test_email_imap_extracts_metadata_and_sanitizes_without_dropping_domain(settings, db):
    class RichMailbox:
        def __init__(self, *_args, **_kwargs):
            self.folder = self

        def login(self, *_args, **_kwargs):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def set(self, folder, readonly):
            assert folder == "INBOX" and readonly is True

        def status(self, _folder, _keys):
            return {"UIDVALIDITY": 88}

        def fetch(self, _criteria, **_kwargs):
            yield SimpleNamespace(
                uid="101",
                subject="Re: Invoice #42",
                from_="Alice <alice@stripe.com>",
                from_values=SimpleNamespace(name="Alice", email="alice@stripe.com"),
                headers={
                    "List-Unsubscribe": ("<https://stripe.com/unsub>",),
                    "In-Reply-To": ("<prev@stripe.com>",),
                    "Precedence": ("bulk",),
                    "Auto-Submitted": ("auto-generated",),
                },
                to=("me@example.com", "team@example.com"),
                cc=("boss@example.com",),
                attachments=[SimpleNamespace(filename="invoice_2026.pdf")],
                text="Please pay $99 by 2026-12-01. Contact alice@stripe.com.",
                html="",
                date=datetime.now(timezone.utc),
            )

    cfg = _configure(settings, IMAP_PASSWORD="secret")
    spec = {"id": "work", "host": "imap.example.test", "password_env": "IMAP_PASSWORD", "username": "me@example.test"}
    assert email_imap.collect_account(cfg, db, spec, {}, connect=RichMailbox) == 1

    row = db.rows("SELECT * FROM raw_items WHERE source='email'")[0]
    assert row["content"] == "Re: Invoice #42\nPlease pay $99 by 2026-12-01. Contact alice@stripe.com."
    extra = json.loads(row["extra_json"])
    assert extra["sender_name"] == "Alice"
    assert extra["sender_domain"] == "stripe.com"
    assert extra["has_list_unsubscribe"] is True
    assert extra["is_reply_or_thread"] is True
    assert extra["precedence"] == "bulk"
    assert extra["auto_submitted"] == "auto-generated"
    assert extra["recipient_count"] == 3
    assert extra["attachments"] == ["invoice_2026.pdf"]

    rendered = llm_content(row)
    assert "发件人显示名：Alice" in rendered
    assert "发件域名：stripe.com" in rendered
    assert "含退订/列表头" in rendered
    assert "回复/转发往来" in rendered
    assert "invoice_2026.pdf" in rendered
    assert "alice@stripe.com" not in rendered
    assert "[邮箱]" in rendered


def test_email_two_stage_triage_and_evaluation_end_to_end(settings, db, monkeypatch, moment):
    cfg = _configure(
        settings,
        MAGPIE_API_KEY="stub-key",
        MAGPIE_BASE_URL="https://magpie.example.test",
        CONSOLIDATE_ENABLED="false",
    )
    cfg.data.mkdir(parents=True, exist_ok=True)
    (cfg.data / "constitution.md").write_text("# 个人兴趣宪法\n\n只关注 AI 编译器与本地推理引擎。\n", encoding="utf-8")

    _ingest_emails(
        db,
        (
            "mail-a-bill",
            moment - timedelta(minutes=50),
            "Stripe <billing@stripe.com>",
            "云主机账单扣费异常提醒\nStripe 通知：账单扣费 120 美元失败，请在 2026-12-01 前更新付款方式。",
            {"sender_name": "Stripe", "sender_domain": "stripe.com", "email_subject": "云主机账单扣费异常提醒"},
        ),
        (
            "mail-a-disguised",
            moment - timedelta(minutes=40),
            "Shop <promo@shop.example>",
            "重要账户通知：限时五折升级会员\n双十一限时优惠五折立减，点击立即购买会员套餐。",
            {"sender_name": "Shop", "sender_domain": "shop.example", "email_subject": "重要账户通知：限时五折升级会员"},
        ),
        (
            "mail-b-good",
            moment - timedelta(minutes=30),
            "Compiler Weekly <news@substack.com>",
            "AI 编译器周报第 18 期\n本期深入分析 MLIR 与本地推理引擎量化调度优化实践。",
            {"sender_name": "Compiler Weekly", "sender_domain": "substack.com", "has_list_unsubscribe": True},
        ),
        (
            "mail-b-fluff",
            moment - timedelta(minutes=20),
            "Digest <digest@fluff.example>",
            "本周行业快讯汇总\n本周例行转发几条无实质进展的宣传通稿。",
            {"sender_name": "Digest", "sender_domain": "fluff.example", "has_list_unsubscribe": True},
        ),
        (
            "mail-c-rescued",
            moment - timedelta(minutes=10),
            "Registrar <notice@nic.example>",
            "域名到期通知：example.org\n您的域名 example.org 将于 2026-12-05 到期，请及时续费避免解析中断。",
            {"sender_name": "Registrar", "sender_domain": "nic.example", "has_list_unsubscribe": True},
        ),
        (
            "mail-c-spam",
            moment - timedelta(minutes=5),
            "Mall <edm@mall.example>",
            "周末大促满 300 减 100\n全场促销折扣券限时领取。",
            {"sender_name": "Mall", "sender_domain": "mall.example", "has_list_unsubscribe": True},
        ),
    )

    seen_stage1_subjects: list[str] = []
    seen_a_payloads: list[dict] = []
    seen_b_payloads: list[dict] = []
    seen_c_text: list[str] = []

    def respond(system, payload, _thinking):
        if system == EMAIL_CLASSIFY_SYSTEM:
            text = payload["emails"]
            ref_by_subject = {}
            for block in text.split("\n\n"):
                ref = re.match(r"^\[(M\d+)\]", block)[1]
                subject = re.search(r"^主题：(.+)$", block, re.M)[1]
                ref_by_subject[subject] = ref
                seen_stage1_subjects.append(subject)
            return {
                "items": [
                    {"id": ref_by_subject["云主机账单扣费异常提醒"], "category": "A", "priority": "high", "reason": "账单扣费失败"},
                    {"id": ref_by_subject["重要账户通知：限时五折升级会员"], "category": "A", "priority": "normal", "reason": "标题含账户通知"},
                    {"id": ref_by_subject["AI 编译器周报第 18 期"], "category": "B", "priority": "normal", "reason": "技术周报"},
                    {"id": ref_by_subject["本周行业快讯汇总"], "category": "B", "priority": "low", "reason": "快讯汇总"},
                    {"id": ref_by_subject["域名到期通知：example.org"], "category": "C", "priority": "low", "reason": "含退订头误判"},
                    {"id": ref_by_subject["周末大促满 300 减 100"], "category": "C", "priority": "low", "reason": "促销广告"},
                ]
            }

        if system == EMAIL_EVAL_C_SYSTEM:
            text = payload["emails"]
            seen_c_text.append(text)
            blocks = text.split("\n\n")
            rescued = []
            archived = []
            for block in blocks:
                ref = re.match(r"^\[(M\d+)\]", block)[1]
                if "域名到期通知" in block:
                    rescued.append({"id": ref, "rescue_as": "A", "reason": "真实域名到期续费提醒"})
                else:
                    archived.append(ref)
            return {"rescued": rescued, "archived_ids": archived}

        if system == EMAIL_EVAL_A_SYSTEM:
            seen_a_payloads.append(payload)
            items = payload["items"]
            if "Stripe" in items:
                return {
                    "title": "云主机账单扣费异常提醒",
                    "summary": "Stripe 通知账单扣费 120 美元失败，需更新付款方式。",
                    "key_points": ["账单扣费 120 美元失败", "请在 2026-12-01 前更新付款方式"],
                    "score": 0.92,
                    "entities": ["Stripe"],
                    "action_required": True,
                    "urgency": "urgent",
                    "deadline": "2026-12-01",
                    "action_hint": "更新 Stripe 付款方式",
                    "reclassified_to": "A",
                }
            if "限时五折" in items:
                return {
                    "title": "限时五折升级会员",
                    "summary": "双十一限时优惠五折立减广告。",
                    "key_points": ["会员促销广告"],
                    "score": 0.15,
                    "entities": [],
                    "action_required": False,
                    "urgency": "normal",
                    "deadline": "",
                    "action_hint": "",
                    "reclassified_to": "C",
                }
            return {
                "title": "域名 example.org 即将到期",
                "summary": "example.org 将于 2026-12-05 到期，需及时续费避免解析中断。",
                "key_points": ["域名 example.org 将于 2026-12-05 到期", "需及时续费避免解析中断"],
                "score": 0.88,
                "entities": ["example.org"],
                "action_required": True,
                "urgency": "high",
                "deadline": "2026-12-05",
                "action_hint": "完成 example.org 域名续费",
                "reclassified_to": "A",
            }

        if system == EMAIL_EVAL_B_SYSTEM:
            seen_b_payloads.append(payload)
            items = payload["items"]
            if "MLIR" in items:
                return {
                    "title": "AI 编译器周报第 18 期",
                    "summary": "深入分析 MLIR 与本地推理引擎量化调度优化实践。",
                    "key_points": ["深入分析 MLIR 优化实践", "介绍本地推理引擎量化调度"],
                    "score": 0.86,
                    "entities": ["MLIR"],
                    "reclassified_to": "B",
                }
            return {
                "title": "本周行业快讯汇总",
                "summary": "例行转发几条无实质进展的宣传通稿。",
                "key_points": ["宣传通稿汇总"],
                "score": 0.20,
                "entities": [],
                "reclassified_to": "B",
            }

        raise AssertionError(f"Unexpected system prompt: {system}")

    _install_magpie(monkeypatch, respond)
    result = digest.run(cfg, edition="am")
    assert result["events"] == 1
    assert result["email_actions"] == 2

    # Stage 1 saw all 6 emails; Track A did not receive interest preferences; Track B did.
    assert len(seen_stage1_subjects) == 6
    assert len(seen_c_text) == 1
    assert len(seen_a_payloads) == 3
    assert all("preferences" not in payload for payload in seen_a_payloads)
    assert len(seen_b_payloads) == 2
    assert all("AI 编译器与本地推理引擎" in payload["preferences"] for payload in seen_b_payloads)

    reviewed = _reviewed(db)
    assert reviewed == {
        "mail-a-bill": "event",
        "mail-c-rescued": "event",
        "mail-b-good": "event",
        "mail-a-disguised": "email_noise",
        "mail-c-spam": "email_noise",
        "mail-b-fluff": "filtered",
    }

    report = _latest_report(db)
    assert (
        report["overview"]["email_digest_note"]
        == "已由大模型全量审阅 6 封新邮件：A类事务 2 封（独立列表）、B类订阅资讯 2 封、C类噪音已归档 2 封（含 C 类复核捞回 1 封）"
    )
    # Daily report contains ONLY B-class subscription newsletter, never A-class transactional emails.
    assert [event["title"] for event in report["events"]] == ["AI 编译器周报第 18 期"]
    assert report["events"][0]["email_meta"]["category"] == "B"

    md_reports = list((cfg.data / "reports").glob("*_am.md"))
    assert md_reports
    md_text = md_reports[0].read_text(encoding="utf-8")
    assert "云主机账单扣费异常提醒" not in md_text
    assert "AI 编译器周报第 18 期" in md_text

    action_md = list((cfg.data / "reports").glob("*_am_email_actions.md"))
    assert action_md
    action_text = action_md[0].read_text(encoding="utf-8")
    assert "云主机账单扣费异常提醒" in action_text
    assert "域名 example.org 即将到期" in action_text
    assert "事务提示（截止：2026-12-01）：更新 Stripe 付款方式" in action_text


def test_email_track_a_grounding_failure_falls_back_without_dropping(settings, db, monkeypatch, moment):
    cfg = _configure(
        settings,
        MAGPIE_API_KEY="stub-key",
        MAGPIE_BASE_URL="https://magpie.example.test",
        CONSOLIDATE_ENABLED="false",
        PWA_TAILSCALE_AUTH="false",
        PWA_ACCESS_TOKEN="test-pwa-token",
        ALLOWED_TS_USERS="alice@example.com",
    )
    _ingest_emails(
        db,
        (
            "mail-a-fallback",
            moment - timedelta(minutes=15),
            "Cloud <ops@cloud.example>",
            "服务器续费提醒\nCloudServer 实例将于 2026-12-10 到期，请及时处理。",
            {"sender_name": "Cloud", "sender_domain": "cloud.example", "email_subject": "服务器续费提醒"},
        ),
    )

    def respond(system, _payload, _thinking):
        if system == EMAIL_CLASSIFY_SYSTEM:
            return {"items": [{"id": "M1", "category": "A", "priority": "high", "reason": "到期提醒"}]}
        if system == EMAIL_EVAL_A_SYSTEM:
            return {
                "title": "服务器涨价通知",
                "summary": "服务器将于 2099-01-01 涨价 500%。",
                "key_points": ["涨价 500%"],
                "score": 0.90,
                "entities": ["CloudServer"],
                "action_required": True,
                "urgency": "high",
                "deadline": "2099-01-01",
                "action_hint": "",
                "reclassified_to": "A",
            }
        raise AssertionError(f"Unexpected prompt: {system}")

    _install_magpie(monkeypatch, respond)
    res = digest.run(cfg, edition="am")
    assert res["events"] == 0
    assert res["email_actions"] == 1
    assert _latest_report(db)["events"] == []

    with TestClient(create_app(cfg)) as client:
        actions_res = client.get(
            "/api/email/actions",
            headers={"Tailscale-User-Login": "alice@example.com", "X-Radar-Token": "test-pwa-token"},
        )
        assert actions_res.status_code == 200
        payload = actions_res.json()
        assert payload["pending_count"] == 1
        event = payload["items"][0]
        assert event["title"] == "服务器续费提醒"
        assert event["score"] >= 0.65
        assert event["email_meta"]["category"] == "A"


def test_email_triage_retries_failed_or_omitted_items_next_run(settings, db, monkeypatch, moment):
    cfg = _configure(
        settings,
        MAGPIE_API_KEY="stub-key",
        MAGPIE_BASE_URL="https://magpie.example.test",
        CONSOLIDATE_ENABLED="false",
    )
    old_ts = moment - timedelta(hours=10)
    _ingest_emails(
        db,
        ("mail-1", old_ts, "A <a@one.test>", "事项一\n第一封邮件内容", {"email_subject": "事项一"}),
        ("mail-2", old_ts - timedelta(minutes=1), "B <b@two.test>", "事项二\n第二封邮件内容", {"email_subject": "事项二"}),
    )

    call_round = {"step": 1}

    def respond(system, payload, _thinking):
        if system == EMAIL_CLASSIFY_SYSTEM:
            if call_round["step"] == 1:
                # Omit one of the two emails in round 1.
                return {"items": [{"id": "M2", "category": "A", "priority": "high", "reason": "第一轮只返回 M2"}]}
            return {"items": [{"id": "M1", "category": "A", "priority": "high", "reason": "第二轮补审"}]}
        if system == EMAIL_EVAL_A_SYSTEM:
            text = payload["items"]
            if "事项一" in text:
                return {
                    "title": "事项一",
                    "summary": "第一封邮件内容。",
                    "key_points": ["第一封邮件内容"],
                    "score": 0.8,
                    "entities": [],
                    "action_required": True,
                    "urgency": "normal",
                    "reclassified_to": "A",
                }
            return {
                "title": "事项二",
                "summary": "第二封邮件内容。",
                "key_points": ["第二封邮件内容"],
                "score": 0.85,
                "entities": [],
                "action_required": True,
                "urgency": "high",
                "reclassified_to": "A",
            }
        raise AssertionError(f"Unexpected prompt: {system}")

    _install_magpie(monkeypatch, respond)
    digest.run(cfg, edition="am")
    reviewed_after_round1 = _reviewed(db)
    assert len(reviewed_after_round1) == 1
    retry_row = db.rows("SELECT value FROM job_state WHERE name=?", (digest.EMAIL_RETRY_STATE,))[0]
    retry_ids = json.loads(retry_row["value"])
    assert len(retry_ids) == 1

    # Advance past the 36h cutoff; retry_ids must still pull the missed email on round 2.
    call_round["step"] = 2
    later = moment + timedelta(hours=40)
    analyzer = Analyzer(cfg, MemoryRetriever(cfg, db, MarkdownStore(cfg.memory, db)))
    digest._analyze_pending(cfg, db, analyzer, "", later, reanalyze_recent=False)

    reviewed_after_round2 = _reviewed(db)
    assert reviewed_after_round2 == {"mail-1": "event", "mail-2": "event"}
    retry_row_after = db.rows("SELECT value FROM job_state WHERE name=?", (digest.EMAIL_RETRY_STATE,))[0]
    assert json.loads(retry_row_after["value"]) == []


def test_email_consolidation_keeps_a_separate_and_allows_b_merge(settings, db, moment):
    cfg = _configure(settings, MAGPIE_API_KEY="", MEMORY_VECTOR_ENABLED="false")
    notes = MarkdownStore(cfg.memory, db)
    analyzer = Analyzer(cfg, MemoryRetriever(cfg, db, notes))

    a_mail = CollectedItem(
        source="email", channel_id="qq/INBOX", channel_name="qq", message_id="e-a",
        timestamp=moment, content="苹果公司发布新款芯片 M6 性能提升百分之三十",
    )
    rss_a = CollectedItem(
        source="bilibili", channel_id="up1", channel_name="科技频道", message_id="b-a",
        timestamp=moment, content="苹果公司发布新款芯片 M6 性能提升百分之三十",
    )
    b_mail = CollectedItem(
        source="email", channel_id="qq/INBOX", channel_name="qq", message_id="e-b",
        timestamp=moment, content="Rust 1.92 编译器前端发布并发增量编译",
    )
    rss_b = CollectedItem(
        source="coolapk", channel_id="feed1", channel_name="酷安", message_id="c-b",
        timestamp=moment, content="Rust 1.92 编译器前端发布并发增量编译",
    )
    db.ingest([(a_mail, ""), (rss_a, ""), (b_mail, ""), (rss_b, "")])
    rows = {row["message_id"]: row for row in db.rows("SELECT * FROM raw_items")}

    e_a = db.add_event("苹果发布新款芯片 M6", "苹果公司发布新款芯片 M6 性能提升 30%。", 0.9, [rows["e-a"]], meta={"email": {"category": "A"}})
    e_rss_a = db.add_event("苹果发布新款芯片 M6", "苹果公司发布新款芯片 M6 性能提升 30%。", 0.8, [rows["b-a"]])
    e_b = db.add_event("Rust 1.92 发布并发增量编译", "Rust 1.92 编译器前端发布并发增量编译。", 0.8, [rows["e-b"]], meta={"email": {"category": "B"}})
    e_rss_b = db.add_event("Rust 1.92 发布并发增量编译", "Rust 1.92 编译器前端发布并发增量编译。", 0.75, [rows["c-b"]])

    events = db.rows("SELECT * FROM events WHERE status='active'")
    result = consolidate_events(cfg, db, analyzer, events)
    assert result["merged_groups"] == 1

    active = {row["memory_id"] for row in db.rows("SELECT memory_id FROM events WHERE status='active'")}
    assert e_a in active and e_rss_a in active
    assert len({e_b, e_rss_b} & active) == 1


def test_email_a_actions_isolated_from_daily_report_and_resolve_workflow(settings, db, monkeypatch, moment):
    cfg = _configure(
        settings,
        MAGPIE_API_KEY="stub-key",
        MAGPIE_BASE_URL="https://magpie.example.test",
        CONSOLIDATE_ENABLED="false",
        DIGEST_MAX_EVENTS="2",
        PWA_TAILSCALE_AUTH="false",
        PWA_ACCESS_TOKEN="test-pwa-token",
        ALLOWED_TS_USERS="alice@example.com",
    )

    _ingest_emails(
        db,
        (
            "mail-urgent",
            moment - timedelta(minutes=20),
            "Security <sec@auth.example>",
            "账号异地登录告警\n检测到来自新设备的登录尝试，请确认是否为本人操作。",
            {"sender_name": "Security", "sender_domain": "auth.example", "email_subject": "账号异地登录告警"},
        ),
    )
    other_items = [
        (
            CollectedItem(
                source="bilibili",
                channel_id=f"up-{idx}",
                channel_name=f"UP主{idx}",
                message_id=f"vid-{idx}",
                timestamp=moment - timedelta(minutes=idx),
                content=f"深度科技评测第 {idx} 期\n实测新款处理器性能表现。",
            ),
            "",
        )
        for idx in (1, 2, 3)
    ]
    db.ingest(other_items)

    def respond(system, payload, _thinking):
        if system == EMAIL_CLASSIFY_SYSTEM:
            return {"items": [{"id": "M1", "category": "A", "priority": "high", "reason": "安全告警"}]}
        if system == EMAIL_EVAL_A_SYSTEM:
            return {
                "title": "账号异地登录告警",
                "summary": "检测到来自新设备的登录尝试，请确认是否为本人操作。",
                "key_points": ["检测到新设备登录尝试", "请确认是否为本人操作"],
                "score": 0.76,
                "entities": [],
                "action_required": True,
                "urgency": "urgent",
                "deadline": "",
                "action_hint": "核对登录设备记录",
                "reclassified_to": "A",
            }
        # Generic SYSTEM for bilibili items
        text = payload["items"]
        idx = re.search(r"第 (\d) 期", text)[1]
        return {
            "title": f"深度科技评测第 {idx} 期",
            "summary": "实测新款处理器性能表现。",
            "key_points": ["实测处理器性能表现"],
            "score": 0.95 - int(idx) * 0.01,
            "entities": [],
        }

    _install_magpie(monkeypatch, respond)
    summary = digest.run(cfg, edition="am")
    assert summary["events"] == 2
    assert summary["email_actions"] == 1

    report = _latest_report(db)
    titles = [ev["title"] for ev in report["events"]]
    assert "账号异地登录告警" not in titles
    assert len(titles) == 2

    headers = {"Tailscale-User-Login": "alice@example.com", "X-Radar-Token": "test-pwa-token"}
    app = create_app(cfg)
    with TestClient(app) as client:
        res = client.get("/api/reports/latest", headers=headers)
        assert res.status_code == 200
        body = res.json()[0]["content"]
        assert "已由大模型全量审阅 1 封新邮件" in body["overview"]["email_digest_note"]
        assert all(ev["title"] != "账号异地登录告警" for ev in body["events"])

        actions_res = client.get("/api/email/actions", headers=headers)
        assert actions_res.status_code == 200
        actions_data = actions_res.json()
        assert actions_data["pending_count"] == 1
        assert actions_data["resolved_count"] == 0
        action_ev = actions_data["items"][0]
        assert action_ev["title"] == "账号异地登录告警"
        assert action_ev["email_meta"]["action_required"] is True
        assert action_ev["email_meta"]["action_hint"] == "核对登录设备记录"

        resolve_res = client.post(
            f"/api/email/actions/{action_ev['memory_id']}/resolve",
            headers={**headers, "X-Radar-Request": "1"},
            json={"resolved": True},
        )
        assert resolve_res.status_code == 200
        assert resolve_res.json()["resolved"] is True

        pending_after = client.get("/api/email/actions", headers=headers).json()
        assert pending_after["pending_count"] == 0
        assert pending_after["resolved_count"] == 1
        assert pending_after["items"] == []

        with_resolved = client.get("/api/email/actions?include_resolved=true", headers=headers).json()
        assert len(with_resolved["items"]) == 1
        assert with_resolved["items"][0]["email_meta"]["resolved"] is True

        reopen_res = client.post(
            f"/api/email/actions/{action_ev['memory_id']}/resolve",
            headers={**headers, "X-Radar-Request": "1"},
            json={"resolved": False},
        )
        assert reopen_res.status_code == 200
        assert client.get("/api/email/actions", headers=headers).json()["pending_count"] == 1
