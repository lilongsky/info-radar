import base64
import io
import socket
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient
from PIL import Image
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from app import security
from app.main import create_app
from app.pipeline.sanitize import redact


@pytest.mark.parametrize(("text", "redacted"), [
    ("QQ 12345678", "QQ [号码]"),
    ("群号: 987654321", "群号: [号码]"),
    ("电话 +86 138 0013 8000", "电话 [手机号]"),
    ("邮箱 qq12345678@example.test", "邮箱 [邮箱]"),
])
def test_contact_redaction_preserves_the_cue(text, redacted):
    assert redact(text) == redacted


@pytest.mark.parametrize("method,path", [
    ("GET", "/api/reports/latest"), ("GET", "/api/reports/missing"),
    ("GET", "/api/events"), ("POST", "/api/feedback"),
    ("GET", "/api/constitution"), ("PUT", "/api/constitution"),
    ("GET", "/api/memory/index"), ("GET", "/api/memory/notes/missing"),
    ("PUT", "/api/memory/notes/missing"), ("GET", "/api/watermarks"),
    ("GET", "/api/channels/blacklist"), ("POST", "/api/channels/blacklist"),
    ("DELETE", "/api/channels/blacklist?source=qq_group&channel_id=123"),
    ("GET", "/api/push/vapid-public-key"), ("POST", "/api/push/subscribe"), ("POST", "/api/push/test"),
])
def test_pwa_requires_identity_and_token(settings, method, path):
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        assert client.request(method, path).status_code == 403
        assert client.request(method, path, headers={"Tailscale-User-Login": "other@example.test",
                                                     "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}).status_code == 403
        assert client.request(method, path, headers={"Tailscale-User-Login": "owner@example.test"}).status_code == 401


def test_login_cookie_and_ingest_tokens(settings, item):
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        owner = {"Tailscale-User-Login": "owner@example.test"}
        login = client.post("/api/auth/login", headers=owner, json={"token": settings.get("PWA_ACCESS_TOKEN")})
        assert login.status_code == 200
        flags = login.headers["set-cookie"].lower()
        assert all(flag in flags for flag in ("httponly", "secure", "samesite=strict"))
        assert client.get("/api/constitution", headers=owner).status_code == 200
        assert client.get("/api/constitution").status_code == 403
        assert client.post("/api/ingest", json=item).status_code == 401
        assert client.post("/api/ingest", headers={"Authorization": "Bearer wrong"}, json=item).status_code == 401
        header = {"Authorization": "Bearer " + settings.get("INGEST_BEARER_TOKEN")}
        response = client.post("/api/ingest", headers=header, json=item)
        assert response.status_code == 200 and response.json()["accepted"] == 1
        assert client.post("/api/ingest", headers=header, json=item).json()["duplicates"] == 1


@pytest.mark.parametrize("peer", ["100.118.255.109", "fd7a:115c:a1e0::123"])
def test_tailnet_pwa_uses_serve_identity_and_protects_writes(settings, item, monkeypatch, peer):
    host = "radar.example-tailnet.ts.net"
    cfg = replace(settings, values={**settings.values, "PWA_TAILSCALE_AUTH": "true",
                                    "PUBLIC_BASE_URL": f"https://{host}", "PWA_ACCESS_TOKEN": ""})
    app = ProxyHeadersMiddleware(create_app(cfg))
    monkeypatch.setattr("app.main.notify", lambda *_args: 1)
    headers = {"Tailscale-User-Login": "owner@example.test", "X-Forwarded-For": peer,
               "X-Forwarded-Proto": "https", "X-Forwarded-Host": host}
    with TestClient(app, base_url="http://127.0.0.1:8787", client=("127.0.0.1", 1)) as client:
        response = client.get("/api/reports/latest", headers=headers)
        assert response.status_code == 200 and response.headers["X-Radar-Auth"] == "tailnet"
        assert "set-cookie" not in response.headers
        for override in (
            {"Tailscale-User-Login": ""}, {"Tailscale-User-Login": "other@example.test"},
            {"X-Forwarded-Host": "other.ts.net"}, {"X-Forwarded-For": "192.168.1.2"},
            {"X-Forwarded-Proto": "http"}, {"Tailscale-Funnel-Request": "?1"},
        ):
            assert client.get("/api/reports/latest", headers={**headers, **override}).status_code == 403
        path = "/api/push/test"
        assert client.post(path, headers=headers).status_code == 403
        preflight = client.options(path, headers={**headers, "Origin": "https://example.test",
                                   "Access-Control-Request-Method": "POST",
                                   "Access-Control-Request-Headers": "x-radar-request"})
        assert "access-control-allow-origin" not in preflight.headers
        assert client.post(path, headers={**headers, "X-Radar-Request": "1"}).json() == {"delivered": 1}
        assert client.post("/api/ingest", headers=headers, json=item).status_code == 401

    with TestClient(app, base_url="http://192.168.1.2:8787", client=("192.168.1.3", 1)) as client:
        assert client.get("/api/reports/latest", headers=headers).status_code == 403


@pytest.mark.parametrize("address", [
    "127.0.0.1", "::1", "10.0.0.1", "100.64.0.1", "169.254.169.254",
    "fc00::1", "fe80::1", "::ffff:127.0.0.1", "224.0.0.1", "ff02::1",
])
def test_dns_rejects_nonpublic_answers(monkeypatch, address):
    monkeypatch.setattr(socket, "getaddrinfo", lambda *_a, **_kw: [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443)),
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, 443)),
    ])
    with pytest.raises(security.MediaRejected):
        security.public_addresses("allowed.test")


def image_file(kind):
    buffer = io.BytesIO()
    Image.new("RGB", (180, 185), "white").save(buffer, kind)
    return buffer.getvalue()


@pytest.mark.parametrize("kind", ["PNG", "JPEG", "WEBP"])
def test_approved_inline_types(kind, tmp_path):
    data = image_file(kind)
    ref = f"data:image/{kind.lower()};base64," + base64.b64encode(data).decode()
    assert security.image_bytes(ref, tmp_path, ()) == data


def test_media_keeps_to_dropzone_and_size(monkeypatch, tmp_path):
    media = tmp_path / "media"
    media.mkdir()
    valid = media / "image.png"
    valid.write_bytes(image_file("PNG"))
    assert security.image_bytes(str(valid), media, ()) == valid.read_bytes()
    outside = tmp_path / "outside.png"
    outside.write_bytes(valid.read_bytes())
    link = media / "linked.png"
    link.symlink_to(outside)
    for ref in (str(link), str(media / ".." / outside.name), "http://image.test/x",
                "https://unlisted.test/x", "data:image/png;base64,ZmFrZQ=="):
        with pytest.raises(security.MediaRejected):
            security.image_bytes(ref, media, ("image.test",))
    monkeypatch.setattr(security, "MAX_IMAGE_BYTES", 10)
    with pytest.raises(security.MediaRejected):
        security.image_bytes(str(valid), media, ())


@pytest.mark.parametrize("redirects, last_private", [(3, False), (2, True), (2, False)])
def test_redirects_are_rechecked_and_connections_pinned(monkeypatch, tmp_path, redirects, last_private):
    monkeypatch.setattr(socket, "getaddrinfo", lambda host, *_a, **_kw: [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "",
         ("224.0.0.1" if last_private and host == "third.test" else "8.8.8.8", 443))
    ])
    data = image_file("PNG")
    hosts = []

    class Pinned:
        def __init__(self, host, ip):
            assert ip == "8.8.8.8"
            hosts.append(host)
            self.status = 302 if len(hosts) <= redirects else 200

        def request(self, *_a, **_kw):
            pass

        def getresponse(self):
            return self

        def getheader(self, name):
            if name == "Location":
                return "https://second.test/a" if len(hosts) == 1 else "https://third.test/a"
            return None

        def read(self, limit):
            return data[:limit]

        def close(self):
            pass

    monkeypatch.setattr(security, "_PinnedHTTPS", Pinned)
    args = ("https://first.test/a", tmp_path, ("first.test", "second.test", "third.test"))
    if redirects > 2 or last_private:
        with pytest.raises(security.MediaRejected):
            security.image_bytes(*args)
    else:
        assert security.image_bytes(*args) == data
    if last_private:
        assert hosts == ["first.test", "second.test"]
