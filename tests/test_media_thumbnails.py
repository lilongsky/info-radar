import io

import pytest
from fastapi.testclient import TestClient
from PIL import Image

from app import media_cache
from app.collectors.rss import image_url
from app.main import create_app


@pytest.fixture
def client(settings):
    with TestClient(create_app(settings), headers={
        "Tailscale-User-Login": settings.get("ALLOWED_TS_USERS"),
        "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
    }) as test_client:
        yield test_client


def encode(image, format, **kwargs):
    data = io.BytesIO()
    image.save(data, format, **kwargs)
    return data.getvalue()


@pytest.mark.parametrize("host", ["hdslb.com", "coolapk.com", "qpic.cn"])
def test_cdn_hosts_allowed(client, db, monkeypatch, host):
    url = f"https://{host}/assets/Expression/Expression_80@2x.png"
    media_id = db.register_media(url, "coolapk")
    data = encode(Image.new("RGBA", (40, 40), (255, 0, 0, 128)), "PNG")
    monkeypatch.setattr(media_cache.security, "public_addresses", lambda _: ("8.8.8.8",))

    def request(scheme, target, addresses, path):
        assert (scheme, target, addresses) == ("https", host, ("8.8.8.8",))
        assert path.endswith("/Expression_80@2x.png")
        return data

    monkeypatch.setattr(media_cache, "_request_image", request)
    response = client.get(f"/api/media/{media_id}")
    assert response.status_code == 200
    assert response.headers["content-type"] == "image/png"
    assert response.content == data


def test_rss_filters_tracking_pixels():
    assert image_url("//example.test/assets/1x1.png?x=2") == ""
    assert image_url("https://example.test/beacon/tracking-pixel.gif") == ""
    assert image_url("https://example.test/pixel.jpg?width=1&height=1") == ""
    assert image_url("https://example.test/photos/a.png?tag=pixel#fragment") == (
        "https://example.test/photos/a.png?tag=pixel"
    )


@pytest.mark.parametrize("format,mode,size,alpha", [
    ("JPEG", "RGB", (1800, 2400), False),
    ("PNG", "RGBA", (1000, 4000), True),
    ("GIF", "RGB", (1300, 850), False),
])
def test_media_thumbnail_variants(client, db, monkeypatch, format, mode, size, alpha):
    first = Image.new(mode, size, (230, 25, 10, 110) if alpha else (230, 25, 10))
    options = {}
    if format == "GIF":
        options = {"save_all": True, "append_images": [Image.new(mode, size, "blue")], "duration": 100}
    data = encode(first, format, **options)
    media_id = db.register_media(f"https://i0.hdslb.com/large.{format.lower()}", "bilibili")
    monkeypatch.setattr(media_cache, "_download", lambda *_: data)
    path = f"/api/media/{media_id}"
    cache_control = "private, max-age=604800, immutable"

    for bucket in (480, 960):
        response = client.get(path, params={"w": bucket})
        assert response.status_code == 200
        assert response.headers["cache-control"] == cache_control
        if alpha:
            assert response.headers["content-type"] in {"image/webp", "image/png"}
        else:
            assert response.headers["content-type"] == "image/jpeg"
        with Image.open(io.BytesIO(response.content)) as thumbnail:
            assert thumbnail.width <= bucket and thumbnail.height <= bucket * 3
            assert thumbnail.width == bucket or thumbnail.height == bucket * 3
            assert not getattr(thumbnail, "is_animated", False)
            assert thumbnail.getpixel((0, 0))[0] > 200
            if alpha:
                assert thumbnail.getpixel((0, 0))[-1] == 110
        edge = 640 if bucket == 480 else 641
        assert client.get(path, params={"w": edge, "retry": 1}).content == response.content

    original = client.get(path)
    assert original.status_code == 200
    assert original.headers["content-type"] == f"image/{format.lower()}"
    assert original.content == data


def test_media_small_passthrough_and_size_limit(settings, db, monkeypatch):
    media_id = db.register_media("https://i0.hdslb.com/small.png", "bilibili")
    data = encode(Image.new("RGB", (40, 80), "green"), "PNG")
    monkeypatch.setattr(media_cache, "_download", lambda *_: data)
    original = media_cache.ensure_cached(settings, db, media_id)
    assert media_cache.ensure_cached(settings, db, media_id, max_width=480) == original
    assert media_cache.ensure_cached(settings, db, media_id, max_width=960) == original
    assert not (settings.data / "media_cache" / "thumbs").exists()
    assert original[0].read_bytes() == data

    bulky_id = db.register_media("https://i0.hdslb.com/bulky.png", "bilibili")
    bulky = encode(Image.new("RGB", (350, 450), "green"), "PNG", compress_level=0)
    assert len(bulky) > 120_000
    monkeypatch.setattr(media_cache, "_download", lambda *_: bulky)
    path, mime_type = media_cache.ensure_cached(settings, db, bulky_id, max_width=480)
    assert mime_type == "image/jpeg" and path.stat().st_size < 120_000


def test_media_thumbnail_respects_exif_orientation(settings, db, monkeypatch):
    image = Image.new("RGB", (420, 700), "green")
    exif = image.getexif()
    exif[274] = 6
    data = encode(image, "JPEG", exif=exif)
    media_id = db.register_media("https://i0.hdslb.com/rotated.jpeg", "bilibili")
    monkeypatch.setattr(media_cache, "_download", lambda *_: data)
    path, _ = media_cache.ensure_cached(settings, db, media_id, max_width=480)
    with Image.open(path) as thumbnail:
        assert thumbnail.size == (480, 288)
        assert 274 not in thumbnail.getexif()


@pytest.mark.parametrize("query", ["w=50", "w=2401", "w=abc", "retry=-1", "retry=6"])
def test_media_rejects_out_of_range_query(client, db, monkeypatch, query):
    media_id = db.register_media("https://i0.hdslb.com/large.jpeg", "bilibili")
    monkeypatch.setattr(media_cache, "_download", lambda *_: pytest.fail("invalid query should skip download"))
    assert client.get(f"/api/media/{media_id}?{query}").status_code == 422


def test_media_rebuilds_corrupt_thumbnail_and_falls_back_on_write_error(settings, db, monkeypatch, caplog):
    media_id = db.register_media("https://i0.hdslb.com/large.jpeg?token=mock-secret", "bilibili")
    data = encode(Image.new("RGB", (1500, 1000), "green"), "JPEG")
    monkeypatch.setattr(media_cache, "_download", lambda *_: data)
    original = media_cache.ensure_cached(settings, db, media_id)
    path, mime_type = media_cache.ensure_cached(settings, db, media_id, max_width=480)
    expected = path.read_bytes()
    path.write_bytes(expected[:len(expected) // 2])
    assert media_cache.ensure_cached(settings, db, media_id, max_width=480) == (path, mime_type)
    assert path.read_bytes() == expected
    assert "reason=Cached thumbnail is invalid" in caplog.text

    def fail_write(*_):
        raise OSError("mock-secret")

    monkeypatch.setattr(media_cache, "_write", fail_write)
    assert media_cache.ensure_cached(settings, db, media_id, max_width=960) == original
    assert f"media_id={media_id} host=i0.hdslb.com error=OSError reason=Thumbnail generation failed" in caplog.text
    assert "mock-secret" not in caplog.text


def test_media_logs_blocked_host_without_url_or_credentials(settings, db, caplog):
    url = "https://user:mock-secret@unlisted.test/private-path.png?token=mock-secret"
    media_id = db.register_media(url, "manual")
    assert media_cache.ensure_cached(settings, db, media_id) is None
    assert f"media_id={media_id} host=unlisted.test error=MediaRejected reason=Image host is not allowed" in caplog.text
    assert "mock-secret" not in caplog.text and "private-path" not in caplog.text
