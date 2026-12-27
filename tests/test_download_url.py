"""Offline API tests: real manual job creation, no provider calls or workers."""
import json
import queue
from subprocess import CompletedProcess
from unittest.mock import Mock

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from core import db
from routes import downloads


VIDEO = "https://www.youtube.com/watch?v=abcdefghijk"
TRACK = "https://soundcloud.com/example-artist/example-track"


@pytest.fixture
def api(monkeypatch, tmp_path):
    monkeypatch.setattr(db, "DB_PATH", tmp_path / "queue.db")
    monkeypatch.setattr(db, "_db_pool", queue.LifoQueue())
    monkeypatch.setattr(db, "_db_pool_created", 0)
    db.init_db()
    app = FastAPI()
    app.include_router(downloads.router)

    @app.middleware("http")
    async def account(request: Request, call_next):
        request.state.user_id = "listener"
        request.state.user = {"role": "peon"}
        return await call_next(request)

    probe = Mock()
    spawn = Mock()
    monkeypatch.setattr(downloads, "run_ytdlp_with_retries", probe)
    monkeypatch.setattr(downloads, "spawn_daemon_thread", spawn)
    monkeypatch.setattr(downloads, "_ytdlp_base_args", lambda user_id: ["--cookies", "test-only"])
    monkeypatch.setattr("routes.common.get_setting_bool", lambda *args: False)
    with TestClient(app) as client:
        yield client, probe, spawn
    while not db._db_pool.empty():
        db._db_pool.get_nowait().close()


@pytest.mark.parametrize("url,source,target,media_id", [
    (VIDEO + "&list=ignored", "youtube", VIDEO, "abcdefghijk"),
    ("https://music.youtube.com/watch?v=abcdefghijk", "youtube", VIDEO, "abcdefghijk"),
    ("https://youtu.be/abcdefghijk?t=50", "youtube", VIDEO, "abcdefghijk"),
    ("https://youtube.com/shorts/abcdefghijk", "youtube", VIDEO, "abcdefghijk"),
    (TRACK + "?si=ignored", "soundcloud", TRACK, "12345"),
    (TRACK.replace("//", "//m.") + "/", "soundcloud", TRACK, "12345"),
])
def test_queues_only_the_selected_recording(api, url, source, target, media_id):
    client, probe, spawn = api
    info = dict(extractor=source, id=media_id, webpage_url=target, title="Demo", uploader="Artist")
    probe.return_value = CompletedProcess([], 0, json.dumps(info)), False
    response = client.post("/api/download/url", json={"url": url, "convert_audio": True})
    assert response.status_code == 200, response.text
    job = response.json()
    assert job["status"] == "queued"
    cmd = probe.call_args.args[0]
    assert cmd[-2:] == ["--", target]
    assert ("--cookies" in cmd) == (source == "youtube")
    spawn.assert_called_once()
    worker, job_id, candidate, artist, title, convert = spawn.call_args.args
    assert worker is downloads.process_acquisition_cycle
    assert (job_id, artist, title, convert) == (job["job_id"], "Artist", "Demo", False)
    assert candidate["source_url"] == target
    assert spawn.call_args.kwargs["automatic"] is False
    assert spawn.call_args.kwargs["allowed_sources"] == {source}
    with db.db_conn() as conn:
        row = conn.execute("SELECT user_id, source, source_url, video_id FROM jobs WHERE id=?", (job_id,)).fetchone()
        assert tuple(row) == ("listener", source, target, media_id)


@pytest.mark.parametrize("url", [
    "https://www.youtube.com/playlist?list=abc", VIDEO + "&v=12345678901",
    "https://soundcloud.com/example/sets/album", "https://soundcloud.com/example/likes",
    "https://soundcloud.com/example", "https://on.soundcloud.com/share",
    "https://soundcloud.com/artist/%2ftrack", "https://soundcloud.com.evil.invalid/a/b",
    "https://user@soundcloud.com/a/b", "https://soundcloud.com:8443/a/b", "--version",
])
def test_invalid_urls_never_reach_provider(api, url):
    client, probe, spawn = api
    assert client.post("/api/download/url", json={"url": url}).status_code == 400
    probe.assert_not_called()
    spawn.assert_not_called()


def test_disabled_and_overridden_sources(api, monkeypatch):
    client, probe, spawn = api
    monkeypatch.setattr(downloads.sources, "get", lambda source: Mock(enabled=lambda user_id: False))
    assert client.post("/api/download/url", json={"url": TRACK}).status_code == 403
    assert client.post("/api/download/url", json={"url": TRACK, "source": "youtube"}).status_code == 422
    probe.assert_not_called()
    spawn.assert_not_called()


@pytest.mark.parametrize("url,info", [
    (TRACK, dict(extractor="soundcloud", id="123", title="Demo", webpage_url=TRACK + "-other")),
    (VIDEO, dict(extractor="youtube", id="abcdefghijl", title="Demo")),
    (VIDEO, dict(extractor="youtube", id="abcdefghijk", title="Demo", entries=[])),
    (VIDEO, dict(extractor="other", id="abcdefghijk", title="Demo")),
])
def test_failed_lookup_cannot_substitute_a_track(api, url, info):
    client, probe, spawn = api
    probe.return_value = CompletedProcess([], 0, json.dumps(info)), False
    assert client.post("/api/download/url", json={"url": url}).status_code == 502
    probe.return_value = None, True
    assert client.post("/api/download/url", json={"url": url}).status_code == 504
    spawn.assert_not_called()
    with db.db_conn() as conn:
        assert not conn.execute("SELECT 1 FROM jobs").fetchone()
