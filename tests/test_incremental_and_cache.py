"""Test per aggiornamento incrementale, cache dei feed e aggiornamento dello schema.

- Lo schema vecchio viene portato al modello senza perdere righe.
- Un podcast già in archivio si aggiorna con i soli episodi recenti.
- Se gli episodi recenti sono tutti nuovi (possibile buco) si scarica tutto.
- Un feed generato di recente viene servito dalla cache, anche per il 304.
- Se Il Post non risponde, il feed viene servito dall'archivio.
"""
import os
import tempfile
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import feedparser
import pytest
from fastapi import HTTPException
from httpx import AsyncClient
from sqlalchemy import create_engine, inspect, text, update

from tests.test_rss_integration import _setup_and_get_token


PODCAST_ID = 77


def _episode(ep_id: int, day: int) -> dict:
    return {
        "id": ep_id,
        "title": f"Episodio {ep_id}",
        "description": "",
        "content_html": f"<p>Contenuto {ep_id}</p>",
        "summary": "",
        "episode_raw_url": f"https://cdn.ilpost.it/{ep_id}.mp3",
        "author": "Autore",
        "image": "",
        "share_url": f"https://www.ilpost.it/episodes/{ep_id}",
        "slug": f"episodio-{ep_id}",
        "date": f"2026-04-{day:02d}T08:00:00+01:00",
        "milliseconds": 600000,
        "special": 0,
        "parent": {
            "id": PODCAST_ID,
            "title": "Podcast incrementale",
            "description": "Test",
            "author": "Autore",
            "image": "",
            "share_url": "",
            "slug": "podcast-incrementale",
        },
    }


FULL = {"head": {"data": {"total": 3}}, "data": [_episode(7001, 1), _episode(7002, 2), _episode(7003, 3)]}


async def _populate(client: AsyncClient, token: str):
    from routes.api import invalidate_rss_cache
    invalidate_rss_cache()
    with patch("routes.api.fetch_all_episodes", return_value=FULL):
        resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
        assert resp.status_code == 200
    return resp


async def _make_stale():
    """Simula un podcast non aggiornato da più di 15 minuti."""
    from database.database import AsyncSessionLocal
    from database.models import Podcast
    async with AsyncSessionLocal() as db:
        await db.execute(
            update(Podcast)
            .where(Podcast.ilpost_id == str(PODCAST_ID))
            .values(last_checked=datetime.now(timezone.utc) - timedelta(hours=2))
        )
        await db.commit()


@pytest.mark.asyncio(loop_scope="session")
class TestIncrementalUpdate:

    async def test_stale_podcast_fetches_only_recent(self, client: AsyncClient):
        token = await _setup_and_get_token(client)
        await _populate(client, token)
        await _make_stale()

        recent = {"data": [_episode(7004, 4), _episode(7003, 3), _episode(7002, 2)]}
        with patch("routes.api.fetch_recent_episodes", return_value=recent) as mock_recent, \
             patch("routes.api.fetch_all_episodes") as mock_all:
            resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            assert resp.status_code == 200
            mock_recent.assert_called_once()
            mock_all.assert_not_called()

        feed = feedparser.parse(resp.text)
        titles = [e.title for e in feed.entries]
        assert "Episodio 7004" in titles
        assert len(feed.entries) == 4

    async def test_all_recent_new_falls_back_to_full(self, client: AsyncClient):
        token = await _setup_and_get_token(client)
        await _populate(client, token)
        await _make_stale()

        # Con 2 episodi recenti entrambi nuovi c'è un possibile buco
        recent = {"data": [_episode(7011, 11), _episode(7010, 10)]}
        full = {"data": FULL["data"] + [_episode(7009, 9), _episode(7010, 10), _episode(7011, 11)]}
        with patch("routes.api.RECENT_EPISODES_HITS", 2), \
             patch("routes.api.fetch_recent_episodes", return_value=recent), \
             patch("routes.api.fetch_all_episodes", return_value=full) as mock_all:
            resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            assert resp.status_code == 200
            mock_all.assert_called_once()

        titles = [e.title for e in feedparser.parse(resp.text).entries]
        assert "Episodio 7009" in titles

    async def test_api_error_serves_archive(self, client: AsyncClient):
        token = await _setup_and_get_token(client)
        await _populate(client, token)
        await _make_stale()

        with patch(
            "routes.api.fetch_recent_episodes",
            side_effect=HTTPException(status_code=500, detail="Errore nella richiesta API"),
        ):
            resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            assert resp.status_code == 200
            assert len(feedparser.parse(resp.text).entries) >= 3


@pytest.mark.asyncio(loop_scope="session")
class TestFeedCache:

    async def test_fresh_feed_served_from_cache(self, client: AsyncClient):
        token = await _setup_and_get_token(client)
        first = await _populate(client, token)

        with patch("routes.api.get_podcast_episodes") as mock_eps, \
             patch("routes.api.fetch_all_episodes") as mock_all:
            resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            assert resp.status_code == 200
            assert resp.text == first.text
            assert resp.headers["etag"] == first.headers["etag"]
            mock_eps.assert_not_called()
            mock_all.assert_not_called()

            not_modified = await client.get(
                f"/podcast/{PODCAST_ID}/rss/{token}",
                headers={"If-None-Match": first.headers["etag"]},
            )
            assert not_modified.status_code == 304
            mock_eps.assert_not_called()

    async def test_stale_podcast_bypasses_cache(self, client: AsyncClient):
        token = await _setup_and_get_token(client)
        await _populate(client, token)
        await _make_stale()

        recent = {"data": [_episode(7003, 3)]}
        with patch("routes.api.fetch_recent_episodes", return_value=recent) as mock_recent:
            resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            assert resp.status_code == 200
            mock_recent.assert_called_once()


class TestSchemaUpgrade:
    """Lo schema vecchio viene aggiornato senza cancellare dati."""

    def test_upgrade_keeps_rows_and_adds_columns(self):
        from database.database import _upgrade_schema

        path = os.path.join(tempfile.mkdtemp(prefix="ilpost_schema_"), "old.db")
        engine = create_engine(f"sqlite:///{path}")
        with engine.begin() as conn:
            # Schema vecchio: users senza oauth_sub e rss_token, episodes senza summary
            conn.execute(text(
                "CREATE TABLE users (id INTEGER PRIMARY KEY, username VARCHAR NOT NULL UNIQUE, "
                "email VARCHAR NOT NULL UNIQUE, password_hash VARCHAR, role VARCHAR NOT NULL, created_at DATETIME)"
            ))
            conn.execute(text(
                "INSERT INTO users (username, email, password_hash, role) VALUES "
                "('mario', 'm@example.com', 'hash', 'admin'), ('luigi', 'l@example.com', 'hash', 'user')"
            ))
            conn.execute(text(
                "CREATE TABLE podcasts (id INTEGER PRIMARY KEY, ilpost_id VARCHAR UNIQUE, title VARCHAR, "
                "description TEXT, image_url VARCHAR, author VARCHAR, share_url VARCHAR, slug VARCHAR, last_checked DATETIME)"
            ))
            conn.execute(text("INSERT INTO podcasts (ilpost_id, title) VALUES ('1', 'Vecchio')"))
            conn.execute(text(
                "CREATE TABLE episodes (id INTEGER PRIMARY KEY, ilpost_id VARCHAR NOT NULL UNIQUE, "
                "podcast_id INTEGER NOT NULL REFERENCES podcasts(id), title VARCHAR, description TEXT, "
                "description_verified BOOLEAN, audio_url VARCHAR, publication_date DATETIME, duration INTEGER)"
            ))
            conn.execute(text("INSERT INTO episodes (ilpost_id, podcast_id, title) VALUES ('10', 1, 'Ep')"))

        with engine.begin() as conn:
            _upgrade_schema(conn)

        with engine.connect() as conn:
            insp = inspect(conn)
            assert "favorites" in insp.get_table_names()
            user_cols = {c["name"] for c in insp.get_columns("users")}
            assert {"rss_token", "oauth_sub"} <= user_cols
            ep_cols = {c["name"] for c in insp.get_columns("episodes")}
            assert {"summary", "author", "image_url", "share_url", "slug", "episode_type"} <= ep_cols

            users = conn.execute(text("SELECT username, rss_token FROM users ORDER BY id")).fetchall()
            assert [u[0] for u in users] == ["mario", "luigi"]
            tokens = [u[1] for u in users]
            assert all(tokens) and len(set(tokens)) == 2

            assert conn.execute(text("SELECT title FROM podcasts")).scalar() == "Vecchio"
            assert conn.execute(text("SELECT title FROM episodes")).scalar() == "Ep"

            index_names = {i["name"] for i in insp.get_indexes("users")}
            assert "ix_users_rss_token" in index_names

        # Seconda esecuzione: nessun errore, nessun cambiamento
        with engine.begin() as conn:
            _upgrade_schema(conn)
        engine.dispose()
