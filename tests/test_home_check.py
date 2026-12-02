"""Test del controllo delle puntate nuove tramite la home podcast di Il Post.

- Una puntata nuova nella home aggiorna il feed subito, anche dentro i 15 minuti.
- Se la home non mostra novità il feed resta in cache fino a 60 minuti.
- Se la home non risponde vale il controllo a tempo di 15 minuti.
- Una puntata della home che non arriva non provoca una chiamata a ogni richiesta.
- La lettura della home è una sola per tutti i feed e tiene anche l'errore.
"""
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import feedparser
import pytest
from httpx import AsyncClient
from sqlalchemy import update

from tests.test_incremental_and_cache import PODCAST_ID, _episode, _populate
from tests.test_rss_integration import _setup_and_get_token


def _home(episode_id: int, day: int = 3) -> dict:
    """Lettura della home con l'ultima puntata del podcast di test."""
    return {
        PODCAST_ID: {
            "episode_id": str(episode_id),
            "date": datetime(2026, 4, day, 7, 0, tzinfo=timezone.utc),
        }
    }


async def _set_age(minutes: float):
    """Porta l'ultimo controllo del podcast a `minutes` minuti fa."""
    from database.database import AsyncSessionLocal
    from database.models import Podcast
    async with AsyncSessionLocal() as db:
        await db.execute(
            update(Podcast)
            .where(Podcast.ilpost_id == str(PODCAST_ID))
            .values(last_checked=datetime.now(timezone.utc) - timedelta(minutes=minutes))
        )
        await db.commit()


@pytest.mark.asyncio(loop_scope="session")
class TestHomeCheck:

    async def test_new_episode_in_home_updates_within_freshness(
        self, client: AsyncClient, home_unavailable
    ):
        token = await _setup_and_get_token(client)
        await _populate(client, token)
        await _set_age(5)  # dentro i 15 minuti: prima il feed restava vecchio

        home_unavailable.return_value = _home(7004, day=4)
        recent = {"data": [_episode(7004, 4), _episode(7003, 3)]}
        with patch("routes.api.fetch_recent_episodes", return_value=recent) as mock_recent:
            resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            assert resp.status_code == 200
            mock_recent.assert_called_once()

        titles = [e.title for e in feedparser.parse(resp.text).entries]
        assert "Episodio 7004" in titles

    async def test_no_news_in_home_keeps_cache_up_to_60_minutes(
        self, client: AsyncClient, home_unavailable
    ):
        token = await _setup_and_get_token(client)
        first = await _populate(client, token)
        home_unavailable.return_value = _home(7003)

        # Feed rigenerato una volta con la home disponibile (timbro a 60 minuti)
        await _set_age(30)
        with patch("routes.api.fetch_recent_episodes") as mock_recent:
            resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            assert resp.status_code == 200
            mock_recent.assert_not_called()

        # Richiesta successiva: dalla cache, senza toccare episodi né Il Post
        with patch("routes.api.get_podcast_episodes") as mock_eps, \
             patch("routes.api.fetch_recent_episodes") as mock_recent:
            again = await client.get(
                f"/podcast/{PODCAST_ID}/rss/{token}",
                headers={"If-None-Match": first.headers["etag"]},
            )
            assert again.status_code == 304
            mock_eps.assert_not_called()
            mock_recent.assert_not_called()

    async def test_home_available_still_refreshes_after_60_minutes(
        self, client: AsyncClient, home_unavailable
    ):
        token = await _setup_and_get_token(client)
        await _populate(client, token)
        await _set_age(61)
        home_unavailable.return_value = _home(7003)

        recent = {"data": [_episode(7003, 3)]}
        with patch("routes.api.fetch_recent_episodes", return_value=recent) as mock_recent:
            resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            assert resp.status_code == 200
            mock_recent.assert_called_once()

    async def test_home_unavailable_uses_15_minutes(
        self, client: AsyncClient, home_unavailable
    ):
        token = await _setup_and_get_token(client)
        await _populate(client, token)
        await _set_age(16)
        home_unavailable.return_value = None

        recent = {"data": [_episode(7003, 3)]}
        with patch("routes.api.fetch_recent_episodes", return_value=recent) as mock_recent:
            resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            assert resp.status_code == 200
            mock_recent.assert_called_once()

    async def test_podcast_missing_from_home_uses_15_minutes(
        self, client: AsyncClient, home_unavailable
    ):
        token = await _setup_and_get_token(client)
        await _populate(client, token)
        await _set_age(16)
        home_unavailable.return_value = {PODCAST_ID + 1: {"episode_id": "1", "date": None}}

        recent = {"data": [_episode(7003, 3)]}
        with patch("routes.api.fetch_recent_episodes", return_value=recent) as mock_recent:
            await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            mock_recent.assert_called_once()

    async def test_unknown_episode_not_refetched_within_a_minute(
        self, client: AsyncClient, home_unavailable
    ):
        token = await _setup_and_get_token(client)
        await _populate(client, token)  # last_checked = adesso
        home_unavailable.return_value = _home(9999)

        with patch("routes.api.fetch_recent_episodes") as mock_recent:
            resp = await client.get(f"/podcast/{PODCAST_ID}/rss/{token}")
            assert resp.status_code == 200
            mock_recent.assert_not_called()


class TestParseHome:

    def test_latest_episode_per_podcast_across_sections(self):
        from api_client import _parse_bff_latest

        data = {
            "data": [
                {"key": "evidenza", "data": [
                    {"id": 1, "date": "2026-12-01T08:00:00+01:00", "parent": {"id": 10}},
                ]},
                {"key": "settimana", "data": [
                    {"id": 2, "date": "2026-12-02T08:18:34+01:00", "parent": {"id": 10}},
                    {"id": 3, "date": "2026-11-20T10:00:00+01:00", "parent": {"id": 20}},
                    {"id": 4, "parent": {"id": 30}},
                    {"date": "2026-12-02T08:00:00+01:00", "parent": {"id": 40}},
                    {"id": 5, "date": "2026-12-02T08:00:00+01:00"},
                    "non un episodio",
                ]},
                {"key": "senza dati"},
            ]
        }
        latest = _parse_bff_latest(data)
        assert latest[10]["episode_id"] == "2"
        assert latest[20]["episode_id"] == "3"
        assert latest[30] == {"episode_id": "4", "date": None}
        assert 40 not in latest
        assert set(latest) == {10, 20, 30}


@pytest.mark.asyncio(loop_scope="session")
class TestHomeReadCache:

    async def test_one_call_shared_and_error_remembered(self):
        import api_client

        response = MagicMock()
        response.raise_for_status = MagicMock()
        response.json = MagicMock(return_value={"data": [{"data": [
            {"id": 2, "date": "2026-12-02T08:18:34+01:00", "parent": {"id": 10}},
        ]}]})
        http = MagicMock()
        http.get = AsyncMock(return_value=response)

        api_client.clear_latest_episodes_cache()
        with patch("api_client.get_async_client", AsyncMock(return_value=http)), \
             patch("api_client.get_auth_headers", return_value={}), \
             patch("api_client.api_rate_limiter.wait", AsyncMock()):
            first = await api_client.get_latest_episodes()
            second = await api_client.get_latest_episodes()
            assert first[10]["episode_id"] == "2"
            assert second is first
            assert http.get.await_count == 1

            api_client.clear_latest_episodes_cache()
            http.get = AsyncMock(side_effect=RuntimeError("rete giù"))
            assert await api_client.get_latest_episodes() is None
            assert await api_client.get_latest_episodes() is None
            assert http.get.await_count == 1
        api_client.clear_latest_episodes_cache()
