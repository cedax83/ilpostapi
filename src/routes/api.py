import hashlib
from datetime import datetime, timedelta, timezone

from cachetools import TTLCache

from fastapi import APIRouter, HTTPException, Request, Depends, Path
from fastapi.responses import JSONResponse, Response
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import select

from api_client import (
    fetch_podcasts,
    fetch_episodes,
    fetch_episodes_batch,
    fetch_all_episodes,
    fetch_recent_episodes,
    fetch_episode_details,
    check_updates_from_bff,
    get_latest_episodes,
    clear_all_caches,
    clear_episodes_cache,
)
from auth import clear_token_cache
from auth_dependencies import require_auth
from database import get_db, Podcast, Episode
from database.operations import (
    get_or_create_podcast,
    get_podcast_by_ilpost_id,
    update_podcast_check_time,
    get_podcast_episodes,
    save_episodes,
)
from database.user_operations import get_user_by_rss_token
from database.favorite_operations import get_user_favorites, add_favorite, remove_favorite
from feeds import rss_generator
from helpers import clean_html_text, format_duration
from utils.logging import get_logger
from utils.rate_limiter import api_rate_limiter

logger = get_logger(__name__)

router = APIRouter()


def serialize_episode(episode) -> dict:
    """Serializza un episodio del database in un dizionario."""
    return {
        "id": episode.id,
        "ilpost_id": episode.ilpost_id,
        "title": episode.title,
        "description": episode.description,
        "audio_url": episode.audio_url,
        "date": (
            episode.publication_date.isoformat()
            if episode.publication_date
            else None
        ),
        "duration": (
            episode.duration * 1000 if episode.duration else None
        ),
    }


def serialize_episode_full(episode) -> dict:
    """Serializza un episodio con tutti i campi per i template."""
    return {
        "id": episode.id,
        "ilpost_id": episode.ilpost_id,
        "title": clean_html_text(episode.title),
        "description": clean_html_text(episode.description),
        "content_html": episode.description,
        "episode_raw_url": episode.audio_url,
        "audio_url": episode.audio_url,
        "date": (
            episode.publication_date.isoformat()
            if episode.publication_date
            else None
        ),
        "milliseconds": episode.duration * 1000 if episode.duration else None,
        "duration": format_duration(
            episode.duration * 1000 if episode.duration else None
        ),
    }


# --- JSON API Endpoints ---


@router.get("/podcasts", description="Returns a list of podcasts.")
async def get_podcasts(page: int = 1, hits: int = 50, user=Depends(require_auth)):
    try:
        return await fetch_podcasts(page, hits)
    except HTTPException as e:
        return JSONResponse(content={"detail": e.detail}, status_code=e.status_code)


@router.get(
    "/podcasts/search",
    description="Searches for podcasts by title using fuzzy matching.",
)
async def search_podcasts(query: str, request: Request, user=Depends(require_auth)):
    from difflib import get_close_matches

    podcasts = await fetch_podcasts()
    base_url = request.base_url
    titles = [podcast["title"] for podcast in podcasts["data"]]
    matches = get_close_matches(query, titles, n=1, cutoff=0.2)

    if matches:
        matched_title = matches[0]
        matching_podcast = next(
            (p for p in podcasts["data"] if p["title"] == matched_title), None
        )
        if matching_podcast:
            podcast_id = matching_podcast["id"]
            episode = await fetch_episodes(podcast_id=podcast_id)
            return {
                "podcast_id": podcast_id,
                "podcast_title": matching_podcast["title"],
                "episode_title": episode["data"][0]["title"],
                "last_episode_url": episode["data"][0]["episode_raw_url"],
                "podcast_api": f"{base_url}podcast/{podcast_id}/last",
            }

    return JSONResponse(
        content={"message": "No matching podcast found"}, status_code=404
    )


@router.get(
    "/podcast/{podcast_id}",
    description="Returns details of a specific podcast by its ID.",
)
async def get_podcast_detail(
    podcast_id: int = Path(..., description="The ID of the podcast"),
    page: int = 1,
    hits: int = 1,
    _user=Depends(require_auth),
):
    try:
        return await fetch_episodes(podcast_id, page, hits)
    except HTTPException as e:
        return JSONResponse(content={"detail": e.detail}, status_code=e.status_code)


@router.get(
    "/podcast/{podcast_id}/last",
    description="Returns the last episode of a specific podcast.",
)
@router.get(
    "/podcast/{podcast_id}/lastepisode",
    description="Returns the last episode of a specific podcast.",
)
async def get_last_episode(
    podcast_id: int = Path(..., description="The ID of the podcast"),
    _user=Depends(require_auth),
):
    try:
        episode = await fetch_episodes(podcast_id=podcast_id)
        return episode["data"][0]
    except HTTPException as e:
        return JSONResponse(content={"detail": e.detail}, status_code=e.status_code)


@router.get("/healthz", description="Liveness probe: verifica che l'app sia viva e il DB raggiungibile.")
async def liveness(db: AsyncSession = Depends(get_db)):
    """Kubernetes liveness probe. Fallisce se il DB non risponde."""
    checks = {}
    healthy = True

    # Check database connectivity
    try:
        result = await db.execute(select(Podcast).limit(1))
        checks["database"] = "ok"
    except Exception as e:
        checks["database"] = f"error: {e}"
        healthy = False

    status_code = 200 if healthy else 503
    return JSONResponse(
        content={"status": "ok" if healthy else "unhealthy", "checks": checks},
        status_code=status_code,
    )


@router.get("/readyz", description="Readiness probe: verifica che l'app possa servire traffico.")
async def readiness(db: AsyncSession = Depends(get_db)):
    """Kubernetes readiness probe. Fallisce se DB o API esterna non sono raggiungibili."""
    checks = {}
    ready = True

    # Check database
    try:
        result = await db.execute(select(Podcast).limit(1))
        checks["database"] = "ok"
    except Exception as e:
        checks["database"] = f"error: {e}"
        ready = False

    # Check auth token (verifica che l'API esterna sia raggiungibile)
    try:
        from auth import get_token
        token = get_token()
        checks["auth"] = "ok" if token else "error: no token"
        if not token:
            ready = False
    except Exception as e:
        checks["auth"] = f"error: {e}"
        ready = False

    status_code = 200 if ready else 503
    return JSONResponse(
        content={"status": "ready" if ready else "not_ready", "checks": checks},
        status_code=status_code,
    )


@router.get("/healthcheck", description="Legacy health check, use /healthz or /readyz instead.")
async def healthcheck():
    return {"status": "ok"}


@router.get("/clear-cache")
async def clear_cache(_user=Depends(require_auth)):
    """Pulisce tutte le cache."""
    clear_all_caches()
    clear_token_cache()
    invalidate_rss_cache()
    return {"message": "Cache pulita con successo"}


@router.get("/api/podcast/{podcast_id}/episodes")
async def get_podcast_episodes_json(
    podcast_id: int = Path(...),
    per_page: int = 100,
    _user=Depends(require_auth),
    db: AsyncSession = Depends(get_db),
):
    try:
        episodes, needs_update = await get_podcast_episodes(db, podcast_id)

        if needs_update:
            await api_rate_limiter.wait()
            response = await _fetch_episodes_for_update(podcast_id, episodes)
            podcast_data = response.get("data", [])

            if not podcast_data:
                raise HTTPException(
                    status_code=404,
                    detail="Nessun episodio trovato per questo podcast",
                )

            podcast = await get_or_create_podcast(
                db, str(podcast_id), podcast_data[0]
            )
            if not podcast:
                raise HTTPException(
                    status_code=404,
                    detail="Impossibile creare o recuperare il podcast",
                )

            await save_episodes(db, podcast, podcast_data)
            await update_podcast_check_time(db, podcast)
            episodes, _ = await get_podcast_episodes(db, podcast.id)

        if not episodes:
            return {"data": []}

        episodes.sort(
            key=lambda x: x.publication_date or datetime.min, reverse=True
        )
        return {"data": [serialize_episode(ep) for ep in episodes[:per_page]]}
    except Exception as e:
        logger.error(f"Errore episodi podcast {podcast_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/api/podcast/{podcast_id}/episode/{episode_id}/description")
async def get_episode_description(
    podcast_id: int = Path(...),
    episode_id: str = Path(...),
    _user=Depends(require_auth),
    db: AsyncSession = Depends(get_db),
):
    try:
        stmt = select(Episode).where(Episode.ilpost_id == episode_id)
        result = await db.execute(stmt)
        episode = result.scalar_one_or_none()

        if episode and episode.description:
            return {
                "description": clean_html_text(episode.description),
                "content_html": episode.description,
            }

        await api_rate_limiter.wait()
        episode_details = await fetch_episode_details(
            podcast_id, int(episode_id)
        )
        if episode_details:
            episode_data = episode_details.get("data", {})
            description = episode_data.get("content_html", "") or episode_data.get(
                "summary", ""
            )

            # Salva nel DB se abbiamo i dettagli
            if episode and description:
                episode.description = description
                episode.description_verified = True
                await db.commit()

            return {
                "description": clean_html_text(description),
                "content_html": description,
            }

        return {"description": "", "content_html": ""}
    except Exception as e:
        logger.error(f"Errore descrizione episodio {episode_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/api/podcast/{podcast_id}/episode/{episode_id}/refresh")
async def refresh_episode(
    podcast_id: int = Path(...),
    episode_id: str = Path(...),
    _user=Depends(require_auth),
    db: AsyncSession = Depends(get_db),
):
    try:
        stmt = select(Episode).where(Episode.ilpost_id == episode_id)
        result = await db.execute(stmt)
        episode = result.scalar_one_or_none()

        if episode:
            episode.description_verified = False
            await db.commit()

        await api_rate_limiter.wait()
        episode_details = await fetch_episode_details(
            podcast_id, int(episode_id)
        )

        if not episode_details:
            raise HTTPException(status_code=404, detail="Episodio non trovato")

        # Aggiorna nel DB
        if episode and "data" in episode_details:
            ep_data = episode_details["data"]
            episode.title = ep_data.get("title", episode.title)
            episode.description = ep_data.get("content_html", "") or ep_data.get(
                "summary", episode.description
            )
            episode.description_verified = True
            episode.audio_url = ep_data.get("episode_raw_url", episode.audio_url)
            await db.commit()
            invalidate_rss_cache(podcast_id)

        return {"message": "Episodio aggiornato con successo"}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Errore refresh episodio {episode_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/api/podcast/{podcast_id}/update", response_class=JSONResponse)
async def update_podcast(
    podcast_id: int = Path(...),
    _user=Depends(require_auth),
    db: AsyncSession = Depends(get_db),
):
    try:
        stmt = select(Podcast).where(Podcast.ilpost_id == str(podcast_id))
        result = await db.execute(stmt)
        podcast = result.scalar_one_or_none()

        if podcast:
            podcast.last_checked = None
            await db.commit()

        await api_rate_limiter.wait()
        response = await fetch_all_episodes(podcast_id, batch_size=500)

        if not response or "data" not in response:
            raise HTTPException(
                status_code=404,
                detail="Nessun episodio trovato per questo podcast",
            )

        podcast_data = response["data"]
        podcast = await get_or_create_podcast(
            db, str(podcast_id), podcast_data[0]
        )
        if not podcast:
            raise HTTPException(
                status_code=404,
                detail="Impossibile creare o recuperare il podcast",
            )

        await save_episodes(db, podcast, podcast_data)
        await update_podcast_check_time(db, podcast)
        invalidate_rss_cache(podcast_id)
        episodes, _ = await get_podcast_episodes(db, podcast_id)

        episodes.sort(
            key=lambda x: x.publication_date or datetime.min, reverse=True
        )

        return JSONResponse({
            "success": True,
            "episodes": [serialize_episode_full(ep) for ep in episodes],
        })
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Errore aggiornamento podcast {podcast_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/api/podcasts/update", response_class=JSONResponse)
async def update_podcasts_directory(_user=Depends(require_auth), db: AsyncSession = Depends(get_db)):
    try:
        from routes.web import update_podcast_directory_cache, _directory_cache

        success = await update_podcast_directory_cache()
        if not success:
            raise HTTPException(
                status_code=500,
                detail="Error updating podcast directory",
            )

        cached_data = _directory_cache.get("directory", [])
        return JSONResponse({"success": True, "podcasts": cached_data})
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Errore aggiornamento directory: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


# --- Favorites API ---


@router.get("/api/favorites")
async def get_favorites(user=Depends(require_auth), db: AsyncSession = Depends(get_db)):
    favorites = await get_user_favorites(db, user.id)
    return {"favorites": favorites}


@router.post("/api/favorites/{podcast_id}")
async def toggle_favorite(
    podcast_id: int = Path(...),
    user=Depends(require_auth),
    db: AsyncSession = Depends(get_db),
):
    favorites = await get_user_favorites(db, user.id)
    if podcast_id in favorites:
        await remove_favorite(db, user.id, podcast_id)
        return {"favorited": False}
    else:
        await add_favorite(db, user.id, podcast_id)
        return {"favorited": True}


@router.get("/api/opml/{token}")
async def get_opml(
    request: Request,
    token: str = Path(...),
    favorites_only: bool = False,
    db: AsyncSession = Depends(get_db),
):
    """Genera file OPML con i podcast. Autenticazione via token RSS."""
    user = await get_user_by_rss_token(db, token)
    if not user:
        raise HTTPException(status_code=403, detail="Token non valido")

    podcasts_data = await fetch_podcasts(page=1, hits=100)
    podcast_list = podcasts_data.get("data", [])

    if favorites_only:
        favorites = await get_user_favorites(db, user.id)
        podcast_list = [p for p in podcast_list if p["id"] in favorites]

    base_url = str(request.base_url).rstrip("/")
    opml = _generate_opml(podcast_list, token, favorites_only, base_url)
    return Response(
        content=opml,
        media_type="application/xml",
        headers={"Content-Disposition": f"attachment; filename=ilpost-podcasts{'_preferiti' if favorites_only else ''}.opml"},
    )


def _generate_opml(podcasts: list, token: str, favorites_only: bool, base_url: str = "") -> str:
    """Genera un file OPML con i podcast."""
    from xml.sax.saxutils import escape

    base = base_url.rstrip("/")
    title = "ilPost Podcasts - Preferiti" if favorites_only else "ilPost Podcasts"

    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<opml version="2.0">',
        '  <head>',
        f'    <title>{escape(title)}</title>',
        '  </head>',
        '  <body>',
        f'    <outline text="{escape(title)}">',
    ]

    for p in podcasts:
        rss_url = f"{base}/podcast/{p['id']}/rss/{token}"
        lines.append(
            f'      <outline type="rss" text="{escape(p["title"])}" '
            f'title="{escape(p["title"])}" xmlUrl="{escape(rss_url)}" />'
        )

    lines += [
        '    </outline>',
        '  </body>',
        '</opml>',
    ]

    return "\n".join(lines)


# --- Feed Endpoints ---


RECENT_EPISODES_HITS = 50
# Dopo quanto un podcast si riscarica da Il Post comunque:
# - FRESHNESS se la home podcast non risponde (unico controllo, come prima);
# - FRESHNESS_WITH_HOME se la home risponde: le puntate nuove le segnala lei,
#   il controllo a tempo serve solo per titoli e descrizioni corretti.
FRESHNESS = timedelta(minutes=15)
FRESHNESS_WITH_HOME = timedelta(minutes=60)
# Intervallo minimo tra due aggiornamenti chiesti dalla home dello stesso
# podcast: evita una chiamata a ogni richiesta se la puntata indicata dalla
# home non compare tra gli episodi recenti.
HOME_MIN_INTERVAL = timedelta(minutes=1)

# Feed già generati: chiave (podcast_id, URL richiesto), valore con il
# timbro last_checked del podcast. Il feed resta valido finché il podcast
# non viene aggiornato (last_checked cambia) o la voce non viene invalidata.
_rss_cache = TTLCache(maxsize=64, ttl=24 * 60 * 60)


def invalidate_rss_cache(podcast_id: int | None = None) -> None:
    """Toglie dalla cache i feed di un podcast (o tutti)."""
    if podcast_id is None:
        _rss_cache.clear()
        return
    for key in [k for k in _rss_cache.keys() if k[0] == podcast_id]:
        _rss_cache.pop(key, None)


def _last_checked_utc(podcast) -> datetime | None:
    last_checked = getattr(podcast, "last_checked", None)
    if not isinstance(last_checked, datetime):
        return None
    if last_checked.tzinfo is None:
        last_checked = last_checked.replace(tzinfo=timezone.utc)
    return last_checked


def _fresh_stamp(podcast, max_age: timedelta = FRESHNESS) -> str | None:
    """Timbro del podcast se è stato aggiornato da meno di max_age."""
    last_checked = _last_checked_utc(podcast)
    if last_checked is None:
        return None
    if datetime.now(timezone.utc) - last_checked > max_age:
        return None
    return last_checked.isoformat()


async def _home_check(podcast_id: int, podcast, db: AsyncSession) -> tuple[timedelta, bool]:
    """Usa la home podcast di Il Post per decidere se aggiornare il podcast.

    Restituisce (max_age, force):
    - home non disponibile o podcast assente dalla home: (FRESHNESS, False),
      cioè il controllo a tempo di prima;
    - home disponibile: (FRESHNESS_WITH_HOME, force), con force True se la
      home mostra una puntata che non è in archivio.
    """
    if podcast is None:
        return FRESHNESS, False

    latest = await get_latest_episodes()
    entry = (latest or {}).get(int(podcast_id))
    if not entry:
        return FRESHNESS, False

    result = await db.execute(
        select(Episode.id).where(Episode.ilpost_id == entry["episode_id"]).limit(1)
    )
    if result.scalar_one_or_none() is not None:
        return FRESHNESS_WITH_HOME, False

    last_checked = _last_checked_utc(podcast)
    if last_checked and datetime.now(timezone.utc) - last_checked < HOME_MIN_INTERVAL:
        return FRESHNESS_WITH_HOME, False

    logger.info(
        f"Podcast {podcast_id}: la home mostra l'episodio {entry['episode_id']}, "
        "non in archivio, aggiorno"
    )
    return FRESHNESS_WITH_HOME, True


async def _fetch_episodes_for_update(podcast_id: int, known_episodes) -> dict:
    """Scarica da Il Post solo quello che serve per aggiornare un podcast.

    - Podcast nuovo (nessun episodio in archivio): elenco completo.
    - Podcast già in archivio: solo gli ultimi RECENT_EPISODES_HITS episodi.
      Se sono tutti nuovi potrebbe esserci un buco (podcast non aggiornato
      da molto): in quel caso si torna all'elenco completo.
    """
    if not known_episodes:
        return await fetch_all_episodes(podcast_id)

    recent = await fetch_recent_episodes(podcast_id, hits=RECENT_EPISODES_HITS)
    data = (recent or {}).get("data") or []
    known_ids = {str(ep.ilpost_id) for ep in known_episodes}
    new = [ep for ep in data if str(ep.get("id")) not in known_ids]

    if data and len(new) == len(data) and len(data) >= RECENT_EPISODES_HITS:
        logger.info(
            f"Podcast {podcast_id}: {len(new)} episodi nuovi su {len(data)}, "
            "possibile buco, scarico l'elenco completo"
        )
        clear_episodes_cache(podcast_id)
        return await fetch_all_episodes(podcast_id)

    logger.info(
        f"Aggiornamento incrementale podcast {podcast_id}: "
        f"{len(new)} nuovi su {len(data)} recenti"
    )
    return {"data": data}


def _rss_response(request: Request, cached: dict) -> Response:
    """Risposta HTTP per un feed già generato, con GET condizionale."""
    etag = cached["etag"]
    last_modified = cached["last_modified"]

    if request.headers.get("if-none-match", "") == etag:
        return Response(status_code=304, headers={"ETag": etag})

    if last_modified and request.headers.get("if-modified-since", "") == last_modified:
        return Response(
            status_code=304,
            headers={"ETag": etag, "Last-Modified": last_modified},
        )

    headers = {"ETag": etag, "Cache-Control": "public, max-age=300"}
    if last_modified:
        headers["Last-Modified"] = last_modified
    return Response(
        content=cached["feed"],
        media_type="application/rss+xml",
        headers=headers,
    )


async def _generate_rss(podcast_id: int, request: Request, db: AsyncSession):
    try:
        self_url = str(request.url)
        cache_key = (podcast_id, self_url)

        # La home podcast di Il Post dice se c'è una puntata nuova (force)
        # e quanto a lungo vale l'ultimo controllo (max_age).
        known_podcast = await get_podcast_by_ilpost_id(db, str(podcast_id))
        max_age, force = await _home_check(podcast_id, known_podcast, db)

        # Percorso veloce: niente puntate nuove e feed già pronto.
        # Non carica gli episodi dal DB e non rigenera l'XML (anche per il 304).
        stamp = _fresh_stamp(known_podcast, max_age)
        if stamp and not force:
            cached = _rss_cache.get(cache_key)
            if cached and cached["stamp"] == stamp:
                return _rss_response(request, cached)

        episodes, needs_update = await get_podcast_episodes(
            db, podcast_id, needs_update=force, max_age=max_age
        )

        if needs_update or not episodes:
            # Invalidate api_client cache for this podcast to avoid stale data
            clear_episodes_cache(podcast_id)
            await api_rate_limiter.wait()
            try:
                api_episodes = await _fetch_episodes_for_update(podcast_id, episodes)
            except HTTPException as e:
                if not episodes:
                    raise
                # Il Post non risponde: meglio il feed dall'archivio che un errore
                logger.warning(
                    f"Aggiornamento podcast {podcast_id} non riuscito ({e.detail}), "
                    "uso gli episodi in archivio"
                )
                api_episodes = {"data": []}

            if api_episodes.get("data"):
                db_podcast = await get_or_create_podcast(
                    db, str(podcast_id), api_episodes["data"][0]
                )
                if not db_podcast:
                    raise HTTPException(
                        status_code=404,
                        detail="Impossibile creare o recuperare il podcast",
                    )

                await save_episodes(db, db_podcast, api_episodes["data"])
                await update_podcast_check_time(db, db_podcast)
                episodes, _ = await get_podcast_episodes(db, podcast_id)
            elif not episodes:
                raise HTTPException(
                    status_code=404, detail="Podcast non trovato"
                )

        # Sort episodes by publication date (newest first) for the RSS feed
        def _sort_date(ep):
            dt = ep.publication_date
            if dt is None:
                return datetime.min.replace(tzinfo=timezone.utc)
            if dt.tzinfo is None:
                return dt.replace(tzinfo=timezone.utc)
            return dt

        episodes.sort(key=_sort_date, reverse=True)

        # Recupera info podcast dal DB (salvate da get_or_create_podcast)
        db_podcast = await get_podcast_by_ilpost_id(db, str(podcast_id))
        if not db_podcast:
            raise HTTPException(status_code=404, detail="Podcast non trovato")

        # Aggiorna descrizioni non verificate in batch
        episodes_to_update = [
            ep for ep in episodes if not ep.description_verified
        ]
        if episodes_to_update:
            total = len(episodes_to_update)
            logger.info(
                f"Aggiornamento {total} descrizioni per '{db_podcast.title}'"
            )
            ep_ids = [int(ep.ilpost_id) for ep in episodes_to_update]
            try:
                await api_rate_limiter.wait()
                batch_result = await fetch_episodes_batch(ep_ids)
                if batch_result and "data" in batch_result:
                    # Mappa i risultati per ID
                    details_map = {
                        ep["id"]: ep for ep in batch_result["data"]
                    }
                    for episode in episodes_to_update:
                        ep_data = details_map.get(int(episode.ilpost_id))
                        if ep_data:
                            episode.description = ep_data.get(
                                "content_html", ""
                            ) or ep_data.get("description", "")
                            episode.description_verified = True
                    await db.commit()
            except Exception as e:
                logger.error(
                    f"Errore batch descrizioni ({total} episodi): {e}"
                )

        episodes_data = {
            "data": [
                {
                    "id": ep.id,
                    "title": ep.title,
                    "description": ep.description,
                    "content_html": ep.description,
                    "summary": getattr(ep, "summary", "") or "",
                    "episode_raw_url": ep.audio_url,
                    "author": getattr(ep, "author", "") or "",
                    "image": getattr(ep, "image_url", "") or "",
                    "share_url": getattr(ep, "share_url", "") or "",
                    "slug": getattr(ep, "slug", "") or "",
                    "episode_type": getattr(ep, "episode_type", "full") or "full",
                    "date": (
                        ep.publication_date.isoformat()
                        if ep.publication_date
                        else None
                    ),
                    "milliseconds": (
                        ep.duration * 1000 if ep.duration else None
                    ),
                }
                for ep in episodes
            ]
        }

        podcast_data = {
            "id": podcast_id,
            "title": db_podcast.title,
            "description": db_podcast.description,
            "author": db_podcast.author,
            "image": db_podcast.image_url,
            "share_url": db_podcast.share_url or "",
            "slug": db_podcast.slug or "",
        }

        request_base_url = str(request.base_url).rstrip("/")
        rss_feed = rss_generator.generate_feed(
            podcast_data, episodes_data, request_base_url, self_url=self_url
        )

        # Calcola ETag dal contenuto del feed
        etag = '"' + hashlib.md5(rss_feed.encode()).hexdigest() + '"'

        # Determina Last-Modified dall'episodio più recente
        last_modified = None
        if episodes:
            def _to_utc(dt):
                """Normalizza datetime a UTC aware per confronto sicuro."""
                if dt.tzinfo is None:
                    return dt.replace(tzinfo=timezone.utc)
                return dt.astimezone(timezone.utc)

            latest = max(
                (_to_utc(ep.publication_date) for ep in episodes if ep.publication_date),
                default=None,
            )
            if latest:
                last_modified = latest.strftime("%a, %d %b %Y %H:%M:%S GMT")

        cached = {
            "feed": rss_feed,
            "etag": etag,
            "last_modified": last_modified,
            "stamp": _fresh_stamp(db_podcast, max_age),
        }
        if cached["stamp"]:
            _rss_cache[cache_key] = cached

        return _rss_response(request, cached)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Errore generazione RSS: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


# --- Authenticated feed routes (session auth) ---

@router.get("/podcast/{podcast_id}/rss")
async def get_podcast_rss(
    podcast_id: int = Path(...),
    request: Request = None,
    _user=Depends(require_auth),
    db: AsyncSession = Depends(get_db),
):
    return await _generate_rss(podcast_id, request, db)


# --- Token-authenticated feed routes (for RSS readers) ---

@router.get("/podcast/{podcast_id}/rss/{token}")
async def get_podcast_rss_token(
    podcast_id: int = Path(...),
    token: str = Path(...),
    request: Request = None,
    db: AsyncSession = Depends(get_db),
):
    user = await get_user_by_rss_token(db, token)
    if not user:
        raise HTTPException(status_code=403, detail="Token non valido")
    return await _generate_rss(podcast_id, request, db)


