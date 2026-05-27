#!/usr/bin/env python3
"""
Spotify Lyrics Batch Scraper — Production Pipeline
===================================================

Processes 1000+ tracks with:
  • Robust lyrics fetching from local Docker API
  • Optional Spotify API metadata enrichment
  • Retry logic with exponential backoff
  • Checkpoint / resume support
  • Parallel or sequential processing
  • Structured JSON + CSV output

Usage:
    python scrape_lyrics.py                        # sequential, default input
    python scrape_lyrics.py --parallel              # parallel with 5 workers
    python scrape_lyrics.py -i my_tracks.csv        # custom input file
    python scrape_lyrics.py --parallel --workers 10  # 10 parallel workers
    python scrape_lyrics.py --max-tracks 200         # limit tracks per run
"""

import csv
import html
import json
import logging
import os
import re
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Tuple

import requests
from tqdm import tqdm

try:
    from langdetect import DetectorFactory, detect
    DetectorFactory.seed = 0
    _LANGDETECT_AVAILABLE = True
except Exception:
    detect = None
    _LANGDETECT_AVAILABLE = False

# ═══════════════════════════════════════════════════════════════════════════
#  CONFIGURATION
# ═══════════════════════════════════════════════════════════════════════════

# Load .env manually (no extra dependency needed)
_env_path = Path(__file__).parent / ".env"
if _env_path.exists():
    with open(_env_path) as _f:
        for _line in _f:
            _line = _line.strip()
            if _line and not _line.startswith("#") and "=" in _line:
                _key, _, _val = _line.partition("=")
                os.environ.setdefault(_key.strip(), _val.strip())

# ── Lyrics API (local Docker container) ──────────────────────────────────
LYRICS_API_BASE: str = os.getenv("LYRICS_API_BASE", "http://localhost:8080")

# ── Spotify Web API (optional — for metadata enrichment) ────────────────
SPOTIFY_CLIENT_ID: str = os.getenv("SPOTIFY_CLIENT_ID", "")
SPOTIFY_CLIENT_SECRET: str = os.getenv("SPOTIFY_CLIENT_SECRET", "")
SPOTIFY_API_BASE: str = "https://api.spotify.com/v1"
SPOTIFY_TOKEN_URL: str = "https://accounts.spotify.com/api/token"
SPOTIFY_OEMBED_URL: str = "https://open.spotify.com/oembed"
ALLOW_OEMBED_FALLBACK: bool = os.getenv("ALLOW_OEMBED_FALLBACK", "true").lower() in {
    "1", "true", "yes"
}
SPOTIFY_OEMBED_DELAY: float = float(os.getenv("SPOTIFY_OEMBED_DELAY", "0.2"))
SPOTIFY_TRACK_PAGE_DELAY: float = float(os.getenv("SPOTIFY_TRACK_PAGE_DELAY", "0.2"))
SPOTIFY_HTTP_USER_AGENT: str = os.getenv(
    "SPOTIFY_HTTP_USER_AGENT",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
)
ALLOW_MUSICBRAINZ_FALLBACK: bool = os.getenv("ALLOW_MUSICBRAINZ_FALLBACK", "true").lower() in {
    "1", "true", "yes"
}
MUSICBRAINZ_DELAY: float = float(os.getenv("MUSICBRAINZ_DELAY", "1.0"))
MUSICBRAINZ_MIN_SCORE: int = int(os.getenv("MUSICBRAINZ_MIN_SCORE", "85"))
MUSICBRAINZ_USER_AGENT: str = os.getenv(
    "MUSICBRAINZ_USER_AGENT",
    "spotify-lyrics-scraper/1.0 (example@example.com)",
)

# ── Processing ───────────────────────────────────────────────────────────
CHECKPOINT_EVERY: int = int(os.getenv("CHECKPOINT_EVERY", "25"))
REQUEST_TIMEOUT: int = int(os.getenv("REQUEST_TIMEOUT", "10"))
RETRY_COUNT: int = int(os.getenv("RETRY_COUNT", "2"))
RETRY_DELAY: float = float(os.getenv("RETRY_DELAY", "2.0"))
RATE_LIMIT_DELAY: float = float(os.getenv("RATE_LIMIT_DELAY", "1.0"))
RETRY_429_DELAY: float = float(os.getenv("RETRY_429_DELAY", "3.0"))
RETRY_429_MAX_WAIT: float = float(os.getenv("RETRY_429_MAX_WAIT", "10.0"))
MAX_TRACK_TIME: float = float(os.getenv("MAX_TRACK_TIME", "20.0"))
DEFAULT_WORKERS: int = int(os.getenv("MAX_WORKERS", "5"))
# Max number of tracks to scrape in one run. 0 means no limit.
MAX_TRACKS: int = int(os.getenv("MAX_TRACKS", os.getenv("TARGET_COUNT", "0")))
IDLE_SLEEP_SECONDS: float = float(os.getenv("IDLE_SLEEP_SECONDS", "3.0"))
MAX_IDLE_LOOPS: int = int(os.getenv("MAX_IDLE_LOOPS", "20"))
RELOAD_TRACKS_EVERY: int = int(os.getenv("RELOAD_TRACKS_EVERY", "50"))
ALLOW_DUPLICATES: bool = os.getenv("ALLOW_DUPLICATES", "false").lower() in {"1", "true", "yes"}
OUTPUT_BASENAME: str = os.getenv("OUTPUT_BASENAME", "dataset")
AGGREGATE_CSV: Path = Path(os.getenv("AGGREGATE_CSV", "output/results.csv"))
OUTPUT_MANIFEST: Path = Path(os.getenv("OUTPUT_MANIFEST", "output/manifest.json"))
LANG_DETECT_MIN_CHARS: int = int(os.getenv("LANG_DETECT_MIN_CHARS", "200"))
METADATA_DEBUG: bool = os.getenv("METADATA_DEBUG", "false").lower() in {"1", "true", "yes"}

# ── Paths ────────────────────────────────────────────────────────────────
OUTPUT_DIR = Path("output")
INPUT_CSV = Path("tracks.csv")
EXTRA_INPUT_CSV = Path(os.getenv("EXTRA_TRACKS_FILE", "tracks_extra.csv"))

# ── Logging ──────────────────────────────────────────────────────────────
LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s │ %(levelname)-7s │ %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("spotify-scraper")

TIMESTAMP_REGEX = re.compile(r"\[\d{2}:\d{2}(?:\.\d{2})?\]")
MULTI_SPACE_REGEX = re.compile(r"[ \t]+")
PLACEHOLDER_VALUES = {"title", "artist", "unknown", "n/a", "na", "-"}


# ═══════════════════════════════════════════════════════════════════════════
#  ADAPTIVE RATE LIMITER
# ═══════════════════════════════════════════════════════════════════════════

class AdaptiveRateLimiter:
    """
    Tracks recent request outcomes and dynamically adjusts the inter-request
    delay to avoid triggering HTTP 429 rate limits.

    When 429 responses exceed a threshold, the delay is doubled.
    When success ratio improves, the delay is gradually reduced.
    """

    def __init__(
        self,
        base_delay: float = RATE_LIMIT_DELAY,
        min_delay: float = 0.5,
        max_delay: float = 10.0,
        window_size: int = 20,
        throttle_threshold: float = 0.25,
    ) -> None:
        self.base_delay = base_delay
        self.current_delay = base_delay
        self.min_delay = min_delay
        self.max_delay = max_delay
        self.window_size = window_size
        self.throttle_threshold = throttle_threshold
        self._history: Deque[bool] = deque(maxlen=window_size)  # True = 429
        self._consecutive_ok: int = 0

    def record_success(self) -> None:
        """Record a successful (non-429) response."""
        self._history.append(False)
        self._consecutive_ok += 1
        # Gradually reduce delay after 10 consecutive successes
        if self._consecutive_ok >= 10 and self.current_delay > self.base_delay:
            self.current_delay = max(self.base_delay, self.current_delay * 0.85)
            self._consecutive_ok = 0
            log.debug(f"Rate limiter: delay reduced to {self.current_delay:.2f}s")

    def record_rate_limit(self) -> None:
        """Record a 429 response."""
        self._history.append(True)
        self._consecutive_ok = 0
        # Check if we need to throttle
        if len(self._history) >= 5:
            ratio = sum(self._history) / len(self._history)
            if ratio >= self.throttle_threshold:
                old = self.current_delay
                self.current_delay = min(self.max_delay, self.current_delay * 2.0)
                if self.current_delay != old:
                    log.warning(
                        f"⚡ Rate limiter: too many 429s ({ratio:.0%}), "
                        f"delay increased {old:.1f}s → {self.current_delay:.1f}s"
                    )

    def wait(self) -> None:
        """Sleep for the current adaptive delay."""
        time.sleep(self.current_delay)

    @property
    def stats(self) -> str:
        if not self._history:
            return "no data"
        rate_limited = sum(self._history)
        total = len(self._history)
        return f"429s: {rate_limited}/{total} ({rate_limited/total:.0%}), delay: {self.current_delay:.2f}s"



# ═══════════════════════════════════════════════════════════════════════════
#  DATA MODELS
# ═══════════════════════════════════════════════════════════════════════════

@dataclass
class TrackResult:
    """Successfully scraped track."""
    track_id: str
    title: str
    artist: str
    lyrics: str
    language: str = ""
    sync_type: str = ""
    album: str = ""
    release_date: str = ""
    duration_ms: str = ""
    popularity: str = ""
    explicit: str = ""
    spotify_url: str = ""


@dataclass
class FailedTrack:
    """Track that could not be scraped."""
    track_id: str
    title: str
    artist: str
    error: str
    attempts: int = 0


# ═══════════════════════════════════════════════════════════════════════════
#  NORMALIZATION — handles every edge‑case the API can throw
# ═══════════════════════════════════════════════════════════════════════════

def normalize_placeholder(value: str) -> str:
    stripped = value.strip()
    if not stripped:
        return ""
    if stripped.lower() in PLACEHOLDER_VALUES:
        return ""
    return stripped


def detect_language(text: str) -> str:
    if not _LANGDETECT_AVAILABLE:
        return ""
    if not text or len(text) < LANG_DETECT_MIN_CHARS:
        return ""
    try:
        return detect(text)
    except Exception:
        return ""

def normalize_lines(data: Any) -> List[str]:
    """
    Convert *any* lyrics payload into a clean ``List[str]``.

    Handles:
      • ``"line1\\nline2\\nline3"``  →  ``["line1", "line2", "line3"]``
      • ``["line1", "line2"]``       →  keep as-is (stripped)
      • ``[{"words": "text"}, ...]`` →  extract ``words`` field
      • ``None`` / ``""``            →  ``[]``
      • unexpected type              →  ``[]``
    """
    if data is None:
        return []

    # ── String (format=raw returns this) ─────────────────────────────────
    if isinstance(data, str):
        if not data.strip():
            return []
        return [ln.strip() for ln in data.split("\n") if ln.strip()]

    # ── List (default format or already normalised) ──────────────────────
    if isinstance(data, list):
        result: List[str] = []
        for item in data:
            if isinstance(item, dict):
                # {"startTimeMs": ..., "words": "actual lyric", ...}
                words = item.get("words", "")
                if isinstance(words, str) and words.strip():
                    result.append(words.strip())
            elif isinstance(item, str):
                stripped = item.strip()
                if stripped:
                    result.append(stripped)
        return result

    # ── Anything else → empty ────────────────────────────────────────────
    return []


def clean_lyrics(lines: List[str]) -> str:
    if not lines:
        return ""
    text = "\n".join(lines).replace("\r\n", "\n")
    text = TIMESTAMP_REGEX.sub(" ", text)
    text = MULTI_SPACE_REGEX.sub(" ", text)
    return text.strip()


def append_jsonl(path: Path, item: Dict[str, str]) -> None:
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(item, ensure_ascii=False))
        handle.write("\n")


# ═══════════════════════════════════════════════════════════════════════════
#  SPOTIFY METADATA CLIENT
# ═══════════════════════════════════════════════════════════════════════════

class SpotifyClient:
    """
    Authenticates via Client Credentials and fetches track metadata.

    Set ``SPOTIFY_CLIENT_ID`` and ``SPOTIFY_CLIENT_SECRET`` in ``.env``
    to enable. If missing, a public oEmbed lookup is used to fill
    title/artist from Spotify track pages (if allowed).
    """

    def __init__(self) -> None:
        self.client_id = SPOTIFY_CLIENT_ID
        self.client_secret = SPOTIFY_CLIENT_SECRET
        self.enabled = bool(self.client_id and self.client_secret)
        self.oembed_enabled = bool(ALLOW_OEMBED_FALLBACK)
        self._token: Optional[str] = None
        self._token_expires: float = 0.0
        self._session = requests.Session()

        if not self.enabled:
            if self.oembed_enabled:
                log.info("Spotify API credentials not configured — using oEmbed fallback")
            else:
                log.info("Spotify API credentials not configured — metadata enrichment disabled")
                log.info("  → Using title/artist from tracks.csv instead")
        elif self.oembed_enabled:
            log.info("Spotify oEmbed fallback enabled for missing metadata")

    # ── Authentication ───────────────────────────────────────────────────

    def _authenticate(self) -> None:
        """Obtain or refresh an OAuth2 token (Client Credentials flow)."""
        if self._token and time.time() < self._token_expires - 60:
            return

        resp = self._session.post(
            SPOTIFY_TOKEN_URL,
            data={"grant_type": "client_credentials"},
            auth=(self.client_id, self.client_secret),
            timeout=REQUEST_TIMEOUT,
        )
        resp.raise_for_status()
        body = resp.json()
        self._token = body["access_token"]
        self._token_expires = time.time() + body.get("expires_in", 3600)
        log.info("Spotify API token acquired")

    # ── Batch metadata (up to 50 per request) ────────────────────────────

    def fetch_metadata_batch(self, track_ids: List[str]) -> Dict[str, Dict[str, str]]:
        """
        Fetch ``{track_id: {"title": …, "artist": …}}`` for a list of IDs.

        Uses the batch endpoint ``GET /v1/tracks?ids=…`` (max 50 per call).
        """
        if not track_ids:
            return {}

        if not self.enabled:
            return self._fetch_metadata_oembed(track_ids) if self.oembed_enabled else {}

        cache: Dict[str, Dict[str, str]] = {}

        for start in range(0, len(track_ids), 50):
            chunk = track_ids[start : start + 50]
            try:
                self._authenticate()
                resp = self._session.get(
                    f"{SPOTIFY_API_BASE}/tracks",
                    params={"ids": ",".join(chunk)},
                    headers={"Authorization": f"Bearer {self._token}"},
                    timeout=REQUEST_TIMEOUT,
                )

                # Handle rate-limiting
                if resp.status_code == 429:
                    wait = int(resp.headers.get("Retry-After", 5))
                    log.warning(f"Spotify rate-limited — sleeping {wait}s")
                    time.sleep(wait)
                    # Retry this chunk
                    resp = self._session.get(
                        f"{SPOTIFY_API_BASE}/tracks",
                        params={"ids": ",".join(chunk)},
                        headers={"Authorization": f"Bearer {self._token}"},
                        timeout=REQUEST_TIMEOUT,
                    )

                if resp.status_code >= 400 and METADATA_DEBUG:
                    log.info(
                        "Spotify API error %s: %s",
                        resp.status_code,
                        resp.text[:300],
                    )

                resp.raise_for_status()

                for track in resp.json().get("tracks", []):
                    if track is None:
                        continue
                    tid = track.get("id", "")
                    name = track.get("name", "")
                    artists = track.get("artists", [])
                    artist = artists[0].get("name", "") if artists else ""
                    cache[tid] = {
                        "title": name,
                        "artist": artist,
                        "_source": "spotify_api",
                    }

            except Exception as exc:
                log.warning(f"Metadata batch failed (offset {start}): {exc}")

        if self.oembed_enabled:
            missing = [tid for tid in track_ids if tid not in cache]
            if missing:
                cache.update(self._fetch_metadata_oembed(missing))

        log.info(f"Metadata enriched for {len(cache)}/{len(track_ids)} tracks")
        return cache

    def _fetch_metadata_oembed(self, track_ids: List[str]) -> Dict[str, Dict[str, str]]:
        cache: Dict[str, Dict[str, str]] = {}

        for tid in track_ids:
            try:
                resp = self._session.get(
                    SPOTIFY_OEMBED_URL,
                    params={"url": f"https://open.spotify.com/track/{tid}"},
                    timeout=REQUEST_TIMEOUT,
                )
                if resp.status_code == 429:
                    wait = int(resp.headers.get("Retry-After", 5))
                    log.warning(f"Spotify oEmbed rate-limited — sleeping {wait}s")
                    time.sleep(wait)
                    resp = self._session.get(
                        SPOTIFY_OEMBED_URL,
                        params={"url": f"https://open.spotify.com/track/{tid}"},
                        timeout=REQUEST_TIMEOUT,
                    )
                if resp.status_code != 200:
                    if METADATA_DEBUG:
                        log.info("oEmbed missing: %s (http_%s)", tid, resp.status_code)
                    continue

                data = resp.json()
                title = str(data.get("title") or "").strip()
                artist = str(data.get("author_name") or "").strip()
                if title and not artist and " - " in title:
                    parts = title.rsplit(" - ", 1)
                    title = parts[0].strip()
                    artist = parts[1].strip()
                source_parts = ["spotify_oembed"]
                if not title or not artist:
                    page_meta = self._fetch_metadata_track_page([tid])
                    if tid in page_meta:
                        page_item = page_meta[tid]
                        title = title or page_item.get("title", "")
                        artist = artist or page_item.get("artist", "")
                        source_parts.append("spotify_page")

                if title or artist:
                    cache[tid] = {
                        "title": title,
                        "artist": artist,
                        "_source": "+".join(source_parts),
                    }
            except Exception as exc:
                log.warning(f"oEmbed metadata failed for {tid}: {exc}")

            if SPOTIFY_OEMBED_DELAY:
                time.sleep(SPOTIFY_OEMBED_DELAY)

        log.info(f"oEmbed metadata enriched for {len(cache)}/{len(track_ids)} tracks")
        return cache

    def _fetch_metadata_track_page(self, track_ids: List[str]) -> Dict[str, Dict[str, str]]:
        cache: Dict[str, Dict[str, str]] = {}
        headers = {"User-Agent": SPOTIFY_HTTP_USER_AGENT, "Accept-Language": "en"}

        for tid in track_ids:
            try:
                resp = self._session.get(
                    f"https://open.spotify.com/track/{tid}",
                    headers=headers,
                    timeout=REQUEST_TIMEOUT,
                )
                if resp.status_code == 429:
                    wait = int(resp.headers.get("Retry-After", 5))
                    log.warning(f"Spotify track page rate-limited — sleeping {wait}s")
                    time.sleep(wait)
                    resp = self._session.get(
                        f"https://open.spotify.com/track/{tid}",
                        headers=headers,
                        timeout=REQUEST_TIMEOUT,
                    )
                if resp.status_code != 200:
                    if METADATA_DEBUG:
                        log.info("Track page missing: %s (http_%s)", tid, resp.status_code)
                    continue

                body = resp.text
                title = ""
                artist = ""

                def extract_artist_names(value: Any) -> str:
                    names: List[str] = []

                    def add_name(item: Any) -> None:
                        if isinstance(item, dict):
                            name = item.get("name")
                            if isinstance(name, str) and name.strip():
                                names.append(name.strip())
                            profile = item.get("profile")
                            if isinstance(profile, dict):
                                pname = profile.get("name")
                                if isinstance(pname, str) and pname.strip():
                                    names.append(pname.strip())
                        elif isinstance(item, str) and item.strip():
                            names.append(item.strip())

                    if isinstance(value, list):
                        for item in value:
                            add_name(item)
                    elif isinstance(value, dict):
                        items = value.get("items")
                        if isinstance(items, list):
                            for item in items:
                                add_name(item)
                        else:
                            add_name(value)
                    else:
                        add_name(value)

                    deduped: List[str] = []
                    seen: set = set()
                    for name in names:
                        if name not in seen:
                            seen.add(name)
                            deduped.append(name)

                    return ", ".join(deduped)

                for m in re.finditer(
                    r'<script type="application/ld\+json">(.*?)</script>',
                    body,
                    re.DOTALL,
                ):
                    blob = html.unescape(m.group(1)).strip()
                    try:
                        data = json.loads(blob)
                    except Exception:
                        continue

                    items = data if isinstance(data, list) else [data]
                    for obj in items:
                        if not isinstance(obj, dict):
                            continue
                        obj_type = str(obj.get("@type") or "").lower()
                        name = str(obj.get("name") or "").strip()
                        by_artist = obj.get("byArtist") or obj.get("artist") or obj.get("creator")
                        artist_name = extract_artist_names(by_artist)

                        if name and (artist_name or obj_type in {"musicrecording", "song"}):
                            title = title or name
                            artist = artist or artist_name

                    if title and artist:
                        break

                if not title or not artist:
                    m = re.search(r'property="og:title" content="([^"]+)"', body)
                    if m:
                        og_title = html.unescape(m.group(1)).replace(" | Spotify", "").strip()
                        if " - " in og_title:
                            parts = og_title.rsplit(" - ", 1)
                            title = title or parts[0].strip()
                            artist = artist or parts[1].strip()
                        else:
                            title = title or og_title

                if not title or not artist:
                    m = re.search(r'property="og:description" content="([^"]+)"', body)
                    if m:
                        desc = html.unescape(m.group(1)).strip()
                        m2 = re.match(r"Listen to (.+?) by (.+?) on Spotify", desc)
                        if m2:
                            title = title or m2.group(1).strip()
                            artist = artist or m2.group(2).strip()
                        else:
                            m3 = re.match(r"Listen to (.+?) on Spotify\. (.+?) ·", desc)
                            if m3:
                                title = title or m3.group(1).strip()
                                artist = artist or m3.group(2).strip()

                if not title or not artist:
                    m = re.search(
                        r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>',
                        body,
                        re.DOTALL,
                    )
                    if m:
                        try:
                            data = json.loads(html.unescape(m.group(1)))

                            def walk(obj: Any) -> None:
                                nonlocal title, artist
                                if title and artist:
                                    return
                                if isinstance(obj, dict):
                                    id_match = obj.get("id") == tid or obj.get("uri") == f"spotify:track:{tid}"
                                    if id_match:
                                        name = obj.get("name") or obj.get("title")
                                        artist_data = (
                                            obj.get("artists")
                                            or obj.get("artist")
                                            or obj.get("byArtist")
                                            or obj.get("creator")
                                        )
                                        artist_name = extract_artist_names(artist_data)
                                        if isinstance(name, str) and name.strip():
                                            title = title or name.strip()
                                        if artist_name:
                                            artist = artist or artist_name
                                        if title and artist:
                                            return
                                    for value in obj.values():
                                        walk(value)
                                        if title and artist:
                                            return
                                elif isinstance(obj, list):
                                    for value in obj:
                                        walk(value)
                                        if title and artist:
                                            return

                            walk(data)
                        except Exception:
                            pass

                if title or artist:
                    cache[tid] = {
                        "title": title,
                        "artist": artist,
                        "_source": "spotify_page",
                    }
            except Exception as exc:
                log.warning(f"Track page metadata failed for {tid}: {exc}")

            if SPOTIFY_TRACK_PAGE_DELAY:
                time.sleep(SPOTIFY_TRACK_PAGE_DELAY)

        if METADATA_DEBUG:
            log.info(
                "Track page metadata enriched for %s/%s tracks",
                len(cache),
                len(track_ids),
            )
        return cache


# ═══════════════════════════════════════════════════════════════════════════
#  LYRICS CLIENT  —  local Docker API
# ═══════════════════════════════════════════════════════════════════════════

class LyricsClient:
    """
    Fetches lyrics from ``akashrchandran/spotify-lyrics-api`` running
    at ``LYRICS_API_BASE`` (default ``http://localhost:8080``).
    """

    def __init__(self) -> None:
        self.base_url = LYRICS_API_BASE.rstrip("/")
        self._session = requests.Session()

    def fetch_lyrics(
        self,
        track_id: str,
        rate_limiter: Optional["AdaptiveRateLimiter"] = None,
    ) -> Tuple[bool, List[str], str, str, str, str, str]:
        """
        Returns ``(success, lines, sync_type, language, title, artist, error_reason)``.

        Retries up to ``RETRY_COUNT`` times with exponential back-off.
        Properly handles HTTP 429 with Retry-After header.
        """
        last_error = "unknown"

        for attempt in range(1, RETRY_COUNT + 1):
            try:
                resp = self._session.get(
                    self.base_url,
                    params={"trackid": track_id, "format": "raw"},
                    timeout=REQUEST_TIMEOUT,
                )

                # ── HTTP 429 — Rate limited ──────────────────────────────
                if resp.status_code == 429:
                    last_error = "http_429"
                    if rate_limiter:
                        rate_limiter.record_rate_limit()
                    # Short wait — fail fast, retry queue handles recovery
                    retry_after = resp.headers.get("Retry-After")
                    if retry_after:
                        wait = min(float(retry_after), RETRY_429_MAX_WAIT)
                    else:
                        # Quick backoff: 3s, 6s — don't waste time here
                        wait = min(3.0 * attempt, RETRY_429_MAX_WAIT)
                    log.debug(
                        f"429 for {track_id} — waiting {wait:.0f}s (attempt {attempt}/{RETRY_COUNT})"
                    )
                    time.sleep(wait)
                    continue

                # ── Other non-200 ────────────────────────────────────────
                if resp.status_code != 200:
                    last_error = f"http_{resp.status_code}"
                    self._backoff(attempt)
                    continue

                # ── Parse JSON ───────────────────────────────────────────
                try:
                    payload = resp.json()
                except ValueError:
                    last_error = "invalid_json"
                    self._backoff(attempt)
                    continue

                if not isinstance(payload, dict):
                    last_error = "unexpected_format"
                    self._backoff(attempt)
                    continue

                # ── API-level error flag ─────────────────────────────────
                if payload.get("error") is True:
                    last_error = "api_error_flag"
                    self._backoff(attempt)
                    continue

                # ── Extract + normalise ──────────────────────────────────
                title, artist = self._extract_metadata(payload)
                raw = payload.get("lines")
                lines = normalize_lines(raw)
                sync_type = str(payload.get("syncType", ""))
                language = str(payload.get("language") or payload.get("lang") or "")

                if not lines:
                    last_error = "empty_lyrics"
                    self._backoff(attempt)
                    continue

                # Success — record it for adaptive rate limiter
                if rate_limiter:
                    rate_limiter.record_success()
                return True, lines, sync_type, language, title, artist, ""

            except requests.exceptions.Timeout:
                last_error = "timeout"
            except requests.exceptions.ConnectionError:
                last_error = "connection_error"
            except Exception as exc:
                last_error = f"unexpected: {str(exc)[:120]}"

            self._backoff(attempt)

        return False, [], "", "", "", "", last_error

    @staticmethod
    def _backoff(attempt: int) -> None:
        if attempt < RETRY_COUNT:
            time.sleep(RETRY_DELAY * attempt)

    @staticmethod
    def _extract_metadata(payload: Dict[str, Any]) -> Tuple[str, str]:
        def get_str(value: Any) -> str:
            if isinstance(value, str) and value.strip():
                return value.strip()
            return ""

        def get_artist(value: Any) -> str:
            names: List[str] = []

            def add_name(item: Any) -> None:
                if isinstance(item, dict):
                    name = item.get("name") or item.get("artistName")
                    if isinstance(name, str) and name.strip():
                        names.append(name.strip())
                elif isinstance(item, str) and item.strip():
                    names.append(item.strip())

            if isinstance(value, list):
                for item in value:
                    add_name(item)
            elif isinstance(value, dict):
                items = value.get("items")
                if isinstance(items, list):
                    for item in items:
                        add_name(item)
                else:
                    add_name(value)
            else:
                add_name(value)

            deduped: List[str] = []
            seen: set = set()
            for name in names:
                if name not in seen:
                    seen.add(name)
                    deduped.append(name)

            return ", ".join(deduped)

        title = ""
        artist = ""

        for key in ("trackName", "track_name", "title", "name"):
            title = get_str(payload.get(key))
            if title:
                break

        for key in ("artistName", "artist_name", "artist", "artists"):
            artist = get_artist(payload.get(key))
            if artist:
                break

        track_obj = payload.get("track") if isinstance(payload, dict) else None
        if isinstance(track_obj, dict):
            if not title:
                title = get_str(track_obj.get("name") or track_obj.get("title"))
            if not artist:
                artist = get_artist(track_obj.get("artists") or track_obj.get("artist"))

        return title, artist


# ═══════════════════════════════════════════════════════════════════════════
#  BATCH PIPELINE
# ═══════════════════════════════════════════════════════════════════════════

class Pipeline:
    """
    Orchestrates the full scraping pipeline:
      1. Load tracks from CSV
      2. (Optional) Enrich metadata from Spotify API
      3. Fetch lyrics from local API
      4. Save results + checkpoint
    """

    def __init__(self) -> None:
        self.spotify = SpotifyClient()
        self.lyrics = LyricsClient()
        self.results: List[TrackResult] = []
        self.failed: List[FailedTrack] = []
        self._processed_ids: set = set()
        self._output_dir = OUTPUT_DIR
        self._musicbrainz_cache: Dict[str, Dict[str, str]] = {}
        self._musicbrainz_last_call: float = 0.0
        self._musicbrainz_session = requests.Session()
        # ── Web UI control flags ─────────────────────────────────────────
        self._stop_event = threading.Event()
        self._pause_event = threading.Event()
        self._progress: Dict[str, Any] = {
            "current": 0,
            "total": 0,
            "success": 0,
            "failed": 0,
            "status": "idle",
            "current_track": "",
            "phase": "",
        }

    # ── Control methods (used by web UI) ─────────────────────────────────

    def request_stop(self) -> None:
        self._stop_event.set()
        self._pause_event.clear()  # unpause so the loop can exit
        self._progress["status"] = "stopping"

    def request_pause(self) -> None:
        self._pause_event.set()
        self._progress["status"] = "paused"

    def resume(self) -> None:
        self._pause_event.clear()
        self._progress["status"] = "running"

    def get_progress(self) -> Dict[str, Any]:
        return dict(self._progress)

    def _check_stop(self) -> bool:
        """Return True if stop was requested."""
        return self._stop_event.is_set()

    def _wait_if_paused(self) -> None:
        """Block while paused, return immediately if stop requested."""
        while self._pause_event.is_set() and not self._stop_event.is_set():
            time.sleep(0.3)

    # ── Input ────────────────────────────────────────────────────────────

    def load_tracks(self, filepath: Path) -> List[Dict[str, str]]:
        """
        Load tracks from CSV.

        Required column: ``track_id``
        Optional columns: ``title``, ``singer`` (or ``artist``)
        """
        tracks: List[Dict[str, str]] = []
        try:
            with open(filepath, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    tid = (row.get("track_id") or "").strip()
                    if not tid:
                        continue
                    tracks.append({
                        "track_id": tid,
                        "title": normalize_placeholder(row.get("title") or ""),
                        "artist": normalize_placeholder(
                            row.get("singer") or row.get("artist") or ""
                        ),
                        "album": (row.get("album") or "").strip(),
                        "release_date": (row.get("release_date") or "").strip(),
                        "duration_ms": (row.get("duration_ms") or "").strip(),
                        "popularity": (row.get("popularity") or "").strip(),
                        "explicit": (row.get("explicit") or "").strip(),
                        "spotify_url": (row.get("spotify_url") or "").strip(),
                    })
        except FileNotFoundError:
            log.error(f"Input file not found: {filepath}")
            sys.exit(1)
        except Exception as exc:
            log.error(f"Failed to read {filepath}: {exc}")
            sys.exit(1)

        log.info(f"Loaded {len(tracks)} tracks from {filepath}")
        return tracks

    def load_tracks_multi(self, primary: Path, extra: Optional[Path]) -> List[Dict[str, str]]:
        merged: List[Dict[str, str]] = []
        merged.extend(self.load_tracks(primary))
        if extra and extra.exists():
            merged.extend(self.load_tracks(extra))

        deduped: List[Dict[str, str]] = []
        seen: set = set()
        for item in merged:
            tid = item.get("track_id", "")
            if not tid or tid in seen:
                continue
            seen.add(tid)
            deduped.append(item)

        return deduped

    # ── Checkpoint / Resume ──────────────────────────────────────────────

    @property
    def _checkpoint_path(self) -> Path:
        return self._output_dir / "checkpoint.json"

    def _load_checkpoint(self) -> None:
        if not self._checkpoint_path.exists():
            return
        try:
            with open(self._checkpoint_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            self._processed_ids = set(data.get("processed_ids", []))
            for r in data.get("results", []):
                self.results.append(TrackResult(**r))
            for fl in data.get("failed", []):
                self.failed.append(FailedTrack(**fl))
            log.info(
                f"Checkpoint loaded — {len(self._processed_ids)} tracks already done"
            )
        except Exception as exc:
            log.warning(f"Could not load checkpoint: {exc}")

    def _save_checkpoint(self) -> None:
        try:
            data = {
                "processed_ids": list(self._processed_ids),
                "results": [asdict(r) for r in self.results],
                "failed": [asdict(f) for f in self.failed],
            }
            with open(self._checkpoint_path, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False)
        except Exception as exc:
            log.warning(f"Checkpoint save failed: {exc}")

    def _update_metadata_cache(
        self,
        track_ids: List[str],
        metadata_cache: Dict[str, Dict[str, str]],
    ) -> None:
        if not track_ids:
            return

        missing = [tid for tid in track_ids if tid not in metadata_cache]
        if not missing:
            return

        fetched = self.spotify.fetch_metadata_batch(missing)
        if fetched:
            metadata_cache.update(fetched)

    def _write_jsonl_snapshot(self, path: Path) -> None:
        with open(path, "w", encoding="utf-8") as handle:
            for item in self.results:
                handle.write(
                    json.dumps(
                        {
                            "title": item.title,
                            "artist": item.artist,
                            "lyrics": item.lyrics,
                            "trackid": item.track_id,
                            "language": item.language,
                        },
                        ensure_ascii=False,
                    )
                )
                handle.write("\n")

    # ── Single-track processing ──────────────────────────────────────────

    def _process_one(
        self,
        track: Dict[str, str],
        metadata_cache: Dict[str, Dict[str, str]],
        rate_limiter: Optional[AdaptiveRateLimiter] = None,
    ) -> Optional[TrackResult]:
        """Fetch lyrics for one track, merge metadata, return result."""
        tid = track["track_id"]
        start_time = time.time()

        # Prefer Spotify API metadata, fall back to CSV columns
        meta = metadata_cache.get(tid, {})
        title = meta.get("title") or track.get("title", "")
        artist = meta.get("artist") or track.get("artist", "")
        source = meta.get("_source")

        ok, lines, sync_type, language, api_title, api_artist, err = self.lyrics.fetch_lyrics(
            tid, rate_limiter=rate_limiter
        )

        elapsed = time.time() - start_time
        if elapsed > MAX_TRACK_TIME and not ok:
            # Took too long — just fail fast
            err = err or "timeout_max_track_time"

        if not ok:
            self.failed.append(FailedTrack(
                track_id=tid, title=title, artist=artist,
                error=err, attempts=RETRY_COUNT,
            ))
            return None

        cleaned = clean_lyrics(lines)
        if not cleaned:
            self.failed.append(FailedTrack(
                track_id=tid, title=title, artist=artist,
                error="missing_lyrics", attempts=RETRY_COUNT,
            ))
            return None

        final_language = language or detect_language(cleaned)

        if not title and api_title:
            title = api_title
        if not artist and api_artist:
            artist = api_artist

        if ALLOW_MUSICBRAINZ_FALLBACK and title and not artist:
            mb = self._fetch_musicbrainz_metadata(title)
            if mb:
                artist = mb.get("artist", "") or artist
                title = title or mb.get("title", "")
                if source:
                    source = f"{source}+musicbrainz"
                else:
                    source = "musicbrainz"

        if not source:
            if meta:
                source = meta.get("_source")
            elif api_title or api_artist:
                source = "lyrics_api"
            else:
                source = "csv" if title or artist else "missing"

        if METADATA_DEBUG:
            log.info(
                "Metadata source: %s title='%s' artist='%s'",
                source,
                title,
                artist,
            )

        return TrackResult(
            track_id=tid, title=title, artist=artist,
            lyrics=cleaned, sync_type=sync_type, language=final_language,
            album=track.get("album", ""),
            release_date=track.get("release_date", ""),
            duration_ms=track.get("duration_ms", ""),
            popularity=track.get("popularity", ""),
            explicit=track.get("explicit", ""),
            spotify_url=track.get("spotify_url", ""),
        )

    def _fetch_musicbrainz_metadata(self, title: str) -> Dict[str, str]:
        if not title:
            return {}

        cached = self._musicbrainz_cache.get(title)
        if cached is not None:
            return cached

        now = time.time()
        wait = (self._musicbrainz_last_call + MUSICBRAINZ_DELAY) - now
        if wait > 0:
            time.sleep(wait)

        params = {
            "query": f'recording:"{title}"',
            "fmt": "json",
            "limit": "1",
        }
        headers = {"User-Agent": MUSICBRAINZ_USER_AGENT}

        try:
            resp = self._musicbrainz_session.get(
                "https://musicbrainz.org/ws/2/recording",
                params=params,
                headers=headers,
                timeout=REQUEST_TIMEOUT,
            )
            self._musicbrainz_last_call = time.time()
            if resp.status_code != 200:
                if METADATA_DEBUG:
                    log.info(
                        "MusicBrainz miss: http_%s for title '%s'",
                        resp.status_code,
                        title,
                    )
                self._musicbrainz_cache[title] = {}
                return {}

            data = resp.json()
            recordings = data.get("recordings") or []
            if not recordings:
                self._musicbrainz_cache[title] = {}
                return {}

            rec = recordings[0]
            score = int(rec.get("score") or 0)
            if score < MUSICBRAINZ_MIN_SCORE:
                if METADATA_DEBUG:
                    log.info(
                        "MusicBrainz low score %s for title '%s'",
                        score,
                        title,
                    )
                self._musicbrainz_cache[title] = {}
                return {}

            rec_title = str(rec.get("title") or "").strip()
            artist_credit = rec.get("artist-credit") or []
            artist_parts: List[str] = []
            for credit in artist_credit:
                if isinstance(credit, dict):
                    name = credit.get("name") or credit.get("artist", {}).get("name")
                    if isinstance(name, str) and name.strip():
                        artist_parts.append(name.strip())
                    joinphrase = credit.get("joinphrase")
                    if isinstance(joinphrase, str) and joinphrase.strip():
                        artist_parts.append(joinphrase)

            artist_name = "".join(artist_parts).strip()

            result = {"title": rec_title, "artist": artist_name}
            self._musicbrainz_cache[title] = result
            if METADATA_DEBUG:
                log.info(
                    "MusicBrainz hit: title='%s' artist='%s' score=%s",
                    result.get("title"),
                    result.get("artist"),
                    score,
                )
            return result
        except Exception as exc:
            self._musicbrainz_cache[title] = {}
            if METADATA_DEBUG:
                log.info("MusicBrainz error for '%s': %s", title, exc)
            return {}

    # ── Sequential processing ────────────────────────────────────────────

    def _run_sequential(
        self,
        tracks: List[Dict[str, str]],
        metadata_cache: Dict[str, Dict[str, str]],
    ) -> None:
        rate_limiter = AdaptiveRateLimiter(base_delay=RATE_LIMIT_DELAY)
        self._progress["total"] = len(tracks)
        self._progress["phase"] = "scraping"
        count = 0
        for track in tqdm(tracks, desc="Scraping", unit="track"):
            # ── Stop / Pause checks ──────────────────────────────────────
            if self._check_stop():
                log.info("⏹ Stop requested — saving progress")
                break
            self._wait_if_paused()
            if self._check_stop():
                break

            tid = track["track_id"]
            label = metadata_cache.get(tid, {}).get("title") or track.get("title") or tid
            self._progress["current_track"] = label

            result = self._process_one(track, metadata_cache, rate_limiter=rate_limiter)
            if result:
                self.results.append(result)
                log.info(f"✅ {label} — {len(result.lyrics.splitlines())} lines")
            else:
                log.warning(f"❌ {label} — failed")

            self._processed_ids.add(tid)
            count += 1
            self._progress["current"] = count
            self._progress["success"] = len(self.results)
            self._progress["failed"] = len(self.failed)

            if count % CHECKPOINT_EVERY == 0:
                self._save_checkpoint()
                log.info(f"📈 Rate limiter: {rate_limiter.stats}")

            rate_limiter.wait()

        self._save_checkpoint()

        # ── Retry queue: re-attempt all HTTP 429 failures ────────────────
        if not self._check_stop():
            self._retry_failed_429(metadata_cache)

    # ── Retry queue for 429 failures ──────────────────────────────────────

    def _retry_failed_429(
        self,
        metadata_cache: Dict[str, Dict[str, str]],
    ) -> None:
        """Re-attempt all tracks that failed with HTTP 429 using slower pacing."""
        failed_429 = [f for f in self.failed if f.error == "http_429"]
        if not failed_429:
            return

        log.info("")
        log.info("=" * 62)
        log.info(f"  🔄 Retrying {len(failed_429)} rate-limited tracks (slower pace)")
        log.info("=" * 62)

        # Remove 429 failures from the failed list — they'll be re-added if they fail again
        self.failed = [f for f in self.failed if f.error != "http_429"]

        # Use a slower rate limiter for retries
        retry_limiter = AdaptiveRateLimiter(
            base_delay=RETRY_429_DELAY,
            min_delay=2.0,
            max_delay=15.0,
        )

        recovered = 0
        still_failed = 0

        for i, ft in enumerate(tqdm(failed_429, desc="Retrying 429s", unit="track")):
            if self._check_stop():
                log.info("⏹ Stop requested during retry — saving")
                break
            self._wait_if_paused()
            if self._check_stop():
                break

            # Rebuild the track dict from the FailedTrack
            track = {
                "track_id": ft.track_id,
                "title": ft.title,
                "artist": ft.artist,
                "album": "",
                "release_date": "",
                "duration_ms": "",
                "popularity": "",
                "explicit": "",
                "spotify_url": "",
            }

            result = self._process_one(track, metadata_cache, rate_limiter=retry_limiter)
            if result:
                self.results.append(result)
                recovered += 1
                log.info(f"🔄✅ {ft.title or ft.track_id} — recovered!")
            else:
                still_failed += 1
                log.debug(f"🔄❌ {ft.title or ft.track_id} — still failed")

            self._progress["success"] = len(self.results)
            self._progress["failed"] = len(self.failed)
            self._progress["current_track"] = ft.title or ft.track_id

            retry_limiter.wait()

            if (i + 1) % CHECKPOINT_EVERY == 0:
                self._save_checkpoint()

        self._save_checkpoint()
        log.info(f"🔄 Retry results: {recovered} recovered, {still_failed} still failed")

    # ── Parallel processing ──────────────────────────────────────────────

    def _run_parallel(
        self,
        tracks: List[Dict[str, str]],
        metadata_cache: Dict[str, Dict[str, str]],
        workers: int,
    ) -> None:
        rate_limiter = AdaptiveRateLimiter(base_delay=RATE_LIMIT_DELAY)
        count = 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            future_map = {
                pool.submit(self._process_one, t, metadata_cache, rate_limiter): t
                for t in tracks
            }
            for future in tqdm(
                as_completed(future_map), total=len(tracks),
                desc="Scraping", unit="track",
            ):
                track = future_map[future]
                tid = track["track_id"]
                try:
                    result = future.result()
                    if result:
                        self.results.append(result)
                        log.info(
                            f"✅ {result.title or tid} — {len(result.lyrics.splitlines())} lines"
                        )
                    else:
                        log.warning(f"❌ {tid} — failed")
                except Exception as exc:
                    log.error(f"💥 {tid} — crash: {exc}")
                    self.failed.append(FailedTrack(
                        track_id=tid,
                        title=track.get("title", ""),
                        artist=track.get("artist", ""),
                        error=str(exc),
                        attempts=RETRY_COUNT,
                    ))

                self._processed_ids.add(tid)
                count += 1
                if count % CHECKPOINT_EVERY == 0:
                    self._save_checkpoint()

        self._save_checkpoint()

        # ── Retry queue: re-attempt all HTTP 429 failures ────────────────
        self._retry_failed_429(metadata_cache)

    # ── Output ───────────────────────────────────────────────────────────

    def _save_outputs(self) -> None:
        """Persist final results to JSON, CSV, and failed-tracks report."""
        base = getattr(self, "base_name", OUTPUT_BASENAME)
        json_path = self._output_dir / f"{base}.json"
        jsonl_path = self._output_dir / f"{base}.jsonl"
        csv_path = self._output_dir / f"{base}.csv"
        failed_path = self._output_dir / f"failed_{base}.json"

        # ────── Aggregate CSV (append-only) ─────────────────────────────
        file_exists = AGGREGATE_CSV.exists()
        
        if self.results:
            agg_fields = [
                "judul", "penyanyi", "lirik", "language",
                "album", "release_date", "duration_ms", "popularity",
                "explicit", "spotify_url",
            ]
            with open(AGGREGATE_CSV, "a", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=agg_fields)
                if not file_exists:
                    writer.writeheader()
                    
                for r in self.results:
                    writer.writerow({
                        "judul": r.title,
                        "penyanyi": r.artist,
                        "lirik": r.lyrics,
                        "language": r.language,
                        "album": r.album,
                        "release_date": r.release_date,
                        "duration_ms": r.duration_ms,
                        "popularity": r.popularity,
                        "explicit": r.explicit,
                        "spotify_url": r.spotify_url,
                    })
            log.info(f"📄 Appended to CSV → {AGGREGATE_CSV} ({len(self.results)} tracks)")

        # ── JSON ─────────────────────────────────────────────────────────
        data = [
            {
                "title": r.title,
                "artist": r.artist,
                "lyrics": r.lyrics,
                "trackid": r.track_id,
                "language": r.language,
                "album": r.album,
                "release_date": r.release_date,
                "duration_ms": r.duration_ms,
                "popularity": r.popularity,
                "explicit": r.explicit,
                "spotify_url": r.spotify_url,
            }
            for r in self.results
        ]
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        log.info(f"📄 JSON  → {json_path}  ({len(data)} tracks)")

        # ── JSONL (stream-friendly) ─────────────────────────────────────
        if self.results:
            with open(jsonl_path, "w", encoding="utf-8") as f:
                for item in data:
                    f.write(json.dumps(item, ensure_ascii=False))
                    f.write("\n")
            log.info(f"📄 JSONL → {jsonl_path}  ({len(data)} tracks)")

        # ── Per-run CSV ─────────────────────────────────────────────────
        if self.results:
            csv_fields = [
                "title", "artist", "lyrics", "trackid", "language",
                "album", "release_date", "duration_ms", "popularity",
                "explicit", "spotify_url",
            ]
            with open(csv_path, "w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=csv_fields)
                writer.writeheader()
                for r in self.results:
                    writer.writerow({
                        "title": r.title,
                        "artist": r.artist,
                        "lyrics": r.lyrics,
                        "trackid": r.track_id,
                        "language": r.language,
                        "album": r.album,
                        "release_date": r.release_date,
                        "duration_ms": r.duration_ms,
                        "popularity": r.popularity,
                        "explicit": r.explicit,
                        "spotify_url": r.spotify_url,
                    })
            log.info(f"📄 CSV  → {csv_path}  ({len(self.results)} tracks)")

        # ── Failed tracks ────────────────────────────────────────────────
        if self.failed:
            with open(failed_path, "w", encoding="utf-8") as f:
                json.dump(
                    [asdict(fl) for fl in self.failed],
                    f, indent=2, ensure_ascii=False,
                )
            log.info(f"📄 Failed → {failed_path}  ({len(self.failed)} tracks)")

        # ── Manifest ────────────────────────────────────────────────────
        self._write_manifest(
            base=base,
            json_path=json_path,
            jsonl_path=jsonl_path if self.results else None,
            csv_path=csv_path if self.results else None,
            failed_path=failed_path if self.failed else None,
            aggregate_csv=AGGREGATE_CSV,
        )

        # ── Clean up checkpoint ──────────────────────────────────────────
        if self._checkpoint_path.exists():
            self._checkpoint_path.unlink()
            log.debug("Checkpoint removed (run complete)")

    def _write_manifest(
        self,
        base: str,
        json_path: Path,
        jsonl_path: Optional[Path],
        csv_path: Optional[Path],
        failed_path: Optional[Path],
        aggregate_csv: Path,
    ) -> None:
        payload = {
            "base_name": base,
            "generated": {
                "json": str(json_path),
                "jsonl": str(jsonl_path) if jsonl_path else "",
                "csv": str(csv_path) if csv_path else "",
                "failed": str(failed_path) if failed_path else "",
                "aggregate_csv": str(aggregate_csv),
            },
            "counts": {
                "success": len(self.results),
                "failed": len(self.failed),
            },
        }
        try:
            with open(OUTPUT_MANIFEST, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2, ensure_ascii=False)
            log.info(f"📄 Manifest → {OUTPUT_MANIFEST}")
        except Exception as exc:
            log.warning(f"Manifest write failed: {exc}")

    # ── Main entry ───────────────────────────────────────────────────────

    def run(
        self,
        input_file: Path = INPUT_CSV,
        parallel: bool = False,
        workers: int = DEFAULT_WORKERS,
        max_tracks: int = MAX_TRACKS,
    ) -> None:
        """
        Execute the full pipeline.

        Use ``max_tracks`` to cap how many tracks are scraped in one run.
        """
        self._output_dir.mkdir(parents=True, exist_ok=True)

        log.info("=" * 62)
        log.info("  🎵  Spotify Lyrics Batch Scraper")
        log.info("=" * 62)

        # 1. Load input
        tracks = self.load_tracks_multi(input_file, EXTRA_INPUT_CSV)
        if not tracks:
            log.error("No tracks found — nothing to do")
            return
        if not self.spotify.enabled and not self.spotify.oembed_enabled:
            missing_meta = sum(
                1 for t in tracks if not t.get("title") or not t.get("artist")
            )
            if missing_meta:
                log.warning(
                    "Metadata missing for %s tracks. Set SPOTIFY_CLIENT_ID/SECRET "
                    "or fill title/artist in tracks.csv.",
                    missing_meta,
                )

        # 2. Resume from checkpoint
        self._load_checkpoint()
        
        from datetime import datetime
        date_str = datetime.now().strftime("%Y-%m-%d")
        idx = 1
        while True:
            self.base_name = f"{OUTPUT_BASENAME}_{idx}({date_str})"
            if not (self._output_dir / f"{self.base_name}.json").exists():
                break
            idx += 1
            
        jsonl_path = self._output_dir / f"{self.base_name}.jsonl"
        self._write_jsonl_snapshot(jsonl_path)

        if ALLOW_DUPLICATES:
            remaining = list(tracks)
        else:
            remaining = [t for t in tracks if t["track_id"] not in self._processed_ids]
        if max_tracks and max_tracks > 0:
            remaining = remaining[:max_tracks]
            log.info(f"Tracks queued (limited): {len(remaining)}")
        elif remaining:
            log.info(f"Tracks queued: {len(remaining)}")
        else:
            log.info("No new tracks in input — waiting for additions")

        # 3. Scrape lyrics
        self._progress["status"] = "running"
        self._progress["total"] = len(remaining)
        metadata_cache: Dict[str, Dict[str, str]] = {}
        # Only fetch metadata from Spotify API for tracks missing title/artist.
        # If tracks.csv already has metadata (e.g. from embed page scraping),
        # skip the API call entirely to avoid slow 403 errors.
        missing_meta = [
            t["track_id"] for t in remaining
            if not t.get("title") or not t.get("artist")
        ]
        if missing_meta:
            log.info(f"Tracks missing metadata: {len(missing_meta)}/{len(remaining)}")
            self._update_metadata_cache(missing_meta, metadata_cache)
        else:
            log.info("All tracks have metadata from CSV — skipping API enrichment")

        if parallel:
            self._run_parallel(remaining, metadata_cache, workers)
        else:
            self._run_sequential(remaining, metadata_cache)

        # 4. Save final outputs
        self._save_outputs()

        # 6. Summary
        self._progress["status"] = "completed"
        self._progress["success"] = len(self.results)
        self._progress["failed"] = len(self.failed)
        self._progress["current_track"] = ""
        total = len(self.results) + len(self.failed)
        log.info("")
        log.info("=" * 62)
        log.info(f"  ✅  Success : {len(self.results):>6}")
        log.info(f"  ❌  Failed  : {len(self.failed):>6}")
        log.info(f"  📊  Total   : {total:>6}")
        log.info("=" * 62)


# ═══════════════════════════════════════════════════════════════════════════
#  CLI
# ═══════════════════════════════════════════════════════════════════════════

def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(
        description="🎵 Spotify Lyrics Batch Scraper — Production Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  python scrape_lyrics.py\n"
            "  python scrape_lyrics.py --parallel --workers 10\n"
            "  python scrape_lyrics.py -i custom_tracks.csv\n"
            "  python scrape_lyrics.py --max-tracks 200\n"
        ),
    )
    parser.add_argument(
        "-i", "--input",
        type=Path,
        default=INPUT_CSV,
        help=f"Input CSV (default: {INPUT_CSV})",
    )
    parser.add_argument(
        "--parallel",
        action="store_true",
        help="Enable multi-threaded processing",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help=f"Thread count for parallel mode (default: {DEFAULT_WORKERS})",
    )
    parser.add_argument(
        "--max-tracks",
        type=int,
        default=MAX_TRACKS,
        help=(
            "Max tracks to scrape in one run (0 = no limit). "
            f"Default: {MAX_TRACKS}"
        ),
    )
    args = parser.parse_args()

    pipeline = Pipeline()
    pipeline.run(
        input_file=args.input,
        parallel=args.parallel,
        workers=args.workers,
        max_tracks=args.max_tracks,
    )


if __name__ == "__main__":
    main()
