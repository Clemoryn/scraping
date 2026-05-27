# 🎵 Spotify Lyrics Batch Scraper

Production-grade pipeline for scraping Spotify lyrics at scale (1000+ tracks), with a real-time web dashboard for monitoring and control.

> **No Spotify Premium required!** This project uses Spotify's public embed pages
> to collect track data — no API keys or Premium subscription needed.

---

## Table of Contents

- [System Overview](#system-overview)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [How It Works — Step by Step](#how-it-works--step-by-step)
  - [Step 1: Track Collection](#step-1-track-collection-build_tracks_from_playlistspy)
  - [Step 2: Lyrics Scraping](#step-2-lyrics-scraping-scrape_lyricspy)
  - [Step 3: Web Dashboard](#step-3-web-dashboard-web_apppy)
- [Quick Start](#quick-start)
- [Output Formats](#output-formats)
- [Configuration Reference](#configuration-reference)
- [Features](#features)
- [Verify the Lyrics API](#verify-the-lyrics-api)

---

## System Overview

This project is a **three-stage pipeline** that:

1. **Collects track metadata** from public Spotify playlist embed pages → `tracks.csv`
2. **Scrapes lyrics** for each track via a local Docker-based lyrics API → `output/` directory
3. **Provides a web dashboard** (Flask) to start/pause/stop scraping and browse results in real-time

The entire system avoids the need for Spotify Premium, OAuth, or rate-limited official APIs by leveraging publicly accessible embed endpoints.

---

## Architecture

```
┌────────────────────────────────────────────────────────────────────┐
│                        DATA COLLECTION                             │
│                                                                    │
│  build_tracks_from_playlists.py                                    │
│  ┌─────────────────────┐                                           │
│  │ Spotify Embed Pages  │  /embed/playlist/{id}  →  __NEXT_DATA__ │
│  │ (No Auth Required)   │  /embed/track/{id}     →  release_date  │
│  └────────┬────────────┘                                           │
│           ▼                                                        │
│      tracks.csv  (5000+ tracks with metadata)                      │
└────────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌────────────────────────────────────────────────────────────────────┐
│                        LYRICS SCRAPING                             │
│                                                                    │
│  scrape_lyrics.py  (Pipeline class)                                │
│  ┌──────────────────┐    ┌──────────────────────────┐              │
│  │ Metadata Sources  │    │ Lyrics Source             │              │
│  │  • Spotify API    │    │  • Docker: spotify-lyrics │              │
│  │  • oEmbed         │    │    -api (port 8080)       │              │
│  │  • Track Page     │    │  • GET /?trackid=X        │              │
│  │  • MusicBrainz    │    │    &format=raw            │              │
│  │  • CSV fallback   │    └──────────┬───────────────┘              │
│  └──────────┬───────┘               │                              │
│             └───────────┬───────────┘                              │
│                         ▼                                          │
│                    output/ directory                                │
│                    ├── dataset_N(date).json                         │
│                    ├── dataset_N(date).jsonl                        │
│                    ├── dataset_N(date).csv                          │
│                    ├── failed_dataset_N(date).json                  │
│                    ├── results.csv  (aggregate across runs)         │
│                    └── manifest.json                                │
└────────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌────────────────────────────────────────────────────────────────────┐
│                        WEB DASHBOARD                               │
│                                                                    │
│  web_app.py  (Flask on port 5000)                                  │
│  ┌────────────────────────────────────────────────────────┐        │
│  │ • Start / Pause / Resume / Stop controls               │        │
│  │ • Real-time progress bar & rate counter                │        │
│  │ • Session browser (sidebar)                            │        │
│  │ • Searchable, sortable, paginated results table        │        │
│  │ • Lyrics modal viewer                                  │        │
│  │ • Failed tracks tab with error details                 │        │
│  └────────────────────────────────────────────────────────┘        │
└────────────────────────────────────────────────────────────────────┘
```

---

## Project Structure

```
spotifyAPI/
├── .env                              # Secrets & tuning parameters
├── docker-compose.yml                # Lyrics API container definition
├── requirements.txt                  # Python dependencies
├── tracks.csv                        # Input: track IDs + metadata
├── build_tracks_from_playlists.py    # Stage 1: Collect tracks from playlists
├── scrape_lyrics.py                  # Stage 2: Core scraping pipeline
├── web_app.py                        # Stage 3: Flask web dashboard
├── templates/
│   └── index.html                    # Dashboard UI (single-page app)
└── output/                           # All scraping results
    ├── dataset_N(date).json          # Per-run JSON output
    ├── dataset_N(date).jsonl         # Per-run JSONL (stream-friendly)
    ├── dataset_N(date).csv           # Per-run CSV output
    ├── failed_dataset_N(date).json   # Failed tracks + error reasons
    ├── results.csv                   # Aggregate CSV (appended each run)
    ├── manifest.json                 # Latest run metadata
    └── checkpoint.json               # Resume state (auto-deleted on completion)
```

---

## How It Works — Step by Step

### Step 1: Track Collection (`build_tracks_from_playlists.py`)

**Purpose:** Build a `tracks.csv` file containing thousands of unique Spotify track IDs and metadata, without requiring any API keys.

**How it works:**

1. **Fetches playlist embed pages** — For each of 80+ default playlists (spanning genres from Pop to Metal, K-Pop to Jazz, and regional Top 50 charts), the script requests `https://open.spotify.com/embed/playlist/{id}`.

2. **Parses `__NEXT_DATA__` JSON** — Spotify embed pages contain a `<script id="__NEXT_DATA__">` tag with structured JSON. The script extracts the `trackList` array, which includes each track's URI, title, subtitle (artist), duration, and explicit flag.

3. **Deduplicates by track ID** — As tracks are collected from multiple playlists, duplicates are removed. Collection stops when the target count (default: 5000) is reached.

4. **Enriches with individual track pages** (optional) — For each track, the script fetches `https://open.spotify.com/embed/track/{id}` to get additional metadata not available in the playlist view: release date, full artist list, and more accurate duration.

5. **Writes `tracks.csv`** — The final CSV contains columns: `track_id`, `title`, `artist`, `album`, `release_date`, `duration_ms`, `popularity`, `explicit`, `spotify_url`.

**Key design decisions:**
- Uses embed pages (publicly accessible) instead of the official API
- 80+ built-in playlists covering diverse genres and regions
- Configurable request delays (`SCRAPE_DELAY`, `ENRICH_DELAY`) to avoid rate limiting
- `--no-enrich` flag to skip per-track enrichment for faster runs

---

### Step 2: Lyrics Scraping (`scrape_lyrics.py`)

**Purpose:** For each track in `tracks.csv`, fetch the full lyrics text and produce structured output files.

This is the core of the project — a 1685-line production pipeline with the following major components:

#### 2a. Lyrics Client (`LyricsClient`)

Fetches lyrics from a **local Docker container** running [`akashrchandran/spotify-lyrics-api`](https://github.com/akashrchandran/spotify-lyrics-api) on port 8080.

- **Endpoint:** `GET /?trackid={id}&format=raw`
- **Retry logic:** Up to `RETRY_COUNT` attempts with exponential backoff
- **HTTP 429 handling:** Respects `Retry-After` header, with capped wait times
- **Response parsing:** Handles multiple lyrics formats:
  - Raw string (`"line1\nline2\n..."`)
  - List of strings (`["line1", "line2"]`)
  - List of objects (`[{"words": "lyric text", "startTimeMs": ...}]`)
- **Returns:** `(success, lines, sync_type, language, title, artist, error_reason)`

#### 2b. Metadata Enrichment (`SpotifyClient`)

A multi-layered metadata resolution system with 5 fallback sources (in priority order):

| Priority | Source | Auth Required | What it provides |
|----------|--------|---------------|-----------------|
| 1 | Spotify Web API | Yes (Client Credentials) | title, artist via batch endpoint (`/v1/tracks`) |
| 2 | Spotify oEmbed | No | title, artist from `open.spotify.com/oembed` |
| 3 | Spotify Track Page | No | title, artist parsed from HTML (`og:title`, LD+JSON, `__NEXT_DATA__`) |
| 4 | MusicBrainz | No | artist lookup by title (minimum score: 85) |
| 5 | CSV columns | No | title, artist from `tracks.csv` input |

The system is designed so that **if you have no API credentials at all**, it still works — it just uses oEmbed, track page scraping, and the CSV data.

#### 2c. Adaptive Rate Limiter (`AdaptiveRateLimiter`)

Dynamically adjusts request spacing based on the ratio of HTTP 429 responses:

- Maintains a sliding window (last 20 requests)
- If 429 ratio exceeds 25%, **doubles** the delay (up to 10s max)
- After 10 consecutive successes, **reduces** delay by 15% (down to base delay)
- Logged statistics every checkpoint interval

#### 2d. Pipeline Orchestrator (`Pipeline`)

The main `Pipeline` class ties everything together:

1. **Load tracks** from `tracks.csv` (and optional `tracks_extra.csv`), deduplicate
2. **Load checkpoint** — if a previous run was interrupted, resume from where it left off
3. **Enrich metadata** — batch-fetch from Spotify API (only for tracks missing title/artist)
4. **Scrape lyrics** — sequential or parallel processing with progress tracking
5. **Retry 429 failures** — after the main pass, re-attempt all rate-limited tracks with slower pacing
6. **Save outputs** — JSON, JSONL, CSV, failed tracks report, manifest, and aggregate CSV
7. **Clean up** — remove checkpoint file on successful completion

**Processing modes:**
- **Sequential** (default): One track at a time with adaptive rate limiting. Safest for large batches.
- **Parallel**: Multi-threaded via `ThreadPoolExecutor` with configurable worker count.

**Text normalization:**
- Strips synced lyric timestamps (`[01:23.45]`)
- Collapses multiple spaces
- Filters placeholder values (`"title"`, `"artist"`, `"unknown"`, `"n/a"`)
- Auto-detects language via `langdetect` (if lyrics ≥ 200 chars)

**Output naming:** Files are auto-named as `dataset_N(YYYY-MM-DD)` with auto-incrementing index to prevent overwrites.

---

### Step 3: Web Dashboard (`web_app.py`)

**Purpose:** Browser-based UI to control scraping sessions and browse results.

Built with **Flask** (backend) and a **single-page vanilla JS/CSS frontend** (`templates/index.html`).

#### Backend (`web_app.py`)

The `ScrapeManager` class wraps the `Pipeline` in a background `threading.Thread` with start/pause/stop controls:

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | Serve the dashboard HTML |
| `/api/start` | POST | Start a new scraping session (accepts `max_tracks`) |
| `/api/pause` | POST | Pause the running session |
| `/api/resume` | POST | Resume a paused session |
| `/api/stop` | POST | Gracefully stop (saves progress) |
| `/api/status` | GET | Get real-time progress (current, total, success, failed, elapsed) |
| `/api/sessions` | GET | List all past sessions from `output/` directory |
| `/api/sessions/<name>` | GET | Paginated, searchable, sortable session data |
| `/api/sessions/<name>/failed` | GET | Failed tracks for a session |
| `/api/sessions/<name>/track/<id>` | GET | Full lyrics for a specific track |

#### Frontend (`templates/index.html`)

A dark-themed, glassmorphism-styled single-page application:

- **Sidebar:** Lists all past scraping sessions with success/fail counts
- **Control Panel:** Start/Pause/Resume/Stop buttons + track count input
- **Progress Bar:** Real-time progress with stats (tracks/min rate, elapsed time)
- **Results Table:** Sortable columns (title, artist, language, album), search filter, pagination (50/page)
- **Failed Tab:** View failed tracks with error reasons and attempt counts
- **Lyrics Modal:** Click any row to view full lyrics in a modal overlay
- **1-second polling** to `/api/status` for live updates

---

## Quick Start

### 1. Clone and set up

```bash
# Create and activate virtual environment
python3 -m venv venv
source venv/bin/activate    # Linux/Mac
pip install -r requirements.txt
```

### 2. Configure `.env`

Get your `SP_DC` cookie from Spotify (required for the lyrics Docker API):

1. Log in to [open.spotify.com](https://open.spotify.com) in your browser
2. Open DevTools → Application → Cookies → `sp_dc`
3. Copy the value into `.env`

```env
SP_DC=your_sp_dc_cookie_here
LYRICS_API_BASE=http://localhost:8080
```

Optionally, add Spotify API credentials for richer metadata:

```env
SPOTIFY_CLIENT_ID=your_client_id
SPOTIFY_CLIENT_SECRET=your_client_secret
```

### 3. Start the Lyrics API (Docker)

```bash
docker compose up -d
```

This starts the `akashrchandran/spotify-lyrics-api` container on port 8080.

### 4. Build `tracks.csv`

```bash
# Default: 5000 tracks from 80+ diverse playlists
python build_tracks_from_playlists.py

# Custom target
python build_tracks_from_playlists.py --target 1000

# Skip per-track enrichment (faster, no release dates)
python build_tracks_from_playlists.py --no-enrich

# Use your own playlists
python build_tracks_from_playlists.py --playlists \
    https://open.spotify.com/playlist/YOUR_ID_1 \
    https://open.spotify.com/playlist/YOUR_ID_2
```

### 5. Scrape lyrics

**Option A — Command Line:**

```bash
python scrape_lyrics.py                        # sequential (default)
python scrape_lyrics.py --parallel             # parallel, 5 workers
python scrape_lyrics.py --parallel --workers 10
python scrape_lyrics.py --max-tracks 200       # limit per run
python scrape_lyrics.py -i custom_tracks.csv   # custom input
```

**Option B — Web Dashboard:**

```bash
python web_app.py                # http://localhost:5000
python web_app.py --port 8888   # custom port
```

Then open `http://localhost:5000` in your browser, set the track count, and click **Start**.

---

## Output Formats

Results are saved in the `output/` directory with auto-incrementing names:

| File | Format | Description |
|------|--------|-------------|
| `dataset_N(date).json` | JSON array | All successful tracks with full metadata |
| `dataset_N(date).jsonl` | JSONL | One JSON object per line (stream-friendly) |
| `dataset_N(date).csv` | CSV | Tabular format with all fields |
| `failed_dataset_N(date).json` | JSON array | Failed tracks with error reasons |
| `results.csv` | CSV | Aggregate across all runs (appended) |
| `manifest.json` | JSON | Metadata about the latest run |

#### JSON record format

```json
{
  "title": "Never Gonna Give You Up",
  "artist": "Rick Astley",
  "lyrics": "We're no strangers to love\nYou know the rules and so do I",
  "trackid": "4uLU6hMCjMI75M1A2tKUQC",
  "language": "en",
  "album": "",
  "release_date": "1987-11-12",
  "duration_ms": "213573",
  "popularity": "",
  "explicit": "False",
  "spotify_url": "https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC"
}
```

#### Aggregate CSV columns (Indonesian headers)

The `results.csv` uses localized column names: `judul`, `penyanyi`, `lirik`, `language`, `album`, `release_date`, `duration_ms`, `popularity`, `explicit`, `spotify_url`.

---

## Configuration Reference

All configuration is via the `.env` file or environment variables.

### Core Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `SP_DC` | — | **Required.** Spotify `sp_dc` cookie for the lyrics Docker API |
| `LYRICS_API_BASE` | `http://localhost:8080` | URL of the lyrics Docker container |

### Spotify API (Optional)

| Variable | Default | Description |
|----------|---------|-------------|
| `SPOTIFY_CLIENT_ID` | — | Spotify Web API client ID |
| `SPOTIFY_CLIENT_SECRET` | — | Spotify Web API client secret |
| `ALLOW_OEMBED_FALLBACK` | `true` | Use Spotify oEmbed when API creds are missing |
| `SPOTIFY_OEMBED_DELAY` | `0.2` | Delay between oEmbed requests (seconds) |
| `SPOTIFY_TRACK_PAGE_DELAY` | `0.2` | Delay between track page requests (seconds) |
| `SPOTIFY_HTTP_USER_AGENT` | `Mozilla/5.0 ...` | User-Agent for HTTP requests |

### MusicBrainz Fallback

| Variable | Default | Description |
|----------|---------|-------------|
| `ALLOW_MUSICBRAINZ_FALLBACK` | `true` | Use MusicBrainz when artist is missing |
| `MUSICBRAINZ_DELAY` | `1.0` | Delay between MusicBrainz API requests |
| `MUSICBRAINZ_MIN_SCORE` | `85` | Minimum match score (0–100) |

### Scraping Tuning

| Variable | Default | Description |
|----------|---------|-------------|
| `RETRY_COUNT` | `2` | Max retry attempts per track |
| `RETRY_DELAY` | `2.0` | Base delay between retries (seconds) |
| `RATE_LIMIT_DELAY` | `1.0` | Base inter-request delay (seconds) |
| `RETRY_429_DELAY` | `3.0` | Base delay for 429 retry queue |
| `RETRY_429_MAX_WAIT` | `10.0` | Max wait on 429 (seconds) |
| `MAX_TRACK_TIME` | `20.0` | Timeout per track (seconds) |
| `REQUEST_TIMEOUT` | `10` | HTTP request timeout (seconds) |
| `MAX_WORKERS` | `5` | Thread count for parallel mode |
| `MAX_TRACKS` | `0` | Max tracks per run (0 = no limit) |
| `CHECKPOINT_EVERY` | `25` | Save checkpoint every N tracks |
| `ALLOW_DUPLICATES` | `false` | Allow re-scraping already processed tracks |
| `LANG_DETECT_MIN_CHARS` | `200` | Minimum lyric length for language detection |
| `LOG_LEVEL` | `INFO` | Logging level (DEBUG, INFO, WARNING, ERROR) |

---

## Features

- **No Premium Required** — Uses Spotify embed pages (free, no auth)
- **5000+ Tracks** — Pulls from 80+ diverse playlists across genres and regions
- **Rich Metadata** — Title, artist, release date, duration, explicit flag
- **5-Layer Metadata Fallback** — Spotify API → oEmbed → Track Page → MusicBrainz → CSV
- **Adaptive Rate Limiting** — Dynamically adjusts request speed based on 429 responses
- **Retry Queue** — Automatically re-attempts rate-limited tracks at slower pace
- **Checkpoint / Resume** — Never lose progress on large batches
- **Parallel Mode** — Multi-threaded with configurable workers
- **Language Detection** — Auto-detects lyrics language via `langdetect`
- **Web Dashboard** — Real-time monitoring with start/pause/stop controls
- **Multiple Output Formats** — JSON, JSONL, CSV, aggregate CSV
- **Robust Normalization** — Handles strings, lists, dicts, null, synced timestamps

---

## Verify the Lyrics API

```bash
# Check if the Docker container is running
docker compose ps

# Test a single track
curl "http://localhost:8080/?trackid=4uLU6hMCjMI75M1A2tKUQC&format=raw"

# Extract just the lyrics text
curl -s "http://localhost:8080/?trackid=4uLU6hMCjMI75M1A2tKUQC&format=raw" \
  | python3 -c "import json,sys; print(json.load(sys.stdin)['lines'])"
```
