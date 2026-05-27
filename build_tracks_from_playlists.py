#!/usr/bin/env python3
"""
Build tracks.csv from Spotify playlists — NO PREMIUM / NO API KEY REQUIRED
===========================================================================

Scrapes Spotify embed pages to extract track data from public playlists.
Uses the structured JSON embedded in __NEXT_DATA__ which is freely accessible.

For additional metadata (release date, full artist list), optionally fetches
individual track embed pages.

Usage:
    python build_tracks_from_playlists.py                          # defaults (1000 tracks)
    python build_tracks_from_playlists.py --target 500             # custom target
    python build_tracks_from_playlists.py --playlists URL1 URL2    # custom playlists
    python build_tracks_from_playlists.py --no-enrich              # skip per-track enrichment
"""

import argparse
import csv
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import requests
from tqdm import tqdm

# ── User-Agent to mimic a browser ──────────────────────────────────────
USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

# Delay between requests to avoid rate limiting
REQUEST_DELAY: float = float(os.getenv("SCRAPE_DELAY", "0.3"))
ENRICH_DELAY: float = float(os.getenv("ENRICH_DELAY", "0.15"))
REQUEST_TIMEOUT: int = int(os.getenv("REQUEST_TIMEOUT", "20"))

# ── Default playlists (broad genre coverage for 1000+ unique tracks) ───
# Each playlist typically provides 30-80 tracks via the embed page.
DEFAULT_PLAYLISTS: List[Tuple[str, str]] = [
    # --- Major editorial playlists ---
    ("Today's Top Hits", "37i9dQZF1DXcBWIGoYBM5M"),
    ("Global Top 50", "37i9dQZEVXbMDoHDwVN2tF"),
    ("RapCaviar", "37i9dQZF1DX0XUsuxWHRQd"),
    ("Rock Classics", "37i9dQZF1DWXRqgorJj26U"),
    ("Viva Latino", "37i9dQZF1DX10zKzsJ2jva"),
    ("mint", "37i9dQZF1DX4dyzvuaRJ0n"),
    ("All Out 2010s", "37i9dQZF1DX5Ejj0EkURtP"),
    ("Chill Hits", "37i9dQZF1DX4WYpdgoIcn6"),
    ("Hot Hits Indonesia", "37i9dQZF1DX7uuy7v1Zf54"),
    ("Mega Hit Mix", "37i9dQZF1DXbYM3nMM0oPk"),
    ("All Out 2000s", "37i9dQZF1DX4o1oenSJRJd"),
    ("All Out 80s", "37i9dQZF1DX4UtSsGT1Sbe"),
    ("All Out 90s", "37i9dQZF1DXbTxRBGEoiSq"),
    ("Pop Rising", "37i9dQZF1DWUa8ZRTfalHk"),
    ("Hot Country", "37i9dQZF1DX1lVhptIYRda"),
    ("Beast Mode", "37i9dQZF1DWY5DnSsEeJaV"),
    ("Peaceful Piano", "37i9dQZF1DX4sWSpwq3LiO"),
    ("Songs to Sing in the Car", "37i9dQZF1DWWMOmoXKqHTD"),
    ("Mood Booster", "37i9dQZF1DX3rxVfibe1L0"),
    ("Soft Pop Hits", "37i9dQZF1DWTwnEm1IYyoj"),
    # --- Regional Top 50 ---
    ("Top 50 USA", "37i9dQZEVXbLRQDuF5jeBp"),
    ("Top 50 UK", "37i9dQZEVXbLnolsZ8PSNw"),
    ("Top 50 Indonesia", "37i9dQZEVXbObFQZ3JLcXt"),
    ("Viral 50 Global", "37i9dQZEVXbLiRSasKsNU9"),
    ("Top 50 Germany", "37i9dQZEVXbJiZcmkrIHGU"),
    ("Top 50 Brazil", "37i9dQZEVXbMXbN3EUUhlg"),
    ("Top 50 Mexico", "37i9dQZEVXbO3qyFxbkOE1"),
    ("Top 50 France", "37i9dQZEVXbIPWwFssbupI"),
    ("Top 50 Japan", "37i9dQZEVXbKXQ4mDTEBXq"),
    ("Top 50 South Korea", "37i9dQZEVXbNxXF4SkHj9F"),
    ("Top 50 India", "37i9dQZEVXbLZ52XmnySJg"),
    ("Top 50 Philippines", "37i9dQZEVXbNBz9cRCSFkY"),
    ("Top 50 Australia", "37i9dQZEVXbJPcfkRz0wJ0"),
    ("Top 50 Canada", "37i9dQZEVXbKj23U1GF4IR"),
    # --- Genre playlists ---
    ("I Love My 00s R&B", "37i9dQZF1DWYmmr74INQlb"),
    ("Indie Pop", "37i9dQZF1DWWEcRhUVtL8n"),
    ("Dance Party", "37i9dQZF1DXaXB8fQg7xif"),
    ("Happy Hits!", "37i9dQZF1DXdPec7aLTmlC"),
    ("K-Pop ON!", "37i9dQZF1DX9tPFwDMOaN1"),
    ("Baila Reggaeton", "37i9dQZF1DX1nyPI4WDLQR"),
    ("Arab X", "37i9dQZF1DX18jTM2l2fJY"),
    ("Hot Hits Japan", "37i9dQZF1DXafb0IuPwJyF"),
    ("Bollywood Butter", "37i9dQZF1DWVEj2GlVjEFJ"),
    ("African Heat", "37i9dQZF1DWYkaDif7Ztbp"),
    ("Alternative 90s", "37i9dQZF1DX4i0PhGkuiiK"),
    ("Classic Rock Workout", "37i9dQZF1DX3MU5XUozve7"),
    ("Throwback Jams", "37i9dQZF1DX8ky12eWIvcW"),
    ("Power Workout", "37i9dQZF1DX76Wlfdnj7AP"),
    ("Lofi Beats", "37i9dQZF1DWWQRwui0ExPn"),
    ("Hits Sertanejo", "37i9dQZF1DWTwzVdyRpXm1"),
    # --- Metal / Hard Rock ---
    ("Metal Essentials", "37i9dQZF1DWWOaP4H0w48c"),
    ("Rock Hard", "37i9dQZF1DX0pH2SQMRXnC"),
    ("Punk Essentials", "37i9dQZF1DXd6tJtr4qeot"),
    ("Nu Metal Generation", "37i9dQZF1DWVShKJds5LhR"),
    # --- Jazz / Blues / Soul ---
    ("Jazz Classics", "37i9dQZF1DXbITWG1ZJg9S"),
    ("Blues Classics", "37i9dQZF1DXd9rSDyQguIk"),
    ("Soul Classics", "37i9dQZF1DWUL6gJfTAKQr"),
    ("Jazz Rap", "37i9dQZF1DX8Kgdykz6OKj"),
    # --- Electronic / Dance ---
    ("Electronic Rising", "37i9dQZF1DX3ND264N08pv"),
    ("Techno Bunker", "37i9dQZF1DX6J5NfMJS675"),
    ("Bass Arcade", "37i9dQZF1DWY6tYEFs22tT"),
    ("House Party", "37i9dQZF1DXa8NOEUOYkr0"),
    # --- Country / Folk ---
    ("Country Gold", "37i9dQZF1DWYnwbYQ5HnZU"),
    ("Folk & Friends", "37i9dQZF1DWVGk9O9yGZAo"),
    ("Outlaw Country", "37i9dQZF1DX7Mq3mO5SSTc"),
    # --- R&B / Hip-Hop Era ---
    ("Get Turnt", "37i9dQZF1DWY4xHQp97fN6"),
    ("Most Necessary", "37i9dQZF1DX2RxBh64BHjQ"),
    ("Gold School", "37i9dQZF1DWVA1Gq4XHa6U"),
    ("Signed XOXO", "37i9dQZF1DX2A29LI7xHn1"),
    # --- Decades ---
    ("All Out 70s", "37i9dQZF1DWTJ7xPn4vNaz"),
    ("All Out 60s", "37i9dQZF1DXaKIA8E7WcJj"),
    ("2020s Hits", "37i9dQZF1DX18jTM2l2fJY"),
    # --- Latin ---
    ("Latin Pop Rising", "37i9dQZF1DX6ThddIjWuGT"),
    ("Reggaeton Classics", "37i9dQZF1DX8SfyqmSFDwe"),
    ("Salsa Classics", "37i9dQZF1DX7SeoIaFyTkA"),
    # --- Workout / Focus ---
    ("Workout Beats", "37i9dQZF1DX70RN3TfnGRh"),
    ("Focus Flow", "37i9dQZF1DWZeKCadgRdKQ"),
    ("Deep Focus", "37i9dQZF1DWZeKCadgRdKQ"),
    # --- World / Cultural ---
    ("Afropop", "37i9dQZF1DWYs2pvwxZDbL"),
    ("Desi Hip Hop", "37i9dQZF1DX13ZzXoot6v0"),
    ("Turkish Hits", "37i9dQZF1DX0LMljTwBBYB"),
    ("German Pop", "37i9dQZF1DX36edUJpD76c"),
    ("French Pop", "37i9dQZF1DWVqJKJZMIaQl"),
    # --- Chill / Ambient ---
    ("Chill Tracks", "37i9dQZF1DX4E3UdUs7fUx"),
    ("Ambient Relaxation", "37i9dQZF1DX3Ogo9pFvBkY"),
    ("Your Favorite Coffeehouse", "37i9dQZF1DX6ziVCJnEm59"),
    # --- Discover ---
    ("New Music Friday", "37i9dQZF1DX4JAvHpjipBk"),
    ("New Music Friday UK", "37i9dQZF1DX4W3aJJYMhHQ"),
    ("Release Radar", "37i9dQZEVXbcGf9IqHvdAq"),
    ("Rap Rotation", "37i9dQZF1DX7JMllcmmgJE"),
]

NEXT_DATA_RE = re.compile(
    r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>',
    re.DOTALL,
)


def _extract_playlist_id(value: str) -> str:
    """Extract playlist ID from URL, URI, or raw ID."""
    value = value.strip()
    if "open.spotify.com/playlist/" in value:
        part = value.split("open.spotify.com/playlist/")[1]
        return part.split("?")[0].split("/")[0]
    if value.startswith("spotify:playlist:"):
        return value.split(":")[-1]
    return value


def _parse_embed_json(html: str) -> Optional[Dict[str, Any]]:
    """Extract __NEXT_DATA__ JSON from a Spotify embed page."""
    m = NEXT_DATA_RE.search(html)
    if not m:
        return None
    try:
        return json.loads(m.group(1))
    except (json.JSONDecodeError, ValueError):
        return None


def fetch_playlist_tracks_embed(
    session: requests.Session,
    playlist_id: str,
    playlist_name: str,
) -> List[Dict[str, str]]:
    """
    Fetch tracks from a playlist via its embed page.
    Returns list of dicts with track metadata.
    """
    url = f"https://open.spotify.com/embed/playlist/{playlist_id}"

    try:
        resp = session.get(url, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            print(f"  ⚠️  HTTP {resp.status_code} for {playlist_name}")
            return []
    except Exception as e:
        print(f"  ❌ Connection error for {playlist_name}: {e}")
        return []

    data = _parse_embed_json(resp.text)
    if not data:
        print(f"  ⚠️  No JSON data found in embed page for {playlist_name}")
        return []

    entity = (
        data.get("props", {})
        .get("pageProps", {})
        .get("state", {})
        .get("data", {})
        .get("entity", {})
    )

    track_list = entity.get("trackList", [])
    if not track_list:
        print(f"  ⚠️  Empty track list for {playlist_name}")
        return []

    tracks: List[Dict[str, str]] = []
    for item in track_list:
        uri = item.get("uri", "")
        if not uri.startswith("spotify:track:"):
            continue

        track_id = uri.split(":")[-1]
        title = item.get("title", "")
        artist = item.get("subtitle", "")
        duration_ms = str(item.get("duration", ""))
        explicit = str(item.get("isExplicit", ""))

        tracks.append({
            "track_id": track_id,
            "title": title,
            "artist": artist,
            "album": "",  # Not available in playlist embed
            "release_date": "",  # Not available in playlist embed
            "duration_ms": duration_ms,
            "popularity": "",  # Not available in embed pages
            "explicit": explicit,
            "spotify_url": f"https://open.spotify.com/track/{track_id}",
        })

    return tracks


def enrich_track_metadata(
    session: requests.Session,
    tracks: List[Dict[str, str]],
    batch_size: int = 50,
) -> List[Dict[str, str]]:
    """
    Enrich tracks with additional metadata from individual embed track pages.
    This fetches release_date, proper artist list, etc.
    """
    total = len(tracks)
    enriched_count = 0
    failed_count = 0

    print(f"\n📝 Enriching {total} tracks with detailed metadata...")
    print("   (fetching individual embed track pages for release dates)")

    for track in tqdm(tracks, desc="Enriching", unit="track"):
        tid = track["track_id"]
        url = f"https://open.spotify.com/embed/track/{tid}"

        try:
            resp = session.get(url, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                failed_count += 1
                continue

            data = _parse_embed_json(resp.text)
            if not data:
                failed_count += 1
                continue

            entity = (
                data.get("props", {})
                .get("pageProps", {})
                .get("state", {})
                .get("data", {})
                .get("entity", {})
            )

            # Update artist with proper structured data
            artists = entity.get("artists", [])
            if artists:
                artist_names = ", ".join(
                    a.get("name", "") for a in artists if a.get("name")
                )
                if artist_names:
                    track["artist"] = artist_names

            # Update title from track page (more accurate)
            name = entity.get("name", "") or entity.get("title", "")
            if name:
                track["title"] = name

            # Release date
            release_date = entity.get("releaseDate")
            if isinstance(release_date, dict):
                iso = release_date.get("isoString", "")
                if iso:
                    # Extract just the date part (YYYY-MM-DD)
                    track["release_date"] = iso.split("T")[0]
            elif isinstance(release_date, str):
                track["release_date"] = release_date

            # Duration (more accurate from track page)
            duration = entity.get("duration")
            if duration:
                track["duration_ms"] = str(duration)

            # Explicit
            is_explicit = entity.get("isExplicit")
            if is_explicit is not None:
                track["explicit"] = str(is_explicit)

            enriched_count += 1

        except Exception as e:
            failed_count += 1
            continue

        time.sleep(ENRICH_DELAY)

    print(f"\n✅ Enriched: {enriched_count}/{total} tracks")
    if failed_count:
        print(f"⚠️  Failed to enrich: {failed_count} tracks")

    return tracks


def write_tracks_csv(
    path: Path,
    tracks: List[Dict[str, str]],
    fieldnames: List[str],
) -> None:
    """Write tracks to CSV with all metadata columns."""
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for track in tracks:
            writer.writerow({k: track.get(k, "") for k in fieldnames})


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build tracks.csv from Spotify playlists (No Premium Required)",
    )
    parser.add_argument(
        "--playlists",
        nargs="*",
        default=[],
        help="Playlist URLs, URIs, or IDs. If omitted, uses default popular playlists.",
    )
    parser.add_argument(
        "--target",
        type=int,
        default=5000,
        help="Target number of unique track IDs (default: 5000).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("tracks.csv"),
        help="Output CSV path (default: tracks.csv).",
    )
    parser.add_argument(
        "--no-enrich",
        action="store_true",
        help="Skip per-track enrichment (faster, but no release dates).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=REQUEST_DELAY,
        help=f"Delay between playlist fetches in seconds (default: {REQUEST_DELAY}).",
    )
    args = parser.parse_args()

    print("=" * 62)
    print("  🎵  Spotify Playlist Track Builder")
    print("      No Premium / No API Key Required")
    print("=" * 62)
    print()

    session = requests.Session()
    session.headers.update({
        "User-Agent": USER_AGENT,
        "Accept-Language": "en",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    })

    # Determine playlists to use
    playlists: List[Tuple[str, str]] = []
    if args.playlists:
        for item in args.playlists:
            pid = _extract_playlist_id(item)
            playlists.append((f"Custom ({pid[:12]}...)", pid))
    else:
        playlists = list(DEFAULT_PLAYLISTS)

    print(f"🎯 Target: {args.target} unique tracks")
    print(f"📂 Playlists to scan: {len(playlists)}")
    print(f"⏱️  Delay: {args.delay}s between playlists, {ENRICH_DELAY}s between enrichments")
    print()

    # Collect tracks, deduplicating by track_id
    all_tracks: List[Dict[str, str]] = []
    seen_ids: Set[str] = set()

    for i, (name, playlist_id) in enumerate(playlists):
        print(f"🔍 [{i+1}/{len(playlists)}] Fetching: {name}")
        playlist_tracks = fetch_playlist_tracks_embed(
            session=session,
            playlist_id=playlist_id,
            playlist_name=name,
        )

        new_count = 0
        for track in playlist_tracks:
            tid = track["track_id"]
            if tid not in seen_ids:
                seen_ids.add(tid)
                all_tracks.append(track)
                new_count += 1

        print(f"  📊 {len(playlist_tracks)} found, {new_count} new (total: {len(all_tracks)})")

        if len(all_tracks) >= args.target:
            print(f"\n🎯 Reached target of {args.target} tracks!")
            break

        time.sleep(args.delay)

    # Trim to target
    if len(all_tracks) > args.target:
        all_tracks = all_tracks[:args.target]

    if not all_tracks:
        print("\n❌ No tracks found! Check your internet connection.")
        sys.exit(1)

    # Optionally enrich with individual track pages
    if not args.no_enrich:
        all_tracks = enrich_track_metadata(session, all_tracks)

    # Define output columns
    fieldnames = [
        "track_id",
        "title",
        "artist",
        "album",
        "release_date",
        "duration_ms",
        "popularity",
        "explicit",
        "spotify_url",
    ]

    # Write output
    write_tracks_csv(args.output, all_tracks, fieldnames)

    print()
    print("=" * 62)
    print(f"  ✅  Wrote {len(all_tracks)} unique tracks to {args.output}")
    print("=" * 62)

    if len(all_tracks) < args.target:
        print(f"\n⚠️  Only found {len(all_tracks)}/{args.target} tracks.")
        print("   Add more playlists with --playlists to reach the target.")
    else:
        # Show quick stats
        with_date = sum(1 for t in all_tracks if t.get("release_date"))
        with_artist = sum(1 for t in all_tracks if t.get("artist"))
        print(f"\n📊 Stats:")
        print(f"   Tracks with artist: {with_artist}/{len(all_tracks)}")
        print(f"   Tracks with release date: {with_date}/{len(all_tracks)}")


if __name__ == "__main__":
    main()
