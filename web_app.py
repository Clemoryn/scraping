#!/usr/bin/env python3
"""
Flask Web UI for Spotify Lyrics Scraper
========================================

Provides a browser-based dashboard to:
  • Start / pause / stop scraping sessions
  • Monitor real-time progress
  • Browse past sessions and view results in a spreadsheet
  • View failed tracks and error details

Usage:
    python web_app.py                # runs on http://localhost:5000
    python web_app.py --port 8888    # custom port
"""

import argparse
import json
import os
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from flask import Flask, jsonify, render_template, request

from scrape_lyrics import INPUT_CSV, EXTRA_INPUT_CSV, OUTPUT_DIR, Pipeline

app = Flask(__name__)


# ═══════════════════════════════════════════════════════════════════════════
#  SCRAPE SESSION MANAGER
# ═══════════════════════════════════════════════════════════════════════════

class ScrapeManager:
    """Manages background scraping threads with pause/stop/start controls."""

    def __init__(self) -> None:
        self.pipeline: Optional[Pipeline] = None
        self.thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._start_time: Optional[float] = None

    @property
    def is_running(self) -> bool:
        return self.thread is not None and self.thread.is_alive()

    def start(self, max_tracks: int = 2500) -> tuple:
        with self._lock:
            if self.is_running:
                return False, "A scraping session is already running"

            self.pipeline = Pipeline()
            self._start_time = time.time()
            self.thread = threading.Thread(
                target=self._run_pipeline,
                args=(max_tracks,),
                daemon=True,
            )
            self.thread.start()
            return True, f"Started scraping {max_tracks} tracks"

    def _run_pipeline(self, max_tracks: int) -> None:
        try:
            self.pipeline.run(
                input_file=INPUT_CSV,
                parallel=False,
                max_tracks=max_tracks,
            )
        except Exception as exc:
            if self.pipeline:
                self.pipeline._progress["status"] = "error"
                self.pipeline._progress["current_track"] = str(exc)[:200]

    def pause(self) -> tuple:
        if self.pipeline and self.is_running:
            self.pipeline.request_pause()
            return True, "Paused"
        return False, "Not running"

    def resume(self) -> tuple:
        if self.pipeline and self.is_running:
            self.pipeline.resume()
            return True, "Resumed"
        return False, "Not running"

    def stop(self) -> tuple:
        if self.pipeline and self.is_running:
            self.pipeline.request_stop()
            return True, "Stop requested — saving progress"
        return False, "Not running"

    def get_status(self) -> Dict[str, Any]:
        if not self.pipeline:
            return {
                "status": "idle",
                "current": 0,
                "total": 0,
                "success": 0,
                "failed": 0,
                "current_track": "",
                "phase": "",
                "elapsed": 0,
                "is_running": False,
            }

        progress = self.pipeline.get_progress()
        progress["is_running"] = self.is_running
        progress["elapsed"] = (
            round(time.time() - self._start_time, 1) if self._start_time else 0
        )

        # If thread finished but status wasn't updated
        if not self.is_running and progress["status"] == "running":
            progress["status"] = "completed"

        return progress


manager = ScrapeManager()


# ═══════════════════════════════════════════════════════════════════════════
#  ROUTES
# ═══════════════════════════════════════════════════════════════════════════

@app.route("/")
def index():
    return render_template("index.html")


# ── Scraping control ────────────────────────────────────────────────────

@app.route("/api/start", methods=["POST"])
def api_start():
    data = request.get_json() or {}
    max_tracks = int(data.get("max_tracks", 2500))
    ok, msg = manager.start(max_tracks)
    return jsonify({"ok": ok, "message": msg})


@app.route("/api/pause", methods=["POST"])
def api_pause():
    ok, msg = manager.pause()
    return jsonify({"ok": ok, "message": msg})


@app.route("/api/resume", methods=["POST"])
def api_resume():
    ok, msg = manager.resume()
    return jsonify({"ok": ok, "message": msg})


@app.route("/api/stop", methods=["POST"])
def api_stop():
    ok, msg = manager.stop()
    return jsonify({"ok": ok, "message": msg})


@app.route("/api/status")
def api_status():
    return jsonify(manager.get_status())


# ── Sessions ────────────────────────────────────────────────────────────

@app.route("/api/sessions")
def api_sessions():
    """List all scraping sessions from the output directory."""
    sessions: List[Dict[str, Any]] = []
    output_dir = Path("output")
    if not output_dir.exists():
        return jsonify(sessions)

    for f in sorted(output_dir.glob("dataset_*.json"), reverse=True):
        if f.name.startswith("failed_"):
            continue

        name = f.stem
        try:
            with open(f, encoding="utf-8") as fh:
                data = json.load(fh)
            count = len(data) if isinstance(data, list) else 0
        except Exception:
            count = 0

        # Check for corresponding failed file
        failed_file = output_dir / f"failed_{name}.json"
        failed_count = 0
        if failed_file.exists():
            try:
                with open(failed_file, encoding="utf-8") as fh:
                    failed_data = json.load(fh)
                failed_count = len(failed_data) if isinstance(failed_data, list) else 0
            except Exception:
                pass

        stat = f.stat()
        sessions.append({
            "name": name,
            "filename": f.name,
            "success": count,
            "failed": failed_count,
            "total": count + failed_count,
            "date": datetime.fromtimestamp(stat.st_mtime).strftime("%Y-%m-%d %H:%M"),
            "size_kb": round(stat.st_size / 1024, 1),
        })

    return jsonify(sessions)


@app.route("/api/sessions/<name>")
def api_session_data(name: str):
    """Return paginated, searchable session data."""
    page = request.args.get("page", 1, type=int)
    per_page = request.args.get("per_page", 50, type=int)
    search = request.args.get("search", "", type=str).strip().lower()
    sort_by = request.args.get("sort_by", "", type=str)
    sort_dir = request.args.get("sort_dir", "asc", type=str)

    filepath = Path("output") / f"{name}.json"
    if not filepath.exists():
        return jsonify({"error": "Session not found"}), 404

    try:
        with open(filepath, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, list):
            data = []
    except Exception:
        return jsonify({"error": "Failed to read session"}), 500

    # Search
    if search:
        data = [
            item for item in data
            if search in (item.get("title") or "").lower()
            or search in (item.get("artist") or "").lower()
            or search in (item.get("language") or "").lower()
            or search in (item.get("album") or "").lower()
        ]

    # Sort
    if sort_by and sort_by in ("title", "artist", "language", "album", "release_date"):
        reverse = sort_dir == "desc"
        data.sort(key=lambda x: (x.get(sort_by) or "").lower(), reverse=reverse)

    total = len(data)
    start = (page - 1) * per_page
    end = start + per_page
    items = data[start:end]

    # Truncate lyrics for table view
    for item in items:
        lyrics = item.get("lyrics", "")
        item["lyrics_preview"] = (lyrics[:150] + "…") if len(lyrics) > 150 else lyrics

    return jsonify({
        "items": items,
        "total": total,
        "page": page,
        "per_page": per_page,
        "pages": max(1, (total + per_page - 1) // per_page),
    })


@app.route("/api/sessions/<name>/failed")
def api_session_failed(name: str):
    """Return failed tracks for a session."""
    filepath = Path("output") / f"failed_{name}.json"
    if not filepath.exists():
        return jsonify({"items": [], "total": 0})

    try:
        with open(filepath, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, list):
            data = []
    except Exception:
        return jsonify({"error": "Failed to read"}), 500

    return jsonify({"items": data, "total": len(data)})


@app.route("/api/sessions/<name>/track/<track_id>")
def api_track_lyrics(name: str, track_id: str):
    """Return full lyrics for a specific track."""
    filepath = Path("output") / f"{name}.json"
    if not filepath.exists():
        return jsonify({"error": "Session not found"}), 404

    try:
        with open(filepath, encoding="utf-8") as f:
            data = json.load(f)
        for item in data:
            if item.get("trackid") == track_id:
                return jsonify(item)
        return jsonify({"error": "Track not found"}), 404
    except Exception:
        return jsonify({"error": "Failed to read"}), 500


# ═══════════════════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Spotify Lyrics Scraper Web UI")
    parser.add_argument("--port", type=int, default=5000, help="Port (default: 5000)")
    parser.add_argument("--host", default="0.0.0.0", help="Host (default: 0.0.0.0)")
    args = parser.parse_args()

    print(f"\n🎵 Spotify Lyrics Scraper — Web UI")
    print(f"   http://localhost:{args.port}\n")
    app.run(host=args.host, port=args.port, debug=False, threaded=True)
