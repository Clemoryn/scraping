#!/usr/bin/env python3
"""
Auto-runner: Keep scraping until we reach 1500 successful lyrics.
================================================================

This script:
  1. Checks existing successes in output JSON files
  2. Runs the scraper pipeline with rate-limit-friendly settings
  3. Loops until total successes >= 1500
  4. Collects everything into a single final combined output

Usage:
    python run_until_1500.py
"""

import csv
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

# Apply rate-limit-friendly settings BEFORE importing scrape_lyrics
# These override the .env defaults to be gentler on Spotify's rate limits
os.environ["RATE_LIMIT_DELAY"] = "3.0"       # 3s between requests (was 1.0s)
os.environ["RETRY_429_DELAY"] = "10.0"        # 10s wait on 429 (was 3.0s)
os.environ["RETRY_429_MAX_WAIT"] = "30.0"     # up to 30s for 429 (was 10s)
os.environ["RETRY_COUNT"] = "3"               # 3 retries (was 2)
os.environ["RETRY_DELAY"] = "5.0"             # 5s between retries (was 2.0s)
os.environ["CHECKPOINT_EVERY"] = "10"         # checkpoint more frequently

sys.path.insert(0, str(Path(__file__).parent))

from scrape_lyrics import Pipeline, INPUT_CSV, EXTRA_INPUT_CSV, OUTPUT_DIR


TARGET_SUCCESS = 1500
BATCH_SIZE = 300   # smaller batches to avoid long 429 streaks
PAUSE_BETWEEN_RUNS = 60  # 60s cooldown between runs
MAX_RUNS = 50      # safety limit


def count_successes_in_json_files() -> int:
    """Count total successes across all dataset JSON files."""
    total = 0
    for f in OUTPUT_DIR.glob("dataset_*.json"):
        if f.name.startswith("failed_"):
            continue
        try:
            with open(f, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if isinstance(data, list):
                total += len(data)
        except Exception:
            pass
    return total


def get_all_processed_ids() -> set:
    """Get all track IDs that have been processed (success or fail) across all sessions."""
    ids = set()
    
    # From success JSONs
    for f in OUTPUT_DIR.glob("dataset_*.json"):
        if f.name.startswith("failed_"):
            continue
        try:
            with open(f, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if isinstance(data, list):
                for item in data:
                    tid = item.get("trackid", "")
                    if tid:
                        ids.add(tid)
        except Exception:
            pass
    
    return ids


def collect_all_into_final(target_path: Path) -> int:
    """Collect all dataset JSON files into one combined output."""
    all_items = []
    seen_ids = set()
    
    for f in sorted(OUTPUT_DIR.glob("dataset_*.json")):
        if f.name.startswith("failed_"):
            continue
        try:
            with open(f, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if isinstance(data, list):
                for item in data:
                    tid = item.get("trackid", "")
                    if tid and tid not in seen_ids:
                        seen_ids.add(tid)
                        all_items.append(item)
        except Exception:
            pass
    
    # Write combined JSON
    json_path = target_path.with_suffix(".json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(all_items, f, indent=2, ensure_ascii=False)
    
    # Write combined JSONL
    jsonl_path = target_path.with_suffix(".jsonl")
    with open(jsonl_path, "w", encoding="utf-8") as f:
        for item in all_items:
            f.write(json.dumps(item, ensure_ascii=False))
            f.write("\n")
    
    # Write combined CSV
    csv_path = target_path.with_suffix(".csv")
    if all_items:
        fields = list(all_items[0].keys())
        with open(csv_path, "w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fields)
            writer.writeheader()
            for item in all_items:
                writer.writerow(item)
    
    return len(all_items)


def main():
    print("=" * 62)
    print("  🚀 Auto-Runner: Target 1500 Successful Lyrics")
    print("     (Rate-limit friendly mode)")
    print("=" * 62)
    print()
    
    # Check how many we already have
    existing = count_successes_in_json_files()
    print(f"📊 Existing successes in output JSON files: {existing}")
    
    if existing >= TARGET_SUCCESS:
        print(f"✅ Already have {existing} >= {TARGET_SUCCESS} successes!")
        total = collect_all_into_final(OUTPUT_DIR / "final_1500")
        print(f"📦 Collected {total} unique tracks into output/final_1500.*")
        return
    
    run_number = 0
    total_successes = existing
    consecutive_zero_runs = 0
    
    while total_successes < TARGET_SUCCESS and run_number < MAX_RUNS:
        run_number += 1
        needed = TARGET_SUCCESS - total_successes
        batch = min(BATCH_SIZE, max(100, int(needed * 1.5)))
        
        print()
        print("=" * 62)
        print(f"  🔄 Run #{run_number}")
        print(f"     Current successes: {total_successes}")
        print(f"     Still needed: {needed}")
        print(f"     Batch size: {batch}")
        print("=" * 62)
        print()
        
        # Clear checkpoint to allow fresh run
        checkpoint_path = OUTPUT_DIR / "checkpoint.json"
        if checkpoint_path.exists():
            checkpoint_path.unlink()
            print("🗑️  Cleared old checkpoint")
        
        try:
            pipeline = Pipeline()
            pipeline.run(
                input_file=INPUT_CSV,
                parallel=False,
                max_tracks=batch,
            )
            
            run_success = len(pipeline.results)
            run_failed = len(pipeline.failed)
            print(f"\n📊 Run #{run_number}: {run_success} success, {run_failed} failed")
            
        except KeyboardInterrupt:
            print("\n⏹ Interrupted by user")
            break
        except Exception as exc:
            print(f"\n❌ Run #{run_number} error: {exc}")
            print("   Waiting 60s before retrying...")
            time.sleep(60)
            continue
        
        # Recount
        total_successes = count_successes_in_json_files()
        print(f"📊 Total successes: {total_successes}/{TARGET_SUCCESS}")
        
        if total_successes >= TARGET_SUCCESS:
            print(f"\n🎉 TARGET REACHED! {total_successes} >= {TARGET_SUCCESS}")
            break
        
        # Handle case where no progress is made
        if run_success == 0:
            consecutive_zero_runs += 1
            if consecutive_zero_runs >= 3:
                print("⚠️  3 consecutive runs with 0 successes.")
                print("   The API may be rate-limited. Waiting 5 minutes...")
                time.sleep(300)
                consecutive_zero_runs = 0
            else:
                print(f"⚠️  No successes this run. Waiting 2 minutes for API cooldown...")
                time.sleep(120)
        else:
            consecutive_zero_runs = 0
            cooldown = PAUSE_BETWEEN_RUNS
            print(f"⏳ Cooling down {cooldown}s before next run...")
            time.sleep(cooldown)
    
    # Collect everything into final combined file
    print()
    print("=" * 62)
    print("  📦 Collecting all results into final output...")
    print("=" * 62)
    
    total = collect_all_into_final(OUTPUT_DIR / "final_1500")
    print(f"\n✅ DONE! Collected {total} unique successful tracks")
    print(f"   📄 output/final_1500.json")
    print(f"   📄 output/final_1500.jsonl")
    print(f"   📄 output/final_1500.csv")
    
    if total < TARGET_SUCCESS:
        print(f"\n⚠️  Only reached {total}/{TARGET_SUCCESS}.")
        print("   You may need to add more playlists to tracks.csv")
        print("   or wait for Spotify rate limits to reset.")


if __name__ == "__main__":
    main()
