#!/usr/bin/env python3
"""
Canvas Bulk Semester Backup — Admin Edition
Backs up every course in a semester that has content.

File layout:
  <output_dir>/<term_name>/<course_id> - <course_name>.imscc

Flow:
  1. Pick a term
  2. Fetch ALL courses for the term (admin endpoint)
  3. Pre-export report — collect content stats, suggest backup threshold
  4. Submit all export jobs, then poll concurrently
  5. Download completed exports
  6. Write backup_log.csv

-------------------------------------------------------------------------------
DISCLAIMER

This software is provided "AS IS", without warranty of any kind, express or
implied, including but not limited to the warranties of merchantability,
fitness for a particular purpose, and noninfringement. In no event shall the
authors or contributors be liable for any claim, damages, or other liability,
whether in an action of contract, tort, or otherwise, arising from, out of, or
in connection with the software or the use or other dealings in the software.

You run this tool at your own risk. It creates content exports and downloads
files using whatever Canvas administrator credentials you supply; you are
responsible for testing it (start with TEST_MODE = True), for the permissions
of the token you use, and for the secure handling of any course data it
retrieves. Verify behavior against your own Canvas instance before any full run.
-------------------------------------------------------------------------------
"""

import csv
import concurrent.futures
import getpass
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone

import requests


# REQUIRED: point this at your institution's Canvas API root.
#   e.g. "https://canvas.youruniversity.edu/api/v1"
#        "https://youruniversity.instructure.com/api/v1"
CANVAS_BASE      = "https://YOUR-INSTITUTION.instructure.com/api/v1"
CHECKPOINT_FILE  = "canvas_backup_checkpoint.json"

# ── Download settings ──────────────────────────────────────────────────────
# Files at or below this size are downloaded in parallel.
# Files above it download sequentially with a per-file progress bar.
PARALLEL_DOWNLOAD_MB = 50
PARALLEL_WORKERS     = 4
# Parallel byte-range streams for large-file downloads.
# Each large file is split into this many concurrent Range requests.
# Set to 1 to disable (pure streaming).  Try 4 first; if throughput doesn't
# improve it's a total-bandwidth cap rather than a per-connection limit.
LARGE_FILE_CHUNKS    = 4
# Canvas export attachment URLs expire after ~30 days.  Courses backed up
# more recently than this don't need an existing-export check — the URL
# would be expired and the "reuse" path would fail at download time.
EXPORT_URL_TTL_DAYS  = 28
# Audit file written to output_root after every run.
AUDIT_FILE           = "canvas_backup_audit.json"
# ──────────────────────────────────────────────────────────────────────────

# ── Test mode ──────────────────────────────────────────────────────────────
# Set TEST_MODE = True to limit the run to the first TEST_LIMIT courses.
# Useful for verifying the full pipeline before committing to a whole semester.
TEST_MODE  = False
TEST_LIMIT = 10
# ──────────────────────────────────────────────────────────────────────────

# Content endpoints checked per course during pre-export report.
# Each tuple: (label, url_template, per_page)
CONTENT_ENDPOINTS = [
    ("modules",     "/courses/{id}/modules",     100),
    ("files",       "/courses/{id}/files",        100),
    ("assignments", "/courses/{id}/assignments",  100),
    ("pages",       "/courses/{id}/pages",        100),
    ("quizzes",     "/courses/{id}/quizzes",      100),
]

# ─────────────────────────────────────────────
# Session / request helpers
# ─────────────────────────────────────────────

def make_session(api_token: str) -> requests.Session:
    s = requests.Session()
    s.headers.update({
        "Authorization": f"Bearer {api_token}",
        "Accept": "application/json",
    })
    return s


def api_get(session: requests.Session, url: str, params=None, retries: int = 4) -> requests.Response:
    """GET with automatic 429 back-off, proactive slow-down, and retry."""
    for attempt in range(retries):
        resp = session.get(url, params=params)
        if resp.status_code == 429:
            wait = int(resp.headers.get("Retry-After", 15))
            print(f"\n  ⏳ Rate limited — waiting {wait}s...", flush=True)
            time.sleep(wait)
            continue
        if resp.status_code == 401:
            print("\n❌ Invalid API token or insufficient permissions.")
            sys.exit(1)
        resp.raise_for_status()
        remaining = resp.headers.get("X-Rate-Limit-Remaining")
        if remaining and float(remaining) < 60:
            time.sleep(1.0)
        elif remaining and float(remaining) < 150:
            time.sleep(0.25)
        return resp
    raise RuntimeError(f"Request failed after {retries} retries: {url}")


def get_all_pages(session: requests.Session, url: str, params=None) -> list:
    """Follow Link-header pagination and return every item."""
    results = []
    params = {**(params or {}), "per_page": 100}
    while url:
        resp = api_get(session, url, params=params)
        results.extend(resp.json())
        url = resp.links.get("next", {}).get("url")
        params = None
    return results


# ─────────────────────────────────────────────
# Account / term / course discovery
# ─────────────────────────────────────────────

def get_root_account(session: requests.Session) -> dict:
    """Return the root admin account for this Canvas instance."""
    accounts = get_all_pages(session, f"{CANVAS_BASE}/accounts")
    # Root account has no parent
    root = next((a for a in accounts if not a.get("parent_account_id")), None)
    return root or accounts[0]


def get_enrollment_terms(session: requests.Session, account_id) -> list:
    """Return enrollment terms for an account, newest first."""
    terms = []
    url = f"{CANVAS_BASE}/accounts/{account_id}/terms"
    params = {"per_page": 100}
    while url:
        resp = api_get(session, url, params=params)
        data = resp.json()
        # Canvas wraps terms: {"enrollment_terms": [...]}
        if isinstance(data, dict):
            terms.extend(data.get("enrollment_terms", []))
        elif isinstance(data, list):
            terms.extend(data)
        url = resp.links.get("next", {}).get("url")
        params = None

    return [t for t in terms if t.get("name")]


def get_all_courses_for_term(session: requests.Session, account_id, term_id) -> list:
    """Admin endpoint — returns every course in the account for a term."""
    return get_all_pages(
        session,
        f"{CANVAS_BASE}/accounts/{account_id}/courses",
        params={
            "enrollment_term_id": term_id,
            "include[]": ["total_students", "course_progress"],
            "state[]": ["available", "completed", "unpublished", "created"],
        },
    )


# ─────────────────────────────────────────────
# Pre-export content stats
# ─────────────────────────────────────────────

def fetch_course_stats(session: requests.Session, course_id) -> dict:
    """
    Return a dict with per-endpoint item counts for one course.
    For the files endpoint, paginates all pages and sums file sizes to give
    an accurate export size estimate.  Other endpoints use a single page.
    """
    stats = {"course_id": course_id, "file_bytes": None}
    score = 0
    for label, tpl, per_page in CONTENT_ENDPOINTS:
        url = CANVAS_BASE + tpl.format(id=course_id)
        try:
            if label == "files":
                # Paginate all files and sum their sizes
                all_files = get_all_pages(session, url)
                count = len(all_files)
                stats["file_bytes"] = sum(
                    f.get("size", 0) for f in all_files if isinstance(f, dict)
                )
                has_more = False
            else:
                resp = api_get(session, url, params={"per_page": per_page})
                items = resp.json()
                count = len(items) if isinstance(items, list) else 0
                has_more = bool(resp.links.get("next"))
            stats[label] = f"{count}+" if has_more else str(count)
            score += count + (50 if has_more else 0)
        except Exception:
            stats[label] = "?"
    stats["score"] = score
    return stats


def collect_stats_parallel(session: requests.Session, courses: list, max_workers: int = 4) -> dict:
    """Fetch content stats for all courses using a thread pool."""
    total = len(courses)
    results = {}
    done = [0]

    def worker(course):
        cid = course["id"]
        s = fetch_course_stats(session, cid)
        done[0] += 1
        print(f"\r  Analyzing courses: {done[0]}/{total}    ", end="", flush=True)
        return cid, s

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        for cid, s in pool.map(worker, courses):
            results[cid] = s

    print()
    return results


def pre_export_report(courses: list, stats: dict) -> list:
    """
    Print the content report, suggest a threshold, and return the filtered
    course list after the user confirms or adjusts the threshold.
    """
    # Attach stats to each course
    enriched = []
    for c in courses:
        cid = c["id"]
        s = stats.get(cid, {})
        enriched.append({**c, "_stats": s, "_score": s.get("score", 0)})

    enriched.sort(key=lambda c: c["_score"], reverse=True)

    # Print table
    print(f"\n{'─'*100}")
    print(f"  {'ID':<10} {'Code':<20} {'Name':<40} {'Stud':>5}  {'Mod':>5} {'Files':>6} {'Asn':>5} {'Pg':>5} {'Quiz':>5}  {'Score':>6}")
    print(f"{'─'*100}")
    for c in enriched:
        s = c["_stats"]
        print(
            f"  {str(c['id']):<10} "
            f"{(c.get('course_code') or '')[:19]:<20} "
            f"{(c.get('name') or '')[:39]:<40} "
            f"{str(c.get('total_students', '?')):>5}  "
            f"{s.get('modules', '?'):>5} "
            f"{s.get('files', '?'):>6} "
            f"{s.get('assignments', '?'):>5} "
            f"{s.get('pages', '?'):>5} "
            f"{s.get('quizzes', '?'):>5}  "
            f"{str(c['_score']):>6}"
        )
    print(f"{'─'*100}")

    # Distribution analysis
    scores = [c["_score"] for c in enriched]
    buckets = {
        "0 (empty)":    sum(1 for s in scores if s == 0),
        "1–9":          sum(1 for s in scores if 1 <= s <= 9),
        "10–49":        sum(1 for s in scores if 10 <= s <= 49),
        "50–199":       sum(1 for s in scores if 50 <= s <= 199),
        "200+":         sum(1 for s in scores if s >= 200),
    }
    print(f"\n  Score distribution:")
    for label, count in buckets.items():
        bar = "█" * min(count, 40)
        print(f"    {label:>12}  {bar} {count}")

    # Threshold recommendation: find the biggest gap in the sorted score list
    # among the bottom half, and suggest the value just above it.
    non_zero = sorted([s for s in scores if s > 0])
    recommended = 5  # default
    if len(non_zero) >= 4:
        gaps = [(non_zero[i+1] - non_zero[i], non_zero[i+1]) for i in range(len(non_zero)-1)]
        gaps.sort(reverse=True)
        # Use the largest gap if it's meaningful (> 2 points)
        biggest_gap, threshold_value = gaps[0]
        if biggest_gap > 2:
            recommended = threshold_value

    will_backup = sum(1 for s in scores if s >= recommended)
    print(f"\n  Recommendation: back up courses with score ≥ {recommended}")
    print(f"  → {will_backup} of {len(courses)} courses would be included.")
    print(f"\n  Enter a custom threshold, or press Enter to accept {recommended}.")
    raw = input(f"  Minimum score [default={recommended}]: ").strip()
    if raw.isdigit():
        threshold = int(raw)
    else:
        threshold = recommended

    selected = [c for c in enriched if c["_score"] >= threshold]
    skipped  = [c for c in enriched if c["_score"] < threshold]

    print(f"\n  ✅ Will back up : {len(selected)} courses  (score ≥ {threshold})")
    print(f"  ⬜ Will skip    : {len(skipped)} courses")

    return selected


# ─────────────────────────────────────────────
# Export helpers
# ─────────────────────────────────────────────

def get_existing_exports(session: requests.Session, course_id) -> list:
    return get_all_pages(session, f"{CANVAS_BASE}/courses/{course_id}/content_exports")


def fetch_existing_exports_parallel(session: requests.Session, courses: list, max_workers: int = 4) -> dict:
    """Return {course_id: [export, ...]} for all courses, fetched in parallel."""
    results = {}
    done = [0]
    total = len(courses)

    def worker(course):
        cid = course["id"]
        try:
            exports = get_existing_exports(session, cid)
        except Exception:
            exports = []
        done[0] += 1
        print(f"\r  Checking existing Canvas exports: {done[0]}/{total}    ", end="", flush=True)
        return cid, exports

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        for cid, exports in pool.map(worker, courses):
            results[cid] = exports

    print()
    return results


def create_export(session: requests.Session, course_id) -> dict:
    resp = session.post(
        f"{CANVAS_BASE}/courses/{course_id}/content_exports",
        data={"export_type": "common_cartridge", "skip_notifications": "true"},
    )
    if resp.status_code == 429:
        wait = int(resp.headers.get("Retry-After", 15))
        time.sleep(wait)
        return create_export(session, course_id)
    resp.raise_for_status()
    return resp.json()


def find_same_day_export(exports: list) -> dict | None:
    """Return the most recent export created today (UTC), or None."""
    today = datetime.now(timezone.utc).date()
    for e in sorted(exports, key=lambda x: x.get("created_at") or "", reverse=True):
        created = e.get("created_at", "")
        if not created:
            continue
        try:
            dt = datetime.fromisoformat(created.replace("Z", "+00:00"))
            if dt.date() == today:
                return e
        except Exception:
            continue
    return None


def submit_all_exports(session: requests.Session, courses: list,
                       existing_map: dict, resume: bool = False) -> dict:
    """
    Submit new export jobs for courses that need them.
    courses should already be filtered to only those with action='new'.
    If resume=True, latches onto any same-day in-progress export instead.
    Returns {course_id: job_dict} for poll_all_exports.
    """
    jobs = {}
    total = len(courses)
    for i, course in enumerate(courses, 1):
        cid = course["id"]
        cname = course.get("name", str(cid))
        print(f"  [{i}/{total}] {cname[:60]}", end="  ", flush=True)
        try:
            if resume:
                existing = existing_map.get(cid, [])
                same_day = find_same_day_export(existing)
                if same_day:
                    state = same_day.get("workflow_state", "?")
                    print(f"⏳ resuming same-day export (state: {state}, ID: {same_day['id']}).")
                    jobs[cid] = {"_reused": False, "_job": same_day, "course": course}
                    continue

            job = create_export(session, cid)
            print(f"submitted (ID: {job['id']})")
            jobs[cid] = {"_reused": False, "_job": job, "course": course}
        except Exception as e:
            print(f"❌ {e}")
            jobs[cid] = {"_reused": False, "_job": None, "_error": str(e), "course": course}
        time.sleep(0.3)
    return jobs


def poll_all_exports(session: requests.Session, jobs: dict) -> dict:
    """
    Poll all pending export jobs concurrently (single-threaded loop).
    Returns {course_id: export_dict_or_None}.
    """
    completed = {}
    failed = {}

    # Pre-seed completed/failed from reused or errored jobs
    pending = {}
    for cid, j in jobs.items():
        if j.get("_reused"):
            completed[cid] = j["_export"]
        elif j.get("_error") or j.get("_job") is None:
            failed[cid] = j.get("_error", "submission failed")
        else:
            pending[cid] = j

    if not pending:
        return {**{cid: e for cid, e in completed.items()},
                **{cid: None for cid in failed}}

    print(f"\n  Polling {len(pending)} export job(s)...", flush=True)

    while pending:
        for cid in list(pending.keys()):
            job_data = pending[cid]["_job"]
            progress_url = job_data.get("progress_url")
            export = None
            state = "unknown"

            try:
                if not progress_url:
                    # No progress URL — poll the export record directly
                    resp = api_get(
                        session,
                        f"{CANVAS_BASE}/courses/{cid}/content_exports/{job_data['id']}",
                    )
                    export = resp.json()
                    state = export.get("workflow_state", "unknown")
                else:
                    resp = api_get(session, progress_url)
                    state = resp.json().get("workflow_state", "unknown")

                    if state == "completed":
                        resp2 = api_get(
                            session,
                            f"{CANVAS_BASE}/courses/{cid}/content_exports/{job_data['id']}",
                        )
                        export = resp2.json()
                        state = export.get("workflow_state", state)
            except Exception:
                continue  # transient error — retry next cycle

            if export and export.get("workflow_state") in ("exported", "completed"):
                completed[cid] = export
                del pending[cid]
            elif state in ("failed", "deleted"):
                failed[cid] = "export failed on Canvas side"
                del pending[cid]

        n_done = len(completed) + len(failed)
        n_total = n_done + len(pending)
        print(
            f"\r  ✅ {len(completed)} complete  ❌ {len(failed)} failed  ⏳ {len(pending)} pending   ",
            end="",
            flush=True,
        )
        if pending:
            time.sleep(5)

    print()
    result = {cid: e for cid, e in completed.items()}
    result.update({cid: None for cid in failed})
    return result


# ─────────────────────────────────────────────
# Download + speed tracking
# ─────────────────────────────────────────────

def _fmt_eta(seconds: float) -> str:
    if seconds <= 0:
        return "0s"
    h, rem = divmod(int(seconds), 3600)
    m, s   = divmod(rem, 60)
    if h:
        return f"{h}h {m}m"
    elif m:
        return f"{m}m {s}s"
    return f"{s}s"


def _fmt_elapsed(seconds: float) -> str:
    h, rem = divmod(int(seconds), 3600)
    m, s   = divmod(rem, 60)
    if h:
        return f"{h}h {m}m {s}s"
    elif m:
        return f"{m}m {s}s"
    return f"{s}s"


class SpeedTracker:
    """Rolling-window download speed tracker."""

    def __init__(self, window: int = 5):
        self._samples: list[tuple[int, float]] = []  # (bytes, seconds)
        self._window  = window

    def record(self, byte_count: int, elapsed: float):
        if elapsed > 0 and byte_count > 0:
            self._samples.append((byte_count, elapsed))

    def speed_bps(self) -> float | None:
        recent = self._samples[-self._window:]
        if not recent:
            return None
        tb = sum(b for b, _ in recent)
        ts = sum(s for _, s in recent)
        return tb / ts if ts > 0 else None

    def speed_str(self) -> str:
        bps = self.speed_bps()
        return f"{bps/1024/1024:.1f} MB/s" if bps else "? MB/s"

    def eta(self, remaining_bytes: int) -> str:
        bps = self.speed_bps()
        if not bps:
            return "?"
        return _fmt_eta(remaining_bytes / bps)


def _download_chunked(session: requests.Session, url: str, dest_path: str,
                      total_bytes: int, n_chunks: int, silent: bool,
                      t0: float) -> tuple[bool, str, int, float]:
    """
    Parallel byte-range download.  Pre-allocates the destination file then
    fills each byte range from a separate thread.  Falls back to streaming
    if any chunk fails.
    """
    chunk_size = (total_bytes + n_chunks - 1) // n_chunks   # ceiling division
    ranges: list[tuple[int, int]] = []
    for i in range(n_chunks):
        start = i * chunk_size
        if start >= total_bytes:
            break
        end = min(start + chunk_size - 1, total_bytes - 1)
        ranges.append((start, end))
    n = len(ranges)

    # Pre-allocate file so threads can seek-and-write independently
    try:
        with open(dest_path, "wb") as f:
            f.seek(total_bytes - 1)
            f.write(b"\x00")
    except OSError as e:
        return False, f"pre-alloc failed: {e}", 0, time.time() - t0

    # Shared progress counter (list so each thread can update its slot)
    bytes_done: list[int] = [0] * n
    last_print = [0.0]   # single-element list so the closure can mutate it

    def fetch_chunk(idx: int, start: int, end: int) -> None:
        with session.get(url, headers={"Range": f"bytes={start}-{end}"},
                         stream=True) as r:
            r.raise_for_status()
            with open(dest_path, "r+b") as f:
                f.seek(start)
                for piece in r.iter_content(chunk_size=65536):
                    f.write(piece)
                    bytes_done[idx] += len(piece)
                    if not silent:
                        now = time.time()
                        if now - last_print[0] >= 0.1:
                            last_print[0] = now
                            done   = sum(bytes_done)
                            pct    = done / total_bytes * 100
                            filled = int(30 * pct / 100)
                            bar    = "█" * filled + "░" * (30 - filled)
                            mb_d   = done / 1024 / 1024
                            mb_t   = total_bytes / 1024 / 1024
                            print(f"\r    [{bar}] {pct:.0f}%  {mb_d:.1f}/{mb_t:.1f} MB"
                                  f"  ×{n}    ", end="", flush=True)

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=n) as pool:
            futs = [pool.submit(fetch_chunk, i, s, e) for i, (s, e) in enumerate(ranges)]
            for fut in concurrent.futures.as_completed(futs):
                fut.result()          # re-raises any exception from the thread
        if not silent:
            print()
        return True, dest_path, total_bytes, time.time() - t0
    except Exception as e:
        if not silent:
            print()
        try:
            os.remove(dest_path)
        except OSError:
            pass
        return False, f"chunked download failed: {e}", 0, time.time() - t0


def download_export(session: requests.Session, export: dict, dest_path: str,
                    silent: bool = False,
                    n_chunks: int | None = None) -> tuple[bool, str, int, float]:
    """
    Download export attachment to dest_path.
    Returns (success, info_or_error, bytes_downloaded, elapsed_seconds).

    silent=True  — no progress bar (used when multiple files download in parallel).
    n_chunks     — override LARGE_FILE_CHUNKS; pass 1 to force single-stream.
    """
    attachment = export.get("attachment")
    if not attachment:
        return False, "no attachment on export (may still be processing)", 0, 0.0

    url = attachment.get("url")
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    t0 = time.time()

    chunks = LARGE_FILE_CHUNKS if n_chunks is None else n_chunks

    # ── Try parallel chunked download when enabled ────────────────
    if chunks > 1:
        try:
            head  = session.head(url, allow_redirects=True, timeout=10)
            total = int(head.headers.get("Content-Length", 0))
            ok_range = "bytes" in head.headers.get("Accept-Ranges", "")
            if ok_range and total > 0:
                return _download_chunked(session, url, dest_path, total,
                                         chunks, silent, t0)
        except Exception:
            pass    # HEAD failed or no Range support → fall through

    # ── Single-stream streaming fallback ─────────────────────────
    try:
        with session.get(url, stream=True) as r:
            r.raise_for_status()
            total      = int(r.headers.get("Content-Length", 0))
            downloaded = 0
            last_print = 0.0
            with open(dest_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=65536):
                    f.write(chunk)
                    downloaded += len(chunk)
                    if total and not silent:
                        now = time.time()
                        if now - last_print >= 0.1:
                            last_print = now
                            pct    = downloaded / total * 100
                            filled = int(30 * pct / 100)
                            bar    = "█" * filled + "░" * (30 - filled)
                            mb_d   = downloaded / 1024 / 1024
                            mb_t   = total / 1024 / 1024
                            print(f"\r    [{bar}] {pct:.0f}%  {mb_d:.1f}/{mb_t:.1f} MB    ",
                                  end="", flush=True)
        if not silent:
            print()
        return True, dest_path, downloaded, time.time() - t0
    except Exception as e:
        return False, str(e), 0, time.time() - t0


# ─────────────────────────────────────────────
# Naming helpers
# ─────────────────────────────────────────────

def safe_name(s: str, max_len: int = 80) -> str:
    s = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", s)
    s = s.strip(". ")
    return s[:max_len] or "unnamed"


def course_filename(course: dict) -> str:
    cid = course["id"]
    name = safe_name(course.get("name") or "untitled", max_len=60)
    return f"{cid} - {name}.imscc"


# ─────────────────────────────────────────────
# Backup log + download plan
# ─────────────────────────────────────────────

def load_previous_log(term_dir: str) -> dict:
    """
    Read backup_log.csv and return the most recent downloaded entry per
    course_id as {str(course_id): row_dict}.
    """
    log_path = os.path.join(term_dir, "backup_log.csv")
    if not os.path.exists(log_path):
        return {}
    prev = {}
    with open(log_path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            cid = row.get("course_id", "").strip()
            if cid and row.get("status") == "downloaded":
                prev[cid] = row   # later rows overwrite → most recent wins
    return prev


def _fmt_size(bytes_val) -> str:
    if bytes_val is None:
        return "  ?  MB"
    mb = bytes_val / 1024 / 1024
    if mb >= 1000:
        return f"{mb/1024:6.1f} GB"
    return f"{mb:6.1f} MB"


def _score_delta(prev_score_str: str, curr_score) -> tuple[str, str]:
    """Return (delta_str, action) comparing previous logged score to current."""
    try:
        prev = int(prev_score_str)
        curr = int(curr_score)
        delta = curr - prev
        if delta == 0:
            return "  —  ", "skip"
        sign = "+" if delta > 0 else ""
        return f"{sign}{delta:>4} ", "update"
    except (TypeError, ValueError):
        return "  ?  ", "update"


def pre_submission_plan(selected_courses: list, stats: dict, prev_log: dict,
                        existing_map: dict, term_dir: str) -> list:
    """
    Determine skip / reuse / new for every course BEFORE any export jobs are
    submitted.  Prints a table with score history and known sizes, then asks
    the user to confirm.  Returns the finalised plan list.

    Actions:
      skip  — file on disk, score unchanged → nothing to do
      reuse — completed Canvas export exists → download without creating a new one
      new   — no ready export → must submit a new job
    """
    plan = []
    for course in selected_courses:
        cid      = course["id"]
        cid_str  = str(cid)
        s        = stats.get(cid, {})
        curr_score = s.get("score", "")
        dest     = os.path.join(term_dir, course_filename(course))
        prev_row = prev_log.get(cid_str, {})
        existing = existing_map.get(cid, [])

        ready_export = next(
            (e for e in existing
             if e.get("workflow_state") == "exported" and e.get("attachment")),
            None,
        )

        file_exists  = os.path.exists(dest)
        delta_str, score_action = (
            _score_delta(prev_row.get("content_score", ""), curr_score)
            if prev_row else ("  ?  ", "update")
        )

        if file_exists and score_action == "skip":
            action = "skip"
        elif ready_export:
            action = "reuse"
        else:
            action = "new"

        # Size sources, best to worst:
        #   att_size   — exact, from completed Canvas export attachment
        #   file_bytes — sum of all course file sizes from files API (good estimate)
        #   disk_size  — size of previous download on disk (reasonable estimate)
        att_size   = (
            ready_export["attachment"].get("size")
            if ready_export and ready_export.get("attachment") else None
        )
        s          = stats.get(course["id"], {})
        file_bytes = s.get("file_bytes")  # None if files API failed
        disk_size  = os.path.getsize(dest) if file_exists else None

        plan.append({
            "course":       course,
            "action":       action,
            "ready_export": ready_export,
            "dest":         dest,
            "curr_score":   curr_score,
            "prev_score":   prev_row.get("content_score", "") if prev_row else "",
            "delta_str":    delta_str,
            "file_exists":  file_exists,
            "att_size":     att_size,
            "file_bytes":   file_bytes,
            "disk_size":    disk_size,
        })

    def _print_plan(plan):
        W = 108
        action_symbols = {
            "skip":  "✓ skip (unchanged)",
            "reuse": "↓ reuse existing export",
            "new":   "★ new export needed",
        }

        def _best_size(p):
            """Return (bytes, is_estimate) using the most accurate source available."""
            if p["att_size"]:
                return p["att_size"],   False   # exact — Canvas export attachment
            if p["file_bytes"]:
                return p["file_bytes"], True    # sum of all course file sizes
            if p["disk_size"]:
                return p["disk_size"],  True    # previous download on disk
            return None, False

        def _total_size(items):
            total, has_est = 0, False
            for p in items:
                sz, est = _best_size(p)
                if sz:
                    total += sz
                    if est:
                        has_est = True
            return total, has_est

        proceed_items = [p for p in plan if p["action"] != "skip"]
        all_items     = plan

        proceed_bytes, proceed_est = _total_size(proceed_items)
        all_bytes,     all_est     = _total_size(all_items)

        print(f"\n{'═'*W}")
        print("  PRE-SUBMISSION PLAN")
        print(f"{'═'*W}")
        print(f"  {'ID':<10} {'Name':<44} {'Size':>12}  {'Prev':>5} {'Now':>5} {'Δ':>6}  Action")
        print(f"  {'─'*10} {'─'*44} {'─'*12}  {'─'*5} {'─'*5} {'─'*6}  {'─'*22}")
        for p in plan:
            c = p["course"]
            sz, est = _best_size(p)
            if sz:
                size_str = _fmt_size(sz) + (" ~" if est else "  ")
            elif p["action"] == "skip":
                size_str = "    on disk"
            else:
                size_str = "    unknown"
            sym = action_symbols.get(p["action"], p["action"])
            print(
                f"  {str(c['id']):<10} "
                f"{(c.get('name') or '')[:43]:<44} "
                f"{size_str:>12}  "
                f"{str(p['prev_score'] or '—'):>5} "
                f"{str(p['curr_score'] or '—'):>5} "
                f"{p['delta_str']:>6}  "
                f"{sym}"
            )
        print(f"  {'─'*(W-2)}")
        n_new   = sum(1 for p in plan if p["action"] == "new")
        n_reuse = sum(1 for p in plan if p["action"] == "reuse")
        n_skip  = sum(1 for p in plan if p["action"] == "skip")
        print(f"\n  ★ New exports to request : {n_new}")
        print(f"  ↓ Reuse existing export  : {n_reuse}")
        print(f"  ✓ Skip (score unchanged) : {n_skip}")

        def _size_label(total, est):
            return f"{'~' if est else ''}{_fmt_size(total).strip()}" if total else "unknown"

        print(f"\n  [p] Proceed as shown          — download {len(proceed_items)} file(s), ~{_size_label(proceed_bytes, proceed_est)}")
        print(f"  [a] Download all              — download {len(all_items)} file(s), ~{_size_label(all_bytes, all_est)}  ⚠ overwrites existing files")
        print(f"  [q] Quit")

    _print_plan(plan)
    choice = input("\nChoice [p]: ").strip().lower() or "p"

    if choice == "q":
        print("Aborted.")
        sys.exit(0)

    if choice == "a":
        for p in plan:
            if p["action"] == "skip":
                p["action"] = "reuse" if p["ready_export"] else "new"
        print()
        _print_plan(plan)

    return plan


def write_backup_log(term_dir: str, log_rows: list) -> str:
    fieldnames = [
        "timestamp", "run_time", "term_name", "course_id", "course_name", "course_code",
        "total_students", "content_score",
        "export_id", "file_size_mb", "dest_path", "status",
    ]
    log_path = os.path.join(term_dir, "backup_log.csv")
    try:
        file_exists = os.path.exists(log_path)
        with open(log_path, "a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            if not file_exists:
                writer.writeheader()
            writer.writerows(log_rows)
    except PermissionError:
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        log_path = os.path.join(term_dir, f"backup_log_{ts}.csv")
        with open(log_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(log_rows)
        print(f"  ⚠️  backup_log.csv is locked (open in another program?).")
        print(f"      Wrote this run's log to: {os.path.basename(log_path)}")
    return log_path


# ─────────────────────────────────────────────
# Run audit helpers
# ─────────────────────────────────────────────

def load_audit(output_root: str) -> dict:
    """
    Load canvas_backup_audit.json from output_root, or return a fresh structure.
    Schema:
      runs            — list of per-run summary dicts (newest last)
      known_failures  — {course_id_str: info_dict} for courses that consistently fail
    """
    path = os.path.join(output_root, AUDIT_FILE)
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        data.setdefault("runs", [])
        data.setdefault("known_failures", {})
        return data
    except (FileNotFoundError, ValueError):
        return {"runs": [], "known_failures": {}}


def save_audit(output_root: str, audit: dict) -> str:
    path = os.path.join(output_root, AUDIT_FILE)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(audit, f, indent=2, default=str)
    return path


# ─────────────────────────────────────────────
# Checkpoint helpers
# ─────────────────────────────────────────────

def save_checkpoint(path: str, phase: str, term_name: str, output_root: str,
                    term_dir: str, courses: list, stats: dict, plan: list,
                    export_results: dict | None = None):
    """
    Persist session state to a JSON file so a crashed run can be resumed.

    phase="plan_confirmed"  — saved after user approves the plan; no export IDs yet.
    phase="exports_ready"   — saved after polling; export IDs are included.
    """
    import json

    plan_items = []
    for p in plan:
        cid = p["course"]["id"]
        exp = (export_results or {}).get(cid)
        plan_items.append({
            "course_id":   cid,
            "action":      p["action"],
            "export_id":   exp.get("id") if exp else None,
            "dest":        p["dest"],
            "curr_score":  p["curr_score"],
            "prev_score":  p["prev_score"],
            "delta_str":   p.get("delta_str", "  ?  "),
            "file_bytes":  p.get("file_bytes"),
            "disk_size":   p.get("disk_size"),
        })

    data = {
        "version":     1,
        "saved_at":    datetime.now(timezone.utc).isoformat(),
        "phase":       phase,
        "term_name":   term_name,
        "output_root": output_root,
        "term_dir":    term_dir,
        "courses":     courses,
        "stats":       {str(k): v for k, v in stats.items()},
        "plan_items":  plan_items,
    }
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def load_checkpoint(path: str) -> dict:
    import json
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def delete_checkpoint():
    try:
        os.remove(CHECKPOINT_FILE)
    except FileNotFoundError:
        pass


def refresh_exports_from_checkpoint(session: requests.Session,
                                    plan_items: list,
                                    skip_ids: set | None = None) -> dict:
    """
    Re-fetch export objects from Canvas using saved export IDs.
    Returns {course_id: export_dict_or_None}.
    Canvas attachment URLs expire, so we always fetch fresh copies.
    skip_ids: course IDs whose files were already downloaded — no refresh needed.
    """
    skip_ids = skip_ids or set()
    results  = {}
    total    = sum(1 for p in plan_items
                   if p.get("export_id") and p["action"] != "skip"
                   and p["course_id"] not in skip_ids)
    done     = [0]
    print(f"  Refreshing {total} export URL(s) from Canvas...")
    for p in plan_items:
        cid = p["course_id"]
        eid = p.get("export_id")
        if p["action"] == "skip" or not eid or cid in skip_ids:
            results[cid] = None
            continue
        try:
            resp = api_get(session, f"{CANVAS_BASE}/courses/{cid}/content_exports/{eid}")
            results[cid] = resp.json()
        except Exception as e:
            print(f"\n  ⚠  Could not refresh export for course {cid}: {e}")
            results[cid] = None
        done[0] += 1
        print(f"\r  Refreshed {done[0]}/{total}    ", end="", flush=True)
    print()
    return results


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────

def main(session=None):
    import json

    host = CANVAS_BASE.split("//", 1)[-1].split("/", 1)[0]
    print("╔══════════════════════════════════════════════╗")
    print("║   Canvas Bulk Semester Backup — Admin        ║")
    print(f"║   {host[:42]:<42} ║")
    print("╚══════════════════════════════════════════════╝\n")
    print("  [Enter] Start backup    [t] Test download speed\n")
    if input("  > ").strip().lower() == "t":
        session = speedtest()
        print()  # blank line before continuing

    run_start = time.time()

    # ── 0. Checkpoint check ──────────────────────────────────────────
    ckpt = None
    if os.path.exists(CHECKPOINT_FILE):
        try:
            with open(CHECKPOINT_FILE, encoding="utf-8") as f:
                peek = json.load(f)
            saved_at  = peek.get("saved_at", "?")[:16].replace("T", " ")
            ckpt_phase = peek.get("phase", "?")
            ckpt_term  = peek.get("term_name", "?")
            ckpt_count = len(peek.get("courses", []))
            print(f"  📋 Saved session found:")
            print(f"     Term    : {ckpt_term}")
            print(f"     Phase   : {ckpt_phase}  ({ckpt_count} courses)")
            print(f"     Saved at: {saved_at} UTC")
            ans = input("\n  Load checkpoint and skip course scanning? [y/N]: ").strip().lower()
            if ans == "y":
                ckpt = peek
        except Exception as e:
            print(f"  ⚠  Could not read checkpoint: {e}")

    # ── Auth ─────────────────────────────────────────────────────────
    if session is None:
        api_token = getpass.getpass("\nEnter API Token (input hidden): ").strip()
        if not api_token:
            print("❌ API token cannot be empty.")
            sys.exit(1)
        session = make_session(api_token)
    else:
        print("  (Reusing token from speed test.)")

    # ════════════════════════════════════════════════════════════════
    # RESUME PATH — load checkpoint and jump to the right phase
    # ════════════════════════════════════════════════════════════════
    audit        = None   # loaded once output_root is known
    t_dl_start   = None   # set just before download phase begins

    if ckpt:
        term_name    = ckpt["term_name"]
        output_root  = ckpt["output_root"]
        term_dir     = ckpt["term_dir"]
        selected_courses = ckpt["courses"]
        stats        = {int(k): v for k, v in ckpt["stats"].items()}
        plan_items   = ckpt["plan_items"]
        ckpt_phase   = ckpt["phase"]

        os.makedirs(term_dir, exist_ok=True)
        audit    = load_audit(output_root)
        prev_log = load_previous_log(term_dir)
        course_map = {c["id"]: c for c in selected_courses}

        # Warn about known persistent failures before doing any work
        if audit["known_failures"]:
            kf_ids = set(audit["known_failures"])
            kf_here = [c for c in selected_courses if str(c["id"]) in kf_ids]
            if kf_here:
                print(f"\n  ⚠️  {len(kf_here)} course(s) in this term have failed export on "
                      f"previous runs and may fail again:")
                for c in kf_here:
                    info = audit["known_failures"][str(c["id"])]
                    print(f"    • {c['id']}  {c.get('name','')[:55]}"
                          f"  (attempts: {info.get('attempt_count','?')},"
                          f" last: {info.get('last_attempted','?')[:10]})")
                print()

        print(f"\n✅ Loaded: {term_name} — {len(selected_courses)} courses  (phase: {ckpt_phase})")
        print(f"📁 Output: {os.path.abspath(term_dir)}\n")

        if ckpt_phase == "plan_confirmed":
            # Exports not yet submitted — reconstruct plan and go to submission
            existing_map = {}  # no need to re-fetch; submit will create new jobs
            plan = [
                {
                    "course":       course_map[p["course_id"]],
                    "action":       p["action"],
                    "ready_export": None,
                    "dest":         p["dest"],
                    "curr_score":   p["curr_score"],
                    "prev_score":   p["prev_score"],
                    "delta_str":    p.get("delta_str", "  ?  "),
                    "file_exists":  os.path.exists(p["dest"]),
                    "att_size":     None,
                    "file_bytes":   p.get("file_bytes"),
                    "disk_size":    p.get("disk_size"),
                }
                for p in plan_items if p["course_id"] in course_map
            ]
            courses_needing_new = [p["course"] for p in plan if p["action"] == "new"]
            print(f"  Resuming from plan_confirmed: {len(courses_needing_new)} export(s) to submit.\n")

            if courses_needing_new:
                print(f"{'─'*60}")
                print(f"  PHASE 1 — Submitting {len(courses_needing_new)} new export job(s)")
                print(f"{'─'*60}\n")
                new_jobs = submit_all_exports(session, courses_needing_new, existing_map, resume=True)
            else:
                new_jobs = {}

            if new_jobs:
                print(f"\n{'─'*60}")
                print("  PHASE 2 — Waiting for Canvas to process exports")
                print(f"{'─'*60}")
                polled = poll_all_exports(session, new_jobs)
            else:
                polled = {}

            export_results = {}
            for p in plan:
                cid = p["course"]["id"]
                if p["action"] == "reuse" and p["ready_export"]:
                    export_results[cid] = p["ready_export"]
                elif p["action"] == "skip":
                    export_results[cid] = None
                else:
                    export_results[cid] = polled.get(cid)

            save_checkpoint(CHECKPOINT_FILE, "exports_ready", term_name, output_root,
                            term_dir, selected_courses, stats, plan, export_results)

        else:
            # exports_ready — just refresh URLs and download

            # Identify files already downloaded in this session:
            # any file whose mtime is newer than when the checkpoint was saved.
            try:
                ckpt_ts = datetime.fromisoformat(
                    ckpt.get("saved_at", "").replace("Z", "+00:00")
                ).timestamp()
            except Exception:
                ckpt_ts = 0.0

            already_done = {
                p["course_id"] for p in plan_items
                if p["action"] != "skip"
                and p.get("dest")
                and os.path.exists(p["dest"])
                and os.path.getsize(p["dest"]) > 0
                and os.path.getmtime(p["dest"]) > ckpt_ts
            }
            if already_done:
                print(f"  ✓ {len(already_done)} file(s) already downloaded in this session "
                      f"— skipping URL refresh and re-download.")

            export_results = refresh_exports_from_checkpoint(
                session, plan_items, skip_ids=already_done
            )

            # Reconstruct plan with refreshed sizes;
            # courses in already_done are forced to "skip"
            plan = []
            for p in plan_items:
                cid = p["course_id"]
                if cid not in course_map:
                    continue
                action = "skip" if cid in already_done else p["action"]
                exp    = export_results.get(cid)
                plan.append({
                    "course":       course_map[cid],
                    "action":       action,
                    "ready_export": exp,
                    "dest":         p["dest"],
                    "curr_score":   p["curr_score"],
                    "prev_score":   p["prev_score"],
                    "delta_str":    p.get("delta_str", "  ?  "),
                    "file_exists":  os.path.exists(p["dest"]),
                    "att_size":     exp["attachment"].get("size") if exp and exp.get("attachment") else None,
                    "file_bytes":   p.get("file_bytes"),
                    "disk_size":    os.path.getsize(p["dest"]) if os.path.exists(p["dest"]) else None,
                })

        # Show size summary before download
        to_dl = [p for p in plan if p["action"] != "skip"]
        total_dl_bytes = sum(
            export_results[p["course"]["id"]]["attachment"]["size"]
            for p in to_dl
            if export_results.get(p["course"]["id"])
            and export_results[p["course"]["id"]].get("attachment", {}).get("size")
        )
        if to_dl:
            print(f"\n  {len(to_dl)} file(s) to download  —  {_fmt_size(total_dl_bytes).strip()}")

    # ════════════════════════════════════════════════════════════════
    # NORMAL PATH — full scan → plan → submit → poll
    # ════════════════════════════════════════════════════════════════
    else:
        # ── 1. Resolve root account ──────────────────────────────────
        print("\nResolving admin account...")
        try:
            root_account = get_root_account(session)
        except Exception as e:
            print(f"❌ Could not fetch accounts: {e}")
            sys.exit(1)
        account_id = root_account["id"]
        print(f"  Account: {root_account.get('name', account_id)}  (ID: {account_id})")

        # ── 2. Pick a term ───────────────────────────────────────────
        print("\nFetching enrollment terms...")
        try:
            terms = get_enrollment_terms(session, account_id)
        except Exception as e:
            print(f"❌ Could not fetch terms: {e}")
            sys.exit(1)

        if not terms:
            print("❌ No named enrollment terms found.")
            sys.exit(1)

        print()
        for i, t in enumerate(terms, 1):
            print(f"  [{i:>3}] {t['name']}")

        sel = input("\nSelect term number: ").strip()
        if not sel.isdigit() or not (1 <= int(sel) <= len(terms)):
            print("❌ Invalid selection.")
            sys.exit(1)

        chosen_term = terms[int(sel) - 1]
        term_name   = chosen_term["name"]
        term_id     = chosen_term["id"]
        print(f"\n✅ Selected: {term_name}")

        # ── 3. Fetch all courses for the term ────────────────────────
        print(f"\nFetching all courses for \"{term_name}\"...")
        courses = get_all_courses_for_term(session, account_id, term_id)
        if not courses:
            print("  No courses found for this term.")
            sys.exit(0)
        print(f"  Found {len(courses)} course(s).")

        if TEST_MODE:
            courses = courses[:TEST_LIMIT]
            print(f"\n  ⚠️  TEST MODE — limiting to first {len(courses)} courses.")

        # ── 4. Pre-export report ─────────────────────────────────────
        print(f"\nCollecting content stats (this may take a moment for large terms)...")
        stats = collect_stats_parallel(session, courses, max_workers=4)

        print(f"\n{'═'*100}")
        print("  PRE-EXPORT CONTENT REPORT")
        print(f"{'═'*100}")

        selected_courses = pre_export_report(courses, stats)

        if not selected_courses:
            print("\nNo courses meet the threshold. Nothing to back up.")
            sys.exit(0)

        # ── 5. Choose output directory ───────────────────────────────
        default_out = os.path.abspath(".")
        out_input   = input(f"\nSave backups to directory (Enter = {default_out}): ").strip()
        output_root = out_input if out_input else default_out

        if not os.path.isdir(output_root):
            print(f"❌ Directory '{output_root}' does not exist.")
            sys.exit(1)

        term_dir = os.path.join(output_root, safe_name(term_name))
        os.makedirs(term_dir, exist_ok=True)
        print(f"\n📁 Output: {os.path.abspath(term_dir)}")

        prev_log = load_previous_log(term_dir)
        if prev_log:
            print(f"  Found previous backup log with {len(prev_log)} downloaded course(s).")

        audit = load_audit(output_root)
        if audit["known_failures"]:
            kf_ids  = set(audit["known_failures"])
            kf_here = [c for c in selected_courses if str(c["id"]) in kf_ids]
            if kf_here:
                print(f"\n  ⚠️  {len(kf_here)} course(s) in this term have failed export on "
                      f"previous runs and may fail again:")
                for c in kf_here:
                    info = audit["known_failures"][str(c["id"])]
                    print(f"    • {c['id']}  {c.get('name','')[:55]}"
                          f"  (attempts: {info.get('attempt_count','?')},"
                          f" last: {info.get('last_attempted','?')[:10]})")
                print()

        # ── 6. Check existing Canvas exports ────────────────────────
        # Skip courses whose last backup is within EXPORT_URL_TTL_DAYS —
        # their Canvas export attachment URLs will have expired, so there
        # is nothing to reuse and we'd just be making pointless API calls.
        ttl_cutoff = datetime.now(timezone.utc) - timedelta(days=EXPORT_URL_TTL_DAYS)

        def _backup_is_fresh(cid):
            row    = prev_log.get(str(cid), {})
            ts_str = row.get("timestamp", "")
            if not ts_str:
                return False
            try:
                dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M UTC").replace(tzinfo=timezone.utc)
                return dt > ttl_cutoff
            except Exception:
                return False

        stale_courses  = [c for c in selected_courses if not _backup_is_fresh(c["id"])]
        fresh_courses  = [c for c in selected_courses if     _backup_is_fresh(c["id"])]

        existing_map: dict = {c["id"]: [] for c in fresh_courses}

        if fresh_courses:
            print(f"\n  ⏩ Skipping export URL check for {len(fresh_courses)} recently-backed-up "
                  f"course(s) (backed up within {EXPORT_URL_TTL_DAYS} days — URLs would be expired).")

        if stale_courses:
            print(f"\nChecking Canvas for existing exports ({len(stale_courses)} course(s))...")
            existing_map.update(
                fetch_existing_exports_parallel(session, stale_courses, max_workers=4)
            )
        else:
            print("\n  All courses were recently backed up — no existing-export check needed.")

        # ── 7. Pre-submission plan ───────────────────────────────────
        plan = pre_submission_plan(selected_courses, stats, prev_log, existing_map, term_dir)

        # Save checkpoint so a crash can skip the scan
        save_checkpoint(CHECKPOINT_FILE, "plan_confirmed", term_name, output_root,
                        term_dir, selected_courses, stats, plan)
        print(f"\n  💾 Session checkpoint saved — restart and load it to skip scanning.")

        # ── 8. Submit only new export jobs ───────────────────────────
        courses_needing_new = [p["course"] for p in plan if p["action"] == "new"]

        resume_mode = False
        if courses_needing_new:
            resume_ans = input("\nResume a previous run? (reuses same-day in-progress exports) [y/N]: ").strip().lower()
            resume_mode = resume_ans == "y"
            if resume_mode:
                print("  ℹ️  Resume mode — will latch onto any export created today.")

        if courses_needing_new:
            print(f"\n{'─'*60}")
            print(f"  PHASE 1 — Submitting {len(courses_needing_new)} new export job(s)")
            print(f"{'─'*60}\n")
            new_jobs = submit_all_exports(session, courses_needing_new, existing_map, resume=resume_mode)
        else:
            print("\n  No new exports needed — all courses are either reusing existing exports or skipped.")
            new_jobs = {}

        # ── 9. Poll new jobs ─────────────────────────────────────────
        if new_jobs:
            print(f"\n{'─'*60}")
            print("  PHASE 2 — Waiting for Canvas to process exports")
            print(f"{'─'*60}")
            polled = poll_all_exports(session, new_jobs)
        else:
            polled = {}

        # Merge reuse exports + poll results
        export_results = {}
        for p in plan:
            cid = p["course"]["id"]
            if p["action"] == "reuse":
                export_results[cid] = p["ready_export"]
            elif p["action"] == "skip":
                export_results[cid] = None
            else:
                export_results[cid] = polled.get(cid)

        # Update checkpoint with export IDs so resume can skip polling too
        save_checkpoint(CHECKPOINT_FILE, "exports_ready", term_name, output_root,
                        term_dir, selected_courses, stats, plan, export_results)
        print(f"\n  💾 Checkpoint updated (exports_ready).")

        # Show download size summary
        to_dl = [p for p in plan if p["action"] != "skip"]
        total_dl_bytes = 0
        for p in to_dl:
            exp = export_results.get(p["course"]["id"])
            if exp and exp.get("attachment") and exp["attachment"].get("size"):
                total_dl_bytes += exp["attachment"]["size"]
        if to_dl:
            print(f"\n  Estimated download: {_fmt_size(total_dl_bytes).strip()} across {len(to_dl)} file(s)")

    # ── 10. Download ─────────────────────────────────────────────────
    print(f"\n{'─'*60}")
    print("  PHASE 3 — Downloading")
    print(f"{'─'*60}\n")

    t_dl_start = time.time()
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    log_rows = []
    summary = {"downloaded": [], "skipped": [], "failed": []}
    dl_bytes      = 0        # total bytes downloaded this run (for audit)
    dl_seconds    = 0.0      # sum of per-file elapsed transfer time
    peak_mbps     = 0.0      # peak per-file speed in MB/s
    downloaded_ids: set = set()   # course IDs successfully downloaded this run
    failed_plan_items = []   # plan items that need a retry offer

    # ── Partition plan items ─────────────────────────────────────────
    threshold_bytes = PARALLEL_DOWNLOAD_MB * 1024 * 1024

    def _plan_bytes(p):
        """Best size estimate for a plan item (bytes)."""
        exp = export_results.get(p["course"]["id"])
        if exp and isinstance(exp.get("attachment"), dict):
            sz = exp["attachment"].get("size")
            if sz:
                return int(sz)
        sizes = p.get("sizes", {})
        return int(sizes.get("att_size") or sizes.get("file_bytes") or sizes.get("disk_size") or 0)

    skip_items  = [p for p in plan if p["action"] == "skip"]
    fail_items  = [p for p in plan if p["action"] != "skip"
                   and not export_results.get(p["course"]["id"])]
    dl_items    = [p for p in plan if p["action"] != "skip"
                   and export_results.get(p["course"]["id"])]
    small_items = [p for p in dl_items if _plan_bytes(p) <= threshold_bytes]
    large_items = [p for p in dl_items if _plan_bytes(p) >  threshold_bytes]

    # ── Skipped courses ──────────────────────────────────────────────
    for p in skip_items:
        course  = p["course"]
        dest    = p["dest"]
        cname   = course.get("name", str(course["id"]))
        s       = stats.get(course["id"], {})
        size_mb = os.path.getsize(dest) / 1024 / 1024 if os.path.exists(dest) else 0
        print(f"  {os.path.basename(dest)[:70]}")
        print(f"    ⏭  Score unchanged — skipping ({size_mb:.1f} MB on disk).\n")
        log_rows.append({
            "timestamp": ts, "run_time": "", "term_name": term_name,
            "course_id": course["id"], "course_name": cname,
            "course_code": course.get("course_code", ""),
            "total_students": course.get("total_students", ""),
            "content_score": s.get("score", ""), "export_id": "",
            "file_size_mb": f"{size_mb:.2f}", "dest_path": dest, "status": "skipped",
        })
        summary["skipped"].append(cname)

    # ── Failed (export never completed) ─────────────────────────────
    for p in fail_items:
        course = p["course"]
        dest   = p["dest"]
        cname  = course.get("name", str(course["id"]))
        s      = stats.get(course["id"], {})
        print(f"  {os.path.basename(dest)[:70]}")
        print(f"    ❌ Export did not complete — skipping.\n")
        log_rows.append({
            "timestamp": ts, "run_time": "", "term_name": term_name,
            "course_id": course["id"], "course_name": cname,
            "course_code": course.get("course_code", ""),
            "total_students": course.get("total_students", ""),
            "content_score": s.get("score", ""), "export_id": "",
            "file_size_mb": "", "dest_path": dest, "status": "failed",
        })
        summary["failed"].append(cname)
        failed_plan_items.append(p)

    # ── Remaining-size tracker shared by both download phases ────────
    remaining_bytes = sum(_plan_bytes(p) for p in dl_items)
    remaining_count = len(dl_items)
    speed = SpeedTracker(window=5)

    # ── Parallel small-file downloads ────────────────────────────────
    if small_items:
        print(f"  📦 Parallel batch: {len(small_items)} small file(s) "
              f"(≤{PARALLEL_DOWNLOAD_MB} MB) with {PARALLEL_WORKERS} workers\n")

        def _dl_small(p):
            exp = export_results[p["course"]["id"]]
            if os.path.exists(p["dest"]):
                os.remove(p["dest"])
            # n_chunks=1: these files are already running in parallel across
            # PARALLEL_WORKERS threads, so don't also chunk within each one.
            return p, *download_export(session, exp, p["dest"], silent=True, n_chunks=1)

        with concurrent.futures.ThreadPoolExecutor(max_workers=PARALLEL_WORKERS) as pool:
            futs = {pool.submit(_dl_small, p): p for p in small_items}
            for fut in concurrent.futures.as_completed(futs):
                p, ok, info, nbytes, elapsed = fut.result()
                course = p["course"]
                cname  = course.get("name", str(course["id"]))
                s      = stats.get(course["id"], {})
                export = export_results[course["id"]]
                fname  = os.path.basename(p["dest"])

                remaining_bytes -= _plan_bytes(p)
                remaining_count -= 1
                speed.record(nbytes, elapsed)

                if ok:
                    size_mb = os.path.getsize(p["dest"]) / 1024 / 1024
                    tag     = "Updated" if p["file_exists"] else "Saved"
                    rem_str = _fmt_size(remaining_bytes).strip()
                    print(f"  {fname[:70]}")
                    print(f"    ✅ {tag} ({size_mb:.1f} MB, {_fmt_elapsed(elapsed)}, "
                          f"{speed.speed_str()})  "
                          f"[{remaining_count} left · ~{rem_str} rem]\n")
                    log_rows.append({
                        "timestamp": ts, "run_time": "", "term_name": term_name,
                        "course_id": course["id"], "course_name": cname,
                        "course_code": course.get("course_code", ""),
                        "total_students": course.get("total_students", ""),
                        "content_score": s.get("score", ""),
                        "export_id": export.get("id", ""),
                        "file_size_mb": f"{size_mb:.2f}", "dest_path": p["dest"],
                        "status": "downloaded",
                    })
                    summary["downloaded"].append(cname)
                    dl_bytes   += nbytes
                    dl_seconds += elapsed
                    if elapsed > 0:
                        peak_mbps = max(peak_mbps, nbytes / elapsed / 1024 / 1024)
                    downloaded_ids.add(str(course["id"]))
                else:
                    print(f"  {fname[:70]}")
                    print(f"    ❌ Download failed: {info}\n")
                    log_rows.append({
                        "timestamp": ts, "run_time": "", "term_name": term_name,
                        "course_id": course["id"], "course_name": cname,
                        "course_code": course.get("course_code", ""),
                        "total_students": course.get("total_students", ""),
                        "content_score": s.get("score", ""), "export_id": "",
                        "file_size_mb": "", "dest_path": p["dest"], "status": "failed",
                    })
                    summary["failed"].append(cname)
                    failed_plan_items.append(p)

    # ── Sequential large-file downloads ──────────────────────────────
    for p in large_items:
        course    = p["course"]
        dest      = p["dest"]
        cname     = course.get("name", str(course["id"]))
        s         = stats.get(course["id"], {})
        export    = export_results[course["id"]]
        fname     = os.path.basename(dest)
        est_bytes = _plan_bytes(p)

        rem_str = _fmt_size(remaining_bytes).strip()
        eta_str = speed.eta(remaining_bytes) if speed.speed_bps() else "?"
        print(f"  {fname[:70]}")
        print(f"    Size: ~{_fmt_size(est_bytes).strip()}  |  "
              f"{remaining_count} file(s) left · ~{rem_str}  |  ETA: {eta_str}")

        if os.path.exists(dest):
            os.remove(dest)
        ok, info, nbytes, elapsed = download_export(session, export, dest)

        remaining_bytes -= est_bytes
        remaining_count -= 1
        speed.record(nbytes, elapsed)

        if ok:
            size_mb = os.path.getsize(dest) / 1024 / 1024
            tag     = "Updated" if p["file_exists"] else "Saved"
            new_eta = speed.eta(remaining_bytes)
            print(f"    ✅ {tag} ({size_mb:.1f} MB, {_fmt_elapsed(elapsed)}, "
                  f"{speed.speed_str()})  ETA remaining: {new_eta}\n")
            log_rows.append({
                "timestamp": ts, "run_time": "", "term_name": term_name,
                "course_id": course["id"], "course_name": cname,
                "course_code": course.get("course_code", ""),
                "total_students": course.get("total_students", ""),
                "content_score": s.get("score", ""),
                "export_id": export.get("id", ""),
                "file_size_mb": f"{size_mb:.2f}", "dest_path": dest,
                "status": "downloaded",
            })
            summary["downloaded"].append(cname)
            dl_bytes   += nbytes
            dl_seconds += elapsed
            if elapsed > 0:
                peak_mbps = max(peak_mbps, nbytes / elapsed / 1024 / 1024)
            downloaded_ids.add(str(course["id"]))
        else:
            print(f"    ❌ Download failed: {info}\n")
            log_rows.append({
                "timestamp": ts, "run_time": "", "term_name": term_name,
                "course_id": course["id"], "course_name": cname,
                "course_code": course.get("course_code", ""),
                "total_students": course.get("total_students", ""),
                "content_score": s.get("score", ""), "export_id": "",
                "file_size_mb": "", "dest_path": dest, "status": "failed",
            })
            summary["failed"].append(cname)
            failed_plan_items.append(p)

    # ── 11. Write CSV log ────────────────────────────────────────────
    elapsed = time.time() - run_start
    h, rem  = divmod(int(elapsed), 3600)
    m, s    = divmod(rem, 60)
    elapsed_str = f"{h}h {m}m {s}s" if h else f"{m}m {s}s"

    for row in log_rows:
        row["run_time"] = elapsed_str
    log_path = write_backup_log(term_dir, log_rows)

    # ── 12. Summary ──────────────────────────────────────────────────
    print(f"{'═'*60}")
    print("  BACKUP COMPLETE")
    print(f"{'═'*60}")
    print(f"  ✅ Downloaded : {len(summary['downloaded'])}")
    print(f"  ⏭  Skipped    : {len(summary['skipped'])}")
    print(f"  ❌ Failed     : {len(summary['failed'])}")
    if summary["failed"]:
        print("\n  Failed courses:")
        for name in summary["failed"]:
            print(f"    • {name}")

    print(f"\n  Files   : {os.path.abspath(term_dir)}")
    print(f"  Log     : {os.path.abspath(log_path)}")
    print(f"  Runtime : {elapsed_str}")

    # ── 13. Retry failed exports ─────────────────────────────────────
    initial_failed_count = len(failed_plan_items)   # for audit: how many entered the retry loop
    retry_round = 1
    while failed_plan_items:
        print(f"\n  ⚠  {len(failed_plan_items)} course(s) failed"
              f"{' (retry #' + str(retry_round) + ')' if retry_round > 1 else ''}:")
        for p in failed_plan_items:
            cname = p["course"].get("name", str(p["course"]["id"]))
            print(f"    • {cname}")
        ans = input("\n  Retry these exports? [y/N]: ").strip().lower()
        if ans != "y":
            break

        retry_courses = [p["course"] for p in failed_plan_items]
        print(f"\n{'─'*60}")
        print(f"  RETRY {retry_round} — Submitting {len(retry_courses)} export job(s)")
        print(f"{'─'*60}\n")
        retry_jobs = submit_all_exports(session, retry_courses, existing_map={})

        if retry_jobs:
            print(f"\n{'─'*60}")
            print(f"  RETRY {retry_round} — Waiting for Canvas to process exports")
            print(f"{'─'*60}")
            retry_polled = poll_all_exports(session, retry_jobs)
        else:
            retry_polled = {}

        still_failed = []
        retry_log_rows = []
        print()
        for p in failed_plan_items:
            course = p["course"]
            dest   = p["dest"]
            cname  = course.get("name", str(course["id"]))
            s      = stats.get(course["id"], {})
            export = retry_polled.get(course["id"])
            fname  = os.path.basename(dest)

            print(f"  {fname[:70]}")
            if export is None:
                print(f"    ❌ Export still did not complete.\n")
                retry_log_rows.append({
                    "timestamp": ts, "run_time": elapsed_str, "term_name": term_name,
                    "course_id": course["id"], "course_name": cname,
                    "course_code": course.get("course_code", ""),
                    "total_students": course.get("total_students", ""),
                    "content_score": s.get("score", ""), "export_id": "",
                    "file_size_mb": "", "dest_path": dest, "status": "failed",
                })
                still_failed.append(p)
                continue

            if os.path.exists(dest):
                os.remove(dest)
            ok, info, nbytes, elapsed_dl = download_export(session, export, dest)
            if ok:
                size_mb = os.path.getsize(dest) / 1024 / 1024
                print(f"    ✅ Saved ({size_mb:.1f} MB, {_fmt_elapsed(elapsed_dl)})\n")
                retry_log_rows.append({
                    "timestamp": ts, "run_time": elapsed_str, "term_name": term_name,
                    "course_id": course["id"], "course_name": cname,
                    "course_code": course.get("course_code", ""),
                    "total_students": course.get("total_students", ""),
                    "content_score": s.get("score", ""),
                    "export_id": export.get("id", ""),
                    "file_size_mb": f"{size_mb:.2f}", "dest_path": dest,
                    "status": "downloaded",
                })
                dl_bytes   += nbytes
                dl_seconds += elapsed_dl
                if elapsed_dl > 0:
                    peak_mbps = max(peak_mbps, nbytes / elapsed_dl / 1024 / 1024)
                downloaded_ids.add(str(course["id"]))
            else:
                print(f"    ❌ Download failed: {info}\n")
                retry_log_rows.append({
                    "timestamp": ts, "run_time": elapsed_str, "term_name": term_name,
                    "course_id": course["id"], "course_name": cname,
                    "course_code": course.get("course_code", ""),
                    "total_students": course.get("total_students", ""),
                    "content_score": s.get("score", ""), "export_id": "",
                    "file_size_mb": "", "dest_path": dest, "status": "failed",
                })
                still_failed.append(p)

        write_backup_log(term_dir, retry_log_rows)
        failed_plan_items = still_failed
        retry_round += 1

    # ── 14. Update audit file ────────────────────────────────────────
    if audit is not None:
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

        # Mark persistent failures; increment attempt count each run
        for p in failed_plan_items:
            cid_str = str(p["course"]["id"])
            kf      = audit["known_failures"].get(cid_str, {})
            audit["known_failures"][cid_str] = {
                "course_name":   p["course"].get("name", ""),
                "course_code":   p["course"].get("course_code", ""),
                "term_name":     term_name,
                "attempt_count": kf.get("attempt_count", 0) + 1,
                "last_attempted": now_str,
            }
        # Remove any courses that succeeded this run from known_failures
        for cid_str in downloaded_ids:
            audit["known_failures"].pop(cid_str, None)

        # Compute timing and speed stats
        t_now      = time.time()
        t_dl_wall  = t_now - t_dl_start
        t_total    = t_now - run_start
        th, tr     = divmod(int(t_total), 3600)
        tm, tsec   = divmod(tr, 60)
        total_elapsed_str = f"{th}h {tm}m {tsec}s" if th else f"{tm}m {tsec}s"
        avg_mbps   = (dl_bytes / dl_seconds / 1024 / 1024) if dl_seconds > 0 else 0.0

        run_record = {
            "timestamp":               now_str,
            "term":                    term_name,
            "runtime":                 total_elapsed_str,
            "runtime_seconds":         int(t_total),
            "checkpoint_resumed":      ckpt is not None,
            "courses_total":           len(plan),
            "courses_downloaded":      len(summary["downloaded"]),
            "courses_skipped":         len(summary["skipped"]),
            "courses_failed":          len(failed_plan_items),
            "courses_retried":         initial_failed_count,
            "courses_retry_succeeded": initial_failed_count - len(failed_plan_items),
            "data_downloaded_mb":      round(dl_bytes / 1024 / 1024, 2),
            "avg_speed_mbps":          round(avg_mbps, 2),
            "peak_speed_mbps":         round(peak_mbps, 2),
            "large_file_chunks":       LARGE_FILE_CHUNKS,
            "parallel_workers":        PARALLEL_WORKERS,
            "phase_seconds": {
                "pre_download":  round(t_dl_start - run_start, 1),
                "download_wall": round(t_dl_wall, 1),
            },
        }
        audit["runs"].append(run_record)
        audit_path = save_audit(output_root, audit)
        print(f"  Audit   : {os.path.abspath(audit_path)}")

    delete_checkpoint()
    print(f"  (Session checkpoint cleared.)\n")


def speedtest():
    """
    Quick download speed benchmark.  Downloads a single Canvas export
    with 1, 2, and 4 parallel streams and reports MB/s for each so you
    can tell whether chunking helps on this network path.

    Usage:  python canvas_bulk_backup.py --speedtest
    """
    import tempfile, json

    print("Canvas Download Speed Test")
    print("──────────────────────────")
    api_token = getpass.getpass("API Token: ").strip()
    course_id = input("Course ID (pick one that already has an export): ").strip()
    session   = make_session(api_token)

    # Fetch the most recent completed export for this course
    print(f"\nFetching exports for course {course_id}...")
    exports = get_existing_exports(session, int(course_id))
    ready   = [e for e in exports if e.get("workflow_state") == "exported"
               and e.get("attachment", {}).get("url")]
    if not ready:
        print("❌ No completed exports found for that course.")
        sys.exit(1)
    export  = sorted(ready, key=lambda e: e.get("created_at", ""), reverse=True)[0]
    att     = export["attachment"]
    size_mb = att.get("size", 0) / 1024 / 1024
    print(f"  Using export ID {export['id']}  ({size_mb:.1f} MB)")

    results = []
    for n in [1, 2, 4]:
        tmp = tempfile.mktemp(suffix=".imscc")
        print(f"\n  Streams: {n}  ", end="", flush=True)
        ok, info, nbytes, elapsed = download_export(session, export, tmp,
                                                     silent=True, n_chunks=n)
        try:
            os.remove(tmp)
        except OSError:
            pass
        if ok and elapsed > 0:
            speed = nbytes / elapsed / 1024 / 1024
            print(f"→  {speed:.2f} MB/s  ({_fmt_elapsed(elapsed)})")
            results.append((n, speed))
        else:
            print(f"→  FAILED: {info}")

    if len(results) > 1:
        print("\n  Summary:")
        base = results[0][1]
        for n, spd in results:
            gain = f"  ({spd/base:.1f}× single-stream)" if n > 1 else ""
            print(f"    {n} stream(s): {spd:.2f} MB/s{gain}")
        best_n, best_spd = max(results, key=lambda x: x[1])
        print(f"\n  Recommendation: set LARGE_FILE_CHUNKS = {best_n}  ({best_spd:.2f} MB/s)")

        global LARGE_FILE_CHUNKS
        if best_n != LARGE_FILE_CHUNKS:
            ans = input(f"\n  Apply {best_n} streams for this run? [Y/n]: ").strip().lower()
            if ans != "n":
                LARGE_FILE_CHUNKS = best_n
                print(f"  ✓ Using {LARGE_FILE_CHUNKS} streams for large-file downloads.")
        else:
            print(f"  ✓ Already set to {LARGE_FILE_CHUNKS} streams — no change needed.")

    return session   # caller can reuse this so the token isn't asked for twice


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\nInterrupted. Goodbye!")
        sys.exit(0)
