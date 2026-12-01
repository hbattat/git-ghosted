#!/usr/bin/env python3
"""Resumable GitHub GraphQL Pull Request fetcher for OSS PR Triage Tracker.

Supports two execution modes:
  1. backfill:    Paginates CREATED_AT DESC until createdAt < --start-date.
                  Resumable across runs via cursor checkpointing in data/state.json.
  2. incremental: Paginates UPDATED_AT DESC until updatedAt < now - --lookback-days,
                  upserting updated/new PRs by PR number into per-repo Parquet files
                  (skipping repos whose initial backfill is not yet complete).

Key reliability & data-hygiene features:
  - Up to 2 concurrent repo workers (--workers 2) with global request staggering.
  - Latency-aware AIMD page sizing (backs off proactively when queries exceed 7s,
    halves on HTTP 502/504 or truncated HTTP 200 bodies, and recovers on fast streaks).
  - Targeted deep-thread follow-up (reviews/comments first: 60) ONLY for the ~1-2% of
    non-bot PRs where >10 bot/self comments fill the initial 10-item window.
  - Preserves page-1 head watermark (backfill_head_synced_at) across multi-run resumes.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import os
import random
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq

ROOT_DIR = Path(__file__).resolve().parent.parent
REPOS_CONFIG_PATH = ROOT_DIR / "config" / "repos.json"
BOTS_CONFIG_PATH = ROOT_DIR / "config" / "bots.json"
DATA_DIR = ROOT_DIR / "data"
REPOS_DATA_DIR = DATA_DIR / "repos"
STATE_PATH = DATA_DIR / "state.json"

GRAPHQL_URL = "https://api.github.com/graphql"

PR_GRAPHQL_QUERY = """
query FetchRepoPRs(
  $owner: String!,
  $name: String!,
  $pageSize: Int!,
  $cursor: String,
  $orderField: IssueOrderField!
) {
  repository(owner: $owner, name: $name) {
    pullRequests(
      first: $pageSize,
      after: $cursor,
      orderBy: {field: $orderField, direction: DESC}
    ) {
      pageInfo {
        hasNextPage
        endCursor
      }
      nodes {
        number
        createdAt
        updatedAt
        closedAt
        mergedAt
        state
        isDraft
        author {
          __typename
          login
        }
        authorAssociation
        additions
        deletions
        changedFiles
        reviews(first: 10) {
          pageInfo {
            hasNextPage
          }
          nodes {
            createdAt
            state
            author {
              __typename
              login
            }
          }
        }
        comments(first: 10) {
          pageInfo {
            hasNextPage
          }
          nodes {
            createdAt
            author {
              __typename
              login
            }
          }
        }
      }
    }
  }
  rateLimit {
    limit
    cost
    remaining
    resetAt
  }
}
"""

PARQUET_SCHEMA = pa.schema(
    [
        ("repo", pa.string()),
        ("number", pa.int64()),
        ("created_at", pa.timestamp("us", tz="UTC")),
        ("updated_at", pa.timestamp("us", tz="UTC")),
        ("closed_at", pa.timestamp("us", tz="UTC")),
        ("merged_at", pa.timestamp("us", tz="UTC")),
        ("state", pa.string()),
        ("is_draft", pa.bool_()),
        ("author_login", pa.string()),
        ("author_typename", pa.string()),
        ("author_is_bot", pa.bool_()),
        ("author_association", pa.string()),
        ("additions", pa.int64()),
        ("deletions", pa.int64()),
        ("changed_files", pa.int64()),
        ("first_human_response_at", pa.timestamp("us", tz="UTC")),
        ("first_human_responder", pa.string()),
    ]
)


def parse_iso_utc(ts: str | None) -> datetime | None:
    if not ts:
        return None
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)


def format_iso_utc(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def resolve_github_token() -> tuple[str, str]:
    """Read GH_PAT first, falling back to GITHUB_TOKEN, GH_TOKEN, or local gh CLI."""
    for env_key in ("GH_PAT", "GITHUB_TOKEN", "GH_TOKEN"):
        val = os.environ.get(env_key, "").strip()
        if val:
            return val, env_key

    try:
        token = subprocess.check_output(
            ["gh", "auth", "token"], text=True, stderr=subprocess.DEVNULL
        ).strip()
        if token:
            return token, "gh_cli"
    except (FileNotFoundError, subprocess.CalledProcessError):
        pass

    raise RuntimeError(
        "No GitHub token found. Set GH_PAT or GITHUB_TOKEN in the environment."
    )


class BotClassifier:
    """Identifies automated accounts using GraphQL Actor.__typename and config/bots.json."""

    def __init__(self, config: dict[str, Any]) -> None:
        self.actor_typenames = {t.lower() for t in config.get("actor_typenames", [])}
        self.exact_logins = {s.lower() for s in config.get("exact_logins", [])}
        self.substrings = [s.lower() for s in config.get("login_substrings", [])]
        self.suffixes = [s.lower() for s in config.get("login_suffixes", [])]
        self.prefixes = [s.lower() for s in config.get("login_prefixes", [])]

    def is_bot(self, login: str | None, typename: str | None = None) -> bool:
        if typename and typename.lower() in self.actor_typenames:
            return True
        if not login:
            return False
        low = login.strip().lower()
        if low in self.exact_logins:
            return True
        if any(sub in low for sub in self.substrings):
            return True
        if any(low.endswith(sfx) for sfx in self.suffixes):
            return True
        if any(low.startswith(pfx) for pfx in self.prefixes):
            return True
        return False


class SharedCoordinator:
    """Coordinates global request pacing, stats, state.json writes, and clean stop signals."""

    def __init__(
        self,
        state: dict[str, Any],
        inter_request_delay: float,
        min_rate_remaining: int,
        max_sleep_seconds: int,
        max_runtime_seconds: int,
        run_started: float,
    ) -> None:
        self.state = state
        self.inter_request_delay = inter_request_delay
        self.min_rate_remaining = min_rate_remaining
        self.max_sleep_seconds = max_sleep_seconds
        self.max_runtime_seconds = max_runtime_seconds
        self.run_started = run_started

        self.state_lock = threading.Lock()
        self.pace_lock = threading.Lock()
        self.stats_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.last_request_ts = 0.0
        self.last_rate_limit: dict[str, Any] = {}

        self.stats: dict[str, int] = {
            "pages_fetched": 0,
            "graphql_points": 0,
            "prs_inspected": 0,
            "prs_stored_this_run": 0,
            "bot_prs_seen": 0,
            "null_pr_authors": 0,
            "null_responder_actors": 0,
            "bot_responses_ignored": 0,
            "self_responses_ignored": 0,
            "reviews_truncated_at_10": 0,
            "comments_truncated_at_10": 0,
            "truncated_prs_expanded": 0,
            "truncated_prs_recovered_human": 0,
            "http_retries": 0,
            "graphql_errors": 0,
            "adaptive_page_shrinks": 0,
        }

    def add_stats(self, delta: dict[str, int]) -> None:
        with self.stats_lock:
            for k, v in delta.items():
                self.stats[k] = self.stats.get(k, 0) + v

    def inc_stat(self, key: str, amount: int = 1) -> None:
        with self.stats_lock:
            self.stats[key] = self.stats.get(key, 0) + amount

    def wait_for_slot(self) -> None:
        if self.inter_request_delay <= 0:
            return
        with self.pace_lock:
            now = time.perf_counter()
            wait = self.inter_request_delay - (now - self.last_request_ts)
            if wait > 0:
                time.sleep(wait)
            self.last_request_ts = time.perf_counter()

    def update_repo_state(self, repo: str, payload: dict[str, Any]) -> None:
        with self.state_lock:
            existing = self.state.setdefault("repos", {}).get(repo, {})
            self.state["repos"][repo] = {**existing, **payload}
            save_state_unlocked(self.state)

    def get_repo_state(self, repo: str) -> dict[str, Any]:
        with self.state_lock:
            return dict(self.state.get("repos", {}).get(repo, {}))

    def check_guardrails(self, rate_limit: dict[str, Any]) -> bool:
        """Return True if workers should checkpoint and exit cleanly."""
        if self.stop_event.is_set():
            return True

        with self.stats_lock:
            if rate_limit:
                self.last_rate_limit = rate_limit

        if (time.perf_counter() - self.run_started) >= self.max_runtime_seconds:
            if not self.stop_event.is_set():
                print(
                    f"[RUNTIME_CHECKPOINT] Reached {self.max_runtime_seconds}s wall-clock budget; "
                    "saving Parquet + cursor to state.json and exiting cleanly.",
                    flush=True,
                )
                self.stop_event.set()
            return True

        remaining = int(rate_limit.get("remaining", 5000))
        if remaining >= self.min_rate_remaining:
            return False

        with self.pace_lock:
            if self.stop_event.is_set():
                return True
            reset_at = parse_iso_utc(rate_limit.get("resetAt"))
            now = datetime.now(timezone.utc)
            wait_seconds = (
                max(5.0, (reset_at - now).total_seconds() + 5.0)
                if reset_at
                else float(self.max_sleep_seconds + 10)
            )
            print(
                f"[RATE_LIMIT] remaining={remaining} (< {self.min_rate_remaining}), "
                f"resetAt={rate_limit.get('resetAt')} ({wait_seconds / 60.0:.1f} min away).",
                flush=True,
            )
            if wait_seconds > self.max_sleep_seconds:
                print(
                    f"[RATE_LIMIT_PAUSE] Reset is > {self.max_sleep_seconds // 60} min away. "
                    "Saving progress to Parquet and data/state.json; exiting cleanly for resumption.",
                    flush=True,
                )
                self.stop_event.set()
                return True

            print(
                f"[RATE_LIMIT_SLEEP] All workers pausing {wait_seconds:.0f}s until GraphQL quota resets...",
                flush=True,
            )
            time.sleep(wait_seconds)
            self.last_request_ts = time.perf_counter()
            return False


def load_cohort(
    repos_filter: str | None, repo_slice: str | None
) -> list[tuple[str, str]]:
    """Return ordered list of (repo_full_name, ecosystem) from config/repos.json."""
    with REPOS_CONFIG_PATH.open("r", encoding="utf-8") as f:
        cfg = json.load(f)

    ordered: list[tuple[str, str]] = []
    for ecosystem, repo_list in cfg["ecosystems"].items():
        for repo in repo_list:
            ordered.append((repo, ecosystem))

    if repos_filter:
        wanted = {r.strip().lower() for r in repos_filter.split(",") if r.strip()}
        ordered = [(r, eco) for r, eco in ordered if r.lower() in wanted]
        if not ordered:
            raise ValueError(f"None of --repos {repos_filter!r} matched config/repos.json")
        return ordered

    if repo_slice:
        parts = repo_slice.strip().split(":")
        if len(parts) != 2:
            raise ValueError(f"Invalid --repo-slice {repo_slice!r}; expected START:END")
        start = int(parts[0]) if parts[0] else None
        end = int(parts[1]) if parts[1] else None
        ordered = ordered[slice(start, end)]

    return ordered


def load_state() -> dict[str, Any]:
    if STATE_PATH.exists():
        with STATE_PATH.open("r", encoding="utf-8") as f:
            return json.load(f)
    return {"updated_at": None, "max_sync_date": None, "repos": {}}


def save_state_unlocked(state: dict[str, Any]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    now_iso = format_iso_utc(datetime.now(timezone.utc))
    state["updated_at"] = now_iso

    completed_sync_dates = [
        info["last_synced_at"]
        for info in state.get("repos", {}).values()
        if info.get("backfill_complete") is True and info.get("last_synced_at")
    ]
    if completed_sync_dates:
        state["max_sync_date"] = min(completed_sync_dates)

    tmp_path = STATE_PATH.with_suffix(".json.tmp")
    with tmp_path.open("w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, sort_keys=True)
        f.write("\n")
    os.replace(tmp_path, STATE_PATH)


def repo_parquet_path(repo: str) -> Path:
    slug = repo.replace("/", "__")
    return REPOS_DATA_DIR / f"{slug}.parquet"


def upsert_parquet(repo: str, new_rows: dict[int, dict[str, Any]]) -> dict[str, Any]:
    """Merge new_rows (keyed by PR number) into existing repo Parquet file atomically."""
    REPOS_DATA_DIR.mkdir(parents=True, exist_ok=True)
    pq_path = repo_parquet_path(repo)

    existing: dict[int, dict[str, Any]] = {}
    if pq_path.exists():
        table = pq.read_table(pq_path)
        for row in table.to_pylist():
            existing[int(row["number"])] = row

    if new_rows:
        existing.update(new_rows)

    sorted_rows = [existing[num] for num in sorted(existing.keys())]
    out_table = pa.Table.from_pylist(sorted_rows, schema=PARQUET_SCHEMA)

    tmp_path = pq_path.with_suffix(".parquet.tmp")
    pq.write_table(out_table, tmp_path, compression="zstd")
    os.replace(tmp_path, pq_path)

    if not sorted_rows:
        return {
            "total_prs_stored": 0,
            "min_created_at": None,
            "max_created_at": None,
            "max_updated_at": None,
        }

    min_created = min(r["created_at"] for r in sorted_rows if r["created_at"])
    max_created = max(r["created_at"] for r in sorted_rows if r["created_at"])
    max_updated = max(r["updated_at"] for r in sorted_rows if r["updated_at"])
    return {
        "total_prs_stored": len(sorted_rows),
        "min_created_at": format_iso_utc(min_created),
        "max_created_at": format_iso_utc(max_created),
        "max_updated_at": format_iso_utc(max_updated),
    }


def compute_earliest_human_response(
    reviews_nodes: list[dict[str, Any]] | None,
    comments_nodes: list[dict[str, Any]] | None,
    author_login: str | None,
    bot_classifier: BotClassifier,
    local_stats: dict[str, int] | None = None,
) -> tuple[datetime | None, str | None]:
    earliest_ts: datetime | None = None
    earliest_login: str | None = None

    candidates: list[tuple[str | None, dict[str, Any] | None]] = []
    for rev in reviews_nodes or []:
        if not rev or rev.get("state") == "PENDING":
            continue
        candidates.append((rev.get("createdAt"), rev.get("author")))

    for cmt in comments_nodes or []:
        if not cmt:
            continue
        candidates.append((cmt.get("createdAt"), cmt.get("author")))

    for raw_ts, actor in candidates:
        if not raw_ts:
            continue
        if actor is None:
            if local_stats is not None:
                local_stats["null_responder_actors"] += 1
            continue
        resp_login = actor.get("login")
        resp_typename = actor.get("__typename")
        if not resp_login:
            if local_stats is not None:
                local_stats["null_responder_actors"] += 1
            continue
        if bot_classifier.is_bot(resp_login, resp_typename):
            if local_stats is not None:
                local_stats["bot_responses_ignored"] += 1
            continue
        if author_login and resp_login.lower() == author_login.lower():
            if local_stats is not None:
                local_stats["self_responses_ignored"] += 1
            continue

        ts = parse_iso_utc(raw_ts)
        if ts is not None and (earliest_ts is None or ts < earliest_ts):
            earliest_ts = ts
            earliest_login = resp_login

    return earliest_ts, earliest_login


def extract_pr_record(
    repo: str,
    node: dict[str, Any],
    bot_classifier: BotClassifier,
    local_stats: dict[str, int],
) -> tuple[dict[str, Any], bool]:
    """Return (parquet_row_dict, needs_deep_thread_expansion)."""
    author = node.get("author")
    if author is None:
        author_login = None
        author_typename = None
        local_stats["null_pr_authors"] += 1
    else:
        author_login = author.get("login")
        author_typename = author.get("__typename")

    author_is_bot = bot_classifier.is_bot(author_login, author_typename)
    if author_is_bot:
        local_stats["bot_prs_seen"] += 1

    reviews_conn = node.get("reviews") or {}
    comments_conn = node.get("comments") or {}
    rev_has_next = bool((reviews_conn.get("pageInfo") or {}).get("hasNextPage"))
    cmt_has_next = bool((comments_conn.get("pageInfo") or {}).get("hasNextPage"))
    if rev_has_next:
        local_stats["reviews_truncated_at_10"] += 1
    if cmt_has_next:
        local_stats["comments_truncated_at_10"] += 1

    earliest_ts, earliest_login = compute_earliest_human_response(
        reviews_nodes=reviews_conn.get("nodes"),
        comments_nodes=comments_conn.get("nodes"),
        author_login=author_login,
        bot_classifier=bot_classifier,
        local_stats=local_stats,
    )

    needs_expansion = (
        not author_is_bot
        and earliest_ts is None
        and (rev_has_next or cmt_has_next)
    )

    row = {
        "repo": repo,
        "number": int(node["number"]),
        "created_at": parse_iso_utc(node.get("createdAt")),
        "updated_at": parse_iso_utc(node.get("updatedAt")),
        "closed_at": parse_iso_utc(node.get("closedAt")),
        "merged_at": parse_iso_utc(node.get("mergedAt")),
        "state": str(node.get("state") or "OPEN"),
        "is_draft": bool(node.get("isDraft", False)),
        "author_login": author_login,
        "author_typename": author_typename,
        "author_is_bot": author_is_bot,
        "author_association": str(node.get("authorAssociation") or "NONE"),
        "additions": int(node.get("additions") or 0),
        "deletions": int(node.get("deletions") or 0),
        "changed_files": int(node.get("changedFiles") or 0),
        "first_human_response_at": earliest_ts,
        "first_human_responder": earliest_login,
    }
    return row, needs_expansion


def execute_graphql_page(
    client: httpx.Client,
    coordinator: SharedCoordinator,
    owner: str,
    name: str,
    page_size: int,
    cursor: str | None,
    order_field: str,
    max_retries: int = 8,
) -> tuple[dict[str, Any], int, float, bool]:
    """Execute one GraphQL request with backoff and return (data, effective_ps, latency_s, shrank)."""
    current_page_size = page_size
    shrank = False

    for attempt in range(1, max_retries + 1):
        coordinator.wait_for_slot()
        variables = {
            "owner": owner,
            "name": name,
            "pageSize": current_page_size,
            "cursor": cursor,
            "orderField": order_field,
        }
        t0 = time.perf_counter()
        try:
            resp = client.post(
                GRAPHQL_URL,
                json={"query": PR_GRAPHQL_QUERY, "variables": variables},
            )
        except httpx.HTTPError as exc:
            coordinator.inc_stat("http_retries")
            if attempt == max_retries:
                raise RuntimeError(
                    f"Network failure querying {owner}/{name} after {max_retries} attempts: {exc}"
                ) from exc
            sleep_s = min(60.0, (2**attempt) + random.uniform(0.2, 1.0))
            print(
                f"  [WARN] Network error on {owner}/{name} ({exc}); retrying in {sleep_s:.1f}s...",
                flush=True,
            )
            time.sleep(sleep_s)
            continue

        latency_s = time.perf_counter() - t0

        if resp.status_code in (403, 429, 500, 502, 503, 504):
            coordinator.inc_stat("http_retries")
            retry_after = resp.headers.get("Retry-After")
            if retry_after and retry_after.isdigit():
                sleep_s = float(retry_after) + 1.0
            else:
                sleep_s = min(90.0, (2 ** min(attempt, 5)) + random.uniform(0.5, 2.0))

            if resp.status_code in (502, 504) and current_page_size > 5:
                current_page_size = max(5, current_page_size // 2)
                shrank = True
                coordinator.inc_stat("adaptive_page_shrinks")
                print(
                    f"  [WARN] HTTP {resp.status_code} on {owner}/{name}; "
                    f"shrinking pageSize -> {current_page_size} and retrying in {sleep_s:.1f}s "
                    f"(attempt {attempt}/{max_retries})",
                    flush=True,
                )
            else:
                print(
                    f"  [WARN] HTTP {resp.status_code} on {owner}/{name} (ps={current_page_size}); "
                    f"retrying in {sleep_s:.1f}s (attempt {attempt}/{max_retries})",
                    flush=True,
                )

            if attempt == max_retries:
                raise RuntimeError(
                    f"HTTP {resp.status_code} persisted after {max_retries} attempts on {owner}/{name}"
                )
            time.sleep(sleep_s)
            continue

        resp.raise_for_status()
        try:
            payload = resp.json()
        except ValueError as exc:
            coordinator.inc_stat("http_retries")
            if current_page_size > 5:
                current_page_size = max(5, current_page_size // 2)
                shrank = True
                coordinator.inc_stat("adaptive_page_shrinks")
            if attempt == max_retries:
                raise RuntimeError(
                    f"Empty/truncated HTTP 200 GraphQL body on {owner}/{name} after {max_retries} attempts"
                ) from exc
            sleep_s = min(45.0, (2 ** min(attempt, 5)) + random.uniform(0.4, 1.4))
            print(
                f"  [WARN] Truncated HTTP 200 body on {owner}/{name}; "
                f"shrinking pageSize -> {current_page_size} and retrying in {sleep_s:.1f}s "
                f"(attempt {attempt}/{max_retries})",
                flush=True,
            )
            time.sleep(sleep_s)
            continue

        if "errors" in payload and not payload.get("data"):
            coordinator.inc_stat("graphql_errors")
            err_msg = json.dumps(payload["errors"])[:300]
            if attempt < max_retries:
                if current_page_size > 5:
                    current_page_size = max(5, current_page_size // 2)
                    shrank = True
                    coordinator.inc_stat("adaptive_page_shrinks")
                sleep_s = min(60.0, (2 ** min(attempt, 5)) + random.uniform(0.5, 2.0))
                print(
                    f"  [WARN] GraphQL error on {owner}/{name}: {err_msg}; "
                    f"retrying at pageSize={current_page_size} in {sleep_s:.1f}s "
                    f"(attempt {attempt}/{max_retries})",
                    flush=True,
                )
                time.sleep(sleep_s)
                continue
            raise RuntimeError(f"GraphQL error for {owner}/{name}: {err_msg}")

        return payload["data"], current_page_size, latency_s, shrank

    raise RuntimeError(f"Exhausted retries querying {owner}/{name}")


def expand_truncated_pr_threads(
    client: httpx.Client,
    coordinator: SharedCoordinator,
    owner: str,
    name: str,
    pr_numbers: list[int],
    buffered_rows: dict[int, dict[str, Any]],
    bot_classifier: BotClassifier,
) -> int:
    """Fetch reviews(first: 60) + comments(first: 60) for non-bot PRs whose top-10 were bot-saturated."""
    if not pr_numbers:
        return 0

    points_spent = 0
    for i in range(0, len(pr_numbers), 10):
        if coordinator.stop_event.is_set():
            break
        batch = pr_numbers[i : i + 10]
        parts = [f'query {{ repository(owner: "{owner}", name: "{name}") {{']
        for num in batch:
            parts.append(
                f"""
                p{num}: pullRequest(number: {num}) {{
                  reviews(first: 60) {{ nodes {{ createdAt state author {{ __typename login }} }} }}
                  comments(first: 60) {{ nodes {{ createdAt author {{ __typename login }} }} }}
                }}"""
            )
        parts.append("} rateLimit { limit cost remaining resetAt } }")
        query_str = "\n".join(parts)

        for attempt in range(1, 5):
            coordinator.wait_for_slot()
            try:
                resp = client.post(GRAPHQL_URL, json={"query": query_str})
                if resp.status_code in (403, 429, 500, 502, 503, 504):
                    time.sleep(2**attempt)
                    continue
                resp.raise_for_status()
                payload = resp.json()
            except (httpx.HTTPError, ValueError):
                time.sleep(2**attempt)
                continue

            data = payload.get("data") or {}
            rl = data.get("rateLimit") or {}
            cost = int(rl.get("cost", 1))
            points_spent += cost
            coordinator.inc_stat("graphql_points", cost)
            coordinator.inc_stat("truncated_prs_expanded", len(batch))

            repo_data = data.get("repository") or {}
            for num in batch:
                pr_node = repo_data.get(f"p{num}")
                if not pr_node or num not in buffered_rows:
                    continue
                row = buffered_rows[num]
                ts, responder = compute_earliest_human_response(
                    reviews_nodes=(pr_node.get("reviews") or {}).get("nodes"),
                    comments_nodes=(pr_node.get("comments") or {}).get("nodes"),
                    author_login=row["author_login"],
                    bot_classifier=bot_classifier,
                    local_stats=None,
                )
                if ts is not None:
                    row["first_human_response_at"] = ts
                    row["first_human_responder"] = responder
                    coordinator.inc_stat("truncated_prs_recovered_human")

            coordinator.check_guardrails(rl)
            break

    return points_spent


def sync_single_repo(
    idx: int,
    total_repos: int,
    repo: str,
    ecosystem: str,
    args: argparse.Namespace,
    cutoff_dt: datetime,
    order_field: str,
    headers: dict[str, str],
    bot_classifier: BotClassifier,
    coordinator: SharedCoordinator,
) -> None:
    if coordinator.stop_event.is_set():
        return

    owner, name = repo.split("/", 1)
    repo_state = coordinator.get_repo_state(repo)

    if (
        args.mode == "incremental"
        and not args.include_unbackfilled
        and repo_state.get("backfill_complete") is not True
    ):
        print(
            f"[{idx}/{total_repos}] SKIP {repo}: initial backfill not yet complete (avoiding denominator drift)",
            flush=True,
        )
        return

    if (
        args.mode == "backfill"
        and not args.force
        and repo_state.get("backfill_complete") is True
        and repo_state.get("backfill_start_target") == args.start_date
        and repo_parquet_path(repo).exists()
    ):
        print(
            f"[{idx}/{total_repos}] SKIP {repo}: backfill already complete for {args.start_date}",
            flush=True,
        )
        return

    now_iso = format_iso_utc(datetime.now(timezone.utc))
    cursor: str | None = None
    if (
        args.mode == "backfill"
        and not args.force
        and repo_state.get("backfill_start_target") == args.start_date
        and repo_state.get("backfill_cursor")
    ):
        cursor = repo_state["backfill_cursor"]
        head_sync_iso = repo_state.get("backfill_head_synced_at") or now_iso
        print(
            f"[{idx}/{total_repos}] RESUME {repo} ({ecosystem}) from saved cursor...",
            flush=True,
        )
    else:
        head_sync_iso = now_iso
        print(
            f"[{idx}/{total_repos}] FETCH {repo} ({ecosystem}) [{args.mode}]...",
            flush=True,
        )

    buffered_rows: dict[int, dict[str, Any]] = {}
    pending_truncated: list[int] = []
    repo_pages = 0
    repo_points = 0
    known_rows = int(repo_state.get("total_prs_stored") or 0)
    max_repo_ps = (
        min(args.page_size, 25)
        if (args.mode == "incremental" and known_rows >= 25000)
        else args.page_size
    )
    repo_page_size = max_repo_ps
    fast_streak = 0
    reached_cutoff = False
    early_stop = False
    last_rl: dict[str, Any] = {}

    with httpx.Client(headers=headers, timeout=45.0) as client:
        while not coordinator.stop_event.is_set():
            data, effective_ps, latency_s, shrank = execute_graphql_page(
                client=client,
                coordinator=coordinator,
                owner=owner,
                name=name,
                page_size=repo_page_size,
                cursor=cursor,
                order_field=order_field,
            )

            if shrank:
                repo_page_size = effective_ps
                max_repo_ps = max(15, min(max_repo_ps, max(effective_ps + 5, int(max_repo_ps * 0.8))))
                fast_streak = 0
            elif latency_s > 7.0 and repo_page_size > 15:
                # Proactive AIMD backoff before hitting GitHub's 10s 502 timeout
                repo_page_size = max(15, int(repo_page_size * 0.7))
                fast_streak = 0
            elif latency_s < 4.5:
                fast_streak += 1
                if fast_streak >= 8 and repo_page_size < max_repo_ps:
                    repo_page_size = min(max_repo_ps, repo_page_size + 5)
                    fast_streak = 0
            else:
                fast_streak = 0

            repo_pages += 1
            rl = data.get("rateLimit") or {}
            last_rl = rl
            cost = int(rl.get("cost", 1))
            repo_points += cost

            local_stats: dict[str, int] = {
                "pages_fetched": 1,
                "graphql_points": cost,
                "prs_inspected": 0,
                "prs_stored_this_run": 0,
                "bot_prs_seen": 0,
                "null_pr_authors": 0,
                "null_responder_actors": 0,
                "bot_responses_ignored": 0,
                "self_responses_ignored": 0,
                "reviews_truncated_at_10": 0,
                "comments_truncated_at_10": 0,
            }

            pr_conn = (data.get("repository") or {}).get("pullRequests") or {}
            nodes = pr_conn.get("nodes") or []
            page_info = pr_conn.get("pageInfo") or {}

            min_study_dt = (
                cutoff_dt
                if args.mode == "backfill"
                else datetime.fromisoformat(
                    f"{repo_state.get('backfill_start_target', '2022-01-01')}T00:00:00+00:00"
                )
            )

            for node in nodes:
                if not node:
                    continue
                local_stats["prs_inspected"] += 1
                created_dt = parse_iso_utc(node.get("createdAt"))
                updated_dt = parse_iso_utc(node.get("updatedAt"))

                if args.mode == "backfill":
                    if created_dt and created_dt < cutoff_dt:
                        reached_cutoff = True
                        break
                else:
                    if updated_dt and updated_dt < cutoff_dt:
                        reached_cutoff = True
                        break

                if created_dt and created_dt < min_study_dt:
                    continue

                rec, needs_expansion = extract_pr_record(
                    repo, node, bot_classifier, local_stats
                )
                buffered_rows[rec["number"]] = rec
                if needs_expansion:
                    pending_truncated.append(rec["number"])
                local_stats["prs_stored_this_run"] += 1

            coordinator.add_stats(local_stats)

            has_next = bool(page_info.get("hasNextPage"))
            next_cursor = page_info.get("endCursor")
            if reached_cutoff or not has_next or not next_cursor:
                reached_cutoff = True
                cursor = None
            else:
                cursor = next_cursor

            should_stop = coordinator.check_guardrails(rl)

            # Checkpoint flush every N pages or before stopping
            if (not reached_cutoff and repo_pages % args.checkpoint_pages == 0) or (
                should_stop and not reached_cutoff
            ):
                if pending_truncated and not should_stop:
                    repo_points += expand_truncated_pr_threads(
                        client,
                        coordinator,
                        owner,
                        name,
                        pending_truncated,
                        buffered_rows,
                        bot_classifier,
                    )
                    pending_truncated.clear()

                summary = upsert_parquet(repo, buffered_rows)
                buffered_rows.clear()
                coordinator.update_repo_state(
                    repo,
                    {
                        "ecosystem": ecosystem,
                        "parquet_file": str(repo_parquet_path(repo).relative_to(ROOT_DIR)),
                        **summary,
                        "backfill_head_synced_at": head_sync_iso
                        if args.mode == "backfill"
                        else repo_state.get("backfill_head_synced_at"),
                        "backfill_start_target": (
                            args.start_date
                            if args.mode == "backfill"
                            else repo_state.get("backfill_start_target", "2022-01-01")
                        ),
                        "backfill_complete": (
                            False
                            if args.mode == "backfill"
                            else repo_state.get("backfill_complete", False)
                        ),
                        "backfill_cursor": cursor if args.mode == "backfill" else None,
                    },
                )
                print(
                    f"  [CHECKPOINT] {repo}: page={repo_pages} (ps={repo_page_size}), "
                    f"stored={summary['total_prs_stored']}, quota={rl.get('remaining')}",
                    flush=True,
                )

            if should_stop and not reached_cutoff:
                early_stop = True
                break

            if reached_cutoff:
                break

        if not early_stop and reached_cutoff:
            if pending_truncated and not coordinator.stop_event.is_set():
                repo_points += expand_truncated_pr_threads(
                    client,
                    coordinator,
                    owner,
                    name,
                    pending_truncated,
                    buffered_rows,
                    bot_classifier,
                )
                pending_truncated.clear()

            summary = upsert_parquet(repo, buffered_rows)
            buffered_rows.clear()
            coordinator.update_repo_state(
                repo,
                {
                    "ecosystem": ecosystem,
                    "parquet_file": str(repo_parquet_path(repo).relative_to(ROOT_DIR)),
                    **summary,
                    "last_synced_at": head_sync_iso,
                    "backfill_head_synced_at": None,
                    "backfill_start_target": (
                        args.start_date
                        if args.mode == "backfill"
                        else repo_state.get("backfill_start_target", "2022-01-01")
                    ),
                    "backfill_complete": (
                        True
                        if args.mode == "backfill"
                        else repo_state.get("backfill_complete", False)
                    ),
                    "backfill_cursor": None,
                },
            )
            print(
                f"  [DONE] {repo}: pages={repo_pages}, cost={repo_points} pts, "
                f"total_parquet_rows={summary['total_prs_stored']}, "
                f"quota_remaining={last_rl.get('remaining')}",
                flush=True,
            )


def write_step_summary(state: dict[str, Any], stats: dict[str, int], elapsed: float) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    repos = state.get("repos", {})
    completed = sum(1 for r in repos.values() if r.get("backfill_complete"))
    in_prog = [k for k, r in repos.items() if not r.get("backfill_complete") and r.get("backfill_cursor")]
    lines = [
        "### OSS PR Triage Tracker — Sync Summary",
        f"- **Runtime:** `{elapsed:.1f}s`",
        f"- **GraphQL Pages / Points:** `{stats['pages_fetched']}` / `{stats['graphql_points']}`",
        f"- **Completed Backfill Repos:** `{completed}`",
        f"- **Truncated Threads Expanded / Recovered:** `{stats['truncated_prs_expanded']}` / `{stats['truncated_prs_recovered_human']}`",
    ]
    if in_prog:
        lines.append(f"- **Checkpointed (Re-run slice to finish):** `{', '.join(in_prog)}`")
    with open(summary_path, "a", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch GitHub PR triage telemetry into Parquet.")
    parser.add_argument(
        "--mode",
        choices=["backfill", "incremental"],
        required=True,
        help="Fetch mode: 'backfill' (CREATED_AT DESC) or 'incremental' (UPDATED_AT DESC).",
    )
    parser.add_argument(
        "--start-date",
        default="2022-01-01",
        help="ISO date YYYY-MM-DD lower bound for backfill mode (default: 2022-01-01).",
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=45,
        help="Days of updatedAt history to scan in incremental mode (default: 45).",
    )
    parser.add_argument(
        "--repo-slice",
        default=None,
        help="Python-style slice START:END into config/repos.json (e.g., '0:10').",
    )
    parser.add_argument(
        "--repos",
        default=None,
        help="Optional comma-separated repo override (e.g., 'fastapi/fastapi,home-assistant/core').",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=2,
        help="Concurrent repository workers (1 or 2; default: 2).",
    )
    parser.add_argument(
        "--page-size",
        type=int,
        default=100,
        help="Initial GraphQL pullRequests page size (default: 100; adapts via latency-aware AIMD).",
    )
    parser.add_argument(
        "--inter-request-delay",
        type=float,
        default=0.20,
        help="Global minimum delay in seconds between GraphQL requests across workers.",
    )
    parser.add_argument(
        "--checkpoint-pages",
        type=int,
        default=15,
        help="Flush intermediate Parquet + state.json every N pages.",
    )
    parser.add_argument(
        "--min-rate-remaining",
        type=int,
        default=100,
        help="Pause or exit cleanly when GraphQL rateLimit.remaining drops below this value.",
    )
    parser.add_argument(
        "--max-sleep-seconds",
        type=int,
        default=900,
        help="Maximum seconds to sleep waiting for rate-limit reset before clean exit (default: 900s / 15m).",
    )
    parser.add_argument(
        "--max-runtime-seconds",
        type=int,
        default=18000,
        help="Gracefully checkpoint and exit 0 after this wall-clock runtime (default: 18000s / 300m).",
    )
    parser.add_argument(
        "--include-unbackfilled",
        action="store_true",
        help="Allow incremental mode to fetch repos not yet marked backfill_complete in state.json.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-run backfill from page 1 even if state.json marks repo backfill complete for --start-date.",
    )
    args = parser.parse_args()
    workers = max(1, min(2, args.workers))

    run_started = time.perf_counter()
    token, token_source = resolve_github_token()
    with BOTS_CONFIG_PATH.open("r", encoding="utf-8") as f:
        bot_classifier = BotClassifier(json.load(f))

    cohort = load_cohort(args.repos, args.repo_slice)
    state = load_state()
    state.setdefault("repos", {})

    if args.mode == "backfill":
        cutoff_dt = datetime.fromisoformat(f"{args.start_date}T00:00:00+00:00")
        order_field = "CREATED_AT"
    else:
        cutoff_dt = datetime.now(timezone.utc) - timedelta(days=args.lookback_days)
        order_field = "UPDATED_AT"

    print(
        f"[INIT] mode={args.mode} cutoff={format_iso_utc(cutoff_dt)} "
        f"repos={len(cohort)} workers={workers} token_source={token_source}",
        flush=True,
    )

    coordinator = SharedCoordinator(
        state=state,
        inter_request_delay=args.inter_request_delay,
        min_rate_remaining=args.min_rate_remaining,
        max_sleep_seconds=args.max_sleep_seconds,
        max_runtime_seconds=args.max_runtime_seconds,
        run_started=run_started,
    )

    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "oss-pr-triage-tracker/1.1",
    }

    # In incremental mode, spread >=25k-PR monorepos evenly across the queue so two giant
    # repos (e.g., home-assistant/core and microsoft/vscode) do not hammer GraphQL CPU simultaneously.
    if args.mode == "incremental" and len(cohort) > 2:
        heavy = [
            item
            for item in cohort
            if int((state["repos"].get(item[0]) or {}).get("total_prs_stored") or 0) >= 25000
        ]
        light = [
            item
            for item in cohort
            if int((state["repos"].get(item[0]) or {}).get("total_prs_stored") or 0) < 25000
        ]
        if heavy and light:
            interleaved: list[tuple[str, str]] = []
            step = max(1, len(light) // len(heavy))
            l_idx = 0
            for h_item in heavy:
                interleaved.append(h_item)
                interleaved.extend(light[l_idx : l_idx + step])
                l_idx += step
            interleaved.extend(light[l_idx:])
            cohort = interleaved

    failed_repos: list[tuple[int, str, str, Exception]] = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        future_to_item = {
            pool.submit(
                sync_single_repo,
                idx,
                len(cohort),
                repo,
                ecosystem,
                args,
                cutoff_dt,
                order_field,
                headers,
                bot_classifier,
                coordinator,
            ): (idx, repo, ecosystem)
            for idx, (repo, ecosystem) in enumerate(cohort, start=1)
        }
        for fut in as_completed(future_to_item):
            idx, repo, ecosystem = future_to_item[fut]
            try:
                fut.result()
            except Exception as exc:  # noqa: BLE001
                print(
                    f"[WARN] {repo} failed during concurrent pass ({exc}); queuing conservative solo retry...",
                    flush=True,
                )
                failed_repos.append((idx, repo, ecosystem, exc))

    if failed_repos and not coordinator.stop_event.is_set():
        conservative_args = argparse.Namespace(**vars(args))
        conservative_args.page_size = min(args.page_size, 15)
        still_failed: list[tuple[str, Exception]] = []
        for idx, repo, ecosystem, _ in failed_repos:
            if coordinator.stop_event.is_set():
                break
            print(
                f"[SOLO_RETRY] Retrying {repo} sequentially with conservative pageSize={conservative_args.page_size}...",
                flush=True,
            )
            try:
                sync_single_repo(
                    idx,
                    len(cohort),
                    repo,
                    ecosystem,
                    conservative_args,
                    cutoff_dt,
                    order_field,
                    headers,
                    bot_classifier,
                    coordinator,
                )
            except Exception as exc:  # noqa: BLE001
                print(f"[ERROR] Solo retry also failed for {repo}: {exc}", flush=True)
                still_failed.append((repo, exc))
        if still_failed:
            repos_str = ", ".join(f"{r} ({e})" for r, e in still_failed)
            raise RuntimeError(f"Sync failed after solo retry for: {repos_str}")

    elapsed = time.perf_counter() - run_started
    s = coordinator.stats
    write_step_summary(coordinator.state, s, elapsed)

    print(
        "\n=== FETCH SUMMARY ===\n"
        f"Runtime seconds:                      {elapsed:.2f}s\n"
        f"GraphQL pages fetched:                {s['pages_fetched']}\n"
        f"GraphQL points consumed:              {s['graphql_points']}\n"
        f"RateLimit remaining:                  {coordinator.last_rate_limit.get('remaining', 'N/A')}\n"
        f"PRs inspected / written this run:     {s['prs_inspected']} / {s['prs_stored_this_run']}\n"
        f"Bot-authored PRs flagged:             {s['bot_prs_seen']}\n"
        f"Deleted/ghost PR authors (null):      {s['null_pr_authors']}\n"
        f"Deleted/ghost comment/review actors:  {s['null_responder_actors']}\n"
        f"Bot comments/reviews ignored:         {s['bot_responses_ignored']}\n"
        f"Author self-comments/reviews ignored: {s['self_responses_ignored']}\n"
        f"PRs w/ >10 reviews / >10 comments:    {s['reviews_truncated_at_10']} / {s['comments_truncated_at_10']}\n"
        f"Truncated PRs expanded / recovered:   {s['truncated_prs_expanded']} / {s['truncated_prs_recovered_human']}\n"
        f"HTTP retries / adaptive shrinks:      {s['http_retries']} / {s['adaptive_page_shrinks']}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
