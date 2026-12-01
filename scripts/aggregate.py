#!/usr/bin/env python3
"""DuckDB SQL aggregation pipeline for OSS PR Triage Tracker.

Reads data/repos/*.parquet, config/repos.json, config/bots.json, and data/state.json
to produce:
  1. docs/data/metrics.json   — Monthly time series & KPI comparisons (Overall, Ecosystem, Repo)
  2. data/sanity_sample.json  — 10 random matured 2026 external PRs for manual verification

Key methodological guarantees:
  - Eliminates GitHub authorAssociation retroactive survivorship bias by reconstructing
    point-in-time contributor status from per-author first_merged_at timestamps.
  - Prevents denominator drift by excluding partially-backfilled or mismatched-horizon
    repositories from cohort/ecosystem aggregations until backfill_complete == True.
  - Enforces a strict 30-day maturity window and drops incomplete trailing calendar months.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

ROOT_DIR = Path(__file__).resolve().parent.parent
REPOS_CONFIG_PATH = ROOT_DIR / "config" / "repos.json"
BOTS_CONFIG_PATH = ROOT_DIR / "config" / "bots.json"
DATA_DIR = ROOT_DIR / "data"
REPOS_DATA_DIR = DATA_DIR / "repos"
STATE_PATH = DATA_DIR / "state.json"
SANITY_SAMPLE_PATH = DATA_DIR / "sanity_sample.json"
METRICS_OUT_PATH = ROOT_DIR / "docs" / "data" / "metrics.json"

TIERS = ("external", "returning", "insider", "all")


def load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def write_json_atomic(path: Path, payload: Any, indent: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with tmp_path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=indent, allow_nan=False)
        f.write("\n")
    os.replace(tmp_path, path)


def round_or_none(val: Any, digits: int = 2) -> float | None:
    if val is None:
        return None
    return round(float(val), digits)


def sql_quote(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def build_bot_sql_predicate(col_login: str, col_typename: str | None, bots_cfg: dict[str, Any]) -> str:
    """Build a DuckDB SQL boolean expression identifying bot accounts."""
    clauses: list[str] = []
    if col_typename:
        typenames = [t.lower() for t in bots_cfg.get("actor_typenames", [])]
        if typenames:
            in_list = ", ".join(sql_quote(t) for t in typenames)
            clauses.append(f"LOWER(COALESCE({col_typename}, '')) IN ({in_list})")

    exact = [s.lower() for s in bots_cfg.get("exact_logins", [])]
    if exact:
        in_list = ", ".join(sql_quote(s) for s in exact)
        clauses.append(f"LOWER(COALESCE({col_login}, '')) IN ({in_list})")

    for sub in bots_cfg.get("login_substrings", []):
        clauses.append(f"CONTAINS(LOWER(COALESCE({col_login}, '')), {sql_quote(sub.lower())})")

    for sfx in bots_cfg.get("login_suffixes", []):
        clauses.append(f"ENDS_WITH(LOWER(COALESCE({col_login}, '')), {sql_quote(sfx.lower())})")

    for pfx in bots_cfg.get("login_prefixes", []):
        clauses.append(f"STARTS_WITH(LOWER(COALESCE({col_login}, '')), {sql_quote(pfx.lower())})")

    return "(" + " OR ".join(clauses) + ")" if clauses else "FALSE"


def compute_kpi_delta(recent_val: float | None, base_val: float | None, mode: str) -> float | None:
    if recent_val is None or base_val is None:
        return None
    if mode == "pct_change":
        if base_val == 0:
            return None
        return round(((recent_val - base_val) / base_val) * 100.0, 2)
    return round(recent_val - base_val, 2)


def main() -> int:
    parser = argparse.ArgumentParser(description="Aggregate PR Parquet files into docs/data/metrics.json")
    parser.add_argument(
        "--pretty",
        action="store_true",
        help="Write indented metrics.json (default is compact JSON for fast CDN delivery).",
    )
    args = parser.parse_args()

    parquet_files = sorted(REPOS_DATA_DIR.glob("*.parquet"))
    if not parquet_files:
        raise RuntimeError(f"No Parquet files found in {REPOS_DATA_DIR}. Run scripts/fetch_prs.py first.")

    repos_cfg = load_json(REPOS_CONFIG_PATH)
    bots_cfg = load_json(BOTS_CONFIG_PATH)
    state = load_json(STATE_PATH) if STATE_PATH.exists() else {"repos": {}}
    state_repos: dict[str, Any] = state.get("repos") or {}

    repo_to_ecosystem: dict[str, str] = {}
    ecosystem_order: list[str] = []
    cohort_repo_order: list[str] = []
    for eco, rlist in repos_cfg["ecosystems"].items():
        ecosystem_order.append(eco)
        for r in rlist:
            repo_to_ecosystem[r] = eco
            cohort_repo_order.append(r)

    con = duckdb.connect(database=":memory:")
    con.execute("SET TimeZone = 'UTC';")

    parquet_glob = str(REPOS_DATA_DIR / "*.parquet")
    all_parquet_repos = [
        r[0]
        for r in con.execute(
            f"SELECT DISTINCT repo FROM read_parquet({sql_quote(parquet_glob)}) ORDER BY repo;"
        ).fetchall()
        if r[0] in repo_to_ecosystem
    ]

    # Denominator-drift guard: only include repos with backfill_complete == True
    # and aligned to the earliest backfill_start_target among completed repos.
    completed_with_target: list[tuple[str, str]] = []
    excluded_incomplete_repos: list[str] = []
    for r in all_parquet_repos:
        info = state_repos.get(r)
        if not state_repos:
            completed_with_target.append((r, "2022-01-01"))
        elif info and info.get("backfill_complete") is True:
            completed_with_target.append((r, str(info.get("backfill_start_target") or "2022-01-01")))
        else:
            excluded_incomplete_repos.append(r)

    if not completed_with_target:
        # Fallback if user runs aggregate.py during an initial partial checkpoint before any repo finishes
        completed_with_target = [(r, "2022-01-01") for r in all_parquet_repos]
        excluded_incomplete_repos.clear()

    canonical_start_target = min(t for _, t in completed_with_target)
    eligible_repos: list[str] = []
    for r, target in completed_with_target:
        if target == canonical_start_target:
            eligible_repos.append(r)
        else:
            excluded_incomplete_repos.append(r)

    con.execute("CREATE TABLE cohort_repos (repo VARCHAR PRIMARY KEY, ecosystem VARCHAR);")
    con.executemany(
        "INSERT INTO cohort_repos VALUES (?, ?);",
        [(r, repo_to_ecosystem[r]) for r in eligible_repos],
    )

    con.execute(
        f"""
        CREATE VIEW raw_prs AS
        SELECT p.*, c.ecosystem
        FROM read_parquet({sql_quote(parquet_glob)}) p
        INNER JOIN cohort_repos c ON p.repo = c.repo;
        """
    )

    present_repos = [
        r[0]
        for r in con.execute("SELECT DISTINCT repo FROM raw_prs ORDER BY repo;").fetchall()
    ]
    synced_timestamps: list[str] = []
    for r in present_repos:
        ts = (state_repos.get(r) or {}).get("last_synced_at")
        if ts:
            synced_timestamps.append(ts)

    if synced_timestamps:
        max_sync_iso = min(synced_timestamps)
        last_updated_iso = max(synced_timestamps)
    else:
        fallback_ts = con.execute(
            "SELECT STRFTIME(MAX(GREATEST(created_at, updated_at)) AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') FROM raw_prs;"
        ).fetchone()[0]
        max_sync_iso = fallback_ts
        last_updated_iso = fallback_ts

    author_bot_pred = build_bot_sql_predicate("author_login", "author_typename", bots_cfg)
    responder_bot_pred = build_bot_sql_predicate("first_human_responder", None, bots_cfg)

    audit_row = con.execute(
        f"""
        SELECT
            COUNT(*) AS total_raw_prs,
            COUNT(*) FILTER (WHERE author_is_bot OR {author_bot_pred} OR COALESCE(author_association, '') = 'MANNEQUIN') AS excluded_bot_prs,
            COUNT(*) FILTER (
                WHERE NOT (author_is_bot OR {author_bot_pred} OR COALESCE(author_association, '') = 'MANNEQUIN')
                  AND is_draft AND state = 'OPEN'
            ) AS excluded_open_drafts
        FROM raw_prs
        WHERE created_at >= TIMESTAMPTZ '2022-01-01 00:00:00Z';
        """
    ).fetchone()
    total_raw_prs, excluded_bot_prs, excluded_open_drafts = (
        int(audit_row[0]),
        int(audit_row[1]),
        int(audit_row[2]),
    )

    # Reconstruct point-in-time contributor_tier using first_merged_at per (repo, author_login)
    # so merged first-time PRs are NOT retroactively leaked into 'returning' by GitHub's API.
    con.execute(
        f"""
        CREATE TABLE clean_prs AS
        WITH non_bot AS (
            SELECT
                repo,
                ecosystem,
                number,
                created_at,
                updated_at,
                closed_at,
                merged_at,
                state,
                is_draft,
                author_login,
                author_association,
                additions,
                deletions,
                (additions + deletions) AS diff_lines,
                changed_files,
                CASE
                    WHEN first_human_responder IS NOT NULL AND {responder_bot_pred} THEN NULL
                    ELSE first_human_response_at
                END AS clean_response_at,
                CASE
                    WHEN first_human_responder IS NOT NULL AND {responder_bot_pred} THEN NULL
                    ELSE first_human_responder
                END AS clean_responder,
                CASE
                    WHEN author_login IS NOT NULL THEN
                        MIN(merged_at) OVER (PARTITION BY repo, LOWER(author_login))
                    ELSE NULL
                END AS author_first_merged_at
            FROM raw_prs
            WHERE created_at >= TIMESTAMPTZ '2022-01-01 00:00:00Z'
              AND NOT (author_is_bot OR {author_bot_pred} OR COALESCE(author_association, '') = 'MANNEQUIN')
              AND NOT (is_draft AND state = 'OPEN')
        ),
        segmented AS (
            SELECT
                *,
                CASE
                    WHEN author_association IN ('MEMBER', 'COLLABORATOR', 'OWNER')
                        THEN 'insider'
                    WHEN author_login IS NULL
                        THEN CASE WHEN author_association = 'CONTRIBUTOR' THEN 'returning' ELSE 'external' END
                    WHEN author_association = 'CONTRIBUTOR' AND author_first_merged_at IS NULL
                        THEN 'returning'
                    WHEN author_first_merged_at IS NOT NULL AND created_at > author_first_merged_at
                        THEN 'returning'
                    ELSE 'external'
                END AS contributor_tier
            FROM non_bot
        )
        SELECT
            *,
            STRFTIME(created_at AT TIME ZONE 'UTC', '%Y-%m') AS ym,
            CAST(DATE_TRUNC('month', created_at AT TIME ZONE 'UTC') AS DATE) AS month_date,
            (created_at <= CAST({sql_quote(max_sync_iso)} AS TIMESTAMPTZ) - INTERVAL '30 days') AS is_matured_30d,
            CASE
                WHEN merged_at IS NOT NULL AND merged_at <= created_at + INTERVAL '30 days'
                    THEN 'merged_30d'
                WHEN merged_at IS NULL AND closed_at IS NOT NULL AND closed_at <= created_at + INTERVAL '30 days'
                    THEN 'closed_unmerged_30d'
                WHEN clean_response_at IS NOT NULL AND clean_response_at <= created_at + INTERVAL '30 days'
                    THEN 'open_responded_30d'
                ELSE 'open_ghosted_30d'
            END AS outcome_30d,
            CASE
                WHEN clean_response_at IS NOT NULL AND clean_response_at <= created_at + INTERVAL '30 days'
                    THEN GREATEST(0.0, EPOCH(clean_response_at - created_at) / 3600.0)
                ELSE NULL
            END AS response_hours_30d,
            CASE
                WHEN closed_at IS NOT NULL
                    THEN GREATEST(0.0, EPOCH(closed_at - created_at) / 3600.0)
                ELSE NULL
            END AS closed_hours
        FROM segmented;
        """
    )

    maturity_cutoff_iso = con.execute(
        f"SELECT STRFTIME((CAST({sql_quote(max_sync_iso)} AS TIMESTAMPTZ) - INTERVAL '30 days') AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ');"
    ).fetchone()[0]

    month_audit = con.execute(
        f"""
        SELECT
            ym,
            LAST_DAY(month_date) <= CAST((CAST({sql_quote(max_sync_iso)} AS TIMESTAMPTZ) - INTERVAL '30 days') AT TIME ZONE 'UTC' AS DATE) AS is_complete_matured_month,
            COUNT(*) AS total_prs,
            COUNT(*) FILTER (WHERE is_matured_30d) AS matured_prs
        FROM clean_prs
        GROUP BY ym, month_date
        ORDER BY ym;
        """
    ).fetchall()

    complete_months = [r[0] for r in month_audit if r[1] and r[3] > 0]
    dropped_incomplete_months = [r[0] for r in month_audit if not r[1]]

    if not complete_months and month_audit:
        complete_months = [r[0] for r in month_audit if r[3] > 0]

    con.execute("CREATE TABLE matured_months (ym VARCHAR PRIMARY KEY);")
    if complete_months:
        con.executemany("INSERT INTO matured_months VALUES (?);", [(m,) for m in complete_months])

    con.execute(
        """
        CREATE TABLE scoped_matured_prs AS
        WITH matured AS (
            SELECT c.*
            FROM clean_prs c
            INNER JOIN matured_months m ON c.ym = m.ym
            WHERE c.is_matured_30d
        ),
        tiered AS (
            SELECT *, contributor_tier AS tier FROM matured
            UNION ALL
            SELECT *, 'all' AS tier FROM matured
        )
        SELECT 'overall' AS scope_type, 'all' AS scope_key, * FROM tiered
        UNION ALL
        SELECT 'ecosystem' AS scope_type, ecosystem AS scope_key, * FROM tiered
        UNION ALL
        SELECT 'repo' AS scope_type, repo AS scope_key, * FROM tiered;
        """
    )

    monthly_rows = con.execute(
        """
        SELECT
            scope_type,
            scope_key,
            tier,
            ym,
            COUNT(*) AS pr_count,
            COUNT(*) FILTER (WHERE outcome_30d = 'merged_30d') AS merged_30d,
            COUNT(*) FILTER (WHERE outcome_30d = 'closed_unmerged_30d') AS closed_unmerged_30d,
            COUNT(*) FILTER (WHERE outcome_30d = 'open_responded_30d') AS open_responded_30d,
            COUNT(*) FILTER (WHERE outcome_30d = 'open_ghosted_30d') AS open_ghosted_30d,
            QUANTILE_CONT(response_hours_30d, 0.50) AS resp_median_h,
            QUANTILE_CONT(response_hours_30d, 0.75) AS resp_p75_h,
            QUANTILE_CONT(diff_lines, 0.50) AS diff_median,
            QUANTILE_CONT(diff_lines, 0.75) AS diff_p75,
            QUANTILE_CONT(changed_files, 0.50) AS files_median,
            QUANTILE_CONT(changed_files, 0.75) AS files_p75
        FROM scoped_matured_prs
        GROUP BY scope_type, scope_key, tier, ym
        ORDER BY scope_type, scope_key, tier, ym;
        """
    ).fetchall()

    monthly_index: dict[tuple[str, str, str, str], tuple[Any, ...]] = {}
    for row in monthly_rows:
        monthly_index[(row[0], row[1], row[2], row[3])] = row[4:]

    baseline_months = [m for m in complete_months if "2022-01" <= m <= "2023-12"]
    recent_months = complete_months[-6:] if len(complete_months) >= 6 else list(complete_months)

    con.execute("CREATE TABLE baseline_months_tbl (ym VARCHAR PRIMARY KEY);")
    if baseline_months:
        con.executemany("INSERT INTO baseline_months_tbl VALUES (?);", [(m,) for m in baseline_months])
    con.execute("CREATE TABLE recent_months_tbl (ym VARCHAR PRIMARY KEY);")
    if recent_months:
        con.executemany("INSERT INTO recent_months_tbl VALUES (?);", [(m,) for m in recent_months])

    def query_period_kpis(months_table: str, n_months: int) -> dict[tuple[str, str, str], dict[str, Any]]:
        if n_months == 0:
            return {}
        rows = con.execute(
            f"""
            SELECT
                s.scope_type,
                s.scope_key,
                s.tier,
                COUNT(*) AS total_prs,
                COUNT(*) * 1.0 / {n_months} AS avg_monthly_prs,
                COUNT(*) FILTER (WHERE s.outcome_30d = 'open_ghosted_30d') * 100.0 / NULLIF(COUNT(*), 0) AS ghosted_rate_pct,
                COUNT(*) FILTER (WHERE s.outcome_30d = 'merged_30d') * 100.0 / NULLIF(COUNT(*), 0) AS merged_rate_pct,
                QUANTILE_CONT(s.response_hours_30d, 0.50) AS median_response_h,
                QUANTILE_CONT(s.response_hours_30d, 0.75) AS p75_response_h,
                QUANTILE_CONT(s.diff_lines, 0.50) AS median_diff_lines,
                QUANTILE_CONT(s.changed_files, 0.50) AS median_changed_files
            FROM scoped_matured_prs s
            INNER JOIN {months_table} pm ON s.ym = pm.ym
            GROUP BY s.scope_type, s.scope_key, s.tier;
            """
        ).fetchall()
        out: dict[tuple[str, str, str], dict[str, Any]] = {}
        for r in rows:
            out[(r[0], r[1], r[2])] = {
                "months_count": n_months,
                "total_prs": int(r[3]),
                "avg_monthly_prs": round_or_none(r[4], 2),
                "ghosted_rate_pct": round_or_none(r[5], 2),
                "merged_rate_pct": round_or_none(r[6], 2),
                "median_response_h": round_or_none(r[7], 2),
                "p75_response_h": round_or_none(r[8], 2),
                "median_diff_lines": round_or_none(r[9], 1),
                "median_changed_files": round_or_none(r[10], 1),
            }
        return out

    baseline_kpis = query_period_kpis("baseline_months_tbl", len(baseline_months))
    recent_kpis = query_period_kpis("recent_months_tbl", len(recent_months))

    baseline_available = len(baseline_months) > 0
    recent_label = (
        f"{recent_months[0]} to {recent_months[-1]} ({len(recent_months)}m)"
        if recent_months
        else "N/A"
    )
    baseline_label = (
        f"{baseline_months[0]} to {baseline_months[-1]} ({len(baseline_months)}m)"
        if baseline_months
        else "2022–2023 (awaiting backfill)"
    )

    def build_scope_payload(scope_type: str, scope_key: str) -> dict[str, Any]:
        tiers_payload: dict[str, Any] = {}
        for tier in TIERS:
            counts: list[int] = []
            merged_c: list[int] = []
            closed_c: list[int] = []
            responded_c: list[int] = []
            ghosted_c: list[int] = []
            merged_pct: list[float | None] = []
            closed_pct: list[float | None] = []
            responded_pct: list[float | None] = []
            ghosted_pct: list[float | None] = []
            resp_med: list[float | None] = []
            resp_p75: list[float | None] = []
            diff_med: list[float | None] = []
            diff_p75: list[float | None] = []
            files_med: list[float | None] = []
            files_p75: list[float | None] = []

            for ym in complete_months:
                vals = monthly_index.get((scope_type, scope_key, tier, ym))
                if vals is None:
                    counts.append(0)
                    merged_c.append(0)
                    closed_c.append(0)
                    responded_c.append(0)
                    ghosted_c.append(0)
                    merged_pct.append(None)
                    closed_pct.append(None)
                    responded_pct.append(None)
                    ghosted_pct.append(None)
                    resp_med.append(None)
                    resp_p75.append(None)
                    diff_med.append(None)
                    diff_p75.append(None)
                    files_med.append(None)
                    files_p75.append(None)
                else:
                    n = int(vals[0])
                    m_cnt = int(vals[1])
                    c_cnt = int(vals[2])
                    r_cnt = int(vals[3])
                    g_cnt = int(vals[4])
                    counts.append(n)
                    merged_c.append(m_cnt)
                    closed_c.append(c_cnt)
                    responded_c.append(r_cnt)
                    ghosted_c.append(g_cnt)
                    if n > 0:
                        merged_pct.append(round(m_cnt * 100.0 / n, 2))
                        closed_pct.append(round(c_cnt * 100.0 / n, 2))
                        responded_pct.append(round(r_cnt * 100.0 / n, 2))
                        ghosted_pct.append(round(g_cnt * 100.0 / n, 2))
                    else:
                        merged_pct.append(None)
                        closed_pct.append(None)
                        responded_pct.append(None)
                        ghosted_pct.append(None)
                    resp_med.append(round_or_none(vals[5], 2))
                    resp_p75.append(round_or_none(vals[6], 2))
                    diff_med.append(round_or_none(vals[7], 1))
                    diff_p75.append(round_or_none(vals[8], 1))
                    files_med.append(round_or_none(vals[9], 1))
                    files_p75.append(round_or_none(vals[10], 1))

            empty_period = {
                "months_count": 0,
                "total_prs": 0,
                "avg_monthly_prs": 0.0 if len(recent_months) > 0 else None,
                "ghosted_rate_pct": None,
                "merged_rate_pct": None,
                "median_response_h": None,
                "p75_response_h": None,
                "median_diff_lines": None,
                "median_changed_files": None,
            }
            b_kpi = baseline_kpis.get((scope_type, scope_key, tier)) if baseline_available else None
            if baseline_available and b_kpi is None:
                b_kpi = {**empty_period, "months_count": len(baseline_months)}
            r_kpi = recent_kpis.get(
                (scope_type, scope_key, tier),
                {**empty_period, "months_count": len(recent_months)},
            )

            deltas = {
                "volume_pct_change": (
                    compute_kpi_delta(r_kpi["avg_monthly_prs"], b_kpi["avg_monthly_prs"], "pct_change")
                    if b_kpi
                    else None
                ),
                "ghosted_rate_pp_delta": (
                    compute_kpi_delta(r_kpi["ghosted_rate_pct"], b_kpi["ghosted_rate_pct"], "diff")
                    if b_kpi
                    else None
                ),
                "merged_rate_pp_delta": (
                    compute_kpi_delta(r_kpi["merged_rate_pct"], b_kpi["merged_rate_pct"], "diff")
                    if b_kpi
                    else None
                ),
                "median_response_h_delta": (
                    compute_kpi_delta(r_kpi["median_response_h"], b_kpi["median_response_h"], "diff")
                    if b_kpi
                    else None
                ),
                "median_diff_lines_pct_change": (
                    compute_kpi_delta(r_kpi["median_diff_lines"], b_kpi["median_diff_lines"], "pct_change")
                    if b_kpi
                    else None
                ),
                "median_diff_lines_delta": (
                    compute_kpi_delta(r_kpi["median_diff_lines"], b_kpi["median_diff_lines"], "diff")
                    if b_kpi
                    else None
                ),
            }

            tiers_payload[tier] = {
                "count": counts,
                "merged_30d": merged_c,
                "closed_unmerged_30d": closed_c,
                "open_responded_30d": responded_c,
                "open_ghosted_30d": ghosted_c,
                "merged_30d_pct": merged_pct,
                "closed_unmerged_30d_pct": closed_pct,
                "open_responded_30d_pct": responded_pct,
                "open_ghosted_30d_pct": ghosted_pct,
                "resp_median_h": resp_med,
                "resp_p75_h": resp_p75,
                "diff_median": diff_med,
                "diff_p75": diff_p75,
                "files_median": files_med,
                "files_p75": files_p75,
                "kpis": {
                    "baseline_available": baseline_available,
                    "baseline_label": baseline_label,
                    "recent_label": recent_label,
                    "baseline": b_kpi,
                    "recent": r_kpi,
                    "deltas": deltas,
                },
            }
        return {"tiers": tiers_payload}

    present_ecosystems = [
        eco
        for eco in ecosystem_order
        if any(repo_to_ecosystem.get(r) == eco for r in present_repos)
    ]
    ordered_present_repos = [r for r in cohort_repo_order if r in set(present_repos)]

    matured_audit = con.execute(
        """
        SELECT
            COUNT(*) AS total_matured,
            COUNT(*) FILTER (
                WHERE outcome_30d = 'closed_unmerged_30d'
                  AND clean_response_at IS NULL
                  AND closed_hours IS NOT NULL
                  AND closed_hours < (5.0 / 60.0)
            ) AS instant_unresponded_closes_under_5m
        FROM clean_prs c
        INNER JOIN matured_months m ON c.ym = m.ym
        WHERE c.is_matured_30d;
        """
    ).fetchone()
    total_matured_prs = int(matured_audit[0])
    instant_closes_5m = int(matured_audit[1])

    metrics_payload = {
        "metadata": {
            "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "last_updated_utc": last_updated_iso,
            "cohort_sync_watermark_utc": max_sync_iso,
            "maturity_cutoff_utc": maturity_cutoff_iso,
            "maturity_window_days": 30,
            "backfill_baseline_start": canonical_start_target,
            "configured_cohort_size": len(cohort_repo_order),
            "synced_repo_count": len(ordered_present_repos),
            "excluded_incomplete_repos": excluded_incomplete_repos,
            "ecosystems": present_ecosystems,
            "configured_ecosystems": ecosystem_order,
            "repos": [
                {"repo": r, "ecosystem": repo_to_ecosystem[r]}
                for r in ordered_present_repos
            ],
            "total_raw_prs_2022_plus": total_raw_prs,
            "excluded_bot_prs": excluded_bot_prs,
            "excluded_open_drafts": excluded_open_drafts,
            "total_matured_non_bot_prs": total_matured_prs,
            "instant_unresponded_closes_under_5m": instant_closes_5m,
            "dropped_incomplete_months": dropped_incomplete_months,
            "baseline_months": baseline_months,
            "recent_months": recent_months,
        },
        "months": complete_months,
        "overall": build_scope_payload("overall", "all"),
        "ecosystems": {
            eco: build_scope_payload("ecosystem", eco) for eco in present_ecosystems
        },
        "repos": {
            r: {
                "ecosystem": repo_to_ecosystem[r],
                **build_scope_payload("repo", r),
            }
            for r in ordered_present_repos
        },
    }

    write_json_atomic(METRICS_OUT_PATH, metrics_payload, indent=2 if args.pretty else None)

    # Generate human sanity-check sample: 10 random matured 2026 external PRs
    candidate_2026_external = con.execute(
        """
        SELECT
            repo,
            ecosystem,
            number,
            COALESCE(author_login, '<ghost>') AS author_login,
            author_association,
            contributor_tier,
            STRFTIME(created_at AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS created_at,
            STRFTIME(closed_at AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS closed_at,
            STRFTIME(merged_at AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS merged_at,
            state,
            is_draft,
            STRFTIME(clean_response_at AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS first_human_response_at,
            clean_responder AS first_human_responder,
            response_hours_30d,
            closed_hours,
            additions,
            deletions,
            diff_lines,
            changed_files,
            outcome_30d
        FROM clean_prs
        WHERE is_matured_30d
          AND contributor_tier = 'external'
          AND EXTRACT(YEAR FROM created_at AT TIME ZONE 'UTC') = 2026
        ORDER BY repo, number;
        """
    ).fetchall()

    rng = random.Random(20260101)
    sample_rows = (
        rng.sample(candidate_2026_external, k=min(10, len(candidate_2026_external)))
        if candidate_2026_external
        else []
    )

    def build_triage_note(outcome: str, resp_h: float | None, closed_h: float | None, assoc: str) -> str:
        notes: list[str] = []
        if outcome == "merged_30d" and assoc == "CONTRIBUTOR":
            notes.append("first merged PR in window (GitHub retroactively flipped authorAssociation to CONTRIBUTOR)")
        if outcome == "closed_unmerged_30d" and resp_h is None and closed_h is not None:
            if closed_h < (5.0 / 60.0):
                notes.append(f"instant unresponded close ({closed_h * 60.0:.1f}m: self-abort or automated policy gate)")
            else:
                notes.append("closed unmerged without non-author human comment")
        return "; ".join(notes) if notes else "standard 30d classification"

    sanity_records = [
        {
            "url": f"https://github.com/{r[0]}/pull/{r[2]}",
            "repo": r[0],
            "ecosystem": r[1],
            "number": int(r[2]),
            "author_login": r[3],
            "github_author_association": r[4],
            "contributor_tier": r[5],
            "outcome_30d": r[19],
            "response_hours_30d": round_or_none(r[13], 2),
            "closed_after_hours": round_or_none(r[14], 2),
            "first_human_responder": r[12],
            "first_human_response_at": r[11],
            "created_at": r[6],
            "closed_at": r[7],
            "merged_at": r[8],
            "current_state": r[9],
            "additions": int(r[15]),
            "deletions": int(r[16]),
            "diff_lines": int(r[17]),
            "changed_files": int(r[18]),
            "triage_note": build_triage_note(r[19], r[13], r[14], r[4]),
        }
        for r in sample_rows
    ]

    sanity_payload = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "maturity_cutoff_utc": maturity_cutoff_iso,
        "pool_size_2026_matured_external": len(candidate_2026_external),
        "sample_count": len(sanity_records),
        "samples": sanity_records,
    }
    write_json_atomic(SANITY_SAMPLE_PATH, sanity_payload, indent=2)

    size_kb = METRICS_OUT_PATH.stat().st_size / 1024.0
    print(
        "=== AGGREGATION SUMMARY ===\n"
        f"Completed repos aggregated:           {len(ordered_present_repos)} / {len(cohort_repo_order)} "
        f"(baseline target: {canonical_start_target})\n"
        f"Excluded incomplete/mismatched repos: {excluded_incomplete_repos}\n"
        f"Cohort sync watermark (UTC):          {max_sync_iso}\n"
        f"30-day maturity cutoff (UTC):         {maturity_cutoff_iso}\n"
        f"Complete matured months ({len(complete_months)}):         "
        f"{complete_months[0] if complete_months else 'N/A'} .. {complete_months[-1] if complete_months else 'N/A'}\n"
        f"Dropped incomplete trailing months:   {dropped_incomplete_months}\n"
        f"Raw PRs (2022+) / Bot / Open-Draft:   {total_raw_prs} / {excluded_bot_prs} / {excluded_open_drafts}\n"
        f"Matured non-bot PRs analyzed:         {total_matured_prs} "
        f"(incl. {instant_closes_5m} unresponded <5m closes)\n"
        f"Sanity sample written:                {SANITY_SAMPLE_PATH.relative_to(ROOT_DIR)} "
        f"({len(sanity_records)} PRs from pool of {len(candidate_2026_external)})\n"
        f"Dashboard payload written:            {METRICS_OUT_PATH.relative_to(ROOT_DIR)} ({size_kb:.1f} KB)",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
