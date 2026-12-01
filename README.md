# OSS PR Triage Tracker (2022–Present)

An open-source, strictly **$0-forever**, self-updating empirical observatory testing whether open-source maintainers are experiencing measurable review strain from external / AI-era pull requests since 2022.

Everything runs inside a single public GitHub repository using free GitHub Actions Linux runners, the **GitHub GraphQL API**, compact per-repository **Parquet** storage, an in-memory **DuckDB** SQL aggregation pipeline, and static **GitHub Pages** (`docs/`) powered by plain HTML/CSS/JS and Apache ECharts.

---

## Architecture & Repository Layout

```text
.
├── .github/workflows/
│   ├── backfill.yml          # Manual workflow_dispatch, resumable by repo slice
│   └── weekly-update.yml     # Weekly cron (Sundays 04:00 UTC) -> incremental sync + Pages deploy
├── config/
│   ├── repos.json            # Fixed cohort of 50 flagship OSS repos across 6 ecosystems
│   └── bots.json             # Bot Actor typenames, suffix/prefix patterns & explicit CI accounts
├── scripts/
│   ├── fetch_prs.py          # Resumable GitHub GraphQL fetcher -> data/repos/*.parquet
│   └── aggregate.py          # DuckDB SQL pipeline -> docs/data/metrics.json & sanity_sample.json
├── data/
│   ├── repos/                # ZSTD-compressed Parquet file per repo (e.g., fastapi__fastapi.parquet)
│   ├── state.json            # Per-repo sync watermarks & resumable backfill cursors
│   └── sanity_sample.json    # 10 random matured 2026 external PRs for human audit
├── docs/                     # Static GitHub Pages root (no frontend build step)
│   ├── index.html            # Dark-slate & warm-amber editorial ECharts dashboard
│   └── data/
│       └── metrics.json      # Pre-aggregated monthly + ecosystem + per-repo series & KPIs
└── requirements.txt          # Minimal Python dependencies: httpx, pyarrow, duckdb
```

---

## Methodology

### 1. Fixed 50-Repo Pre-2022 Cohort (`config/repos.json`)
To avoid **denominator drift** and survivorship bias, the cohort is fixed to **50 public OSS repositories** across 6 ecosystems (`Python`, `JavaScript/TypeScript`, `Systems (Rust/Go/C++)`, `Cloud & Infra`, `AI/ML & Data`, and `Apps & DevTools`) that:
- Existed and maintained active PR workflows well before `2022-01-01`.
- Merge pull requests natively through GitHub (`MERGED` state). Mirror-only repositories or projects that land PRs exclusively via external CLI scripts/Gerrit without marking GitHub PRs as `MERGED` (e.g., `golang/go`, `apache/spark`) are excluded so `merged_30d` vs. `closed_unmerged_30d` classifications remain accurate across the entire 2022–present window.

### 2. Dual-Layer Bot Exclusion (`config/bots.json`)
Automated PRs and automated triage comments are stripped using two layers:
1. **GraphQL `Actor.__typename` inspection:** Every `Bot` and `Mannequin` actor is automatically identified even when GraphQL omits the `[bot]` suffix from `Actor.login`.
2. **Explicit pattern & account rules (`config/bots.json`):** Catches User-account CI/CLA/merge bots (e.g., `k8s-ci-robot`, `rustbot`, `bors`, `miss-islington`, `codecov-commenter`, `cla-assistant`, `-bot`, `-robot`, `[bot]`).

Bot accounts are excluded both as **PR authors** and when computing **`first_human_response_at`** across PR reviews and comments.

### 3. Draft Exclusion
Pull requests that remain unsubmitted drafts (`isDraft = true AND state = 'OPEN'`) are excluded from triage metrics (with exact excluded counts recorded in `docs/data/metrics.json`).

### 4. Point-in-Time Contributor Tier Segmentation
GitHub's GraphQL `authorAssociation` field is evaluated retroactively at query time: when a first-time contributor's PR merges into the default branch, GitHub flips `authorAssociation` on that PR from `NONE` to `CONTRIBUTOR` (which would bias naive `NONE` merge rates toward 0%). To eliminate retroactive survivorship bias, `scripts/aggregate.py` combines `authorAssociation` with per-author `MIN(merged_at)` history:
- **`insider`** (`Maintainers / Insiders`): `MEMBER`, `COLLABORATOR`, `OWNER`
- **`external`** (`External / First-Time`): Non-insiders with **zero prior merged PRs** in the repository at `createdAt` (`first_merged_at IS NULL` with `NONE`/`FIRST_TIME*`, or `createdAt <= first_merged_at`)
- **`returning`** (`Returning Contributors`): Non-insiders who already landed an earlier merged PR strictly before `createdAt` (`createdAt > first_merged_at`), or `CONTRIBUTOR`s whose merges predated the `2022-01-01` study horizon

### 5. Fixed 30-Day Maturity Window & Denominator-Drift Isolation
Comparing a 2-day-old PR from this week against a PR from 2022 introduces severe right-censoring bias. To guarantee an apples-to-apples longitudinal series:
- Repositories whose initial backfill is still in progress (`backfill_complete != true`) are skipped by `incremental` runs and isolated from cohort/ecosystem aggregations until completed.
- Only pull requests with `createdAt <= cohort_sync_watermark - INTERVAL 30 DAYS` inside **complete matured calendar months** enter the monthly time series and KPI comparisons.
- Every matured PR is classified into **4 mutually exclusive outcomes at `t = createdAt + 30 days`**:
  1. `merged_30d`: `mergedAt IS NOT NULL AND mergedAt <= createdAt + 30 days`
  2. `closed_unmerged_30d`: `mergedAt IS NULL AND closedAt IS NOT NULL AND closedAt <= createdAt + 30 days`
  3. `open_responded_30d`: Still open at `+30d`, and received a non-author, non-bot human review or comment `<= createdAt + 30 days`
  4. `open_ghosted_30d`: Still open at `+30d`, with zero human response within 30 days (`first_human_response_at IS NULL OR first_human_response_at > createdAt + 30 days`)

---

## Known Caveats & Measurement Boundaries

1. **Left-boundary burn-in for pre-2022 contributors:** If an external contributor merged a PR prior to `2022-01-01` and then merged *another* PR in early 2022, their first post-2022 merged PR appears as `first_merged_at` within the 2022+ window (whereas pre-2022 contributors who did *not* merge post-2022 are identified via `authorAssociation = 'CONTRIBUTOR'`). Promoted maintainers (`MEMBER`/`COLLABORATOR`) reflect current membership.
2. **Two-stage review/comment window (`first: 10` -> `first: 60`):** Bulk pages fetch `reviews(first: 10)` and `comments(first: 10)` to keep GraphQL cost at `1–2 points` per page. Whenever a non-bot PR has >10 items saturated by bot/self comments with no human responder in the top 10, `fetch_prs.py` automatically issues a batched `first: 60` expansion query so human reviews beyond position 10 are still captured.
3. **Deleted GitHub accounts (`author: null`):** Deleted PR authors (`@ghost`) have `author = null` and are preserved as human PRs with `author_login = NULL`. Comments/reviews from deleted accounts (`author = null`) are conservatively ignored as candidate responders because `commenter != pr_author` cannot be verified across anonymous `@ghost` actors.
4. **Instant unresponded closes (`<5m`):** Self-aborted PRs or automated policy-gate closes within 5 minutes of creation remain in `closed_unmerged_30d` (preserving exact outcome completeness) and are audited separately via `instant_unresponded_closes_under_5m` in `metrics.json`.

---

## Local Reproduction & Operations

### 1. Install Dependencies
```bash
python3 -m pip install -r requirements.txt
```

### 2. Run a Targeted Dry Run (e.g., 2 Repos, Last 90 Days)
Export `GH_PAT` or `GITHUB_TOKEN` (or sign in locally via `gh auth login`), then run:
```bash
python3 scripts/fetch_prs.py \
  --mode backfill \
  --start-date 2026-09-01 \
  --repos fastapi/fastapi,home-assistant/core \
  --force

python3 scripts/aggregate.py --pretty
```

### 3. Preview Dashboard Locally
```bash
python3 -m http.server 8000 --directory docs
```

### 4. Full Cohort Backfill & Automated Weekly Refresh on GitHub
1. **(Optional) Higher Rate Limit Secret:** Standard `GITHUB_TOKEN` provides `1,000` GraphQL points/hour in Actions; adding a fine-grained or classic read-only `GH_PAT` repository secret raises the quota to `5,000` points/hour. Both work cleanly because `fetch_prs.py` checkpoints cursor state when `remaining < 100`.
2. **Enable GitHub Pages:** In repository **Settings → Pages**, set **Build and deployment → Source** to **GitHub Actions**.
3. **Trigger Backfill Batches:** In **Actions → Backfill Cohort PR Telemetry**, dispatch slices `0:10`, `10:20`, `20:30`, `30:40`, and `40:50` with `start_date = 2022-01-01`.
4. **Weekly Auto-Update:** `.github/workflows/weekly-update.yml` runs automatically every Sunday at `04:00 UTC` (`--mode incremental --lookback-days 45`), recomputes `docs/data/metrics.json`, commits any changes, and deploys GitHub Pages.
