# ATP Tennis Lakehouse on Databricks

An end-to-end data engineering project that turns raw ATP match files (2017–2026) into an automated, tested, analytics-ready lakehouse on **Databricks**. It uses Delta Lake, Auto Loader, Lakeflow Declarative Pipelines, a medallion architecture, a star schema, data quality expectations and a scheduled Job.

**The question it answers:** who dominates each surface, how did the Big 3 era end, and what makes a big server?

![ATP Tennis dashboard](images/dashboard.png)

---

## Architecture

```mermaid
flowchart LR
    A[Raw CSVs<br/>Unity Catalog Volume] -->|Auto Loader<br/>incremental| B[Bronze<br/>streaming tables]
    B -->|clean, type,<br/>dedupe, expectations| C[Silver<br/>materialized views]
    C -->|star schema| D[Gold<br/>fact + 3 dimensions]
    D --> E[AI/BI Dashboard]
    J[Job: weekly, Mon 07:00<br/>retries + failure alert] -.runs.-> B
```

![Lakeflow pipeline graph](images/pipeline_graph.png)

| Layer | Tables | Rows | What happens |
|---|---|---|---|
| **Raw** | `raw_files` volume | 10 match files + players | CSVs land in a Unity Catalog Volume |
| **Bronze** | `bronze_matches`, `bronze_players` | 26,181 / 66,912 | Auto Loader ingests only new files, all columns kept as text, plus audit columns (`_source_file`, `_ingested_at`) |
| **Silver** | `silver_matches`, `silver_players` | 24,214 / 66,912 | Types cast with `try_cast`, dates parsed, names trimmed, match outcome labelled, Davis Cup removed, newest version of each match kept, quality rules applied |
| **Gold** | `gold_fact_match`, `gold_dim_player`, `gold_dim_tournament`, `gold_dim_date` | 24,214 / 729 / 603 / 3,652 | Star schema for analytics |

## Tech stack

Databricks (Free Edition, serverless) · Delta Lake · Unity Catalog (catalogs, schemas, volumes) · Auto Loader · Lakeflow Declarative Pipelines · PySpark · Spark SQL · Databricks Jobs · AI/BI Dashboards · Git folders + GitHub

---

## Data model (Gold star schema)

```mermaid
erDiagram
    gold_fact_match }o--|| gold_dim_player : "winner_id"
    gold_fact_match }o--|| gold_dim_player : "loser_id"
    gold_fact_match }o--|| gold_dim_tournament : "tourney_id"
    gold_fact_match }o--|| gold_dim_date : "date_key"
```

- **Grain:** one row per match.
- **Role-playing dimension:** `gold_dim_player` is joined twice, once as the winner and once as the loser.
- **Rankings and ages live in the fact table** because they change every match. Dimensions hold what describes a player or tournament.
- **`gold_dim_date`** is a full calendar (2017–2026), so periods with no matches show as zero instead of disappearing.
- Derived measures include `match_status` (completed / retired / walkover / default) and `is_upset`.

---

## Data quality

Six expectations on `silver_matches`, each with an action that fits the severity:

| Rule | Action | Result |
|---|---|---|
| Match key present (`tourney_id`, `match_num`) | **Fail** the pipeline | 0 violations |
| Both players present | **Drop** the row | 0 dropped |
| Tournament date present | **Drop** the row | 0 dropped |
| Known surface (Hard / Clay / Grass / Carpet) | Warn | 0 |
| Match length > 0 minutes | Warn | 59 |
| Completed match has serve stats | Warn | 234 |

**293 of 24,214 matches (1.2%) are flagged and kept.** Most are Roland Garros 2026 (118) and the Tokyo 2021 Olympics (64), which have results but no detailed stats in the source. They count towards win/loss analysis and are excluded from serve analysis.

Other checks: unique match keys (0 duplicates), referential integrity between matches and players, tournaments and dates (0 orphans), and name fixes for inconsistent spellings in the source (e.g. "Us Open" → "US Open").

---

## Key findings

**1. The changing of the guard.** The Big 3 (Djokovic, Nadal, Federer) won 23 of the 37 Grand Slams in the data (62%). From the 2024 Australian Open to Roland Garros 2026, Alcaraz and Sinner won 9 of 10.

**2. Who dominates each surface** (completed matches, minimum 30):

| Surface | #1 | #2 | #3 |
|---|---|---|---|
| Clay | Nadal 87.0% | Alcaraz 84.8% | Djokovic 79.3% |
| Grass | Djokovic 93.2% | Alcaraz 89.7% | Federer 86.4% |
| Hard | Federer 84.8% | Djokovic 84.4% | Sinner 82.8% |

Djokovic is the only player in the top 3 on every surface.

**3. Height drives aces.** The top 10 ace hitters average about 201 cm, led by Karlovic (22.1 aces per match) and Isner (21.4).

**4. A low ranking doesn't always mean an underdog.** Many of the biggest ranking-gap "upsets" are former top players returning from injury. Filtering out protected rankings and focusing on wins over top-10 players reveals true breakthroughs, such as Ben Shelton beating world No. 5 Casper Ruud as the world No. 229 (Cincinnati 2022).

---

## Design decisions

- **Streaming tables for Bronze, materialized views for Silver and Gold.** Bronze only ever appends new files. Silver and Gold are calculated from upstream tables and must stay in sync, including corrections to old data.
- **Append-only Bronze, deduplicated Silver.** Corrections arrive as new rows in Bronze, and Silver keeps the newest version of each match (`row_number()` over the match key, ordered by `_ingested_at`).
- **Incremental and idempotent.** Auto Loader tracks loaded files, so a rerun with no new files loads nothing. Unchanged tables are skipped.
- **Severity-based expectations.** Fail on broken identifiers, drop unusable rows, warn on real-world gaps.
- **Separate schemas.** `tennis` holds the step-by-step learning notebooks. `tennis_pipeline` holds the production pipeline output.
- **Weekly schedule in standard performance mode.** Most tournaments finish on Sunday, so the job runs Monday at 07:00 (Australia/Sydney). It runs unattended, so it doesn't need performance-optimized compute.

---

## Repository structure

```
atp-tennis-databricks-lakehouse/
├── notebooks/
│   ├── 01_setup_catalog      # schema + volume
│   ├── 02_bronze             # batch load into Delta
│   ├── 03_delta_practice     # MERGE, time travel, RESTORE, OPTIMIZE
│   ├── 04_silver             # cleaning, typing, integrity checks
│   ├── 05_gold               # star schema
│   ├── 06_autoloader         # incremental ingestion with checkpoints
│   ├── 07_quality_checks     # expectation breakdown (run by the Job)
│   └── 08_analysis           # SQL analysis behind the dashboard
├── atp_tennis_pipeline/
│   └── transformations/      # bronze.py, silver.py, gold.py (Lakeflow)
├── dashboards/               # AI/BI dashboard definition (.lvdash.json)
└── images/                   # README screenshots
```

The numbered notebooks show each technique step by step. The Lakeflow pipeline is the production version that brings them together.

## How to run

1. Create a Unity Catalog schema and volume (`notebooks/01_setup_catalog`).
2. Upload `atp_matches_YYYY.csv` files to `raw_files/matches/` and `atp_players.csv` to `raw_files/players/`.
3. Create a Lakeflow pipeline with `atp_tennis_pipeline/transformations/` as its source and `tennis_pipeline` as the default schema, then run it.
4. Optionally, create a Job that runs the pipeline and then `07_quality_checks`, and import the dashboard from `dashboards/`.

## Limitations

- 2026 data ends after Roland Garros, so the 2026 grass and hard-court seasons aren't included.
- Some matches have results but no detailed stats (see Data quality).
- Win percentages compare players over different parts of their careers within 2017–2026.

---

## Data source and licence

Match and player data compiled by **Jeff Sackmann / Tennis Abstract** and licensed under [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). Downloaded from the [tennis-sackmann-archive](https://github.com/Aneeshers/tennis-sackmann-archive) mirror. This is a non-commercial portfolio project, and the raw data isn't included in this repository.

## Author

**Ajay Sundar Ramanathan** · [LinkedIn](https://www.linkedin.com/in/ajay-sundar2909) · [GitHub](https://github.com/Ajay-Sundar)