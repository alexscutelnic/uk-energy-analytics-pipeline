# UK Energy Analytics Pipeline

![CI](https://github.com/alexscutelnic/uk-energy-analytics-pipeline/actions/workflows/ci.yml/badge.svg)

An end-to-end analytics engineering pipeline built on public UK energy and weather data. It ingests half-hourly grid carbon intensity and hourly weather with **Dagster**, lands it in **BigQuery**, and models it in layers with **dbt**. **GitHub Actions** runs the tests on every push.

The pipeline answers two questions:

1. **When is British electricity cleanest?**
2. **How accurate is National Grid's carbon intensity forecast?**

---

## Key findings

Data covers **1 August 2025 to 17 December 2026** (504 days, ~24,000 half-hourly carbon readings and ~60,000 hourly weather readings).

**1. The cleanest time to use electricity flips between seasons.**

| Season | Cleanest hours (UK time) | Avg gCO₂/kWh | Dirtiest hours | Avg gCO₂/kWh |
|---|---|---|---|---|
| Winter | 1–3am | 106–109 | 4–6pm | 165–169 |
| Spring | 11am–1pm | 80–82 | 6–8pm | 142–146 |
| Summer | 12–2pm | 83–85 | 7–9pm | 158–163 |
| Autumn | 1–3am | 110–111 | 5–7pm | 156–161 |

In winter the cleanest hours are in the middle of the night, when demand is lowest. In spring and summer they move to midday, when solar output is strongest. The evening peak is the dirtiest time in every season. On a winter evening at 5pm the grid is in the "low" or "very low" carbon band only 4–9% of the time.

**2. Wind is the strongest weather signal.** Correlation with actual carbon intensity: wind speed **−0.59**, temperature **−0.13**, cloud cover **~0**. Cloud shows almost no relationship overall because solar only matters in daylight, and night-time readings dilute the effect.

**3. Forecast errors cluster around demand ramps, not at night.** The least accurate hours are 5–6am, 4–5pm and 10pm (mean absolute error ~12–14 gCO₂/kWh, roughly 10% of typical intensity). The forecast tends to come in too low while demand rises and too high as it falls.

*These are associations, not causal claims. Seasons combine data from different years.*

---

## Architecture

```mermaid
flowchart LR
    A["Carbon Intensity API<br/>half-hourly, national"] --> D1["Dagster asset<br/>carbon_intensity_raw"]
    B["Open-Meteo Archive API<br/>hourly, 5 UK cities"] --> D2["Dagster asset<br/>weather_raw"]
    D1 --> R["BigQuery raw<br/>append-only"]
    D2 --> R
    R --> S["dbt staging<br/>dedup, rename, standardise"]
    S --> I["dbt intermediate<br/>reconcile grain, join"]
    I --> M["dbt marts<br/>fact table + analysis marts"]
    T["dbt tests"] -.-> S
    T -.-> I
    T -.-> M
    CI["GitHub Actions<br/>ruff + dbt build"] -.-> T
```

| Layer | Tool | Purpose |
|---|---|---|
| Orchestration | Dagster | Daily-partitioned assets, retries, backfills |
| Warehouse | Google BigQuery (EU) | Raw, staging and mart datasets per environment |
| Transformation | dbt Core + dbt_utils | Layered models, tests, documentation |
| Language | Python 3.12, managed with uv | Ingestion code, pinned dependencies |
| CI | GitHub Actions + Ruff | Lint and full `dbt build` on every push |

---

## Data sources

| Source | Grain | Notes |
|---|---|---|
| [National Grid Carbon Intensity API](https://carbonintensity.org.uk/) (archive endpoint) | Half-hourly, Great Britain | UTC timestamps; forecast and actual gCO₂/kWh plus an intensity band |
| [Open-Meteo Historical Weather API](https://open-meteo.com/) | Hourly, per city | London, Manchester, Birmingham, Glasgow, Brighton. Temperature, wind speed, cloud cover, precipitation. Model reanalysis snapped to the nearest grid cell, not station observations |

---

## Data model

| Model | Layer | Grain |
|---|---|---|
| `raw_dev.carbon_intensity` | Raw | One row per reading per ingestion run (append-only) |
| `raw_dev.weather` | Raw | One row per city per hour per ingestion run (append-only) |
| `stg_carbon_intensity` | Staging | One row per half-hour |
| `stg_weather` | Staging | One row per city per hour |
| `int_weather_hourly_national` | Intermediate | One row per hour (average of five cities) |
| `int_carbon_weather_half_hourly` | Intermediate | One row per half-hour, with the weather of the hour it falls in |
| `fct_carbon_intensity_half_hourly` | Mart | One row per half-hour, with UK local time attributes and forecast error |
| `agg_carbon_by_hour_season` | Mart | One row per season and local hour |
| `agg_forecast_accuracy_monthly_hourly` | Mart | One row per month and local hour |

---

## Design decisions

**Partitioned, software-defined assets.** Each Dagster asset is partitioned by day. The same code that produces one day backfilled the full history, any single day can be re-run without touching the rest, and Dagster shows exactly which days exist and which failed.

**Append-only raw, deduplicated staging.** Raw tables are never overwritten. Staging keeps one row per natural key, choosing the most recent ingestion. Re-running a partition is therefore always safe, and if the source corrects data later, re-pulling those days updates every downstream layer with no manual fixes.

**Strict on identity, tolerant on measurements.** Timestamps define a record, so ingestion fails loudly if they are missing. Measurement fields use tolerant parsing: the Carbon Intensity API sometimes omits the `forecast` field entirely, and those readings land as `NULL` instead of failing the load or being silently dropped.

**Clean partition boundaries.** The archive endpoint returns one reading from the previous day at the start of each window. Ingestion filters on the period start date, so each partition owns exactly its own readings.

**UTC until the marts.** All ingestion and staging stays in UTC, so every day has exactly 48 half-hours. Conversion to UK local time happens only in the marts, where "8am" and "evening peak" need to mean what people experience.

**Reconcile grain before joining.** Carbon is half-hourly and national; weather is hourly and per city. Joining directly would repeat each carbon reading five times. Weather is first averaged to one national row per hour, then joined to each half-hour it covers. Carbon is the measure being analysed, so it keeps its native grain; weather is not interpolated.

**Store additive parts in aggregates.** The forecast-accuracy mart stores sums and counts alongside averages, so anyone re-aggregating (for example, accuracy by month only) can compute it correctly instead of averaging averages.

**One schema rule for every environment.** A custom `generate_schema_name` macro routes each layer to the right dataset: `_dev` locally, `_ci` in GitHub Actions, and unsuffixed names in production.

---

## Testing and CI

22 dbt tests run on every build:

- **Grain:** uniqueness of natural keys at every layer, including composite keys on weather and the aggregate marts
- **Completeness:** every day has exactly 48 half-hours; every weather hour includes all five cities
- **Validity:** accepted values for intensity bands, cities and seasons; sensible ranges for temperature and hour of day
- **Severity:** the known missing actuals (see below) raise a warning, not an error, so a source-side outage stays visible without blocking the pipeline

The tests catch silent data loss as well as duplicates. Reintroducing a wrong deduplication key on purpose left the staging uniqueness tests passing, but the five-city completeness check failed and dbt skipped every downstream mart.

**CI:** every push runs Ruff on the Python code, then a full `dbt build` against isolated `staging_ci` and `marts_ci` datasets, so CI never touches development data.

---

## Known data issues

| Issue | Handling |
|---|---|
| 17 half-hours on 11 August 2025 (UK time) have no forecast in the source | Stored as `NULL`; excluded from forecast accuracy |
| 44 half-hours on 12–13 December 2026 have no actual value (upstream outage) | Stored as `NULL`; warning-level test; re-pulling those partitions will pick up any later correction |
| Weather is an unweighted average of five cities | Reasonable national proxy; population weighting is a possible improvement |

---

## Running it yourself

**Prerequisites:** Python 3.12, [uv](https://docs.astral.sh/uv/), a GCP project with BigQuery datasets in the EU region (`raw_dev`, `staging_dev`, `marts_dev`), and a service account with *BigQuery Data Editor* and *BigQuery Job User*.

```bash
git clone https://github.com/alexscutelnic/uk-energy-analytics-pipeline.git
cd uk-energy-analytics-pipeline
uv sync
```

Create a `.env` file at the repo root (never commit it):

```
GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account-key.json
GCP_PROJECT_ID=your-project-id
DAGSTER_HOME=/path/to/dagster-home
```

Create `~/.dbt/profiles.yml` with a `uk_energy` profile and a `dev` target (see `ci/profiles.yml` for the shape; use `method: service-account` and `keyfile` locally). If you use your own GCP project, also update the `database` value in the two `_sources.yml` files.

Ingest data:

```bash
uv run dagster dev -m dagster_project.definitions
# open http://localhost:3000 and materialise a range of partitions for both assets
```

Transform and test:

```bash
uv run dbt deps --project-dir uk_energy
uv run dbt build --project-dir uk_energy
```

---

## Repository structure

```
├── dagster_project/
│   ├── definitions.py           # Dagster entry point
│   └── assets/
│       ├── carbon_intensity.py  # Carbon Intensity ingestion
│       └── weather.py           # Open-Meteo ingestion
├── uk_energy/                   # dbt project
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── macros/                  # schema routing
│   └── tests/                   # custom singular tests
├── ci/profiles.yml              # dbt connection used in CI
└── .github/workflows/ci.yml     # GitHub Actions workflow
```

---

## What I'd do next

- **Regional carbon intensity** for the 14 DNO regions, adding a region dimension and matching weather to the region it belongs to
- **Ofgem price cap data**, to link carbon and weather to what households pay
- **Scheduling and monitoring:** Dagster schedules, asset checks and dbt source freshness so the pipeline runs and alerts on its own
- **Workload Identity Federation** in CI instead of a stored service account key
- **Incremental models plus BigQuery partitioning and clustering** once data volume justifies it
- **A daylight flag** based on real sunrise and sunset times, to separate the solar and wind effects properly
- **A dashboard** on top of the marts

---

*Built by Alex Scutelnic as a portfolio project.*
