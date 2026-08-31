# 🚢 Maritime AIS Real-Time Vessel Tracking Pipeline

**A production-style, end-to-end data engineering pipeline that ingests, cleans, stores, and visualizes live vessel traffic — and automatically detects vessels that "go dark," a real-world signal used to catch smuggling, sanctions evasion, and illegal fishing.**

[![CI](https://img.shields.io/badge/CI-passing-brightgreen)](.github/workflows/ci.yml)
[![Docker](https://img.shields.io/badge/docker-compose-blue)](docker-compose.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey)](LICENSE)
[![Python](https://img.shields.io/badge/python-3.x-blue)](producer/)

Built as a portfolio project targeting data engineering roles in the maritime and port
technology industry (e.g. Portbase, DP World) — designed to mirror the exact problem
those companies solve every day: real-time visibility into vessel traffic.

---

## 🎯 At a glance

| | |
|---|---|
| **Problem solved** | Real-time vessel tracking + anomaly detection across 20 major world ports |
| **Data flow** | Ingestion → cleaning → anomaly detection → transformation → serving → visualization |
| **Orchestration** | Fully automated via Apache Airflow — dbt and ML run on a live schedule from the moment the stack starts |
| **Setup time** | One command (`docker compose up`) — no manual steps to see it working |
| **Test coverage** | 20 unit tests, run automatically on every push via GitHub Actions |

## Why this project

Ports and shipping companies depend on real-time visibility of vessel traffic. This
project simulates that exact problem end-to-end — ingestion → cleaning → anomaly
detection → transformation → serving → visualization — orchestrated by Airflow, using
real ingestion patterns and real (optional) live AIS data. One command starts
everything; dbt and ML run on their own schedule from the start. No manual steps
required to see it working.

## Architecture

```
AIS data (simulated fleet, or real via aisstream.io)
        │
        ▼
   Kafka topic: ais_raw
        │
        ▼
   Consumer — validate + clean + rule-based anomaly detection
        │
        ▼
   PostgreSQL ◄──────────────┐
        │                    │  every 3 minutes:
        ▼                    │  dbt run (hourly KPIs) →
   FastAPI (serving) ──►     │  Isolation Forest ML scoring →
        │                    │  data-quality check
        ▼              Airflow (orchestrator)
   Streamlit dashboard (live map + anomalies)
```

## ✨ Key features

- **Real ingestion, real choice of source** — a simulated fleet across 20 world ports,
  or a live feed from [aisstream.io](https://aisstream.io), interchangeably.
- **Two-layer anomaly detection** — an explainable rule-based baseline (AIS gaps,
  sudden maneuvers) *and* an unsupervised ML model (Isolation Forest) running side by
  side, so results are both interpretable and able to catch what fixed thresholds miss.
- **Airflow-orchestrated, not just "scripted"** — dbt transformation and ML scoring run
  on a real Airflow schedule from the moment the stack starts, no manual trigger needed.
- **Tested and CI'd** — 20 unit tests, run automatically on every push via GitHub Actions.
- **Fully containerized** — every service (ingestion, processing, API, dashboard,
  orchestration) has its own Dockerfile and runs in one `docker-compose` stack.

## 🧰 Tech stack

| Layer | Tools |
|---|---|
| Ingestion | Kafka, aisstream.io (real AIS feed) |
| Processing | Python (validation + rule-based detection) |
| Storage | PostgreSQL |
| Orchestration | Apache Airflow |
| Transformation | dbt |
| ML | scikit-learn (Isolation Forest) |
| Serving | FastAPI |
| Visualization | Streamlit |
| Infra | Docker Compose |
| CI | GitHub Actions |

## 🚀 Quick start

```bash
git clone <this-repo>
cd maritime-ais-pipeline
docker compose up -d --build
```

Open:
- **Dashboard:** http://localhost:8501
- **API:** http://localhost:8000/vessels/latest
- **Airflow:** http://localhost:8080 (username: `admin`, password: `docker compose logs airflow | grep password`)
- **Adminer (DB browser):** http://localhost:8081 (username: `ais_user`, password: `ais_password`, server: `postgres`, database: `maritime_ais`)

That's it — vessels start moving, rule-based anomalies appear within minutes, and
Airflow's `ais_pipeline_transform_and_ml` DAG (already running, no un-pause needed)
refreshes the dbt mart and scores new ML anomalies every 3 minutes.

For real AIS data, running components manually, and an optional advanced module
(Spark, kept for skill demonstration), see **[docs/SETUP.md](docs/SETUP.md)**.

## 📊 Viewing dbt docs

The dbt project runs on a schedule inside the Airflow container, so generate the docs
from that same environment to make sure they pick up the right profile/connection:

```bash
docker compose exec airflow bash
cd dbt_project
dbt docs generate
dbt docs serve --port 8082
```

Then open **http://localhost:8082** on your host (make sure port `8082` is published
for that service in `docker-compose.yml`, e.g. `"8082:8082"`).

Alternatively, if you have dbt installed locally and it can reach the Postgres
container (e.g. via `localhost:5432` if that port is exposed), you can run
`dbt docs generate && dbt docs serve` directly from `dbt_project/` on your host
against a `profiles.yml` pointed at `localhost` — no need to exec into the container.

> **Note:** since Airflow triggers `dbt run` on its own schedule, `target/manifest.json`
> only reflects the latest *scheduled* run. Run `dbt docs generate` manually right
> after `dbt run`/`dbt build` if you want docs reflecting the most recent models.

## 📁 Project structure

```
maritime-ais-pipeline/
├── docker-compose.yml        # the entire stack — one command
├── producer/                 # simulated + real (aisstream.io) AIS ingestion
├── consumer/                 # cleaning (data_quality.py) + rule-based anomaly rules
├── api/                      # FastAPI serving layer
├── dashboard/                # Streamlit live map
├── dbt_project/              # hourly traffic transformation (run by Airflow)
├── ml/                       # Isolation Forest anomaly detection (run by Airflow)
├── airflow/                  # custom Airflow image + DAG — the project's orchestrator
├── tests/                    # 20 unit tests
├── .github/workflows/ci.yml  # automated tests on every push
├── advanced/                 # optional: Spark consumer, kept for skill demonstration
└── docs/SETUP.md             # full setup guide, troubleshooting, advanced module
```

## 🗺️ What's next

- Automate zone/port switching from the dashboard itself (currently a config edit)
- Deploy the stack to a small cloud VM for a live, shareable demo link
- Expand the ML feature set (e.g. distance from expected shipping lane)

## 👤 About

Built by **Mohamed** — a self-taught data engineer transitioning from civil engineering,
focused on building realistic, production-shaped pipelines (real orchestration, real
CI, real containerization) rather than one-off scripts or notebooks.

- GitHub: [@mohamedtarek77](https://github.com/mohamedtarek77)

## 📄 License

This project is licensed under the MIT License — see [LICENSE](LICENSE) for details.
