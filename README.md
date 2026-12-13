# 🚢 Maritime AIS: Real-Time Vessel Tracking & Anomaly Detection Pipeline

[![CI](https://github.com/mohamedtarek77/maritime-ais/actions/workflows/ci.yml/badge.svg)](https://github.com/mohamedtarek77/maritime-ais/actions/workflows/ci.yml)
![Docker](https://img.shields.io/badge/docker-compose-blue)
![Python](https://img.shields.io/badge/python-3.x-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey)

An end-to-end data engineering pipeline that ingests live vessel positions, cleans and stores them, and automatically flags vessels that **"go dark"**, a real-world signal used to catch smuggling, sanctions evasion and illegal fishing.
<<<<<<< HEAD

It is built around the problem port and logistics operators solve every day: **real-time visibility of vessel traffic.**

<!-- TODO: add a 30-60 second GIF of the dashboard (map moving + anomalies appearing), then uncomment:
![Dashboard demo](docs/img/dashboard.gif)
-->

<!-- TODO: once deployed / recorded, add the links here:
**[▶ Live demo](URL)** · **[3-minute walkthrough](URL)** · **[Design decisions](docs/DESIGN.md)**
-->
=======

It is built around the problem port and logistics operators solve every day: **real-time visibility of vessel traffic.**


>>>>>>> 4e0f2cd (v2)

## 🎯 At a glance

|                       |                                                                                            |
| --------------------- | ------------------------------------------------------------------------------------------ |
| **Problem**           | Real-time vessel tracking and anomaly detection across 20 major world ports                |
| **Data flow**         | Kafka → validation & cleaning → Postgres → dbt marts → ML scoring → API → dashboard        |
| **Anomaly detection** | Explainable rule-based layer (AIS gaps, sudden maneuvers) + Isolation Forest, side by side |
| **Orchestration**     | Airflow runs dbt and ML scoring every 3 minutes, no manual trigger needed                  |
| **Quality**           | 20 unit tests, run on every push with GitHub Actions                                       |
| **Setup**             | One command: `docker compose up -d --build`                                                |

## 🚀 Quick start

```bash
git clone https://github.com/mohamedtarek77/maritime-ais.git
cd maritime-ais
docker compose up -d --build
```

Then open:

- **Dashboard:** http://localhost:8501
- **API:** http://localhost:8000/vessels/latest
- **Airflow:** http://localhost:8080 (username: `admin`, password: run `docker compose logs airflow | grep password`)
- **Adminer (DB browser):** http://localhost:8081 (server: `postgres`, database: `maritime_ais`, username: `ais_user`, password: `ais_password`)

Vessels start moving and rule-based anomalies appear within minutes. Airflow's `ais_pipeline_transform_and_ml` DAG is already running (no un-pausing needed) and refreshes the dbt mart and scores new ML anomalies every 3 minutes.

> The credentials above are for local development only.

For real AIS data, running components manually, and the optional advanced module (Spark, kept for skill demonstration), see **[docs/SETUP.md](docs/SETUP.md)**.

## 💡 Why I built this

I'm a self-taught data engineer coming from civil engineering and construction. Ports, warehouses and logistics are where my site experience and data skills meet, so I built a pipeline that mirrors the real-time visibility problem those operators face, using production-shaped practices (real orchestration, CI and containerization) rather than one-off scripts or notebooks.

GitHub: [@mohamedtarek77](https://github.com/mohamedtarek77)

---

## 🏗️ Architecture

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

- **Real ingestion, real choice of source** — a simulated fleet across 20 world ports, or a live feed from [aisstream.io](https://aisstream.io), interchangeably.
- **Two-layer anomaly detection** — an explainable rule-based baseline (AIS gaps, sudden maneuvers) *and* an unsupervised ML model (Isolation Forest) running side by side, so results are both interpretable and able to catch what fixed thresholds miss.
- **Airflow-orchestrated, not just "scripted"** — dbt transformation and ML scoring run on a real Airflow schedule from the moment the stack starts, no manual trigger needed.
- **Tested and CI'd** — 20 unit tests, run automatically on every push via GitHub Actions.
- **Fully containerized** — every service (ingestion, processing, API, dashboard, orchestration) has its own Dockerfile and runs in one `docker compose` stack.

## 🧰 Tech stack

| Layer          | Tools                                      |
| -------------- | ------------------------------------------ |
| Ingestion      | Kafka, aisstream.io (real AIS feed)        |
| Processing     | Python (validation + rule-based detection) |
| Storage        | PostgreSQL                                 |
| Orchestration  | Apache Airflow                             |
| Transformation | dbt                                        |
| ML             | scikit-learn (Isolation Forest)            |
| Serving        | FastAPI                                    |
| Visualization  | Streamlit                                  |
| Infra          | Docker Compose                             |
| CI             | GitHub Actions                             |

## 📊 Viewing dbt docs

The dbt project runs on a schedule inside the Airflow container, so generate the docs from that same environment to make sure they pick up the right profile/connection:

```bash
docker compose exec airflow bash
cd dbt_project
dbt docs generate
dbt docs serve --port 8082
```

Then open **http://localhost:8082** on your host (make sure port `8082` is published for that service in `docker-compose.yml`, e.g. `"8082:8082"`).

Alternatively, if you have dbt installed locally and it can reach the Postgres container (e.g. via `localhost:5432` if that port is exposed), you can run `dbt docs generate && dbt docs serve` directly from `dbt_project/` on your host against a `profiles.yml` pointed at `localhost`, with no need to exec into the container.

> **Note:** since Airflow triggers `dbt run` on its own schedule, `target/manifest.json` only reflects the latest *scheduled* run. Run `dbt docs generate` manually right after `dbt run`/`dbt build` if you want docs reflecting the most recent models.

## 📁 Project structure

```
maritime-ais/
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

- Deploy the stack to a small cloud VM for a live, shareable demo link
- Evaluate the ML layer on injected anomalies (precision/recall for rules vs Isolation Forest)
- Add port-call detection and a port dwell-time / congestion mart in dbt
- Add dbt tests and an end-to-end integration test to CI
- Automate zone/port switching from the dashboard itself (currently a config edit)
- Expand the ML feature set (e.g. distance from expected shipping lane)

## 📄 License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.
