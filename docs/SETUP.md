# Detailed Setup Guide

The main [README](../README.md) covers the fast path (`docker compose up -d --build`,
which runs the entire pipeline — including Airflow-scheduled dbt and ML runs — with no
manual steps). This file covers running pieces manually, real AIS data, Airflow details,
and one optional/advanced module (Spark).

---

## 1. Running components manually (instead of Docker)

Useful for hands-on debugging — you see each piece's logs in isolation.

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

docker compose up -d          # Kafka, Zookeeper, Postgres, Adminer only
python producer/ais_producer.py     # terminal 1
python consumer/consumer.py          # terminal 2
uvicorn api.main:app --reload --port 8000   # terminal 3
streamlit run dashboard/app.py       # terminal 4
```

You can mix modes: comment out a service in `docker-compose.yml` (e.g. `consumer`) to
run that one manually while the rest — including the always-running `airflow` service
— stays containerized.

**Rebuilding a single containerized service after a code change:**
```bash
docker compose up -d --build consumer
```

---

## 2. Using real AIS data (aisstream.io) instead of the simulator

`producer/aisstream_producer.py` connects to [aisstream.io](https://aisstream.io)'s free,
live AIS WebSocket feed and republishes real vessel position reports to the same Kafka
topic, in the exact JSON shape the simulator produces — the consumer, API, and dashboard
need zero changes to work with real data.

1. Sign up for a free API key at [aisstream.io](https://aisstream.io).
2. Add it to `.env`: `AISSTREAM_API_KEY=your_key_here`
3. Run instead of the simulator: `python producer/aisstream_producer.py`
   (or swap it into `docker-compose.yml`'s `producer` service)

It subscribes using the same bounding boxes as `ZONES_TO_SIMULATE` in `producer/config.py`.

**Real-data quirks worth knowing (not bugs):**
- Traffic is event-driven — quiet stretches are normal, especially for smaller zones.
- `nav_status` is the raw AIS numeric code (0-15), not a friendly string.
- The existing speed-range validation (0-60 knots) incidentally filters out AIS's
  "not available" placeholder value (102.3 knots).

---

## 3. Airflow — the project's orchestrator

`airflow/` is a custom Airflow image with this project's `dbt_project/` and `ml/` code
baked in directly (see `airflow/Dockerfile`), running as the `airflow` service in
`docker-compose.yml`. It starts automatically with the rest of the stack — no separate
install, no manual DAG un-pausing (`is_paused_upon_creation=False`).

**What it runs, every 3 minutes**, via the `ais_pipeline_transform_and_ml` DAG:
1. `run_dbt_models` — `dbt run --select marts`, refreshing `hourly_vessel_activity`.
2. `run_ml_anomaly_detection` — scores recent positions with Isolation Forest.
3. `data_quality_check` — placeholder for real checks (row counts, freshness, etc.).

**To view it:** open `http://localhost:8080`. Get the auto-generated admin password with:
```bash
docker compose logs airflow | grep -A1 "Login with username"
```

**To trigger a run manually** (outside the schedule): open the DAG in the UI and click
the ▶ Trigger DAG button, or:
```bash
docker compose exec airflow airflow dags trigger ais_pipeline_transform_and_ml
```

**To change the schedule:** edit `schedule_interval` in `airflow/dags/daily_aggregation_dag.py`
(currently `timedelta(minutes=3)` — deliberately frequent so a demo shows results fast;
a real deployment would likely use `@hourly` or `@daily`), then rebuild:
```bash
docker compose up -d --build airflow
```

**Why one Airflow image runs both dbt and ML** (instead of separate containers per job):
at this project's scale, one moderately-sized image is simpler to build, version, and
reason about than three coordinating services — Airflow itself is already the thing
providing scheduling, retries, and dependency ordering between the two jobs.

**Running dbt or the ML model as a one-off**, outside Airflow (e.g. for local development):
```bash
pip install -r requirements.txt
python ml/dark_vessel_isolation_forest.py          # single ML scoring pass

mkdir -p ~/.dbt && cp dbt_project/profiles_example.yml ~/.dbt/profiles.yml
cd dbt_project && dbt run --select marts           # single dbt run
```

---

## 4. Advanced: Spark (optional, not part of the default pipeline)

`advanced/spark_consumer.py` is an alternative to `consumer/consumer.py`, built with
PySpark Structured Streaming instead of plain Python — same Kafka topic, same Postgres
tables, same validation and anomaly rules (imports `consumer/data_quality.py` and
`consumer/anomaly_detector.py` directly).

**Why it's not wired into docker-compose:** at this data volume (tens of vessels, one
message every few seconds), Spark isn't solving a real performance problem — running it
would add Java, a much larger container image, and `spark-submit` complexity for no
functional benefit. It's kept as a clearly-optional module specifically to demonstrate
Spark Structured Streaming skills, not because the pipeline needs it.

**To run it:**
```bash
java -version   # need Java 11 or 17
pip install -r advanced/requirements.txt
spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
    advanced/spark_consumer.py
```
Logs every 5 seconds: `[batch 3] wrote 15 positions, flagged 1 anomalies`.

**Known limitation:** only flags `SUDDEN_MANEUVER`, not `AIS_GAP` (gap detection needs a
periodic sweep that doesn't fit Structured Streaming's arrival-driven model).

---

## 5. Simulating multiple ports / zones

`producer/config.py` defines 20 named zones (bounding boxes) — Gulf ports, Rotterdam,
Hamburg, Aarhus, Gothenburg, and the world's busiest container ports. Edit
`ZONES_TO_SIMULATE` to narrow the demo:

```python
ZONES_TO_SIMULATE = ["rotterdam"]                     # Portbase-focused
ZONES_TO_SIMULATE = ["jebel_ali", "fujairah"]          # DP World-focused
```
Rebuild/restart the producer after changing this (`docker compose up -d --build producer`).
The dashboard's "Filter by port / zone" dropdown lets you narrow the live map to one
zone at a time.

**Migration note:** if you have an old Postgres volume without the `zone` column, or
from before the `airflow` database was added:
```sql
ALTER TABLE vessel_positions ADD COLUMN IF NOT EXISTS zone VARCHAR(50);
```
or just wipe it: `docker compose down -v && docker compose up -d --build`.

---

## 6. Viewing the data in Postgres

- **Adminer** (easiest): `http://localhost:8081` — server `postgres`, user `ais_user`,
  password `ais_password`, database `maritime_ais`.
- **psql in the container:** `docker exec -it $(docker ps -qf "name=postgres") psql -U ais_user -d maritime_ais`
- **psql from host:** `psql -h localhost -p 5432 -U ais_user -d maritime_ais`

---

## 7. CI details

`.github/workflows/ci.yml` runs all unit tests (anomaly rules, data quality, ML feature
engineering) on every push/PR — no Kafka, Postgres, Spark, or Airflow needed, since
those modules are pure functions or use synthetic data. Add the badge to your README
once pushed to GitHub:
```markdown
![CI](https://github.com/<your-username>/<your-repo>/actions/workflows/ci.yml/badge.svg)
```

---

## 8. Recording a demo video

1. (10s) One sentence on the problem.
2. (30s) `docker compose up -d --build` — one command, show all containers coming up
   (`docker ps`), including `airflow`.
3. (30s) Airflow UI: show `ais_pipeline_transform_and_ml` already running (unpaused),
   click into a completed run, show the three tasks green.
4. (40s) Dashboard: live map, then a dark-vessel event appearing in the anomalies panel
   (mix of rule-based and `ISOLATION_FOREST_ML` entries).
5. (30s) Adminer: raw tables, proving data really lands in Postgres — and that
   `hourly_vessel_activity` is refreshing on its own.
6. (10s) Close with the GitHub repo URL on screen.

Narrate in English if applying internationally.

---

## Troubleshooting quick reference

| Symptom | Likely cause |
|---|---|
| `Address already in use` on port 8000/8080 | Another process (often a Docker container) already holds the port — `docker ps` / `lsof -i :<port>` to find it |
| `ModuleNotFoundError: kafka.vendor.six.moves` | Use `kafka-python-ng`, not `kafka-python`, on Python 3.12 |
| `column "zone" does not exist` | Old Postgres volume predates the `zone` column — see migration note above |
| Consumer floods with `SUDDEN_MANEUVER` | Check `DARK_EVENT_PROBABILITY` in `producer/config.py` isn't set too high for your vessel count |
| `airflow` container keeps restarting | Check `docker compose logs airflow` — usually Postgres wasn't ready on first try; `restart: unless-stopped` retries automatically |
| Can't find the Airflow admin password | `docker compose logs airflow \| grep -A1 "Login with username"` |
