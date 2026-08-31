#!/bin/bash
set -e

# dbt needs ~/.dbt/profiles.yml with real connection details. Generated here
# (at container START, not image build time) so it always reflects the actual
# POSTGRES_* environment variables docker-compose passes in — no hardcoded
# credentials baked into the image.
mkdir -p ~/.dbt
cat > ~/.dbt/profiles.yml << PROFILE
maritime_ais:
  target: dev
  outputs:
    dev:
      type: postgres
      host: ${POSTGRES_HOST:-postgres}
      port: ${POSTGRES_PORT:-5432}
      user: ${POSTGRES_USER:-ais_user}
      password: ${POSTGRES_PASSWORD:-ais_password}
      dbname: ${POSTGRES_DB:-maritime_ais}
      schema: public
      threads: 4
PROFILE

# `airflow standalone` bundles the webserver, scheduler, and triggerer in one
# process and auto-creates an admin user — the same convenience command used
# for local development, now just running inside a container instead of a venv.
exec airflow standalone
