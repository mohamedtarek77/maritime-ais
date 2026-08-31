# Custom Airflow image: this project's transformation (dbt) and ML code is
# baked in directly, so the DAG runs everything it needs with no external
# mount and no manual `pip install` step — this container is self-contained.
FROM apache/airflow:2.9.3-python3.11

USER airflow

# dbt + the ML stack, installed alongside Airflow's own dependencies.
# (If this exact combination ever conflicts with Airflow's own pinned
# dependencies, install these in a dedicated venv inside the image instead —
# a known trade-off of the "one image does everything" approach used here for
# a portfolio-scale project.)
RUN pip install --no-cache-dir \
    dbt-core==1.8.2 \
    dbt-postgres==1.8.2 \
    pandas==2.2.2 \
    scikit-learn==1.5.1

# Bake in the project's transformation + ML code and this DAG.
COPY --chown=airflow:root dbt_project/ /opt/airflow/project/dbt_project/
COPY --chown=airflow:root ml/ /opt/airflow/project/ml/
COPY --chown=airflow:root airflow/dags/ /opt/airflow/dags/
COPY --chown=airflow:root airflow/docker_entrypoint.sh /opt/airflow/docker_entrypoint.sh

USER root
RUN chmod +x /opt/airflow/docker_entrypoint.sh
USER airflow

ENTRYPOINT ["/opt/airflow/docker_entrypoint.sh"]
