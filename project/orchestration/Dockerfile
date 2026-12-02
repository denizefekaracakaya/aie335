# Airflow 3.4.0 (official image, Python 3.12) + an ISOLATED venv for the pipeline.
# The pipeline's pinned dependencies never mix with Airflow's own constraint set.
FROM apache/airflow:3.4.0-python3.12

COPY requirements/pipeline.txt /tmp/pipeline-requirements.txt
RUN mkdir -p /opt/airflow/db /opt/airflow/logs \
 && python -m venv /opt/airflow/cfpb-venv \
 && /opt/airflow/cfpb-venv/bin/pip install --no-cache-dir -r /tmp/pipeline-requirements.txt
# The pipeline source, SQL, configs and data are bind-mounted at /opt/project (docker-compose.yml),
# so code changes need no image rebuild; the DAG runs `python -m cfpb_pipeline` with PYTHONPATH=src.
