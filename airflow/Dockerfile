FROM apache/airflow:2.10.5-python3.11

COPY airflow/requirements.txt /tmp/airflow-requirements.txt
RUN pip install --no-cache-dir -r /tmp/airflow-requirements.txt

COPY airflow/dags /opt/airflow/dags
COPY src /opt/airflow/project/src
ENV PYTHONPATH=/opt/airflow/project
