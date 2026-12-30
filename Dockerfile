FROM apache/airflow:3.4.1-python3.12

# Our code, and where Python should look for it
COPY pipeline.py local_warehouse.py fake_api.py /opt/airflow/src/
COPY dags/ /opt/airflow/dags/
ENV PYTHONPATH=/opt/airflow/src

# Created here so the volume mounted on it belongs to the airflow user
RUN mkdir -p /opt/airflow/data
