import datetime
from airflow import models
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocDeleteClusterOperator,
    DataprocSubmitJobOperator,
)

# ---- Configuración general ----
PROJECT_ID = models.Variable.get("gcp_project")
REGION = "us-central1"
ZONE = models.Variable.get("gce_zone", default_var=None)  # opcional
CLUSTER_NAME = "composer-tutorial-cluster-{{ ds_nodash }}"

# Script y argumentos del job
WORDCOUNT_PYSPARK = "gs://handy-muse-468321-b3-data/wordcount.py"
INPUT_FILE = "gs://handy-muse-468321-b3-data/romeoandjuliet.txt"

# Definición del job PySpark para Dataproc
PYSPARK_JOB = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pyspark_job": {
        "main_python_file_uri": WORDCOUNT_PYSPARK,
        "args": [INPUT_FILE],
    },
}

# Start date "ayer" y args por defecto
yesterday = datetime.datetime.combine(
    datetime.datetime.today() - datetime.timedelta(days=1),
    datetime.datetime.min.time(),
)

default_args = {
    "start_date": yesterday,
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=5),
    "project_id": PROJECT_ID,
}

# gce_cluster_config opcional según haya ZONE
GCE_CONFIG = {"zone_uri": ZONE} if ZONE else {}

with models.DAG(
    dag_id="composer_hadoop_tutorial",
    schedule_interval=datetime.timedelta(days=1),
    default_args=default_args,
    catchup=False,
) as dag:

    # ---- Crear clúster Dataproc (single-node, SIN workers) ----
    create_dataproc_cluster = DataprocCreateClusterOperator(
        task_id="create_dataproc_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        cluster_config={
            "gce_cluster_config": GCE_CONFIG,
            "software_config": {
                "image_version": "2.0",
                "properties": {
                    # Clúster de un solo nodo (sin workers)
                    "dataproc:dataproc.allow.zero.workers": "true",
                },
            },
            "master_config": {
                "num_instances": 1,
                "machine_type_uri": "e2-standard-2",
                "disk_config": {
                    "boot_disk_type": "pd-standard",  # o 'pd-balanced'
                    "boot_disk_size_gb": 100,         # ajusta si necesitas
                },
            },
            # IMPORTANTE: NO incluir worker_config ni secondary_worker_config
        },
    )

    # ---- Enviar job PySpark ----
    run_dataproc_pyspark = DataprocSubmitJobOperator(
        task_id="run_dataproc_pyspark",
        project_id=PROJECT_ID,
        region=REGION,
        job=PYSPARK_JOB,
    )

    # ---- Borrar clúster siempre, falle o no el job ----
    delete_dataproc_cluster = DataprocDeleteClusterOperator(
        task_id="delete_dataproc_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    create_dataproc_cluster >> run_dataproc_pyspark >> delete_dataproc_cluster
