from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import dag

# Kedro settings required to run your pipeline
env = "local"
pipeline_name = "__default__"
project_path = Path.cwd()
package_name = "spaceflights"
conf_source = "" or Path.cwd() / "conf"


# def _run_kedro_node(node_names=None, namespaces=None):
#     """Run a Kedro pipeline slice. Pass node_names for regular node groups or namespaces for namespace groups."""
#     configure_project(package_name)
#     with KedroSession.create(
#         project_path=project_path, env=env, conf_source=conf_source
#     ) as session:
#         if namespaces is not None:
#             session.run(pipeline_names=[pipeline_name], namespaces=namespaces)
#         else:
#             session.run(pipeline_names=[pipeline_name], node_names=node_names)

DOCKER_IMAGE = "docker.io/ruairiodonohoe/spaceflights:latest"
KEDRO_ENV = os.environ.get("KEDRO_ENV", "test")


def _run_kedro_node(node_name: str) -> KubernetesPodOperator:
    # Pod names must be lowercase letters, digits and "-" (no underscores).
    pod_name = node_name.replace("_", "-").lower()
    return KubernetesPodOperator(
        task_id=pod_name,
        name=pod_name,
        # No namespace=: with in_cluster=True the pod starts in Airflow's own
        # namespace (airflow-test / airflow-prod).
        image=DOCKER_IMAGE,
        cmds=["kedro"],
        arguments=["run", f"--env={KEDRO_ENV}", f"--nodes={node_name}"],
        in_cluster=True,  # Airflow runs inside the kind cluster
        get_logs=True,
        do_xcom_push=False,
        on_finish_action="delete_pod",  # replaces is_delete_operator_pod=True
        image_pull_policy="IfNotPresent",  # pinned tag, so no need to re-pull every run
    )


@dag(
    dag_id="spaceflights",
    start_date=datetime(2023, 1, 1),
    max_active_runs=3,
    schedule=None,
    catchup=False,
    default_args=dict(
        owner="airflow",
        depends_on_past=False,
        email_on_failure=False,
        email_on_retry=False,
        retries=1,
        retry_delay=timedelta(minutes=5),
    ),
)
def spaceflights():
    def create_confusion_matrix_adb01ae6():
        return _run_kedro_node(node_name="create_confusion_matrix__adb01ae6")

    def preprocess_companies_node():
        return _run_kedro_node(node_name="preprocess_companies_node")

    def preprocess_shuttles_node():
        return _run_kedro_node(node_name="preprocess_shuttles_node")

    def compare_passenger_capacity_exp_43c60170():
        return _run_kedro_node(node_name="compare_passenger_capacity_exp__43c60170")

    def compare_passenger_capacity_go_738187f2():
        return _run_kedro_node(node_name="compare_passenger_capacity_go__738187f2")

    def create_model_input_table_node():
        return _run_kedro_node(node_name="create_model_input_table_node")

    def split_data_node():
        return _run_kedro_node(node_name="split_data_node")

    def train_model_node():
        return _run_kedro_node(node_name="train_model_node")

    def evaluate_model_node():
        return _run_kedro_node(node_name="evaluate_model_node")

    tasks = {
        "create-confusion-matrix-adb01ae6": create_confusion_matrix_adb01ae6(),
        "preprocess-companies-node": preprocess_companies_node(),
        "preprocess-shuttles-node": preprocess_shuttles_node(),
        "compare-passenger-capacity-exp-43c60170": compare_passenger_capacity_exp_43c60170(),
        "compare-passenger-capacity-go-738187f2": compare_passenger_capacity_go_738187f2(),
        "create-model-input-table-node": create_model_input_table_node(),
        "split-data-node": split_data_node(),
        "train-model-node": train_model_node(),
        "evaluate-model-node": evaluate_model_node(),
    }
    (
        tasks["preprocess-shuttles-node"]
        >> tasks["compare-passenger-capacity-exp-43c60170"]
    )
    tasks["preprocess-shuttles-node"] >> tasks["compare-passenger-capacity-go-738187f2"]
    tasks["preprocess-companies-node"] >> tasks["create-model-input-table-node"]
    tasks["preprocess-shuttles-node"] >> tasks["create-model-input-table-node"]
    tasks["create-model-input-table-node"] >> tasks["split-data-node"]
    tasks["split-data-node"] >> tasks["train-model-node"]
    tasks["split-data-node"] >> tasks["evaluate-model-node"]
    tasks["train-model-node"] >> tasks["evaluate-model-node"]


spaceflights()
