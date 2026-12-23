"""
A small self-contained DAG for testing the pipeline end to end.
No external connections or extra packages needed.
"""

import pendulum
from airflow.sdk import dag, task


@dag(
    schedule=None,  # run manually from the UI
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["test"],
)
def hello_pipeline():

    @task
    def extract() -> list[int]:
        numbers = [3, 7, 12, 5]
        print(f"Extracted: {numbers}")
        return numbers

    @task
    def transform(numbers: list[int]) -> dict:
        summary = {"count": len(numbers), "total": sum(numbers), "max": max(numbers)}
        print(f"Summary: {summary}")
        return summary

    @task
    def load(summary: dict) -> None:
        print(
            f"Loaded {summary['count']} numbers: "
            f"total={summary['total']}, max={summary['max']}"
        )

    load(transform(extract()))


hello_pipeline()
