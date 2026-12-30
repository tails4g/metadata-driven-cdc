from datetime import datetime
from airflow import DAG
from airflow.models.param import Param
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

with DAG(
    dag_id="mdm_to_silver_cdc_dag",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    params={"business_day": Param("", type="string", description="Leave blank for scheduled run date, or enter YYYY-MM-DD")},
    tags=["cdc", "databricks", "portfolio"],
) as dag:

    run_phone_cdc = DatabricksRunNowOperator(
        task_id="extract_phone_cdc",
        databricks_conn_id="databricks_default",
        job_name="[dev drive4sd] MDM_CDC_Engine_Job",
        # Uses your custom business_day if entered in UI, otherwise automatically uses Airflow's run date ({{ ds }})
        job_parameters={"business_day": "{{ params.business_day if params.business_day else ds }}"},
    )