from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.dates import days_ago
from airflow.utils.email import send_email
from datetime import timedelta
import pendulum
import logging

logger = logging.getLogger(__name__)

def failure_alert(context):
    """
    Custom failure alert for Zendesk Normandy Provider sync DAG.
    Sends an HTML email with task details.
    """
    try:
        task_instance = context.get('task_instance')
        if not task_instance:
            raise ValueError("No task_instance in context")

        dag_id = task_instance.dag_id
        task_id = task_instance.task_id
        execution_date = context.get('execution_date')
        log_url = getattr(task_instance, 'log_url', 'Not available')
        try_number = getattr(task_instance, 'try_number', 1)

        exception = context.get('exception')
        if exception is None:
            exception = getattr(task_instance, 'exception', None)
        if exception is None:
            exception = getattr(task_instance, 'task', {}).get('exception', None)

        error_message = str(exception) if exception else "No exception captured"

        dag = context.get('dag')
        task = None
        script_name = "Unknown"

        if dag:
            try:
                task = dag.get_task(task_id)
                if task:
                    # Try to get script name from params first
                    if hasattr(task, 'params') and task.params and 'script_name' in task.params:
                        script_name = task.params['script_name']
                    # For SparkSubmitOperator, get from application path
                    elif isinstance(task, SparkSubmitOperator) and hasattr(task, 'application'):
                        script_name = task.application.split('/')[-1]  # Get filename
            except Exception as e:
                logger.error(f"Error getting task details: {str(e)}")
                script_name = f"Error: {str(e)}"

        try:
            exec_date_str = pendulum.instance(execution_date).to_iso8601_string() if execution_date else "Unknown"
        except Exception as e:
            exec_date_str = f"Error formatting date: {str(e)}"

        html_content = f"""
        <h2>❌ Normandy Provider to Zendesk Ingestion Data Process Failure</h2>
        <h3>Task Information</h3>
        <table border="0" cellpadding="6" cellspacing="0" style="border-collapse: collapse; border-top: 1px solid ccc;">
          <tr style="border-bottom: 1px solid ccc;"><td><b>DAG</b></td><td>{dag_id}</td></tr>
          <tr style="border-bottom: 1px solid ccc;"><td><b>Task</b></td><td>{task_id}</td></tr>
          <tr style="border-bottom: 1px solid ccc;"><td><b>Script</b></td><td>{script_name}</td></tr>
          <tr style="border-bottom: 1px solid ccc;"><td><b>Execution Time</b></td><td>{exec_date_str}</td></tr>
          <tr style="border-bottom: 1px solid ccc;"><td><b>Logs</b></td><td><a href="{log_url}">View Log</a></td></tr>
          <tr style="border-bottom: 1px solid ccc;"><td><b>Try</b></td><td>{try_number}</td></tr>
          <tr style="border-bottom: 1px solid ccc;"><td><b>Error</b></td><td><pre>{error_message}</pre></td></tr>
        </table>
        """

        subject = f"🚨 AIRFLOW TASK FAILED: {dag_id}.{task_id}"

        send_email(
            to=[
                "x@gmail.com",
                
            ],
            subject=subject,
            html_content=html_content
        )

    except Exception as e:
        try:
            send_email(
                to=[
                                  "x@gmail.com",

                ],
                subject="Airflow Normandy Provider to Zendesk Ingestion Data Process Failure Alert Error",
                html_content=f"""Failed to generate proper failure email. 
                                Original context: {str(context)}
                                Error: {str(e)}"""
            )
        except Exception as email_error:
            logger.error(f"Failed to send failure email: {str(email_error)}")


default_args = {
    'owner': 'airflow',
    'email_on_failure': False,
    'execution_timeout': timedelta(hours=4),
    'on_failure_callback': failure_alert
}

# Define DAG
dag = DAG(
    dag_id='normandy_to_zendesk_provider_ingestion_data_process',
    default_args=default_args,
    description='Sync Normandy Providers data to Zendesk - Create new users and update existing ones',
    schedule_interval='0 10 * * *',  # Daily 10:00 UTC = 4:00 PM BDT
    start_date=pendulum.datetime(2024, 12, 30, 10, 0, tz="UTC"),
    catchup=False,
)

# SparkSubmitOperator task
normandy_to_zendesk_provider_ingestion_data_process = SparkSubmitOperator(
    task_id='normandy_to_zendesk_provider_ingestion_data_process',
    application='/home/ubuntu/airflow/dags/extract/zendesk_etl/etl_normandy_to_zendesk_provider_ingestion_data_process.py',
    conn_id='spark_default',
    jars='/home/ubuntu/airflow/jars/sqljdbc42.jar',
    name='normandy-to-zendesk-provider-ingestion',
    verbose=True,
    application_args=[
        '--zendesk_user', '{{ conn.axai_zendesk.login }}',
        '--zendesk_password', '{{ conn.axai_zendesk.password }}',
        '--sqlserver_host', '{{ conn.axai_mssql_staging.host }}',
        '--sqlserver_port', '{{ conn.axai_mssql_staging.port }}',
        '--sqlserver_user', '{{ conn.axai_mssql_staging.login }}',
        '--sqlserver_password', '{{ conn.axai_mssql_staging.password }}',
        '--sqlserver_database', '{{ conn.axai_mssql_staging.schema }}',
    ],
    
    dag=dag,
    params={"script_name": "etl_normandy_to_zendesk_provider_ingestion_data_process.py"},
)

normandy_to_zendesk_provider_ingestion_data_process