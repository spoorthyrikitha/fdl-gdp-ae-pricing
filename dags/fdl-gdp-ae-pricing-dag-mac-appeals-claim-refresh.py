#!/usr/bin/env python
# coding: utf-8
# Author: Hrishikesh Pawar
# Description: MAC Appeals Claim Refresh - Detect and apply EDP claim updates for pending appeals already loaded to AgentIQ

from datetime import datetime
import os
import sys
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator,
) 
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.dates import days_ago
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
import logging
from airflow.utils.email import send_email
from airflow.exceptions import AirflowSkipException
import pandas as pd
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery, storage
from datetime import datetime, timedelta

# ============================================================================
# TENANT & CLUSTER CONFIGURATION
# ============================================================================

TENANT = "fdl-gdp-ae"
CLUSTER_NM_PARAM = "agentiq-macappeal"
cluster_name = f"{TENANT}-{CLUSTER_NM_PARAM}-cluster"

# ============================================================================
# ENVIRONMENT CONFIGURATION
# ============================================================================

PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
GCP_ENV = PROJECT_ID.replace("anbc-", "")
SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-dev-share"
REGION = "us-east4"
DAG_REPO = f"fdl-gdp-ae-pricing"
BACKBONE_DAG_REPO = f"fdl-dataprocessing-framework"
env = "dev"
COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
LOB = 'ent'
compute_mtdt_identifier = f"{TENANT}-{LOB}"

# ============================================================================
# SERVICE ACCOUNTS & SECURITY
# ============================================================================

group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key = f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]

# ============================================================================
# SCHEDULING & NOTIFICATIONS
# ============================================================================

DEFAULT_SCHEDULE_INTERVAL = None
schedule_interval = None
RECIPIENT_EMAILS = [
    "Amey.Gupte@CVSHealth.com",
    "ManasaReddy.Netapalli@CVSHealth.com",
    "Abhishek.Teli@CVSHealth.com",
    "SantoshKumar.Pottumuthu@CVSHealth.com",
    "Swayambhu.Dhuri@CVSHealth.com",
    "UdayKiran.Penjarla@CVSHealth.com",
    "Vinothkumar.Bangarusamy@CVSHealth.com",
    "prabhu.bhaskaran@cvshealth.com",
    "Moorthy.Venkatraman@CVSHealth.com",
    "Anugraha.Ramachandran@CVSHealth.com",
    "Brendan.Garrett@CVSHealth.com",
    "Sina.Abhaee@CVSHealth.com",
    "James.Irving@aetna.com",
    "Kusum.SaiChowdary@CVSHealth.com",
    "HrishikeshSanjay.Pawar@CVSHealth.com"
]
email_list = RECIPIENT_EMAILS

# ============================================================================
# ENVIRONMENT-SPECIFIC OVERRIDES
# ============================================================================

if PROJECT_ID == "anbc-test":
    env = "test"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpq"
    resource_sa = f"gcent-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-test-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-test-share"
    email_list = RECIPIENT_EMAILS
    DEFAULT_SCHEDULE_INTERVAL = "0 15 * * *"

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-prod-share"
    email_list = RECIPIENT_EMAILS
    # Run daily at 4 PM UTC (after data-load's 1 PM / 6 PM runs)
    DEFAULT_SCHEDULE_INTERVAL = "0 21 * * *"

# ============================================================================
# DAG SCHEDULE CONTROL TABLE
# ============================================================================

SCHEDULE_CONFIG_TABLE = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.dag_schedule_config"

# ============================================================================
# BUCKET CONFIGURATION
# ============================================================================

CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}"
DATA_BUCKET = f"{TENANT}-ent-data-{env}"

# ============================================================================
# WORK MODULES (PySpark Jobs)
# ============================================================================

work0 = "mac_appeal.mac_appeals_claim_refresh"
work1 = "mac_appeal.mac_appeals_load_postgres"

projConf = "algo.projConf_algo"
sysConf = "sndbx.fdp_env"

# ============================================================================
# DAG METADATA
# ============================================================================

DAG_TAGS = [f"tenant:{TENANT}", "owner:hrishikeshsanjay.pawar@cvshealth.com", "mac-appeals", "claim-refresh"]
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-mac-appeals-claim-refresh"

# ============================================================================
# PROCESS CONFIGURATION
# ============================================================================

lob = 'Caremark'
product = 'MAC_APPEALS'
process_name = 'MAC_APPEALS_CLAIM_REFRESH'

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def get_imper_cred():
    """Get impersonated credentials for BigQuery/Storage"""
    credentials, project_id = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    target_credentials = impersonated_credentials.Credentials(
        source_credentials=credentials,
        target_principal=resource_sa,
        target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
        lifetime=500,
    )
    client = bigquery.Client(credentials=target_credentials, project=COMPUTE_PROJECT_ID)
    return client


def execute_query(client, query):
    """Execute BigQuery query"""
    try:
        results = client.query(query)
        return results
    except Exception as e:
        logging.error(f'Failed to Execute the query: {e}')
        raise


def resolve_schedule_interval(dag_id: str, default_cron: str = None) -> str:
    """
    Fetch the active cron expression for the DAG from the BigQuery control table.
    If no active record is found (or table unavailable), return the provided default.
    """
    try:
        client = get_imper_cred()
        query = f"""
            SELECT cron_expression
            FROM `{SCHEDULE_CONFIG_TABLE}`
            WHERE dag_id = @dag_id
              AND actv_flg IS TRUE
            LIMIT 1
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("dag_id", "STRING", dag_id)]
        )
        rows = list(client.query(query, job_config=job_config))
        if rows:
            cron = rows[0]["cron_expression"]
            if cron and cron.strip().lower() not in {"none", "manual", "trigger-only"}:
                logging.info(f"Using cron '{cron}' from schedule config table for DAG {dag_id}")
                return cron
            logging.info(f"Cron expression for DAG {dag_id} disabled via schedule config table ({cron}); running manually")
            return None
        logging.info(f"No schedule override found for DAG {dag_id}; using default '{default_cron}'")
    except Exception as exc:
        logging.warning(f"Failed to read schedule for DAG {dag_id} from {SCHEDULE_CONFIG_TABLE}: {exc}. Falling back to default '{default_cron}'")
    return default_cron


def send_inline_email(subject, body, context, files=None):
    """Send email notification"""
    if files is None:
        email_operator = EmailOperator(
            task_id='send_email_notification',
            to=email_list,
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id='send_email_notification',
            to=email_list,
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)


# ============================================================================
# TASK FUNCTIONS
# ============================================================================

def check_refresh_staging(**context):
    """
    Check if the claim refresh produced any records in the staging table.
    If zero records, send a 'no changes' email and skip remaining tasks.
    """
    client = get_imper_cred()

    staging_table = f"anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.v_agnt_iq_appls_stg"
    pending_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_claim_refresh_pending"
    changed_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_claim_refresh_changed"

    try:
        # Get staging record count
        stg_query = f"""
            SELECT
                COUNT(*) as record_count,
                COUNT(DISTINCT appeal_id) as unique_appeals
            FROM `{staging_table}`
        """
        stg_result = list(execute_query(client, stg_query).result())
        record_count = stg_result[0]['record_count']
        unique_appeals = stg_result[0]['unique_appeals']

        logging.info(f"✓ Staging table validation:")
        logging.info(f"  - Total records: {record_count}")
        logging.info(f"  - Unique appeals: {unique_appeals}")

        # Get pending and changed counts for reporting
        pending_count = 0
        status_changes = 0
        seq_changes = 0
        try:
            pending_result = list(client.query(f"SELECT COUNT(*) as cnt FROM `{pending_table}`").result())
            pending_count = pending_result[0]['cnt']
        except Exception:
            logging.warning("Could not read pending count from temp table")

        try:
            changed_result = list(client.query(f"""
                SELECT
                    COUNTIF(change_type = 'STATUS_CHANGE') as status_changes,
                    COUNTIF(change_type = 'SEQ_CHANGE') as seq_changes
                FROM `{changed_table}`
            """).result())
            status_changes = changed_result[0]['status_changes']
            seq_changes = changed_result[0]['seq_changes']
        except Exception:
            logging.warning("Could not read change stats from temp table")

        # Push to XCom for success email
        ti = context['task_instance']
        ti.xcom_push(key='staging_record_count', value=record_count)
        ti.xcom_push(key='staging_unique_appeals', value=unique_appeals)
        ti.xcom_push(key='pending_count', value=pending_count)
        ti.xcom_push(key='status_changes', value=status_changes)
        ti.xcom_push(key='seq_changes', value=seq_changes)

        if record_count == 0:
            logging.warning("No records in staging table after claim refresh")
            email_subject = f"MAC Appeals Claim Refresh - No Changes Detected - {env.upper()} - {datetime.today().date()}"
            email_body = f"""
            <html>
            <body style="font-family: Arial, sans-serif; font-size: 14px; color: #333;">
                <h3 style="color: #2196f3; border-bottom: 2px solid #2196f3; padding-bottom: 10px;">
                    MAC Appeals Claim Refresh - No Changes Detected
                </h3>
                <p>Dear Team,</p>
                <p>The MAC Appeals claim refresh process completed successfully. No claim changes were detected for pending appeals.</p>

                <h4>Refresh Summary:</h4>
                <table style="border-collapse: collapse; margin: 10px 0;">
                    <tr><td style="padding: 5px; font-weight: bold;">Environment:</td><td style="padding: 5px;">{env.upper()}</td></tr>
                    <tr><td style="padding: 5px; font-weight: bold;">Pending Appeals Checked:</td><td style="padding: 5px;">{pending_count}</td></tr>
                    <tr><td style="padding: 5px; font-weight: bold;">Claim Status Changes:</td><td style="padding: 5px;">0</td></tr>
                    <tr><td style="padding: 5px; font-weight: bold;">Claim Sequence Changes:</td><td style="padding: 5px;">0</td></tr>
                    <tr><td style="padding: 5px; font-weight: bold;">Records to Refresh:</td><td style="padding: 5px;">0</td></tr>
                </table>

                <p>No PostgreSQL updates were required. All pending appeals have up-to-date claim information.</p>

                <p style="margin-top: 20px; padding-top: 10px; border-top: 1px solid #ccc; font-size: 12px; color: #666;">
                    This is an automated notification from the MAC Appeals Claim Refresh Pipeline.<br>
                    <strong>Data Source:</strong> PostgreSQL (agent_iq) + EDP (v_phmcy_clm)<br>
                    For assistance, please contact the Data Engineering team.
                </p>
            </body>
            </html>
            """
            send_inline_email(email_subject, email_body, context)
            raise AirflowSkipException("No claim changes detected - skipping load")

        logging.info(f"✓ Staging data validation passed: {record_count} records found for refresh")

    except AirflowSkipException:
        raise
    except Exception as e:
        logging.error(f"Error checking staging data: {str(e)}")
        email_subject = f"MAC Appeals Claim Refresh: Staging Check Failed - {datetime.today().date()}"
        email_body = f"""
        <p>Hi Team,</p>
        <p><strong style="color: red;">Failed to check staging table after claim refresh!</strong></p>
        <p><strong>Error:</strong></p>
        <pre style="background-color: #ffebee; padding: 10px;">{str(e)}</pre>
        <p><strong>Details:</strong></p>
        <ul>
            <li>Environment: {env.upper()}</li>
            <li>Process: MAC Appeals Claim Refresh</li>
            <li>Staging Table: v_agnt_iq_appls_stg</li>
        </ul>
        """
        send_inline_email(email_subject, email_body, context)
        raise


def send_success_notification(**context):
    """Send success notification email with claim refresh summary"""
    ti = context['task_instance']
    record_count = ti.xcom_pull(task_ids='check_refresh_staging', key='staging_record_count') or 'N/A'
    unique_appeals = ti.xcom_pull(task_ids='check_refresh_staging', key='staging_unique_appeals') or 'N/A'
    pending_count = ti.xcom_pull(task_ids='check_refresh_staging', key='pending_count') or 'N/A'
    status_changes = ti.xcom_pull(task_ids='check_refresh_staging', key='status_changes') or 0
    seq_changes = ti.xcom_pull(task_ids='check_refresh_staging', key='seq_changes') or 0

    def fmt(value):
        if value == 'N/A':
            return value
        try:
            return f"{int(value):,}"
        except Exception:
            return str(value)

    db_display = {
        'dev': 'DEV (dsmart_dev)',
        'test': 'TEST (dsmart_test)',
        'prod': 'PROD (dsmart_prod)'
    }.get(env.lower(), f'{env.upper()}')

    email_subject = f"MAC Appeals Claim Refresh - Completed Successfully - {env.upper()} - {datetime.today().date()}"
    email_body = f"""
    <html>
    <head>
        <style>
            body {{ font-family: Arial, sans-serif; font-size: 14px; color: #333; }}
            h3 {{ color: #1565c0; border-bottom: 2px solid #1565c0; padding-bottom: 10px; }}
            table {{ border-collapse: collapse; width: 100%; margin: 10px 0; }}
            th, td {{ border: 1px solid #ddd; padding: 8px; text-align: left; }}
            th {{ background-color: #f8f9fa; font-weight: bold; }}
        </style>
    </head>
    <body>
        <h3>MAC Appeals Claim Refresh - Completed Successfully</h3>
        <p>Dear Team,</p>
        <p>The MAC Appeals claim refresh pipeline has completed successfully.
        Pending appeals were checked against EDP claim data, changes were detected and applied to PostgreSQL.</p>

        <h4>Execution Details</h4>
        <table>
            <tr><td><strong>Execution Date:</strong></td><td>{datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</td></tr>
            <tr><td><strong>Environment:</strong></td><td>{env.upper()}</td></tr>
            <tr><td><strong>Target PostgreSQL:</strong></td><td>{db_display}</td></tr>
            <tr><td><strong>EDP Source:</strong></td><td>v_phmcy_clm (partitioned on fill_dt)</td></tr>
        </table>

        <h4>Claim Change Detection Summary</h4>
        <table>
            <tr><td><strong>Pending Appeals Checked:</strong></td><td><strong>{fmt(pending_count)}</strong></td></tr>
            <tr><td><strong>Appeals with Changes:</strong></td><td><strong>{fmt(unique_appeals)}</strong></td></tr>
            <tr><td><strong>Claim Status Changes (CLM_STUS_CD):</strong></td><td><strong>{fmt(status_changes)}</strong></td></tr>
            <tr><td><strong>Claim Sequence Changes (CLM_SEQ_NBR):</strong></td><td><strong>{fmt(seq_changes)}</strong></td></tr>
            <tr><td><strong>Records Enriched &amp; Refreshed:</strong></td><td><strong>{fmt(record_count)}</strong></td></tr>
        </table>

        <h4>Completed Pipeline Tasks</h4>
        <ol>
            <li><strong>Claim Refresh:</strong> Queried PostgreSQL for pending appeals, detected claim changes via EDP, re-enriched with drug/pharmacy/pricing JOINs</li>
            <li><strong>Staging Validation:</strong> Verified enriched data in staging table</li>
            <li><strong>PostgreSQL Load:</strong> UPSERT refreshed appeal data into PostgreSQL</li>
        </ol>

        <h4>How It Works</h4>
        <ul>
            <li><strong>Source:</strong> Pending appeals from <code>agent_iq.appeal_transaction_details</code> (yesterday or prior)</li>
            <li><strong>Change Detection:</strong> Compared <code>CLM_STUS_CD</code> and <code>CLM_SEQ_NBR</code> against EDP <code>v_phmcy_clm</code></li>
            <li><strong>Enrichment:</strong> Full claim/drug/pharmacy/pricing JOINs (same as data-load pipeline)</li>
            <li><strong>Load Strategy:</strong> UPSERT (ON CONFLICT DO UPDATE) - updates existing records only</li>
        </ul>

        <p style="margin-top: 20px; padding: 15px; background-color: #e8f5e9; border-left: 4px solid #28a745;">
            <strong style="color: #28a745; font-size: 16px;">Claim refresh completed successfully</strong>
        </p>

        <p style="margin-top: 20px; padding-top: 10px; border-top: 1px solid #ccc; font-size: 12px; color: #666;">
            This is an automated notification from the MAC Appeals Claim Refresh Pipeline.<br>
            <strong>Data Flow:</strong> PostgreSQL (Pending Appeals) + EDP (v_phmcy_clm) &rarr; BigQuery Enrichment &rarr; PostgreSQL (UPSERT)<br>
            For assistance, please contact the Data Engineering team.
        </p>
    </body>
    </html>
    """
    send_inline_email(email_subject, email_body, context)


# ============================================================================
# DATAPROC JOB CONFIGURATIONS
# ============================================================================

mac_appeals_claim_refresh_job = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
        },
        "args": [
            f"--sysConf={sysConf}",
            f"--work={work0}",
            f"--projConf={projConf}",
            f"--tenant={TENANT}",
            f"--env={env}",
            f"--compute_mtdt_identifier={compute_mtdt_identifier}"
        ],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
            f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"
        ],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

mac_appeals_load_postgres_job = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
        },
        "args": [
            f"--sysConf={sysConf}",
            f"--work={work1}",
            f"--projConf={projConf}",
            f"--tenant={TENANT}",
            f"--env={env}",
            f"--compute_mtdt_identifier={compute_mtdt_identifier}"
        ],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
            f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"
        ],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

# ============================================================================
# START/END FUNCTIONS
# ============================================================================

def start(**kwargs):
    logging.info("MAC Appeals Claim Refresh Pipeline Started")
    return "In start"


def end(**kwargs):
    logging.info("MAC Appeals Claim Refresh Pipeline Completed")
    return "In end"


# Resolve schedule interval from BigQuery control table
schedule_interval = resolve_schedule_interval(DAG_ID, DEFAULT_SCHEDULE_INTERVAL)


# ============================================================================
# DAG DEFAULT ARGUMENTS
# ============================================================================

default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False
}

custom_email_operator.recipient_email_list = default_dag_args["email"]

# ============================================================================
# DAG DEFINITION
# ============================================================================

with models.DAG(
    DAG_ID,
    schedule_interval=schedule_interval,
    on_success_callback=custom_callable_func,
    on_failure_callback=custom_callable_func,
    default_args=default_dag_args,
    tags=DAG_TAGS,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
) as dag:

    start_task = PythonOperator(
        dag=dag,
        task_id="start",
        python_callable=start
    )

    end_task = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end,
        trigger_rule='all_done'
    )

    create_dataproc_cluster = TriggerDagRunOperator(
        task_id='create_dataproc_cluster',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        poke_interval=60,
        conf={"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param": "2.1.20-ubuntu20"}
    )

    # Task 1: Detect claim changes and re-enrich
    claim_refresh_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_claim_refresh',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_claim_refresh_job
    )

    # Task 2: Validate staging output (skip downstream if zero records)
    check_staging_task = PythonOperator(
        task_id='check_refresh_staging',
        python_callable=check_refresh_staging,
        provide_context=True
    )

    # Task 3: UPSERT refreshed data into PostgreSQL
    load_postgres_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_load_postgres',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_load_postgres_job
    )

    # Task 4: Send success notification with refresh statistics
    send_success_email_task = PythonOperator(
        task_id='send_success_notification',
        python_callable=send_success_notification,
        provide_context=True
    )

# ============================================================================
# TASK DEPENDENCIES
# ============================================================================
#
# Flow:
#   start → create_cluster → claim_refresh → check_staging
#     → load_postgres → send_email → end
#
# If check_staging finds 0 records, it raises AirflowSkipException which
# causes downstream tasks (capture_stats, load_postgres, send_email) to
# be skipped, and the DAG completes at end.
#
# Data Flow:
#   PostgreSQL (pending appeals)
#     → EDP v_phmcy_clm (change detection via fill_dt partition)
#     → BigQuery Enrichment (drug/pharmacy/pricing JOINs)
#     → PostgreSQL UPSERT (refresh stale claim data)
# ============================================================================

start_task >> create_dataproc_cluster >> claim_refresh_task >> check_staging_task
check_staging_task >> load_postgres_task >> send_success_email_task >> end_task
check_staging_task >> end_task
