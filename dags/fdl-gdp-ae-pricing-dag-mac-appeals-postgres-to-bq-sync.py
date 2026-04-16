#!/usr/bin/env python
# coding: utf-8
# Author: Abhishek Teli
# Description: MAC Appeals PostgreSQL to BigQuery Daily Sync DAG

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
from airflow.operators.bash_operator import BashOperator
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
import logging
from airflow.utils.email import send_email
from airflow.exceptions import AirflowSkipException
import tempfile
import subprocess
import pandas as pd
import json
import requests
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery, storage
from datetime import datetime, timedelta

from google.cloud import bigquery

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

DEFAULT_SCHEDULE_INTERVAL = None  # Fallback; resolved via BigQuery control table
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
    DEFAULT_SCHEDULE_INTERVAL = "0 4 * * *"

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"
    email_list = RECIPIENT_EMAILS
    DEFAULT_SCHEDULE_INTERVAL = "0 4 * * *"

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

work_sync = "mac_appeal.mac_appeals_sync_postgres_to_bq"
projConf = "algo.projConf_algo"
sysConf = "sndbx.fdp_env"
DAG_TAGS = [f"tenant:{TENANT}", "owner:abhishek.teli@cvshealth.com", "mac-appeals", "data-load"]
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-mac-appeals-postgres-to-bq"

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


def resolve_schedule_interval(dag_id: str, default_cron: str = None) -> str:
    """
    Fetch the active cron expression for the DAG from the BigQuery control table.
    Returns default_cron if lookup fails, or None if the DAG should remain manual.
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


def send_success_notification(**context):
    """Send email notification on successful sync"""
    from airflow.utils.email import send_email
    from google.cloud import bigquery
    
    current_time = datetime.today().strftime('%Y-%m-%d %H:%M:%S')
    
    # Initialize BigQuery client with impersonated credentials
    # This allows Airflow to query BigQuery tables by impersonating the service account
    client = get_imper_cred()
    logging.info(f"BigQuery client initialized with impersonated credentials for: {resource_sa}")
    
    stats = {}
    tables_synced = [
        "appeal_drug", "appeal_pharmacy", "appeal_user", "appeal_drug_price_snapshot", "appeals",
        "appeal_ai_recommendation", "appeal_assignment", "appeal_feedback",
        "appeal_invoice_file_location", "appeal_timeline", "appeal_transaction_details",
        "appeal_override", "appeal_override_history", "appeal_transaction_history",
        "appeal_rules", "appeal_rules_history", "appeal_rule_scope", "appeal_assignment_rules", 
        "appeal_state", "appeal_type"
    ]
    
    total_rows = 0
    table_details = []
    
    for table in tables_synced:
        try:
            query = f"""
                SELECT COUNT(*) as count 
                FROM `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_{table}`
                WHERE DATE(synced_at) = CURRENT_DATE()
            """
            result = list(client.query(query).result())
            count = result[0].count if result else 0
            total_rows += count
            table_details.append((table, count))
        except Exception as e:
            logging.warning(f"Could not get count for {table}: {e}")
            table_details.append((table, 0))
    
    # Format table details HTML
    table_rows_html = ""
    for table, count in table_details:
        table_rows_html += f"""
            <tr>
                <td>{table}</td>
                <td style="text-align: right; font-weight: bold;">{count:,}</td>
            </tr>
        """
    
    subject = f"MAC Appeals PostgreSQL to BigQuery Sync - Completed Successfully - {env.upper()} - {current_time}"
    
    html_content = f"""
    <html>
    <head>
        <style>
            body {{ font-family: Arial, sans-serif; font-size: 14px; color: #333; }}
            .header {{ background-color: #28a745; color: white; padding: 20px; text-align: center; }}
            h1 {{ margin: 0; font-size: 24px; }}
            .content {{ padding: 20px; }}
            .stats-box {{ background-color: #f8f9fa; border-left: 4px solid #28a745; padding: 15px; margin: 20px 0; }}
            table {{ border-collapse: collapse; width: 100%; margin: 20px 0; }}
            th, td {{ border: 1px solid #ddd; padding: 12px; text-align: left; }}
            th {{ background-color: #007bff; color: white; }}
            .metric {{ font-size: 24px; font-weight: bold; color: #007bff; }}
            .footer {{ margin-top: 30px; padding-top: 20px; border-top: 1px solid #ddd; font-size: 12px; color: #666; }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>PostgreSQL to BigQuery Sync - Completed Successfully</h1>
            <p>Environment: {env.upper()} | {current_time}</p>
        </div>
        
        <div class="content">
            <h2>Sync Summary</h2>
            
            <div class="stats-box">
                <h3>Overall Statistics</h3>
                <p><strong>Tables Synced:</strong> <span class="metric">{len(tables_synced)}</span></p>
                <p><strong>Total Rows Synced:</strong> <span class="metric">{total_rows:,}</span></p>
                <p><strong>Sync Date:</strong> {datetime.today().strftime('%Y-%m-%d')}</p>
            </div>
            
            <h2>Table Details</h2>
            <table>
                <tr>
                    <th>Table Name</th>
                    <th style="text-align: right;">Rows Synced</th>
                </tr>
                {table_rows_html}
                <tr style="background-color: #f0f0f0; font-weight: bold;">
                    <td>TOTAL</td>
                    <td style="text-align: right;">{total_rows:,}</td>
                </tr>
            </table>
            
            <div class="footer">
                <p>This is an automated notification from the MAC Appeals PostgreSQL to BigQuery Daily Sync pipeline.</p>
                <p>For questions or issues, contact the Data Engineering team.</p>
            </div>
        </div>
    </body>
    </html>
    """
    
    send_email(to=email_list, subject=subject, html_content=html_content)
    logging.info("✓ Success email sent")


def start():
    print("Starting PostgreSQL to BigQuery sync...")


def end():
    print("PostgreSQL to BigQuery sync completed successfully!")


# Resolve schedule interval using control table (fallback to default if provided)
schedule_interval = resolve_schedule_interval(DAG_ID, DEFAULT_SCHEDULE_INTERVAL)


# ============================================================================
# DATAPROC JOB CONFIGURATIONS
# ============================================================================

mac_appeals_sync_postgres_to_bq = {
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
            f"--work={work_sync}",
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
# DAG DEFINITION
# ============================================================================

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 11, 11),
    'email': email_list,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
}

with models.DAG(
    DAG_ID,
    schedule_interval=schedule_interval,
    on_success_callback=custom_callable_func,
    on_failure_callback=custom_callable_func,
    default_args=default_args,
    tags=DAG_TAGS
) as dag:
    
    # Start task
    start_task = PythonOperator(
        dag=dag,
        task_id="start",
        python_callable=start
    )
    
    # End task
    end_task = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )
    
    # Create Dataproc cluster (external trigger)
    create_dataproc_cluster = TriggerDagRunOperator(
        task_id='create_dataproc_cluster',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        poke_interval=60,
        conf={"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param": "2.1.20-ubuntu20"}
    )
    
    # Task: Sync PostgreSQL to BigQuery
    sync_postgres_to_bq_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_sync_postgres_to_bq',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_sync_postgres_to_bq
    )
    
    # Task: Send success notification
    send_success_email_task = PythonOperator(
        task_id='send_success_notification',
        python_callable=send_success_notification,
        provide_context=True
    )
    
    # Task dependencies
    start_task >> create_dataproc_cluster >> sync_postgres_to_bq_task >> send_success_email_task >> end_task

