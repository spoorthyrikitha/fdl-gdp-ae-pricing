#!/usr/bin/env python
# coding: utf-8
# Author: Santosh Kumar Pottumuthu
# Description: MAC Appeals QC Portal Sync Report
#              Compares decisioned appeals in AgentIQ (PostgreSQL) against
#              live status in PharmacyPortal (SQL Server) and emails report.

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
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
import logging
from airflow.utils.email import send_email
from google.cloud import bigquery
import google.auth
from google.auth import impersonated_credentials
import pandas as pd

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

DEFAULT_SCHEDULE_INTERVAL = None  # Trigger-only by default for DEV
schedule_interval = None  # Will be resolved via BigQuery schedule config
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
    "HrishikeshSanjay.Pawar@CVSHealth.com",
    "yvelisse.anderson2@cvshealth.com",
    "marijana.milanovicfurundzic@cvshealth.com",
    "boris.lyubomirsky@cvshealth.com",
    "priti.singh2@cvshealth.com",
    "divya.pentareddy@cvshealth.com"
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
    DEFAULT_SCHEDULE_INTERVAL = "0 12 * * *"  # 6 AM daily (after 2 AM midnight sync)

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
    DEFAULT_SCHEDULE_INTERVAL = "0 12 * * *"  # 6 AM daily (after 2 AM midnight sync)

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
# WORK MODULE (PySpark Job)
# ============================================================================

work = "mac_appeal.mac_appeals_qc_portal_sync"

# Configurations
projConf = "mac_appeal.projConf_mac_appeal"
sysConf = "sndbx.fdp_env"  # Framework auto-prepends sndbx/production based on env

# ============================================================================
# DAG METADATA
# ============================================================================

DAG_TAGS = [f"tenant:{TENANT}", "owner:santoshkumar.pottumuthu@cvshealth.com", "mac-appeals", "qc-portal-sync"]
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-mac-appeals-qc-portal-sync"

# ============================================================================
# PROCESS CONFIGURATION
# ============================================================================

lob = 'Caremark'
product = 'MAC_APPEALS'
process_name = 'MAC_APPEALS_QC_PORTAL_SYNC'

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
    Returns None if the DAG should remain trigger-only, or default_cron if lookup fails.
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
            logging.info(f"Cron expression for DAG {dag_id} disabled via schedule config table ({cron}); the DAG will remain trigger-based.")
            return None
        logging.info(f"No schedule override found for DAG {dag_id}; using default '{default_cron}'")
    except Exception as exc:
        logging.warning(f"Failed to read schedule for DAG {dag_id} from {SCHEDULE_CONFIG_TABLE}: {exc}. Falling back to default '{default_cron}'")
    return default_cron


def send_inline_email(subject, body, context, files=None):
    """Send inline email notification with optional file attachments"""
    try:
        email_operator = EmailOperator(
            task_id='send_email_notification',
            to=email_list,
            subject=subject,
            html_content=body,
            files=files or []
        )
        email_operator.execute(context=context)
    except Exception as e:
        logging.error(f"Failed to send email: {e}")


# ============================================================================
# QC REPORT TABLES (written by PySpark job)
# ============================================================================
# Report table (TRUNCATE) - DAG reads this for email (always latest run only)
QC_REPORT_TABLE = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agent_iq_pharmacy_portal_sync_qc_report"
# History table (APPEND)  - mismatches accumulated for audit (not read by DAG)
# QC_HISTORY_TABLE = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agent_iq_pharmacy_portal_sync_qc_report_hist"


def send_qc_report_email(**context):
    """
    Read QC report from BigQuery (written by PySpark job) and send via email.
    The report table is TRUNCATE-loaded, so it always contains the latest run only.
    """
    logging.info(f"{'='*80}")
    logging.info(f"SENDING QC PORTAL SYNC REPORT EMAIL")
    logging.info(f"{'='*80}")

    client = get_imper_cred()

    # Include qc_run_at so we can derive the exact date the PySpark job used
    # for the Excel filename (avoids date mismatch on midnight boundary runs)
    query = f"""
        SELECT
            appeal_id,
            portal_status,
            sync_status,
            qc_run_at
        FROM `{QC_REPORT_TABLE}`
        ORDER BY
            CASE WHEN sync_status = 'Unsuccessful Sync' THEN 0 ELSE 1 END,
            appeal_id
    """
    logging.info(f"Reading QC report from: {QC_REPORT_TABLE}")
    report_df = client.query(query).to_dataframe()

    # Derive report date from PySpark job's run timestamp (single source of truth)
    if not report_df.empty:
        report_date_str = pd.to_datetime(report_df['qc_run_at'].iloc[0]).strftime('%Y-%m-%d')
    else:
        report_date_str = datetime.now().strftime('%Y-%m-%d')

    # Drop qc_run_at before rename (not needed in email/Excel)
    report_df = report_df.drop(columns=['qc_run_at'], errors='ignore')

    report_df = report_df.rename(columns={
        'appeal_id': 'Appeal ID',
        'portal_status': 'Portal Status',
        'sync_status': 'Sync Status'
    })

    if report_df.empty:
        logging.warning("No QC report data found in BigQuery. No decisioned appeals in the last 3 days.")
        email_subject = f"ℹ️ AgentIQ QC Report – No Appeals to Verify [{env.upper()}] ({report_date_str})"
        email_body = f"""
        <html>
        <body style="font-family: Arial, sans-serif; font-size: 14px; color: #333; line-height: 1.6;">
            <p>Dear Team,</p>
            <p>The AgentIQ – NPP QC sync check for <b>{report_date_str}</b> found
            <b>no appeals decisioned in the last 3 days</b>. There is nothing to verify at this time.</p>
            <p style="margin-top: 20px; font-size: 12px; color: #888;">
                This is an automated QC report from the AgentIQ MAC Appeals pipeline.<br>
                Environment: {env.upper()}
            </p>
        </body>
        </html>
        """
        send_inline_email(email_subject, email_body, context)
        return

    total = len(report_df)
    mismatches = len(report_df[report_df['Sync Status'] != 'Success'])
    synced = total - mismatches

    logging.info(f"QC Report: Total={total}, Synced={synced}, Mismatches={mismatches}")

    # Download Excel from GCS (generated by PySpark job on Dataproc)
    from google.cloud import storage as gcs_storage
    xlsx_filename = f"AgentIQ-PharmacyPortal-Sync-{report_date_str}.xlsx"
    local_path = f"/tmp/{xlsx_filename}"

    gcs_bucket_name = f"fdl-gdp-ae-ent-cmk-{env}"
    gcs_object_path = f"macappeal/AgentIQ_NPP_Sync_QC_Report/{xlsx_filename}"
    storage_client = gcs_storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(gcs_bucket_name)
    blob = bucket.blob(gcs_object_path)
    blob.download_to_filename(local_path)
    logging.info(f"✓ Downloaded Excel from gs://{gcs_bucket_name}/{gcs_object_path}")

    try:
        if mismatches > 0:
            email_subject = (f"⚠️ AgentIQ QC Report – {mismatches} appeal(s) not synced to Portal "
                            f"[{env.upper()}] ({report_date_str})")
            status_line = f"Out of <b>{total}</b> appeals, <b>{mismatches}</b> have not synced."
        else:
            email_subject = (f"✅ AgentIQ QC Report – All appeals synced successfully "
                            f"[{env.upper()}] ({report_date_str})")
            status_line = f"All <b>{total}</b> appeals have synced successfully."

        email_body = f"""
        <html>
        <body style="font-family: Arial, sans-serif; font-size: 14px; color: #333; line-height: 1.6;">
            <p>Dear Team,</p>

            <p>The AgentIQ – NPP QC sync check for <b>{report_date_str}</b> is complete.
            We verified the appeals decided in AgentIQ over the last 3 days against their status in NPP.
            {status_line} Please see the attached report for details.</p>

            <p style="margin-top: 20px; font-size: 12px; color: #888;">
                Expected portal statuses after sync: <b>Pending Email (7)</b> or <b>Completed (12)</b>.<br>
                This is an automated QC report from the AgentIQ MAC Appeals pipeline.
            </p>

            <p style="margin-top: 10px; padding-top: 10px; border-top: 1px solid #ccc; font-size: 12px; color: #666;">
                Environment: {env.upper()}
            </p>
        </body>
        </html>
        """

        send_inline_email(email_subject, email_body, context, files=[local_path])
        logging.info(f"✓ QC report email sent to: {email_list} (with Excel: {xlsx_filename})")
    finally:
        # Always cleanup local file, even if email send fails
        if os.path.exists(local_path):
            os.remove(local_path)
            logging.info(f"✓ Cleaned up local file: {local_path}")


def send_failure_notification(**context):
    """
    Send failure email if the QC PySpark job fails.
    This DAG-level callback only fires on Airflow task failure.
    """
    current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    email_subject = f"❌ MAC Appeals QC Portal Sync - FAILED - {env.upper()} - {datetime.today().date()}"
    email_body = f"""
    <html>
    <body style="font-family: Arial, sans-serif; font-size: 14px; color: #333;">
        <h3 style="color: #dc3545; border-bottom: 2px solid #dc3545; padding-bottom: 10px;">
            MAC Appeals QC Portal Sync Report - FAILED
        </h3>
        <p>Dear Team,</p>
        <p>The QC Portal Sync report job has <strong style="color: red;">FAILED</strong>.</p>

        <h4>Environment Details</h4>
        <table style="border-collapse: collapse; margin: 10px 0;">
            <tr><td style="padding: 5px; font-weight: bold;">Environment:</td><td style="padding: 5px;">{env.upper()}</td></tr>
            <tr><td style="padding: 5px; font-weight: bold;">DAG ID:</td><td style="padding: 5px;">{DAG_ID}</td></tr>
            <tr><td style="padding: 5px; font-weight: bold;">Failed At:</td><td style="padding: 5px;">{current_time}</td></tr>
            <tr><td style="padding: 5px; font-weight: bold;">PySpark Job:</td><td style="padding: 5px;">mac_appeals_qc_portal_sync.py</td></tr>
        </table>

        <h4>What This Job Does</h4>
        <ol>
            <li>Queries PostgreSQL for appeals decisioned in AgentIQ (last 3 days)</li>
            <li>Queries SQL Server (PharmacyPortal) for live appeal status</li>
            <li>Compares statuses and identifies sync failures</li>
            <li>Stores QC report in BigQuery</li>
        </ol>

        <h4>Action Required</h4>
        <ul>
            <li>Check Dataproc job logs for the <code>mac_appeals_qc_portal_sync</code> task</li>
            <li>Verify PostgreSQL and SQL Server connectivity from the cluster</li>
            <li>Check BigQuery pass_keys table for valid credentials</li>
            <li>Re-trigger DAG after fixing the issue</li>
        </ul>

        <p style="margin-top: 20px; padding-top: 10px; border-top: 1px solid #ccc; font-size: 12px; color: #666;">
            This is an automated notification from the MAC Appeals QC Portal Sync Pipeline.<br>
            For assistance, please contact the Data Engineering team.
        </p>
    </body>
    </html>
    """
    send_inline_email(email_subject, email_body, context)


# ============================================================================
# PYSPARK JOB CONFIGURATION
# ============================================================================

mac_appeals_qc_portal_sync_job = {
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
            f"--work={work}",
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
    logging.info("MAC Appeals QC Portal Sync Report Pipeline Started")
    return "In start"


def end(**kwargs):
    logging.info("MAC Appeals QC Portal Sync Report Pipeline Completed")
    return "In end"


# Resolve schedule interval (trigger-only for DEV, 6 AM daily for TEST/PROD)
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
        task_id='create_dataproc_mac_appeals_qc_portal_sync',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        poke_interval=60,
        conf={"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param": "2.1.20-ubuntu20"}
    )

    # QC Portal Sync Report (PySpark Job)
    # - Queries PostgreSQL for decisioned appeals (last 3 days)
    # - Queries SQL Server for live PharmacyPortal status
    # - Compares and identifies sync mismatches
    # - Stores full report (success + mismatch) in BigQuery
    qc_portal_sync_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_qc_portal_sync',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_qc_portal_sync_job
    )

    # Send QC report email (reads report from BigQuery, builds HTML, sends via EmailOperator)
    send_qc_report_task = PythonOperator(
        task_id='send_qc_report_email',
        python_callable=send_qc_report_email,
        provide_context=True
    )

    # Send failure notification if PySpark job fails
    send_failure_email_task = PythonOperator(
        task_id='send_failure_notification',
        python_callable=send_failure_notification,
        provide_context=True,
        trigger_rule='one_failed'  # Only runs if upstream task fails
    )

# ============================================================================
# TASK DEPENDENCIES
# ============================================================================
#
# Pipeline Flow:
# 1. Start → Create Dataproc Cluster
#    #Check with Hrishi about cluster creation - reuse existing cluster?
# 2. Create Cluster → QC Portal Sync Report (PySpark)
#    - Connects to PostgreSQL: Gets appeals decisioned in last 3 days
#    - Connects to SQL Server: Gets live PharmacyPortal status
#    - Compares: Identifies mismatches (status ≠ Pending Email / Completed)
#    - Stores full report in BigQuery (agent_iq_pharmacy_portal_sync_qc_report_hist)
# 3. QC Sync (success) → Send QC Report Email → End
#    QC Sync (failure) → Send Failure Email
#
# Email Pattern (same as data-load DAG):
#   - PySpark job writes report to BigQuery
#   - DAG PythonOperator reads BQ, builds HTML, sends via EmailOperator
#   - Failure email sent separately if PySpark job crashes
#
# Schedule:
#   - DEV: Trigger-only (manual or via BigQuery schedule config)
#   - TEST/PROD: 6 AM daily (after midnight 2 AM sync completes)
#   - Override via BigQuery: dag_schedule_config table
# ============================================================================

start_task >> create_dataproc_cluster >> qc_portal_sync_task >> send_qc_report_task >> end_task
qc_portal_sync_task >> send_failure_email_task

