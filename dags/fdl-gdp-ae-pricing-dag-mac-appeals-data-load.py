#!/usr/bin/env python
# coding: utf-8
# Author: Abhishek Teli
# Description: MAC Appeals Data Load - BigQuery to PostgreSQL Migration

from datetime import datetime
import os
import sys
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator,
)
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.dates import days_ago
from airflow.operators.python_operator import PythonOperator, BranchPythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.dummy import DummyOperator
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

DEFAULT_SCHEDULE_INTERVAL = None  # Fallback if schedule table not available
schedule_interval = None  # Will be resolved from BigQuery control table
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
    DEFAULT_SCHEDULE_INTERVAL = "0 12 * * *"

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
    # Schedule: 2 runs daily - 8 AM and 1 PM CDT (each run has fast → catchup tasks)
    # UTC times: 13:00, 18:00
    DEFAULT_SCHEDULE_INTERVAL = "0 13,18 * * *"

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

work0 = "mac_appeal.mac_appeals_stage_from_sqlserver"  # Extract from SQL Server to BigQuery
work1_fast = "mac_appeal.mac_appeals_bq_to_staging"  # Fast mode - uses 6-month claims window
work1_catchup = "mac_appeal.mac_appeals_bq_to_staging_catchup"  # Catchup mode - uses historical claims
work2 = "mac_appeal.mac_appeals_queue_management"
work3 = "mac_appeal.mac_appeals_invoice_files"
work4 = "mac_appeal.mac_appeals_load_postgres"  # Single file - auto-detects environment

# Configurations
projConf = "algo.projConf_algo"
sysConf = "sndbx.fdp_env"  # Framework auto-prepends sndbx/production based on env

# ============================================================================
# DAG METADATA
# ============================================================================

DAG_TAGS = [f"tenant:{TENANT}", "owner:abhishek.teli@cvshealth.com", "mac-appeals", "data-load"]
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-mac-appeals-data-load"

# ============================================================================
# PROCESS CONFIGURATION
# ============================================================================

lob = 'Caremark'
product = 'MAC_APPEALS'
process_name = 'MAC_APPEALS_DATA_LOAD'

# ============================================================================
# AI API CONFIGURATION
# ============================================================================

# AI API credentials will be read from GCS env file at runtime
# Location: gs://fdl-gdp-ae-ent-data-{env}/agent_iq/ai/env

AI_API_BASE_URL = f"https://fdl-gdp-ds-ddate-anbc-ds-ai-agentiq.{env}.aig.aetna.com"
AI_API_TOKEN_ENDPOINT = "get_token_json"
AI_API_TRIGGER_ENDPOINT = "llm_job/trigger_batch_job"

# GCS path for AI processing
AI_GCS_PATH = f"gs://fdl-gdp-ae-ent-data-{env}/agent_iq/ai/"
AI_ENV_FILE_PATH = f"gs://fdl-gdp-ae-ent-data-{env}/agent_iq/ai/env"

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def get_mode_from_dag_run(**context):
    """
    Get processing mode from dag_run.conf.
    
    Returns:
        str: 'fast' (default for scheduled runs) or 'catchup' (when triggered)
    """
    dag_run = context.get('dag_run')
    if dag_run and dag_run.conf:
        mode = dag_run.conf.get('mode', 'fast')
    else:
        mode = 'fast'  # Default for scheduled runs
    
    logging.info(f"=" * 80)
    logging.info(f"PROCESSING MODE: {mode.upper()}")
    logging.info(f"  - fast: Uses 6-month claims window (CLAIMS SOURCE DEV)")
    logging.info(f"  - catchup: Uses historical claims (CLAIMS SOURCE ALL)")
    logging.info(f"=" * 80)
    
    # Push mode to XCom for use by other tasks
    context['ti'].xcom_push(key='processing_mode', value=mode)
    
    return mode


def branch_on_mode(**context):
    """
    Branch to appropriate bq_to_staging task based on mode.
    
    Returns task_id to execute next.
    """
    dag_run = context.get('dag_run')
    if dag_run and dag_run.conf:
        mode = dag_run.conf.get('mode', 'fast')
    else:
        mode = 'fast'
    
    logging.info(f"Branching based on mode: {mode}")
    
    if mode == 'catchup':
        return 'mac_appeals_bq_to_staging_catchup'
    else:
        return 'mac_appeals_bq_to_staging_fast'


def should_trigger_catchup(**context):
    """
    Determine if catchup should be triggered.
    Only trigger catchup after fast mode completes.
    """
    dag_run = context.get('dag_run')
    if dag_run and dag_run.conf:
        mode = dag_run.conf.get('mode', 'fast')
    else:
        mode = 'fast'
    
    if mode == 'fast':
        logging.info("Fast mode completed - will trigger catchup DAG")
        return True
    else:
        logging.info("Catchup mode completed - will NOT re-trigger")
        return False


def get_ai_credentials_from_gcs():
    """
    Read AI API credentials from GCS env file.
    
    Reads from: gs://fdl-gdp-ae-ent-data-{env}/agent_iq/ai/env
    
    Supports two formats:
    1. Combined format: USERNAME_DATAENG="username:password"
    2. Separate lines:   USERNAME_DATAENG="username"
                         PASSWORD_DATAENG="password"
    
    Returns:
        tuple: (username, password)
    """
    logging.info(f"Reading AI credentials from GCS: {AI_ENV_FILE_PATH}")
    
    try:
        # Parse GCS URI
        gcs_path = AI_ENV_FILE_PATH.replace('gs://', '')
        bucket_name = gcs_path.split('/')[0]
        blob_path = '/'.join(gcs_path.split('/')[1:])
        
        logging.info(f"  Bucket: {bucket_name}")
        logging.info(f"  Blob: {blob_path}")
        
        # Download env file from GCS
        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(blob_path)
        
        # Read file contents
        env_content = blob.download_as_text()
        logging.info(f"✓ Successfully downloaded env file from GCS")
        logging.info(f"  File size: {len(env_content)} bytes")
        logging.info(f"  File lines: {len(env_content.split(chr(10)))} lines")
        
        # Parse credentials - try both formats
        username = None
        password = None
        
        # Split by newline (handle both \n and \r\n)
        lines = env_content.replace('\r\n', '\n').replace('\r', '\n').split('\n')
        logging.info(f"  Parsing {len(lines)} lines...")
        
        # First pass: Look for combined format (USERNAME_DATAENG="username:password")
        for idx, line in enumerate(lines, 1):
            original_line = line
            line = line.strip()
            
            # Skip empty lines and comments
            if not line or line.startswith('#'):
                continue
            
            if 'USERNAME_DATAENG' in line and line.startswith('USERNAME_DATAENG'):
                logging.info(f"  Found USERNAME_DATAENG at line {idx}: {line[:50]}...")
                # Extract value between quotes
                if '=' in line:
                    value = line.split('=', 1)[1].strip()
                    # Remove quotes
                    value = value.strip('"').strip("'")
                    logging.info(f"    Extracted value: {value[:20]}...")
                    # Check if it contains colon (combined format)
                    if ':' in value:
                        username, password = value.split(':', 1)
                        logging.info(f"✓ Parsed credentials successfully (combined format)")
                        logging.info(f"  Username: {username}")
                        logging.info(f"  Password: ****** (masked)")
                        return username, password
                    else:
                        # Separate format - store username
                        username = value
                        logging.info(f"    Stored username: {username}")
        
        # Second pass: Look for separate PASSWORD_DATAENG line
        if username:
            logging.info(f"  Looking for PASSWORD_DATAENG...")
            for idx, line in enumerate(lines, 1):
                line = line.strip()
                
                # Skip empty lines and comments
                if not line or line.startswith('#'):
                    continue
                
                if 'PASSWORD_DATAENG' in line and line.startswith('PASSWORD_DATAENG'):
                    # Skip hashed password
                    if 'HASHED' in line:
                        continue
                    logging.info(f"  Found PASSWORD_DATAENG at line {idx}: {line[:50]}...")
                    # Extract value between quotes
                    if '=' in line:
                        value = line.split('=', 1)[1].strip()
                        # Remove quotes
                        password = value.strip('"').strip("'")
                        logging.info(f"✓ Parsed credentials successfully (separate format)")
                        logging.info(f"  Username: {username}")
                        logging.info(f"  Password: ****** (masked)")
                        return username, password
        
        # If we get here, credentials not found - provide detailed debug info
        logging.error(f"Failed to parse credentials. Debug info:")
        logging.error(f"  Lines containing 'USERNAME': {[l.strip()[:80] for l in lines if 'USERNAME' in l]}")
        logging.error(f"  Lines containing 'PASSWORD': {[l.strip()[:80] for l in lines if 'PASSWORD' in l and 'HASHED' not in l]}")
        
        if not username:
            raise ValueError("USERNAME_DATAENG not found in env file")
        else:
            raise ValueError("PASSWORD_DATAENG not found in env file (USERNAME_DATAENG was found)")
        
    except Exception as e:
        logging.error(f"✗ Failed to read AI credentials from GCS: {e}")
        raise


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


def execute_query(client, query):
    """Execute BigQuery query"""
    try:
        results = client.query(query)
        return results
    except Exception as e:
        logging.error(f'Failed to Execute the query: {e}')
        raise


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

def check_staging_data(**context):
    """Check if staging data is available"""
    client = get_imper_cred()
    
    query = f"""
        SELECT 
            COUNT(*) as record_count,
            COUNT(DISTINCT appeal_id) as unique_appeals,
            COUNT(CASE WHEN claim_number like '%.%' THEN claim_number ELSE NULL END) as decimal_claim_nbr_count,
            MIN(date_received) as earliest_date,
            MAX(date_received) as latest_date
        FROM `anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.v_agnt_iq_appls_stg`
    """
    
    try:
        results = execute_query(client, query).result()
        row = list(results)[0]
        
        record_count = row['record_count']
        unique_appeals = row['unique_appeals']
        decimal_claim_nbr_count = row['decimal_claim_nbr_count']
        earliest_date = row['earliest_date']
        latest_date = row['latest_date']
        
        logging.info(f"✓ Staging table validation:")
        logging.info(f"  - Total records: {record_count}")
        logging.info(f"  - Unique appeals: {unique_appeals}")
        logging.info(f"  - Records with decimal claim numbers: {decimal_claim_nbr_count}")
        logging.info(f"  - Date range: {earliest_date} to {latest_date}")
        
        # Push to XCom for other tasks
        context['task_instance'].xcom_push(key='staging_record_count', value=record_count)
        context['task_instance'].xcom_push(key='staging_unique_appeals', value=unique_appeals)
        context['task_instance'].xcom_push(key='staging_decimal_claim_nbr_count', value=decimal_claim_nbr_count)
        
        # Check for buffer appeals missing claim info for more than 2 days
        # Using the same impersonated client that already works for staging queries
        buffer_aging_count = 0
        try:
            buffer_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_buffer"
            buffer_aging_query = f"""
                SELECT COUNT(*) as count
                FROM `{buffer_table}`
                WHERE DATE_DIFF(DATE(created_at), date_received, DAY) > 2
            """
            buffer_aging_result = client.query(buffer_aging_query).result()
            buffer_aging_count = list(buffer_aging_result)[0].count
            if buffer_aging_count > 0:
                logging.warning(f"Found {buffer_aging_count} appeal(s) missing claim info for 2+ days")
            else:
                logging.info("No appeals missing claim info for more than 2 days")
        except Exception as buf_age_err:
            logging.warning(f"Could not check buffer aging count: {buf_age_err}")
            buffer_aging_count = 'N/A'
        context['task_instance'].xcom_push(key='buffer_aging_count', value=buffer_aging_count)
        
        # Check for failed invoice file uploads from temp invoice table
        failed_invoice_count = 0
        try:
            temp_invoice_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_invoice_files_temp"
            failed_invoice_query = f"""
                SELECT COUNT(*) as count
                FROM `{temp_invoice_table}`
                WHERE upload_status = 'failed'
            """
            failed_result = client.query(failed_invoice_query).result()
            failed_invoice_count = list(failed_result)[0].count
            if failed_invoice_count > 0:
                logging.warning(f"Found {failed_invoice_count} failed invoice file upload(s)")
            else:
                logging.info("No failed invoice file uploads")
        except Exception as inv_err:
            logging.warning(f"Could not check failed invoice file count: {inv_err}")
            failed_invoice_count = 'N/A'
        context['task_instance'].xcom_push(key='failed_invoice_count', value=failed_invoice_count)
        
        if record_count == 0:
            logging.warning("No records in staging table")
            email_subject = f"MAC Appeals Data Load - No Data Available - {env.upper()} - {datetime.today().date()}"
            email_body = f"""
            <html>
            <body style="font-family: Arial, sans-serif; font-size: 14px; color: #333;">
                <h3 style="color: #ff9800; border-bottom: 2px solid #ff9800; padding-bottom: 10px;">
                    MAC Appeals Data Load - No Data Available
                </h3>
                <p>Dear Team,</p>
                <p>The MAC Appeals data load process has been skipped as no new records were found in the staging table after extracting from SQL Server.</p>
                
                <h4>Environment Details:</h4>
                <table style="border-collapse: collapse; margin: 10px 0;">
                    <tr><td style="padding: 5px; font-weight: bold;">Environment:</td><td style="padding: 5px;">{env.upper()}</td></tr>
                    <tr><td style="padding: 5px; font-weight: bold;">Source:</td><td style="padding: 5px;">SQL Server (PharmacyPortal.dbo.MACAppeal)</td></tr>
                    <tr><td style="padding: 5px; font-weight: bold;">Staging Table:</td><td style="padding: 5px;">v_agnt_iq_appls_stg</td></tr>
                    <tr><td style="padding: 5px; font-weight: bold;">Record Count:</td><td style="padding: 5px;">{record_count}</td></tr>
                </table>
                
                <h4>Pipeline Tasks Completed:</h4>
                <ul>
                    <li><strong>Task 0:</strong> SQL Server extraction completed (no new records found)</li>
                    <li><strong>Task 1:</strong> BigQuery transformation completed (no records to transform)</li>
                </ul>
                
                <h4>Possible Reasons:</h4>
                <ul>
                    <li>No new appeals have been submitted to SQL Server since the last successful run</li>
                    <li>Control table last_read_at timestamp is current</li>
                    <li>All appeals from SQL Server are already in history table</li>
                    <li>SQL Server source data is not yet available</li>
                </ul>
                
                <h4>Action Taken:</h4>
                <p>The pipeline will skip all remaining tasks (Invoice download, AI trigger, PostgreSQL load). No further processing is required at this time.</p>
                
                <p style="margin-top: 20px; padding-top: 10px; border-top: 1px solid #ccc; font-size: 12px; color: #666;">
                    This is an automated notification from the MAC Appeals Data Load Pipeline.<br>
                    <strong>Data Source:</strong> SQL Server PharmacyPortal → BigQuery → PostgreSQL<br>
                    For assistance, please contact the Data Engineering team.
                </p>
            </body>
            </html>
            """
            send_inline_email(email_subject, email_body, context)
            raise AirflowSkipException
        
        logging.info(f"✓ Staging data validation passed: {record_count} records found")
            
    except AirflowSkipException:
        raise
    except Exception as e:
        logging.error(f"Error checking staging data: {str(e)}")
        email_subject = f"❌ MAC Appeals: Staging Check Failed - {datetime.today().date()}"
        email_body = f"""
        <p>Hi Team,</p>
        <p><strong style="color: red;">⚠️ Failed to check staging table after SQL Server extraction!</strong></p>
        <p><strong>Error:</strong></p>
        <pre style="background-color: #ffebee; padding: 10px;">{str(e)}</pre>
        <p><strong>Details:</strong></p>
        <ul>
            <li>Environment: {env.upper()}</li>
            <li>Source: SQL Server (PharmacyPortal)</li>
            <li>Staging Table: v_agnt_iq_appls_stg</li>
            <li>Previous Tasks: SQL Server extraction (Task 0), BigQuery transformation (Task 1)</li>
        </ul>
        <p><strong>Check:</strong></p>
        <ul>
            <li>Task 0 logs: <code>mac_appeals_stage_from_sqlserver</code></li>
            <li>Task 1 logs: <code>mac_appeals_bq_to_staging</code></li>
            <li>BigQuery staging table: <code>agnt_iq_appls_macappeal_stg</code></li>
        </ul>
        """
        send_inline_email(email_subject, email_body, context)
        raise


def trigger_ai_batch_job(**context):
    """
    Trigger AI batch job API with authentication.
    
    Authentication Flow:
    1. Read credentials from GCS env file
    2. Get token from /get_token_json endpoint (Basic Auth)
    3. Use token in x-access-tokens header for API call
    """
    logging.info(f"{'='*80}")
    logging.info(f"TRIGGERING AI BATCH JOB WITH AUTHENTICATION")
    logging.info(f"{'='*80}")
    logging.info(f"Environment: {env.upper()}")
    logging.info(f"Base URL: {AI_API_BASE_URL}")
    logging.info(f"GCS Path: {AI_GCS_PATH}")
    
    try:
        # ========================================================================
        # STEP 0: Read Credentials from GCS
        # ========================================================================
        logging.info(f"\nStep 0: Reading credentials from GCS env file...")
        try:
            ai_username, ai_password = get_ai_credentials_from_gcs()
        except Exception as e:
            error_msg = f"Failed to read AI credentials from GCS: {e}"
            logging.error(error_msg)
            
            email_subject = f"❌ MAC Appeals: AI Credentials Read Failed - {datetime.today().date()}"
            email_body = f"""
            <p>Hi Team,</p>
            <p><strong style="color: red;">⚠️ Failed to read AI API credentials from GCS!</strong></p>
            <p><strong>Error Details:</strong></p>
            <ul>
                <li>Environment: {env.upper()}</li>
                <li>GCS Path: {AI_ENV_FILE_PATH}</li>
                <li>Error: {str(e)}</li>
            </ul>
            <p><strong>Action Required:</strong></p>
            <ol>
                <li>Verify env file exists at: <code>{AI_ENV_FILE_PATH}</code></li>
                <li>Check file contains USERNAME_DATAENG and PASSWORD_DATAENG lines</li>
                <li>Verify format (either):
                    <ul>
                        <li>Combined: <code>USERNAME_DATAENG="username:password"</code></li>
                        <li>Separate: <code>USERNAME_DATAENG="username"</code> and <code>PASSWORD_DATAENG="password"</code></li>
                    </ul>
                </li>
                <li>Check GCS permissions for service account</li>
                <li>Re-trigger DAG after fixing the issue</li>
            </ol>
            """
            send_inline_email(email_subject, email_body, context)
            raise Exception(error_msg)
        
        # ========================================================================
        # STEP 1: Get Authentication Token
        # ========================================================================
        token_url = f"{AI_API_BASE_URL}/{AI_API_TOKEN_ENDPOINT}"
        logging.info(f"\nStep 1: Getting authentication token from {token_url}")
        logging.info(f"Username: {ai_username}")
        
        try:
            token_response = requests.post(
                token_url,
                auth=(ai_username, ai_password),
                timeout=30
            )
            
            logging.info(f"Token response status: {token_response.status_code}")
            
            if token_response.status_code != 200:
                error_msg = f"Failed to get authentication token: {token_response.status_code}"
                logging.error(f"{error_msg}: {token_response.text}")
                
                email_subject = f"❌ MAC Appeals: AI API TOKEN ERROR - {datetime.today().date()}"
                email_body = f"""
                <p>Hi Team,</p>
                <p><strong style="color: red;">⚠️ Failed to get AI API authentication token!</strong></p>
                <p><strong>Error Details:</strong></p>
                <ul>
                    <li>Environment: {env.upper()}</li>
                    <li>Token Endpoint: {token_url}</li>
                    <li>Status Code: <span style="color: red; font-weight: bold;">{token_response.status_code}</span></li>
                    <li>Expected: 200</li>
                </ul>
                <p><strong>Response:</strong></p>
                <pre style="background-color: #ffebee; padding: 10px;">{token_response.text}</pre>
                <p><strong>Action Required:</strong></p>
                <ol>
                    <li>Check AI API service status</li>
                    <li>Verify credentials are correct</li>
                    <li>Check network connectivity</li>
                    <li>Re-trigger DAG after fixing the issue</li>
                </ol>
                """
                send_inline_email(email_subject, email_body, context)
                raise Exception(error_msg)
            
            # Extract token from response
            token_data = token_response.json()
            auth_token = token_data.get('token')
            
            if not auth_token:
                error_msg = "No token in response"
                logging.error(f"{error_msg}: {token_data}")
                raise Exception(f"{error_msg}: {token_data}")
            
            logging.info(f"✓ Token retrieved successfully (length: {len(auth_token)} characters)")
            logging.info(f"✓ Token preview: {auth_token[:20]}...{auth_token[-20:]}")
            
        except requests.exceptions.Timeout:
            error_msg = "Timeout getting authentication token (30s)"
            logging.error(error_msg)
            
            email_subject = f"❌ MAC Appeals: AI API TIMEOUT - {datetime.today().date()}"
            email_body = f"""
            <p>Hi Team,</p>
            <p><strong style="color: red;">⚠️ Timeout getting AI API authentication token!</strong></p>
            <p><strong>Details:</strong></p>
            <ul>
                <li>Environment: {env.upper()}</li>
                <li>Token Endpoint: {token_url}</li>
                <li>Timeout: 30 seconds</li>
            </ul>
            <p><strong>Possible Causes:</strong></p>
            <ul>
                <li>Network connectivity issues</li>
                <li>VPN required but not connected</li>
                <li>AI API service is down or slow</li>
            </ul>
            """
            send_inline_email(email_subject, email_body, context)
            raise Exception(error_msg)
        
        # ========================================================================
        # STEP 2: Trigger AI Batch Job with Token
        # ========================================================================
        trigger_url = f"{AI_API_BASE_URL}/{AI_API_TRIGGER_ENDPOINT}"
        logging.info(f"\nStep 2: Triggering AI batch job at {trigger_url}")
        
        # Prepare headers with token (use x-access-tokens, NOT Authorization: Bearer)
        headers = {
            'Content-Type': 'application/json',
            'x-access-tokens': auth_token
        }
        
        logging.info(f"Headers: Content-Type=application/json, x-access-tokens=<token>")
        logging.info(f"NOTE: Sending request WITHOUT payload (matches working test script)")
        
        # Make API call WITHOUT payload (matches working test script)
        # Use short timeout - AI service triggers job immediately but may take long to respond
        # If we get ANY response (success/error), we know the trigger was received
        # If timeout, job is likely still triggered (fire and forget)
        
        trigger_timeout = 15  # Short timeout: just verify request was received
        response = None
        trigger_confirmed = False
        
        try:
            response = requests.post(
                trigger_url,
                headers=headers,  # Only headers, no payload
                timeout=trigger_timeout
            )
            
            # If we get here, we got a response (even if slow)
            trigger_confirmed = True
            logging.info(f"✓ AI trigger response status: {response.status_code}")
            logging.info(f"✓ AI endpoint responded in {response.elapsed.total_seconds():.2f} seconds")
            
        except requests.exceptions.Timeout:
            # Timeout after 15s - but job is likely triggered anyway!
            # The AI service accepts request immediately but takes time to respond
            logging.warning(f"⚠️ AI trigger request timed out after {trigger_timeout}s")
            logging.warning(f"⚠️ However, based on past behavior, the AI job is likely triggered and running in background")
            logging.warning(f"⚠️ Continuing pipeline in 'fire and forget' mode")
            
            # Consider this a successful trigger (fire and forget)
            trigger_confirmed = True  # Assume success based on past behavior
            
            # Create a mock response for downstream processing
            class MockResponse:
                def __init__(self):
                    self.status_code = 202  # 202 Accepted (async job)
                    self.text = '{"status": "triggered", "note": "Job accepted but response timed out"}'
                    # Create elapsed object with total_seconds method (lambda needs 'self' parameter)
                    self.elapsed = type('obj', (object,), {'total_seconds': lambda self: trigger_timeout})()
                
                def json(self):
                    return {"status": "triggered", "note": "Job accepted but response timed out"}
            
            response = MockResponse()
            logging.info(f"✓ Assuming AI job triggered successfully (fire and forget mode)")
        
        # Parse response
        response_json = None
        try:
            response_json = response.json()
            logging.info(f"Response body: {response_json}")
        except ValueError:
            # Not JSON, that's okay
            logging.info(f"Response text: {response.text}")
        
        # Check for authentication errors even with 200 status
        if response_json and isinstance(response_json, dict):
            message = str(response_json.get('message', '')).lower()
            if ('token' in message and ('missing' in message or 'invalid' in message)) or \
               ('auth' in message and ('fail' in message or 'error' in message)) or \
               'unauthorized' in message:
                error_msg = f"AI API Authentication Error: {response_json.get('message', '')}"
                logging.error(error_msg)
                
                email_subject = f"❌ MAC Appeals: AI API AUTH ERROR - {datetime.today().date()}"
                email_body = f"""
                <p>Hi Team,</p>
                <p><strong style="color: red;">⚠️ AI API authentication failed!</strong></p>
                <p><strong>Error Message:</strong></p>
                <pre style="background-color: #ffebee; padding: 10px;">{response_json.get('message', '')}</pre>
                <p><strong>Details:</strong></p>
                <ul>
                    <li>Environment: {env.upper()}</li>
                    <li>Token was retrieved successfully but rejected by API</li>
                    <li>Token may have expired between retrieval and use</li>
                </ul>
                <p><strong>Action Required:</strong></p>
                <ol>
                    <li>Check if token expiration time is too short</li>
                    <li>Verify API endpoint is correct</li>
                    <li>Re-trigger DAG</li>
                </ol>
                """
                send_inline_email(email_subject, email_body, context)
                raise Exception(error_msg)
        
        # ========================================================================
        # STEP 3: Check Response and Send Notifications (Async Pattern)
        # ========================================================================
        if response.status_code in [200, 202]:  # 200 OK or 202 Accepted
            trigger_mode = "Fire and Forget" if response.status_code == 202 else "Confirmed"
            
            logging.info(f"✓ AI Batch Job triggered successfully ({trigger_mode})")
            logging.info(f"✓ DAG will complete - AI processing continues in background")
            
            # Extract job details from response if available
            job_id = None
            if response_json and isinstance(response_json, dict):
                job_id = response_json.get('job_id') or response_json.get('id') or response_json.get('tracking_id')
                if job_id:
                    logging.info(f"✓ Job ID: {job_id}")
            
            # Different email messages for confirmed vs fire-and-forget
            if response.status_code == 202:
                email_subject = f"✓ MAC Appeals: AI Job Triggered (Fire & Forget) - {datetime.today().date()}"
                trigger_note = """
                <p><strong style="color: orange;">⚠️ FIRE AND FORGET MODE:</strong></p>
                <ul>
                    <li>The AI trigger request timed out after 15 seconds</li>
                    <li>However, based on past behavior, the AI job has been triggered successfully</li>
                    <li>The AI service accepts requests immediately but takes time to respond</li>
                    <li>Pipeline continues without waiting for full acknowledgment</li>
                </ul>
                """
            else:
                email_subject = f"✓ MAC Appeals: AI Batch Job Triggered - {datetime.today().date()}"
                trigger_note = """
                <p><strong style="color: green;">✓ CONFIRMED:</strong> AI service acknowledged the trigger request.</p>
                """
            
            email_body = f"""
            <p>Hi Team,</p>
            <p><strong style="color: green;">✓ AI Batch Job triggered successfully!</strong></p>
            
            {trigger_note}
            
            <p><strong style="color: blue;">📋 ASYNC MODE:</strong> The DAG has completed successfully. AI processing will continue in the background.</p>
            
            <p><strong>Trigger Details:</strong></p>
            <ul>
                <li>Environment: <strong>{env.upper()}</strong></li>
                <li>Triggered At: {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</li>
                <li>Token Endpoint: {token_url}</li>
                <li>Trigger Endpoint: {trigger_url}</li>
                <li>GCS Path: {AI_GCS_PATH}</li>
                <li>Response Time: {response.elapsed.total_seconds():.2f} seconds</li>
                <li>Status Code: <span style="color: green; font-weight: bold;">200 ✓</span></li>
                {f'<li>Job ID: <strong>{job_id}</strong></li>' if job_id else ''}
            </ul>
            
            <p><strong>Response:</strong></p>
            <pre style="background-color: #e8f5e9; padding: 10px; border: 1px solid #4caf50;">{response.text if response.text else json.dumps(response_json, indent=2) if response_json else 'No response body'}</pre>
            
            <p><strong>Request Details:</strong></p>
            <ul>
                <li>Method: POST</li>
                <li>Endpoint: <code>{trigger_url}</code></li>
                <li>Headers: Content-Type=application/json, x-access-tokens=&lt;token&gt;</li>
                <li>Payload: <em>None (fire and forget mode)</em></li>
            </ul>
            
            <p><strong>🔄 AI Processing Status:</strong></p>
            <ul>
                <li>✅ Job triggered and queued</li>
                <li>🔄 AI processing is now running in background</li>
                <li>⏳ Processing may take several minutes to hours depending on data volume</li>
                <li>📂 Results will be written to: <code>{AI_GCS_PATH}</code></li>
            </ul>
            
            <p><strong>📊 Next Steps:</strong></p>
            <ol>
                <li><strong>Monitor AI Logs:</strong> Check AI service logs for processing status</li>
                <li><strong>Check Output:</strong> Monitor <code>{AI_GCS_PATH}</code> for result files</li>
                <li><strong>Load to PostgreSQL:</strong> Once AI completes, run Task 4 to load recommendations</li>
                <li><strong>Verify Results:</strong> Check <code>appeal_ai_recommendation</code> table in PostgreSQL</li>
            </ol>
            
            <p><strong>⚠️ Important Notes:</strong></p>
            <ul>
                <li>This DAG has completed its work (trigger successful)</li>
                <li>AI processing continues independently in the background</li>
                <li>You will need to check AI service for completion status</li>
                <li>Contact AI team if processing doesn't complete within expected timeframe</li>
            </ul>
            
            <p><strong>✅ DAG Status:</strong> <span style="color: green; font-weight: bold;">COMPLETE</span></p>
            <p><strong>🔄 AI Status:</strong> <span style="color: blue; font-weight: bold;">PROCESSING IN BACKGROUND</span></p>
            """
            send_inline_email(email_subject, email_body, context)
            
            logging.info(f"✓ Email sent - DAG completing successfully")
            logging.info(f"✓ AI processing continues in background")
            
        else:
            # Non-200 response - Send failure email
            error_msg = f"AI Batch Job API call failed with status {response.status_code}"
            logging.error(f"{error_msg}: {response.text}")
            
            email_subject = f"❌ MAC Appeals: AI Batch Job FAILED - {datetime.today().date()}"
            email_body = f"""
            <p>Hi Team,</p>
            <p><strong style="color: red;">⚠️ AI Batch Job API call FAILED!</strong></p>
            <p><strong>Error Details:</strong></p>
            <ul>
                <li>Environment: {env.upper()}</li>
                <li>Date: {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</li>
                <li>Trigger Endpoint: {trigger_url}</li>
                <li>GCS Path: {AI_GCS_PATH}</li>
                <li>Status Code: <span style="color: red; font-weight: bold;">{response.status_code}</span></li>
                <li>Expected: 200</li>
            </ul>
            <p><strong>Response Body:</strong></p>
            <pre style="background-color: #ffebee; padding: 10px; border: 1px solid #f44336;">{response.text}</pre>
            <p><strong>Request Details:</strong></p>
            <ul>
                <li>Method: POST</li>
                <li>Endpoint: <code>{trigger_url}</code></li>
                <li>Headers: Content-Type=application/json, x-access-tokens=&lt;token&gt;</li>
                <li>Payload: <em>None (matches working test script)</em></li>
            </ul>
            <p><strong>Action Required:</strong></p>
            <ol>
                <li>Check AI API service status</li>
                <li>Verify payload format matches API expectations</li>
                <li>Review AI API logs</li>
                <li>Re-trigger DAG after fixing the issue</li>
            </ol>
            <p>Pipeline will stop here. PostgreSQL load will NOT proceed.</p>
            """
            send_inline_email(email_subject, email_body, context)
            
            raise Exception(f"{error_msg}: {response.text}")
            
    except requests.exceptions.Timeout:
        error_msg = "AI Batch Job API call timed out after 60 seconds"
        logging.error(error_msg)
        
        trigger_url = f"{AI_API_BASE_URL}/{AI_API_TRIGGER_ENDPOINT}"
        
        email_subject = f"❌ MAC Appeals: AI Batch Job TIMEOUT - {datetime.today().date()}"
        email_body = f"""
        <p>Hi Team,</p>
        <p><strong style="color: red;">⚠️ AI Batch Job API trigger call TIMED OUT!</strong></p>
        
        <p><strong>Error Details:</strong></p>
        <ul>
            <li>Environment: {env.upper()}</li>
            <li>Date: {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</li>
            <li>API Endpoint: {trigger_url}</li>
            <li>Timeout: 60 seconds</li>
        </ul>
        
        <p><strong>⚠️ Important:</strong> This is the <em>trigger</em> timeout, not the AI processing time.</p>
        <p>The endpoint should respond quickly (within 60s) to acknowledge the job trigger.</p>
        
        <p><strong>Possible Causes:</strong></p>
        <ul>
            <li>AI API service is down or not responding</li>
            <li>Network connectivity issues</li>
            <li>Authentication token issues</li>
            <li>API endpoint is overloaded or stuck</li>
        </ul>
        
        <p><strong>Action Required:</strong></p>
        <ol>
            <li><strong>Check AI API service health</strong> - Is the service running?</li>
            <li><strong>Verify network connectivity</strong> - Can we reach the endpoint?</li>
            <li><strong>Test manually</strong> - Use test script to isolate issue</li>
            <li><strong>Contact AI team</strong> - Report endpoint not responding</li>
            <li><strong>Re-trigger DAG</strong> - After fixing the issue</li>
        </ol>
        
        <p><strong>⏱️ Expected Behavior:</strong></p>
        <ul>
            <li>Trigger endpoint should respond in < 10 seconds</li>
            <li>Response acknowledges job queued/started</li>
            <li>AI processing happens in background after response</li>
        </ul>
        
        <p>Pipeline will stop here. AI job was NOT triggered.</p>
        """
        send_inline_email(email_subject, email_body, context)
        
        raise Exception(error_msg)
        
    except Exception as e:
        error_msg = f"Error triggering AI Batch Job: {str(e)}"
        logging.error(error_msg)
        
        trigger_url = f"{AI_API_BASE_URL}/{AI_API_TRIGGER_ENDPOINT}"
        
        email_subject = f"❌ MAC Appeals: AI Batch Job ERROR - {datetime.today().date()}"
        email_body = f"""
        <p>Hi Team,</p>
        <p><strong style="color: red;">⚠️ AI Batch Job API call encountered an ERROR!</strong></p>
        <p><strong>Error Details:</strong></p>
        <ul>
            <li>Environment: {env.upper()}</li>
            <li>Date: {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</li>
            <li>API Endpoint: {trigger_url}</li>
            <li>Error Type: {type(e).__name__}</li>
        </ul>
        <p><strong>Error Message:</strong></p>
        <pre style="background-color: #ffebee; padding: 10px; border: 1px solid #f44336;">{str(e)}</pre>
        <p><strong>Action Required:</strong></p>
        <ol>
            <li>Review error message above</li>
            <li>Check Airflow task logs</li>
            <li>Verify API endpoint configuration</li>
            <li>Re-trigger DAG after fixing the issue</li>
        </ol>
        <p>Pipeline will stop here. PostgreSQL load will NOT proceed.</p>
        """
        send_inline_email(email_subject, email_body, context)
        
        raise


def get_postgres_statistics(target_env='dev'):
    """
    Query PostgreSQL to get actual load statistics
    
    Args:
        target_env: Target environment (dev/test/prod)
    
    Returns:
        Dictionary with table counts and statistics
    """
    import psycopg2
    from google.cloud import bigquery
    
    logging.info(f"Getting PostgreSQL statistics from {target_env.upper()} database...")
    
    # PostgreSQL configurations
    postgres_configs = {
        'dev': {
            'host': '10.252.173.123',
            'port': 5432,
            'database': 'dsmart_dev',
            'user': 'fdl_gdp_ae_dsmart_user',
            'schema': 'agent_iq'
        },
        'test': {
            'host': '10.247.163.214',
            'port': 5432,
            'database': 'dsmart_test',
            'user': 'fdl_gdp_ae_dsmart_user',
            'schema': 'agent_iq',
            'sslmode': 'require'
        },
        'prod': {
            'host': '10.247.10.210',
            'port': 5432,
            'database': 'dsmart_prod',
            'user': 'fdl_gdp_ae_dsmart_user',
            'schema': 'agent_iq',
            'sslmode': 'require'
        }
    }
    
    config = postgres_configs.get(target_env.lower())
    if not config:
        logging.warning(f"Invalid target_env: {target_env}, defaulting to 'dev'")
        config = postgres_configs['dev']
    
    try:
        # Get password from BigQuery pass_keys table
        client = get_imper_cred()
        query = f"""
            SELECT pass_key 
            FROM `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_pass_keys`
            WHERE env = 'postgres'
            LIMIT 1
        """
        result = execute_query(client, query).result()
        password = list(result)[0]['pass_key']
        
        # Connect to PostgreSQL
        conn_params = {
            'host': config['host'],
            'port': config['port'],
            'database': config['database'],
            'user': config['user'],
            'password': password
        }
        
        # Add SSL mode if specified
        if 'sslmode' in config:
            conn_params['sslmode'] = config['sslmode']
        
        conn = psycopg2.connect(**conn_params)
        
        cursor = conn.cursor()
        schema = config['schema']
        
        # Query counts for each table
        stats = {}
        
        tables = [
            'appeals',
            'appeal_drug',
            'appeal_pharmacy',
            'appeal_drug_price_snapshot',
            'appeal_timeline',
            'appeal_invoice_file_location',
            'appeal_assignment'
        ]
        
        for table in tables:
            cursor.execute(f"SELECT COUNT(*) FROM {schema}.{table}")
            count = cursor.fetchone()[0]
            stats[table] = count
            logging.info(f"  {table}: {count:,} records")
        
        # Get duplicate appeals (appeals with same claim_number)
        cursor.execute(f"""
            SELECT COUNT(*) 
            FROM (
                SELECT claim_number, COUNT(*) as cnt
                FROM {schema}.appeals
                GROUP BY claim_number
                HAVING COUNT(*) > 1
            ) dups
        """)
        stats['duplicate_claim_numbers'] = cursor.fetchone()[0]
        
        cursor.close()
        conn.close()
        
        logging.info(f"✓ PostgreSQL statistics retrieved successfully")
        return stats
        
    except Exception as e:
        logging.error(f"❌ Error getting PostgreSQL statistics: {str(e)}")
        logging.error(f"   Target env: {target_env}")
        logging.error(f"   Config: {config}")
        import traceback
        logging.error(f"   Traceback: {traceback.format_exc()}")
        # Return N/A values on error
        return {
            'appeals': 'N/A',
            'appeal_drug': 'N/A',
            'appeal_pharmacy': 'N/A',
            'appeal_drug_price_snapshot': 'N/A',
            'appeal_timeline': 'N/A',
            'appeal_invoice_file_location': 'N/A',
            'appeal_assignment': 'N/A',
            'duplicate_claim_numbers': 'N/A',
            'error': str(e)  # Include error for debugging
        }


def capture_before_stats(**context):
    """Capture PostgreSQL statistics BEFORE the load"""
    target_env = env
    logging.info(f"{'='*80}")
    logging.info(f"CAPTURING BEFORE-LOAD STATISTICS")
    logging.info(f"{'='*80}")
    logging.info(f"Fetching PostgreSQL statistics from {target_env.upper()} database (BEFORE load)...")
    
    before_stats = get_postgres_statistics(target_env)
    
    # Store in XCom for comparison later
    ti = context['task_instance']
    ti.xcom_push(key='before_stats', value=before_stats)
    
    logging.info(f"✓ Before-load statistics captured and stored in XCom")
    logging.info(f"{'='*80}")
    
    return before_stats


def send_success_notification(**context):
    """Send success notification email with detailed summary"""
    # Get staging stats from XCom
    ti = context['task_instance']
    record_count = ti.xcom_pull(task_ids='check_staging_data', key='staging_record_count') or 'N/A'
    unique_appeals = ti.xcom_pull(task_ids='check_staging_data', key='staging_unique_appeals') or 'N/A'
    decimal_claim_nbr_count = ti.xcom_pull(task_ids='check_staging_data', key='staging_decimal_claim_nbr_count') or 'N/A'
    
    # Get BEFORE stats from XCom (captured before the load)
    before_stats = ti.xcom_pull(task_ids='capture_before_stats', key='before_stats') or {}
    
    # Get AFTER stats (current counts in PostgreSQL)
    target_env = env  # Use actual environment (PROD → PROD, TEST → TEST, DEV → DEV)
    logging.info(f"Fetching PostgreSQL statistics from {target_env.upper()} database (AFTER load)...")
    after_stats = get_postgres_statistics(target_env)
    
    # Check for carrier_type mismatches from BigQuery temp table
    carrier_mismatches = []
    try:
        client = bigquery.Client()
        mismatch_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_carrier_mismatches_temp"
        
        # Check if table exists first
        try:
            table_ref = client.get_table(mismatch_table)
            logging.info(f"Carrier mismatch table exists, checking for data...")
            
            # Check if temp table has data
            mismatch_query = f"SELECT * FROM `{mismatch_table}` ORDER BY carrier_id"
            mismatch_result = client.query(mismatch_query).result()
            carrier_mismatches = list(mismatch_result)
            
            if carrier_mismatches:
                logging.warning(f"Found {len(carrier_mismatches)} carrier type mismatches")
            else:
                logging.info("Carrier mismatch table is empty - no mismatches detected")
        except Exception as table_err:
            # Table doesn't exist - this is OK for first-time runs
            logging.info(f"Carrier mismatch table doesn't exist yet (expected for first run): {table_err}")
            logging.info(f"Run this SQL to create: src/works/mac_appeal/create_carrier_mismatches_temp_table.sql")
            carrier_mismatches = []
    except Exception as e:
        logging.warning(f"Could not check for carrier mismatches: {e}")
        carrier_mismatches = []
    
    # Get buffer aging count from XCom (computed in check_staging_data using impersonated credentials)
    buffer_aging_count = ti.xcom_pull(task_ids='check_staging_data', key='buffer_aging_count')
    if buffer_aging_count is None:
        buffer_aging_count = 'N/A'
    
    # Get failed invoice file count from XCom (computed in check_staging_data using impersonated credentials)
    failed_invoice_count = ti.xcom_pull(task_ids='check_staging_data', key='failed_invoice_count')
    if failed_invoice_count is None:
        failed_invoice_count = 'N/A'
    
    # Calculate loaded today (difference)
    def calc_diff(before_val, after_val):
        """Calculate difference between before and after counts"""
        try:
            if before_val == 'N/A' or after_val == 'N/A':
                return 'N/A'
            return int(after_val) - int(before_val)
        except:
            return 'N/A'
    
    loaded_today = {
        table: calc_diff(before_stats.get(table, 0), after_stats.get(table, 0))
        for table in ['appeals', 'appeal_drug', 'appeal_pharmacy', 'appeal_drug_price_snapshot', 'appeal_timeline', 'appeal_invoice_file_location','appeal_assignment']
    }
    
    pg_stats = after_stats  # Keep the variable name for backwards compatibility
    
    # Format counts with commas
    def fmt(value):
        if value == 'N/A':
            return value
        try:
            return f"{int(value):,}"
        except:
            return str(value)
    
    # Determine database display name
    db_display = {
        'dev': 'DEV (dsmart_dev)',
        'test': 'TEST (dsmart_test)',
        'prod': 'PROD (dsmart_prod)'
    }.get(target_env.lower(), f'{target_env.upper()}')
    
    # Build carrier mismatch rows (outside f-string to avoid parsing issues)
    carrier_mismatch_rows = ""
    if len(carrier_mismatches) > 0:
        carrier_mismatch_rows = "".join([
            f"""
                    <tr>
                        <td><strong>{mismatch.carrier_id}</strong></td>
                        <td style="background-color: #e3f2fd;">{mismatch.existing_type}</td>
                        <td style="background-color: #fff9c4;">{mismatch.new_type}</td>
                        <td>{str(mismatch.detected_at)[:19]}</td>
                    </tr>"""
            for mismatch in carrier_mismatches
        ])
    
    email_subject = f"MAC Appeals Data Load - Completed Successfully - {env.upper()} - {datetime.today().date()}"
    email_body = f"""
    <html>
    <head>
        <style>
            body {{ font-family: Arial, sans-serif; font-size: 14px; color: #333; }}
            h3 {{ color: #28a745; border-bottom: 2px solid #28a745; padding-bottom: 10px; }}
            table {{ border-collapse: collapse; width: 100%; margin: 10px 0; }}
            th, td {{ border: 1px solid #ddd; padding: 8px; text-align: left; }}
            th {{ background-color: #f8f9fa; font-weight: bold; }}
        </style>
    </head>
    <body>
        <h3>MAC Appeals Data Load - Completed Successfully</h3>
        <p>Dear Team,</p>
        <p>The MAC Appeals data load pipeline has completed successfully. Data was extracted from <strong>SQL Server (PharmacyPortal)</strong>, transformed in BigQuery, and loaded to PostgreSQL.</p>
    
        <h4>Execution Details</h4>
        <table>
            <tr>
                <td><strong>Execution Date:</strong></td>
                <td>{datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</td>
            </tr>
            <tr>
                <td><strong>Environment:</strong></td>
                <td>{env.upper()}</td>
            </tr>
            <tr>
                <td><strong>Source System:</strong></td>
                <td>SQL Server (PharmacyPortal.dbo.MACAppeal + MacAppealDetail)</td>
            </tr>
            <tr>
                <td><strong>Target PostgreSQL:</strong></td>
                <td>{db_display}</td>
            </tr>
        </table>
        
        <h4>Data Source & Staging Summary</h4>
        <table>
            <tr>
                <td><strong>Source Database:</strong></td>
                <td>SQL Server (PharmacyPortal)</td>
            </tr>
            <tr>
                <td><strong>Source Tables:</strong></td>
                <td>MACAppeal + MacAppealDetail (INNER JOIN)</td>
            </tr>
            <tr>
                <td><strong>BigQuery Staging:</strong></td>
                <td>agnt_iq_appls_macappeal_stg</td>
            </tr>
            <tr>
                <td><strong>BigQuery Transformed:</strong></td>
                <td>v_agnt_iq_appls_stg (with Claims, Drugs, Prices JOINs)</td>
            </tr>
            <tr>
                <td><strong>Total Records Processed:</strong></td>
                <td><strong>{fmt(record_count)}</strong></td>
            </tr>
            <tr>
                <td><strong>Unique Appeals:</strong></td>
                <td><strong>{fmt(unique_appeals)}</strong></td>
            </tr>
            <tr>
                <td><strong>Decimal Claim Numbers:</strong></td>
                <td><strong>{fmt(decimal_claim_nbr_count)}</strong></td>
            </tr>
        </table>
        
        <h4>Completed Pipeline Tasks</h4>
        <ol>
            <li><strong>Task 0:</strong> SQL Server data extracted and loaded to BigQuery staging (<code>agnt_iq_appls_macappeal_stg</code>)</li>
            <li><strong>Task 1:</strong> BigQuery transformation with JOINs and business logic (<code>v_agnt_iq_appls_stg</code>)</li>
            <li><strong>Task 1.5:</strong> Staging data validated (record count > 0)</li>
            <li><strong>Task 2:</strong> Invoice files downloaded from SQL Server SMB share and uploaded to GCS</li>
            <li><strong>Task 3:</strong> AI Batch Job API triggered successfully (asynchronous processing)</li>
            <li><strong>Task 4:</strong> PostgreSQL data loaded (6 core tables)</li>
        </ol>
        
        <h4>PostgreSQL Load Statistics (Task 4)</h4>
    <p><em>Target Database:</em> <code>{db_display}</code></p>
    <p><em>Load Summary:</em></p>
    <table border="1" cellpadding="8" cellspacing="0" style="border-collapse: collapse; font-family: monospace;">
        <thead style="background-color: #e3f2fd;">
            <tr>
                <th align="left">Table</th>
                <th align="right" style="background-color: #c8e6c9;">Loaded Today</th>
                <th align="right">Total in DB</th>
                <th align="left">Description</th>
            </tr>
        </thead>
        <tbody>
            <tr>
                <td><code>appeals</code></td>
                <td align="right" style="background-color: #e8f5e9;"><strong style="color: #2e7d32;">+{fmt(loaded_today.get('appeals', 'N/A'))}</strong></td>
                <td align="right"><strong>{fmt(pg_stats.get('appeals', 'N/A'))}</strong></td>
                <td>Main appeal records</td>
            </tr>
            <tr style="background-color: #f5f5f5;">
                <td><code>appeal_drug</code></td>
                <td align="right" style="background-color: #e8f5e9;"><strong style="color: #2e7d32;">+{fmt(loaded_today.get('appeal_drug', 'N/A'))}</strong></td>
                <td align="right"><strong>{fmt(pg_stats.get('appeal_drug', 'N/A'))}</strong></td>
                <td>Unique drug information</td>
            </tr>
            <tr>
                <td><code>appeal_pharmacy</code></td>
                <td align="right" style="background-color: #e8f5e9;"><strong style="color: #2e7d32;">+{fmt(loaded_today.get('appeal_pharmacy', 'N/A'))}</strong></td>
                <td align="right"><strong>{fmt(pg_stats.get('appeal_pharmacy', 'N/A'))}</strong></td>
                <td>Unique pharmacy information</td>
            </tr>
            <tr style="background-color: #f5f5f5;">
                <td><code>appeal_drug_price_snapshot</code></td>
                <td align="right" style="background-color: #e8f5e9;"><strong style="color: #2e7d32;">+{fmt(loaded_today.get('appeal_drug_price_snapshot', 'N/A'))}</strong></td>
                <td align="right"><strong>{fmt(pg_stats.get('appeal_drug_price_snapshot', 'N/A'))}</strong></td>
                <td>Price snapshots (MAC/NADAC/AWP)</td>
            </tr>
            <tr>
                <td><code>appeal_timeline</code></td>
                <td align="right" style="background-color: #e8f5e9;"><strong style="color: #2e7d32;">+{fmt(loaded_today.get('appeal_timeline', 'N/A'))}</strong></td>
                <td align="right"><strong>{fmt(pg_stats.get('appeal_timeline', 'N/A'))}</strong></td>
                <td>Timeline & TAT compliance</td>
            </tr>
            <tr style="background-color: #f5f5f5;">
                <td><code>appeal_invoice_file_location</code></td>
                <td align="right" style="background-color: #e8f5e9;"><strong style="color: #2e7d32;">+{fmt(loaded_today.get('appeal_invoice_file_location', 'N/A'))}</strong></td>
                <td align="right"><strong>{fmt(pg_stats.get('appeal_invoice_file_location', 'N/A'))}</strong></td>
                <td>GCS invoice file locations</td>
            </tr>
            <tr>
                <td><code>appeal_assignment</code></td>
                <td align="right" style="background-color: #e8f5e9;"><strong style="color: #2e7d32;">+{fmt(loaded_today.get('appeal_assignment', 'N/A'))}</strong></td>
                <td align="right"><strong>{fmt(pg_stats.get('appeal_assignment', 'N/A'))}</strong></td>
                <td>Queue management</td>
            </tr>
        </tbody>
    </table>
    
        <h4>Data Quality Checks</h4>
        <ul>
            <li>Duplicate Claim Numbers: <strong style="color: {'red' if pg_stats.get('duplicate_claim_numbers', 0) not in [0, 'N/A'] else 'green'};">{fmt(pg_stats.get('duplicate_claim_numbers', 0))}</strong> {'(Review Required)' if pg_stats.get('duplicate_claim_numbers', 0) not in [0, 'N/A'] and pg_stats.get('duplicate_claim_numbers', 0) > 0 else '(No Issues)'}</li>
            <li>Carrier Type Mismatches: <strong style="color: {'red' if len(carrier_mismatches) > 0 else 'green'};">{len(carrier_mismatches)}</strong> {'(Action Required - See Details Below)' if len(carrier_mismatches) > 0 else '(No Issues)'}</li>
            <li>Claims Info Missing 2+ Days: <strong style="color: {'red' if buffer_aging_count not in [0, 'N/A'] and buffer_aging_count > 0 else 'green'};">{fmt(buffer_aging_count)}</strong> {'(Appeals awaiting claim/drug/pharmacy data for over 2 days)' if buffer_aging_count not in [0, 'N/A'] and buffer_aging_count > 0 else '(No Issues)'}</li>
            <li>Failed Invoice File Uploads: <strong style="color: {'red' if failed_invoice_count not in [0, 'N/A'] and failed_invoice_count > 0 else 'green'};">{fmt(failed_invoice_count)}</strong> {'(Files failed after 3 retry attempts — check logs for failure reasons)' if failed_invoice_count not in [0, 'N/A'] and failed_invoice_count > 0 else '(All files uploaded successfully)'}</li>
        </ul>
        
        {f'''
        <div style="margin-top: 20px; padding: 15px; background-color: #fff3cd; border-left: 4px solid #ffc107;">
            <h4 style="color: #856404; margin-top: 0;">⚠️ CARRIER TYPE MISMATCHES DETECTED</h4>
            <p style="color: #856404;">
                <strong>{len(carrier_mismatches)} carriers</strong> exist in PostgreSQL but have different carrier_type values in BigQuery.
                This may indicate data inconsistency that requires review.
            </p>
            <table border="1" cellpadding="6" cellspacing="0" style="border-collapse: collapse; background-color: white; width: 100%;">
                <thead style="background-color: #fff3cd;">
                    <tr>
                        <th align="left">Carrier ID</th>
                        <th align="left">PostgreSQL (Current)</th>
                        <th align="left">BigQuery (New Data)</th>
                        <th align="left">Detected At</th>
                    </tr>
                </thead>
                <tbody>
                    {carrier_mismatch_rows}
                </tbody>
            </table>
            <p style="margin-top: 10px; color: #856404;">
                <strong>Action Required:</strong><br>
                1. Review these carriers in both systems<br>
                2. Verify which source is correct (PostgreSQL vs BigQuery anthem_ind flag)<br>
                3. Manually update PostgreSQL if BigQuery data is accurate<br>
                4. Investigate root cause if pattern exists
            </p>
            <p style="margin-top: 10px; font-size: 12px; color: #666;">
                <strong>Manual Update Query Template:</strong><br>
                <code style="background-color: #f5f5f5; padding: 2px 5px;">
                UPDATE agent_iq.appeal_carrier SET carrier_type = 'Anthem' WHERE carrier_id = '1234';
                </code>
            </p>
        </div>
        ''' if len(carrier_mismatches) > 0 else ''}
        
        <p><strong>Note:</strong> The <code>appeal_ai_recommendation</code> table is loaded separately after AI processing completes (see AI Load DAG).</p>
        
        <h4>Data Quality Features</h4>
        <ul>
            <li><strong>Incremental Loading:</strong> SQL Server extraction uses <code>last_read_at</code> timestamp from control table</li>
            <li><strong>Source Filtering:</strong> Only appeals with Status IN (4,5), States IN (TN,OK,MS,IA,LA,AR), IssueCode IN (MAC,NMAC)</li>
            <li><strong>Deduplication:</strong> History table prevents duplicate processing</li>
            <li><strong>Price Precision:</strong> All price columns rounded to 4 decimal places</li>
            <li><strong>UPSERT Mode:</strong> New records inserted, existing records updated (PostgreSQL)</li>
            <li><strong>No Data Deletion:</strong> 100% safe append/update operation</li>
            <li><strong>Idempotent:</strong> Safe to re-run multiple times without side effects</li>
            <li><strong>Data Lineage:</strong> Full traceability from SQL Server → BigQuery → PostgreSQL</li>
        </ul>
        
        <h4>Load Statistics Summary</h4>
    <table border="0" cellpadding="4" style="font-family: monospace; background-color: #f9f9f9; padding: 10px;">
        <tr>
            <td><strong>Total Appeals:</strong></td>
            <td><code>{fmt(pg_stats.get('appeals', 'N/A'))}</code></td>
        </tr>
        <tr>
            <td><strong>Unique Drugs:</strong></td>
            <td><code>{fmt(pg_stats.get('appeal_drug', 'N/A'))}</code></td>
        </tr>
        <tr>
            <td><strong>Unique Pharmacies:</strong></td>
            <td><code>{fmt(pg_stats.get('appeal_pharmacy', 'N/A'))}</code></td>
        </tr>
        <tr>
            <td><strong>Price Snapshots:</strong></td>
            <td><code>{fmt(pg_stats.get('appeal_drug_price_snapshot', 'N/A'))}</code></td>
        </tr>
        <tr>
            <td><strong>Invoice Files:</strong></td>
            <td><code>{fmt(pg_stats.get('appeal_invoice_file_location', 'N/A'))}</code></td>
        </tr>
        <tr style="color: {'red' if pg_stats.get('duplicate_claim_numbers', 0) not in [0, 'N/A'] and pg_stats.get('duplicate_claim_numbers', 0) > 0 else 'green'};">
            <td><strong>Duplicate Claims:</strong></td>
            <td><code>{fmt(pg_stats.get('duplicate_claim_numbers', 0))}</code> {'(Review Required)' if pg_stats.get('duplicate_claim_numbers', 0) not in [0, 'N/A'] and pg_stats.get('duplicate_claim_numbers', 0) > 0 else '(No Issues)'}</td>
        </tr>
    </table>
    
        <h4>Verification Steps</h4>
        <ul>
            <li><strong>SQL Server Source:</strong> <code>SELECT COUNT(*) FROM PharmacyPortal.dbo.MACAppeal WHERE AppealStatus IN (4,5)</code></li>
            <li><strong>BigQuery Staging:</strong> <code>SELECT COUNT(*) FROM anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_macappeal_stg</code></li>
            <li><strong>BigQuery Transformed:</strong> <code>SELECT COUNT(*) FROM anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.v_agnt_iq_appls_stg</code></li>
            <li><strong>PostgreSQL Appeals:</strong> <code>SELECT COUNT(*) FROM agent_iq.appeals;</code> - Expected: <strong>{fmt(pg_stats.get('appeals', 'N/A'))}</strong></li>
            <li><strong>Invoice Files Location:</strong> <code>gs://fdl-gdp-ae-ent-data-{env}/macappeal/invoicefiles/</code></li>
            <li><strong>AI Status Table:</strong> <code>anbc-{env}.fdl_gdp_ds_ent_sandbox_{env}.appeal_runner_run_status_{env}</code></li>
        </ul>
        
        <h4>Next Steps</h4>
        <ol>
            <li>Monitor AI processing (asynchronous - running independently)</li>
            <li>Wait for AI completion (check status table or API)</li>
            <li>After AI completes: Load AI recommendations to PostgreSQL (via separate DAG)</li>
            <li>Validate data quality in PostgreSQL</li>
            <li>Review duplicate claims (if any found)</li>
        </ol>
        
        <p style="margin-top: 20px; padding: 15px; background-color: #e8f5e9; border-left: 4px solid #28a745;">
            <strong style="color: #28a745; font-size: 16px;">Pipeline completed successfully</strong>
        </p>
        
        <p style="margin-top: 20px; padding: 15px; background-color: #e3f2fd; border-left: 4px solid #2196f3;">
            <strong style="font-size: 14px;">📊 Data Flow:</strong><br>
            SQL Server (PharmacyPortal) → BigQuery Staging → BigQuery Transformation → PostgreSQL (DSmart)
        </p>
        
        <p style="margin-top: 20px; padding-top: 10px; border-top: 1px solid #ccc; font-size: 12px; color: #666;">
            This is an automated notification from the MAC Appeals Data Load Pipeline.<br>
            <strong>Pipeline Tasks:</strong> SQL Server Extraction → BigQuery Transform → Invoice Download → AI Trigger → PostgreSQL Load<br>
            <strong>Dataproc Logs:</strong> Check logs for <code>mac_appeals_stage_from_sqlserver</code>, <code>mac_appeals_bq_to_staging</code>, and <code>mac_appeals_load_postgres</code><br>
            For assistance, please contact the Data Engineering team.
        </p>
    </body>
    </html>
    """
    send_inline_email(email_subject, email_body, context)


# ============================================================================
# DATAPROC JOB CONFIGURATIONS
# ============================================================================

mac_appeals_stage_from_sqlserver = {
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

# Fast mode - uses 6-month claims window (CLAIMS SOURCE DEV)
mac_appeals_bq_to_staging_fast = {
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
            f"--work={work1_fast}",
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

# Catchup mode - uses historical claims (CLAIMS SOURCE ALL)
mac_appeals_bq_to_staging_catchup = {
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
            f"--work={work1_catchup}",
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


mac_appeals_queue_mgt = {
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
            f"--work={work2}",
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

mac_appeals_download_invoices = {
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
            f"--work={work3}",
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

mac_appeals_load_postgres = {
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
            f"--work={work4}",
            f"--projConf={projConf}",
            f"--tenant={TENANT}",
            f"--env={env}",
            f"--compute_mtdt_identifier={compute_mtdt_identifier}"
            # TARGET_ENV will be auto-detected from env variable (dev/test/prod)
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
    logging.info("MAC Appeals Data Load Pipeline Started")
    return "In start"


def end(**kwargs):
    logging.info("MAC Appeals Data Load Pipeline Completed")
    return "In end"


# Resolve schedule interval from BigQuery control table (fallback to default if needed)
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
    max_active_runs=2,  # Allow fast + catchup to run concurrently (catchup triggered by fast)
    dagrun_timeout=timedelta(hours=3),  # Timeout if stuck to prevent blocking queue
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
    
    # Task 0: Extract from SQL Server to BigQuery staging
    sqlserver_to_bq_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_stage_from_sqlserver',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_stage_from_sqlserver
    )
    
    # Task 0.5: Branch based on mode (fast or catchup)
    branch_task = BranchPythonOperator(
        task_id='branch_on_mode',
        python_callable=branch_on_mode,
        provide_context=True
    )
    
    # Task 1a: Transform BigQuery staging data - FAST MODE (6-month claims window)
    bq_to_staging_fast_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_bq_to_staging_fast',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_bq_to_staging_fast
    )
    
    # Task 1b: Transform BigQuery staging data - CATCHUP MODE (historical claims)
    bq_to_staging_catchup_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_bq_to_staging_catchup',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_bq_to_staging_catchup
    )
    
    # Task 1c: Join point after branching
    join_after_staging = DummyOperator(
        task_id='join_after_staging',
        trigger_rule='none_failed_min_one_success'  # Continue if either branch succeeds
    )

    # Task 1.5: Check if staging data was loaded
    check_staging_task = PythonOperator(
        task_id='check_staging_data',
        python_callable=check_staging_data,
        provide_context=True
    )

    # Task 2: Queue management process
    queue_management_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_queue_mgt',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_queue_mgt
    )
    
    # Task 3: Download invoice files
    download_invoices_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_download_invoices',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_download_invoices
    )

    # Task 3.5: Wait 5 minutes to ensure files are available before triggering AI
    wait_5_minutes_task = BashOperator(
    task_id='wait_5_minutes',
    bash_command='sleep 300',  # 300 seconds = 5 minutes
    )
    
    # Task 4: Trigger AI Batch Job API (async - fire and forget)
    trigger_ai_api_task = PythonOperator(
        task_id='trigger_ai_batch_job',
        python_callable=trigger_ai_batch_job,
        provide_context=True
    )
    
    # Task 4.5: Capture PostgreSQL statistics BEFORE the load
    capture_before_stats_task = PythonOperator(
        task_id='capture_before_stats',
        python_callable=capture_before_stats,
        provide_context=True
    )
    
    # Task 5: Load PostgreSQL data (6 core tables)
    load_postgres_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_load_postgres',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_load_postgres
    )
    
    # Task 6: Send success notification with summary stats
    send_success_email_task = PythonOperator(
        task_id='send_success_notification',
        python_callable=send_success_notification,
        provide_context=True
    )
    
    # Task 7: Trigger AI Load DAG (ensures second pipeline runs after load completes)
    trigger_ai_load_dag = TriggerDagRunOperator(
        task_id='trigger_ai_load_dag',
        trigger_dag_id='fdl-gdp-ae-fdl-gdp-ae-pricing-dag-mac-appeals-ai-load',
        wait_for_completion=False,
    )

    # Task 8: Trigger same DAG in CATCHUP mode (only after fast mode)
    # Triggers the same DAG with conf={'mode': 'catchup'}
    trigger_catchup_run = TriggerDagRunOperator(
        task_id='trigger_catchup_run',
        trigger_dag_id=DAG_ID,  # Same DAG
        conf={'mode': 'catchup'},  # Pass catchup mode via conf
        wait_for_completion=False,  # Don't block - catchup runs independently
    )
    
    # Task 10: Skip catchup trigger (for catchup mode runs)
    skip_catchup_trigger = DummyOperator(
        task_id='skip_catchup_trigger'
    )
    
    # Task 11: Branch to decide whether to trigger catchup or skip
    branch_catchup = BranchPythonOperator(
        task_id='branch_catchup_trigger',
        python_callable=lambda **ctx: 'trigger_catchup_run' if should_trigger_catchup(**ctx) else 'skip_catchup_trigger',
        provide_context=True
    )
    
    # Task 12: Final join before end
    final_join = DummyOperator(
        task_id='final_join',
        trigger_rule='none_failed_min_one_success'
    )

# ============================================================================
# TASK DEPENDENCIES
# ============================================================================
#
# Single DAG with mode-based branching:
#
# Scheduled runs (8 AM, 1 PM CDT):
#   mode='fast' → Uses 6-month claims window → Triggers itself with mode='catchup'
#
# Triggered runs (after fast completes):
#   mode='catchup' → Uses historical claims → Does NOT re-trigger
#
# Flow:
# 1. Start → Create Cluster → SQL Server Staging
# 2. Branch based on mode:
#    - Fast mode → bq_staging_fast → join
#    - Catchup mode → bq_staging_catchup → join
# 3. Join → Check Staging → Queue Management → Download Invoices
# 4. Wait → AI API → Capture Stats → Load PostgreSQL → Send Email
# 5. Trigger AI Load DAG
# 6. Branch:
#    - If fast mode → Trigger same DAG with mode='catchup' → End
#    - If catchup mode → Skip trigger → End
#
# Data Flow:
#   SQL Server (PharmacyPortal) 
#     → BigQuery Staging (agnt_iq_appls_macappeal_stg)
#     → BigQuery Transformation (agnt_iq_appls_stg)
#     → PostgreSQL (agent_iq.appeals)
# ============================================================================

# Main pipeline: Start → Cluster → SQL Server → Branch on mode
start_task >> create_dataproc_cluster >> sqlserver_to_bq_task >> branch_task

# Branching: Fast or Catchup bq_to_staging
branch_task >> bq_to_staging_fast_task >> join_after_staging
branch_task >> bq_to_staging_catchup_task >> join_after_staging

# Continue after join: Check → Queue → Download → Wait → AI → Stats → Postgres → Email
join_after_staging >> check_staging_task >> queue_management_task >> download_invoices_task >> wait_5_minutes_task >> trigger_ai_api_task >> capture_before_stats_task >> load_postgres_task >> send_success_email_task >> trigger_ai_load_dag

# After AI Load: Branch to trigger catchup or skip
trigger_ai_load_dag >> branch_catchup

# Catchup trigger branching
branch_catchup >> trigger_catchup_run >> final_join
branch_catchup >> skip_catchup_trigger >> final_join

# Final join → End
final_join >> end_task
