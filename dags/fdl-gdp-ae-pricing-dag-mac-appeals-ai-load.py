#!/usr/bin/env python
# coding: utf-8
# Author: Abhishek Teli
# Description: MAC Appeals AI Load - Load AI Recommendations to PostgreSQL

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
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
import logging
from airflow.utils.email import send_email
from google.cloud import bigquery
import google.auth
from google.auth import impersonated_credentials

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

DEFAULT_SCHEDULE_INTERVAL = None  # Trigger-only by default
schedule_interval = None  # Will be resolved via BigQuery schedule config
STATIC_RECIPIENT_EMAILS = [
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
    "PetersR1@cvshealth.com",
    "hwangje.lee@cvshealth.com",
    "dafina.ikonomova@cvshealth.com",
    "jaiesh.muske@cvshealth.com",
    "anna.posternak@cvshealth.com",
    "hamsa.seshadri2@cvshealth.com",
    "akhila.gude3@cvshealth.com",
    "ramya.kanagala@cvshealth.com",
    "priyanka.jaiswal@cvshealth.com",
    "pooja.aryamane@cvshealth.com",
    "clarita.vaughn@cvshealth.com",
    "Syeda.Fatima7@cvshealth.com",
    "amey.gupte@cvshealth.com",
    "boris.lyubomirsky@cvshealth.com",
    "cynthia.shields@cvshealth.com",
    "sharyn.flanagan2@cvshealth.com",
    "yvelisse.anderson2@cvshealth.com",
    "akshay.ganga@cvshealth.com",
    "ambili.linishraj2@cvshealth.com",
    "anupamamysore.ganesh@cvshealth.com",
    "arthi.rajasekaran@cvshealth.com",
    "bindu.srinivasan@cvshealth.com",
    "karthik.mokkapati@cvshealth.com",
    "priyanka.kumari10@cvshealth.com",
    "rajeev.ramineni@cvshealth.com",
    "shreya.rao@cvshealth.com",
    "sukarna.sahu2@cvshealth.com",
    "tejosushama.koppineni@cvshealth.com",
    "shilpiroy.sarker@cvshealth.com",
    "kevin.hadley@cvshealth.com",
    "renee.wantland2@cvshealth.com",
    "dheerajchandra.rallabandi@cvshealth.com",
    "samarth.shivakumar@cvshealth.com",
    "marijana.milanovicfurundzic@cvshealth.com"
]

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
    email_list = STATIC_RECIPIENT_EMAILS

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"
    email_list = STATIC_RECIPIENT_EMAILS

# ============================================================================
# DAG SCHEDULE CONTROL TABLE
# ============================================================================

SCHEDULE_CONFIG_TABLE = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.dag_schedule_config"

# ============================================================================
# APPEAL USER TABLE
# ============================================================================

APPEAL_USER_TABLE = f"anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.agnt_iq_appeal_user"

# ============================================================================
# BUCKET CONFIGURATION
# ============================================================================

CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}"
DATA_BUCKET = f"{TENANT}-ent-data-{env}"

# ============================================================================
# WORK MODULES (PySpark Jobs)
# ============================================================================

work = "mac_appeal.mac_appeals_load_ai_recommendations"

# Configurations
projConf = "algo.projConf_algo"
sysConf = "sndbx.fdp_env"  # Framework auto-prepends sndbx/production based on env

# ============================================================================
# DAG METADATA
# ============================================================================

DAG_TAGS = [f"tenant:{TENANT}", "owner:abhishek.teli@cvshealth.com", "mac-appeals", "ai-load"]
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-mac-appeals-ai-load"

# ============================================================================
# PROCESS CONFIGURATION
# ============================================================================

lob = 'Caremark'
product = 'MAC_APPEALS'
process_name = 'MAC_APPEALS_AI_LOAD'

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


def fetch_recipient_emails():
    """Fetch active user emails from BigQuery, fallback to static list on errors."""
    query = f"""
        SELECT DISTINCT email
        FROM `{APPEAL_USER_TABLE}`
        WHERE is_active = TRUE
          AND email IS NOT NULL
          AND user_id <> 0;
    """
    try:
        client = get_imper_cred()
        rows = list(client.query(query).result())
        emails = []
        for row in rows:
            email = str(row.email).strip().lower()
            if email:
                emails.append(email)
        unique_emails = sorted(set(emails))
        if unique_emails:
            logging.info("Loaded %s active emails from BigQuery.", len(unique_emails))
            return unique_emails
        logging.warning("No active emails found in BigQuery; using static list.")
    except Exception as exc:
        logging.warning("Failed to fetch emails from BigQuery: %s; using static list.", exc)
    return STATIC_RECIPIENT_EMAILS

# Load recipients after env overrides
RECIPIENT_EMAILS = fetch_recipient_emails()
email_list = RECIPIENT_EMAILS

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


def send_inline_email(subject, body, context):
    """Send inline email notification"""
    try:
        send_email(
            to=email_list,
            subject=subject,
            html_content=body
        )
    except Exception as e:
        logging.error(f"Failed to send email: {e}")


def send_success_notification(**context):
    """
    Send success email with AI load statistics.
    Queries BigQuery control tables for load statistics and QC rejects.
    """
    logging.info(f"{'='*80}")
    logging.info(f"SENDING AI LOAD SUCCESS NOTIFICATION")
    logging.info(f"{'='*80}")
    
    current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    
    # Initialize BigQuery client with impersonated credentials
    # This allows Airflow to query BigQuery tables by impersonating the service account
    client = get_imper_cred()
    logging.info(f"BigQuery client initialized with impersonated credentials for: {resource_sa}")
    
    # Read statistics from control table
    control_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_ai_load_control"
    
    stats_query = f"""
        SELECT 
            last_run_ts,
            last_processed_at,
            total_run_ids,
            total_appeals_processed
        FROM `{control_table}`
        LIMIT 1
    """
    
    try:
        result = list(client.query(stats_query).result())
        
        if result:
            row = result[0]
            # Safely convert timestamps to strings, handling NULL values
            try:
                last_run_ts_str = str(row.last_run_ts) if row.last_run_ts is not None else 'N/A (no runs yet)'
            except:
                last_run_ts_str = 'N/A'
            
            try:
                last_processed_at_str = str(row.last_processed_at) if row.last_processed_at is not None else 'N/A (not processed yet)'
            except:
                last_processed_at_str = 'N/A'
            
            stats = {
                'last_run_ts': last_run_ts_str,
                'last_processed_at': last_processed_at_str,
                'total_run_ids': row.total_run_ids or 0,
                'total_appeals_processed': row.total_appeals_processed or 0,
                'processed_date': current_time
            }
            logging.info(f"✓ Control table statistics retrieved successfully")
        else:
            logging.warning(f"⚠️  Control table exists but is empty - no AI loads have run yet")
            stats = {
                'last_run_ts': 'N/A (no runs yet)',
                'last_processed_at': 'N/A (not processed yet)',
                'total_run_ids': 0,
                'total_appeals_processed': 0,
                'processed_date': current_time
            }
    except Exception as e:
        logging.error(f"Error reading control table: {e}")
        import traceback
        logging.error(f"Traceback: {traceback.format_exc()}")
        stats = {
            'last_run_ts': 'Error (see logs)',
            'last_processed_at': 'Error (see logs)',
            'total_run_ids': 0,
            'total_appeals_processed': 0,
            'processed_date': current_time
        }
    
    # Read QC rejects count
    qc_reject_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_ai_qc_rejects"
    
    qc_query = f"""
        SELECT 
            qc_reason,
            COUNT(*) as count
        FROM `{qc_reject_table}`
        WHERE DATE(rejected_at) = CURRENT_DATE()
        GROUP BY qc_reason
    """
    
    try:
        qc_results = list(client.query(qc_query).result())
        qc_stats = {row.qc_reason: row.count for row in qc_results}
        total_qc_failed = sum(qc_stats.values())
    except Exception as e:
        logging.warning(f"Error reading QC rejects: {e}")
        qc_stats = {}
        total_qc_failed = 0
    
    # Format numbers
    def fmt(num):
        return f"{num:,}"
    
    # Generate HTML email
    subject = f"MAC Appeals AI Load Complete - Appeals Successfully Loaded into AgentIQ - {env.upper()} - {stats['processed_date']}"
    
    html_content = f"""
    <html>
    <head>
        <style>
            body {{ font-family: Arial, sans-serif; font-size: 14px; color: #333; }}
            .header {{ background-color: #28a745; color: white; padding: 20px; text-align: center; }}
            h1 {{ margin: 0; font-size: 24px; }}
            .content {{ padding: 20px; }}
            .stats-box {{ background-color: #f8f9fa; border-left: 4px solid #28a745; padding: 15px; margin: 20px 0; }}
            .warning-box {{ background-color: #fff3cd; border-left: 4px solid #ffc107; padding: 15px; margin: 20px 0; }}
            table {{ border-collapse: collapse; width: 100%; margin: 20px 0; }}
            th, td {{ border: 1px solid #ddd; padding: 12px; text-align: left; }}
            th {{ background-color: #007bff; color: white; }}
            .metric {{ font-size: 24px; font-weight: bold; color: #007bff; }}
            .footer {{ margin-top: 30px; padding-top: 20px; border-top: 1px solid #ddd; font-size: 12px; color: #666; }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>MAC Appeals AI Load - Completed Successfully</h1>
            <p>Environment: {env.upper()} | {stats['processed_date']}</p>
        </div>
        
        <div class="content">
            <h2>Load Statistics Summary</h2>
            
            <div class="stats-box">
                <h3>Successfully Loaded</h3>
                <table>
                    <tr>
                        <th>Metric</th>
                        <th>Count</th>
                    </tr>
                    <tr>
                        <td><strong>AI Run IDs Processed</strong></td>
                        <td class="metric">{fmt(stats['total_run_ids'])}</td>
                    </tr>
                    <tr>
                        <td><strong>Total Appeals Loaded</strong></td>
                        <td class="metric">{fmt(stats['total_appeals_processed'])}</td>
                    </tr>
                </table>
            </div>
            
            {'<div class="warning-box">' if total_qc_failed > 0 else '<div class="stats-box">'}
                <h3>{'QC Rejections' if total_qc_failed > 0 else 'QC Validation Results'}</h3>
                <p><strong>Total QC Rejected (Today):</strong> {fmt(total_qc_failed)}</p>
                {f'''
                <table>
                    <tr>
                        <th>Rejection Reason</th>
                        <th>Count</th>
                    </tr>
                    {''.join([f"<tr><td>{reason}</td><td>{count}</td></tr>" for reason, count in qc_stats.items()])}
                </table>
                ''' if qc_stats else '<p>No QC rejections found today - All validations passed</p>'}
            </div>
            
            <div class="stats-box">
                <h3>Timestamp Information</h3>
                <table>
                    <tr>
                        <th>Timestamp</th>
                        <th>Value</th>
                    </tr>
                    <tr>
                        <td><strong>Last Run TS</strong></td>
                        <td>{stats['last_run_ts']}</td>
                    </tr>
                    <tr>
                        <td><strong>Last Processed At</strong></td>
                        <td>{stats['last_processed_at']}</td>
                    </tr>
                </table>
            </div>
            
            <div class="stats-box">
                <h3>Process Information</h3>
                <ul>
                    <li><strong>DAG Name:</strong> fdl-gdp-ae-pricing-dag-mac-appeals-ai-load</li>
                    <li><strong>PySpark Job:</strong> mac_appeals_load_ai_recommendations.py</li>
                    <li><strong>Target Table:</strong> agent_iq.appeal_ai_recommendation</li>
                    <li><strong>Load Type:</strong> Smart UPSERT (Insert new, Update changed, Skip unchanged/decided)</li>
                    <li><strong>QC Reject Table:</strong> agnt_iq_ai_qc_rejects</li>
                    <li><strong>Control Table:</strong> agnt_iq_ai_load_control</li>
                </ul>
            </div>
            
            <div class="footer">
                <p>This is an automated notification from the MAC Appeals AI Load Pipeline.</p>
                <p>For assistance or questions, please contact the Data Engineering team.</p>
                <p><em>Generated: {current_time}</em></p>
            </div>
        </div>
    </body>
    </html>
    """
    
    # Send email
    logging.info(f"Sending success email to: {email_list}")
    send_inline_email(subject, html_content, context)
    logging.info(f"Success email sent successfully")


# ============================================================================
# PYSPARK JOB CONFIGURATION
# ============================================================================

mac_appeals_ai_load_job = {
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
    logging.info("MAC Appeals AI Load Pipeline Started")
    return "In start"


def end(**kwargs):
    logging.info("MAC Appeals AI Load Pipeline Completed")
    return "In end"


# Resolve schedule interval (expected to remain None unless explicitly scheduled)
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
        task_id='create_dataproc_cluster',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        poke_interval=60,
        conf={"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param": "2.1.20-ubuntu20"}
    )
    
    # Load AI Recommendations (PySpark Job)
    load_ai_recommendations_task = DataprocSubmitJobOperator(
        task_id='mac_appeals_load_ai_recommendations',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=mac_appeals_ai_load_job
    )
    
    # Send success notification with statistics
    send_success_email_task = PythonOperator(
        task_id='send_success_notification',
        python_callable=send_success_notification,
        provide_context=True
    )

    # Trigger appeal status DAG after AI load completes
    trigger_status_dag = TriggerDagRunOperator(
        task_id='trigger_appeal_status',
        trigger_dag_id='fdl-gdp-ae-fdl-gdp-ae-pricing-dag-mac-appeals-status',
        wait_for_completion=False,
    )

# ============================================================================
# TASK DEPENDENCIES
# ============================================================================
#
# Pipeline Flow:
# 1. Start → Create Dataproc Cluster
# 2. Create Cluster → Load AI Recommendations (PySpark)
#    - Polls AI status table for new run_ids (1.5 hours max)
#    - Retrieves AI output data from BigQuery
#    - Gets latest instance per appeal
#    - Performs QC validation
#    - Smart UPSERT to PostgreSQL (appeal_ai_recommendation)
# 3. Load AI → Send Success Email (with statistics)
# 4. Send Email → End
#
# Note: This DAG can be triggered by mac-appeals-data-load DAG
#       or run independently/manually (cluster creation included)
# ============================================================================

start_task >> create_dataproc_cluster >> load_ai_recommendations_task >> send_success_email_task >> trigger_status_dag >> end_task
