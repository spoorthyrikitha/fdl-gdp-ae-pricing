#!/usr/bin/env python
# coding: utf-8
# Author : Abhishek Teli


from datetime import datetime
import os
import sys
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator,
)
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
import logging
import pandas as pd
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery, storage
from pendulum import timezone

# Define tenant
TENANT = "fdl-gdp-ae"
CLUSTER_NM_STR = "calpers-rpt"
current_time = datetime.now().strftime("%Y%m%d")
CLUSTER_NM_PARAM = f'{{{{ (dag_run.conf.get("cluster_nm_param", "{CLUSTER_NM_STR}-{current_time}") if dag_run else "CLUSTER_NM_STR-{current_time}") }}}}'
cluster_name = f"{TENANT}-{CLUSTER_NM_PARAM}-cluster"


# Constant vars
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
GCP_ENV = PROJECT_ID.replace("anbc-", "")
SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-dev-share"
REGION = "us-east4"
DAG_REPO = "fdl-gdp-ae-pricing"
BACKBONE_DAG_REPO = "fdl-dataprocessing-framework"
env = "dev"
COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
LOB = 'ent'
compute_mtdt_identifier = f"{TENANT}-{LOB}"


# Tenant specific vars
group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key = f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]

schedule_interval = "0 14 * * 1"  # Every Monday at 9 AM CST (14:00 UTC)
email_list = ['GER_OPS_DE_SUPPORT@CVSHealth.com', 'abhishek.teli@cvshealth.com', 'Courtney.Okrie@cvshealth.com', 'Shashi.Thakur@cvshealth.com', 'Leonard.Higham@cvshealth.com', 'Ryan.Beaufeaux@cvshealth.com']

if PROJECT_ID == "anbc-test":
    env = "test"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpq"
    resource_sa = f"gcent-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-test-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-test-share"

    schedule_interval = "0 14 * * 1"
    email_list = ['GER_OPS_DE_SUPPORT@CVSHealth.com', 'abhishek.teli@cvshealth.com', 'Courtney.Okrie@cvshealth.com', 'Shashi.Thakur@cvshealth.com', 'Leonard.Higham@cvshealth.com', 'Ryan.Beaufeaux@cvshealth.com']

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"

    schedule_interval = "0 14 * * 1"
    email_list = ['GER_OPS_DE_SUPPORT@CVSHealth.com', 'abhishek.teli@cvshealth.com', 'Courtney.Okrie@cvshealth.com', 'Shashi.Thakur@cvshealth.com', 'Leonard.Higham@cvshealth.com', 'Ryan.Beaufeaux@cvshealth.com']


# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}"

# Work module
work0 = "reporting.prc_cmk_calpers_reporting"

# Configurations
projConf = "algo.projConf_algo"
sysConf = "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:GDP_Pricing_Management_Team@CVSHealth.com"]
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-calpers-reporting"


ct_tz = timezone("America/Chicago")

default_dag_args = {
    "start_date": datetime(2026, 4, 7, tzinfo=ct_tz),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False
}

custom_email_operator.recipient_email_list = default_dag_args["email"]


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


def get_imper_cred():
    credentials, project_id = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    target_credentials = impersonated_credentials.Credentials(
        source_credentials=credentials,
        target_principal=resource_sa,
        target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
        lifetime=500,
    )
    client = storage.Client(credentials=target_credentials, project=COMPUTE_PROJECT_ID)
    return client


def send_calpers_report_email(**context):
    """
    Download the CalPERS Excel report from GCS (generated by PySpark job)
    and send it via email.
    """
    logging.info(f"{'='*80}")
    logging.info(f"SENDING CALPERS REPORT EMAIL")
    logging.info(f"{'='*80}")

    report_date_str = datetime.now().strftime('%Y-%m-%d')
    excel_filename = f"CalPERS_Reporting_{report_date_str}.xlsx"
    local_path = f"/tmp/{excel_filename}"

    # Download Excel from GCS
    gcs_bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    gcs_object_path = f"reporting/calpers/{excel_filename}"

    try:
        storage_client = get_imper_cred()
        bucket = storage_client.get_bucket(gcs_bucket_name)
        blob = bucket.blob(gcs_object_path)
        blob.download_to_filename(local_path)
        logging.info(f"Downloaded Excel from gs://{gcs_bucket_name}/{gcs_object_path}")
    except Exception as e:
        logging.warning(f"Could not download Excel from GCS: {e}")
        logging.info("Sending email without attachment.")
        email_subject = f"CalPERS Weekly Price Impact Report [{env.upper()}] ({report_date_str})"
        email_body = f"""
        <html>
        <body style="font-family: Arial, sans-serif; font-size: 14px; color: #333; line-height: 1.6;">
            <p>Dear Team,</p>
            <p>The CalPERS weekly price impact report for <b>{report_date_str}</b> completed,
            but no data was found for the previous week (Monday to Sunday) (both IMP MODEL and PRICING HIST had 0 records).</p>
            <p style="margin-top: 20px; font-size: 12px; color: #888;">
                This is an automated report from the CalPERS Reporting pipeline.<br>
                Environment: {env.upper()}
            </p>
        </body>
        </html>
        """
        send_inline_email(email_subject, email_body, context)
        return

    email_subject = f"CalPERS Weekly Price Impact Report [{env.upper()}] ({report_date_str})"
    email_body = f"""
    <html>
    <body style="font-family: Arial, sans-serif; font-size: 14px; color: #333; line-height: 1.6;">
        <p>Dear Team,</p>
        <p>The CalPERS weekly price impact report for <b>{report_date_str}</b> is ready.
        Please find the report attached.</p>
        <p style="margin-top: 20px; font-size: 12px; color: #888;">
            This is an automated report from the CalPERS Reporting pipeline.<br>
            Environment: {env.upper()}
        </p>
    </body>
    </html>
    """

    try:
        send_inline_email(email_subject, email_body, context, files=[local_path])
        logging.info(f"CalPERS report email sent to: {email_list} (with Excel: {excel_filename})")
    finally:
        if os.path.exists(local_path):
            os.remove(local_path)
            logging.info(f"Cleaned up local file: {local_path}")


def send_failure_notification(**context):
    """Send failure email if the CalPERS reporting PySpark job fails."""
    current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    email_subject = f"CalPERS Reporting - FAILED - {env.upper()} - {datetime.today().date()}"
    email_body = f"""
    <html>
    <body style="font-family: Arial, sans-serif; font-size: 14px; color: #333;">
        <h3 style="color: #dc3545; border-bottom: 2px solid #dc3545; padding-bottom: 10px;">
            CalPERS Reporting - FAILED
        </h3>
        <p>Dear Team,</p>
        <p>The CalPERS weekly reporting job has <strong style="color: red;">FAILED</strong>.</p>

        <h4>Environment Details</h4>
        <table style="border-collapse: collapse; margin: 10px 0;">
            <tr><td style="padding: 5px; font-weight: bold;">Environment:</td><td style="padding: 5px;">{env.upper()}</td></tr>
            <tr><td style="padding: 5px; font-weight: bold;">DAG ID:</td><td style="padding: 5px;">{DAG_ID}</td></tr>
            <tr><td style="padding: 5px; font-weight: bold;">Failed At:</td><td style="padding: 5px;">{current_time}</td></tr>
            <tr><td style="padding: 5px; font-weight: bold;">PySpark Job:</td><td style="padding: 5px;">prc_cmk_calpers_reporting.py</td></tr>
        </table>

        <h4>Action Required</h4>
        <ul>
            <li>Check Dataproc job logs for the <code>prc_cmk_calpers_reporting</code> task</li>
            <li>Re-trigger DAG after fixing the issue</li>
        </ul>

        <p style="margin-top: 20px; padding-top: 10px; border-top: 1px solid #ccc; font-size: 12px; color: #666;">
            This is an automated notification from the CalPERS Reporting Pipeline.
        </p>
    </body>
    </html>
    """
    send_inline_email(email_subject, email_body, context)


prc_cmk_calpers_reporting_job = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
        },
        "args": [f"--sysConf={sysConf}", f"--work={work0}", f"--projConf={projConf}", f"--tenant={TENANT}", f"--env={env}", f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
            f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip",
        ],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}


def start(**kwargs):
    return "In start"


def end(**kwargs):
    return "In end"


with models.DAG(DAG_ID, schedule_interval=schedule_interval, catchup=False, on_success_callback=custom_callable_func,
                on_failure_callback=custom_callable_func, default_args=default_dag_args, tags=DAG_TAGS) as dag:

    start = PythonOperator(
        dag=dag,
        task_id="start",
        python_callable=start
    )

    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )

    create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
        task_id='create_dataproc_cluster_external_trigger',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        poke_interval=60,
        conf={"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param": "2.1.20-ubuntu20"}
    )

    prc_cmk_calpers_reporting = DataprocSubmitJobOperator(
        task_id='prc_cmk_calpers_reporting',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_cmk_calpers_reporting_job
    )

    send_calpers_report_email_task = PythonOperator(
        task_id='send_calpers_report_email',
        python_callable=send_calpers_report_email,
        provide_context=True
    )

    send_failure_email_task = PythonOperator(
        task_id='send_failure_notification',
        python_callable=send_failure_notification,
        provide_context=True,
        trigger_rule='one_failed'
    )

start >> create_dataproc_cluster_external_trigger >> prc_cmk_calpers_reporting >> send_calpers_report_email_task >> end
prc_cmk_calpers_reporting >> send_failure_email_task
