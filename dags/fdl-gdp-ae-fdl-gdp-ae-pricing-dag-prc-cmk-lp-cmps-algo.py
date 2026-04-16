#!/usr/bin/env python
# coding: utf-8
# Author: Ajay Nawale

# =========================================================
# Imports
# =========================================================
import os
import sys
import json
import logging
import tempfile
import subprocess
from datetime import datetime, timedelta

import pandas as pd
import requests
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery, storage

from airflow import models
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
# from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.dates import days_ago
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.email_operator import EmailOperator
from airflow.utils.email import send_email
from airflow.exceptions import AirflowSkipException

# Add custom email utils to path
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func

# =========================================================
# Tenant and Environment Setup
# =========================================================
TENANT = "fdl-gdp-ae"
CLUSTER_NM_PARAM = "lp-cmps"
cluster_name = f"{TENANT}-{CLUSTER_NM_PARAM}-cluster"

PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
GCP_ENV = PROJECT_ID.replace("anbc-", "")
REGION = "us-east4"
DAG_REPO = "fdl-gdp-ae-pricing"
BACKBONE_DAG_REPO = "fdl-dataprocessing-framework"
env = "dev"
COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
LOB = "ent"
compute_mtdt_identifier = f"{TENANT}-{LOB}"

# Default values for dev
SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-dev-share"
group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key = (
    f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/"
    f"cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
)
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]
# CST: Daily at 9:30 AM, 11:30 AM, 2:30 PM, and 5:30 PM on weekdays
schedule_interval = '30 15,17,20,23 * * 1-5'
email_list = ["ajay.nawale@cvshealth.com"]

# =========================================================
# Environment overrides
# =========================================================
if PROJECT_ID == "anbc-test":
    env = "test"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpq"
    resource_sa = f"gcent-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = (
        f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/"
        f"cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    )
    DATAPROC_TAGS = ["dataproc-allow-internal-test-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-test-share"
    schedule_interval ='30 15,17,20,23 * * 1-5'
    email_list = ['GDP_Pricing_Management_Team@CVSHealth.com']

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = (
        f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/"
        f"cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    )
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"
    schedule_interval ='30 15,17,20,23 * * 1-5'
    email_list = ['GDP_Pricing_Management_Team@CVSHealth.com']

# =========================================================
# Buckets
# =========================================================
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}"  # FDM's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH = f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"

work0 = "algo.prc_cmk_lp_cmps_process_id"
work1 = "algo.prc_cmk_lp_cmps_pending"
work2 = "algo.prc_cmk_lp_cmps_qc"
work3 = "algo.prc_cmk_lp_cmps_pricing"
work4 = "algo.prc_cmk_lp_cmps_audit_report"
work5 = "algo.prc_cmk_lp_cmps_approvals"
work6 = "algo.prc_cmk_lp_cmps_update_process_gid"
work7 = "algo.prc_cmk_lp_cmps_future_pricing_stack"
# Configurations
projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:GDP_Pricing_Management_Team@CVSHealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-cmk-lp-cmps-algo"

#process_config:
lob = 'caremark'
product = 'ger'
process_name = 'algo'
sub_process = 'lp_cmps'
process_gid_name = 'LP_CMPS'

def send_inline_email(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GER_OPS_DE_BATCH@CVSHealth.com,Mark.Hightower@CVSHealth.com,Elena.Kinney@CVSHealth.com,Sheilla.Sagun@CVSHealth.com,Priscilla.Sanchez@CVSHealth.com,Dawn.Ciullo@CVSHealth.com,Barbara.Townsley@CVSHealth.com,Ali.Diab@CVSHealth.com,Kristin.Brennan@CVSHealth.com,Marijana.MilanovicFurundzic@CVSHealth.com,Anna.Posternak@CVSHealth.com,WuT@cvshealth.com,PetersR1@aetna.com,Sandra.Ryder@CVSHealth.com,Christopher.Larrea@CVSHealth.com'],
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GER_OPS_DE_BATCH@CVSHealth.com,Mark.Hightower@CVSHealth.com,Elena.Kinney@CVSHealth.com,Sheilla.Sagun@CVSHealth.com,Priscilla.Sanchez@CVSHealth.com,Dawn.Ciullo@CVSHealth.com,Barbara.Townsley@CVSHealth.com,Ali.Diab@CVSHealth.com,Kristin.Brennan@CVSHealth.com,Marijana.MilanovicFurundzic@CVSHealth.com,Anna.Posternak@CVSHealth.com,WuT@cvshealth.com,PetersR1@aetna.com,Sandra.Ryder@CVSHealth.com,Christopher.Larrea@CVSHealth.com'],
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)

def send_inline_email_team(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,ajay.nawale@CVSHealth.com'],
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,ajay.nawale@CVSHealth.com'],
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)

def get_imper_cred():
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
    try:
        print(f"Executing query: \n{query}")
        results = client.query(query).to_dataframe()
        return results
    except Exception as e:
        logging.error('Failed to Execute the query')
        return pd.DataFrame()  # Return an empty DataFrame on error


def check_lp_ingestion_load(**context):
    client = get_imper_cred()
    query = f"""
        select count(*) as record_count from anbc-{env}.fdl_ent_abc_{env}.fdl_trggr_basd_dag
        where dag_id = 'fdl-gdp-ide-aetna-dag-caremark-lp-ingest-lp-ger-opt-tables-daily'
        and date(rec_insrt_ts) = current_date() and actv_flg = 'N';
    """
    try:
        results = execute_query(client, query)
        # If results is None, empty, or record_count is 0, ingestion is not completed, log info and skip the task
        if results is None or results.empty or int(results.iloc[0]['record_count']) == 0:

            logging.info("LP Ingestion is yet to be completed: {} - {}".format(datetime.today().date(), "Validation failed"))
            
            email_subject = "LP Ingestion Pending : Skipping Algo run for: {}.".format(datetime.today().date())
            email_body = """
            <p>LP Ingestion process has not yet completed for: {}., as a result Algo run has been skipped</p>
            <p>Status: {}</p>
            """.format(datetime.today().date(), "Validation failed")
            
            send_inline_email(email_subject, email_body, context)
            raise AirflowSkipException
        # If record_count == 1, ingestion is completed, log success and continue
        logging.info("LP Ingestion completed successfully: {} - record_count: {}".format(
            datetime.today().date(), 
            int(results.iloc[0]['record_count'])
        ))
    
    except AirflowSkipException:
        # Re-raise AirflowSkipException to properly skip the task
        raise
    except Exception as e:
        logging.error("Error in checking LP Ingestion Status: {}".format(str(e)))
        raise AirflowSkipException


def teradata_hist_export():
    client = get_imper_cred()

    query = f"""
    CREATE or REPLACE view `anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.v_cmk_ger_drug_pricing_lp_psot_egress`
    AS
    SELECT
    '*DEFAULT' AS default_column
    , ' ' AS filler
    , prc.mac_list_id AS maclist
    , prc.mac_gpi_cd AS gpi
    , prc.mac_gppc_cd AS gppc
    , prc.mac_ndc_lblr_id AS ndclabel
    , prc.mac_ndc_prod_cd AS ndcprod
    , prc.mac_ndc_pkg_cd AS ndcpkg
    , ' ' AS status
    , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
    , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
    , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS macprc
    , prc.process_ts as create_datetime
    , prc.created_text_file_name
    , prc.customer_id
    , prc.process_ts as timestamp
    , prc.run_id
    , prc.process_gid
    , current_timestamp() as insert_ts
    FROM `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_pricing_lp_psot` prc
    WHERE lower(run_id) like 'cmplp%'
    ORDER BY mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id, mac_ndc_prod_cd, mac_ndc_pkg_cd
    """

    try:
        results = execute_query(client, query)
    except Exception as e:
        print(f"FAILED TO RUN SUMMARY QUERY, ERROR : {str(e)}")
        raise

def download_gcs_file(local_file_path, gcs_object_path):
    """
    This function checks if the specified file exists in the local directory.
    If not, it downloads the file from Google Cloud Storage (GCS).
    """

    try:
        # check if file exists on Local Directory
        if os.path.exists(local_file_path):
            print(f"Local file exists: {local_file_path}")
        else:
            print(f"Local file does not exist, downloading from GCS: gs://{DATA_BUCKET}/{gcs_object_path}")
            # Download file from GCS
            storage_client = storage.Client(project=PROJECT_ID)
            bucket = storage_client.bucket(DATA_BUCKET)
            blob = bucket.blob(gcs_object_path)
            blob.download_to_filename(local_file_path)
            print(f"Downloaded GCS file to local path: {local_file_path}")
    except Exception as e:
        logging.error(f"Failed to download GCS file: {e}")


bq_client = get_imper_cred()

tbl_nm_sql = f"""
SELECT DISTINCT
  col_refrn_nm
  , prjct_nm || '.' || dtst_nm || '.' || tbl_nm AS table_name
FROM
  anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt
WHERE
  grp_prcs_nm = 'gms_pricing'
  AND prcs_nm LIKE 'prc_cmk_lp_cmps_%'
;
"""
# Execute the query to get metadata values
try:
    results = execute_query(bq_client, tbl_nm_sql)
    if not results.empty:
        my_dict = dict(zip(results.col_refrn_nm, results.table_name))
    else:
        raise Exception("No results found for the Metadata query - fdp_job_dtl_cntrl_mtdt")
except Exception as e:
    logging.error(f"Error executing query: {e}")
    raise AirflowSkipException("Skipping the DAG run due to missing metadata entries.")


def send_qc_failures(**context):
    print("Checking QC Failures...")
    query = f"""
SELECT
  COUNT(1) AS total_rows
FROM
  `{my_dict['GMS ENR LP PRICE QC RO']}` a
INNER JOIN
  `{my_dict['GMS ENR PROCESS ID RO']}` prcs
ON
  prcs.client_segment = '{lob.title()}'
  AND prcs.product = '{product.upper()}'
  AND prcs.process_name = '{process_gid_name}'
  AND prcs.process_status = 'active'
  AND DATE(prcs.process_ts) = Current_Date
  AND prcs.process_gid = a.process_gid
WHERE
  a.qc_failed_ind = 'Y'
;
"""
    results = execute_query(bq_client, query)
    if results.total_rows[0] != 0:
        logging.info(f"{datetime.today().date()} - QC Failures found: {results.total_rows} rows")
        email_subject = f"{env}: QC Failures Found Ger LP CMPS Run: {datetime.today().date()}."
        email_body = f"""
        <p>Hi All,</p>
        <p>Please find attached Ger LP CMPS QC Failures found in current run.</p>
        """
        tmp_dir = '/tmp/algo_files'
        if not os.path.exists(tmp_dir):
            os.makedirs(tmp_dir)

        filename = f"{product[:3].upper()}_{sub_process.upper()}_QC_Failures_{datetime.today().date()}.xlsx"
        local_file_path = f"{tmp_dir}/{filename}"
        gcs_object_path = f"algo_files/{sub_process.upper()}_QC_Failures_{datetime.today().date()}.xlsx"

        download_gcs_file(local_file_path, gcs_object_path)

        print("Sending email with QC failures report...")
        send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_file_path])

        # Clean up local file
        if os.path.exists(local_file_path):
            os.remove(local_file_path)
    else:
        logging.info(f"{datetime.today().date()} - No QC failures found today")
        email_subject = f"{env}: No Ger LP CMPS QC failures: {datetime.today().date()}."
        email_body = f"""
        <p>No Ger LP CMPS QC failures found in current run: {datetime.today().date()}.</p> 
        """
        send_inline_email(email_subject, email_body, context)


def send_audit_failures(**context):
    print("Checking for Audit Failures...")
    query = f"""
SELECT
  COUNT(1) AS total_rows
FROM
  `{my_dict['GMS ENR PRICING AUDIT REPORT RO']}` a
INNER JOIN
  `{my_dict['GMS ENR PROCESS ID RO']}` prcs
ON
  prcs.client_segment = '{lob.title()}'
  AND prcs.product = '{product.upper()}'
  AND prcs.process_name = '{process_gid_name}'
  AND prcs.process_status = 'active'
  AND DATE(prcs.process_ts) = Current_Date
  AND prcs.process_gid = a.process_gid
WHERE
  a.load_success = 'FAILED'
;
"""
    results = execute_query(bq_client, query)
    if results.total_rows[0] != 0:
        logging.info(f"{datetime.today().date()} - Audit Failures found: {results.total_rows} rows")
        email_subject = f"{env}: Audit Failures Found Ger LP CMPS Run: {datetime.today().date()}."
        email_body = f"""
        <p>Hi All,</p>
        <p>Please find attached Ger LP CMPS Audit Failures found in current run.</p>
        """
        tmp_dir = '/tmp/algo_files'
        if not os.path.exists(tmp_dir):
            os.makedirs(tmp_dir)

        filename = f"{product[:3].upper()}_{sub_process.upper()}_Pricing_Audit_Failures_{datetime.today().date()}.xlsx"
        local_file_path = f"{tmp_dir}/{filename}"
        gcs_object_path = f"algo_files/{sub_process.upper()}_Pricing_Audit_Failures_{datetime.today().date()}.xlsx"

        download_gcs_file(local_file_path, gcs_object_path)

        print("Sending email with Audit failures report...")
        send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_file_path])

        # Clean up local file
        if os.path.exists(local_file_path):
            os.remove(local_file_path)
    else:
        logging.info(f"{datetime.today().date()} - No Audit failures found today")
        email_subject = f"{env}: No Ger LP CMPS Audit failures: {datetime.today().date()}."
        email_body = f"""
        <p>No LP CMPS Audit failures found in current run: {datetime.today().date()}.</p> 
        """
        send_inline_email(email_subject, email_body, context)


def send_audit_reports(**context):
    import subprocess
    print("Sending email with Audit report...")
    tmp_dir = '/tmp/algo_files'
    if not os.path.exists(tmp_dir):
        os.makedirs(tmp_dir)

    filename = f"{product[:3].upper()}_{sub_process.upper()}_Audit_Report_{datetime.today().date()}.xlsx"
    local_file_path = f"{tmp_dir}/{filename}"
    gcs_object_path = f"algo_files/{sub_process.upper()}_Audit_Report_{datetime.today().date()}.xlsx"

    download_gcs_file(local_file_path, gcs_object_path)

    # Check if the downloaded Excel file is empty
    is_empty = False
    try:
        result = subprocess.run(
            ["unzip", "-p", local_file_path],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True
            )
        
        if b"<t>" not in result.stdout:
            is_empty = True
            print("Downloaded Excel file is empty - no new run ids in Audit Report for Ger LP CMPS Run")
    except Exception as e:
        print(f"Error reading Excel file: {e}, treating as empty")
        is_empty = True

    if is_empty:
        email_subject = f"{env}: No New Run IDs - Audit Report for Ger LP CMPS Run: {datetime.today().date()}."
        email_body = f"""
        <p>Hi All,</p>
        <p>No new run IDs found in Audit Report for Ger LP CMPS Run: {datetime.today().date()}.</p>
        <p>The audit report is empty for this run.</p>
        """
        print("Sending email notification for empty audit report...")
        send_inline_email(subject=email_subject, body=email_body, context=context)
    else:
        email_subject = f"{env}: Audit Report for Ger LP CMPS Run: {datetime.today().date()}."
        email_body = f"""
        <p>Hi All,</p>
        <p>Please find attached Ger LP CMPS Audit Report for current run.</p>
        """
        print("Sending email with Audit report...")
        send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_file_path])

    # Clean up local file
    if os.path.exists(local_file_path):
        os.remove(local_file_path)

def start(**kwargs):
    return "In start"


def end(**kwargs):
    return "In end"


default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False 
}

custom_email_operator.recipient_email_list = default_dag_args[
    "email"] 

prc_cmk_lp_cmps_process_id  = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work0}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

cmk_lp_cmps_pre_process  = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work1}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

cmk_lp_cmps_qc_check  = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work2}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

cmk_lp_cmps_price_generation  = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work3}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

cmk_lp_cmps_audit_report  = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work4}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

cmk_lp_cmps_update_prcs_gid  = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work6}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

cmk_lp_cmps_approvals  = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work5}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

cmk_lp_cmps_future_pricing_stack_job = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work7}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

# rxclaim_file_split  = {
#     "placement": {
#         "cluster_name": f"{cluster_name}"
#     },
#     "pyspark_job": {
#         "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
#         "properties": {
#             "spark.submit.deployMode": "cluster",
#     },
#    "args" : [f"--sysConf={sysConf}" ,f"--work={work7}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
#     "python_file_uris": [
#     f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
#     f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
#     f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
#     f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
#     "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
#     }
# }


with models.DAG(DAG_ID, schedule_interval=schedule_interval, on_success_callback=custom_callable_func,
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

    check_lp_ingestion_loads = PythonOperator(
        task_id = 'check_lp_ingestion_load',
        python_callable=check_lp_ingestion_load,
        provide_context=True
    )


    create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
        task_id='create_dataproc_cluster_external_trigger',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        #impersonation_chain=connect_sa,
        poke_interval=60,
        conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )

    prc_cmk_process_id = DataprocSubmitJobOperator(
        task_id='prc_cmk_lp_cmps_process_id',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_cmk_lp_cmps_process_id
    )

    cmk_lp_cmps_pre_process = DataprocSubmitJobOperator(
        task_id='cmk_lp_cmps_pre_process',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cmps_pre_process
    )

    cmk_lp_cmps_qc_check = DataprocSubmitJobOperator(
        task_id='cmk_lp_cmps_qc_check',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cmps_qc_check
    )

    check_qc_failure = PythonOperator(
        task_id = 'check_qc_failures',
        python_callable=send_qc_failures,
        provide_context=True
    )

    cmk_lp_cmps_price_generation = DataprocSubmitJobOperator(
        task_id='cmk_lp_cmps_price_generation',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cmps_price_generation
    )

    cmk_lp_cmps_audit_report = DataprocSubmitJobOperator(
        task_id='cmk_lp_cmps_audit_report',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cmps_audit_report
    )

    cmk_lp_cmps_update_prcs_gid = DataprocSubmitJobOperator(
        task_id='cmk_lp_cmps_update_prcs_gid',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cmps_update_prcs_gid
    )

    cmk_lp_cmps_approvals = DataprocSubmitJobOperator(
        task_id='cmk_lp_cmps_approvals',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cmps_approvals
    )

    check_audit_failure = PythonOperator(
        task_id = 'check_audit_failure',
        python_callable=send_audit_failures,
        provide_context=True
    )

    email_audit_report = PythonOperator(
        task_id = 'email_audit_report',
        python_callable=send_audit_reports,
        provide_context=True
    )

    # rxclaim_file_splits = DataprocSubmitJobOperator(
    #     task_id='rxclaim_file_splits',
    #     impersonation_chain=connect_sa,  # specify your tenant's deploy SA
    #     project_id=COMPUTE_PROJECT_ID,
    #     region=REGION,
    #     job=rxclaim_file_split,
    # )

    teradata_hist_exports = PythonOperator(
        task_id = 'teradata_hist_exports',
        python_callable=teradata_hist_export,
        provide_context=True
    )



    # Future pricing stack job - runs after pricing generation
    cmk_lp_cmps_future_pricing_stack = DataprocSubmitJobOperator(
        task_id='cmk_lp_cmps_future_pricing_stack',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cmps_future_pricing_stack_job
    )

# Sequential execution workflow
# Main workflow leading to pricing generation
start >> create_dataproc_cluster_external_trigger >> check_lp_ingestion_loads >> prc_cmk_process_id >> cmk_lp_cmps_pre_process >> cmk_lp_cmps_qc_check >> check_qc_failure >> cmk_lp_cmps_price_generation

# Future pricing stack runs after pricing generation
cmk_lp_cmps_price_generation >> cmk_lp_cmps_future_pricing_stack

# Audit report runs after future pricing stack
cmk_lp_cmps_future_pricing_stack >> cmk_lp_cmps_audit_report

# Downstream tasks
cmk_lp_cmps_audit_report >> [check_audit_failure, email_audit_report] >> cmk_lp_cmps_approvals >> teradata_hist_exports >> cmk_lp_cmps_update_prcs_gid >> end
