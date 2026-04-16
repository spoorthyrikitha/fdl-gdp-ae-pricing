#!/usr/bin/env python
# coding: utf-8
# Author : Aboorva Sathish Kumar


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
from google.cloud import bigquery,storage
from datetime import datetime, timedelta
import subprocess

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name needed
CLUSTER_NM_PARAM="gpi-ndc"
cluster_name = f"{TENANT}-{CLUSTER_NM_PARAM}-cluster" 


# Constant vars

PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
GCP_ENV = PROJECT_ID.replace("anbc-", "")
SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-dev-share"
REGION = "us-east4"
DAG_REPO = f"fdl-gdp-ae-pricing"
BACKBONE_DAG_REPO = f"fdl-dataprocessing-framework"
env = "dev"
COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
LOB = 'ent' # example: ent
compute_mtdt_identifier= f"{TENANT}-{LOB}" # example: fdl-gdp-ae-ent, mandatory for framework in compute project


# Tenant specific vars
group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com" 
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]

schedule_interval = None
email_list = ['GDP_Pricing_Management_Team@CVSHealth.com']

if PROJECT_ID == "anbc-test":
    env = "test"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpq"
    resource_sa = f"gcent-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-test-share"]
    SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-test-share" 
    schedule_interval=None
    email_list = ['GDP_Pricing_Management_Team@CVSHealth.com']

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key=f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"
    schedule_interval=None
    email_list = ['GER_OPS_DE_SUPPORT@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"


work0 = "algo.prc_cmk_ucl_gpi_ndc_process_id"
work1 = "algo.prc_cmk_ucl_gpi_ndc_approved"
work2=  "algo.prc_cmk_ucl_gpi_ndc_qc"
work3=  "algo.prc_cmk_ucl_gpi_ndc_pricing"
work4=  "algo.prc_cmk_ucl_gpi_ndc_audit_report"
work5=  "algo.prc_cmk_ucl_gpi_ndc_update_process_gid"
work6=  "algo.prc_cmk_ucl_gpi_ndc_rxclaim_file_creation"
work7=  "algo.prc_cmk_ucl_gpi_ndc_load_from_excel"

# Configurations
projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:GER_OPS_DE_SUPPORT@cvshealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-cmk-ucl-gpi-ndc-run"

#process_config:
lob = 'caremark'
product = 'ucl'
process_name = 'GPI_NDC'

def send_inline_email(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=['GDP_Pricing_Management_Team@cvshealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=['GDP_Pricing_Management_Team@cvshealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)

def send_inline_email_team(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=['GDP_Pricing_Management_Team@cvshealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=['GDP_Pricing_Management_Team@cvshealth.com'],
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


lob = 'caremark'
product = 'ucl'
process_name = 'adhoc'
sub_process = 'GPI_NDC'
process_gid_name = 'GPI_NDC'

def execute_query(client, query):
    try:
        print(f"Executing query: \n{query}")
        results = client.query(query).to_dataframe()
        return results
    except Exception as e:
        logging.error('Failed to Execute the query')
        return pd.DataFrame()  # Return an empty DataFrame on error
    
def execute_query_plain(client, query):
    try:
        results = client.query(query)
        return results
    except Exception as e:
        logging.error('Failed to Execute the query')
        return None  # Explicitly return None on error to avoid implicit None return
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
  AND prcs_nm LIKE 'prc_cmk_ucl_gpi_ndc_%'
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

def check_price_file_created(**context):
    try:
        query=f""" 
    select count(*) as record_count from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ucl_drug_pricing_gpi_ndc`
    where date(process_ts)=current_date
    """
        results = execute_query_plain(bq_client, query).result()        

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No UCL GPI NDC  found today: {datetime.today().date()}")
            email_subject = f"No UCL GPI NDC in {env.upper()} : {datetime.today().date()}."
            email_body = f"""
            <p>No UCL GPI NDC run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            logging.info(f"UCL GPI NDC found today: {datetime.today().date()}")
            email_subject = f"UCL GPI NDC run in {env.upper()} : {datetime.today().date()}."
            email_body = f"""
            <p>UCL GPI NDC run: {datetime.today().date()}.</p> 
            <p>The following files were created:</p>
            """
            email_body+= f"""
<table border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; width: 100%; border: 1px solid black;">
    <tr style="background-color: #ADD8E6;">
        <th style="border: 1px solid black;">File Name</th>
        <th style="border: 1px solid black;">Row Count</th>
        <th style="border: 1px solid black;">GCS bucket location</th>
    </tr>
"""
            files_created_query=f"""
select 
file_name
,row_cnt
,gcs_file_loc
from {my_dict['RXCLAIM SPLIT FILE HIST']}
where extract(date from created_ts) = current_date("America/Chicago")
and source in  ('{my_dict['LP PRICE RECOMM UCL']}','{my_dict['LP PRICE RECOMM MAC']}')
;
    """
            files_created_df = bq_client.query(files_created_query).to_dataframe()
            for index,row in files_created_df.iterrows():
                email_body+=f"""
    <tr>
        <td style="border: 1px solid black;">{row['file_name']}</td>
        <td style="border: 1px solid black;">{row['row_cnt']}</td>
        <td style="border: 1px solid black;">{row['gcs_file_loc']}</td>
    </tr>
"""  
            send_inline_email(email_subject, email_body, context)
    except Exception as e:
        logging.error(f"Error in checking records: {str(e)}")
        raise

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
        email_subject = f"{env}: QC Failures Found GPI NDC Custom Run: {datetime.today().date()}."
        email_body = f"""
        <p>Hi All,</p>
        <p>Please find attached GPI NDC Custom QC Failures found in current run.</p>
        """
        tmp_dir = '/tmp/algo_files'
        if not os.path.exists(tmp_dir):
            os.makedirs(tmp_dir)

        filename = f"{product[:3].upper()}_{sub_process.upper()}_QC_Failures_{datetime.today().date()}.xlsx"
        local_file_path = f"{tmp_dir}/{filename}"
        gcs_object_path = f"algo_files/{filename}"

        download_gcs_file(local_file_path, gcs_object_path)

        print("Sending email with QC failures report...")
        send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_file_path])

        # Clean up local file
        if os.path.exists(local_file_path):
            os.remove(local_file_path)
    else:
        logging.info(f"{datetime.today().date()} - No QC failures found today")
        email_subject = f"{env}: No UCL GPI NDC QC failures: {datetime.today().date()}."
        email_body = f"""
        <p>No UCL GPI NDC QC failures found in current run: {datetime.today().date()}.</p> 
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
        email_subject = f"{env}: Audit Failures Found GPI NDC Custom Run: {datetime.today().date()}."
        email_body = f"""
        <p>Hi All,</p>
        <p>Please find attached UCL GPI NDC Audit Failures found in current run.</p>
        """
        tmp_dir = '/tmp/algo_files'
        if not os.path.exists(tmp_dir):
            os.makedirs(tmp_dir)

        filename = f"{product[:3].upper()}_{sub_process.upper()}_Pricing_Audit_Failures_{datetime.today().date()}.xlsx"
        local_file_path = f"{tmp_dir}/{filename}"
        gcs_object_path = f"algo_files/{filename}"

        download_gcs_file(local_file_path, gcs_object_path)

        print("Sending email with Audit failures report...")
        send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_file_path])

        # Clean up local file
        if os.path.exists(local_file_path):
            os.remove(local_file_path)
    else:
        logging.info(f"{datetime.today().date()} - No UCL Audit failures found today")
        email_subject = f"{env}: No UCL GPI NDC Audit failures: {datetime.today().date()}."
        email_body = f"""
        <p>No UCL GPI NDC Audit failures found in current run: {datetime.today().date()}.</p> 
        """
        send_inline_email(email_subject, email_body, context)


def send_audit_reports(**context):
    print("Sending email with Audit report...")
    email_subject = f"{env}: Audit Report for UCL GPI NDC Run: {datetime.today().date()}."
    email_body = f"""
    <p>Hi All,</p>
    <p>Please find attached UCL GPI NDC Audit Report for current run.</p>
    """
    tmp_dir = '/tmp/algo_files'
    if not os.path.exists(tmp_dir):
        os.makedirs(tmp_dir)

    filename = f"{product[:3].upper()}_{sub_process.upper()}_Audit_Report_{datetime.today().date()}.xlsx"
    local_file_path = f"{tmp_dir}/{filename}"
    gcs_object_path = f"algo_files/{filename}"

    download_gcs_file(local_file_path, gcs_object_path)

    print("Sending email with Audit report...")
    send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_file_path])

    # Clean up local file
    if os.path.exists(local_file_path):
        os.remove(local_file_path)
     
default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False 
}

custom_email_operator.recipient_email_list = default_dag_args[
    "email"] 

prc_cmk_gpi_ndc_process_id  = {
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

prc_cmk_gpi_ndc_extract_from_excel  = {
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

cmk_gpi_ndc_approved  = {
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

cmk_gpi_ndc_qc_check  = {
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

cmk_gpi_ndc_price_generation  = {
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

cmk_gpi_ndc_audit_report  = {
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

cmk_gpi_ndc_update_process_gid  = {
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


cmk_ucl_gpi_ndc_rxclaim_file_creation  = {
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

def start(**kwargs):
    return "In start"


def end(**kwargs):
    return "In end"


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

    create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
        task_id='create_dataproc_cluster_external_trigger',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        #impersonation_chain=connect_sa,
        poke_interval=20,
        conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )

    # invoke_file_ingestion_dag = TriggerDagRunOperator(
    #     task_id='invoke_file_ingestion_dag',
    #     trigger_dag_id='fdl-gdp-ide-aetna-dag-ucl-gpi-ndc-ingestion',
    #     wait_for_completion=True,
    #     #impersonation_chain=connect_sa,
    #     poke_interval=20
    # )

    prc_cmk_gpi_ndc_process_id = DataprocSubmitJobOperator(
        task_id='prc_cmk_gpi_ndc_process_id',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_cmk_gpi_ndc_process_id
    )
    prc_cmk_gpi_ndc_extract_from_excel=DataprocSubmitJobOperator(
        task_id='prc_cmk_gpi_ndc_extract_from_excel',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_cmk_gpi_ndc_extract_from_excel
    )
    cmk_gpi_ndc_approved = DataprocSubmitJobOperator(
        task_id='cmk_gpi_ndc_approved',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_gpi_ndc_approved
    )

    cmk_gpi_ndc_qc_check = DataprocSubmitJobOperator(
        task_id='cmk_gpi_ndc_qc_check',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_gpi_ndc_qc_check
    )



    cmk_gpi_ndc_price_generation = DataprocSubmitJobOperator(
        task_id='cmk_gpi_ndc_price_generation',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_gpi_ndc_price_generation
    )

    cmk_gpi_ndc_audit_report = DataprocSubmitJobOperator(
        task_id='cmk_gpi_ndc_audit_report',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_gpi_ndc_audit_report
    )
    cmk_gpi_ndc_update_prcs_gid = DataprocSubmitJobOperator(
        task_id='cmk_lp_cust_update_prcs_gid',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_gpi_ndc_update_process_gid
    )

    rxclaim_file_creation= DataprocSubmitJobOperator(
        task_id='rxclaim_file_creation',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_ucl_gpi_ndc_rxclaim_file_creation
    )

    check_audit_failures = PythonOperator(
        task_id='check_audit_failures',
        python_callable=send_audit_failures
    )

    email_audit_report = PythonOperator(
        task_id='email_audit_report',
        python_callable=send_audit_reports
    )
    send_email_notification = PythonOperator(
        task_id = 'send_email_notification',
        python_callable=check_price_file_created,
        provide_context=True
    )

start >> create_dataproc_cluster_external_trigger >> prc_cmk_gpi_ndc_extract_from_excel >>prc_cmk_gpi_ndc_process_id >> cmk_gpi_ndc_approved >> cmk_gpi_ndc_qc_check  >> cmk_gpi_ndc_price_generation >> cmk_gpi_ndc_audit_report 
cmk_gpi_ndc_audit_report >> rxclaim_file_creation >> [check_audit_failures, email_audit_report, send_email_notification] >> cmk_gpi_ndc_update_prcs_gid >>end
