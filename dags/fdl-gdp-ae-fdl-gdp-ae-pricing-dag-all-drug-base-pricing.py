#!/usr/bin/env python
# coding: utf-8

### =============================================
###
### Script Name: fdl-gdp-ae-fdl-gdp-ae-pricing-dag-prc-cmk-overrides
###
### Description: This python file has the DAG for generic price override processing
###              including rejects validation and overrides population
###
### Version: 1.0
###
### Date: Nov 14, 2024
###
### Author: Hari
###
### ==============================================

"""
This DAG relies on an Airflow variable
https://airflow.apache.org/concepts.html#variables
* project_id - Google Cloud Project ID to use for the Cloud Dataproc Template.
"""

from datetime import datetime
import os
import sys
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator,
    DataprocDeleteClusterOperator
)
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from airflow.utils.dates import days_ago
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.email_operator import EmailOperator
# Add the path to the custom email operator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
import logging
from airflow.utils.email import send_email
from airflow.exceptions import AirflowSkipException
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery, storage
from datetime import datetime, timedelta
import pandas as pd

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name is needed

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

schedule_interval=None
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
    email_list = ['GDP_Pricing_Management_Team@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"

cluster_nm_param = f"ger-pricing-{env}"  
cluster_name = f"{TENANT}-{cluster_nm_param}-cluster"  

# work/projConf corresponds to Pre apc
# place python file which contains actual sql code
work0 = "base_pricing.prc_all_base_pricing_generate_process_gid"
work1 = "base_pricing.prc_all_drug_mac_cost_lists_staging"
work2 = "base_pricing.prc_all_drug_mac_cost_lists"
work3 = "base_pricing.prc_all_base_pricing_update_process_gid"

projConf = "base_pricing.projConf_base_pricing"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:auto-generated@CVSHealth.com"]  # add owner email id here
# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-all-drug-base-pricing"


default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False, # if TRUE, another email is sent upon dag failure.
    "depends_on_past": False,
    "email_on_retry": True,
    'params': {
         "cluster_nm_param": "pricing-overrides"
     }
}

custom_email_operator.recipient_email_list = default_dag_args["email"] # This is mandatory, list of email recepients else dag fails.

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
    """Execute BigQuery query and return results as DataFrame"""
    try:
        print(f"Executing query: \n{query}")
        results = client.query(query).to_dataframe()
        return results
    except Exception as e:
        logging.error(f'Failed to Execute the query: {e}')
        return pd.DataFrame()  # Return an empty DataFrame on error

# Initialize BigQuery client
bq_client = get_imper_cred()

# Query metadata table to get dynamic table names
tbl_nm_sql = f"""
SELECT DISTINCT
  col_refrn_nm
  , prjct_nm || '.' || dtst_nm || '.' || tbl_nm AS table_name
FROM
  anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt
WHERE
  grp_prcs_nm = 'gms_pricing'
  AND prcs_nm like 'prc_all_drug_mac_cost_lists%'
;
"""

# Execute the query to get metadata values
try:
    results = execute_query(bq_client, tbl_nm_sql)
    if not results.empty:
        my_dict = dict(zip(results.col_refrn_nm, results.table_name))
        logging.info(f"Metadata loaded successfully: {my_dict}")
    else:
        raise Exception("No results found for the Metadata query - fdp_job_dtl_cntrl_mtdt")
except Exception as e:
    logging.error(f"Error executing metadata query: {e}")
    raise AirflowSkipException("Skipping the DAG run due to missing metadata entries.")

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

def send_duplicates_check_email(**context):
    """Send duplicates check email with detailed information"""
    logging.info("Generating duplicates check email...")

    try:
        client = get_imper_cred()

        # Query to get duplicate records count
        query = f"""
SELECT COUNT(*) as duplicate_count
FROM (
  SELECT 
        mac_list_id,
        mac_gpi_cd,
        mac_gppc_cd,
        drug_id,
        CAST(seq_nbr as string)
  FROM {my_dict['GDP ENR ALL PRC MAC COST LIST RO']}
  GROUP BY ALL
  HAVING COUNT(*)>1
  UNION ALL
  SELECT 
        mac_list_id,
        mac_gpi_cd,
        mac_gppc_cd,
        drug_id,
        CAST(mac_eff_dt as string)
  FROM {my_dict['GDP ENR ALL PRC MAC COST LIST RO']}
  GROUP BY ALL
  HAVING COUNT(*)>1
  UNION ALL
  SELECT 
        mac_list_id,
        mac_gpi_cd,
        mac_gppc_cd,
        drug_id,
        CAST(mac_exprn_dt as string)
  FROM {my_dict['GDP ENR ALL PRC MAC COST LIST RO']}
  GROUP BY ALL
  HAVING COUNT(*)>1
  UNION ALL
  SELECT 
        mac_list_id,
        mac_gpi_cd,
        mac_gppc_cd,
        drug_id,
        CAST(rnk as string)
  FROM {my_dict['GDP ENR ALL PRC MAC COST LIST RO']}
  GROUP BY ALL
  HAVING COUNT(*)>1
)
"""
        results = client.query(query).result()
        rows = list(results)
        duplicate_count = 0
        if rows and len(rows) > 0:
            duplicate_count = rows[0]["duplicate_count"] if "duplicate_count" in rows[0] else rows[0][0]
        
        if duplicate_count == 0:
            email_subject = f"{env.upper()} - Duplicate Check - No Duplicates Found - {datetime.today().date()}"
            email_body = f"""
            <html>
            <body>
                <h3>Duplicate Check Result</h3>
                <p>Everything is totally fine. No duplicates found in the loaded data.</p>
                <p><strong>Environment:</strong> {env.upper()}</p>
                <p><strong>Date:</strong> {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</p>
            </body>
            </html>
            """
            send_inline_email(email_subject, email_body, context)
            logging.info("No duplicates found. Success email sent.")
        else:
            email_subject = f"{env.upper()} - Duplicate Check - Duplicates Found - {datetime.today().date()}"
            email_body = f"""
            <html>
            <body>
                <h3>Duplicate Check Alert</h3>
                <p style='color: red;'><strong>There are duplicates in the loaded data!</strong></p>
                <p><strong>Duplicate Count:</strong> {duplicate_count}</p>
                <p><strong>Environment:</strong> {env.upper()}</p>
                <p><strong>Date:</strong> {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</p>
            </body>
            </html>
            """
            send_inline_email(email_subject, email_body, context)
            logging.info(f"Duplicates found ({duplicate_count}). Alert email sent.")
    except Exception as e:
        logging.error(f"Error sending duplicate check email: {str(e)}")
        # Don't fail the DAG if email fails


# ============================================================================
# DATAPROC JOB CONFIGURATIONS
# ============================================================================
prc_all_process_gid_insert_job = {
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


prc_all_drug_mac_cost_lists_staging_job  = {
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

prc_all_drug_mac_cost_lists_job  = {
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

prc_all_process_gid_update_job = {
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


def start(**kwargs):
    return "In start"

def end(**kwargs):
    return "In end"

with models.DAG( DAG_ID, schedule_interval=schedule_interval, on_success_callback=custom_callable_func,on_failure_callback=custom_callable_func,default_args=default_dag_args, tags=DAG_TAGS) as dag:
    
    start = PythonOperator(
        dag=dag,
        task_id="start",
        python_callable=start
    )

    create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
        task_id='create_dataproc_cluster_external_trigger',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        #impersonation_chain=connect_sa,
        poke_interval=60,
        conf= {"cluster_nm_param": cluster_nm_param, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )
    
    prc_all_process_gid_insert=DataprocSubmitJobOperator(
        task_id='prc_all_process_gid_insert',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_all_process_gid_insert_job
    )


    prc_all_drug_mac_cost_lists_staging=DataprocSubmitJobOperator(
        task_id='prc_all_drug_mac_cost_lists_staging',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_all_drug_mac_cost_lists_staging_job
    )

    prc_all_drug_mac_cost_lists=DataprocSubmitJobOperator(
        task_id='prc_all_drug_mac_cost_lists',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_all_drug_mac_cost_lists_job
    )

    prc_all_process_gid_update=DataprocSubmitJobOperator(
        task_id='prc_all_process_gid_update',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_all_process_gid_update_job
    )
    send_duplicates_check_email = PythonOperator(
        task_id='send_duplicates_check_email',
        python_callable=send_duplicates_check_email,
        provide_context=True
    )
    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )

    start >> create_dataproc_cluster_external_trigger >> prc_all_process_gid_insert >>prc_all_drug_mac_cost_lists_staging >> prc_all_drug_mac_cost_lists >> prc_all_process_gid_update >> send_duplicates_check_email >> end