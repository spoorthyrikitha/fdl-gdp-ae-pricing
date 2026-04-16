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

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name needed
CLUSTER_NM_PARAM="deletion"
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
email_list = ['abhishek.teli@cvshealth.com']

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
    email_list = ['abhishek.teli@CVSHealth.com']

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
    email_list = ['abhishek.teli@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"

# Configurations
projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:abhishek.teli@cvshealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-cmk-deletion"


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
        results = client.query(query)
        return results
    except Exception as e:
        logging.error('Failed to Execute the query')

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
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,abhishek.teli@CVSHealth.com'],
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,abhishek.teli@CVSHealth.com'],
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)

def delete_rxclaim_files():
    bucket_name = f"fdl-gdp-ae-ent-cmk-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)
    blobs = bucket.list_blobs(prefix=f'{env}/rxclaim/egress/')
    for blob in blobs:
        blob.delete()
        print(f"Deleted blob: {blob.name} from {bucket_name}.")
    blobs = bucket.list_blobs(prefix=f'{env}/caremark/egress/lp_algo_files/{datetime.now().date()}/')
    for blob in blobs:
        blob.delete()
        print(f"Deleted blob: {blob.name} from {bucket_name}.")


def perfrom_update(**context):
    
    client = get_imper_cred()
    params = context['params']
    process_name = params['process_name']
    run_ids = params['run_ids']
    change_ind = params['change_ind']

    if run_ids is not None and len(run_ids) > 0:
        run_ids_str = ','.join([f"'{run_id}'" for run_id in run_ids])
        run_ids_filter = f" run_id in ({run_ids_str})"
    else:
        run_ids_filter = ""

    if change_ind is not None:
        if change_ind == 'inc':
            change_ind_filter = " and gnrc_price_percent > 0"
        elif change_ind == 'dec':
            change_ind_filter = " and gnrc_price_percent < 0"
        elif change_ind == 'no_chg':
            change_ind_filter = " and gnrc_price_percent = 0"  
        else:
            change_ind_filter = ""
    
    where_clauses = []
    if run_ids_filter:
        where_clauses.append(run_ids_filter.strip(" and"))
    if change_ind_filter:
        where_clauses.append(change_ind_filter.strip(" and"))
    where_sql = " AND ".join(where_clauses)
    
    if where_sql:
        where_sql = "WHERE " + where_sql
    else:
        where_sql = "WHERE TRUE"
    
    where_clauses_audit_hist = where_clauses.copy()
    where_clauses_audit_hist.append(f"process_name = '{process_name}'")
    where_clauses_audit_hist.append("DATE(process_ts) = CURRENT_DATE()")
    where_sql_audit_hist = " AND ".join(where_clauses_audit_hist)
    if where_sql_audit_hist:
        where_sql_audit_hist = "WHERE " + where_sql_audit_hist
    else:
        where_sql_audit_hist = ""
    
    gms_enr_audit_table_wr = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_pricing_audit_report"
    gms_enr_pricing_hist_table_wr = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_drug_pricing_hist"
    
    if process_name == 'LP_CUSTOM':
        gms_enr_pricing_table_wr = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_pricing_lp_cust"
    elif process_name == 'LP_PSOT':
        gms_enr_pricing_table_wr = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_pricing_lp_psot"
    else:
        gms_enr_pricing_table_wr = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_pricing_gpi_ndc"

    pricing_query = f"""
        UPDATE {gms_enr_pricing_table_wr}
        SET pricing_sent_flag = 'N'
        {where_sql};
    """
    print(pricing_query)
    
    pricing_hist_query = f"""
        UPDATE {gms_enr_pricing_hist_table_wr}
        SET pricing_sent_flag = 'N'
        {where_sql_audit_hist};
    """
    print(pricing_hist_query)
    
    if not(run_ids and change_ind_filter):
        audit_query = f"""
            UPDATE {gms_enr_audit_table_wr}
            SET load_success = 'FAILED'
            {where_sql_audit_hist};
        """
    print(audit_query)

    check_query = f"""
        SELECT COUNT(*) as cnt
        FROM {gms_enr_pricing_table_wr}
        {where_sql}
        AND pricing_sent_flag != 'N'
    """
    print(check_query)

    try:
        pricing_results = execute_query(client, pricing_query).result()
    except Exception as e:  
        print(f"Error in updating pricing table: {str(e)}")
        raise AirflowSkipException(f"Error in updating pricing table: {str(e)}")
    
    try:
        pricing_hist_results = execute_query(client, pricing_hist_query).result()    
    except Exception as e:
        print(f"Error in updating pricing history table: {str(e)}")
        raise AirflowSkipException(f"Error in updating pricing history table: {str(e)}")
    
    try:
        audit_results = execute_query(client, audit_query).result()
    except Exception as e:
        print(f"Error in updating audit table: {str(e)}")
        raise AirflowSkipException(f"Error in updating audit table: {str(e)}")
    
    delete_rxclaim_files()

    try:
        result = execute_query(client, check_query).result()
        count = [row.cnt for row in result][0]
    except Exception as e:
        print(f"Error in executing check query: {str(e)}")

    if count == 0:
        raise AirflowSkipException("All records are marked as pricing_sent_flag = 'N'. Skipping rxclaim_split.")


def get_rxclaim_file_name(**context):
    process_name = context['params']['process_name']
    if process_name == 'LP_CUSTOM':
        file_name = "mac_maintenance.prc_cmk_lp_cust_rxclaim_split"
    elif process_name == 'LP_PSOT':
        file_name = "mac_maintenance.prc_cmk_lp_psot_rxclaim_split"
    else:
        file_name = "mac_maintenance.prc_cmk_gpi_ndc_rxclaim_split"
    return file_name

def build_rxclaim_file_split(**context):
    ti = context['ti']
    file_name = ti.xcom_pull(task_ids='get_file_name')
    job_config = {
        "placement": {
            "cluster_name": cluster_name
        },
        "pyspark_job": {
            "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
            "properties": {
                "spark.submit.deployMode": "cluster",
            },
            "args": [
                f"--sysConf={sysConf}",
                f"--work={file_name}",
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
    return job_config

def submit_dataproc_job(**context):
    ti = context['ti']
    job_config = ti.xcom_pull(task_ids='build_job_config')
    operator = DataprocSubmitJobOperator(
        task_id='rxclaim_file_splits',
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=job_config,
        impersonation_chain=connect_sa,
        dag=dag
    )
    return operator.execute(context=context)
        
default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False 
}

custom_email_operator.recipient_email_list = default_dag_args[
    "email"] 


def start(**kwargs):
    return "In start"


def end(**kwargs):
    return "In end"


with models.DAG(
    dag_id=DAG_ID,
    start_date=days_ago(1),
    schedule_interval=schedule_interval,
    on_success_callback=custom_callable_func,
    on_failure_callback=custom_callable_func, 
    default_args=default_dag_args,
    params={
        "run_ids": models.Param([], type="array", items={"type": "string"}, description="Optional list of run_ids"),
        "process_name": models.Param(
            "LP_PSOT",
            type="string",
            allowed_values=["LP_PSOT", "LP_CUSTOM", "GPI_NDC"],
            description="Mandatory process name, please choose from LP_PSOT, LP_CUSTOM, GPI_NDC"
        ),
        "change_ind": models.Param(
            "all",
            type="string",
            allowed_values=["inc", "dec", "no_chg", "all"],
            description="Optional change indicator,  please choose from inc, dec, no_chg or leave blank for all records"
        ),
    },
    catchup=False,
    tags=DAG_TAGS,
) as dag:
    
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
        poke_interval=60,
        conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )

    pricing_data_update = PythonOperator(
        task_id = 'pricing_data_update',
        python_callable=perfrom_update,
        provide_context=True
    )

    get_file_name_task = PythonOperator(
        task_id="get_file_name",
        python_callable=get_rxclaim_file_name,
        dag=dag
    )

    build_job_config_task = PythonOperator(
        task_id="build_job_config",
        python_callable=build_rxclaim_file_split,
        provide_context=True,
        dag=dag
    )

    rxclaim_split = PythonOperator(
        task_id="rxclaim_split_split",
        python_callable=submit_dataproc_job,
        provide_context=True,
        dag=dag
    )


start >> create_dataproc_cluster_external_trigger >> pricing_data_update >> get_file_name_task >> build_job_config_task 
build_job_config_task >> rxclaim_split >> end
