#!/usr/bin/env python
# coding: utf-8
# Author : Hrishikesh S. Pawar


from datetime import datetime
import os
import sys
import time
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
from airflow.operators.python import ShortCircuitOperator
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
from pendulum import timezone

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name needed
CLUSTER_NM_STR="mac-mnt-pre-proc"
current_time = datetime.now().strftime("%Y%m%d")
CLUSTER_NM_PARAM = f'{{{{ (dag_run.conf.get("cluster_nm_param", "{CLUSTER_NM_STR}-{current_time}") if dag_run else "CLUSTER_NM_STR-{current_time}") }}}}'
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

schedule_interval = "0 11 * * 5"  # Every Friday at 11 AM CST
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
    schedule_interval = "0 11 * * 5"  # Every Friday at 11 AM CST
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
    schedule_interval = "0 11 * * 5"  # Every Friday at 11 AM CST
    email_list = ['GER_OPS_DE_SUPPORT@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"


work0 = "mac_maintenance.prc_cmk_glob_imp_model_insert_process_gid"
work1 = "mac_maintenance.prc_cmk_glob_pricing_maintenance" 
work2 = "mac_maintenance.prc_cmk_glob_imp_model_update_process_gid"
work3 = "mac_maintenance.prc_cmk_glob_maintenance_rxclaim_file_creation"

# Configurations
projConf = "mac_maintenance.projConf_mac_maintenance"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:GDP_Pricing_Management_Team@CVSHealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-gms-glob-maintenance"

def send_inline_email(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=email_list,
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=email_list,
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
        results = client.query(query)
        return results
    except Exception as e:
        logging.error('Failed to Execute the query')

client = get_imper_cred()

ct_tz = timezone("America/Chicago")

prc_cmk_glob_maintenance_rxclaim_file_creation_mtdt_dict_qry = f"""select col_refrn_nm, array_to_string([prjct_nm,dtst_nm,tbl_nm], '.') as tbl_nm from anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt where prcs_nm = 'prc_cmk_glob_maintenance_rxclaim_file_creation';"""
prc_cmk_glob_maintenance_rxclaim_file_creation_mtdt_dict_qry_res = execute_query(client,prc_cmk_glob_maintenance_rxclaim_file_creation_mtdt_dict_qry);
prc_cmk_glob_maintenance_rxclaim_file_creation_mtdt_dict = {row["col_refrn_nm"] : row ["tbl_nm"] for row in prc_cmk_glob_maintenance_rxclaim_file_creation_mtdt_dict_qry_res}

def check_lp_ingestion_load(**context):

    query = f"""
        select count(distinct prcs_nm) as record_count from `anbc-{env}.fdl_ent_abc_{env}.fdp_job_abc`
        where prcs_nm in ('pre_process_ger_opt_base_mac_lists','gms_ingstn_v_ger_opt_vcml_reference_lp','gms_ingstn_vw_ger_opt_output_text_files_hist_lp','gms_ingstn_ger_opt_vw_price_recommendation_reference_merge')
        and job_stus='Completed'
        and cast(job_strt_ts as date) = current_date 
        and cast(job_end_ts as date) = current_date;
    """

    max_retries = 16  # 16 retries x 15 min = 4 hours max wait
    poll_interval = 900  # 15 minutes in seconds

    for attempt in range(1, max_retries + 1):
        try:
            results = execute_query(client, query).result()
            record_count = [row['record_count'] for row in results][0]

            if record_count == 4:
                logging.info(f"LP Ingestion completed successfully on attempt {attempt}: {datetime.today().date()}")
                return
            else:
                logging.info(f"Attempt {attempt}/{max_retries}: LP Ingestion not yet complete (found {record_count}/4 records). Retrying in 15 minutes...")

        except Exception as e:
            logging.error(f"Attempt {attempt}/{max_retries}: Error checking LP Ingestion Status: {str(e)}")

        if attempt < max_retries:
            time.sleep(poll_interval)

    # All retries exhausted — send email and skip downstream tasks
    logging.info(f"LP Ingestion did not complete after {max_retries} attempts ({max_retries * poll_interval / 3600:.0f} hours): {datetime.today().date()}")
    email_subject = f"Skipping GLOB Maintenance run for: {datetime.today().date()}."
    email_body = f"""
    <p>LP Ingestion process has not completed after {max_retries * poll_interval / 3600:.0f} hours of polling (checked every 15 minutes).</p>
    <p>Date: {datetime.today().date()}</p>
    <p>As a result, the GLOB Maintenance run has been skipped.</p>
    """
    send_inline_email(email_subject, email_body, context)
    raise AirflowSkipException

def check_price_file_created(**context):
    try:
        query=f"""
    select count(*) as record_count from `{prc_cmk_glob_maintenance_rxclaim_file_creation_mtdt_dict['RXCLAIM FINAL PRICING']}`
    """
        results = execute_query(client, query).result()    

        record_count = [row['record_count'] for row in results][0]

        if record_count == 0:
            logging.info(f"No GLOB Maintenance Pricing found today: {datetime.today().date()}")
            email_subject = f"No GLOB Maintenance Pricing in {env} : {datetime.today().date()}."
            email_body = f"""
            <p>No GLOB Maintenance run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            logging.info(f"GLOB Maintenance Pricing found today: {datetime.today().date()}")
            email_subject = f"GLOB Maintenance Pricing in {env} : {datetime.today().date()}."
            email_body = f"""
                        <p>GLOB Maintenance run: {datetime.today().date()}.</p> 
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
                                from {prc_cmk_glob_maintenance_rxclaim_file_creation_mtdt_dict['RXCLAIM SPLIT FILE HIST']}
                                where extract(date from created_ts) = current_date("America/Chicago")
                                and source in ('{prc_cmk_glob_maintenance_rxclaim_file_creation_mtdt_dict['RXCLAIM FINAL PRICING']}')
                                ;
                                """
            files_created_df = client.query(files_created_query).to_dataframe()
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
default_dag_args = {
    "start_date": datetime(2025, 7, 1, tzinfo=ct_tz),  # Updated start date
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False 
}

custom_email_operator.recipient_email_list = default_dag_args["email"]

prc_cmk_glob_imp_model_ins_process_id  = {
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

prc_cmk_glob_imp_model_pricing_maintenance = {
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

prc_cmk_glob_imp_model_upd_process_id  = {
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

prc_cmk_glob_mac_maintenance_rxclaim_file_creation  = {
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
        #impersonation_chain=connect_sa,
        poke_interval=60,
        conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )

    prc_cmk_glob_imp_model_ins_process_id = DataprocSubmitJobOperator(
        task_id='prc_cmk_glob_imp_model_ins_process_id',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_cmk_glob_imp_model_ins_process_id
    )

    prc_cmk_glob_imp_model_pricing_maintenance = DataprocSubmitJobOperator(
        task_id='prc_cmk_glob_imp_model_pricing_maintenance',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_cmk_glob_imp_model_pricing_maintenance
    )

    prc_cmk_glob_imp_model_upd_process_id = DataprocSubmitJobOperator(
        task_id='prc_cmk_glob_imp_model_upd_process_id',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_cmk_glob_imp_model_upd_process_id
    )

    prc_cmk_glob_mac_maintenance_rxclaim_file_creation = DataprocSubmitJobOperator(
        task_id='prc_cmk_glob_mac_maintenance_rxclaim_file_creation',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_cmk_glob_mac_maintenance_rxclaim_file_creation,
    )
    
    prc_cmk_glob_send_email_notification = PythonOperator(
        task_id = 'prc_cmk_glob_send_email_notification',
        python_callable=check_price_file_created,
        provide_context=True
    )

    check_lp_ingestion_task = PythonOperator(
        task_id='check_lp_ingestion_load',
        python_callable=check_lp_ingestion_load,
        provide_context=True
    )

start >> check_lp_ingestion_task >> create_dataproc_cluster_external_trigger >> prc_cmk_glob_imp_model_ins_process_id >> prc_cmk_glob_imp_model_pricing_maintenance >> prc_cmk_glob_mac_maintenance_rxclaim_file_creation >> prc_cmk_glob_send_email_notification >> prc_cmk_glob_imp_model_upd_process_id >> end
