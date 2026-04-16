#!/usr/bin/env python
# coding: utf-8
# Author : Sai Gowtham Reddy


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
CLUSTER_NM_PARAM="cp"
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
email_list = ['SaiGowthamReddy.Talakanti@cvshealth.com']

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
    email_list = ['SaiGowthamReddy.Talakanti@CVSHealth.com,GDP_Pricing_Management_Team@CVSHealth.com','GER_OPS_DE_BATCH@CVSHealth.com']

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
    email_list = ['SaiGowthamReddy.Talakanti@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"


work0 = "algo.prc_cmk_cp_process_id"
work1 = "algo.ger_cmk_cp_algo_pre_process"
work2= "algo.ger_cmk_cp_algo_qc"
work3= "algo.ger_cmk_cp_algo_final_pricing"
work4= "algo.ger_cmk_cp_audit_report"
work5= "algo.ger_cmk_cp_algo_vcml_ref_update"

# Configurations
projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:SaiGowthamReddy.Talakanti@cvshealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-cmk-cp-algo"

#process_config:
lob = 'Caremark'
product = 'GER'
process_name = 'CP_ALGO'

def send_inline_email(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GER_OPS_DE_BATCH@CVSHealth.com,Mark.Hightower@CVSHealth.com,Elena.Kinney@CVSHealth.com,Sheilla.Sagun@CVSHealth.com,Priscilla.Sanchez@CVSHealth.com,Dawn.Ciullo@CVSHealth.com,Barbara.Townsley@CVSHealth.com,Ali.Diab@CVSHealth.com,Kristin.Brennan@CVSHealth.com,Marijana.MilanovicFurundzic@CVSHealth.com,Anna.Posternak@CVSHealth.com,WuT@cvshealth.com,PetersR1@aetna.com,Sandra.Ryder@CVSHealth.com,Christopher.Larrea@CVSHealth.com'],
            to=['SaiGowthamReddy.Talakanti@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GER_OPS_DE_BATCH@CVSHealth.com,Mark.Hightower@CVSHealth.com,Elena.Kinney@CVSHealth.com,Sheilla.Sagun@CVSHealth.com,Priscilla.Sanchez@CVSHealth.com,Dawn.Ciullo@CVSHealth.com,Barbara.Townsley@CVSHealth.com,Ali.Diab@CVSHealth.com,Kristin.Brennan@CVSHealth.com,Marijana.MilanovicFurundzic@CVSHealth.com,Anna.Posternak@CVSHealth.com,WuT@cvshealth.com,PetersR1@aetna.com,Sandra.Ryder@CVSHealth.com,Christopher.Larrea@CVSHealth.com'],
            to=['SaiGowthamReddy.Talakanti@CVSHealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)

def send_inline_email_team(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,SaiGowthamReddy.Talakanti@CVSHealth.com'],
            to=['SaiGowthamReddy.Talakanti@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,SaiGowthamReddy.Talakanti@CVSHealth.com'],
            to=['SaiGowthamReddy.Talakanti@CVSHealth.com'],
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

def check_qc_failures(**context):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)
    
    client = get_imper_cred()

    query = f"""Select count(*) as record_count
                from (
                select customer_id, run_id, process_gid,
                case when pricing_qc_status is not null then pricing_qc_status else '' end as pricing_qc,
                case when multi_run_status is not null then multi_run_status else '' end as multi_run,
                case when overlap_run_status is not null then overlap_run_status else '' end as overlap_run,
                case when hard_locked_status is not null then hard_locked_status else '' end as hard_locked
                from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_cp_algo_qc_check`
                where valid_record_ind = 'N'
                )"""
    try:
        results = execute_query(client, query).result()

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No QC failures found today: {datetime.today().date()}")
            email_subject = f"No CP QC failures: {datetime.today().date()}."
            email_body = f"""
            <p>No CP QC failures found in current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            
            
            try:
                results = client.query(query).result()
                rows = [dict(row) for row in results]
                res_df = pd.DataFrame(rows)

                logging.info(f"QC Failure Found: {datetime.today().date()}.")
                email_subject = f"QC Failures Found For CP Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for CP QC Failures found in current run:.</p>
                """
                
                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                gcs_object_path = f'algo_files/CP_QC_Failures_{datetime.today().date()}.xlsx'
                local_path = f'/tmp/CP_QC_Failures_{datetime.today().date()}.xlsx'

                blob = bucket.blob(gcs_object_path)
                blob.download_to_filename(local_path)

                send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_path])
 
                if os.path.exists(local_path):
                    os.remove(local_path)

            except Exception as e:
                logging.error(f"FAILED TO RUN SUMMARY QUERY, ERROR : {str(e)}")
                raise
    
    except Exception as e:
        logging.error(f"Error in checking records: {str(e)}")
        raise 

def sf_25_failures(**context):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)
    
    client = get_imper_cred()

    query = f"""Select count(*) as record_count
                from (
                select customer_id, run_id, process_gid
                from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_cp_algo_qc_check`
                where excluded_status ='New Scale Factor >25%'
                )"""
    try:
        results = execute_query(client, query).result()

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No SF >25% Found today: {datetime.today().date()}")
            email_subject = f"No SF >25% Found: {datetime.today().date()}."
            email_body = f"""
            <p>No SF >25% Records Found in current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            
            
            try:
                results = client.query(query).result()
                rows = [dict(row) for row in results]
                res_df = pd.DataFrame(rows)

                logging.info(f"SF >25% Found: {datetime.today().date()}.")
                email_subject = f"SF >25% Found For CP Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for SF >25% Found in current run:.</p>
                """
                
                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                gcs_object_path = f'algo_files/CP_SF_25_percent_{datetime.today().date()}.xlsx'
                local_path = f'/tmp/CP_SF_25_percent_{datetime.today().date()}.xlsx'

                blob = bucket.blob(gcs_object_path)
                blob.download_to_filename(local_path)

                send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_path])
 
                if os.path.exists(local_path):
                    os.remove(local_path)

            except Exception as e:
                logging.error(f"FAILED TO RUN SUMMARY QUERY, ERROR : {str(e)}")
                raise
    
    except Exception as e:
        logging.error(f"Error in checking records: {str(e)}")
        raise

def check_audit_failures(**context):
    
    client = get_imper_cred()
    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)

    query = f"""Select count(*) as record_count
                from (
                select customer_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_pricing_audit_report
                where load_success = 'FAILED' and process_gid in (
                select process_gid
                from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
                where client_segment = '{lob}' and product = '{product}' and process_name = '{process_name}'
                order by process_ts desc limit 1)
            )"""
    try:
        results = execute_query(client, query).result()

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No Audit Failure found today: {datetime.today().date()}")
            email_subject = f"No CP Audit failures: {datetime.today().date()}."
            email_body = f"""
            <p>No CP Audit Failure found in current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:            
            try:
                logging.info(f"Audit Failures Found: {datetime.today().date()}.")
                email_subject = f"Audit Failures Found CP Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for CP Audit Failures found in current run:.</p>
                """
                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                gcs_object_path = f'algo_files/CP_AUDIT_FAILURES_{datetime.today().date()}.xlsx'
                local_path = f'/tmp/CP_AUDIT_FAILURES_{datetime.today().date()}.xlsx'

                blob = bucket.blob(gcs_object_path)
                blob.download_to_filename(local_path)

                send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_path])

                if os.path.exists(local_path):
                    os.remove(local_path)

            except Exception as e:
                logging.error(f"FAILED TO RUN SUMMARY QUERY, ERROR : {str(e)}")
                raise
    
    except Exception as e:
        logging.error(f"Error in checking records: {str(e)}")
        raise


def audit_medd_report(**context):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)
    
    client = get_imper_cred()
    current_year = datetime.today().year

    query = f"""Select count(*) as record_count
                from (
                select customer_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_pricing_audit_report
                where load_success = 'SUCCESS' and process_gid in (
                select process_gid
                from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
                where client_segment = '{lob}' and product = '{product}' and process_name = '{process_name}'
                order by process_ts desc limit 1
                )
            and customer_id in (select distinct customer_id from anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.prc_cmk_medd_egwp_client_list where mpf = 'Y' and calendar_year = {current_year})
            )"""
    try:
        results = execute_query(client, query).result()        

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No MEDD Clients found today: {datetime.today().date()}")
            email_subject = f"No MEDD Clients found in CP run: {datetime.today().date()}."
            email_body = f"""
            <p>No MEDD Clients found in CP current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            try:
                logging.info(f"MEDD Audit Report Found: {datetime.today().date()}.")
                email_subject = f"MEDD Audit Report CP Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for CP MEDD Audit Report from current run:.</p>
                """

                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                gcs_object_path = f'algo_files/CP_MEDD_{datetime.today().date()}.xlsx'
                local_path = f'/tmp/CP_MEDD_{datetime.today().date()}.xlsx'

                blob = bucket.blob(gcs_object_path)
                blob.download_to_filename(local_path)

                send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_path])

                if os.path.exists(local_path):
                    os.remove(local_path)

            except Exception as e:
                logging.error(f"FAILED TO RUN SUMMARY QUERY, ERROR : {str(e)}")
                raise
    
    except Exception as e:
        logging.error(f"Error in checking records: {str(e)}")
        raise

def audit_non_medd_report(**context):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)
    
    client = get_imper_cred()
    current_year = datetime.today().year

    query = f"""Select count(*) as record_count
                from (
                select customer_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_pricing_audit_report
                where load_success = 'SUCCESS' and process_gid in (
                select process_gid
                from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
                where client_segment = '{lob}' and product = '{product}' and process_name = '{process_name}'
                order by process_ts desc limit 1)
            and customer_id not in (select distinct customer_id from anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.prc_cmk_medd_egwp_client_list where mpf = 'Y' and calendar_year = {current_year})
            )"""
    try:
        results = execute_query(client, query).result()

        record_count = [row['record_count'] for row in results][0]

        print(f"records_count: {record_count}")

        if record_count == 0:
            logging.info(f"No Non-MEDD Clients found today: {datetime.today().date()}")
            email_subject = f"No Non-MEDD Clients found in CP run: {datetime.today().date()}."
            email_body = f"""
            <p>No Non-MEDD Clients found in CP current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            try:
                logging.info(f"Non-MEDD Audit Report Found: {datetime.today().date()}.")
                email_subject = f"Non-MEDD Audit Report CP Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for CP Non-MEDD Audit Report from current run:.</p>
                """

                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                gcs_object_path = f'algo_files/CP_NON_MEDD_{datetime.today().date()}.xlsx'
                local_path = f'/tmp/CP_NON_MEDD_{datetime.today().date()}.xlsx'

                blob = bucket.blob(gcs_object_path)
                blob.download_to_filename(local_path)

                send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_path])

                if os.path.exists(local_path):
                    os.remove(local_path)

            except Exception as e:
                logging.error(f"FAILED TO RUN SUMMARY QUERY, ERROR : {str(e)}")
                raise
    
    except Exception as e:
        logging.error(f"Error in checking records: {str(e)}")
        raise
        
default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False 
}

custom_email_operator.recipient_email_list = default_dag_args[
    "email"] 

prc_cmk_cp_process_id  = {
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

ger_cmk_cp_algo_pre_process  = {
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

ger_cmk_cp_algo_qc  = {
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

ger_cmk_cp_algo_final_pricing  = {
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

ger_cmk_cp_audit_report  = {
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

ger_cmk_cp_algo_vcml_ref_update  = {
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
        poke_interval=60,
        conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )

    prc_cmk_cp_process_id = DataprocSubmitJobOperator(
        task_id='prc_cmk_cp_process_id',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_cmk_cp_process_id
    )

    ger_cmk_cp_algo_pre_process = DataprocSubmitJobOperator(
        task_id='ger_cmk_cp_algo_pre_process',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=ger_cmk_cp_algo_pre_process
    )

    ger_cmk_cp_algo_qc = DataprocSubmitJobOperator(
        task_id='ger_cmk_cp_algo_qc',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=ger_cmk_cp_algo_qc
    )

    check_qc_failure = PythonOperator(
        task_id = 'check_qc_failures',
        python_callable=check_qc_failures,
        provide_context=True
    )
    
    sf_25_failures = PythonOperator(
        task_id = 'sf_25_failures',
        python_callable=sf_25_failures,
        provide_context=True
    )

    ger_cmk_cp_algo_final_pricing = DataprocSubmitJobOperator(
        task_id='ger_cmk_cp_algo_final_pricing',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=ger_cmk_cp_algo_final_pricing
    )

    ger_cmk_cp_audit_report = DataprocSubmitJobOperator(
        task_id='ger_cmk_cp_audit_report',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=ger_cmk_cp_audit_report
    )

    check_audit_failure = PythonOperator(
        task_id = 'check_audit_failure',
        python_callable=check_audit_failures,
        provide_context=True
    )

    audit_medd_reports = PythonOperator(
        task_id = 'audit_medd_report',
        python_callable=audit_medd_report,
        provide_context=True
    )

    audit_non_medd_reports = PythonOperator(
        task_id = 'audit_non_medd_report',
        python_callable=audit_non_medd_report,
        provide_context=True
    )
    


    ger_cmk_cp_algo_vcml_ref_update = DataprocSubmitJobOperator(
        task_id='ger_cmk_cp_algo_vcml_ref_update',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=ger_cmk_cp_algo_vcml_ref_update
    )

start >> create_dataproc_cluster_external_trigger >>  prc_cmk_cp_process_id >> ger_cmk_cp_algo_pre_process >> ger_cmk_cp_algo_qc >> [check_qc_failure, sf_25_failures] >> ger_cmk_cp_algo_final_pricing >> ger_cmk_cp_audit_report 
ger_cmk_cp_audit_report >> [check_audit_failure, audit_medd_reports, audit_non_medd_reports]  >> ger_cmk_cp_algo_vcml_ref_update >> end

