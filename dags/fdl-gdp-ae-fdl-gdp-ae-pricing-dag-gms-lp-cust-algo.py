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
CLUSTER_NM_PARAM="lp-cust"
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


work0 = "algo.prc_cmk_lp_cust_process_id"
work1 = "algo.prc_cmk_lp_cust_approved"
work2= "algo.prc_cmk_lp_cust_qc"
work3= "algo.prc_cmk_lp_cust_pricing"
work4= "algo.prc_cmk_lp_cust_audit_report"
work5 = "algo.prc_cmk_lp_cust_update_process_gid"
work6 = "mac_maintenance.prc_cmk_lp_cust_rxclaim_split"
# Configurations
projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:abhishek.teli@cvshealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-cmk-lp-cust-algo"

#process_config:
lob = 'Caremark'
product = 'GER'
process_name = 'LP_CUSTOM'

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

def teradata_hist_export():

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
    FROM `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_pricing_lp_cust` prc
    WHERE pricing_sent_flag = 'Y'
    """

    try:
        results = execute_query(client, query).result()
    except Exception as e:
        print(f"FAILED TO RUN SUMMARY QUERY, ERROR : {str(e)}")
        raise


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


def check_lp_ingestion_load(**context):

    query = f"""
        select count(*) as record_count from anbc-{env}.fdl_ent_abc_{env}.fdl_trggr_basd_dag
        where dag_id = 'fdl-gdp-ide-aetna-dag-caremark-lp-ingest-lp-ger-opt-tables-daily'
        and date(rec_insrt_ts) = current_date() and actv_flg = 'N';
    """
    macMntQuery = f"""select job_stus from anbc-{env}.fdl_ent_abc_{env}.fdp_job_abc
where prcs_nm in ('pre_process_ger_opt_base_mac_lists',
 'pre_process_ger_opt_base_mac_lists_snapshot',
 'pre_process_gms_cmk_price_recommendation',
 'pre_process_gms_cmk_price_recommendation_maintenance',
 'pre_process_gms_irx_price_recommendation',
 'pre_process_gms_irx_price_recommendation_maintenance',
 'pre_process_tru_cmk_unit_cost_lists',
 'pre_process_prc_unit_cost_lists',
 'pre_process_gms_drug_prices',
 'trigger_truecost_mac_mnt_dag',
 'pre_process_medispan_conversion_pcd_prices',
 'trigger_ucl_mac_mnt_dag',
 'trigger_truecost_qc_dag') and cast(job_strt_ts as date)=current_date();"""
    try:
        results = execute_query(client, query).result()
        macMntQuery_results = execute_query(client, macMntQuery).result().to_dataframe()
        record_count = [row['record_count'] for row in results][0]
        macMntQuery_count = macMntQuery_results['job_stus'].astype(str).str.strip().str.lower().eq('completed').sum() 
        if record_count != 1 and macMntQuery_count != 6:
            logging.info(f"LP Ingestion is yet to be completed: {datetime.today().date()}")
            email_subject = f"LP Ingestion Pending : Skipping Algo run for: {datetime.today().date()}."
            email_body = f"""
            <p>LP Ingestion process has not yet completed for: {datetime.today().date()}., as a result Algo run has been skipped</p> 
            """
            send_inline_email(email_subject, email_body, context)
            raise AirflowSkipException
    except Exception as e:
        raise AirflowSkipException
        logging.error(f"Error in checking LP Ingestion Stauts: {str(e)}")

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
                case when hard_locked_status is not null then hard_locked_status else '' end as hard_locked,
                case when future_dated_status is not null then future_dated_status else '' end as future_dated,
                from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_lp_cust_qc_check`
                where qc_failed_ind = 'Y'
                )"""
    try:
        results = execute_query(client, query).result()

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No QC failures found today: {datetime.today().date()}")
            email_subject = f"No LP Custom QC failures: {datetime.today().date()}."
            email_body = f"""
            <p>No LP Custom QC failures found in current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            try:
                logging.info(f"QC Failure Found: {datetime.today().date()}.")
                email_subject = f"QC Failures Found LP Custom Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for LP Custom QC Failures found in current run:.</p>
                """
                
                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                gcs_object_path = f'algo_files/LP_CUST_QC_Failures_{datetime.today().date()}.xlsx'
                local_path = f'/tmp/LP_CUST_QC_Failures_{datetime.today().date()}.xlsx'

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
                select customer_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_audit_log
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
            email_subject = f"No LP Custom Audit failures: {datetime.today().date()}."
            email_body = f"""
            <p>No LP Custom Audit Failure found in current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:            
            try:
                logging.info(f"Audit Failures Found: {datetime.today().date()}.")
                email_subject = f"Audit Failures Found LP Custom Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for LP Custom Audit Failures found in current run:.</p>
                """
                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                gcs_object_path = f'algo_files/LP_CUSTOM_AUDIT_FAILURES_{datetime.today().date()}.xlsx'
                local_path = f'/tmp/LP_CUSTOM_AUDIT_FAILURES_{datetime.today().date()}.xlsx'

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
            and medd_client_indicator = 'Y'
            )"""
    try:
        results = execute_query(client, query).result()        

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No MEDD Clients found today: {datetime.today().date()}")
            email_subject = f"No MEDD Clients found in LP Custom run: {datetime.today().date()}."
            email_body = f"""
            <p>No MEDD Clients found in LP Custom's current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            try:
                logging.info(f"MEDD Audit Report Found: {datetime.today().date()}.")
                email_subject = f"MEDD Audit Report LP Custom Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for LP Custom MEDD Audit Report from current run:.</p>
                """

                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                gcs_object_path = f'algo_files/LP_CUSTOM_MEDD_{datetime.today().date()}.xlsx'
                local_path = f'/tmp/LP_CUSTOM_MEDD_{datetime.today().date()}.xlsx'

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
            and medd_client_indicator = 'N'
            )"""
    try:
        results = execute_query(client, query).result()

        record_count = [row['record_count'] for row in results][0]

        print(f"records_count: {record_count}")

        if record_count == 0:
            logging.info(f"No Non-MEDD Clients found today: {datetime.today().date()}")
            email_subject = f"No Non-MEDD Clients found in LP Custom run: {datetime.today().date()}."
            email_body = f"""
            <p>No Non-MEDD Clients found in LP Custom's current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            try:
                logging.info(f"Non-MEDD Audit Report Found: {datetime.today().date()}.")
                email_subject = f"Non-MEDD Audit Report LP Custom Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for LP Custom Non-MEDD Audit Report from current run:.</p>
                """

                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                gcs_object_path = f'algo_files/LP_CUSTOM_NON_MEDD_{datetime.today().date()}.xlsx'
                local_path = f'/tmp/LP_CUSTOM_NON_MEDD_{datetime.today().date()}.xlsx'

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

prc_cmk_lp_cust_process_id  = {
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

cmk_lp_cust_pre_process  = {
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

cmk_lp_cust_qc_check  = {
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

cmk_lp_cust_price_generation  = {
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

cmk_lp_cust_audit_report  = {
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

cmk_lp_cust_update_process_gid  = {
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

rxclaim_file_split  = {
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
        task_id='prc_cmk_lp_cust_process_id',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_cmk_lp_cust_process_id
    )

    cmk_lp_cust_pre_process = DataprocSubmitJobOperator(
        task_id='cmk_lp_cust_pre_process',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cust_pre_process
    )

    cmk_lp_cust_qc_check = DataprocSubmitJobOperator(
        task_id='cmk_lp_cust_qc_check',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cust_qc_check
    )

    check_qc_failure = PythonOperator(
        task_id = 'check_qc_failures',
        python_callable=check_qc_failures,
        provide_context=True
    )

    cmk_lp_cust_price_generation = DataprocSubmitJobOperator(
        task_id='cmk_lp_cust_price_generation',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cust_price_generation
    )

    cmk_lp_cust_audit_report = DataprocSubmitJobOperator(
        task_id='cmk_lp_cust_audit_report',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cust_audit_report
    )

    cmk_lp_cust_update_prcs_gid = DataprocSubmitJobOperator(
        task_id='cmk_lp_cust_update_prcs_gid',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cust_update_process_gid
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

    rxclaim_file_splits = DataprocSubmitJobOperator(
        task_id='rxclaim_file_splits',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=rxclaim_file_split,
    )

    teradata_hist_exports = PythonOperator(
        task_id = 'teradata_hist_exports',
        python_callable=teradata_hist_export,
        provide_context=True
    )

start >> check_lp_ingestion_loads >> create_dataproc_cluster_external_trigger >>  prc_cmk_process_id >> cmk_lp_cust_pre_process >> cmk_lp_cust_qc_check >> check_qc_failure >> cmk_lp_cust_price_generation >> cmk_lp_cust_audit_report 
cmk_lp_cust_audit_report >> cmk_lp_cust_update_prcs_gid >> [check_audit_failure, audit_medd_reports, audit_non_medd_reports] >> rxclaim_file_splits >> teradata_hist_exports >> end
