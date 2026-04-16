#!/usr/bin/env python
# coding: utf-8
# Author : Hrishikesh S. Pawar


from datetime import datetime, timedelta, timezone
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
CLUSTER_NM_PARAM="irx-lp-cust"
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
email_list = ['hrishikeshsanjay.pawar@cvshealth.com']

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
    email_list = ['hrishikeshsanjay.pawar@CVSHealth.com']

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
    email_list = ['hrishikeshsanjay.pawar@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"


work0 = "algo.prc_irx_lp_cust_load_process_gid"
work1 = "algo.prc_irx_lp_cust_approved"
work2= "algo.prc_irx_lp_cust_qc"
work3= "algo.prc_irx_lp_cust_pricing"
work4= "algo.prc_irx_lp_cust_audit_report"
work5 = "algo.prc_irx_lp_cust_update_process_gid"
# Configurations
projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"
 
# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:hrishikeshsanjay.pawar@cvshealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-irx-lp-cust-algo.py"

#process_config:
lob = 'Carelon'
product = 'GER'
process_name = 'LP_CUSTOM'

def send_inline_email(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GER_OPS_DE_BATCH@CVSHealth.com,Mark.Hightower@CVSHealth.com,Elena.Kinney@CVSHealth.com,Sheilla.Sagun@CVSHealth.com,Priscilla.Sanchez@CVSHealth.com,Dawn.Ciullo@CVSHealth.com,Barbara.Townsley@CVSHealth.com,Ali.Diab@CVSHealth.com,Kristin.Brennan@CVSHealth.com,Marijana.MilanovicFurundzic@CVSHealth.com,Anna.Posternak@CVSHealth.com,WuT@cvshealth.com,PetersR1@aetna.com,Sandra.Ryder@CVSHealth.com,Christopher.Larrea@CVSHealth.com'],
            to=['hrishikeshsanjay.pawar@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GER_OPS_DE_BATCH@CVSHealth.com,Mark.Hightower@CVSHealth.com,Elena.Kinney@CVSHealth.com,Sheilla.Sagun@CVSHealth.com,Priscilla.Sanchez@CVSHealth.com,Dawn.Ciullo@CVSHealth.com,Barbara.Townsley@CVSHealth.com,Ali.Diab@CVSHealth.com,Kristin.Brennan@CVSHealth.com,Marijana.MilanovicFurundzic@CVSHealth.com,Anna.Posternak@CVSHealth.com,WuT@cvshealth.com,PetersR1@aetna.com,Sandra.Ryder@CVSHealth.com,Christopher.Larrea@CVSHealth.com'],
            to=['hrishikeshsanjay.pawar@CVSHealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)

def send_inline_email_team(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,hrishikeshsanjay.pawar@CVSHealth.com'],
            to=['hrishikeshsanjay.pawar@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,hrishikeshsanjay.pawar@CVSHealth.com'],
            to=['hrishikeshsanjay.pawar@CVSHealth.com'],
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
                case when hard_locked_status is not null then hard_locked_status else '' end as hard_locked,
                case when future_dated_status is not null then future_dated_status else '' end as future_dated,
                from `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.prc_irx_ger_drug_lp_cust_qc_check`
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
            query = f"""
                with failed_reason as (
                select distinct customer_id, run_id, process_gid, concat(pricing_qc, multi_run, overlap_run, hard_locked, future_dated) as reason
                from (
                select customer_id, run_id, process_gid,
                case when pricing_qc_status is not null then pricing_qc_status else '' end as pricing_qc,
                case when multi_run_status is not null then multi_run_status else '' end as multi_run,
                case when overlap_run_status is not null then overlap_run_status else '' end as overlap_run,
                case when hard_locked_status is not null then hard_locked_status else '' end as hard_locked,
                case when future_dated_status is not null then future_dated_status else '' end as future_dated
                from `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.prc_irx_ger_drug_lp_cust_qc_check`
                where qc_failed_ind = 'Y' 
                )
                ),
                total_recs as (
                select a.process_gid, a.customer_id, a.run_id, count(*) as total_records
                from `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.prc_irx_ger_drug_lp_cust_qc_check` a
                group by a.process_gid, a.customer_id, a.run_id
                )
                select a.process_gid, a.customer_id, a.run_id, b.reason, total_records
                from total_recs a
                join failed_reason b 
                on a.process_gid = b.process_gid and a.customer_id = b.customer_id and a.run_id = b.run_id
            """
            
            try:
                #summary_df = client.query(query).to_dataframe()

                results = client.query(query).result()
                rows = [dict(row) for row in results]
                res_df = pd.DataFrame(rows)

                logging.info(f"QC Failure Found: {datetime.today().date()}.")
                email_subject = f"QC Failures Found LP Custom Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for LP Custom QC Failures found in current run:.</p>
                """
                tmp_dir = '/tmp/irx_algo_files'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                local_file_paths = []

                csv_filename = f"LP_QC_Failures_{datetime.today().date()}.csv"
                gcs_file_name = f'irx_algo_files/{csv_filename}'
                csv_bytes = res_df.to_csv(index=False).encode("utf-8")
                blob = bucket.blob(gcs_file_name)
                blob.upload_from_string(csv_bytes, content_type='text/csv')
                
                local_file_path = os.path.join(tmp_dir, csv_filename)
                blob.download_to_filename(local_file_path)
                local_file_paths.append(local_file_path)

                send_inline_email(subject=email_subject, body=email_body, context=context, files=local_file_paths)

                for file_path in local_file_paths:
                    if os.path.exists(file_path):
                        os.remove(file_path)

                csv_filename = f"LP_QC_Failures_{datetime.today().date()}.csv"
                gcs_file_name = f'irx_algo_files/{csv_filename}'
                blob = bucket.blob(gcs_file_name)
                blob.delete()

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
                select customer_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_irx_pricing_audit_report
                where load_success = 'FAILED' and process_gid in (
                select process_gid
                from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
                where lob = '{lob}' and product = '{product}' and process_name = '{process_name}'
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
                <p>Please find attached IRX LP Custom Audit Failures found in current run:.</p>
                """
                tmp_dir = '/tmp/irx_algo_files'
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
                select customer_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_irx_audit_log
                where load_success = 'SUCCESS' and process_gid in (
                select process_gid
                from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
                where lob = '{lob}' and product = '{product}' and process_name = '{process_name}'
                order by process_ts desc limit 1
                )
            and customer_id in (select distinct customer_id from anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.prc_irx_medd_egwp_client_list where mpf = 'Y' and calendar_year = {current_year})
            )"""
    try:
        results = execute_query(client, query).result()        

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No MEDD Clients found today: {datetime.today().date()}")
            email_subject = f"No MEDD Clients found in IRX LP Custom run: {datetime.today().date()}."
            email_body = f"""
            <p>No MEDD Clients found in IRX LP Custom's current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            query = f"""
                select customer_id as client_id, 
                b.client_name,
                sum(total_records_received) total_records_received, 
                sum(total_records_sent_to_rxclaim) as total_records_sent_to_rxclaim, 
                sum(total_termed_records) as total_termed_records, 
                sum(generic_floors_used) as floors_Used, 
                sum(generic_overrides_used) as Overrides_Used, 
                sum(total_excluded) as Mac_Maintenance, 
                a.run_id, 
                inc_go_live_dt, 
                dec_go_live_dt, 
                no_chg_go_live_dt, 
                sum(generic_total_inc_records) as increases, 
                sum(generic_total_dec_records) as decreases,
                sum(generic_total_no_chg_records) as no_change
                from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_irx_audit_log` a
                join (
                select distinct client_id_list, client_name, run_id, 
                from `anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.pm_run_review_status_elevance`
                ) b
                on a.customer_id = b.client_id_list and a.run_id = b.run_id
                where load_success = 'SUCCESS' and process_gid in (
                select process_gid
                from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
                where lob = '{lob}' and product = '{product}' and process_name = '{process_name}'
                order by process_ts desc limit 1)
                and customer_id in (select distinct customer_id from anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.prc_irx_medd_egwp_client_list where mpf = 'Y' and calendar_year = {current_year})
                group by customer_id, client_name, run_id, inc_go_live_dt, dec_go_live_dt, no_chg_go_live_dt"""
            
            try:
                #summary_df = client.query(query).to_dataframe()

                results = client.query(query).result()
                rows = [dict(row) for row in results]
                res_df = pd.DataFrame(rows)

                logging.info(f"MEDD Audit Report Found: {datetime.today().date()}.")
                email_subject = f"MEDD Audit Report LP Custom Run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attached for LP Custom MEDD Audit Report from current run:.</p>
                """

                tmp_dir = '/tmp/irx_algo_files'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                local_file_paths = []

                csv_filename = f"LP_CUSTOM_MEDD_{datetime.today().date()}.csv"
                gcs_file_name = f'irx_algo_files/{csv_filename}'
                csv_bytes = res_df.to_csv(index=False).encode("utf-8")
                blob = bucket.blob(gcs_file_name)
                blob.upload_from_string(csv_bytes, content_type='text/csv')
                
                local_file_path = os.path.join(tmp_dir, csv_filename)
                blob.download_to_filename(local_file_path)
                local_file_paths.append(local_file_path)

                send_inline_email(subject=email_subject, body=email_body, context=context, files=local_file_paths)

                for file_path in local_file_paths:
                    if os.path.exists(file_path):
                        os.remove(file_path)

                csv_filename = f"LP_CUSTOM_MEDD_{datetime.today().date()}.csv"
                gcs_file_name = f'irx_algo_files/{csv_filename}'
                blob = bucket.blob(gcs_file_name)
                blob.delete()

            except Exception as e:
                logging.error(f"FAILED TO RUN SUMMARY QUERY, ERROR : {str(e)}")
                raise
    
    except Exception as e:
        logging.error(f"Error in checking records: {str(e)}")
        raise

def send_audit_report_email(**context):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)
    
    client = get_imper_cred()
    current_year = datetime.today().year

    query = f"""
        select customer_id as client_id, 
        b.client_name,
        a.run_id, 
        sum(total_records_received) total_records_received, 
        sum(total_records_sent_to_rxclaim) as total_records_sent_to_rxclaim, 
        sum(total_termed_records) as total_termed_records, 
        sum(generic_floors_used) as floors_Used, 
        sum(generic_overrides_used) as Overrides_Used, 
        sum(total_excluded) as Mac_Maint_Overlaps, 
        -- inc_go_live_dt, 
        -- dec_go_live_dt, 
        -- no_chg_go_live_dt, 
        sum(generic_total_inc_records) as increases, 
        sum(generic_total_dec_records) as decreases,
        sum(generic_total_no_chg_records) as no_change
        from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_irx_pricing_audit_report a
        join (
        select distinct client_id_list, client_name, run_id, 
        from anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.v_irx_pm_run_review_status
        ) b
        on a.customer_id = b.client_id_list and a.run_id = b.run_id
        where load_success = 'SUCCESS' and process_gid in (
        select process_gid
        from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
        where lob = '{lob}' and product = '{product}' and process_name = '{process_name}'
        order by process_ts desc limit 1)
        group by customer_id, client_name, a.run_id;"""

    summary_query = f"""
        select sum(Total_Records_Received) as Total_Records_Received, sum(Total_Records_Sent_To_RxClaim) as Total_Records_Sent_To_RxClaim, sum(Total_Termed_Records) Total_Termed_Records, 
        sum(Generic_Floors_Used) as Floors_Used, sum(Generic_Overrides_Used) as Overrides_Used, sum(Generic_Total_Inc_Records) as Total_Inc_Records, sum(Generic_Total_Dec_Records) as Total_Dec_Records, 
        sum(Generic_Total_No_Chg_Records ) as Total_No_Chng_Records, sum(total_excluded) as Mac_Maint_Overlaps
        from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_irx_pricing_audit_report`
        where process_gid in (
        select process_gid
        from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
        where lob = '{lob}' and product = '{product}' and process_name = '{process_name}'
        order by process_ts desc limit 1); 
        """
    
    price_change_report_query = f"""
        select created_text_file_name as file_name, q.mac_list_id, q.mac_gpi_cd, q.mac_gppc_cd, q.drug_id, final_mac_eff_dt as from_dt, final_mac_exprn_dt as term_dt, gnrc_currentmac as DS_Current_Rxclaim_Price, vcml_gnrc_unt_cost_amt as DE_Current_Rxclaim_Price, gnrc_macprc as 
        LP_Proposed_Price, floor_amt as floor_price, gnrc_price_ovrd_amt as OVRD_COST_AMT, gnrc_unt_cost_amt as Final_Price, coalesce(excluded_status,'N') as Mac_Maint_Overlap, 
        case when gnrc_change_percent > 0 then 'INCREASED'
        when gnrc_change_percent < 0 then 'DECREASED'
        when gnrc_change_percent = 0 then 'NO CHANGE'
        when termed_status IS NOT NULL then 'TERMED'
        when floor_amt > 0 then 'FLOOR'
        when gnrc_price_ovrd_amt > 0 then 'OVERRIDE' 
        ELSE 'NA' END as PRICE_CHANGE,
        gnrc_change_percent as percent_change
        from
        `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.prc_irx_ger_drug_lp_cust_qc_check` q
        left join
        `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.prc_irx_ger_drug_pricing_lp_cust` p
        on q.mac_list_id = p.mac_list_id
        and q.mac_gpi_cd = p.mac_gpi_cd
        and q.mac_gppc_cd = p.mac_gppc_cd
        and q.drug_id = p.drug_id
        where q.process_gid in (
        select process_gid
        from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
        where lob = '{lob}' and product = '{product}' and process_name = '{process_name}'
        order by process_ts desc limit 1);
    """
    
    try:
        results = client.query(query).result()
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)

        results_summary = client.query(summary_query).to_dataframe()

        results_price_change_rpt = client.query(price_change_report_query).to_dataframe()

        if res_df.empty or results_price_change_rpt.empty:
            logging.info("IRX LP Custom Run Completed and No records Found in Audit Log Table or Price Change Report.") 
            email_subject = f"No Records found : IRX LP process Completed on: {datetime.today().date()}."
            email_body = """
            <p>Hi All,</p>
            <p> IRX LP process is completed.\n No Records found in Audit Log Table or Price Change Report, please check the logs.</p>
            """
            send_inline_email(email_subject, email_body, context)
            raise("No Records got loaded. Please Check!!")

        else:

            logging.info(f"IRX LP Audit Report Found: {datetime.today().date()}.")
            email_subject = f"IRX LP Custom Audit Report : {datetime.today().date()}."
            email_body = f"""
            <p>Hi All,</p>
            <p>Please find attached the IRX LP Custom Audit Report from current run:</p>
            """

            logging.info(f"Summary Table from today's IRX LP Custom Run : {datetime.today().date()}.")

            table_html = f"""
            <table border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; width: 100%;">
                <tr style="background-color: #ADD8E6;">
                    <th>Total_Records_Received</th>
                    <th>Total_Records_Sent_To_RxClaim</th>
                    <th>Total_Termed_Records</th>
                    <th>Floors_Used</th>
                    <th>Overrides_Used</th>
                    <th>Total_Inc_Records</th>
                    <th>Total_Dec_Records</th>
                    <th>Total_No_Chng_Records</th>
                    <th>Mac_Maint_Overlaps</th>
                </tr>
            """
            for index, row in results_summary.iterrows():
                table_html += f"""
                <tr>
                    <td>{row['Total_Records_Received']}</td>
                    <td>{row['Total_Records_Sent_To_RxClaim']}</td>
                    <td>{row['Total_Termed_Records']}</td>
                    <td>{row['Floors_Used']}</td>
                    <td>{row['Overrides_Used']}</td>
                    <td>{row['Total_Inc_Records']}</td>
                    <td>{row['Total_Dec_Records']}</td>
                    <td>{row['Total_No_Chng_Records']}</td>
                    <td>{row['Mac_Maint_Overlaps']}</td>
                </tr>
                    """
            table_html += "</table>"

            email_body += table_html

            # Create a temporary directory to store the CSV file
            tmp_dir = '/tmp/irx_algo_files'
            if not os.path.exists(tmp_dir):
                os.makedirs(tmp_dir)

            local_file_paths = []

            # Define CST (UTC-6) without daylight saving time
            CST = timezone(timedelta(hours=-6))

            # Get the current date and time in CST
            cst_time = datetime.now(CST)

            # Audit Report attachment
            csv_filename = f"IRX_LP_CUSTOM_AUDIT_REPORT_{datetime.today().date()}.csv"
            gcs_file_name = f'irx_algo_files/{csv_filename}'
            csv_bytes = res_df.to_csv(index=False).encode("utf-8")
            blob = bucket.blob(gcs_file_name)
            blob.upload_from_string(csv_bytes, content_type='text/csv')
            
            local_file_path = os.path.join(tmp_dir, csv_filename)
            blob.download_to_filename(local_file_path)
            local_file_paths.append(local_file_path)

            # Price Change Report attachment
            # excel_filename = f"LP_PRICE_CHANGE_REPORT_{datetime.today().date()}.xlsx"
            # gcs_excel_file_name = f'irx_algo_files/{cst_time.strftime('%Y-%m-%d')}/{excel_filename}'
            # blob = bucket.blob(gcs_excel_file_name)

            # Generate a signed URL for the Excel file 
            # url_expiration = timedelta(hours=168)  # URL valid for 168 hours
            # excel_signed_url = blob.generate_signed_url(expiration=url_expiration)

            # Regular (non‑signed) HTTPS URL (will require auth unless object made public)
            # object_url = f"https://storage.googleapis.com/{bucket.name}/{blob.name}"

            # logging.info(f"GCS object URL (non-signed): {object_url}")

            # # Add the signed URL to the email body
            # email_body += f"""
            # <p>Download the Price Change Report directly using the link below:</p>
            # <p><a href="{object_url}">Download Price Change Report</a></p>
            # """

            send_inline_email(subject=email_subject, body=email_body, context=context, files=local_file_paths)

            for file_path in local_file_paths:
                if os.path.exists(file_path):
                    os.remove(file_path)

            # csv_filename = f"IRX_LP_CUSTOM_AUDIT_REPORT_{datetime.today().date()}.csv"
            # gcs_file_name = f'irx_algo_files/{csv_filename}'
            # blob = bucket.blob(gcs_file_name)
            # blob.delete()

    except Exception as e:
        logging.error(f"FAILED TO GENERATE AUDIT REPORT, ERROR : {str(e)}")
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

prc_irx_lp_cust_process_id  = {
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

irx_lp_cust_pre_process  = {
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

irx_lp_cust_qc_check  = {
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

irx_lp_cust_price_generation  = {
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

irx_lp_cust_audit_report  = {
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

irx_lp_cust_update_process_gid  = {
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

    prc_irx_process_id = DataprocSubmitJobOperator(
        task_id='prc_irx_lp_cust_process_id',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_irx_lp_cust_process_id
    )

    irx_lp_cust_pre_process = DataprocSubmitJobOperator(
        task_id='irx_lp_cust_pre_process',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=irx_lp_cust_pre_process
    )

    irx_lp_cust_qc_check = DataprocSubmitJobOperator(
        task_id='irx_lp_cust_qc_check',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=irx_lp_cust_qc_check
    )

    check_qc_failure = PythonOperator(
        task_id = 'check_qc_failures',
        python_callable=check_qc_failures,
        provide_context=True
    )

    irx_lp_cust_price_generation = DataprocSubmitJobOperator(
        task_id='irx_lp_cust_price_generation',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=irx_lp_cust_price_generation
    )

    irx_lp_cust_audit_report = DataprocSubmitJobOperator(
        task_id='irx_lp_cust_audit_report',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=irx_lp_cust_audit_report
    )

    irx_lp_cust_update_prcs_gid = DataprocSubmitJobOperator(
        task_id='irx_lp_cust_update_prcs_gid',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=irx_lp_cust_update_process_gid
    )

    check_audit_failure = PythonOperator(
        task_id = 'check_audit_failure',
        python_callable=check_audit_failures,
        provide_context=True
    )

    audit_report_email = PythonOperator(
        task_id = 'audit_report_email',
        python_callable=send_audit_report_email,
        provide_context=True
    )

start >>  create_dataproc_cluster_external_trigger >> prc_irx_process_id >> irx_lp_cust_pre_process>> irx_lp_cust_qc_check >> check_qc_failure >> irx_lp_cust_price_generation >> irx_lp_cust_audit_report 
irx_lp_cust_audit_report >> irx_lp_cust_update_prcs_gid >> [check_audit_failure, audit_report_email] >> end