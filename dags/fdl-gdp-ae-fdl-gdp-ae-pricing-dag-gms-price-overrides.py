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
from google.cloud.exceptions import GoogleCloudError
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
import logging
from airflow.utils.email import send_email
from airflow.exceptions import AirflowSkipException
import pandas as pd
import time,re                    
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery,storage
from datetime import datetime, timedelta

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name needed
CLUSTER_NM_PARAM="price-overrides"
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


work0 = "mac_maintenance.prc_cmk_mac_price_overrides"

# Configurations
projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:abhishek.teli@cvshealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-cmk-price-overrides"

def send_inline_email(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GER_OPS_DE_BATCH@CVSHealth.com,Mark.Hightower@CVSHealth.com,Elena.Kinney@CVSHealth.com,Sheilla.Sagun@CVSHealth.com,Priscilla.Sanchez@CVSHealth.com,Dawn.Ciullo@CVSHealth.com,Barbara.Townsley@CVSHealth.com,Ali.Diab@CVSHealth.com,Kristin.Brennan@CVSHealth.com,Marijana.MilanovicFurundzic@CVSHealth.com,Anna.Posternak@CVSHealth.com,WuT@cvshealth.com,PetersR1@aetna.com,Sandra.Ryder@CVSHealth.com,Christopher.Larrea@CVSHealth.com'],
            to=['abhishek.teli@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GER_OPS_DE_BATCH@CVSHealth.com,Mark.Hightower@CVSHealth.com,Elena.Kinney@CVSHealth.com,Sheilla.Sagun@CVSHealth.com,Priscilla.Sanchez@CVSHealth.com,Dawn.Ciullo@CVSHealth.com,Barbara.Townsley@CVSHealth.com,Ali.Diab@CVSHealth.com,Kristin.Brennan@CVSHealth.com,Marijana.MilanovicFurundzic@CVSHealth.com,Anna.Posternak@CVSHealth.com,WuT@cvshealth.com,PetersR1@aetna.com,Sandra.Ryder@CVSHealth.com,Christopher.Larrea@CVSHealth.com'],
            to=['abhishek.teli@CVSHealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)

def send_inline_email_team(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=['GDP_Pricing_Management_Team@CVSHealth.com,abhishek.teli@CVSHealth.com'],
            #to=['abhishek.teli@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=['GDP_Pricing_Management_Team@CVSHealth.com,abhishek.teli@CVSHealth.com'],
            #to=['abhishek.teli@CVSHealth.com'],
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
lob = 'Caremark'
product = 'GER'
process_name = f"prc_cmk_price_overrides"

table_dict = {
    "GER OPT VCML REFERENCE CAREMARK" : [row['table_name'] for row in execute_query(client, f"""select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_overrides' and col_refrn_nm = 'PRICE OVERRIDE VCML REF'""").result()][0],
    "GER OPT BASE MAC LISTS CAREMARK" : [row['table_name'] for row in execute_query(client, f"""select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_overrides' and col_refrn_nm = 'PRICE OVERRIDE BASE MAC LIST'""").result()][0],
    "GER OPT MAC PRICE OVERRIDE CAREMARK STAGING" : [row['table_name'] for row in execute_query(client, f"""select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_overrides' and col_refrn_nm = 'PRICE OVERRIDE STAGING'""").result()][0],
    "GER OPT MAC PRICE OVERRIDE CAREMARK FDL" : [row['table_name'] for row in execute_query(client, f"""select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_overrides' and col_refrn_nm = 'PRICE OVERRIDE STAGING FDL'""").result()][0],
    "GER OPT MAC PRICE OVERRIDE CAREMARK FINAL" : [row['table_name'] for row in execute_query(client, f"""select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_overrides' and col_refrn_nm = 'PRICE OVERRIDE FINAL'""").result()][0],
    "GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC" : [row['table_name'] for row in execute_query(client, f"""select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_overrides' and col_refrn_nm = 'PRICE OVERRIDE FAILED QC'""").result()][0],
    "GER OPT PRICE OVERRIDE AUDIT LOG" : [row['table_name'] for row in execute_query(client, f"""select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_overrides' and col_refrn_nm = 'PRICE OVERRIDE AUDIT LOG'""").result()][0],
    "GER OPT PRICE OVERRIDE FILE LOAD TABLE INFO": f"""anbc-{env}.fdl_ent_abc_{env}.fdp_ingst_abc""",
    "GER OPT PRICE OVERRIDE PROCESS ID" : [row['table_name'] for row in execute_query(client, f"""select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_overrides' and col_refrn_nm = 'CMK PRICE OVERRIDE PROCESS ID'""").result()][0],
    "GER OPT PRICE OVERRIDE READ CTRL" : [row['table_name'] for row in execute_query(client, f"""select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_overrides' and col_refrn_nm = 'PRICE OVERRIDE READ CTRL'""").result()][0]
}


def insert_read_ctrl(process_id):
    query = f"""
    INSERT INTO {table_dict["GER OPT PRICE OVERRIDE READ CTRL"]}
    with max_read_timestamp as (
    select max(cnf_REC_INSRT_TS) as last_read from {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FDL"]}
    )
    select '{process_id}' as process_gid, last_read as last_read 
    from max_read_timestamp
    """
    try:
        results = client.query(query).result()
    except GoogleCloudError as e:
        logging.error("Unable to insert Read Timestamp")

def get_process_id(context, mode='generate'):
    if mode =='generate':
        process_id = str(time.time()).split('.')[0]
        query = f"""INSERT INTO {table_dict["GER OPT PRICE OVERRIDE PROCESS ID"]} (lob, product, process_name, process_gid, process_ts, process_status, created_by)
                VALUES ('{lob}', '{product}', '{process_name}', '{process_id}', current_timestamp(), 'active', 'Override_Process_ID')
                """
        try:
            res_process_id = client.query(query).result()
            return process_id
        except GoogleCloudError as e:
            raise AirflowSkipException(f"Unable to generate Process ID, error : {str(e)}")
    else:
        query = f"""
        SELECT process_gid FROM {table_dict["GER OPT PRICE OVERRIDE PROCESS ID"]} 
        WHERE lob = '{lob}' AND product = '{product}' AND process_name = '{process_name}' and status = 'active'
        ORDER BY process_ts DESC LIMIT 1
        """
        try:
            process_gid_res = client.query(query).result()
            process_gid = [row['process_gid'] for row in process_gid_res][0]
            return process_gid
        except GoogleCloudError as e:
            raise AirflowSkipException(f"Unable to fetch Process ID, error : {str(e)}")

def check_daily_recs(**context):
    process_gid = get_process_id(context)
    logging.info("Starting Price Override Price\n")
    query = f"""select count(*) as record_count from {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FDL"]}
            where cnf_REC_INSRT_TS > (select max(last_read) from {table_dict["GER OPT PRICE OVERRIDE READ CTRL"]})"""
    audit_log = f"""
            INSERT INTO {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]} (process_gid, process_name, process_step, start_time, status, load_dt)
            VALUES ('{process_gid}', '{process_name}', 'Check Daily Records', current_timestamp(), 'started', current_date())
        """
    
    try:
        results = execute_query(client, query).result()
        audit_results = execute_query(client, audit_log).result()

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No records found to process today: {datetime.today().date()}. Sending email to Business and exiting the DAG.\n")
            email_subject = f"No Records Found for Processing Today: {datetime.today().date()}."
            email_body = f"""
            <p>No Price Overrides Files found to process on {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)

            raise AirflowSkipException("No Record Found. Skipping the rest of the DAG.")
    
        else:
            query = f"""
                Select count(distinct split(fle_full_path,'_createdt')[0]) as record_count
                from {table_dict["GER OPT PRICE OVERRIDE FILE LOAD TABLE INFO"]}
                where ingst_strt_ts > (select max(datetime(last_read)) from {table_dict["GER OPT PRICE OVERRIDE READ CTRL"]}) and grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_override_ingestion'
            """
            summary_query = f"""
                    with records_recevied as (
                        select fle_nme, total_records_received
                        from (
                        Select split(SUBSTR(fle_full_path, LENGTH(fle_full_path) - INSTR(REVERSE(fle_full_path), '/') + 2), '_createdt')[0] as fle_nme,
                        trgt_tbl_row_cnt as total_records_received, row_number() over (partition by split(SUBSTR(fle_full_path, LENGTH(fle_full_path) - INSTR(REVERSE(fle_full_path), '/') + 2), '_createdt')[0] order by ingst_strt_ts desc) as latest_rec
                        from {table_dict["GER OPT PRICE OVERRIDE FILE LOAD TABLE INFO"]}
                        where ingst_strt_ts > (select max(datetime(last_read)) from {table_dict["GER OPT PRICE OVERRIDE READ CTRL"]}) and grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_override_ingestion'
                        ) where latest_rec = 1
                    ),
                    records_processed as (
                        select fle_nme, count(*) as total_records_to_process 
                        from {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK STAGING"]}
                        group by fle_nme
                    )
                    select *, 
                    Case when total_records_to_process = 0 then 'All Records are processed previously'
                        when total_records_to_process != total_records_received then 'Duplicate records exists at row level'
                        else ''
                    End as Comments
                    from (
                    select current_date() as run_date, 
                        a.fle_nme, 
                        total_records_received, 
                        ifnull(total_records_to_process,0) as total_records_to_process, 
                        (ifnull(total_records_received,0) - ifnull(total_records_to_process,0)) as total_duplicates_found
                        from records_recevied a left join records_processed b
                        on a.fle_nme like concat('%',b.fle_nme,'%')
                    )
                """
            try:
                results = execute_query(client, query).result()
                summary_df = client.query(summary_query).to_dataframe()

                record_count = [row['record_count'] for row in results][0]
                if record_count > 0:
                    logging.info(f"Found {record_count} File to process today: {datetime.today().date()}. Starting Price Override Process")
                    email_subject = f"Price Overrides Files Found for Processing Today: {datetime.today().date()}."
                    email_body = f"""
                    <p>Hi All,</p>
                    <p>{record_count} Price Override Files Found for Processing. Please find details below:.</p>
                    <p>Note : Duplicate Records will be rejected and will not be processed</p>
                    """
                    table_html = f"""
                    <table border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; width: 100%;">
                        <tr style="background-color: #ADD8E6;">
                            <th>Process_ID</th>
                            <th>Run_Date</th>
                            <th>File_Name</th>
                            <th>Total_Records_Received</th>
                            <th>Total_Records_To_Process</th>
                            <th>Total_Duplicates_Found</th>
                            <th>Comments</th>
                        </tr>
                    """
                    for index, row in summary_df.iterrows():
                        table_html += f"""
                        <tr>
                            <td>{process_gid}</td>
                            <td>{row['run_date']}</td>
                            <td>{row['fle_nme']}</td>
                            <td>{row['total_records_received']}</td>
                            <td>{row['total_records_to_process']}</td>
                            <td>{row['total_duplicates_found']}</td>
                            <td>{row['Comments']}</td>
                        </tr>
                        """

                    table_html += "</table>"

                    email_body += table_html

                    send_inline_email(email_subject, email_body, context)
            


            except GoogleCloudError as e:
                print(f"""Query Failed to Check Daily Records, Error: {str(e)}!!!""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    UPDATE {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]}
                    SET status = 'failed', end_time = current_timestamp(), failed_reason = '{error_msg}'
                    WHERE process_gid = '{process_gid}' AND process_step = 'Check Daily Records' AND status = 'started' and load_dt = current_date()
                """
                try:
                    query_job = client.query(query).result()
                except GoogleCloudError as e:
                    raise AirflowSkipException("Unable to update Audit Log for Check Daily Records step")
        update_audit_log = f"""
            UPDATE {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]}
            SET status = 'success', end_time = current_timestamp()
            WHERE process_gid = '{process_gid}' AND process_step = 'Check Daily Records' AND status = 'started' and load_dt = current_date()
        """
        query_job = client.query(update_audit_log).result()
    except Exception as e:
        error_msg =  re.sub('[\W_]+', ' ', str(e))
        query = f"""
                    UPDATE {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]}
                    SET status = 'failed', end_time = current_timestamp(), failed_reason = '{error_msg}'
                    WHERE process_gid = '{process_gid}' AND process_step = 'Check Daily Records' AND status = 'started' and load_dt = current_date()
                """
        query_job = client.query(query).result()
        print("Unable to fetch records to process")
        raise AirflowSkipException("Unable to fetch records to process")

def check_previous_runs(**context):    

    query = f"""
            SELECT count(*) as record_count
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE process_name = '{process_name}' AND status = 'failed'
            and process_gid in (SELECT process_gid FROM {table_dict["GER OPT PRICE OVERRIDE PROCESS ID"]}
            WHERE lob = '{lob}' AND product = '{product}' AND process_name = '{process_name}' and process_status = 'active')
            """
    try:
        results = client.query(query).result()

        record_count = [row['record_count'] for row in results][0]
        if record_count > 0:

            failed_process_gid = f"""
            SELECT process_gid 
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE process_name = '{process_name}' AND status = 'failed'
            and process_gid in (SELECT process_gid FROM {table_dict["GER OPT PRICE OVERRIDE PROCESS ID"]}
            WHERE lob = '{lob}' AND product = '{product}' AND process_name = '{process_name}' and process_status = 'active')
            ORDER BY end_time DESC LIMIT 1
            """
            try:
                results = client.query(failed_process_gid).result()
                process_gid = [row['process_gid'] for row in results][0]
                delete_final_query = f"""
                DELETE FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FINAL"]}
                WHERE process_gid = '{process_gid}'
                """
                delete_failed_query = f"""
                DELETE FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}
                WHERE process_gid = '{process_gid}'
                """
                update_process_gid = f"""
                UPDATE {table_dict["GER OPT PRICE OVERRIDE PROCESS ID"]}
                SET process_status = 'failed'
                WHERE process_gid = '{process_gid}' AND process_status = 'active'
                """

                try:
                    results = client.query(delete_final_query).result()
                    results = client.query(delete_failed_query).result()
                    results = client.query(update_process_gid).result()
                    logging.info("Deleted records from Final table for failed Process ID")
                except Exception as e:
                    print("Unable to delete records from Final table for failed Process ID")
                    raise AirflowSkipException(f"Query Execution failed")
            
            except Exception as e:
                print("Select Query Failed on Audit QC table")
                raise AirflowSkipException(f"Query Execution failed")
        
        else:
            print("No Execution Error.Proceding with next steps \n")

    except Exception as e:
        print(f"""QUERY EXECUTION FAILED. HAULTING PROCESS DUE TO {str(e)}!!!""")
        raise AirflowSkipException(f"Query Execution failed")

    
def send_error_records_email(**context):
    process_gid = get_process_id(context, 'get')
    bucket_name = f"{TENANT}-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)

    audit_log = f"""
            INSERT INTO {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]} (process_gid, process_name, process_step, start_time, status, load_dt)
            VALUES ('{process_gid}', '{process_name}', 'Send_Error_Records_Emails' , current_timestamp(), 'started', current_date())
        """
    
    query = f"""
            SELECT Distinct Customer_ID, 
            VCML_ID, 
            MAC_GPI_CD, 
            MAC_GPPC_CD, 
            Drug_ID, 
            Price_Ovrd_CD, 
            Price_Ovrd_Amt, 
            Price_Ovrd_Eff_DT, 
            Price_Ovrd_Exprn_DT, 
            Comments, 
            fle_nme as File_Name, 
            FAILED_STATUS as FAILED_REASON,
            process_gid,
            insert_ts as Run_Datetime
            FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}
            WHERE DATE(insert_ts) = current_date() and process_gid = '{process_gid}'
            """
    try:
        results = client.query(query).result()
        audit_results = execute_query(client, audit_log).result()
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)


        if res_df.empty:
            logging.info("No failed records Found")
        else:
            logging.info(f"""Sending Error records Email""")    
            email_subject = f"Failed Records in Price Override process on: {datetime.today().date()}."
            email_body = """
            <p>Hi All,</p>
            <p>Price Override process is completed.\n Please find attached filtered records from today's process from respective files.</p>
            <p>Best Regards,</p>
            <p>GMS Pricing DE Team</p>
            """
            grouped = res_df.groupby('File_Name')

            tmp_dir = '/tmp/price_overrides'
            if not os.path.exists(tmp_dir):
                os.makedirs(tmp_dir)

            local_file_paths = []

            for File_Name, group in grouped:
                csv_filename = f"{File_Name}_error_records_{datetime.today().date()}.csv"
                gcs_file_name = f'price_overrides/{csv_filename}'
                csv_bytes = group.to_csv(index=False).encode("utf-8")
                blob = bucket.blob(gcs_file_name)
                blob.upload_from_string(csv_bytes, content_type='text/csv')
                
                local_file_path = os.path.join(tmp_dir, csv_filename)
                blob.download_to_filename(local_file_path)
                local_file_paths.append(local_file_path)

            send_inline_email(subject=email_subject, body=email_body, context=context, files=local_file_paths)

            for file_path in local_file_paths:
                if os.path.exists(file_path):
                    os.remove(file_path)

            for File_Name, group in grouped:
                csv_filename = f"{File_Name}_error_records_{datetime.today().date()}.csv"
                gcs_file_name = f'price_overrides/{csv_filename}'
                blob = bucket.blob(gcs_file_name)
                blob.delete()
        
        update_audit_log = f"""
            UPDATE {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]}
            SET status = 'success', end_time = current_timestamp()
            WHERE process_gid = '{process_gid}' AND process_step = 'Send_Error_Records_Emails' AND status = 'started' and load_dt = current_date()
        """
        audit_results = execute_query(client, update_audit_log).result()
            
    except Exception as e:
        print(f"Email Sending Failed on Error Records, Error : {str(e)}")

        audit_log_fail = f"""
            UPDATE {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]} 
            SET status = 'failed', end_time = current_timestamp(), failed_reason = 'Email Sending Failed on Error Records'
            WHERE process_gid = '{process_gid}' AND process_step = 'Send_Error_Records_Emails' AND status = 'started' and load_dt = current_date()
        """
        try:
            audit_results = execute_query(client, audit_log_fail).result()  
        except GoogleCloudError as e:
            print("Unable to update Audit Log for Send_Error_Records_Emails step")
            raise Exception("Email Sending Failed on Error Records")

    
def send_success_records_email(**context):
    process_gid = get_process_id(context, 'get')
    bucket_name = f"{TENANT}-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)

    audit_log = f"""
            INSERT INTO {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]} (process_gid, process_name, process_step, start_time, status, load_dt)
            VALUES ('{process_gid}', '{process_name}', 'Send_Success_Records_Emails' , current_timestamp(), 'started', current_date())
        """

    query = f"""
            SELECT VCML_ID, COMMENTS, file_name, count(*) as VCML_CNT
            FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FINAL"]} 
            WHERE process_gid = '{process_gid}'
            GROUP BY VCML_ID, COMMENTS, file_name
            """
    
    sum_query = f"""
            with records_processed as (
            select fle_nme, process_gid, count(*) as total_records_processed from (
            select distinct a.*, b.fle_nme from {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FINAL"]} a
            left join {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FDL"]} b
            on a.customer_id = b.customer_id 
            and a.vcml_id = b.vcml_id
            and a.MAC_GPI_CD = b.MAC_GPI_CD
            and a.MAC_GPPC_CD = b.MAC_GPPC_CD
            and a.DRUG_ID = b.DRUG_ID 
            where a.process_gid = '{process_gid}'
            )
            group by fle_nme, process_gid
            ),
            records_received as (
            select fle_nme, total_records_received
            from (
            Select SPLIT(SPLIT(SUBSTR(fle_full_path, LENGTH(fle_full_path) - INSTR(REVERSE(fle_full_path), '/') + 2), '_createdt')[0],'.csv')[0] as fle_nme,
            trgt_tbl_row_cnt as total_records_received, row_number() over (partition by SPLIT(SPLIT(SUBSTR(fle_full_path, LENGTH(fle_full_path) - INSTR(REVERSE(fle_full_path), '/') + 2), '_createdt')[0], '.csv')[0] order by ingst_strt_ts desc) as latest_rec
            from {table_dict["GER OPT PRICE OVERRIDE FILE LOAD TABLE INFO"]}
            where ingst_strt_ts > (select max(datetime(last_read)) from {table_dict["GER OPT PRICE OVERRIDE READ CTRL"]}) and grp_prcs_nm = 'gms_pricing' and prcs_nm like 'prc_cmk_mac_price_override_ingestion'
            ) where latest_rec = 1
            ),
            records_failed as (
            select fle_nme, process_gid, count(*) as total_records_failed
            from {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}
            where process_gid = '{process_gid}'
            group by fle_nme, process_gid
            )
            select * from (
            select b.process_gid as process_gid, current_date() as run_date,a.fle_nme , 
            ifnull(a.total_records_received,0) as total_records_received, 
            ifnull(b.total_records_processed,0) as total_records_processed, 
            ifnull(c.total_records_failed,0) as total_records_failed,
            IFNULL(a.total_records_received,0) - (IFNULL(b.total_records_processed,0) + IFNULL(c.total_records_failed,0)) as total_row_duplicates
            from records_received a left join records_processed b 
            on a.fle_nme = b.fle_nme
            left join records_failed c 
            on b.fle_nme = c.fle_nme
            ) where total_records_processed != 0
            """

    try:
        results = client.query(query).result()
        audit_results = execute_query(client, audit_log).result()
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)
        results_sum = client.query(sum_query).to_dataframe()
        if res_df.empty:
            logging.info("Price Override Process Completed and No records Found in Final Table") 
            email_subject = f"No Records found : Price Override process Completed on: {datetime.today().date()}."
            email_body = """
            <p>Hi All,</p>
            <p>Price Override process is completed.\n No Records found in Final Table, please check the logs.</p>
            """
            send_inline_email_team(email_subject, email_body, context)
            raise Exception("No Records got loaded. Please Check!!")
        
        else:
            tmp_dir = '/tmp/price_overrides'
            if not os.path.exists(tmp_dir):
                os.makedirs(tmp_dir)
            
            csv_filename = f"Price_Overrides_VCML_Success_Records_{datetime.today().date()}.csv"
            gcs_file_name = f'price_overrides/{csv_filename}'
            csv_bytes = res_df.to_csv(index=False).encode("utf-8")
            blob = bucket.blob(gcs_file_name)
            blob.upload_from_string(csv_bytes, content_type='text/csv')
            
            local_file_path = os.path.join(tmp_dir, csv_filename)
            blob.download_to_filename(local_file_path)
            
            logging.info(f"""Sending Success records Email""")    
            email_subject = f"VCML Records Loaded for Price Override process on: {datetime.today().date()}."
            email_body = """
            <p>Hi All,</p>
            <p>Price Override process is completed.\n Please find details of Records processed in today's process in the attached file.</p>
            <p>Please find below the Audit report from today's Price Override Process</p>
            """

            logging.info(f"Summary Table from today's Price Override process : {datetime.today().date()}.")
            table_html = f"""
            <table border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; width: 100%;">
                <tr style="background-color: #ADD8E6;">
                    <th>Process_ID</th>
                    <th>Run_Date</th>
                    <th>File_Name</th>
                    <th>Total_Records_Received</th>
                    <th>Total_Records_Processed</th>
                    <th>Total_Records_Failed</th>
                    <th>Total_Row_Duplicates</th>
                </tr>
            """
            for index, row in results_sum.iterrows():
                table_html += f"""
                <tr>
                    <td>{row['process_gid']}</td>
                    <td>{row['run_date']}</td>
                    <td>{row['fle_nme']}</td>
                    <td>{row['total_records_received']}</td>
                    <td>{row['total_records_processed']}</td>
                    <td>{row['total_records_failed']}</td>
                    <td>{row['total_row_duplicates']}</td>
                </tr>
                    """

            table_html += "</table>"

            email_body += table_html

            send_inline_email(email_subject, email_body, context, files=[local_file_path])
            insert_read_ctrl(process_gid)

        if os.path.exists(local_file_path):
            os.remove(local_file_path)
        
        update_audit_log = f"""
            UPDATE {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]}
            SET status = 'success', end_time = current_timestamp()
            WHERE process_gid = '{process_gid}' AND process_step = 'Send_Success_Records_Emails' AND status = 'started' and load_dt = current_date()
        """
        audit_results = execute_query(client, update_audit_log).result()
            
    except Exception as e:
        audit_log_fail = f"""
            UPDATE {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]}
            SET status = 'failed', end_time = current_timestamp(), failed_reason = 'Email Sending Failed on Success Records'
            WHERE process_gid = '{process_gid}' AND process_step = 'Send_Success_Records_Emails' AND status = 'started' and load_dt = current_date()
        """
        try:
            audit_results = execute_query(client, audit_log_fail).result()
        except GoogleCloudError as e:
            print(f"Email Sending Failed on Error Records, Error : {str(e)}")
            raise Exception("Email Sending Failed on Error Records")
        
default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False 
}

custom_email_operator.recipient_email_list = default_dag_args[
    "email"] 

price_overrides_execution  = {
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
    
    create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
        task_id='create_dataproc_cluster_external_trigger',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        #impersonation_chain=connect_sa,
        poke_interval=60,
        conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )

    check_previous_run_status = PythonOperator(
        task_id = "check_previous_run_status",
        python_callable = check_previous_runs,
        provide_context=True
    )

    check_daily_records = PythonOperator(
        task_id = 'check_daily_records',
        python_callable=check_daily_recs,
        provide_context=True
    )
    
    prc_cmk_mac_price_override = DataprocSubmitJobOperator(
        task_id='price_overrides_execution',
        impersonation_chain=connect_sa, 
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=price_overrides_execution
    )

    # trigger_TD_refresh = TriggerDagRunOperator(
    #     task_id='trigger_prc_ovrd_td_refresh',
    #     trigger_dag_id='fdm-fdm-gms-aetna-ide-dag-cmk-price-override-export',
    #     wait_for_completion=True,
    #     poke_interval=60,
    # )

    send_success_email = PythonOperator(
        task_id = "send_success_email",
        python_callable = send_success_records_email,
        provide_context=True
    )

    send_failure_email = PythonOperator(
        task_id = "send_failure_email",
        python_callable = send_error_records_email,
        provide_context=True
    )

    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )

start >> create_dataproc_cluster_external_trigger >> check_previous_run_status >> check_daily_records >> prc_cmk_mac_price_override   
prc_cmk_mac_price_override >> [send_success_email, send_failure_email] >> end