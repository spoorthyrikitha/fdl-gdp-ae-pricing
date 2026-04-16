#!/usr/bin/env python
# coding: utf-8
#Author :  Sayantan Bhaumik

from datetime import datetime
import os
import sys
import logging
from airflow.utils.dates import days_ago
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
from airflow.sensors.external_task_sensor import ExternalTaskSensor
from airflow.operators.bash_operator import BashOperator
from airflow.exceptions import AirflowSkipException
import tempfile
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery, storage
from google.cloud.exceptions import GoogleCloudError
import pandas as pd
import time
import re
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator
)
from airflow.operators.python_operator import PythonOperator
# from airflow.operators.bash_operator import BashOperator
from airflow.operators.dagrun_operator import TriggerDagRunOperator
from airflow.sensors.python import PythonSensor
# from fdl_utils import custom_email_operator
# from fdl_utils.custom_email_operator import custom_callable_func
from airflow.operators.dummy import DummyOperator

# Define tenant
TENANT = "fdl-gdp-ae" 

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
email_list = ['sayantan.bhaumik@CVSHealth.com']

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

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:hari.nagisetty@CVSHealth.com"]  # add owner email id here
# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-gms-cmk-vcml-crosswalk"
log = logging.getLogger(f"{DAG_ID}")

cluster_nm_param="gms-ger-cmk-vcml-crosswalk"
cluster_name = f"{TENANT}-{cluster_nm_param}-cluster"  
lob = 'caremark'

dup_flag = False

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

def send_inline_email_team(subject, body, context, files=None):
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
        print(f"Executing query: \n{query}")
        results = client.query(query).to_dataframe()
        return results
    except Exception as e:
        logging.error('Failed to Execute the query')
        return pd.DataFrame()  # Return an empty DataFrame on error

client = get_imper_cred()

tbl_nm_sql = f"""
SELECT DISTINCT
  col_refrn_nm
  , prjct_nm || '.' || dtst_nm || '.' || tbl_nm AS table_name
FROM
  anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt
WHERE
  grp_prcs_nm = 'gms_pricing'
  AND prcs_nm = 'gms_cmk_vcml_crosswalk'
;
"""
# Execute the query to get metadata values
try:
    results = execute_query(client, tbl_nm_sql)
    if not results.empty:
        table_dict = dict(zip(results.col_refrn_nm, results.table_name))
    else:
        raise Exception("No results found for the Metadata query - fdp_job_dtl_cntrl_mtdt")
except Exception as e:
    logging.error(f"Error executing query: {e}")
    raise AirflowSkipException("Skipping the DAG run due to missing metadata entries.")


def insert_read_ctrl(process_id):
    query = f"""
    INSERT INTO {table_dict["GER OPT VCML CHANGE READ CNTRL"]}
    with max_read_timestamp as (
    select max(cnf_REC_INSRT_TS) as last_read from {table_dict["GER OPT VCML CHANGE TEMP STG RO"]}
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
        query = f"""INSERT INTO {table_dict["GER OPT VCML CHANGE PROCESS ID"]}
                VALUES ('{process_id}')
                """
        try:
            res_process_id = client.query(query).result()
            return process_id
        except GoogleCloudError as e:
            print(f"""Query to get process id, Error: {str(e)}!!!\n""")
            error_msg =  re.sub('[\W_]+', ' ', str(e))
            print(error_msg)
    else:
        query = f"""
        SELECT process_gid FROM {table_dict["GER OPT VCML CHANGE PROCESS ID"]} ORDER BY process_gid desc limit 1
        """
        try:
            process_gid_res = client.query(query).result()
            process_gid = [row['process_gid'] for row in process_gid_res][0]
            return process_gid
        except GoogleCloudError as e:
            logging.error(f"Failed to log error")

def check_daily_recs(**context):
    logging.info("Starting Crosswalk Price\n")
    query = f"""select count(*) as record_count from {table_dict["GER OPT VCML CHANGE TEMP STG RO"]}
            where cnf_REC_INSRT_TS > (select max(last_read) from {table_dict["GER OPT VCML CHANGE READ CNTRL"]})"""
    process_gid = get_process_id(context)
    try:
        results = execute_query(client, query)
        if results.record_count[0] == 0:
            logging.info(f"No records found to process today: {datetime.today().date()}. Sending email to Business and exiting the DAG.\n")
            email_subject = f"No Records Found for Processing Today: {datetime.today().date()}."
            email_body = f"""
            <p>No Crosswalk Files found to process on {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)

            query = f"""INSERT INTO {table_dict["GER OPT VCML CHANGE JOB STATUS"]}
                VALUES('{process_gid}','File_Ingestion', 'FAILED', 'NO RECORD INGESTED', current_timestamp(), '')"""
            
            results = execute_query(client, query)

            raise AirflowSkipException("No Record Found. Skipping the rest of the DAG.")
    
        else:
            query = f"""
                Select count(distinct split(fle_full_path,'_createdt')[0]) as record_count
                from {table_dict["GER OPT PRICE OVERRIDE FILE LOAD TABLE INFO"]}
                where date(ingst_strt_ts) = current_date() and grp_prcs_nm = 'gms_pricing' and prcs_nm like 'gms_ger_cmk_vcml_crosswalk_ingestion'
            """
            summary_query = f"""
                    with records_recevied as (
                        select fle_nme, total_records_received
                        from (
                        Select split(SUBSTR(fle_full_path, LENGTH(fle_full_path) - INSTR(REVERSE(fle_full_path), '/') + 2), '_createdt')[0] as fle_nme,
                        trgt_tbl_row_cnt as total_records_received, row_number() over (partition by split(SUBSTR(fle_full_path, LENGTH(fle_full_path) - INSTR(REVERSE(fle_full_path), '/') + 2), '_createdt')[0] order by ingst_strt_ts desc) as latest_rec
                        from {table_dict["GER OPT PRICE OVERRIDE FILE LOAD TABLE INFO"]}
                        where date(ingst_strt_ts) = current_date() and grp_prcs_nm = 'gms_pricing' and prcs_nm like 'gms_ger_cmk_vcml_crosswalk_ingestion'
                        ) where latest_rec = 1
                    ),
                    records_processed as (
                        select fle_nme, count(*) as total_records_to_process 
                        from {table_dict["GER OPT VCML CHANGE TEMP STG RO"]}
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
                results = execute_query(client, query)
                summary_df = client.query(summary_query).to_dataframe()
                record_count = results.record_count[0]
                if record_count > 0:
                    logging.info(f"Found {record_count} File to process today: {datetime.today().date()}. Starting Crosswalk Process")
                    email_subject = f"Crosswalk Files Found for Processing Today: {datetime.today().date()}."
                    email_body = f"""
                    <p>Hi All,</p>
                    <p>{record_count} Crosswalk Files Found for Processing. Please find details below:.</p>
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
                            <td>{row['Comments']}
                        </tr>
                        """

                    table_html += "</table>"

                    email_body += table_html

                    send_inline_email(email_subject, email_body, context)

            except GoogleCloudError as e:
                print(f"""Query Failed to Check Daily Records, Error: {str(e)}!!!""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                print(error_msg)
                try:
                    raise AirflowSkipException("Query Failed to Check Daily Records")
                except GoogleCloudError as e:
                    logging.error(f"Failed to log error")
                    raise AirflowSkipException("No Records to Process")
    
    except Exception as e:
        print("No Records to Process")
        raise AirflowSkipException("No Records to Process")
    
def send_error_records_email(**context):
    process_gid = get_process_id(context, 'get')
    bucket_name = f"{TENANT}-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)
    
    query = f"""
        SELECT
        CUSTOMER_ID,
        CUSTOMER_NAME,
        VCML_ID,
        CHANGE_TYPE_CD,
        CHANGE_TYPE,
        REJECTION_REASON,
        FILE_NAME
        FROM (
        SELECT
            CAT.CUSTOMER_ID,
            COALESCE(CAT.CUSTOMER_NAME,'') AS CUSTOMER_NAME,
            CAT.VCML_ID,
            CAT.CHANGE_TYPE_CD,
            CAT.CHANGE_TYPE,
            CAT.REJECTION_REASON,
            CAT.FILE_NAME
        FROM
            {table_dict["GER OPT VCML CHANGE TEMP REJ CONC RW"]} CAT
        WHERE
            (CAT.VCML_ID LIKE 'MAC%' or CAT.VCML_ID LIKE 'TRU%' or CAT.VCML_ID LIKE 'UCL%')
            AND FILE_NAME IN (
            SELECT
            DISTINCT FILE_NAME
            FROM
            {table_dict["GER OPT VCML CHANGE TEMP RW"]})
        UNION ALL
        SELECT
            TEMP.CUSTOMER_ID,
            TEMP.CUSTOMER_NAME,
            TEMP.VCML_ID,
            TEMP.CHANGE_TYPE_CD,
            TEMP.CHANGE_TYPE,
            'CUSTOMER_ID IS IN REJECTED LIST' AS REJECTION_REASON,
            TEMP.FILE_NAME
        FROM
            {table_dict["GER OPT VCML CHANGE TEMP RW"]} TEMP
        JOIN
            {table_dict["GER OPT VCML CHANGE TEMP REJ RW"]} REJ
        ON
            TEMP.CUSTOMER_ID=REJ.CUSTOMER_ID
            AND TEMP.FILE_NAME=REJ.FILE_NAME
        WHERE
            TEMP.VCML_ID NOT IN (
            SELECT
            DISTINCT REJ.VCML_ID
            FROM
            {table_dict["GER OPT VCML CHANGE TEMP REJ RW"]} REJ)
        GROUP BY
            TEMP.CUSTOMER_ID,
            TEMP.CUSTOMER_NAME,
            TEMP.VCML_ID,
            TEMP.CHANGE_TYPE_CD,
            TEMP.CHANGE_TYPE,
            TEMP.FILE_NAME ) TP
        ORDER BY
        1 ;
            """
    try:
        results = client.query(query).result()
        print(results)
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)


        if res_df.empty:
            logging.info("No failed records Found")
        else:
            logging.info(f"""Sending Error records Email""")    
            email_subject = f"Failed Records in Crosswalk process on: {datetime.today().date()}."
            email_body = """
            <p>Hi All,</p>
            <p>Crosswalk process is completed.\n Please find attached filtered records from today's process from respective files.</p>
            <p>Best Regards,
            GMS Pricing DE Team</p>
            """
            grouped = res_df.groupby('FILE_NAME') #parition by filename

            tmp_dir = '/tmp/crosswalk' #prepar file and put it into this folder
            if not os.path.exists(tmp_dir):
                os.makedirs(tmp_dir)

            local_file_paths = []

            for File_Name, group in grouped: #create file and store in gcs bucket
                csv_filename = f"{File_Name}_error_records_{datetime.today().date()}.csv"
                gcs_file_name = f'crosswalk/{csv_filename}' #note: change later
                csv_bytes = group.to_csv(index=False).encode("utf-8") 
                blob = bucket.blob(gcs_file_name)
                blob.upload_from_string(csv_bytes, content_type='text/csv')
                
                local_file_path = os.path.join(tmp_dir, csv_filename)
                blob.download_to_filename(local_file_path)
                local_file_paths.append(local_file_path) #appending all error files into list

            send_inline_email(subject=email_subject, body=email_body, context=context, files=local_file_paths)

            for file_path in local_file_paths:
                if os.path.exists(file_path):
                    os.remove(file_path)

            for File_Name, group in grouped:
                csv_filename = f"{File_Name}_error_records_{datetime.today().date()}.csv"
                gcs_file_name = f'crosswalk/{csv_filename}'
                blob = bucket.blob(gcs_file_name)
                blob.delete()
            
    except Exception as e:

        print(f"Email Sending Failed on Error Records, Error : {str(e)}")
        raise Exception("Email Sending Failed on Error Records")

    
def send_success_records_email(**context, ):
    process_gid = get_process_id(context, 'get')
    bucket_name = f"{TENANT}-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)

    
    sum_query = f"""
            SELECT
            CUSTOMER_ID,
            CHNL_IND,
            BASE_MAC_LIST_ID,
            VCML_ID,
            SCALE_FACTOR,
            TRANSACTION_TYPE_CD,
            TRANSACTION_TYPE_DESC,
            FLOOR_IND,
            PROCESS_DATE
            FROM (
            SELECT
                w.CUSTOMER_ID,
                w.CHNL_IND,
                COALESCE(w.BASE_MAC_LIST_ID_NEW,w.BASE_MAC_LIST_ID_OLD) AS BASE_MAC_LIST_ID,
                w.VCML_ID,
                COALESCE(w.SCALE_FACTOR_NEW,w.SCALE_FACTOR_OLD) AS SCALE_FACTOR,
                w.TRANSACTION_TYPE_CD,
                w.TRANSACTION_TYPE_DESC,
                w.FLOOR_IND,
                CAST(w.process_date AS date) AS Process_date
            FROM
                {table_dict["GER OPT VCML CHANGE WORK RW"]} w
            WHERE
                Rec_Add_TS  > (select max(last_read) from {table_dict["GER OPT VCML CHANGE READ CNTRL"]})
                AND (comments IS NULL
                OR Comments NOT LIKE '%GFRI MAC%')
                AND Rec_Add_User='ETL_VCML_CHG_REQ_PRC'
                AND Rec_Chg_User='ETL_VCML_CHG_REQ_PRC'
                AND (VCML_ID LIKE 'MAC%' or VCML_ID LIKE 'TRU%' or VCML_ID LIKE 'UCL%')
                AND VCML_ID IN (
                SELECT
                VCML_ID
                FROM
                {table_dict["GER OPT VCML CHANGE TEMP RW"]})
            QUALIFY
                RANK() OVER (ORDER BY rec_add_ts DESC)=1 ) TP
            ORDER BY
            1 ;
            """

    try:
        results_sum = client.query(sum_query).result()
        print(results_sum)
        rows = [dict(row) for row in results_sum]
        res_df = pd.DataFrame(rows)

        if res_df.empty:
            logging.info("Crosswalk Process Completed and No records Found in Final Table") 
            email_subject = f"No Records found : Crosswalk process Completed on: {datetime.today().date()}."
            email_body = """
            <p>Hi All,</p>
            <p>Crosswalk process is completed.\n No Records found in Final Table, please check the logs.</p>
            """
            send_inline_email(email_subject, email_body, context)
            raise Exception("No Records got loaded. Please Check!!")
        
        else:
            tmp_dir = '/tmp/crosswalk/'
            if not os.path.exists(tmp_dir):
                os.makedirs(tmp_dir)
            
            csv_filename = f"Crosswalk_Success_Records_{datetime.today().date()}.csv"
            gcs_file_name = f'/crosswalk/{csv_filename}'
            csv_bytes = res_df.to_csv(index=False).encode("utf-8")
            blob = bucket.blob(gcs_file_name)
            blob.upload_from_string(csv_bytes, content_type='text/csv')
            
            local_file_path = os.path.join(tmp_dir, csv_filename)
            blob.download_to_filename(local_file_path)
            
            logging.info(f"""Sending Success records Email""")    
            email_subject = f"VCML Records Loaded for Crosswalk process on: {datetime.today().date()}."
            email_body = """
            <p>Hi All,</p>
            <p>Crosswalk process is completed.\n Please find details of Records processed in today's process in the attached file.</p>
            """

            logging.info(f"Summary Table from today's Crosswalk process : {datetime.today().date()}.")
            send_inline_email(email_subject, email_body, context, files=[local_file_path])
            insert_read_ctrl(process_gid)

        if os.path.exists(local_file_path):
            os.remove(local_file_path)
            
    except Exception as e:

        logging.error(f"Email Sending Failed on Error Records, Error : {str(e)}")
        raise Exception("Email Sending Failed on Error Records")
    

def get_job_status(**context):

    process_gid = get_process_id(context, 'get')

    query_success = f"""
            select distinct process_gid as success_process_id from {table_dict["GER OPT VCML CHANGE WORK RW"]}
            where process_gid = '{process_gid}'
            """
    
    query_failed = f"""
            select distinct process_gid as failure_process_id from {table_dict["GER OPT VCML CHANGE TEMP REJ RW"]}
            where process_gid = '{process_gid}'
            """
    
    success_result = client.query(query_success).result()
    failed_result = client.query(query_failed).result()

    try:
        success_id = [row['success_process_id'] for row in success_result][0]
    except Exception as e:
        success_id = ''
    
    try:
        failure_id = [row['failure_process_id'] for row in failed_result][0]
    except Exception as e:
        failure_id = ''

    if success_id == '' and failure_id == '':
        table_name = table_dict["GER OPT VCML CHANGE TEMP RW"]
    elif success_id is None:
        table_name = table_dict["GER OPT VCML CHANGE TEMP REJ RW"]
    else:
        table_name = table_dict["GER OPT VCML CHANGE WORK RW"]

    query = f"""INSERT INTO {table_dict["GER OPT VCML CHANGE JOB STATUS"]}
                select process_gid, 
                'CROSSWALK' as process_name,
                case 
                    when '{success_id}' = '' and '{failure_id}' = '' then "Failed"
                    else "Success" 
                end as job_status,
                case 
                    when '{success_id}' = '' and '{failure_id}' = '' then "Crosswalk Process Failed"
                    else "" 
                end as reason,
                current_timestamp(),
                file_name
                from {table_name}
                where process_gid = '{process_gid}'
                limit 1
                """
    print(query)
    result = client.query(query).result()


        
default_dag_args = {
    'start_date': days_ago(1),
    'retries': 0,
    'project_id': PROJECT_ID,
    "email": email_list,
    "email_on_failure": False
}

custom_email_operator.recipient_email_list = default_dag_args["email"]    # This is mandatory, list of email recepients else dag fails.

gms_cmk_vcml_crosswalk = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        # specify gs:// path of your main.py file 
        "properties": {
            "spark.submit.deployMode": "cluster"
        },
        "args": [f"--sysConf=sndbx.fdp_env", f"--work=mac_maintenance.gms_cmk_vcml_crosswalk", f"--projConf=mac_maintenance.projConf_mac_maintenance", f"--env={env}", f"--tenant={TENANT}", f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
        "python_file_uris": [f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip", f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip", f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip", f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"], "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

with models.DAG(
        DAG_ID,
        schedule_interval = None,
        catchup = False,
        on_success_callback = custom_callable_func,
        on_failure_callback = custom_callable_func,
        default_args = default_dag_args,
        access_control={'fdl-gdp-ae': {'can_read', 'can_edit' }},
        tags = DAG_TAGS) as dag:
    
    start_task = DummyOperator(
        task_id='start_task',
        dag=dag
    )
    
    trigger_Crosswalk_ingestion_dag = TriggerDagRunOperator(
        task_id = 'trigger_Crosswalk_ingestion_dag',
        trigger_dag_id ='fdl-gdp-ide-aetna-dag-caremark-ingest-vcml-crosswalk',
        wait_for_completion=True,
        poke_interval=60, 
    )

    create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
        task_id='create_dataproc_cluster_external_trigger',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        #impersonation_chain=connect_sa,
        poke_interval=60,
        conf= {"cluster_nm_param": cluster_nm_param, "ubuntu_image_param":"2.1.20-ubuntu20"},
        trigger_rule="all_done"
    )

    check_daily_records = PythonOperator(
        task_id = 'check_daily_records',
        python_callable=check_daily_recs,
        provide_context=True,
        trigger_rule="all_done"
    )
    
    gms_cmk_vcml_crosswalk_process = DataprocSubmitJobOperator(
        task_id='gms_cmk_vcml_crosswalk',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=gms_cmk_vcml_crosswalk
    )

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

    check_job_status = PythonOperator(
        task_id = "check_job_status",
        python_callable = get_job_status,
        provide_context=True
    )

    end_task = DummyOperator(
        task_id='end_task',
        dag=dag
    )



start_task >> trigger_Crosswalk_ingestion_dag >> create_dataproc_cluster_external_trigger >>  check_daily_records >> gms_cmk_vcml_crosswalk_process 
gms_cmk_vcml_crosswalk_process >> [send_success_email, send_failure_email] >> check_job_status >> end_task