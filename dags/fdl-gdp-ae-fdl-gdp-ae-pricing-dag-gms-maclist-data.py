#!/usr/bin/env python
# coding: utf-8
### =============================================
###
### Script Name: fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms-maclist-data
###
### Description: This python file has the fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms-maclist-data DAG for MAC Automation Reporting
###
### Version: 1.1
###
### Date: May 18,2025
###
### Author: Hrishikesh S. Pawar
###
### ==============================================
#!/usr/bin/env python
# coding: utf-8


"""
This DAG relies on an Airflow variable
https://airflow.apache.org/concepts.html#variables
* project_id - Google Cloud Project ID to use for the Cloud Dataproc Template.
"""

import os
import sys
from datetime import datetime, timedelta, timezone
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator,
    DataprocDeleteClusterOperator
)
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from airflow.utils.dates import days_ago
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.models.dagrun import DagRun

sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
from airflow.operators.email_operator import EmailOperator
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery, storage
from google.cloud.exceptions import GoogleCloudError
from google.api_core.exceptions import BadRequest
from io import BytesIO
import logging
import re

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name is needed

# Cluster specific vars
cluster_nm_param = "maclist-report"
# cluster_nm_param = f"{datetime.now().strftime('%Y%m%d-%H%M%S')}"
# cluster_nm_param = "multi-node-temp"
cluster_name = f"{TENANT}-{cluster_nm_param}-cluster"  # must be unique and cannot have underscore

#User specific vars
cluster_nm_param = 'hrishikesh-pawar'
USER = 'hrishikesh-pawar'  # Need to pass user_name in config JSON while triggering dag : Ex: {"user_name": "siddartha-dasharadhi"}
cluster_name = f"{TENANT}-{USER}-cluster"  # must be unique and cannot have underscore
email_list = ['hrishikeshsanjay.pawar@cvshealth.com','Vinothkumar.Bangarusamy@CVSHealth.com']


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
email_list = ['hrishikeshsanjay.pawar@CVSHealth.com','Vinothkumar.Bangarusamy@CVSHealth.com']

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
    email_list = ['hrishikeshsanjay.pawar@CVSHealth.com','Vinothkumar.Bangarusamy@CVSHealth.com']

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
    email_list = ['hrishikeshsanjay.pawar@CVSHealth.com','Vinothkumar.Bangarusamy@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"


# work/projConf corresponds to Pre apc
# place python file which contains actual sql code  
work = "misc.ger_opt_maclist_data"
projConf = "misc.projConf_maclist_data"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:hrishikeshsanjay.pawar@CVSHealth.com"]  # add owner email id here
# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-gms-maclist-data"
# DAG_ID for airflow testing (make the file name match this DAG ID):

default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False, # if TRUE, another email is sent upon dag failure.
    "depends_on_past": False,
    "email_on_retry": True,
    'params': {
         "cluster_nm_param": "team-integration"
     }
}

custom_email_operator.recipient_email_list = default_dag_args["email"] # This is mandatory, list of email recepients else dag fails.

def send_inline_email(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to='hrishikeshsanjay.pawar@cvshealth.com,Vinothkumar.Bangarusamy@CVSHealth.com,Alexander.Hope2@cvshealth.com,Travis.Brown2@cvshealth.com,brett.jaksim@cvshealth.com,Elizabeth.Schroll@CVSHealth.com,ManasaReddy.Netapalli@CVSHealth.com',
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to='hrishikeshsanjay.pawar@cvshealth.com,Vinothkumar.Bangarusamy@CVSHealth.com,Alexander.Hope2@cvshealth.com,Travis.Brown2@cvshealth.com,brett.jaksim@cvshealth.com,Elizabeth.Schroll@CVSHealth.com,ManasaReddy.Netapalli@CVSHealth.com',
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)

def send_inline_email_team(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to='hrishikeshsanjay.pawar@cvshealth.com,Vinothkumar.Bangarusamy@CVSHealth.com,Alexander.Hope2@cvshealth.com,Travis.Brown2@cvshealth.com,brett.jaksim@cvshealth.com,Elizabeth.Schroll@CVSHealth.com,ManasaReddy.Netapalli@CVSHealth.com',
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to='hrishikeshsanjay.pawar@cvshealth.com,Vinothkumar.Bangarusamy@CVSHealth.com,Alexander.Hope2@cvshealth.com,Travis.Brown2@cvshealth.com,brett.jaksim@cvshealth.com,Elizabeth.Schroll@CVSHealth.com,ManasaReddy.Netapalli@CVSHealth.com',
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
    client = bigquery.Client(credentials=target_credentials, project=f"anbc-{env}-fdl-gdp-ae")
    return client

def get_report_id(**context):
    # Access the report_id from dag_config
    dag_config = context['dag_run'].conf
    report_id = dag_config.get('report_id', '0')  # Default to 0 if not provided
    print(f"Report ID: {report_id}")

    return report_id

def get_gcs_report_link(client: bigquery.Client, report_id: str):
    tmp_dir = '/tmp/maclist_report'
    if not os.path.exists(tmp_dir):
        os.makedirs(tmp_dir)

    # Define CST (UTC-6) without daylight saving time
    CST = timezone(timedelta(hours=-6))

    # Get the current date and time in CST
    cst_time = datetime.now(CST)

    storage_client = storage.Client(credentials=client._credentials, project=client.project)
    bucket = storage_client.bucket(f"fdl-gdp-ae-ent-data-{env}")
    gcs_path_excel = f"maclist_reports/{cst_time.strftime('%Y-%m-%d')}/maclist_report_{report_id}.xlsx"
    gcs_path_zip = f"maclist_reports/{cst_time.strftime('%Y-%m-%d')}/maclist_report_{report_id}.zip"

    # Check if the file exists in GCS
    if bucket.blob(gcs_path_zip).exists():
        report_name = f"maclist_report_{report_id}.zip"
        #local_file_path = os.path.join(tmp_dir, report_name)
        blob = bucket.blob(gcs_path_zip)
        #blob.download_to_filename(local_file_path)
    elif bucket.blob(gcs_path_excel).exists():
        report_name = f"maclist_report_{report_id}.xlsx"
        #local_file_path = os.path.join(tmp_dir, report_name)
        blob = bucket.blob(gcs_path_excel)
        #blob.download_to_filename(local_file_path)
    else:
        raise FileNotFoundError(f"No report found for report_id: {report_id} in GCS bucket fdl-gdp-ae-ent-data-{env}.")

    # Generate a signed URL (valid for 1 hour)
    signed_url = blob.generate_signed_url(expiration=timedelta(hours=168))
    print(signed_url)

    print(f"Downloaded maclist_report_{report_id} from bucket fdl-gdp-ae-ent-data-{env}.")
    return signed_url
    #return local_file_path, signed_url

def report_email(**context):
    """
    This function is used to send excel report via email at the end of the DAG run.
    """
    client = get_imper_cred()
    print(client.project)
    print(client._credentials)
    
    report_id = None
    start_date = None
    end_date = None
    maclist_ids_str = None
    
    print("Fetching the latest report input parameters from MAClist_Params table...")

    try:
        
        report_id = get_report_id(**context)

        print(f"Report ID from context: {report_id}")

        # Query to get the latest latest input parameters from MAClist_Params table
        input_params_query = f"""select report_id, maclist_id, start_date, end_date from `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.maclist_report_params` where report_id = '{report_id}' and report_id is not null;""" 
        result_df = client.query(input_params_query).result().to_dataframe()
        
        if not result_df.empty:
            report_id = result_df['report_id'].iloc[0]
            maclist_ids_str = result_df['maclist_id'].iloc[0]
            start_date = result_df['start_date'].iloc[0] #.strftime('%Y-%m-%d')
            end_date = result_df['end_date'].iloc[0] #.strftime('%Y-%m-%d')
        
        print("Report ID:", report_id)
        print("Maclist IDs:", maclist_ids_str)
        print("Start Date:", start_date)
        print("End Date:", end_date)
    
    except BadRequest as e:
        print(f"""Query to get input parameters, Error: {str(e)}!!!\n""")

    try:
        #local_file_path, gcs_path = download_report_from_gcs(client, report_id)
        gcs_path = get_gcs_report_link(client, report_id)

        subject = f"Maclist Report - {datetime.today().date()} - {report_id}"

        report_link = f'<a href="{gcs_path}" target="_blank">Download Report</a>'

        body = f"""
        <p>Dear Team,</p>
        <p>Please find the Maclist report download link and details below: </p>
        <p><b>Report ID:</b> {report_id}</p>
        <p style="word-wrap: break-word; white-space: normal;"><b>Maclist IDs:</b> {maclist_ids_str}</p>
        <p><b>Start Date:</b> {start_date}</p>
        <p><b>End Date:</b> {end_date}</p>
        <p><b>Report Link:</b> {report_link}</p>
        <p>Thank you!</p>
        """
        #send_inline_email_team(subject, body, context, files=[local_file_path])
        send_inline_email_team(subject, body, context)

        # maclist_report_audit_log
        query = f"""
                UPDATE `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.maclist_report_audit_log`
                SET status = 'Successful', insert_ts = current_timestamp()
                WHERE report_id = '{report_id}';
                """
        
        results = client.query(query).result()
        
        print("Maclist report email sent successfully.")

    except Exception as e:
        error_msg =  re.sub('[\W_]+', ' ', str(e))
        print(f"""ERROR SENDING MACLIST REPORT EMAIL. HALTING PROCESS DUE TO {str(e)}!!!""")
        query_error_log = f"""
            INSERT INTO `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.maclist_report_error_log`
            VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "ERROR SENDING MACLIST REPORT EMAIL!!", '{error_msg}', current_timestamp())
        """

        query_audit_log = f"""
                    UPDATE `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.maclist_report_audit_log`
                    SET status = 'Failed', insert_ts = current_timestamp()
                    WHERE report_id = '{report_id}';
                    """
        try: 
            client.query(query_error_log).result()
            client.query(query_audit_log).result()
        except Exception as e:
            logging.error(f"""Failed to log error due to {str(e)}""")
        raise

def send_error_records_email(**context):
    """
    This function is used to send error records email at the end of the DAG run.
    """
    print("Starting to send error records email...")
    report_id = None
    report_id = get_report_id(**context)
    print(f"Report ID from context: {report_id}")
    client = get_imper_cred()
    print(client.project)
    print(client._credentials)

    error_records = None
    try:
        # Query to get the latest latest input parameters from MAClist_Params table
        # report_id_query = f"""select report_id from `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.maclist_report_params` where report_id is not null order by report_id desc limit 1;""" 
        # result_df = client.query(report_id_query).result().to_dataframe()
        # report_id = result_df['report_id'].iloc[0]
        print("Latest Report ID:", report_id)

        print("Fetching error records for the latest report ID...")
        # Query to get the error records from maclist_report_error_log table
        error_records_query = f"""select * from `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.maclist_report_error_log`
                                where report_id = '{report_id}';"""
        result_df = client.query(error_records_query).result().to_dataframe()

        if not result_df.empty:
            error_records = result_df.to_html(index=False)
            print("Error Records fetched successfully.")

            subject = f"Error processing Maclist Report - {datetime.today().date()}"
            body = f"""
            <p>Dear Team,</p>
            <p>Please find below the latest error records:</p>
            {error_records if error_records else "<p>No error records found.</p>"}
            <p>Thank you!</p>
            """
            send_inline_email_team(subject, body, context)

            print("Error records email sent successfully.")
        else:
            print("No error records found for the latest report ID.")      
    
    except BadRequest as e:
        print(f"""Query to get error records, Error: {str(e)}!!!\n""")

# maclist_data_process  = {
#         "placement": {
#             "cluster_name": f"{cluster_name}"
#         },
#         "pyspark_job": {
#             "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
#             "properties": {
#                 "spark.submit.deployMode": "cluster",
#         },
#     "args" : [f"--sysConf={sysConf}" ,f"--work={work}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}",f"--report_id={report_id}"],
#         "python_file_uris": [
#         f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
#         f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
#         f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
#         f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
#         "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
#         }
#     }

maclist_data_process = None

def generate_maclist_data_process(**context):
    
    # Access report_id from dag_run.conf
    report_id = get_report_id(**context)

    # Dynamically generate the maclist_data_process configuration
    print(f"Generating maclist_data_process configuration for report_id: {report_id}")

    maclist_data_process  = {
        "placement": {
            "cluster_name": f"{cluster_name}"
        },
        "pyspark_job": {
            "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
            "properties": {
                "spark.submit.deployMode": "cluster",
        },
    "args" : [f"--sysConf={sysConf}" ,f"--work={work}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--job_linage_run_id={report_id}", f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
        "python_file_uris": [
        f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
        f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
        f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
        f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
        }
    }

    print(maclist_data_process)
    
    # # Push the configuration to XComs
    context['ti'].xcom_push(key='maclist_data_process', value=maclist_data_process)
    
    print("maclist_data_process configuration generated and pushed to XComs.")
    print(context['ti'].xcom_pull(task_ids='generate_maclist_data_process', key='maclist_data_process'))

    # maclist_data_process = context['ti'].xcom_pull(task_ids='generate_maclist_data_process', key='maclist_data_process')
    # if not maclist_data_process:
    #     raise ValueError("maclist_data_process configuration not found in XComs.")
    # return maclist_data_process

def start(**kwargs):
    return "In start"

def end(**kwargs):
    return "In end"

with models.DAG( DAG_ID, schedule_interval=schedule_interval, on_success_callback=custom_callable_func,on_failure_callback=custom_callable_func,default_args=default_dag_args, max_active_runs=1, render_template_as_native_obj=True, tags=DAG_TAGS) as dag:
    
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
        conf= {"cluster_nm_param": cluster_nm_param}
    )

    generate_maclist_data_process_task = PythonOperator(
    task_id='generate_maclist_data_process',
    python_callable=generate_maclist_data_process,
    provide_context=True,  # Ensures kwargs is passed
    dag=dag
    )

    maclist_data_process_task = DataprocSubmitJobOperator(
        task_id='maclist_data_process',
        impersonation_chain=connect_sa,
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job="{{ ti.xcom_pull(task_ids='generate_maclist_data_process', key='maclist_data_process') }}",
        dag=dag
    )

    send_report = PythonOperator(
        task_id = 'send_report',
        python_callable=report_email,
        provide_context=True
    )

    send_failure_email = PythonOperator(
        task_id = "send_failure_email",
        python_callable = send_error_records_email,
        trigger_rule="all_done",
        provide_context=True
    )

    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )

start >> create_dataproc_cluster_external_trigger >> generate_maclist_data_process_task >> maclist_data_process_task >> send_report >> send_failure_email >> end
# start >> maclist_data_process_task >> send_report
# [maclist_data_process_task, send_report] >> send_failure_email >> end