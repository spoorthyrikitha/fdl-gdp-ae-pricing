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
work0 = "price_overrides.prc_all_overrides_generate_process_id"
work1 = "price_overrides.prc_all_overrides_rejects"
work2 = "price_overrides.prc_all_overrides"
work3 = "price_overrides.prc_all_overrides_update_process_id"

projConf = "price_overrides.projConf_price_overrides"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:auto-generated@CVSHealth.com"]  # add owner email id here
# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-all-overrides"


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
  AND prcs_nm like 'prc_all_overrides%'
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

def send_reject_records_email(**context):
    """Send reject records email with detailed information"""
    logging.info("Generating reject records email...")
    
    try:
        client = get_imper_cred()
        
        # Query to get reject records using metadata-driven table names
        query = f"""
        SELECT 
            t.CUSTOMER_ID,
            t.VCML_ID,
            t.MAC_GPI_CD,
            t.MAC_GPPC_CD,
            t.Drug_ID,
            t.Rej_Res
            from 
        `{my_dict['PRC STG ALL OVD REJ RO']}` t
        -- where source='NON-ANTHEM'
        ORDER BY t.CUSTOMER_ID
        """
        
        results = client.query(query).result()
        rows = list(results)
        
        if not rows or len(rows) == 0:
            logging.info("No reject records found - skipping email")
            return
        
        # Build HTML table rows and collect unique rejection reasons
        table_rows = ""
        rejection_reasons = {}
        for row in rows:
            table_rows += f"""
            <tr>
                <td>{row['CUSTOMER_ID'] or ''}</td>
                <td>{row['VCML_ID'] or ''}</td>
                <td>{row['MAC_GPI_CD'] or ''}</td>
                <td>{row['MAC_GPPC_CD'] or ''}</td>
                <td>{row['Drug_ID'] or ''}</td>
                <td>{row['Rej_Res'] or ''}</td>
            </tr>
            """
            # Count rejection reasons
            reason = row['Rej_Res'] or 'Unknown'
            rejection_reasons[reason] = rejection_reasons.get(reason, 0) + 1
        
        # Build rejection reasons summary
        rejection_summary = ""
        for reason, count in sorted(rejection_reasons.items(), key=lambda x: x[1], reverse=True):
            rejection_summary += f"<li><strong>{reason}:</strong> {count} record(s)</li>\n"
        
        email_subject = f"{env.upper()} - Generic Price Override - Rejected Records - {datetime.today().date()}"
        email_body = f"""
        <html>
        <head>
            <style>
                body {{ font-family: Arial, sans-serif; font-size: 14px; color: #333; }}
                h3 {{ color: #d32f2f; border-bottom: 2px solid #d32f2f; padding-bottom: 10px; }}
                table {{ border-collapse: collapse; width: 100%; margin: 10px 0; }}
                th, td {{ border: 1px solid #ddd; padding: 8px; text-align: left; }}
                th {{ background-color: #ffebee; font-weight: bold; color: #d32f2f; }}
                tr:nth-child(even) {{ background-color: #f5f5f5; }}
            </style>
        </head>
        <body>
            <h3>Generic Price Override - Rejected Records</h3>
            <p>Dear Team,</p>
            <p>The following records were <strong style="color: #d32f2f;">REJECTED</strong> during the Generic Price Override processing:</p>
            
            <h4>Rejected Records Summary</h4>
            <ul>
                <li><strong>Total Rejected:</strong> {len(rows)} records</li>
                <li><strong>Environment:</strong> {env.upper()}</li>
                <li><strong>Date:</strong> {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</li>
            </ul>
            
            <h4>Rejected Records Details</h4>
            <table>
                <thead>
                    <tr>
                        <th>Customer ID</th>
                        <th>VCML ID</th>
                        <th>MAC GPI CD</th>
                        <th>MAC GPPC CD</th>
                        <th>Drug ID</th>
                        <th>Rejection Reason</th>
                    </tr>
                </thead>
                <tbody>
                    {table_rows}
                </tbody>
            </table>
            
            <h4>Rejection Reasons Breakdown</h4>
            <ul>
                {rejection_summary}
            </ul>
            
            <p style="margin-top: 20px; padding: 15px; background-color: #ffebee; border-left: 4px solid #d32f2f;">
                <strong style="color: #d32f2f;">⚠️ Important:</strong> These records were NOT loaded into the system and require correction.
            </p>
            
            <p style="margin-top: 20px; padding-top: 10px; border-top: 1px solid #ccc; font-size: 12px; color: #666;">
                This is an automated notification from the Generic Price Override Pipeline.<br>
                For assistance, please contact the GMS Pricing Data Engineering team.
            </p>
        </body>
        </html>
        """
        
        send_inline_email(email_subject, email_body, context)
        logging.info(f"Reject records email sent successfully ({len(rows)} records)")
        
    except Exception as e:
        logging.error(f"Error sending reject records email: {str(e)}")
        # Don't fail the DAG if email fails

def send_vcml_counts_email(**context):
    """Send VCML counts loaded email"""
    logging.info("Generating VCML counts loaded email...")
    
    try:
        client = get_imper_cred()
        
        # Query to get VCML counts loaded today using metadata-driven table name
        query = f"""
        SELECT 
            VCML_ID,
            Comments,
            COUNT(*) AS VCML_Cnt
        FROM `{my_dict['PRC ENR ALL PRC OVD WR']}`
        WHERE CAST(Rec_Add_TS AS DATE) = CURRENT_DATE()
        AND Comments NOT LIKE 'Specialty Freeze%'
        AND VCML_ID IN (SELECT DISTINCT VCML_ID FROM `{my_dict['PRC STG V ALL OVD PRC LND RO']}`)
        GROUP BY VCML_ID, Comments
        ORDER BY VCML_ID
        """
        
        results = client.query(query).result()
        rows = list(results)
        
        if not rows or len(rows) == 0:
            logging.info("No VCML records loaded today - sending notification")
            
            email_subject = f"{env.upper()} - Generic Price Override - No Records Loaded - {datetime.today().date()}"
            email_body = f"""
            <html>
            <body style="font-family: Arial, sans-serif; font-size: 14px; color: #333;">
                <h3 style="color: #ff9800; border-bottom: 2px solid #ff9800; padding-bottom: 10px;">
                    Generic Price Override - No Records Loaded
                </h3>
                <p>Dear Team,</p>
                <p>The Generic Price Override process completed, but <strong>no new records</strong> were loaded today.</p>
                
                <h4>Details:</h4>
                <ul>
                    <li><strong>Environment:</strong> {env.upper()}</li>
                    <li><strong>Date:</strong> {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</li>
                    <li><strong>Records Loaded:</strong> 0</li>
                </ul>
                
                <p style="margin-top: 20px; padding-top: 10px; border-top: 1px solid #ccc; font-size: 12px; color: #666;">
                    This is an automated notification from the Generic Price Override Pipeline.<br>
                    For assistance, please contact the GMS Pricing Data Engineering team.
                </p>
            </body>
            </html>
            """
            
            send_inline_email(email_subject, email_body, context)
            return
        
        # Build HTML table rows and collect statistics
        table_rows = ""
        total_count = 0
        vcml_stats = {}
        comment_stats = {}
        
        for row in rows:
            vcml_cnt = row['VCML_Cnt']
            total_count += vcml_cnt
            vcml_id = row['VCML_ID'] or 'Unknown'
            comment = row['Comments'] or 'No Comment'
            
            table_rows += f"""
            <tr>
                <td>{row['VCML_ID'] or ''}</td>
                <td>{row['Comments'] or ''}</td>
                <td style="text-align: right;"><strong>{vcml_cnt:,}</strong></td>
            </tr>
            """
            
            # Aggregate by VCML_ID
            vcml_stats[vcml_id] = vcml_stats.get(vcml_id, 0) + vcml_cnt
            # Aggregate by Comment
            comment_stats[comment] = comment_stats.get(comment, 0) + vcml_cnt
        
        # Build VCML breakdown
        vcml_breakdown = ""
        for vcml, count in sorted(vcml_stats.items(), key=lambda x: x[1], reverse=True):
            vcml_breakdown += f"<li><strong>{vcml}:</strong> {count:,} record(s)</li>\n"
        
        # Build Comment breakdown
        comment_breakdown = ""
        for comment, count in sorted(comment_stats.items(), key=lambda x: x[1], reverse=True):
            comment_breakdown += f"<li><strong>{comment}:</strong> {count:,} record(s)</li>\n"
        
        email_subject = f"{env.upper()} - Generic Price Override - VCML Counts Loaded - {datetime.today().date()}"
        email_body = f"""
        <html>
        <head>
            <style>
                body {{ font-family: Arial, sans-serif; font-size: 14px; color: #333; }}
                h3 {{ color: #28a745; border-bottom: 2px solid #28a745; padding-bottom: 10px; }}
                table {{ border-collapse: collapse; width: 100%; margin: 10px 0; }}
                th, td {{ border: 1px solid #ddd; padding: 8px; text-align: left; }}
                th {{ background-color: #e8f5e9; font-weight: bold; color: #28a745; }}
                tr:nth-child(even) {{ background-color: #f5f5f5; }}
            </style>
        </head>
        <body>
            <h3>Generic Price Override - VCML Counts Loaded Successfully</h3>
            <p>Dear Team,</p>
            <p>The Generic Price Override process has completed successfully. Below are the VCML counts loaded today:</p>
            
            <h4>Load Summary</h4>
            <ul>
                <li><strong>Total Records Loaded:</strong> {total_count:,} records</li>
                <li><strong>Unique VCML/Comment Combinations:</strong> {len(rows)}</li>
                <li><strong>Unique VCMLs:</strong> {len(vcml_stats)}</li>
                <li><strong>Environment:</strong> {env.upper()}</li>
                <li><strong>Date:</strong> {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</li>
            </ul>
            
            <h4>Records by VCML ID</h4>
            <ul>
                {vcml_breakdown}
            </ul>
            
            <h4>Records by Comment Type</h4>
            <ul>
                {comment_breakdown}
            </ul>
            
            <h4>Detailed VCML Counts by Comment</h4>
            <table>
                <thead>
                    <tr>
                        <th>VCML ID</th>
                        <th>Comments</th>
                        <th style="text-align: right;">Count</th>
                    </tr>
                </thead>
                <tbody>
                    {table_rows}
                </tbody>
                <tfoot>
                    <tr style="background-color: #e8f5e9; font-weight: bold;">
                        <td colspan="2" style="text-align: right;">TOTAL:</td>
                        <td style="text-align: right;">{total_count:,}</td>
                    </tr>
                </tfoot>
            </table>
            
            <p style="margin-top: 20px; padding: 15px; background-color: #e8f5e9; border-left: 4px solid #28a745;">
                <strong style="color: #28a745; font-size: 16px;">✓ Processing completed successfully</strong>
            </p>
            
            <p style="margin-top: 20px; padding-top: 10px; border-top: 1px solid #ccc; font-size: 12px; color: #666;">
                This is an automated notification from the Generic Price Override Pipeline.<br>
                For assistance, please contact the GMS Pricing Data Engineering team.
            </p>
        </body>
        </html>
        """
        
        send_inline_email(email_subject, email_body, context)
        logging.info(f"VCML counts email sent successfully ({total_count} total records)")
        
    except Exception as e:
        logging.error(f"Error sending VCML counts email: {str(e)}")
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


prc_all_overrides_rejects_job  = {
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

prc_all_overrides_job  = {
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


    prc_all_overrides_rejects=DataprocSubmitJobOperator(
        task_id='prc_all_overrides_rejects',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_all_overrides_rejects_job
    )

    prc_all_overrides=DataprocSubmitJobOperator(
        task_id='prc_all_overrides',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_all_overrides_job
    )

    send_reject_email = PythonOperator(
        task_id='send_reject_records_email',
        python_callable=send_reject_records_email,
        provide_context=True
    )

    send_vcml_email = PythonOperator(
        task_id='send_vcml_counts_email',
        python_callable=send_vcml_counts_email,
        provide_context=True
    )

    prc_all_process_gid_update=DataprocSubmitJobOperator(
        task_id='prc_all_process_gid_update',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_all_process_gid_update_job
    )
    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )

    start >> create_dataproc_cluster_external_trigger >> prc_all_process_gid_insert >>prc_all_overrides_rejects >> prc_all_overrides >> [send_reject_email, send_vcml_email] >> prc_all_process_gid_update >> end