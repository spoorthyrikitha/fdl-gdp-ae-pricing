#!/usr/bin/env python
# coding: utf-8

### =============================================
###
### Script Name: fdl-gdp-ae-fdl-gdp-ae-pricing-dag-prc-clone-overrides
###
### Description: This python file has the DAG for cloning  price overrides
###              for new VCML creation from work table based on clone VCML references
###
### Version: 1.0
###
### Date: Dec 03, 2024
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
work0 = "mac_maintenance.prc_clone_overrides"
projConf = "mac_maintenance.projConf_mac_maintenance"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:hari.nagisetty@CVSHealth.com"]  # add owner email id here
# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-clone-overrides"

default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False, # if TRUE, another email is sent upon dag failure.
    "depends_on_past": False,
    "email_on_retry": True,
    'params': {
         "cluster_nm_param": "pricing-clone-overrides"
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
  AND prcs_nm = 'prc_clone_overrides'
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

def send_clone_overrides_email(**context):
    """Send cloned overrides summary email"""
    logging.info("Generating cloned overrides summary email...")
    
    try:
        client = get_imper_cred()

        # Get DAG run start time for rerun capability
        dag_run = context.get('dag_run')
        dag_start_time = dag_run.start_date if dag_run else datetime.now()
        dag_start_time_str = dag_start_time.strftime('%Y-%m-%d %H:%M:%S')
        logging.info(f"DAG run started at: {dag_start_time_str}")
        
        # Query to get cloned overrides counts loaded in THIS run only (rerun safe)
        # Only get records inserted after DAG started to avoid duplicate emails on rerun
        query = f"""
        SELECT 
            VCML_ID,
            Customer_ID,
            COUNT(*) AS Override_Cnt
        FROM `{my_dict['GER OPT MAC PRICE OVERRIDE WR']}`
        WHERE CAST(Rec_Add_TS AS DATE) = CURRENT_DATE()
        AND Rec_Add_User LIKE 'Clone_Overrides_%'
        AND Rec_Add_TS >= TIMESTAMP('{dag_start_time_str}')
        GROUP BY VCML_ID, Customer_ID
        ORDER BY VCML_ID
        """
        results = client.query(query).result()
        rows = list(results)
        
        if not rows or len(rows) == 0:
            logging.info("No NEW cloned override records in this run ")
            
            email_subject = f"{env.upper()} - Clone Overrides - No Records Cloned - {datetime.today().date()}"
            email_body = f"""
            <html>
            <body style="font-family: Arial, sans-serif; font-size: 14px; color: #333;">
                <h3 style="color: #ff9800; border-bottom: 2px solid #ff9800; padding-bottom: 10px;">
                    Clone Overrides - No Records Cloned
                </h3>
                <p>Hi Team,</p>
                <p>The Clone  Overrides process completed, but <strong>no new records</strong> were cloned today.</p>
                
                <h4>Details:</h4>
                <ul>
                    <li><strong>Environment:</strong> {env.upper()}</li>
                    <li><strong>Date:</strong> {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</li>
                    <li><strong>Records Cloned:</strong> 0</li>
                </ul>
                
            </body>
            </html>
            """
            
            send_inline_email(email_subject, email_body, context)
            return
        
        # Build HTML table rows and collect statistics
        table_rows = ""
        total_count = 0
        vcml_stats = {}
        customer_stats = {}
        
        for row in rows:
            override_cnt = row['Override_Cnt']
            total_count += override_cnt
            vcml_id = row['VCML_ID'] or 'Unknown'
            customer_id = row['Customer_ID'] or 'Unknown'
            
            table_rows += f"""
            <tr>
                <td>{row['Customer_ID'] or ''}</td>
                <td>{row['VCML_ID'] or ''}</td>
                <td style="text-align: right;"><strong>{override_cnt:,}</strong></td>
            </tr>
            """
            
            # Aggregate by VCML_ID
            vcml_stats[vcml_id] = vcml_stats.get(vcml_id, 0) + override_cnt
            # Aggregate by Customer_ID
            customer_stats[customer_id] = customer_stats.get(customer_id, 0) + override_cnt
        
        # Build VCML breakdown
        vcml_breakdown = ""
        for vcml, count in sorted(vcml_stats.items(), key=lambda x: x[1], reverse=True):
            vcml_breakdown += f"<li><strong>{vcml}:</strong> {count:,} record(s)</li>\n"
        
        # Build Customer breakdown
        customer_breakdown = ""
        for customer, count in sorted(customer_stats.items(), key=lambda x: x[1], reverse=True):
            customer_breakdown += f"<li><strong>{customer}:</strong> {count:,} record(s)</li>\n"
        
        email_subject = f"{env.upper()} - Clone  Overrides - Records Cloned Successfully - {datetime.today().date()}"
        email_body = f"""
        <html>
        <head>
            <style>
                body {{ font-family: Arial, sans-serif; font-size: 14px; color: #333; }}
                h3 {{ color: #1976d2; border-bottom: 2px solid #1976d2; padding-bottom: 10px; }}
                table {{ border-collapse: collapse; width: 100%; margin: 10px 0; }}
                th, td {{ border: 1px solid #ddd; padding: 8px; text-align: left; }}
                th {{ background-color: #e3f2fd; font-weight: bold; color: #1976d2; }}
                tr:nth-child(even) {{ background-color: #f5f5f5; }}
            </style>
        </head>
        <body>
            <h3>Clone Overrides - Records Cloned Successfully</h3>
            <p>Hi Team,</p>
            <p>The Clone Overrides process has completed successfully. Below are the cloned override counts:</p>
            
            <h4>Clone Summary</h4>
            <ul>
                <li><strong>Total Records Cloned:</strong> {total_count:,} records</li>
                <li><strong>Unique VCML/Customer Combinations:</strong> {len(rows)}</li>
                <li><strong>Unique VCMLs:</strong> {len(vcml_stats)}</li>
                <li><strong>Unique Customers:</strong> {len(customer_stats)}</li>
                <li><strong>Environment:</strong> {env.upper()}</li>
                <li><strong>Date:</strong> {datetime.today().strftime('%Y-%m-%d %H:%M:%S')}</li>
            </ul>
            
            
            <h4>Detailed Cloned Override Counts</h4>
            <table>
                <thead>
                    <tr>
                        <th>Customer ID</th>
                        <th>VCML ID</th>
                        <th style="text-align: right;">Count</th>
                    </tr>
                </thead>
                <tbody>
                    {table_rows}
                </tbody>
                <tfoot>
                    <tr style="background-color: #e3f2fd; font-weight: bold;">
                        <td colspan="2" style="text-align: right;">TOTAL:</td>
                        <td style="text-align: right;">{total_count:,}</td>
                    </tr>
                </tfoot>
            </table>
            
            <p style="margin-top: 20px; padding: 15px; background-color: #e3f2fd; border-left: 4px solid #1976d2;">
                <strong style="color: #1976d2; font-size: 16px;">✓ Clone processing completed successfully</strong>
            </p>
            
        </body>
        </html>
        """
        
        send_inline_email(email_subject, email_body, context)
        logging.info(f"Clone overrides email sent successfully ({total_count} total records)")
        
    except Exception as e:
        logging.error(f"Error sending clone overrides email: {str(e)}")
        # Don't fail the DAG if email fails

# ============================================================================
# DATAPROC JOB CONFIGURATIONS
# ============================================================================

clone_mac_overrides_job  = {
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

    process_clone_mac_overrides=DataprocSubmitJobOperator(
        task_id='process_clone_mac_overrides',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=clone_mac_overrides_job
    )

    send_clone_email = PythonOperator(
        task_id='send_clone_overrides_email',
        python_callable=send_clone_overrides_email,
        provide_context=True
    )

    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )

    start >> create_dataproc_cluster_external_trigger >> process_clone_mac_overrides >> send_clone_email >> end

