#!/usr/bin/env python
# coding: utf-8

# In[ ]:


from datetime import datetime
import os
import sys


from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator
)

from airflow.utils.dates import days_ago
import logging

#from io_cloud.email_operator import callable_func
#from io_cloud import email_operator
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdm-pss/fdm-email-utils")
from fdm_utils import custom_email_operator
from fdm_utils.custom_email_operator import custom_callable_func

from airflow.operators.python_operator import PythonOperator, PythonVirtualenvOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.email_operator import EmailOperator
from airflow.utils.email import send_email
import tempfile

# import pretty_html_table
import sys
import subprocess
import json
import requests
#from googleapi import google
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery
import pandas as pd



# Define tenant

# User specific vars
USER = '{{ (dag_run.conf["user_name"] if dag_run else "test-cluster") }}'  # Need to pass user_name in config JSON while triggering dag : Ex: {"user_name": "siddartha-dasharadhi"}
cluster_name = f"{TENANT}-{USER}-cluster"  # must be unique and cannot have underscore
email_list = ['hari.nagisetty@cvshealth.com','saigowthamreddy.talakanti@cvshealth.com']

# Constant vars
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-ent-dev")
ENV = PROJECT_ID.split("-")[-1]
TENANT = "fdl-gdp-ae"
COMPUTE_PROJECT_ID = f"anbc-{ENV}-{TENANT}"
LOB = "ent"
REGION = "us-east4"
DAG_REPO = f"{TENANT}-pricing"
TOPIC_ID = "io-cloud-dag-status-dev"

# Tenant specific vars
# Service account details
group_name = f"gcpss-{TENANT}-ontpd"
connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gc{LOB}-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
env = "dev"
# Email lists
caremark_email_list = ['saigowthamreddy.talakanti@cvshealth.com','hari.nagisetty@cvshealth.com','GMS_Pricing_and_Analytics_Team@CVSHealth.com']
aetna_email_list = ['saigowthamreddy.talakanti@cvshealth.com','hari.nagisetty@cvshealth.com','GMS_Pricing_and_Analytics_Team@CVSHealth.com']
carelon_email_list = ['saigowthamreddy.talakanti@cvshealth.com','hari.nagisetty@cvshealth.com','GMS_Pricing_and_Analytics_Team@CVSHealth.com']


# Environment-specific configurations
if PROJECT_ID == "anbc-ent-test":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-{ENV}-share"
    env = "test"
    group_name = f"gcpss-{TENANT}-ontpq"
    resource_sa = f"gc{LOB}-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    caremark_email_list = ['saigowthamreddy.talakanti@cvshealth.com', 'hari.nagisetty@cvshealth.com']
    aetna_email_list = ['saigowthamreddy.talakanti@cvshealth.com', 'hari.nagisetty@cvshealth.com']
    carelon_email_list = ['saigowthamreddy.talakanti@cvshealth.com', 'hari.nagisetty@cvshealth.com']


if PROJECT_ID == "anbc-ent-prod":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-fdl-{ENV}-dag"
    env = "prod"
    group_name = f"gcpss-{TENANT}-ontpp"
    resource_sa = f"gc{LOB}-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    caremark_email_list = ['saigowthamreddy.talakanti@cvshealth.com', 'hari.nagisetty@cvshealth.com']
    aetna_email_list = ['saigowthamreddy.talakanti@cvshealth.com', 'hari.nagisetty@cvshealth.com']
    carelon_email_list = ['saigowthamreddy.talakanti@cvshealth.com', 'hari.nagisetty@cvshealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-code-pss-{env}"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}-pss", "owner:hari.nagisetty@cvshealth.com"]  
DAG_ID = f"{TENANT}-{DAG_REPO}-dag_date_gap_report"
log = logging.getLogger(f"{DAG_ID}")


def createHtmlTable(col_list, row_list, colval_bgcolor=[], colname_bgcolor="#9CD8FC"):
    html_tbl = '<table border="2" cellpadding="3"><thead>'
    if len(col_list) > 0:

        for i in range(len(col_list)):
            html_tbl = html_tbl + '<th bgcolor={}><b>'.format(colname_bgcolor) + str(col_list[i]).upper() + ' <b></th>'

    html_tbl = html_tbl + '</thead><tbody>'

    for row_inc in range(len(row_list)):
        html_tbl = html_tbl + '<tr>'
        for col_inc in range(len(row_list[0])):
            if len(colval_bgcolor) > 0:
                bgcolor = colval_bgcolor[col_inc]
            else:
                bgcolor = "#FFFFFF"

            html_tbl = html_tbl + '<td bgcolor={}>'.format(bgcolor) + str(row_list[row_inc][col_inc])

        html_tbl = html_tbl + '</tr>'

    html_tbl = html_tbl + '</tr>'

    return html_tbl


def execute_query_and_email(attachment_query, project_id, resource_sa, email_list, business_name, env):
    """Executes a BigQuery query and sends an email with the result or no data message."""
    import google.auth
    from google.auth import impersonated_credentials
    from google.cloud import bigquery
    from airflow.utils.email import send_email
    print(f"Authenticating credentials for project {project_id}...")
    credentials, project_id = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    print(f"Credentials obtained for project {project_id}.")
    target_credentials = impersonated_credentials.Credentials(
        source_credentials=credentials,
        target_principal=resource_sa,
        target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
        lifetime=500,
    )
    
    bq_client = bigquery.Client(credentials=target_credentials, project=project_id)
    print("BigQuery client created.")
    
    query_df = bq_client.query(attachment_query).to_dataframe()
    print(f"Query result for {business_name}:")
    print(query_df)

    if query_df.empty:
        # Send email indicating no data
        send_email(
            to=email_list,
            subject=f'{env}: {business_name} No Pricing Date Gap Found for Today',
            html_content=f"Hello Team,<br><br> {business_name} No Pricing Date Gap Found for today.<br><br>Regards,<br>Team"
        )
    else:
        # Save the result to an Excel file
        pd_file = f'{business_name}_date_gap_report.xlsx'
        query_df.to_excel(pd_file, index=False, engine='xlsxwriter')
        
        # Upload to GCS
        bucket_name = f"{TENANT}-data-pss-{env}"
        storage_client = storage.Client(project=project_id)
        bucket = storage_client.get_bucket(bucket_name)
        gcs_file_name = f'pricing/{pd_file}'
        blob = bucket.blob(gcs_file_name)
        blob.upload_from_filename(pd_file, content_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')

        # Send email with attachment
        send_email(
            to=email_list,
            subject=f'{env}: {business_name} Date Gap Report',
            html_content=f"Attached is the {business_name} Date Gap Report",
            files=[pd_file]
        )

default_dag_args = {
    'start_date': days_ago(1),
    'retries': 0,
    'project_id': PROJECT_ID,
    'email': email_list
}

with models.DAG(
        DAG_ID,
        schedule_interval=None,
        default_args=default_dag_args, is_paused_upon_creation=True,
        tags=DAG_TAGS) as dag:

    # Queries for different businesses
    Caremark_date_gap_attachment_query = f"""
        SELECT CUSTOMER_ID, BASE_MAC_LIST_ID, MAC_LIST_ID, MAC_GPI_CD, MAC_GPPC_CD,
        MAC_NDC_LBLR_ID, MAC_NDC_PROD_CD, MAC_NDC_PKG_CD, PRE_MAC_EFF_DT,
        PRE_MAC_EXPRN_DT, PRE_MAC_COST_AMT, CURR_MAC_EFF_DT, CURR_MAC_EXPRN_DT,
        CURR_MAC_COST_AMT, DATE_DIFFERENCE
        FROM anbc-pss-{env}.de_gms_enr_pss_{env}.GER_OPT_DATE_GAP_REPORT
        WHERE BUSINESS = 'Caremark';
    """
    
    Aetna_date_gap_attachment_query = f"""
        SELECT CUSTOMER_ID, BASE_MAC_LIST_ID, MAC_LIST_ID, MAC_GPI_CD, MAC_GPPC_CD,
        MAC_NDC_LBLR_ID, MAC_NDC_PROD_CD, MAC_NDC_PKG_CD, PRE_MAC_EFF_DT,
        PRE_MAC_EXPRN_DT, PRE_MAC_COST_AMT, CURR_MAC_EFF_DT, CURR_MAC_EXPRN_DT,
        CURR_MAC_COST_AMT, DATE_DIFFERENCE
        FROM anbc-pss-{env}.de_gms_enr_pss_{env}.GER_OPT_DATE_GAP_REPORT
        WHERE BUSINESS = 'Aetna';
    """
    
    Carelon_date_gap_attachment_query = f"""
        SELECT CUSTOMER_ID, BASE_MAC_LIST_ID, MAC_LIST_ID, MAC_GPI_CD, MAC_GPPC_CD,
        MAC_NDC_LBLR_ID, MAC_NDC_PROD_CD, MAC_NDC_PKG_CD, PRE_MAC_EFF_DT,
        PRE_MAC_EXPRN_DT, PRE_MAC_COST_AMT, CURR_MAC_EFF_DT, CURR_MAC_EXPRN_DT,
        CURR_MAC_COST_AMT, DATE_DIFFERENCE
        FROM anbc-pss-{env}.de_gms_enr_pss_{env}.GER_OPT_DATE_GAP_REPORT
        WHERE BUSINESS = 'Carelon';
    """

    # Tasks for each business unit
    execute_caremark_report = PythonVirtualenvOperator(
        task_id='execute_caremark_report',
        python_callable=execute_query_and_email,
        requirements=['pandas', 'google-cloud-bigquery', 'google-cloud-storage', 'xlsxwriter'],
        op_kwargs={
            'attachment_query': Caremark_date_gap_attachment_query,
            'project_id': PROJECT_ID,
            'resource_sa': resource_sa,
            'email_list': caremark_email_list,
            'business_name': 'Caremark',
            'env' : env
        }
    )

    execute_aetna_report = PythonVirtualenvOperator(
        task_id='execute_aetna_report',
        python_callable=execute_query_and_email,
        requirements=['pandas', 'google-cloud-bigquery', 'google-cloud-storage', 'xlsxwriter'],
        op_kwargs={
            'attachment_query': Aetna_date_gap_attachment_query,
            'project_id': PROJECT_ID,
            'resource_sa': resource_sa,
            'email_list': aetna_email_list,
            'business_name': 'Aetna',
            'env' : env
        }
    )

    execute_carelon_report = PythonVirtualenvOperator(
        task_id='execute_carelon_report',
        python_callable=execute_query_and_email,
        requirements=['pandas', 'google-cloud-bigquery', 'google-cloud-storage', 'xlsxwriter'],
        op_kwargs={
            'attachment_query': Carelon_date_gap_attachment_query,
            'project_id': PROJECT_ID,
            'resource_sa': resource_sa,
            'email_list': carelon_email_list,
            'business_name': 'Carelon',
            'env' : env
        }
    )

    execute_caremark_report >> execute_aetna_report >> execute_carelon_report
