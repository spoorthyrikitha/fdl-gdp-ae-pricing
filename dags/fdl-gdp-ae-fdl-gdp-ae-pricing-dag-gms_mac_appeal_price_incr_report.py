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
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery


# Define tenant

# User specific vars
USER = '{{ (dag_run.conf["user_name"] if dag_run else "test-cluster") }}'  # Need to pass user_name in config JSON while triggering dag : Ex: {"user_name": "siddartha-dasharadhi"}
cluster_name = f"{TENANT}-{USER}-cluster"  # must be unique and cannot have underscore
email_list = ['hari.nagisetty@cvshealth.com','vinothkumar.bangarusamy@cvshealth.com']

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
group_name = f"gcpss-{TENANT}-ontpd"
connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gc{LOB}-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
env = "dev"
email_list = ['hari.nagisetty@cvshealth.com','vinothkumar.bangarusamy@cvshealth.com']

if PROJECT_ID == "anbc-ent-test":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-{ENV}-share"
    env = "test"
    group_name = f"gcpss-{TENANT}-ontpq"
    resource_sa = f"gc{LOB}-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    email_list = ['hari.nagisetty@cvshealth.com','vinothkumar.bangarusamy@cvshealth.com']

if PROJECT_ID == "anbc-ent-prod":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-fdl-{ENV}-dag"
    env = "prod"
    group_name = f"gcpss-{TENANT}-ontpp"
    resource_sa = f"gc{LOB}-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    email_list = ['hari.nagisetty@cvshealth.com','vinothkumar.bangarusamy@cvshealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-code-pss-{env}"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}-pss", "owner:hari.nagisetty@cvshealth.com"]  
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-gms_mac_appeal_price_incr_report"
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


def email_task_summary(to_email, cc_email, business_users_list, summary_query, project_id, resource_sa):
    # from pretty_html_table import build_table
    import google.auth
    from google.auth import impersonated_credentials
    from google.cloud import bigquery
    print(f"Authenticating credentials for project {project_id}...")
    credentials, project_id = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    print(f"Credentials obtained for project {project_id}.")
    target_credentials = impersonated_credentials.Credentials(
        source_credentials=credentials,
        target_principal=resource_sa,
        target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
        lifetime=500,
    )
    print(f"Impersonated credentials obtained for service account {resource_sa}.")
    bq_client = bigquery.Client(credentials=target_credentials, project=project_id)
    print("BigQuery client created.")
    bq_query = f"""{summary_query}"""
    print("The BQ Query :", bq_query)
    query_df = bq_client.query(bq_query).to_dataframe()
    print(query_df)
    row_list = query_df.values.tolist()
    col_list = query_df.columns

    htmltop ='<html><head></head><body><h2 style="color:#9CD8FC line-height 1:margin-top:1px; margin-bottom:lpx;"> {} </h2>'.format('Report for MAC APPEAL REPORT')
    html_job_tbl = createHtmlTable(col_list, row_list)
    html = htmltop + html_job_tbl
    final_html = html + '</body></html>'
    return final_html

temp_file_path=None

def email_attachment_task(attachment_query,summary_query, project_id, resource_sa,TENANT_ID,env_id):
    # from pretty_html_table import build_table
    import google.auth
    import pandas as pd
    from io import BytesIO
    #from openpyxl.workbook import Workbook
    import xlsxwriter
    from google.auth import impersonated_credentials
    from google.cloud import bigquery
    from google.cloud import storage
    print(f"Authenticating credentials for project {project_id}...")
    credentials, project_id = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    print(f"Credentials obtained for project {project_id}.")
    target_credentials = impersonated_credentials.Credentials(
        source_credentials=credentials,
        target_principal=resource_sa,
        target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
        lifetime=500,
    )
    storage_client = storage.Client(project=project_id)
    bucket_name = f"{TENANT_ID}-data-pss-{env_id}"
    bucket = storage_client.get_bucket(bucket_name)
    print(f"Impersonated credentials obtained for service account {resource_sa}.")
    bq_client = bigquery.Client(credentials=target_credentials, project=project_id)
    print("BigQuery client created.")
    bq_query = f"""{attachment_query}"""
    summary_query = f"""{summary_query}"""
    print("The BQ Query :", bq_query)
    pd_file='gms_mac_appeal_price.xlsx'
    attachment_df = bq_client.query(bq_query).to_dataframe()
    summary_df=bq_client.query(summary_query).to_dataframe()
    #excel_data = BytesIO()
    with pd.ExcelWriter(pd_file, engine='xlsxwriter') as writer:
        attachment_df.to_excel(writer, sheet_name='price_incr_report', index=False)
        summary_df.to_excel(writer, sheet_name='summary', index=False)
    ##attachment_df.to_excel(pd_file, index=False, engine='xlsxwriter')
    gcs_file_name = 'pricing/gms_mac_appeal_price.xlsx'
    blob = bucket.blob(gcs_file_name)
    blob.upload_from_filename(pd_file, content_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
    #with tempfile.NamedTemporaryFile(delete=False, suffix='.xlsx') as temp_file:
        #with pd.ExcelWriter(temp_file.name, engine='xlsxwriter') as writer:
    #csv_data=attachment_df.to_csv(index=False)
    #csv_bytes=csv_data.encode('utf-8')
        #with open(temp_file.name, 'rb') as f:
            #csv_bytes = f.read()
    #return excel_data.getvalue()
    
final_file_path=None

mac_appeal_report_attachment_query = f" select  a.customer_id, a.clname, a.carrier, a.account, a.grp, a.drug_brnd_nm, a.drug_id, a.ncpdp, cast(a.clm_nbr as string) as clm_nbr, a.ndc11, a.days_supply, a.fill_dt, a.clm_stus_cd, cast(a.gpi_cd as string) as gpi_cd, a.post_mac, a.pre_mac, a.post_qty, a.pre_qty, a.mac_appeal, a.delta, a.reimbursement_incr,a.clm_adj_ind, a.clm_nbr as src_clm  from  anbc-pss-{env}.de_gms_enr_pss_{env}.gms_mac_appeal_pricing_report a order by customer_id ;"
def file_from_gcs_to_local(TENANT_ID,env_id):
    from google.cloud import storage
    import tempfile
    storage_client = storage.Client()
    bucket_name = f"{TENANT_ID}-data-pss-{env_id}"
    bucket = storage_client.get_bucket(bucket_name)
    gcs_file_name = 'pricing/gms_mac_appeal_price.xlsx'
    blob = bucket.blob(gcs_file_name)
    with tempfile.NamedTemporaryFile(delete=False, suffix='.xlsx') as temp_file:
        temp_file_path = temp_file.name
        blob.download_to_filename(temp_file_path)
        print('temp_file_path :',temp_file_path)
    return(temp_file_path)
    #kwargs['ti'].xcom_push(key='temp_file_path', value=temp_file_path)
#mac_appeal_report_attachment_query = f" select  a.customer_id, a.clname, a.carrier, a.account, a.grp, a.drug_brnd_nm, a.drug_id, a.ncpdp, cast(a.clm_nbr as string) as clm_nbr, a.ndc11, a.days_supply, a.fill_dt, a.clm_stus_cd, cast(a.gpi_cd as string) as gpi_cd, a.post_mac, a.pre_mac, a.post_qty, a.pre_qty, a.mac_appeal, a.delta, a.reimbursement_incr,a.clm_adj_ind, a.clm_nbr as src_clm  from  anbc-pss-{env}.de_gms_enr_pss_{env}.gms_mac_appeal_pricing_report a order by customer_id ;"
#email_attachment_task(attachment_query=mac_appeal_report_attachment_query,project_id=PROJECT_ID, resource_sa=resource_sa)


    
default_dag_args = {
    'start_date': days_ago(1),
    'retries': 0,
    'project_id': PROJECT_ID,
    'email': email_list
    # 'email_on_failure': True,
    # 'on_failure_callback': call_onfail_email_default
    # 'project_id': models.Variable.get('gcp-project-id')
}

custom_email_operator.recipient_email_list = default_dag_args["email"] 

# https://cloud.google.com/dataproc/docs/reference/rpc/google.cloud.dataproc.v1#google.cloud.dataproc.v1.ClusterConfig


with models.DAG(
        DAG_ID,
        schedule_interval=None,
        on_success_callback = custom_callable_func,
        on_failure_callback = custom_callable_func,
        default_args=default_dag_args, is_paused_upon_creation=True,
        tags=DAG_TAGS) as dag:


    # qc_config_end_query
    mac_appeal_report_attachment_query = f" select  a.customer_id, a.clname, a.carrier, a.account, a.grp, a.drug_brnd_nm, a.drug_id, a.ncpdp, cast(a.clm_nbr as string) as clm_nbr, a.ndc11, a.days_supply, a.fill_dt, a.clm_stus_cd, cast(a.gpi_cd as string) as gpi_cd, a.post_mac, a.pre_mac, a.post_qty, a.pre_qty, a.mac_appeal, a.delta, a.reimbursement_incr,a.clm_adj_ind, a.clm_nbr as src_clm  from  anbc-pss-{env}.de_gms_enr_pss_{env}.gms_mac_appeal_pricing_report a order by customer_id ;"
    mac_appeal_report_summary_query = f" select customer_id,clname,sum(reimbursement_incr) as reimbursement_incr from  anbc-pss-{env}.de_gms_enr_pss_{env}.gms_mac_appeal_pricing_report where customer_id is not null group by 1,2 order by 1,2; "
    mac_appeal_report_task_email_body = email_task_summary(to_email='', cc_email='', business_users_list='',summary_query=mac_appeal_report_summary_query,project_id=PROJECT_ID, resource_sa=resource_sa)
    ##mac_appeal_report_task_email_attachment = email_attachment_task(attachment_query=mac_appeal_report_attachment_query,project_id=PROJECT_ID, resource_sa=resource_sa)

    email_attachment_task_operator = PythonVirtualenvOperator(
        task_id='email_attachment_task',
        python_callable=email_attachment_task,
        requirements=['xlsxwriter'],  # Specify the required dependencies
        op_kwargs={
        'attachment_query': mac_appeal_report_attachment_query,
        'summary_query': mac_appeal_report_summary_query,
        'project_id': PROJECT_ID,
        'resource_sa': resource_sa,
        'TENANT_ID': TENANT,
        'env_id' : env
    })
    
    #dummy_task = PythonOperator(
    #task_id='dummy_task',
    #python_callable=file_from_gcs_to_local,
    #op_kwargs={
    #    'TENANT_ID': TENANT,
    #    'env_id' : env },
    #provide_context=True
    #)
    
    final_file_path=file_from_gcs_to_local(TENANT,env)
    print('final_file_path :',final_file_path)
    #def receive_temp_file_name(**kwargs):
    #    temp_file_path = kwargs['ti'].xcom_pull(key='temp_file_path')
        
    mac_appeal_report_email_notification_task = EmailOperator(
        task_id='mac_appeal_report_email_notification_task',
        to=email_list,
        subject=env + ' : MAC Appeal Price Increase Report',
        html_content=f"{mac_appeal_report_task_email_body}",
        files=[final_file_path]
    )
        
    #email_task_temp = PythonOperator(
    #task_id='email_task',
    #python_callable=receive_temp_file_name,
    #provide_context=True
#)
    

    
    
email_attachment_task_operator >> mac_appeal_report_email_notification_task
