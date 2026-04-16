#!/usr/bin/env python
# coding: utf-8
### =============================================
###
### Script Name: fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms-tru-lp-cust-algo
###
### Description: This python file has the fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms-tru-lp-cust-algo DAG for Truecost LP Algo run
###
### Version: 1.1
###
### Date: June 3,2025
###
### Author: Aboorva Sathish Kumar
###
### ==============================================
#!/usr/bin/env python
# coding: utf-8

# In[ ]:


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

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name is needed

#User specific vars
# USER = '{{ (dag_run.conf["user_name"] if dag_run else "test-cluster") }}'  # Need to pass user_name in config JSON while triggering dag : Ex: {"user_name": "siddartha-dasharadhi"}
# cluster_name = f"{TENANT}-{USER}-cluster"  # must be unique and cannot have underscore
# email_list = ['aboorva.sathishkumar@cvshealth.com']


# Cluster specific vars
CLUSTER_NM_PARAM = "pricing-developers"  
# cluster_nm_param = f"{datetime.now().strftime('%Y%m%d-%H%M%S')}"
# cluster_nm_param = "multi-node-temp"
cluster_name = f"{TENANT}-{CLUSTER_NM_PARAM}-cluster"  # must be unique and cannot have underscore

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
email_list = ['aboorva.sathishkumar@CVSHealth.com']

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
    email_list = ['aboorva.sathishkumar@CVSHealth.com']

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
    email_list = ['aboorva.sathishkumar@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"


# work/projConf corresponds to Pre apc
# place python file which contains actual sql code  
work0 = "truecost.prc_tru_lp_cust_process_id"
work1 = "truecost.prc_tru_lp_cust_approved"
work2= "truecost.prc_tru_lp_cust_qc"
work3= "truecost.prc_tru_lp_cust_pricing"
work4= "truecost.prc_tru_lp_cust_audit_report"
projConf = "truecost.projConf_truecost"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:aboorva.sathishkumar@CVSHealth.com"]  # add owner email id here
# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-gms-tru-lp-cust-algo-old"
# DAG_ID for airflow testing (make the file name match this DAG ID):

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
    project_id = COMPUTE_PROJECT_ID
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
    bq_client = bigquery.Client(credentials=target_credentials, project=COMPUTE_PROJECT_ID)
    print("BigQuery client created.")
    bq_query = f"""{summary_query}"""
    print("The BQ Query :", bq_query)
    query_df = bq_client.query(bq_query).to_dataframe()
    print(query_df)
    row_list = query_df.values.tolist()
    col_list = query_df.columns

    htmltop ='<html><head></head><body><h2 style="color:#9CD8FC line-height 1:margin-top:1px; margin-bottom:lpx;"> {} </h2>'.format('True Cost LP Audit report')
    html_job_tbl = createHtmlTable(col_list, row_list)
    html = htmltop + html_job_tbl
    final_html = html + '</body></html>'
    return final_html

def send_inline_email(subject, body, context):
    email_operator = EmailOperator(
    task_id = 'send_email_notification',
    to=['aboorva.sathishkumar@CVSHealth.com'],
    subject=subject,
    html_content=body)

    email_operator.execute(context=context)



def send_failure_report_after_qc_config_email(**context):
    failure_report_after_qc_config_query = f"""
        SELECT
        DISTINCT process_gid,
        run_id,
        client_name, Failed_Reason
        FROM
        `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_tru_lp_cust_ucl_cmk_price_recommendation_qc_failed_hist`
        WHERE
        process_gid = (
        SELECT
            process_id
        FROM
            `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_tru_lp_cust_process_id`
        ORDER BY
            process_id DESC
        LIMIT 1 )
    """
    body = email_task_summary(
        to_email='',
        cc_email='',
        business_users_list='',
        summary_query=failure_report_after_qc_config_query,
        project_id=PROJECT_ID,
        resource_sa=resource_sa
    )
    EmailOperator(
        task_id='failure_report_after_qc_config_email',
        to=email_list,
        subject=env + ' : TRUECOST LP CUST Process : LIST OF FAILED QC CLIENTS',
        html_content=body
    ).execute(context=context)



def send_audit_report_after_final_config_email(**context):
    audit_report_after_final_config_query = f"""
        select client_name,
        run_id,
        Total_Records_Received,
        Total_Non_Termed_Records,
        Total_Termed_Records,
        Total_Excluded,
        Total_Records_Sent_To_RxClaim,
        Floors_Used,
        Overrides_Used,
        QC_STATUS,Processed_Status,Load_Success,
        go_live_dt
        FROM
        `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_tru_lp_cust_audit_log`
        WHERE
        process_gid = (
        SELECT
            process_id
        FROM
            `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_tru_lp_cust_process_id`
        ORDER BY
            process_id DESC
        LIMIT
            1 )
        AND load_success='SUCCESS'
    """
    body = email_task_summary(
        to_email='',
        cc_email='',
        business_users_list='',
        summary_query=audit_report_after_final_config_query,
        project_id=PROJECT_ID,
        resource_sa=resource_sa
    )
    EmailOperator(
        task_id='audit_report_after_final_config_email',
        to=email_list,
        subject=env + ' : TRUECOST LP CUST Process : Client Level Audit Report',
        html_content=body
    ).execute(context=context)


def send_audit_failure_report_after_final_config_email(**context):
    audit_failure_report_after_final_config_query = f"""
        SELECT
        client_name,
        Total_Records_Received,
        Total_Records_Sent_To_RxClaim,
        Total_Termed_Records,
        Floors_Used,
        Overrides_Used,
        Total_Excluded,
        go_live_dt
        FROM
        `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_tru_lp_cust_audit_log`
        WHERE
        process_gid = (
        SELECT
            process_id
        FROM
            `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_tru_lp_cust_process_id`
        ORDER BY
            process_id DESC
        LIMIT
            1 )
        AND load_success='FAILED'
    """
    body = email_task_summary(
        to_email='',
        cc_email='',
        business_users_list='',
        summary_query=audit_failure_report_after_final_config_query,
        project_id=PROJECT_ID,
        resource_sa=resource_sa
    )
    EmailOperator(
        task_id='audit_failure_report_after_final_config_email',
        to=email_list,
        subject=env + ' : TRUECOST LP CUST Process : Client Level Audit Failure Report',
        html_content=body
    ).execute(context=context)

default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False, # if TRUE, another email is sent upon dag failure.
    "depends_on_past": False,
    "email_on_retry": True,
    'params': {
         "cluster_nm_param": "pricing-developers"
     }
}

custom_email_operator.recipient_email_list = default_dag_args["email"] # This is mandatory, list of email recepients else dag fails.

prc_tru_lp_cust_process_id  = {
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

prc_tru_lp_cust_approved  = {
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

prc_tru_lp_cust_qc  = {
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

prc_tru_lp_cust_pricing  = {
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

prc_tru_lp_cust_audit_report  = {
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
        conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )

    prc_tru_lp_cust_process_id=DataprocSubmitJobOperator(
        task_id='prc_tru_lp_cust_process_id',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_lp_cust_process_id
    )

    prc_tru_lp_cust_approved = DataprocSubmitJobOperator(
        task_id='prc_tru_lp_cust_approved',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_lp_cust_approved
    )

    prc_tru_lp_cust_qc = DataprocSubmitJobOperator(
        task_id='prc_tru_lp_cust_qc',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_lp_cust_qc
    )

    prc_tru_lp_cust_pricing = DataprocSubmitJobOperator(
        task_id='prc_tru_lp_cust_pricing',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_lp_cust_pricing
    )

    prc_tru_lp_cust_audit_report = DataprocSubmitJobOperator(
        task_id='prc_tru_lp_cust_audit_report',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_lp_cust_audit_report
    )

    failure_report_after_qc_config_email = PythonOperator(
        task_id='failure_report_after_qc_config_email',
        python_callable=send_failure_report_after_qc_config_email,
    )

    audit_report_after_final_config_email = PythonOperator(
        task_id='audit_report_after_final_config_email',
        python_callable=send_audit_report_after_final_config_email,
    )

    audit_failure_report_after_final_config_email = PythonOperator(
        task_id='audit_failure_report_after_final_config_email',
        python_callable=send_audit_failure_report_after_final_config_email,
    )

    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )

    start  >> create_dataproc_cluster_external_trigger >>prc_tru_lp_cust_process_id >> prc_tru_lp_cust_approved >> prc_tru_lp_cust_qc >> failure_report_after_qc_config_email >> prc_tru_lp_cust_pricing >> prc_tru_lp_cust_audit_report >> audit_report_after_final_config_email >> audit_failure_report_after_final_config_email >> end