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
    DataprocSubmitJobOperator
)
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, os.path.abspath(os.path.dirname(__file__))) #sys.path.insert(0, "/home/airflow/gcs/dags/fdm-pss")
from fdl_utils.custom_email_operator import custom_callable_func
from fdl_utils.custom_email_operator import get_query_results
from fdl_utils.custom_email_operator import get_custom_file_egress_message
from fdl_utils import custom_email_operator

# Define tenant

# Cluster specific vars
# cluster_nm_param = f"{datetime.now().strftime('%Y%m%d-%H%M%S')}"
# cluster_nm_param = '{{ (dag_run.conf["cluster_nm_param"] if dag_run else "multi-node-temp") }}'  
# cluster_nm_param = "multi-node-temp"
cluster_name = f"fdl-gdp-ae-sayantan-bhaumik-cluster"  # must be unique and cannot have underscore

# Constant vars
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-ent-dev")
ENV = PROJECT_ID.split("-")[-1]
TENANT = "fdl-gdp-ae"
COMPUTE_PROJECT_ID = f"anbc-{ENV}-{TENANT}"
LOB = "ent"
GCP_ENV = PROJECT_ID.replace("anbc-pss-", "")
REGION = "us-east4"
DAG_REPO = f"fdl-gdp-ae-pricing"
FRAMEWORK_REPO = f"fdm-dataprocessing-framework"


# Tenant specific vars
group_name = f"gcpss-fdl-gdp-ae-onppp"
connect_sa = f"fdl-gdp-ae-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gc{LOB}-fdm-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
env = "dev"
schedule_interval=None
email_list = ['sayantan.bhaumik@cvshealth.com']

if PROJECT_ID == "anbc-ent-test":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-{ENV}-share"
    env = "test"
    group_name = f"gcpss-fdl-gdp-ae-ontpq"
    resource_sa = f"gc{LOB}-fdl-gdp-ae-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"fdl-gdp-ae-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    schedule_interval=None
    email_list = ['sayantan.bhaumik@cvshealth.com']

if PROJECT_ID == "anbc-ent-prod":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-{ENV}-share"
    env = "prod"
    group_name = f"gcpss-fdl-gdp-ae-ontpp"
    resource_sa = f"gc{LOB}-fdl-gdp-ae-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"fdl-gdp-ae-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    schedule_interval=None
    email_list = ['sayantan.bhaumik@cvshealth.com']

# Code bucket Data bucket
CODE_BUCKET = f"fdl-gdp-ae-code-pss-{env}"
DATA_BUCKET = f"fdm-data-pss-{env}"

# DAG specific vars
DAG_TAGS = [f"tenant:fdl-gdp-ae-pss", "owner:sayantan.bhaumik@cvshealth.com"]  # add owner email id here
DAG_ID = f"fdl-gdp-ae-{DAG_REPO}-dag-gms_truecost_new_vcml_egress_rxclaim_export"


default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": True,
    "depends_on_past": False,
    "email_on_retry": True,
#     'params': {
#         "cluster_nm_param": "multi-node-temp"
#     }
}
custom_email_operator.recipient_email_list = default_dag_args["email"]

truecost_new_vcml_egress_rxclaim_export = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
    "args": ["--sysConf=sndbx.fdp_env", "--work=truecost.egress_gms_caremark_truecost_new_vcml_creation_rxclaim_export",
         "--projConf=truecost.projConf_truecost", f"--env={env}", f"--tenant=fdm"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{FRAMEWORK_REPO}/libs.zip",
    f"gs://{CODE_BUCKET}/{FRAMEWORK_REPO}/dataprocessing.zip",
    f"gs://{CODE_BUCKET}/{FRAMEWORK_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

with models.DAG(
        DAG_ID,
        schedule_interval=schedule_interval,
        on_success_callback=custom_callable_func,
        on_failure_callback=custom_callable_func,
        default_args=default_dag_args, is_paused_upon_creation=True,
        access_control={'fdl-gdp-ae-pss': {'can_read', 'can_edit' }},
        tags=DAG_TAGS) as dag:
    start = EmptyOperator(task_id='start')
    end = EmptyOperator(task_id='end')
    
#     create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
#         task_id='create_dataproc_cluster_external_trigger',
#         trigger_dag_id='fdm-gcp-dataproc-cluster-creation-single-node-spark-3-ephemeral-dag',
#         wait_for_completion=True,
#         poke_interval=60,
#         conf= {"cluster_nm_param": cluster_nm_param}
#     )
        
    truecost_new_vcml_egress_rxclaim_export = DataprocSubmitJobOperator(
        task_id='truecost_new_vcml_egress_rxclaim_export',
        impersonation_chain=connect_sa, 
        region=REGION,
        job=truecost_new_vcml_egress_rxclaim_export
    )
    custom_email_operator.custom_subject="GMS Aetna Egress"
    custom_email_operator.custom_success_email_body="Egress Status:"
    custom_email_operator.custom_failure_email_body="Egress Status:"
    egress_gms_caremark_lp_price_recommendation_rxclaim_export_query =f"""SELECT trgt_lnd_tbl FROM `anbc-pss-{env}.fdm_abc_pss_{env}.fdp_ingst_abc`  A where prcs_nm in (egress_gms_caremark_truecost_new_vcml_creation_rxclaim_export') order by ingst_strt_ts desc LIMIT 1;"""
    egress_gms_caremark_lp_price_recommendation_rxclaim_export_query_df = get_query_results(egress_gms_caremark_lp_price_recommendation_rxclaim_export_query,PROJECT_ID, resource_sa)
    custom_email_operator.custom_success_email_body=get_custom_file_egress_message(egress_gms_caremark_lp_price_recommendation_rxclaim_export_query_df)
    
    
    # send_email = BashOperator(
    #     task_id='send_email',
    #     bash_command="echo Sending DAG STATUS email",
    #     on_success_callback=custom_callable_func,
    #     trigger_rule="all_done"
    # )   

start >> egress_gms_caremark_lp_price_recommendation_rxclaim_export >> end