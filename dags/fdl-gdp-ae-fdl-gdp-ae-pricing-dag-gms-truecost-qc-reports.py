#!/usr/bin/env python
# coding: utf-8
### =============================================
###
### Script Name: fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms-truecost-qc-reports
###
### Description: This python file has the DAG for True Cost QC reports.
###
### Version: 1.1
###
### Date: June 08,2025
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
    email_list = ['GER_OPS_DE_SUPPORT@CVSHealth.com']

# Cluster specific vars
cluster_nm_param = f"truecost-pricing-{env}"  
# cluster_nm_param = f"{datetime.now().strftime('%Y%m%d-%H%M%S')}"
# cluster_nm_param = "multi-node-temp"
cluster_name = f"{TENANT}-{cluster_nm_param}-cluster"  # must be unique and cannot have underscore

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"


# work/projConf corresponds to Pre apc
# place python file which contains actual sql code
work0 = "truecost.prc_tru_pricing_qc_load_log_start"
work1 = "truecost.prc_tru_pricing_base_qc_report"
work2 = "truecost.prc_tru_pricing_vcml_qc_report"
work3 = "truecost.prc_tru_pricing_text_qc_report"
work4 = "truecost.prc_tru_pricing_ger_surveillance_qc_reports"
work5 = "truecost.prc_tru_pricing_qc_load_log_end"
projConf = "truecost.projConf_truecost"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:aboorva.sathishkumar@CVSHealth.com"]  # add owner email id here
# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-gms-truecost-qc-reports"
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
         "cluster_nm_param": "pricing-developers"
     }
}

custom_email_operator.recipient_email_list = default_dag_args["email"] # This is mandatory, list of email recepients else dag fails.

prc_tru_pricing_qc_load_log_start  = {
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

prc_tru_pricing_base_qc_report  = {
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

prc_tru_pricing_vcml_qc_report  = {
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

prc_tru_pricing_text_qc_report  = {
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

prc_tru_pricing_ger_surveillance_qc_reports  = {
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

prc_tru_pricing_qc_load_log_end  = {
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

    prc_tru_pricing_qc_load_log_start=DataprocSubmitJobOperator(
        task_id='prc_tru_pricing_qc_load_log_start',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_pricing_qc_load_log_start
    )

    prc_tru_pricing_base_qc_report=DataprocSubmitJobOperator(
        task_id='prc_tru_pricing_base_qc_report',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_pricing_base_qc_report
    )

    prc_tru_pricing_vcml_qc_report = DataprocSubmitJobOperator(
        task_id='prc_tru_pricing_vcml_qc_report',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_pricing_vcml_qc_report
    )

    prc_tru_pricing_text_qc_report = DataprocSubmitJobOperator(
        task_id='prc_tru_pricing_text_qc_report',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_pricing_text_qc_report
    )

    prc_tru_pricing_ger_surveillance_qc_reports = DataprocSubmitJobOperator(
        task_id='prc_tru_pricing_ger_surveillance_qc_reports',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_pricing_ger_surveillance_qc_reports
    )

    prc_tru_pricing_qc_load_log_end = DataprocSubmitJobOperator(
        task_id='prc_tru_pricing_qc_load_log_end',
        impersonation_chain=connect_sa,
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=prc_tru_pricing_qc_load_log_end
    )
    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )

    start  >> create_dataproc_cluster_external_trigger >> prc_tru_pricing_qc_load_log_start >> prc_tru_pricing_base_qc_report >> prc_tru_pricing_vcml_qc_report >> prc_tru_pricing_text_qc_report >> prc_tru_pricing_ger_surveillance_qc_reports >> prc_tru_pricing_qc_load_log_end >> end