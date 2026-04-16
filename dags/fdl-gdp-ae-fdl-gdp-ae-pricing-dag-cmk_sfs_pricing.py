#!/usr/bin/env python
# coding: utf-8

# In[ ]:


""" Airflow DAG that kicks off CMK SFS pricing process.
This DAG relies on an Airflow variable
https://airflow.apache.org/concepts.html#variables
* project_id - Google Cloud Project ID to use for the Cloud Dataproc Template.
"""


import os
import sys
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.dates import days_ago
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func
import logging
from airflow.utils.email import send_email
from airflow.utils.trigger_rule import TriggerRule
from airflow.exceptions import AirflowSkipException
from datetime import datetime
import pandas as pd
import os
import sys
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery,storage
from datetime import datetime, timedelta

from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator
)


from airflow.sensors.python import PythonSensor

from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from airflow.operators.dummy import DummyOperator

from airflow.decorators import task
from airflow.exceptions import AirflowException

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name needed
CLUSTER_NM_PARAM="sfs-pricing"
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
LOB = "ent" # example: ent
compute_mtdt_identifier= f"{TENANT}-{LOB}" # example: fdl-gdp-ae-ent, mandatory for framework in compute project

# Tenant specific vars
group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com" 
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]

email_list = ['saigowthamreddy.talakanti@CVSHealth.com']

if PROJECT_ID == "anbc-test":
    env = "test"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpq"
    resource_sa = f"gcent-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-test-share"]
    SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-test-share" 
    email_list = ['GMS_Pricing_and_Analytics_Team@CVSHealth.com']

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key=f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"
    email_list = ['GER_OPS_DE_SUPPORT@CVSHealth.com']
    
# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"

work = "mac_maintenance.ger_cmk_sfs_pricing"

# Configurations
projConf = "mac_maintenance.projConf_mac_maintenance"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}-pss", "owner:GER_OPS_DE_SUPPORT@CVSHealth.com"]  # add owner email id here

# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag_cmk_sfs_pricing"
log = logging.getLogger(f"{DAG_ID}")


def send_inline_email(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GER_OPS_DE_BATCH@CVSHealth.com,Mark.Hightower@CVSHealth.com,Elena.Kinney@CVSHealth.com,Sheilla.Sagun@CVSHealth.com,Priscilla.Sanchez@CVSHealth.com,Dawn.Ciullo@CVSHealth.com,Barbara.Townsley@CVSHealth.com,Ali.Diab@CVSHealth.com,Kristin.Brennan@CVSHealth.com,Marijana.MilanovicFurundzic@CVSHealth.com,Anna.Posternak@CVSHealth.com,WuT@cvshealth.com,PetersR1@aetna.com,Sandra.Ryder@CVSHealth.com,Christopher.Larrea@CVSHealth.com'],
            to=['SaiGowthamReddy.Talakanti@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GER_OPS_DE_BATCH@CVSHealth.com,Mark.Hightower@CVSHealth.com,Elena.Kinney@CVSHealth.com,Sheilla.Sagun@CVSHealth.com,Priscilla.Sanchez@CVSHealth.com,Dawn.Ciullo@CVSHealth.com,Barbara.Townsley@CVSHealth.com,Ali.Diab@CVSHealth.com,Kristin.Brennan@CVSHealth.com,Marijana.MilanovicFurundzic@CVSHealth.com,Anna.Posternak@CVSHealth.com,WuT@cvshealth.com,PetersR1@aetna.com,Sandra.Ryder@CVSHealth.com,Christopher.Larrea@CVSHealth.com'],
            to=['SaiGowthamReddy.Talakanti@CVSHealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)

def send_inline_email_team(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,SaiGowthamReddy.Talakanti@CVSHealth.com'],
            to=['SaiGowthamReddy.Talakanti@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,SaiGowthamReddy.Talakanti@CVSHealth.com'],
            to=['SaiGowthamReddy.Talakanti@CVSHealth.com'],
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

def sfs_report(**context):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.get_bucket(bucket_name)
    
    client = get_imper_cred()

    query = f"""Select count(*) as record_count
                from (
                select customer_id,vcml_id,scale_factor_new,transaction_type_cd,process_date from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_vcml_reference_work wrk
where wrk.Rec_Curr_Ind = 'Y'
  AND wrk.Transaction_Type_CD = '3'
  AND wrk.ETL_Processed_TimeStamp IS NULL
  AND wrk.Clone_VCML IS NULL and date(wrk.process_date) = current_date
and vcml_id like '%SX' and vcml_id not in (select distinct vcml_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_drug_sfs_pricing))"""
    try:
        results = execute_query(client, query).result()

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No Missing SFS VCML's found in today's run: {datetime.today().date()}")
            email_subject = f"No Missing SFS VCML's found in today's run: {datetime.today().date()}."
            email_body = f"""
            <p>No SFS Missing VCML's found in current run: {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)
    
        else:
            
            
            try:
                results = client.query(query).result()
                rows = [dict(row) for row in results]
                res_df = pd.DataFrame(rows)

                logging.info(f"Missing SFS VCML's found in today's run: {datetime.today().date()}.")
                email_subject = f"Missing SFS VCML's found in today's run: {datetime.today().date()}."
                email_body = f"""
                <p>Hi All,</p>
                <p>Please find attachment for Missing VCML's found in current run:.</p>
                """
                
                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                gcs_object_path = f'algo_files/SFS_Survelliance_report_{datetime.today().date()}.xlsx'
                local_path = f'/tmp/SFS_Survelliance_report_{datetime.today().date()}.xlsx'

                blob = bucket.blob(gcs_object_path)
                blob.download_to_filename(local_path)

                send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_path])
 
                if os.path.exists(local_path):
                    os.remove(local_path)

            except Exception as e:
                logging.error(f"FAILED TO RUN Survelliance QUERY, ERROR : {str(e)}")
                raise
    
    except Exception as e:
        logging.error(f"Error in checking records: {str(e)}")
        raise 

default_dag_args = {
    'start_date': days_ago(1),
    'retries': 0,
    'project_id': PROJECT_ID,
    "email": email_list,
    "email_on_failure": True #,
    #"on_failure_callback": callable_func
    # 'project_id': models.Variable.get('gcp-project-id')
}

custom_email_operator.recipient_email_list = default_dag_args["email"] 

# https://cloud.google.com/dataproc/docs/reference/rpc/google.cloud.dataproc.v1#google.cloud.dataproc.v1.ClusterConfig


ger_cmk_sfs_pricing = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        # specify gs:// path of your main.py file 
        "properties": {
            "spark.submit.deployMode": "cluster"
        },
        "args" : [f"--sysConf={sysConf}" ,f"--work={work}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
        "python_file_uris": [
        f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
        f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
        f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
        f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}



with models.DAG(
        DAG_ID,
        schedule_interval = '@weekly',
        start_date=datetime(2024,12,15),
        on_success_callback = custom_callable_func,
        on_failure_callback = custom_callable_func,
        default_args=default_dag_args,
        tags=DAG_TAGS) as dag:
    
    start_task = DummyOperator(
        task_id='start_task',
        dag=dag
    )
    
    create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
        task_id='create_dataproc_cluster_external_trigger',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        #impersonation_chain=connect_sa,
        poke_interval=60,
        conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )
       
    ger_cmk_sfs_pricing = DataprocSubmitJobOperator(
        task_id='ger_cmk_sfs_pricing',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=ger_cmk_sfs_pricing
    )
    
    sfs_report = PythonOperator(
        task_id = 'sfs_report',
        python_callable=sfs_report,
        provide_context=True
    )
    
    trigger_dag = TriggerDagRunOperator(
        task_id='trigger_dag',
        trigger_dag_id= f"fdl-gdp-ae-{DAG_REPO}-dag-unified-pricing-imp-model",
        wait_for_completion=True,
        trigger_rule='all_success',
    )
    

    
    end_task = DummyOperator(
        task_id='end_task',
        dag=dag
    )




start_task >> create_dataproc_cluster_external_trigger >> ger_cmk_sfs_pricing >> sfs_report >> trigger_dag >> end_task
