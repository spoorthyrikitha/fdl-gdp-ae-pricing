#!/usr/bin/env python
# coding: utf-8

# In[ ]:


""" Airflow DAG that kicks off GMS Specialty Landing Jobs.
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

from airflow.utils.dates import days_ago
import logging

# from io_cloud.email_operator import callable_func
# from io_cloud import email_operator

from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.dagrun_operator import TriggerDagRunOperator
from airflow.sensors.python import PythonSensor

#from airflow.operators.email_operator import EmailOperator

from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func

from airflow.operators.dummy import DummyOperator

from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.utils.trigger_rule import TriggerRule
from google.cloud import bigquery
import google.auth
from google.auth import impersonated_credentials
from pendulum import timezone

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name needed
 # must be unique and cannot have underscore


# Constant vars
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
GCP_ENV = PROJECT_ID.replace("anbc-", "")
SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-dev-share"
REGION = "us-east4"
DAG_REPO = f"{TENANT}-pricing"
BACKBONE_DAG_REPO = f"fdl-dataprocessing-framework"
env = "dev"
COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
LOB = 'ent'
compute_mtdt_identifier= f"{TENANT}-{LOB}" # example: fdl-gdp-ae-ent, mandatory for framework in compute project


# Tenant specific vars
group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
email_list = ['GMS_Pricing_and_Analytics_Team@CVSHealth.com']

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


CLUSTER_NM_STR="mac-mnt-pre-proc"
current_time = datetime.now().strftime("%Y%m%d")
CLUSTER_NM_PARAM = f'{{{{ (dag_run.conf.get("cluster_nm_param", "{CLUSTER_NM_STR}-{current_time}") if dag_run else "CLUSTER_NM_STR-{current_time}") }}}}'
cluster_name = f"{TENANT}-{CLUSTER_NM_PARAM}-cluster"

projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:GDP_Pricing_Management_Team@CVSHealth.com"]  # add owner email id here

# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-gms-mac-mnt-pre-process"
log = logging.getLogger(f"{DAG_ID}")

ct_tz = timezone("America/Chicago") # added by Abhishek Teli

default_dag_args = {
    'start_date': datetime(2023, 1, 1 ,tzinfo=ct_tz),
    'retries': 0,
    'project_id': PROJECT_ID,
    "email": email_list,
    "email_on_failure": True #,
}

custom_email_operator.recipient_email_list = default_dag_args["email"] 


pre_process_ger_opt_base_mac_lists = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work=mac_maintenance.pre_process_ger_opt_base_mac_lists", f"--projConf=mac_maintenance.projConf_mac_maintenance" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}


pre_process_ger_opt_base_mac_lists_snapshot = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work=mac_maintenance.pre_process_ger_opt_base_mac_lists_snapshot", f"--projConf=mac_maintenance.projConf_mac_maintenance" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}


cmk_price_recommendation_creation = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work=mac_maintenance.gms_cmk_price_recommendation", f"--projConf=mac_maintenance.projConf_mac_maintenance" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}




cmk_price_recommendation_maintenance = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work=mac_maintenance.gms_cmk_price_recommendation_maintenance", f"--projConf=mac_maintenance.projConf_mac_maintenance" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}


irx_price_recommendation_creation = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work=mac_maintenance.gms_irx_price_recommendation", f"--projConf=mac_maintenance.projConf_mac_maintenance" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

irx_price_recommendation_maintenance = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work=mac_maintenance.gms_irx_price_recommendation_maintenance", f"--projConf=mac_maintenance.projConf_mac_maintenance" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

pre_process_tru_cmk_unit_cost_lists = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work=truecost.pre_process_tru_cmk_unit_cost_lists", f"--projConf=truecost.projConf_truecost" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}


pre_process_prc_unit_cost_lists = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work=mac_maintenance.pre_process_prc_unit_cost_lists", f"--projConf=mac_maintenance.projConf_mac_maintenance" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

pre_process_gms_drug_prices = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work=truecost.pre_process_gms_drug_prices", f"--projConf=truecost.projConf_truecost" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

pre_process_medispan_conversion_pcd_prices = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work=truecost.pre_process_medispan_conversion_pcd_prices", f"--projConf=truecost.projConf_truecost" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

# def send_email(subject, body):
#     email_operator = EmailOperator(
#         task_id = 'send_email_notification',
#         to='sayantan.bhaumik@cvshealth.com',
#         subject=subject,
#         html_content=body
#     )
#     email_operator.execute(context={})

# def send_multiple_drug_price_report():
#     sql = f"""select * from {nwa_dict['GMS ENR PRC MULTI DRG PRC']};"""
#     r_sql = bq_client.query(sql).to_dataframe()
#     if len(r_sql.index) != 0:
#         html_body = f"""<p> Following are the drugs for which multiple prices were found on {datetime.today().date()}: </p>
        
#         """
#         html_body+= f"""

# <table border ="1" cellpadding ="5" cellspacing="0" style="border-collapse: collapse; width: 100%;">
#     <tr style="background-color: #ADD8E6;">
#         <th>drug_prod_gid</th>
#         <th>Drug ID</th>
#         <th>GPI CD</th>
#         <th>Brand or Generic indicator</th>
#         <th>Price type</th>
#         <th>Drug ID type</th>
#         <th>Drug Price</th>
#     </tr>
# """
#         for index,row in r_sql.iterrows():
#             html_body+=f"""
# <tr>
#     <td>{row['drug_prod_gid']}</td>
#     <td>{row['drug_id']}</td>
#     <td>{row['gpi_cd']}</td>
#     <td>{row['brnd_gnrc_cd']}</td>
#     <td>{row['CHRG_BASIS_QLFR']}</td>
#     <td>{row['DRUG_ID_TYP_CD']}</td>
#     <td>{row['CHRG_AMT']}</td>
# </tr>
# """
#         html_body+= "</table>"

#         send_email(
#             subject = f" Multiple prices for same drugs were found on {datetime.today().date()}. Running DAG : {DAG_ID} "
#             ,body = html_body
#             # ,context = context
#             )
    
with models.DAG(
        DAG_ID,
        schedule_interval = '0 9 * * *',
        catchup = False,
        on_success_callback = custom_callable_func,
        on_failure_callback = custom_callable_func,
        default_args=default_dag_args,
        tags=DAG_TAGS) as dag:
    
    start_task = DummyOperator(
        task_id='start_task',
        dag=dag
    )
    
    # create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
    #     task_id='create_dataproc_cluster_external_trigger',
    #     trigger_dag_id='de-gms-gcp-dataproc-cluster-creation-multi-node-spark-3-dag',
    #     wait_for_completion=True,
    #     #impersonation_chain=connect_sa,
    #     poke_interval=60,
    #     conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    # )
    create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
        task_id='create_dataproc_cluster_external_trigger',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        #impersonation_chain=connect_sa,
        poke_interval=60,
        conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )  
    pre_process_ger_opt_base_mac_lists = DataprocSubmitJobOperator(
        task_id='pre_process_ger_opt_base_mac_lists',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=pre_process_ger_opt_base_mac_lists
    )
    
    pre_process_ger_opt_base_mac_lists_snapshot = DataprocSubmitJobOperator(
        task_id='pre_process_ger_opt_base_mac_lists_snapshot',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=pre_process_ger_opt_base_mac_lists_snapshot
    )

    pre_process_gms_cmk_price_recommendation = DataprocSubmitJobOperator(
        task_id='pre_process_gms_cmk_price_recommendation',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_price_recommendation_creation
    )

    pre_process_gms_cmk_price_recommendation_maintenance = DataprocSubmitJobOperator(
        task_id='pre_process_gms_cmk_price_recommendation_maintenance',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_price_recommendation_maintenance
    )

    pre_process_gms_irx_price_recommendation = DataprocSubmitJobOperator(
        task_id='pre_process_gms_irx_price_recommendation',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=irx_price_recommendation_creation
    )
    
    pre_process_gms_irx_price_recommendation_maintenance = DataprocSubmitJobOperator(
        task_id='pre_process_gms_irx_price_recommendation_maintenance',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=irx_price_recommendation_maintenance
    )
    
    pre_process_tru_cmk_unit_cost_lists = DataprocSubmitJobOperator(
        task_id='pre_process_tru_cmk_unit_cost_lists',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=pre_process_tru_cmk_unit_cost_lists
    )

    pre_process_prc_unit_cost_lists = DataprocSubmitJobOperator(
        task_id='pre_process_prc_unit_cost_lists',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=pre_process_prc_unit_cost_lists
    )
    
    pre_process_gms_drug_prices = DataprocSubmitJobOperator(
        task_id='pre_process_gms_drug_prices',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=pre_process_gms_drug_prices
    )

    trigger_ucl_mac_mnt_dag = TriggerDagRunOperator(
        task_id = 'trigger_ucl_mac_mnt_dag',
        trigger_dag_id ='fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms-ucl-mac-maintenance',
        wait_for_completion=True,
        poke_interval=60, 
    )

    trigger_truecost_mac_mnt_dag = TriggerDagRunOperator(
        task_id = 'trigger_truecost_mac_mnt_dag',
        trigger_dag_id ='fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms-truecost-mac-maintenance',
        wait_for_completion=True,
        poke_interval=60, 
    )

    trigger_truecost_qc_dag = TriggerDagRunOperator(
        task_id = 'trigger_truecost_qc_dag',
        trigger_dag_id ='fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms-truecost-qc-reports',
        wait_for_completion=False,
        poke_interval=60, 
    )
    
    # send_multiple_drug_price_report = PythonOperator(
    #     task_id='send_multiple_drug_price_report',
    #     dag=dag,
    #     trigger_rule = "none_failed",
    #     python_callable = send_multiple_drug_price_report
    # )

    pre_process_medispan_conversion_pcd_prices = DataprocSubmitJobOperator(
        task_id='pre_process_medispan_conversion_pcd_prices',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id= COMPUTE_PROJECT_ID,
        region=REGION,
        job=pre_process_medispan_conversion_pcd_prices
    )
    
    end_task = DummyOperator(
        task_id='end_task',
        dag=dag
    )


start_task.set_downstream(create_dataproc_cluster_external_trigger)

create_dataproc_cluster_external_trigger.set_downstream([
    pre_process_ger_opt_base_mac_lists,
    pre_process_tru_cmk_unit_cost_lists,
    pre_process_medispan_conversion_pcd_prices
])

pre_process_ger_opt_base_mac_lists.set_downstream(pre_process_ger_opt_base_mac_lists_snapshot)
pre_process_tru_cmk_unit_cost_lists.set_downstream(pre_process_gms_drug_prices)
pre_process_ger_opt_base_mac_lists_snapshot.set_downstream([
    pre_process_gms_cmk_price_recommendation,
    pre_process_gms_irx_price_recommendation,
    pre_process_prc_unit_cost_lists
])

pre_process_gms_cmk_price_recommendation.set_downstream(pre_process_gms_cmk_price_recommendation_maintenance)
pre_process_gms_irx_price_recommendation.set_downstream(pre_process_gms_irx_price_recommendation_maintenance)
pre_process_prc_unit_cost_lists.set_downstream([trigger_truecost_mac_mnt_dag])
trigger_truecost_mac_mnt_dag.set_downstream([trigger_ucl_mac_mnt_dag])
trigger_ucl_mac_mnt_dag.set_downstream([trigger_truecost_qc_dag])

end_task.set_upstream([
    trigger_truecost_qc_dag,
    pre_process_gms_cmk_price_recommendation_maintenance,
    pre_process_gms_irx_price_recommendation_maintenance,
    pre_process_medispan_conversion_pcd_prices
    ])
