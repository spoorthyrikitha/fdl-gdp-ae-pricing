#!/usr/bin/env python
# coding: utf-8
### =============================================
###
### Script Name: fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms_truecost_type_3_mactru_new_vcml_creation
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
from airflow.operators.python import ShortCircuitOperator

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name is needed

#User specific vars
# USER = '{{ (dag_run.conf["user_name"] if dag_run else "test-cluster") }}'  # Need to pass user_name in config JSON while triggering dag : Ex: {"user_name": "siddartha-dasharadhi"}
# cluster_name = f"{TENANT}-{USER}-cluster"  # must be unique and cannot have underscore
# email_list = ['rahul.rajaram2@cvshealth.com']


# Cluster specific vars
cluster_nm_param = "pricing-developers"  
# cluster_nm_param = f"{datetime.now().strftime('%Y%m%d-%H%M%S')}"
# cluster_nm_param = "multi-node-temp"
cluster_name = f"{TENANT}-{cluster_nm_param}-cluster"  # must be unique and cannot have underscore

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
email_list = ['rahul.rajaram2@CVSHealth.com']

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
    email_list = ['rahul.rajaram2@CVSHealth.com']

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
    email_list = ['rahul.rajaram2@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"


# work/projConf corresponds to Pre apc
# place python file which contains actual sql code
# work0 = "truecost.truecost_type_1_mactru_price_insertion"
# work1 = "truecost.truecost_type_1_mactru_qc"
# work2 = "truecost.truecost_type_1_mactru_update_history"
# work3 = "truecost.truecost_type_1_mactru_update_prior_records_vcml_ref_table"
# work4 = "truecost.truecost_type_1_mactru_vcml_ref_insertion"
# work5 = "truecost.truecost_type_1_mactru_vcml_ref_work_updation"
# projConf = "truecost.projConf_truecost"
# sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:rahul.rajaram2@CVSHealth.com"]  # add owner email id here
# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-gms_cmk_truecost_pricing_generation"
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
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery
import logging
credentials, project_id = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
target_credentials = impersonated_credentials.Credentials(
        source_credentials=credentials,
        target_principal=resource_sa,
        target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
        lifetime=500,
    )
logging.info(f"Impersonated credentials obtained for service account {resource_sa}.")
bq_client = bigquery.Client(credentials=target_credentials, project=project_id)


def send_email(subject, body):
    email_operator = EmailOperator(
        task_id = 'send_email_notification',
        to='rahul.rajaram2@cvshealth.com',
        subject=subject,
        html_content=body
    )
    email_operator.execute(context={})


def check_work_table_trigger_dag(resource_sa, DAG_ID,transaction_type_cd, transaction_type):
    sql2 = f"SELECT * from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_vcml_reference_work WHERE extract(DATE from Process_Date) = Current_Date AND Rec_Curr_Ind = 'Y'AND Transaction_Type_CD = '{transaction_type_cd}' AND ETL_Processed_TimeStamp IS NULL AND Clone_VCML IS NULL AND vcml_id like 'TRU%';"
    r_sql2=bq_client.query(sql2).result()
    if r_sql2.total_rows > 0:
        send_email(
            subject = f"Daily Caremark Truecost Type {transaction_type_cd} - {transaction_type} process started. Running DAG : {DAG_ID}"
            ,body = f"Daily Caremark Truecost Type {transaction_type_cd} - {transaction_type} process started"
            # ,context = context
        )
        # return f"trigger_{transaction_type}_dag"
        return True
    else:
        send_email(
            subject = f"Daily Caremark Truecost Type {transaction_type_cd} - No {transaction_type} to be processed on {datetime.today().date()}. Running DAG : {DAG_ID}"
            ,body = f"Daily Caremark Truecost Type {transaction_type_cd} - No {transaction_type} to be processed on {datetime.today().date()}"
            # ,context = context
        )
        # raise AirflowSkipException(f"No {transaction_type} to be processed today")
        # return f"skip_{transaction_type}_dag"
        return False

def send_pricing_reports():
    sql = f"""select 
process_name,
sum(records_generated_count) as records_generated_count,
from 
anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_audit_log_hist
where process_date = current_date("America/Chicago")
group by process_name
;"""
    r_sql = bq_client.query(sql).to_dataframe()
    if len(r_sql.index) == 0:
        html_body = f"No pricing files were created for Caremark TrueCost on {datetime.today().date()}"
    else:
        html_body = f"""<p> Following are the details pertaining to the pricing files created for Caremark TrueCost on {datetime.today().date()}: </p>
        
        """
        html_body+= f"""

<table border ="1" cellpadding ="5" cellspacing="0" style="border-collapse: collapse; width: 100%;">
    <tr style="background-color: #ADD8E6;">
        <th>Process name</th>
        <th>Number of pricing records generated</th>
    </tr>
"""
        for index,row in r_sql.iterrows():
            html_body+=f"""
<tr>
    <td>{row['process_name']}</td>
    <td>{row['records_generated_count']}</td>
</tr>
"""
        html_body+= "</table>"

        sql2 = f"""select 
customer_id
,client_name
,vcml_id 
,Old_Base_MAC
,New_Base_MAC
,process_name
,last_updated_on
,rx_claim_sent_count
,brand_override_used_count
,generic_override_used_count
,brand_floor_used_count
,generic_floor_used_count
from
anbc-{env}.de_gms_enr_pss_{env}.prc_cmk_audit_log_hist
where process_date = current_date("America/Chicago")
;
"""
        r_sql2=bq_client.query(sql2).to_dataframe()

        html_body+= f"""

<p> Following is a detailed view of the same : </p>

<table border ="1" cellpadding ="5" cellspacing="0" style="border-collapse: collapse; width: 100%;">
    <tr style="background-color: #ADD8E6;">
        <th>Customer ID</th>
        <th>Client Name</th>
        <th>VCML ID</th>
        <th>Old_Base_MAC</th>
        <th>New_Base_MAC</th>
        <th>Update Reason</th>
        <th>Last Updated on</th>
        <th>Number of records sent to Rx claim</th>
        <th>Number of records using Brand overrides</th>
        <th>Number of records using Generic overrides</th>
        <th>Number of records using Brand floor</th>
        <th>Number of records using Generic floor</th>
    </tr>
"""
        for index,row in r_sql2.iterrows():
            html_body+=f"""
<tr>
    <td>{row['customer_id']}</td>
    <td>{row['client_name']}</td>
    <td>{row['vcml_id']}</td>
    <td>{row['Old_Base_MAC']}</td>
    <td>{row['New_Base_MAC']}</td>
    <td>{row['process_name']}</td>
    <td>{row['last_updated_on']}</td>
    <td>{row['rx_claim_sent_count']}</td>
    <td>{row['brand_override_used_count']}</td>
    <td>{row['generic_override_used_count']}</td>
    <td>{row['brand_floor_used_count']}</td>
    <td>{row['generic_floor_used_count']}</td>
</tr>
"""
        html_body+= "</table>"



    send_email(
            subject = f"Pricing files for Caremark TrueCost on date {datetime.today().date()}. Running DAG : {DAG_ID} "
            ,body = html_body
            # ,context = context
        )

def daily_process_start():
    # sql = f"truncate table anbc-pss-dev.de_gms_enr_pss_dev.tru_crmk_pricing_report;"
    # r_sql = bq_client.query(sql).result()
    send_email(
        subject = "Daily Caremark Truecost process started "
        ,body = 'Daily Caremark Truecost process started'
        # ,context = context
    )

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

    # create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
    #     task_id='create_dataproc_cluster_external_trigger',
    #     trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
    #     wait_for_completion=True,
    #     #impersonation_chain=connect_sa,
    #     poke_interval=60,
    #     conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    # )
    send_daily_process_start_email = PythonOperator(
        task_id = 'send_daily_process_start_email',
        dag=dag,
        python_callable = daily_process_start
    )

    check_for_New_VCML_entries = ShortCircuitOperator(
        task_id = 'check_for_New_VCML_entries',
        python_callable = check_work_table_trigger_dag,
        op_kwargs={'resource_sa':resource_sa,'DAG_ID':DAG_ID,'transaction_type_cd':'3','transaction_type':'New_VCML'},
        provide_context=True,
        ignore_downstream_trigger_rules=False
    )
    trigger_New_VCML_dag = TriggerDagRunOperator(
        task_id = 'trigger_New_VCML_dag',
        trigger_dag_id ='fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms_truecost_type_3_new_vcml_creation',
        wait_for_completion=True,
        poke_interval=60, 
    )

    check_for_Base_MAC_Change_entries = ShortCircuitOperator(
        task_id = 'check_for_Base_MAC_Change_entries',
        python_callable = check_work_table_trigger_dag,
        op_kwargs={'resource_sa':resource_sa,'DAG_ID':DAG_ID,'transaction_type_cd':'1','transaction_type':'Base_MAC_Change'},
        provide_context=True,
        ignore_downstream_trigger_rules=False
    )

    trigger_Base_MAC_Change_dag = TriggerDagRunOperator(
        task_id = 'trigger_Base_MAC_Change_dag',
        trigger_dag_id ='fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms_truecost_type_1_base_mac_change',
        wait_for_completion=True,
        poke_interval=60, 
    )

    send_pricing_report = PythonOperator(
        task_id='send_pricing_report',
        dag=dag,
        trigger_rule = "none_failed",
        python_callable = send_pricing_reports
    )

    trigger_qc_process = TriggerDagRunOperator(
        task_id = 'trigger_qc_process',
        trigger_dag_id ='fdl-gdp-ae-fdl-gdp-ae-pricing-dag-gms-truecost-qc-reports',
        wait_for_completion=False,
        poke_interval=60, 
    )
    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )

start.set_downstream(send_daily_process_start_email)
send_daily_process_start_email.set_downstream([check_for_New_VCML_entries,check_for_Base_MAC_Change_entries])
check_for_New_VCML_entries.set_downstream(trigger_New_VCML_dag)
# trigger_floors_DAG.set_downstream(trigger_New_VCML_dag)
check_for_Base_MAC_Change_entries.set_downstream(trigger_Base_MAC_Change_dag)
send_pricing_report.set_upstream([trigger_New_VCML_dag,trigger_Base_MAC_Change_dag])
send_pricing_report.set_downstream(trigger_qc_process)
trigger_qc_process.set_downstream(end)