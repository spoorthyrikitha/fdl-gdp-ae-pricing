#!/usr/bin/env python
# coding: utf-8
# Author : Lekhitha Ammaresh


from datetime import datetime
import os
import sys
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator,
)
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
from airflow.exceptions import AirflowSkipException
import tempfile
import subprocess
import pandas as pd
import json
import requests
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery,storage
from datetime import datetime, timedelta
from airflow.utils.trigger_rule import TriggerRule

# Define tenant
TENANT = "fdl-gdp-ae"  # the tenant name needed
CLUSTER_NM_PARAM="lp-cmps"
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
LOB = 'ent' # example: ent
compute_mtdt_identifier= f"{TENANT}-{LOB}" # example: fdl-gdp-ae-ent, mandatory for framework in compute project


# Tenant specific vars
group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com" 
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]

schedule_interval = None
email_list = ['lekhitha.ammaresh@cvshealth.com']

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
    email_list = ['lekhitha.ammaresh@CVSHealth.com']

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
    email_list = ['lekhitha.ammaresh@CVSHealth.com', 'Ajay.Nawale@CVSHealth.com', 'Anup.Kumar@CVSHealth.com', 'ManasaReddy.Netapalli@CVSHealth.com']

# Code bucket
CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-code-pss-{env}" # pointing to fdm's repo
DATA_BUCKET = f"{TENANT}-ent-data-{env}"
# DATA_PATH= f"{DATA_BUCKET}/notebooks/jupyter/workspace/home/syed_ali/workStation/PyFrameWork/development/deploy"

work1 = "algo.prc_cmk_lp_cmps_final"
work6 = "mac_maintenance.prc_cmk_lp_cmps_rxclaim_split" 
work7 = "algo.prc_cmk_lp_cmps_final_update_hist"
# Configurations
projConf = "algo.projConf_algo"
sysConf= "sndbx.fdp_env"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:lekhitha.ammaresh@cvshealth.com"]  # add owner email id here
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-prc-cmk-lp-cmps-algo-rxc-egress"

#process_config:
lob = 'caremark'
product = 'ger'
process_name = 'algo'
sub_process = 'lp_cmps'
process_gid_name = 'LP_CMPS'

#process_config:
lob = 'Caremark'
product = 'GER'
process_name = 'LP_CMPS'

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

# def execute_query(client, query):
#     try:
#         results = client.query(query)
#         return results
#     except Exception as e:
#         logging.error('Failed to Execute the query')
def execute_query(client, query):
    try:
        print(f"Executing query: \n{query}")
        results = client.query(query).to_dataframe()
        return results
    except Exception as e:
        logging.error('Failed to Execute the query')
        return pd.DataFrame()  # Return an empty DataFrame on error


def download_gcs_file(local_file_path, gcs_object_path):
    """
    This function checks if the specified file exists in the local directory.
    If not, it downloads the file from Google Cloud Storage (GCS).
    """

    try:
        # check if file exists on Local Directory
        if os.path.exists(local_file_path):
            print(f"Local file exists: {local_file_path}")
        else:
            print(f"Local file does not exist, downloading from GCS: gs://{DATA_BUCKET}/{gcs_object_path}")
            # Download file from GCS
            storage_client = storage.Client(project=PROJECT_ID)
            bucket = storage_client.bucket(DATA_BUCKET)
            blob = bucket.blob(gcs_object_path)
            blob.download_to_filename(local_file_path)
            print(f"Downloaded GCS file to local path: {local_file_path}")
    except Exception as e:
        logging.error(f"Failed to download GCS file: {e}")

client = get_imper_cred()

tbl_nm_sql = f"""
SELECT DISTINCT
  col_refrn_nm
  , prjct_nm || '.' || dtst_nm || '.' || tbl_nm AS table_name
FROM
  anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt
WHERE
  grp_prcs_nm = 'gms_pricing'
  AND prcs_nm LIKE 'prc_cmk_lp_cmps_final%'
;
"""
# Execute the query to get metadata values
try:
    results = execute_query(client, tbl_nm_sql)
    if not results.empty:
        my_dict = dict(zip(results.col_refrn_nm, results.table_name))
    else:
        raise Exception("No results found for the Metadata query - fdp_job_dtl_cntrl_mtdt")
except Exception as e:
    logging.error(f"Error executing query: {e}")
    raise AirflowSkipException("Skipping the DAG run due to missing metadata entries.")

def check_lp_ingestion_load(**context):

    query = f"""
        select count(*) as record_count from anbc-{env}.fdl_ent_abc_{env}.fdl_trggr_basd_dag
        where dag_id = 'fdl-gdp-ide-aetna-dag-caremark-lp-ingest-lp-ger-opt-tables-daily'
        and date(rec_insrt_ts) = current_date() and actv_flg = 'N';
    """
    try:
        results = execute_query(client, query).result()

        record_count = [row['record_count'] for row in results][0]
        if record_count != 1:
            logging.info(f"LP Ingestion is yet to be completed: {datetime.today().date()}")
            email_subject = f"LP Ingestion Pending : Skipping Algo run for: {datetime.today().date()}."
            email_body = f"""
            <p>LP Ingestion process has not yet completed for: {datetime.today().date()}., as a result Algo run has been skipped</p> 
            """
            send_inline_email(email_subject, email_body, context)
            raise AirflowSkipException
    
    except Exception as e:
        raise AirflowSkipException
        logging.error(f"Error in checking LP Ingestion Stauts: {str(e)}")


def teradata_hist_export():
    client = get_imper_cred()

    query = f"""
    CREATE or REPLACE view `anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.v_cmk_ger_drug_pricing_lp_psot_egress`
    AS
    SELECT
    '*DEFAULT' AS default_column
    , ' ' AS filler
    , prc.mac_list_id AS maclist
    , prc.mac_gpi_cd AS gpi
    , prc.mac_gppc_cd AS gppc
    , prc.mac_ndc_lblr_id AS ndclabel
    , prc.mac_ndc_prod_cd AS ndcprod
    , prc.mac_ndc_pkg_cd AS ndcpkg
    , ' ' AS status
    , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
    , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
    , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS macprc
    , prc.process_ts as create_datetime
    , prc.created_text_file_name
    , prc.customer_id
    , prc.process_ts as timestamp
    , prc.run_id
    , prc.process_gid
    , current_timestamp() as insert_ts
    FROM `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_pricing_lp_psot` prc
    WHERE pricing_sent_flag = 'Y'
    """

    try:
        results = execute_query(client, query).result()
    except Exception as e:
        print(f"FAILED TO RUN SUMMARY QUERY, ERROR : {str(e)}")
        raise

def send_inline_email(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            #to=['lekhitha.ammaresh@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            #to=['lekhitha.ammaresh@CVSHealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)

def send_inline_email_team(subject, body, context, files=None):
    if files is None:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            #to=['lekhitha.ammaresh@CVSHealth.com'],
            subject=subject,
            html_content=body
        )
    else:
        email_operator = EmailOperator(
            task_id = 'send_email_notification',
            #to=['GDP_Pricing_Management_Team@CVSHealth.com,lekhitha.ammaresh@CVSHealth.com'],
            to=['GDP_Pricing_Management_Team@CVSHealth.com'],
            subject=subject,
            html_content=body,
            files=files
        )

    email_operator.execute(context=context)


def send_audit_failures(**context):
    print("Sending Failed Run Details")

    query = f"""
        SELECT
            customer_id,
            run_id
            FROM
            `{my_dict['GMS ENR CMPS STATUS WORK TABLE RO']}`
            WHERE
            business_approval = 'true'
            AND data_science_approval = 'true'
    """
    results = execute_query(client, query)

    if not results.empty:
        logging.info(f"{datetime.today().date()} - Failed LP COMPAS RUN: {results.shape[0]} failed records found")

        email_subject = f"{env}: LP COMPAS Send To RxClaim Failed: {datetime.today().date()}."
        email_body = f"""
        <p>Hi All,</p>
        <p>LP COMPAS DAG Failure. Attached are the records that were attempted to be processed.</p>
        """

        tmp_dir = '/tmp/algo_files'
        os.makedirs(tmp_dir, exist_ok=True)

        filename = f"{product[:3].upper()}_{sub_process.upper()}_LP_COMPAS_Failures_{datetime.today().date()}.csv"
        local_file_path = os.path.join(tmp_dir, filename)
        results.to_csv(local_file_path, index=False)

        print("Sending email with Audit failures report...")
        send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_file_path])

        # Clean up local file
        if os.path.exists(local_file_path):
            os.remove(local_file_path)
    else:
        logging.info(f"{datetime.today().date()} - LP COMPAS Failure - no records found")

        email_subject = f"{env}: LP COMPAS Failure: {datetime.today().date()}."
        email_body = f"""
        <p>LP CMPS failed. No records were found: {datetime.today().date()}.</p>
        """
        send_inline_email(subject=email_subject, body=email_body, context=context)


def send_audit_success(**context):
    print("Sending Success Run Details")

    query = f"""
        SELECT distinct customer_id, run_id from  `{my_dict['GMS ENR DRUG PRICING CMPS OUTBOUND TABLE WR']}` 
    """
    results = execute_query(client, query)

    if not results.empty:
        logging.info(f"{datetime.today().date()} - Successful LP COMPAS RUN: {results.shape[0]} rows")

        email_subject = f"{env}: LP COMPAS Send To RxClaim Success: {datetime.today().date()}."
        email_body = f"""
        <p>Hi All,</p>
        <p>LP COMPAS DAG Success. Attached are the records that were processed.</p>
        """

        tmp_dir = '/tmp/algo_files'
        os.makedirs(tmp_dir, exist_ok=True)

        filename = f"{product[:3].upper()}_{sub_process.upper()}_LP_COMPAS_Audit_{datetime.today().date()}.csv"
        local_file_path = os.path.join(tmp_dir, filename)
        results.to_csv(local_file_path, index=False)

        print("Sending email with Audit Success report...")
        send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_file_path])

        # Clean up local file
        if os.path.exists(local_file_path):
            os.remove(local_file_path)
    else:
        logging.info(f"{datetime.today().date()} - LP COMPAS Success - no records found")

        email_subject = f"{env}: LP COMPAS Success: {datetime.today().date()}."
        email_body = f"""
        <p>LP CMPS Success. No records were found: {datetime.today().date()}.</p>
        """
        send_inline_email(subject=email_subject, body=email_body, context=context)


def send_audit_failed_clients(**context):
    print("Sending Failed Clients Details")

    query = f"""
        SELECT
            DISTINCT customer_id,
            run_id
            FROM
            `{my_dict['GMS ENR CMPS STATUS WORK TABLE RO']}`
            WHERE
            business_approval = 'true'
            AND data_science_approval = 'true'
            AND run_id NOT IN (
            SELECT
                run_id
            FROM
                `{my_dict['GMS ENR DRUG PRICING CMPS OUTBOUND TABLE WR']}` )
    """
    results = execute_query(client, query)

    if not results.empty:
        logging.info(f"{datetime.today().date()} - Failed Clients: {results.shape[0]} rows")

        email_subject = f"{env}: LP COMPAS Send To RxClaim Failed Clients: {datetime.today().date()}."
        email_body = f"""
        <p>Hi All,</p>
        <p>LP COMPAS DAG had failed clients. Attached are the approved run_ids that failed to be sent.</p>
        """

        tmp_dir = '/tmp/algo_files'
        os.makedirs(tmp_dir, exist_ok=True)

        filename = f"{product[:3].upper()}_{sub_process.upper()}_LP_COMPAS_Failure_Audit_{datetime.today().date()}.csv"
        local_file_path = os.path.join(tmp_dir, filename)
        results.to_csv(local_file_path, index=False)

        print("Sending email with Audit Failure report...")
        send_inline_email(subject=email_subject, body=email_body, context=context, files=[local_file_path])

        # Clean up local file
        if os.path.exists(local_file_path):
            os.remove(local_file_path)



default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False 
}

custom_email_operator.recipient_email_list = default_dag_args[
    "email"] 


cmk_lp_cmps_final  = {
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


rxclaim_file_split  = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work6}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
    "python_file_uris": [
    f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
    f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
    f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
    "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

cmk_lp_cmps_final_update_hist  = {
    "placement": {
        "cluster_name": f"{cluster_name}"
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/frw_001_fdp_driver.py",
        "properties": {
            "spark.submit.deployMode": "cluster",
    },
   "args" : [f"--sysConf={sysConf}" ,f"--work={work7}", f"--projConf={projConf}" , f"--tenant={TENANT}" , f"--env={env}",f"--compute_mtdt_identifier={compute_mtdt_identifier}"],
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


with models.DAG(DAG_ID, schedule_interval=schedule_interval, on_success_callback=custom_callable_func,
                on_failure_callback=custom_callable_func, default_args=default_dag_args, tags=DAG_TAGS) as dag:
    
    start = PythonOperator(
        dag=dag,
        task_id="start",
        python_callable=start
    )

    end = PythonOperator(
        dag=dag,
        task_id="end",
        python_callable=end
    )


    
    create_dataproc_cluster_external_trigger = TriggerDagRunOperator( ##reference this (price overide dag in pss github repo, take alook if can #likhi)
        task_id='create_dataproc_cluster_external_trigger',
        trigger_dag_id='fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag',
        wait_for_completion=True,
        #impersonation_chain=connect_sa,
        poke_interval=60,
        conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    )


    cmk_lp_cmps_final = DataprocSubmitJobOperator(
        task_id='cmk_lp_cmps_final',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cmps_final
    )



    rxclaim_file_splits = DataprocSubmitJobOperator(
        task_id='rxclaim_file_splits',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=rxclaim_file_split,
    )

    # send_to_rxclaim_external_trigger = TriggerDagRunOperator( ##reference this (price overide dag in pss github repo, take alook if can #likhi)
    #     task_id='send_to_rxclaim_external_trigger',
    #     trigger_dag_id='fdl-gdp-ide-aetna-dag-lp-rx-claim-server-egress-cmps',
    #     wait_for_completion=True,
    #     #impersonation_chain=connect_sa,
    #     poke_interval=60,
    #     conf= {"cluster_nm_param": "multi-node-temp"}
    # )

    
    success_email_task = PythonOperator(
        task_id='send_success_email',
        python_callable=send_audit_success,
        provide_context=True
    )


    failed_clients_task = PythonOperator(
        task_id='send_failed_clients_email',
        python_callable=send_audit_failed_clients,
        provide_context=True
    )

    cmk_lp_cmps_final_update_hist = DataprocSubmitJobOperator(
        task_id='cmk_lp_cmps_final_update_hist',
        impersonation_chain=connect_sa,  # specify your tenant's deploy SA
        project_id=COMPUTE_PROJECT_ID,
        region=REGION,
        job=cmk_lp_cmps_final_update_hist
    )

    failure_email_task = PythonOperator(
        task_id='send_failure_email',
        python_callable=send_audit_failures,
        provide_context=True,
        trigger_rule='one_failed'  # Ensures it runs only if upstream fails
    )





# start >> create_dataproc_cluster_external_trigger >> cmk_lp_cmps_final >> rxclaim_file_splits
# rxclaim_file_splits >> send_to_rxclaim_external_trigger >> [success_email_task, failed_clients_task, cmk_lp_cmps_final_update_hist] >> failure_email_task >> end

start >> create_dataproc_cluster_external_trigger >> cmk_lp_cmps_final >> rxclaim_file_splits 
rxclaim_file_splits >> [success_email_task, failed_clients_task, cmk_lp_cmps_final_update_hist] >> failure_email_task >> end



