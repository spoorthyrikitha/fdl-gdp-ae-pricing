#!/usr/bin/env python
# coding: utf-8
from datetime import datetime
import os
import sys
import logging
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.utils.dates import days_ago
from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdm-pss/fdm-email-utils")
from fdm_utils import custom_email_operator
from fdm_utils.custom_email_operator import custom_callable_func
from airflow.operators.python_operator import PythonOperator, PythonVirtualenvOperator
from airflow.sensors.external_task_sensor import ExternalTaskSensor
from airflow.operators.bash_operator import BashOperator
from airflow.exceptions import AirflowSkipException
import tempfile
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery
import pandas as pd
import logging
import time
from datetime import datetime
import os
import sys

from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator
)

from airflow.utils.dates import days_ago
import logging

from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.dagrun_operator import TriggerDagRunOperator
from airflow.sensors.python import PythonSensor

from airflow.operators.email_operator import EmailOperator
sys.path.insert(0, "/home/airflow/gcs/dags/fdm-pss/fdm-email-utils")

from airflow.operators.dummy import DummyOperator

# Define tenant

# Constant vars
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-ent-dev")
ENV = PROJECT_ID.split("-")[-1]
TENANT = "fdl-gdp-ae"
COMPUTE_PROJECT_ID = f"anbc-{ENV}-{TENANT}"
LOB = "ent"
REGION = "us-east4"
DAG_REPO = f"{TENANT}-pricing"
TOPIC_ID = "io-cloud-dag-status-dev"

# Cluster information
if PROJECT_ID == "anbc-ent-dev":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-{ENV}-share"
    USER = "abhishek-teli"
if PROJECT_ID == "anbc-ent-test":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-{ENV}-share"
    USER = "developers"
else:
    USER = "developers-2"

cluster_name = f"{TENANT}-{USER}-cluster"  # must be unique and cannot have underscore

    
# Tenant specific vars
group_name = f"gcpss-{TENANT}-ontpd"
connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gc{LOB}-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
env = "dev"
email_list = ['abhishek.teli@cvshealth.com']

if PROJECT_ID == "anbc-ent-test":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-{ENV}-share"
    env = "test"
    group_name = f"gcpss-{TENANT}-ontpq"
    resource_sa = f"gc{LOB}-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    email_list = ['abhishek.teli@cvshealth.com']

if PROJECT_ID == "anbc-ent-prod":
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl"
    DATAPROC_TAGS = [f"dataproc-allow-internal-{ENV}-share"]
    SUBNET= f"projects/insurance-vpc/regions/{REGION}/subnetworks/sn-aa-use4-anbc-fdl-{ENV}-dag"
    env = "prod"
    group_name = f"gcpss-{TENANT}-ontpp"
    resource_sa = f"gc{LOB}-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-{LOB}-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    email_list = ['abhishek.teli@cvshealth.com']
    
# Code bucket
CODE_BUCKET = f"{TENANT}-code-pss-{env}"
FDM_CODE_BUCKET = f"fdm-code-pss-{env}"
FDM_CODE_REPO = "fdm-dataprocessing-framework"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}-pss", "owner:abhishek.teli@cvshealth.com"]  # add owner email id here

# DAG_ID for jenkins:
DAG_ID = f"{TENANT}-{DAG_REPO}-dag-gms_ger_opt_mac_price_override"
log = logging.getLogger(f"{DAG_ID}")

CLUSTER_NM_PARAM = f"abhi-teli-test"
cluster_name = f"{TENANT}-{CLUSTER_NM_PARAM}-cluster"

dup_flag = False

def send_inline_email(subject, body, context):
    email_operator = EmailOperator(
        task_id = 'send_email_notification',
        to='abhishek.teli@cvshealth.com',
        subject=subject,
        html_content=body
    )

    email_operator.execute(context=context)

def send_inline_email_team(subject, body, context):
    email_operator = EmailOperator(
        task_id = 'send_email_notification',
        to='abhishek.teli@cvshealth.com',
        subject=subject,
        html_content=body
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
    client = bigquery.Client(credentials=target_credentials, project=project_id)
    return client

def execute_query(client, query):
    try:
        results = client.query(query)
        return results
    except Exception as e:
        logging.error('Failed to Execute the query')

if env == "dev":
    client = get_imper_cred()

    table_dict = {
        "GER OPT VCML REFERENCE CAREMARK" : [row['table_name'] for row in execute_query(client, """select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-pss-dev.fdm_abc_pss_dev.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'ger_opt_mac_price_override' and col_refrn_nm = 'GER OPT VCML REFERENCE CAREMARK'""").result()][0],
        "GER OPT BASE MAC LISTS CAREMARK" : [row['table_name'] for row in execute_query(client, """select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-pss-dev.fdm_abc_pss_dev.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'ger_opt_mac_price_override' and col_refrn_nm = 'GER OPT BASE MAC LISTS CAREMARK'""").result()][0],
        "GER OPT MAC PRICE OVERRIDE CAREMARK STAGING" : [row['table_name'] for row in execute_query(client, """select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-pss-dev.fdm_abc_pss_dev.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'ger_opt_mac_price_override' and col_refrn_nm = 'GER OPT MAC PRICE OVERRIDE CAREMARK STAGING'""").result()][0],
        "GER OPT MAC PRICE OVERRIDE CAREMARK FDL" : [row['table_name'] for row in execute_query(client, """select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-pss-dev.fdm_abc_pss_dev.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'ger_opt_mac_price_override' and col_refrn_nm = 'GER OPT MAC PRICE OVERRIDE CAREMARK FDL'""").result()][0],
        "GER OPT MAC PRICE OVERRIDE CAREMARK FINAL" : [row['table_name'] for row in execute_query(client, """select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-pss-dev.fdm_abc_pss_dev.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'ger_opt_mac_price_override' and col_refrn_nm = 'GER OPT MAC PRICE OVERRIDE CAREMARK FINAL'""").result()][0],
        "GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC" : [row['table_name'] for row in execute_query(client, """select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-pss-dev.fdm_abc_pss_dev.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'ger_opt_mac_price_override' and col_refrn_nm = 'GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC'""").result()][0],
        "GER OPT PRICE OVERRIDE AUDIT LOG" : [row['table_name'] for row in execute_query(client, """select concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) as table_name from anbc-pss-dev.fdm_abc_pss_dev.fdp_job_dtl_cntrl_mtdt where grp_prcs_nm = 'gms_pricing' and prcs_nm like 'ger_opt_mac_price_override_check_customer_ids' and col_refrn_nm = 'GER OPT PRICE OVERRIDE AUDIT LOG'""").result()][0],
        "GER OPT PRICE OVERRIDE FILE LOAD TABLE INFO": 'anbc-pss-dev.fdm_abc_pss_dev.fdp_ingst_abc'
    }
elif env == "test":
    table_dict = {}
else:
    table_dict = {}

def check_daily_recs(**context):

    logging.info("Starting Price Override Price\n")
    
    client = get_imper_cred()
    query = f"""select count(*) as record_count from {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FDL"]}
            where date(cnf_REC_INSRT_TS) = current_date()"""
    try:
        results = execute_query(client, query).result()

        record_count = [row['record_count'] for row in results][0]
        if record_count == 0:
            logging.info(f"No records found to process today: {datetime.today().date()}. Sending email to Business and exiting the DAG.\n")
            email_subject = f"No Records Found for Processing Today: {datetime.today().date()}."
            email_body = f"""
            <p>No Price Overrides Files found to process on {datetime.today().date()}.</p> 
            """
            send_inline_email(email_subject, email_body, context)

            raise AirflowSkipException("No Record Found. Skipping the rest of the DAG.")
    
        else:
            query = f"""
                SELECT COUNT(distinct fle_nme) as record_count
                FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FDL"]}
                WHERE date(cnf_REC_INSRT_TS) = current_date()
            """
            summary_query = f"""
                select current_date() as run_date, 
                substr(b.fle_full_path, length(b.fle_full_path) - instr(reverse(b.fle_full_path), '/') + 2) as file_name, 
                a.src_row_cnt as total_records_received, 
                a.trgt_tbl_row_cnt as total_records_to_process, 
                a.src_row_cnt - a.trgt_tbl_row_cnt as total_duplicates_found
                from {table_dict["GER OPT PRICE OVERRIDE FILE LOAD TABLE INFO"]} a JOIN {table_dict["GER OPT PRICE OVERRIDE FILE LOAD TABLE INFO"]} b 
                    on a.grp_prcs_nm = b.grp_prcs_nm 
                    and a.src_row_cnt = b.src_row_cnt 
                    and substr(a.yarn_app_id,0,length(a.yarn_app_id)-1) = substr(b.yarn_app_id,0,length(b.yarn_app_id)-1) 
                    and b.prcs_nm = 'ger_opt_mac_price_override_ingestion'
                where 
                    a.grp_prcs_nm = 'gms_pricing' 
                    and a.prcs_nm = 'ger_opt_mac_price_override_dedup' 
                    and date(a.ingst_strt_ts) = current_date()
                    and substr(b.fle_full_path, length(b.fle_full_path) - instr(reverse(b.fle_full_path), '/') + 2) like concat('%', (SELECT DISTINCT fle_nme from {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FDL"]}), '%')"""
            try:
                results = execute_query(client, query).result()
                summary_df = client.query(summary_query).to_dataframe()

                record_count = [row['record_count'] for row in results][0]
                if record_count > 0:
                    logging.info(f"Found {record_count} File to process today: {datetime.today().date()}. Starting Price Override Process")
                    email_subject = f"Price Overrides Files Found for Processing Today: {datetime.today().date()}."
                    email_body = f"""
                    <p>Hi All,</p>
                    <p>{record_count} Price Override Files Found for Processing. Please find details below:.</p>
                    <p>Note : Duplicate Records will be rejected and will not be processed</p>
                    """
                    table_html = f"""
                    <table border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; width: 100%;">
                        <tr style="background-color: #ADD8E6;">
                            <th>Run_Date</th>
                            <th>File_Name</th>
                            <th>Total_Records_Received</th>
                            <th>Total_Records_To_Process</th>
                            <th>Total_Duplicates_Found</th>
                        </tr>
                    """
                    for index, row in summary_df.iterrows():
                        table_html += f"""
                        <tr>
                            <td>{row['run_date']}</td>
                            <td>{row['file_name']}</td>
                            <td>{row['total_records_received']}</td>
                            <td>{row['total_records_to_process']}</td>
                            <td>{row['total_duplicates_found']}</td>
                        </tr>
                        """

                    table_html += "</table>"

                    email_body += table_html

                    send_inline_email(email_subject, email_body, context)
            except Exception as e:
                logging.error(f"FAILED TO RUN SUMMARY QUERY, ERROR : {str(e)}")
                raise
    
    except Exception as e:
        logging.error(f"Error in checking records: {str(e)}")
        raise

def check_customer_error_email(**context):

    client = get_imper_cred()
    query = f"""
            SELECT count(*) as record_count
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check Customer IDs' AND DATE(insert_ts) = current_date()
            """
    # query_error_customer = f"""
    #                 SELECT count(*) as record_count 
    #                 FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]} 
    #                 WHERE FAILED_STATUS LIKE '%CUSTOMER_ID doesnot exist in Ref table%' AND DATE(insert_ts) = current_date()
    #             """
    try:
        results = client.query(query).result()
        # cust_results = client.query(query_error_customer).result()

        # cust_record_count = [row['record_count'] for row in cust_results][0]

        record_count = [row['record_count'] for row in results][0]
        if record_count > 0:

            query = f"""
            SELECT failure_reason as Failure_Reason
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check Customer IDs' AND DATE(insert_ts) = current_date()
            Order by insert_ts desc 
            limit 1
            """
            try:
                results = client.query(query).result()
                failure_reason = [row['Failure_Reason'] for row in results][0]
                print(failure_reason)
                logging.info(f"""Insert Query failed on table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")    
                email_subject = f"Insert Query Failed for Price Override process on: {datetime.today().date()}."
                email_body = f"""
                <p>Query execution failed due to {failure_reason}.</p>
                """
                send_inline_email_team(email_subject, email_body, context)

                raise AirflowSkipException("INSERT FAILED ON CUSTOMER IDs")
            
            except Exception as e:
                logging.error("Select Query Failed on Audit QC table")
                raise AirflowSkipException("INSERT FAILED ON CUSTOMER IDs")
        # else:
        #     if cust_record_count > 0:
        #         logging.info(f"""Records exists with Customer_id not found in VCML_REF table, Moving those records to table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")
        #         email_subject = f"Records exists with customer_ids not found in VCML_REF table for Price Override process on: {datetime.today().date()}."
        #         email_body = f"""
        #         <p>{cust_record_count} Customer_ids found which dont exist in VCML_REF table. Proceeding with next steps.</p>
        #         """
        #         send_inline_email_team(email_subject, email_body, context)

    except Exception as e:
        logging.error(f"""INSERT QUERY FAILED TO INSERT ERROR CUSTOMER IDS INTO FAILED QC TABLE. HAULTING PROCESS DUE TO {str(e)}!!!""")
        raise AirflowSkipException("INSERT FAILED ON CUSTOMER IDs")

def check_vcml_error_email(**context):

    client = get_imper_cred()
    query = f"""
            SELECT count(*) as record_count
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check VCML IDs' AND DATE(insert_ts) = current_date()
            """
    # query_error_vcml = f"""
    #                 SELECT count(*) as record_count 
    #                 FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]} 
    #                 WHERE FAILED_STATUS LIKE '%VCML_ID doesnot exist in Ref table%' AND DATE(insert_ts) = current_date()
    #             """

    try:
        results = execute_query(client, query).result()
        # cust_results = execute_query(client, query_error_vcml).result()

        # vcml_record_count = [row['record_count'] for row in cust_results][0]

        record_count = [row['record_count'] for row in results][0]
        if record_count > 0:

            query = f"""
            SELECT failure_reason as Failure_Reason
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check VCML IDs' AND DATE(insert_ts) = current_date()
            Order by insert_ts desc 
            limit 1
            """

            try:
                results = client.query(query).result()
                failure_reason = [row['Failure_Reason'] for row in results][0]
                print(failure_reason)
                logging.info(f"""Insert Query failed on table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")    
                email_subject = f"Insert Query Failed for Price Override process on: {datetime.today().date()}."
                email_body = f"""
                <p>Query execution failed due to {failure_reason}.</p>
                """
                send_inline_email_team(email_subject, email_body, context)

                raise AirflowSkipException("INSERT FAILED ON VCML_IDs")
            
            except Exception as e:
                logging.error("Select Query Failed on Audit QC table")
                raise AirflowSkipException("INSERT FAILED ON VCML IDs")
        # else:
        #     if vcml_record_count > 0:
        #         logging.info(f"""Records exists with VCML_IDs not found in VCML_REF table, Moving those records to table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")
        #         email_subject = f"Records exists with VCML_IDs not found in VCML_REF table for Price Override process on: {datetime.today().date()}."
        #         email_body = f"""
        #         <p>{vcml_record_count} VCML_IDs found which dont exist in VCML_REF table. Proceeding with next steps.</p>
        #         """
        #         send_inline_email_team(email_subject, email_body, context)

    except Exception as e:
        logging.error(f"""INSERT QUERY FAILED TO INSERT ERROR VCML_IDs INTO FAILED QC TABLE. HAULTING PROCESS DUE TO {str(e)}!!!""")
        raise AirflowSkipException("INSERT FAILED ON VCML_IDs")
    

def check_duplicate_email(**context):

    client = get_imper_cred()
    query = f"""
            SELECT count(*) as record_count
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check Duplicate Records' AND DATE(insert_ts) = current_date()
            """
    query_duplicate_recs = f"""
                    SELECT count(*) as record_count 
                    FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]} 
                    WHERE FAILED_STATUS LIKE '%DUPLICATE RECORD%' AND DATE(insert_ts) = current_date()
                """

    try:
        results = execute_query(client, query).result()
        dup_results = execute_query(client, query_duplicate_recs).result()

        dup_record_count = [row['record_count'] for row in dup_results][0]

        record_count = [row['record_count'] for row in results][0]
        if record_count > 0:

            query = f"""
            SELECT failure_reason as Failure_Reason
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check Duplicate Records' AND DATE(insert_ts) = current_date()
            Order by insert_ts desc 
            limit 1
            """

            try:
                results = client.query(query).result()
                failure_reason = [row['Failure_Reason'] for row in results][0]
                print(failure_reason)
                logging.info(f"""Insert Query failed on table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")    
                email_subject = f"Insert Query Failed for Price Override process on: {datetime.today().date()}."
                email_body = f"""
                <p>Query execution failed due to {failure_reason}.</p>
                """
                send_inline_email_team(email_subject, email_body, context)

                raise AirflowSkipException("INSERT FAILED ON Duplicate Records")
            
            except Exception as e:
                logging.error("Select Query Failed on Audit QC table")
                raise AirflowSkipException("INSERT FAILED ON Duplicate Records")
        else:
            if dup_record_count > 0:
                logging.info(f"""Duplicate Records exists in Price Override, Moving those records to table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")
                email_subject = f"Duplicate Records exists in Price Override process on: {datetime.today().date()}."
                email_body = f"""
                <p>{dup_record_count} Duplicate Records exist in today's Price Override Process. Proceeding with next steps.</p>
                """
                send_inline_email_team(email_subject, email_body, context)

    except Exception as e:
        logging.error(f"""INSERT QUERY FAILED TO INSERT Duplicate Records INTO FAILED QC TABLE. HAULTING PROCESS DUE TO {str(e)}!!!""")
        raise AirflowSkipException("INSERT FAILED ON Duplicate Records")
    
def check_format_error_email(**context):

    client = get_imper_cred()
    query = f"""
            SELECT count(*) as record_count
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check Format Error Records' AND DATE(insert_ts) = current_date()
            """
    # query_format_error_recs = f"""
    #                 SELECT count(*) as record_count
    #                 FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}
    #                 WHERE (FAILED_STATUS NOT LIKE '%DUPLICATE%' or FAILED_STATUS NOT LIKE '%CUSTOMER_ID doesnot exist%' or FAILED_STATUS NOT LIKE '%VCML_ID doesnot exist%')
    #                 AND DATE(insert_ts) = CURRENT_DATE()
    #             """

    try:
        results = execute_query(client, query).result()
        # format_err_results = execute_query(client, query_format_error_recs).result()

        # format_err_record_count = [row['record_count'] for row in format_err_results][0]

        record_count = [row['record_count'] for row in results][0]
        if record_count > 0:

            query = f"""
            SELECT failure_reason as Failure_Reason
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check Format Error Records' AND DATE(insert_ts) = current_date()
            Order by insert_ts desc 
            limit 1
            """

            try:
                results = client.query(query).result()
                failure_reason = [row['Failure_Reason'] for row in results][0]
                print(failure_reason)
                logging.info(f"""Insert Query failed on table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")    
                email_subject = f"Insert Query Failed for Price Override process on: {datetime.today().date()}."
                email_body = f"""
                <p>Query execution failed due to {failure_reason}.</p>
                """
                send_inline_email_team(email_subject, email_body, context)

                raise AirflowSkipException("INSERT FAILED ON Format Error Subprocess")
            
            except Exception as e:
                logging.error("Select Query Failed on Audit QC table")
                raise AirflowSkipException("INSERT FAILED ON Format Error Subprocess")
        # else:
        #     if format_err_record_count > 0:
        #         logging.info(f"""Format Error Records exists in Price Override, Moving those records to table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")
        #         email_subject = f"Format Error Records exists in Price Override process on: {datetime.today().date()}."
        #         email_body = f"""
        #         <p>{format_err_record_count} Format Error Records exist in today's Price Override Process. Proceeding with next steps.</p>
        #         """
        #         send_inline_email_team(email_subject, email_body, context)

    except Exception as e:
        logging.error(f"""INSERT QUERY FAILED TO INSERT FORMAT ERROR RECORDS INTO FAILED QC TABLE. HAULTING PROCESS DUE TO {str(e)}!!!""")
        raise AirflowSkipException("INSERT FAILED ON FORMAT ERROR RECORDS SUBPROCESS")
    

def check_load_final_recs_email(**context):

    client = get_imper_cred()
    query = f"""
            SELECT count(*) as record_count
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check Final Records' AND DATE(insert_ts) = current_date()
            """
    # query_final_recs = f"""
    #                 SELECT count(*) as record_count
    #                 FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FINAL"]}
    #                 WHERE DATE(Rec_Add_TS) = current_date()
    #             """

    try:
        results = execute_query(client, query).result()
        # final_recs_results = execute_query(client, query_final_recs).result()

        # final_record_count = [row['record_count'] for row in final_recs_results][0]

        record_count = [row['record_count'] for row in results][0]
        if record_count > 0:

            query = f"""
            SELECT failure_reason as Failure_Reason
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check Final Records' AND DATE(insert_ts) = current_date()
            Order by insert_ts desc 
            limit 1
            """

            try:
                results = client.query(query).result()
                failure_reason = [row['Failure_Reason'] for row in results][0]
                print(failure_reason)
                logging.info(f"""Insert Query failed on table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")    
                email_subject = f"Insert Query Failed for Price Override process on: {datetime.today().date()}."
                email_body = f"""
                <p>Query execution failed due to {failure_reason}.</p>
                """
                send_inline_email_team(email_subject, email_body, context)

                raise AirflowSkipException("INSERT FAILED ON Load Final Records Subprocess")
            
            except Exception as e:
                logging.error("Select Query Failed on Audit QC table")
                raise AirflowSkipException("INSERT FAILED ON Load Final Records Subprocess")
        # else:
        #     if final_record_count > 0:
        #         logging.info(f"""Price Override Process is successfull, Records can be found in : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FINAL"]}""")
        #         email_subject = f"Price Override records are now avaliable for: {datetime.today().date()}."
        #         email_body = f"""
        #         <p>{final_record_count} records were successfully loaded into Price Override table.</p> 
        #         <p> Proceeding with next steps for checking exprn date.</p>
        #         """
        #         send_inline_email_team(email_subject, email_body, context)
        #     else:
        #         logging.info(f"""Price Override Process is successfull, Records can be found in : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FINAL"]}""")
        #         email_subject = f"Price Override Process is completed, No Records Loaded: {datetime.today().date()}."
        #         email_body = f"""
        #         <p>Price Override Process is completed, but No records are loaded.</p> 
        #         <p> Please check the logs.</p>
        #         """
        #         send_inline_email_team(email_subject, email_body, context)
        #         raise AirflowSkipException("INSERT FAILED ON LOAD FINAL RECORDS SUBPROCESS")

    except Exception as e:
        logging.error(f"""INSERT QUERY FAILED TO INSERT FINAL RECORDS INTO FINAL TABLE. HAULTING PROCESS DUE TO {str(e)}!!!""")
        raise AirflowSkipException("INSERT FAILED ON LOAD FINAL RECORDS SUBPROCESS. Please check the logs")


def update_exprn_dt_email(**context):

    client = get_imper_cred()
    query = f"""
            SELECT count(*) as record_count
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check Exprn DT' AND DATE(insert_ts) = current_date()
            """
    # query_exprn_dt_recs = f"""
    #                 SELECT count(*) as record_count 
    #                 FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK STAGING"]}
    #                 WHERE SAFE.PARSE_DATE('%m/%d/%Y',price_ovrd_exprn_dt) IS NOT NULL 
    #                 AND EXTRACT(YEAR FROM  parse_date('%m/%d/%Y',price_ovrd_exprn_dt)) > 2039 
    #                 """

    try:
        results = execute_query(client, query).result()
        # exprn_dt_results = execute_query(client, query_exprn_dt_recs).result()

        # exprn_dt_count = [row['record_count'] for row in exprn_dt_results][0]

        record_count = [row['record_count'] for row in results][0]
        if record_count > 0:

            query = f"""
            SELECT failure_reason as Failure_Reason
            FROM {table_dict['GER OPT PRICE OVERRIDE AUDIT LOG']}
            WHERE prcs_nm = 'PRICE_OVERRIDE' AND sub_prcs_nm = 'Check Exprn DT' AND DATE(insert_ts) = current_date()
            Order by insert_ts desc 
            limit 1
            """

            try:
                results = client.query(query).result()
                failure_reason = [row['Failure_Reason'] for row in results][0]
                print(failure_reason)
                logging.info(f"""Update Query failed on table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")    
                email_subject = f"Update Query Failed for Price Override process on: {datetime.today().date()}."
                email_body = f"""
                <p>Query execution failed due to {failure_reason}.</p>
                """
                send_inline_email_team(email_subject, email_body, context)

                raise AirflowSkipException("INSERT FAILED ON UDPDATE EXPRN DT Subprocess")
            
            except Exception as e:
                logging.error("Select Query Failed on Audit QC table")
                raise AirflowSkipException("INSERT FAILED ON UDPDATE EXPRN DT Subprocess")
        # else:
        #     if exprn_dt_count > 0:
        #         logging.info(f"""Records Found with Exprn Dt > 2039 year in table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FINAL"]}""")
        #         email_subject = f"Records Found with Exprn Dt > 2039 year in table in Price Override process : {datetime.today().date()}."
        #         email_body = f"""
        #         <p>{exprn_dt_count} records found with Exprn Date > 2039, Successfully update the Expiration date to 12/31/2039.</p> 
        #         <p> Price Override Process is now compeleted. Records are now available in the final table</p>
        #         """
        #         send_inline_email_team(email_subject, email_body, context)

    except Exception as e:
        logging.error(f"""UPDATE QUERY FAILED TO UPDATE FINAL RECORDS WITH EXPRN DT IN FINAL TABLE. HAULTING PROCESS DUE TO {str(e)}!!!""")
        raise AirflowSkipException("UPDATE QUERY FAILED ON LOAD UPDATE EXPRN DT SUBPROCESS")
    
def send_error_records_email(**context):

    client = get_imper_cred()
    query = f"""
            SELECT customer_id, vcml_id, comments, fle_nme as File_Name, failed_status, 
            FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}
            WHERE DATE(insert_ts) = current_date()
            """
    try:
        results = client.query(query).to_dataframe()

        if results.empty:
            logging.info("No failed records Found")
        else:
            logging.info(f"""Sending Error records Email""")    
            email_subject = f"Failed Records in Price Override process on: {datetime.today().date()}."
            email_body = """
            <p>Hi All,</p>
            <p>Price Override process is completed. Please find details below filtered records from today's process.</p>
            """
            table_html = f"""
            <table border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; width: 100%;">
                <tr style="background-color: #ADD8E6;">
                    <th>Customer ID</th>
                    <th>VCML_ID</th>
                    <th>Comments</th>
                    <th>File_Name</th>
                    <th>Failed Reason</th>
                </tr>
            """
            for index, row in results.iterrows():
                table_html += f"""
                <tr>
                    <td>{row['customer_id']}</td>
                    <td>{row['vcml_id']}</td>
                    <td>{row['comments']}</td>
                    <td>{row['File_Name']}</td>
                    <td>{row['failed_status']}</td>
                </tr>
                """

            table_html += "</table>"

            email_body += table_html

            send_inline_email(email_subject, email_body, context)
            
    except Exception as e:
        logging.error("Email Sending Failed on Error Records")
        raise AirflowSkipException("Email Sending Failed on Error Records")

    
def send_success_records_email(**context):

    client = get_imper_cred()
    query = f"""
            SELECT VCML_ID, COMMENTS, count(*) as VCML_CNT
            FROM {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FINAL"]}
            WHERE DATE(Rec_Add_TS) = current_date()
            GROUP BY VCML_ID, COMMENTS 
            """
    try:
        results = client.query(query).to_dataframe()

        logging.info(f"""Sending Success records Email""")    
        email_subject = f"VCML Records Loaded for Price Override process on: {datetime.today().date()}."
        email_body = """
        <p>Hi All,</p>
        <p>Price Override process is completed. Please find details of Records processed in today's process.</p>
        """
        table_html = f"""
        <table border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; width: 100%;">
            <tr style="background-color: #ADD8E6;">
                <th>VCML_ID</th>
                <th>Comments</th>
                <th>VCML_Count</th>
            </tr>
        """
        for index, row in results.iterrows():
            table_html += f"""
            <tr>
                <td>{row['VCML_ID']}</td>
                <td>{row['COMMENTS']}</td>
                <td>{row['VCML_CNT']}</td>
            </tr>
            """

        table_html += "</table>"

        email_body += table_html

        send_inline_email(email_subject, email_body, context)
            
    except Exception as e:
        logging.error(f"Email Sending Failed on Error Records, Error : {str(e)}")
        raise AirflowSkipException("Email Sending Failed on Error Records")
    
def get_summary_email(**context):

    logging.info("Summary Email\n")
    
    client = get_imper_cred()
    query = f"""
    with records_processed as (
    select fle_nme, count(*) as total_records_processed from (
    select distinct a.*, b.fle_nme from {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FINAL"]} a
    left join {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FDL"]} b
    on a.customer_id = b.customer_id and a.vcml_id = b.vcml_id 
    where date(a.Rec_Add_TS) = current_date()
    )
    group by fle_nme
    ),
    records_received as (
    select fle_nme, count(*) as total_records_received 
    from {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FDL"]}
    where date(cnf_REC_INSRT_TS) = current_date()
    group by fle_nme
    ),
    records_failed as (
    select fle_nme, count(*) as total_records_failed
    from {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}
    where date(insert_ts) = current_date()
    group by fle_nme
    )
    select current_date() as run_date,a.fle_nme , 
    ifnull(a.total_records_received,0) as total_records_received, 
    ifnull(b.total_records_processed,0) as total_records_processed, 
    ifnull(c.total_records_failed,0) as total_records_failed
    from records_received a left join records_processed b on a.fle_nme = b.fle_nme
    left join records_failed c on b.fle_nme = c.fle_nme"""
    
    try:
        results = client.query(query).to_dataframe()

        logging.info(f"Summary Table from today's Price Override process : {datetime.today().date()}.")
        email_subject = f"Price Override Process Audit Report for : {datetime.today().date()}."
        email_body = f"""
        <p>Hi All,</p>
        <p>Price Override Process is completed. Please find the audit report from today's run.</p>
        """
        table_html = f"""
        <table border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; width: 100%;">
            <tr style="background-color: #ADD8E6;">
                <th>Run_Date</th>
                <th>File_Name</th>
                <th>Total_Records_Received</th>
                <th>Total_Records_Processed</th>
                <th>Total_Records_Failed</th>
            </tr>
        """
        if check_duplicate_email() == False:
            for index, row in results.iterrows():
                table_html += f"""
                <tr>
                    <td>{row['run_date']}</td>
                    <td>{row['fle_nme']}</td>
                    <td>{row['total_records_received']}</td>
                    <td>{row['total_records_processed']}</td>
                    <td>{row['total_records_failed']}</td>
                </tr>
                """
        else:
            for index, row in results.iterrows():
                table_html += f"""
                <tr>
                    <td>{row['run_date']}</td>
                    <td>{row['fle_nme']}</td>
                    <td>{row['total_records_received']}</td>
                    <td>{row['total_records_processed']}</td>
                    <td>{row['total_records_failed'] + 1}</td>
                </tr>
                """

        table_html += "</table>"

        email_body += table_html

        send_inline_email(email_subject, email_body, context)

    
    except Exception as e:
        logging.error(f"Error in checking records: {str(e)}")
        raise

    
default_dag_args = {
    'start_date': days_ago(1),
    'retries': 0,
    'project_id': PROJECT_ID,
    "email": email_list,
    "email_on_failure": True
}

custom_email_operator.recipient_email_list = default_dag_args["email"]    # This is mandatory, list of email recepients else dag fails.

ger_opt_mac_price_override_check_customer_ids = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver.py",
        # specify gs:// path of your main.py file 
        "properties": {
            "spark.submit.deployMode": "cluster"
        },
        "args": ["--sysConf=sndbx.gms_env", "--work=mac_maintenance.ger_opt_mac_price_override_check_customer_ids",
                 "--projConf=mac_maintenance.projConf_mac_maintenance", f"--env={env}", f"--tenant={TENANT}"],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/dataprocessing.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

ger_opt_mac_price_override_check_vcml_ids = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver.py",
        # specify gs:// path of your main.py file 
        "properties": {
            "spark.submit.deployMode": "cluster"
        },
        "args": ["--sysConf=sndbx.gms_env", "--work=mac_maintenance.ger_opt_mac_price_override_check_vcml_ids",
                 "--projConf=mac_maintenance.projConf_mac_maintenance", f"--env={env}", f"--tenant={TENANT}"],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/dataprocessing.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

ger_opt_mac_price_override_check_duplicates = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver.py",
        # specify gs:// path of your main.py file 
        "properties": {
            "spark.submit.deployMode": "cluster"
        },
        "args": ["--sysConf=sndbx.gms_env", "--work=mac_maintenance.ger_opt_mac_price_override_check_duplicates",
                 "--projConf=mac_maintenance.projConf_mac_maintenance", f"--env={env}", f"--tenant={TENANT}"],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/dataprocessing.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

ger_opt_mac_price_override_check_error_records = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver.py",
        # specify gs:// path of your main.py file 
        "properties": {
            "spark.submit.deployMode": "cluster"
        },
        "args": ["--sysConf=sndbx.gms_env", "--work=mac_maintenance.ger_opt_mac_price_override_check_error_records",
                 "--projConf=mac_maintenance.projConf_mac_maintenance", f"--env={env}", f"--tenant={TENANT}"],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/dataprocessing.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

ger_opt_mac_price_override_load_final_records = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver.py",
        # specify gs:// path of your main.py file 
        "properties": {
            "spark.submit.deployMode": "cluster"
        },
        "args": ["--sysConf=sndbx.gms_env", "--work=mac_maintenance.ger_opt_mac_price_override_load_final_records",
                 "--projConf=mac_maintenance.projConf_mac_maintenance", f"--env={env}", f"--tenant={TENANT}"],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/dataprocessing.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

ger_opt_mac_price_override_update_exprn_dt = {
    "placement": {
        "cluster_name": cluster_name
    },
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver.py",
        # specify gs:// path of your main.py file 
        "properties": {
            "spark.submit.deployMode": "cluster"
        },
        "args": ["--sysConf=sndbx.gms_env", "--work=mac_maintenance.ger_opt_mac_price_override_update_exprn_dt",
                 "--projConf=mac_maintenance.projConf_mac_maintenance", f"--env={env}", f"--tenant={TENANT}"],
        "python_file_uris": [
            f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/dataprocessing.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/conf.zip",
            f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip"],
        "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
    }
}

with models.DAG(
        DAG_ID,
        schedule_interval = None,
        catchup = False,
        #on_success_callback = custom_callable_func,
        #on_failure_callback = custom_callable_func,
        default_args=default_dag_args, is_paused_upon_creation=True,
        access_control={'fdl-gdp-ae-pss': {'can_read', 'can_edit' }},
        tags = DAG_TAGS) as dag:
    
    start_task = DummyOperator(
        task_id='start_task',
        dag=dag
    )

    # create_dataproc_cluster_external_trigger = TriggerDagRunOperator(
    #     task_id='create_dataproc_cluster_external_trigger',
    #     trigger_dag_id='fdl-gdp-ae-gcp-dataproc-cluster-creation-multi-node-spark-3-dag',
    #     wait_for_completion=True,
    #     #impersonation_chain=connect_sa,
    #     poke_interval=60,
    #     conf= {"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param":"2.1.20-ubuntu20"}
    # )

    check_daily_records = PythonOperator(
        task_id = 'check_daily_records',
        python_callable=check_daily_recs,
        provide_context=True
    )
    
    check_customer_ids = DataprocSubmitJobOperator(
        task_id='ger_opt_mac_price_override_check_customer_ids',
        impersonation_chain=connect_sa,
        region=REGION,
        job=ger_opt_mac_price_override_check_customer_ids
    )

    customer_error_email = PythonOperator(
        task_id = "customer_check_error_email",
        python_callable = check_customer_error_email,
        provide_context=True
    )

    check_vcml_ids = DataprocSubmitJobOperator(
        task_id='ger_opt_mac_price_override_check_vcml_ids',
        impersonation_chain=connect_sa,
        region=REGION,
        job=ger_opt_mac_price_override_check_vcml_ids
    )

    vcml_error_email = PythonOperator(
        task_id = "vcml_check_error_email",
        python_callable = check_vcml_error_email,
        provide_context=True
    )

    check_duplicate_records = DataprocSubmitJobOperator(
        task_id='ger_opt_mac_price_override_check_duplicates',
        impersonation_chain=connect_sa,
        region=REGION,
        job=ger_opt_mac_price_override_check_duplicates
    )

    duplicate_error_email = PythonOperator(
        task_id = "duplicate_check_error_email",
        python_callable = check_duplicate_email,
        provide_context=True
    )

    check_error_records = DataprocSubmitJobOperator(
        task_id='ger_opt_mac_price_override_check_error_records',
        impersonation_chain=connect_sa,
        region=REGION,
        job=ger_opt_mac_price_override_check_error_records
    )

    format_error_email = PythonOperator(
        task_id = "format_error_check_email",
        python_callable = check_format_error_email,
        provide_context=True
    )

    load_final_records = DataprocSubmitJobOperator(
        task_id='ger_opt_mac_price_override_load_final_records',
        impersonation_chain=connect_sa,
        region=REGION,
        job=ger_opt_mac_price_override_load_final_records
    )

    load_final_email = PythonOperator(
        task_id = "load_final_recs_email",
        python_callable = check_load_final_recs_email,
        provide_context=True
    )

    update_exprn_dt = DataprocSubmitJobOperator(
        task_id='ger_opt_mac_price_override_update_exprn_dt',
        impersonation_chain=connect_sa,
        region=REGION,
        job=ger_opt_mac_price_override_update_exprn_dt
    )

    update_dt_email = PythonOperator(
        task_id = "update_dt_email",
        python_callable = update_exprn_dt_email,
        provide_context=True
    )

    send_success_email = PythonOperator(
        task_id = "send_success_email",
        python_callable = send_success_records_email,
        provide_context=True
    )

    send_failure_email = PythonOperator(
        task_id = "send_failure_email",
        python_callable = send_error_records_email,
        provide_context=True
    )

    send_summary_email = PythonOperator(
        task_id = "send_summary_email",
        python_callable = get_summary_email,
        provide_context=True
    )

    end_task = DummyOperator(
        task_id='end_task',
        dag=dag
    )




start_task >> check_daily_records >> check_customer_ids >> customer_error_email >> check_vcml_ids
check_vcml_ids >> vcml_error_email >> check_duplicate_records >> duplicate_error_email >> check_error_records 
check_error_records >> format_error_email >> load_final_records >> load_final_email >> update_exprn_dt 
update_exprn_dt >> update_dt_email >> [send_success_email, send_failure_email] >> send_summary_email >> end_task