### =============================================
###
### Script Name: gms_prc_process_runs.py
###
### Description: This script is responsible for managing and executing various
###         pricing processes within the GMS framework.
###
### Version: 1.0
###
### Date: 15-Jun-2025
###
### Author: Abhishek Teli
### Revised by: Hari Nagisetty --Added crosswalk process
###
### ==============================================
import os, string
from google.cloud import bigquery, storage
import pandas as pd
from datetime import datetime
from openpyxl import load_workbook
from openpyxl.styles import PatternFill, Font, Border, Side
from gms_unified_pricing_engine import UnifiedPricingEngine
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat, isnan, when
from pyspark.sql.types import StructType, StructField, StringType, DateType
import gcsfs, time
from google.cloud.exceptions import GoogleCloudError
import logging
import traceback
import re

spark = SparkSession.builder.appName("test").getOrCreate()

class GMSProcessRuns:

    def __init__(self, lob, product, process_name, sub_process, cloning=False, use_overrides=True, use_floors=True, use_bounds=False, **kwargs):
        self.client = bigquery.Client()
        self.storage_client = storage.Client()
        self.lob = lob.lower()
        self.product = product.lower()
        self.process_name = process_name.lower()
        self.sub_process = sub_process.lower()
        self.cloning = cloning
        self.use_overrides = use_overrides
        self.use_floors = use_floors
        self.use_bounds = use_bounds
        self.kwargs = kwargs

        self.upe = UnifiedPricingEngine(lob=self.lob,
                                        product=self.product,
                                        process_name=self.process_name,
                                        sub_process=self.sub_process,
                                        cloning=self.cloning,
                                        use_overrides=self.use_overrides,
                                        use_floors=self.use_floors,
                                        use_bounds=self.use_bounds,
                                        **self.kwargs)


    def update_audit_prcs(self, step, mydict, failed_reason=None):
        """
        Updates the process audit log and process GID based on the step and failure reason.
        If a failure reason is provided, it logs the error message; otherwise, it logs a success message.

        :param step: The step of the process being logged.
        :param mydict: A dictionary containing table names to be formatted into the SQL query.
        :param failed_reason: An optional reason for failure. If provided, it will log the error message.
        """
        if failed_reason != None:
            if hasattr(failed_reason, 'errors') and failed_reason.errors:
                error_msg = failed_reason.errors[0].get("message", str(failed_reason))
            else:
                error_msg = str(failed_reason)
            
            audit_log = self.upe.update_process_audit_log(process_step=step,failed_reason=error_msg)
            audit_query = audit_log.format(**mydict)
            print(f"Process Audit Query - Failure: \n{audit_query}")
            try:
                self.client.query(audit_query).result()
                print(f"Process Audit updated successfully with failure message for step: {step}")
            except Exception as e:
                print(f"Failed to execute Update process audit query: {e}")
                raise Exception(f"Failed to execute Update process audit query: {e}")

            prcs_gid_upd = self.upe.update_process_gid(task_name=step,failed_reason=error_msg)
            prcs_gid_upd_query = prcs_gid_upd.format(**mydict)
            print(f"Process GID Update Query - Failure: \n{prcs_gid_upd_query}")
            try:
                self.client.query(prcs_gid_upd_query).result()
                print(f"Process GID updated successfully with failure message for step: {step}")
            except Exception as e:
                print(f"Failed to execute Update process GID query: {e}")
                raise Exception(f"Failed to execute Update process GID query: {e}")
        else:
            audit_log = self.upe.update_process_audit_log(process_step=step)
            audit_query = audit_log.format(**mydict)
            print(f"Process Audit Query - Success: \n{audit_query}")
            try:
                self.client.query(audit_query).result()
                print(f"Process Audit updated successfully for step: {step}")
            except Exception as e:
                print(f"Failed to execute Update process audit query - Success: {e}")
                raise Exception(f"Failed to execute Update process audit query - Success: {e}")


    def load_audit_prcs(self, step, mydict):
        """
        Loads the process audit log for a specific step and prints the query.
        This is typically used to log the successful completion of a process step.

        :param step: The step of the process being logged.
        :param mydict: A dictionary containing table names to be formatted into the SQL query.
        """
        audit_log = self.upe.generate_process_audit_log(process_step=step)
        audit_query = audit_log.format(**mydict)
        print(f"Process Audit Query - Insert: \n{audit_query}")
        try:
            self.client.query(audit_query).result()
            print(f"Audit process loaded successfully for step: {step}")
            return None
        except Exception as e:
            print(f"Failed to load audit process: {e}")
            raise Exception(f"Failed to load audit process: {e}")


    def load_prcs_gid(self, step, mydict):
        """
        Loads the process GID for a specific step and prints the query.
        This is typically used to log the successful completion of a process step.

        :param step: The step of the process being logged.
        :param mydict: A dictionary containing table names to be formatted into the SQL query.
        """
        prcs_log = self.upe.generate_process_gid(step)
        prcs_query = prcs_log.format(**mydict)
        print(f"Process GID Query - Insert: \n{prcs_query}")
        try:
            self.client.query(prcs_query).result()
            print(f"Process GID loaded successfully for step: {step}")
            return None
        except Exception as e:
            print(f"Failed to load process GID: {e}")
            raise Exception(f"Failed to load process GID: {e}")


    def update_prcs_gid(self, step, mydict):
        """
        Updates the process GID for a specific step and prints the query.
        This is typically used to log the successful completion of a process step.

        :param step: The step of the process being logged.
        :param mydict: A dictionary containing table names to be formatted into the SQL query.
        """
        audit_log = self.upe.update_process_gid(task_name=step)
        audit_query = audit_log.format(**mydict)
        print(f"Process Audit Query - Update: \n{audit_query}")
        try:
            self.client.query(audit_query).result()
            return None
        except Exception as e:
            print(f"Failed to update process GID: {e}")
            raise Exception(f"Failed to update process GID: {e}")
        

    def execute_query(self, query):
        """
        Executes a given SQL query against the BigQuery client.
        This is a generic method to run any SQL query.

        :param query: The SQL query to be executed.
        """
        print(f"Executing Query: \n{query}")
        try:
            self.client.query(query).result()
            print("Query executed successfully.")
        except Exception as e:
            print(f"Failed to execute query: {e}")
            raise Exception(f"Failed to execute query: {e}")

    
    def truncate_table(self, table_name):
        """
        Truncates a specified table in the BigQuery dataset.
        This is typically used to clear the table before loading new data.

        :param table_name: The name of the table to be truncated.
        """
        truncate_query = f"TRUNCATE TABLE `{table_name}`;"
        print(f"Truncate Query: \n{truncate_query}")
        try:
            self.client.query(truncate_query).result()
            print(f"Table {table_name} truncated successfully.")
        except Exception as e:
            print(f"Failed to truncate table {table_name}: {e}")
            raise Exception(f"Failed to truncate table {table_name}: {e}")


    def generate_excel_report(self, env, df, file_name, tmp_path="pricing", gcs_path="pricing"):
        """
        Generates an Excel report of the QC failures or Audit Report found during the pricing process.
        The report is saved to Google Cloud Storage (GCS).
 
        :param env: The environment in which the process is running (e.g., 'dev', 'prod').
        :param df: The DataFrame containing the data to be written to the Excel report.
        :param file_name: The name of the Excel file to be created.
        :param tmp_path: The temporary path where the Excel file will be saved before uploading to GCS.
        :param gcs_path: The path in GCS where the Excel file will be uploaded.

        :returns: True if the report is generated and uploaded successfully, False otherwise.
        """

        try:
            env = env.lower()
            res_df = df
            excel_filename = file_name
            tmp_path = tmp_path
            gcs_path = gcs_path

            # Create the temporary directory if it does not exist
            tmp_dir = f'/tmp/{tmp_path}'
            if not os.path.exists(tmp_dir):
                os.makedirs(tmp_dir)
            
            # Define the local file path for the Excel report
            local_file_path = os.path.join(tmp_dir, excel_filename)
            res_df.to_excel(local_file_path, index=False, engine='openpyxl')

            # Load the workbook and apply styles to the header and borders
            wb = load_workbook(local_file_path)
            ws = wb.active

            header_fill = PatternFill(start_color='007BFF', end_color='007BFF', fill_type='solid')
            border = Border(
                left=Side(style='thin', color='000000'),
                right=Side(style='thin', color='000000'),
                top=Side(style='thin', color='000000'),
                bottom=Side(style='thin', color='000000')
            )

            for cell in ws[1]:
                cell.fill = header_fill
                cell.font = Font(bold=True, color='FFFFFF')
                cell.border = border
            
            for row in ws.iter_rows(min_row=2, max_row=ws.max_row, max_col=ws.max_column):
                for cell in row:
                    cell.border = border

            wb.save(local_file_path)

            # Define the GCS bucket name and file path
            bucket_name = f"fdl-gdp-ae-ent-data-{env}"
            gcs_file_name = f'{gcs_path}/{excel_filename}'
            bucket = self.storage_client.get_bucket(bucket_name)
            blob = bucket.blob(gcs_file_name)
            blob.upload_from_filename(local_file_path)
            print(f"Excel report uploaded to GCS: gs://{bucket_name}/{gcs_file_name}")

            # Clean up the local file after uploading to GCS
            # Commenting out the local file cleanup for easier email attachment (Sep 1, 2025)
            # if os.path.exists(local_file_path):
                # os.remove(local_file_path)
            
            return True
        except Exception as e:
            print(f"Failed to generate or upload Excel report: {e}")
            return False


    def check_qc_failures(self, env, qc_table):
        """
        Checks for quality control (QC) failures in the pricing process.
        If QC failures are found, it generates a report and uploads it to Google Cloud Storage (GCS).

        :param env: The environment in which the process is running (e.g., 'dev', 'prod').
        :param qc_table: The name of the QC table to check for failures.
        """
        env = env.lower()
        qc_table = qc_table

        # Capture the count of records in the QC table where qc_failed_ind is 'Y'
        query = f"""
SELECT
  COUNT(1) AS record_count
FROM
  `{qc_table}`
WHERE
  qc_failed_ind = 'Y'
;
"""
        try:
            results = self.client.query(query).result()
            record_count = [row['record_count'] for row in results][0]
            print(f"Record count in QC table: {record_count}")
        except Exception as e:
            print(f"Error during querying QC table: {e}")
            raise Exception(f"Error during querying QC table: {e}")

        # Check if the QC table has any QC failures
        # If no failures are found, log the information and return
        if record_count == 0:
            print(f"No QC Failures Found: {datetime.today().date()}.")
            return "No QC Failures Found"
        # If failures are found, proceed to generate the report
        else:
            query = f"""
WITH failed_reason AS (
SELECT DISTINCT
  customer_id
  , run_id
  , process_gid
  , CONCAT(pricing_qc, multi_run, overlap_run, hard_locked, future_dated) AS reason
  , COUNT(1) as total_failed
FROM (
  SELECT
    customer_id
    , run_id
    , process_gid
    , COALESCE(pricing_qc_status, '') AS pricing_qc
    , COALESCE(multi_run_status, '') AS multi_run
    , COALESCE(overlap_run_status, '') AS overlap_run
    , COALESCE(hard_locked_status, '') AS hard_locked
    , COALESCE(future_dated_status, '') AS future_dated
  FROM
    `{qc_table}`
  WHERE
    qc_failed_ind = 'Y'
  )
GROUP BY ALL
),
total_recs AS (
  SELECT
    a.customer_id
    , a.run_id
    , a.process_gid
    , COUNT(1) AS total_records
    FROM
      `{qc_table}` a
    GROUP BY ALL
)
SELECT
  a.process_gid AS Process_GID
  , a.customer_id AS Client_ID
  , a.run_id AS Run_ID
  , b.reason AS Failed_Reason
  , b.total_failed AS Total_Failed_Records
  , a.total_records AS Total_Records_Received
FROM
  total_recs a
JOIN
  failed_reason b
ON
  a.process_gid = b.process_gid
  AND a.customer_id = b.customer_id
  AND a.run_id = b.run_id
;"""

        results = self.client.query(query).result()
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)

        # If the dataframe is empty, log an error message and return
        try:
            if len(res_df) != 0:
              print(f"Number of Failed Run_IDs: {len(res_df)}")
        except Exception as e:
            print(f"Error during extracting QC Failures. Please check the query or the QC table. \nError: {e}")
            raise Exception(f"Error during extracting QC Failures: {e}")

        # Define the file_name, temporary path and GCS path for the report
        if self.product == 'ger':
            file_name = f"{self.sub_process.upper()}_QC_Failures_{datetime.today().date()}.xlsx"
        else:
            file_name = f"{self.product[:3].upper()}_{self.sub_process.upper()}_QC_Failures_{datetime.today().date()}.xlsx"

        tmp_path = "algo_files"
        gcs_path = "algo_files"
        # call the generate_excel_report method to create and upload the report
        status = self.generate_excel_report(env, res_df, file_name, tmp_path=tmp_path, gcs_path=gcs_path)
        if status:
            print(f"QC Failures Excel report generated and uploaded successfully to GCS.")
            return "QC Failures Excel report generated and uploaded successfully to GCS."
        else:
            print("QC Failures Excel report generation or upload failed.")
            raise Exception("QC Failures Excel report generation or upload failed.")


    def check_audit_failures(self, env, audit_table, mydict):
        """
        Checks for audit report entries in the pricing process.
        If entries are found, it generates a report and uploads it to Google Cloud Storage (GCS).

        :param env: The environment in which the process is running (e.g., 'dev', 'prod').
        :param audit_table: The name of the audit table to check for entries.
        """
        env = env.lower()
        audit_report_table = audit_table

        # Capture the count of records in the audit table
        query = f"""
SELECT
  count(1) AS record_count
FROM (
  SELECT
    customer_id
  FROM {audit_report_table} aud
  {self.upe.process_gid_join}
    AND aud.process_gid = prcs.process_gid
  WHERE
    aud.load_success = 'FAILED'
);
"""
        audit_query = query.format(**mydict)
        print(f"Audit Failure Check Query: \n{audit_query}")
        results = self.client.query(audit_query).result()
        record_count = [row['record_count'] for row in results][0]
        print(f"Failure Record count in Audit table: {record_count}")
        if record_count != 0:
            print("Generating Audit Report Failures...")
            query = f"""
SELECT
  aud.process_gid
  , aud.customer_id
  , aud.run_id
FROM
  {audit_report_table} aud
{self.upe.process_gid_join}
  AND aud.process_gid = prcs.process_gid
WHERE
  aud.load_success = 'FAILED'
;
"""
            audit_query = query.format(**mydict)
            print(f"Audit Failure Report Generation Query: \n{audit_query}")
            results = self.client.query(audit_query).result()
            rows = [dict(row) for row in results]
            res_df = pd.DataFrame(rows)
            if len(res_df) == 0:
                print("Error during extracting Audit Report Failures. Please check the query or the Audit table.")
                raise Exception("Error during extracting Audit Report Failures. Please check the query or the Audit table.")
        
            # Define the file_name, temporary path and GCS path for the report
            if self.product == 'ger':
                file_name = f"{self.sub_process.upper()}_Pricing_Audit_Failures_{datetime.today().date()}.xlsx"
            else:
                file_name = f"{self.product[:3].upper()}_{self.sub_process.upper()}_Pricing_Audit_Failures_{datetime.today().date()}.xlsx"

            tmp_path = "algo_files"
            gcs_path = "algo_files"
            # call the generate_excel_report method to create and upload the report
            status = self.generate_excel_report(env, res_df, file_name, tmp_path=tmp_path, gcs_path=gcs_path)
            if status:
                print(f"Audit Failures Excel report generated and uploaded successfully to GCS.")
            else:
                print("Audit Failures Excel report generation or upload failed.")
                raise Exception("Audit Failures Excel report generation or upload failed.")

        else:
            print(f"No Audit Report Failures Found: {datetime.today().date()}.")


    def generate_audit_reports(self, env, audit_table, mydict, separate_reports=False):
        """
        Generates audit reports MEDD & Non-MEDD Clients for the current process run
 
        :param env: The environment in which the process is running (e.g., 'dev', 'prod').
        :param audit_table: The name of the audit table to check for entries.
        :param mydict: A dictionary containing table names to be formatted into the SQL query.
        :param separate_reports: Default False. To generate separate reports for MEDD and Non-MEDD clients.
        """

        env = env.lower()
        audit_report_table = audit_table

        if not separate_reports:
            query = f"""
SELECT
  ARRAY_AGG( DISTINCT customer_id ) AS customers
FROM
  {audit_report_table} aud
{self.upe.process_gid_join}
  AND aud.process_gid = prcs.process_gid
WHERE
  aud.load_success = 'SUCCESS'
;
"""
            audit_query = query.format(**mydict)
            print(f"All Customer_IDs Query: \n{audit_query}")
            result = self.client.query(audit_query).to_dataframe()
            row = list(result.customers[0])
            if len(row) == 0:
                print("No customers found in Audit Report Query.")
                if  self.sub_process != 'lp_cmps':
                    raise Exception("No customers found in Audit Report Query.")
                else:
                    # For LP_CMPS: create empty customer_types to prevent NameError
                    customer_types = {
                        "ALL": (None, [])
                    }
            else:
                customer_types = {
                    "ALL": (None, row)
                }

            # Log the number of customers found
            print(f"Total Customers found in Audit Report : {len(customer_types['ALL'][1])}")

        else:
            query = f"""
SELECT
  ARRAY_AGG( DISTINCT IF(medd_client_indicator = 'Y', customer_id, NULL) IGNORE NULLS ) AS medd_customers,
  ARRAY_AGG( DISTINCT IF(medd_client_indicator != 'Y', customer_id, NULL) IGNORE NULLS ) AS non_medd_customers
FROM
  {audit_report_table} aud
{self.upe.process_gid_join}
  AND aud.process_gid = prcs.process_gid
WHERE
  aud.load_success = 'SUCCESS'
;
"""
            audit_query = query.format(**mydict)
            print(f"MEDD & Non-MEDD Customer_IDs Query: \n{audit_query}")
            result = self.client.query(audit_query).to_dataframe()
            medd_cust_list = list(result.medd_customers[0])
            non_medd_cust_list = list(result.non_medd_customers[0])

            customer_types = {
                "MEDD": ("Y", medd_cust_list),
                "Non-MEDD": ("N", non_medd_cust_list)
            }

            if not any(len(customers) > 0 for _, customers in customer_types.values()):
                print("Error during MEDD & Non-MEDD Customer extraction.")
                if self.sub_process != 'lp_cmps':
                    raise Exception("Error during MEDD & Non-MEDD Customer extraction.")
            
            # Log the number of customers found
            print(f"MEDD Customers: {len(customer_types['MEDD'][1])}, Non-MEDD Customers: {len(customer_types['Non-MEDD'][1])}")


        def run_report(report_type, medd_client_indicator, customers):
            """
            Generates an audit report for a specific customer type (MEDD or NON-MEDD).
            
            :param report_type: The type of report to generate (e.g., "MEDD" or "NON_MEDD").
            :param medd_client_indicator: The MEDD client indicator ('Y' or 'N').
            :param customers: The list of customer IDs to include in the report.
            """

            if len(customers) == 0 and medd_client_indicator is not None:
                print(f"Audit Report Not Generated for {report_type} Customers as No customers found to process for the current run...")
                return

            # Log the report generation start
            print(f"Generating {report_type} Customer Audit Report for {len(customers)} customers...")

            if medd_client_indicator is None:
                if self.product == 'ger':
                    file_name = f"{self.sub_process.upper()}_Audit_Report_{datetime.today().date()}.xlsx"
                else:
                    file_name = f"{self.product[:3].upper()}_{self.sub_process.upper()}_Audit_Report_{datetime.today().date()}.xlsx"
            else:
                if self.product == 'ger':
                    file_name = f"{self.sub_process.upper()}_{report_type}_Customer_Audit_Report_{datetime.today().date()}.xlsx"
                else:
                    file_name = f"{self.product[:3].upper()}_{self.sub_process.upper()}_{report_type}_Customer_Audit_Report_{datetime.today().date()}.xlsx"

            query = self.upe.generate_audit_report_agg_data(medd_ind=medd_client_indicator)
            audit_query = query.format(**mydict)
            print(f"{report_type} Customer Audit Report Generation Query: \n{audit_query}")
            results = self.client.query(audit_query).result()
            rows = [dict(row) for row in results]
            res_df = pd.DataFrame(rows)
            
            # Handle empty DataFrame - check if data exists and required column is present
            if len(res_df) == 0 :
                sorted_df = res_df  # Use original empty DataFrame
            else:
                sorted_df = res_df.sort_values(by="MEDD_CLIENT_INDICATOR", ascending=False)

            # If the dataframe is empty, log an error message and raise an exception
            if len(sorted_df) == 0:
                print(f"Error during extracting {report_type} Customer Audit Report. Please check the query or the Audit table.")
                if self.sub_process != 'lp_cmps':
                    raise Exception(f"Error during extracting {report_type} Customer Audit Report. Please check the query or the Audit table.")
            
            tmp_path = "algo_files"
            gcs_path = "algo_files"
            
            # generate the Excel report and upload it to GCS
            status = self.generate_excel_report(env, sorted_df, file_name, tmp_path=tmp_path, gcs_path=gcs_path)
            if status:
                print(f"{report_type} Customer Audit Report generated successfully...")
            else:
                print(f"{report_type} Customer Audit Report generation or upload failed...")
                if self.sub_process != 'lp_cmps':
                    raise Exception(f"{report_type} Customer Audit Report generation or upload failed...")
            
        # Run the report for each customer type
        for report_type, (medd_client_indicator, customers) in customer_types.items():
            run_report(report_type, medd_client_indicator, customers)


    def algo_trigger_process(self, step, prcs_type, mydict):
        """
        Executes a specific process based on the provided step and process type.
        It generates the appropriate SQL query for the process and executes it.
        The process type determines which query to generate, such as for approved pricing or quality control checks.

        :param step: The step of the process being logged.
        :param prcs_type: The type of process to execute, which determines the SQL query to generate.
        :param mydict: A dictionary containing table names to be formatted into the SQL query.
        """
        app_bnds_qry = None 
        
        if self.sub_process in ['lp_cust', 'lp_psot','lp_cmps', 'gpi_ndc']:
            app_qry = self.upe.generate_lp_approved_pricing_query
            qc_qry = self.upe.generate_lp_price_qc_query
        elif self.sub_process in ['cp', 'sf']:
            app_qry = self.upe.generate_cp_approved_pricing_query
            app_bnds_qry = self.upe.generate_cp_approved_bounds_query
            qc_qry = self.upe.generate_cp_price_qc_query
        else:
            app_qry = None
            qc_qry = None
            
        process_funcs = {
        'ins_prcs_gid' : lambda: self.upe.generate_process_gid(step),
        'ins_app_recs' : app_qry,
        'ins_app_bnds_recs' : app_bnds_qry,
        'qc_check' : qc_qry,
        'qc_history': self.upe.populate_algo_qc_hist_query,
        'pricing_generation' : self.upe.generate_pricing_insert_query,
        'pricing_deactivation': self.upe.generate_pricing_deactivate_query,
        'future_pricing_stack': self.upe.generate_future_pricing_stack,
        'pricing_audit_report' : self.upe.generate_audit_report,
        'pricing_history' : self.upe.populate_pricing_history_query,
        'pricing_run_review_tbl' : self.upe.populate_pricing_run_review_query,
        'vcml_reference_insert': self.upe.generate_vcml_reference_insert_query,
        'vcml_reference_update': self.upe.generate_vcml_reference_update_query,
        'vcml_reference_work_update': self.upe.generate_vcml_reference_work_update_query,

        }

        prcs_func = process_funcs[prcs_type]()
        prcs_func_query = prcs_func.format(**mydict)
        print(prcs_func_query)
        try:
            self.client.query(prcs_func_query).result()
            print(f"{prcs_type} query executed successfully.")
        except Exception as e:
            print(f"Failed to execute {prcs_type} query: {e}")
            raise Exception(f"Failed to execute {prcs_type} query: {e}")


    def rxclaim_file_split(self, env, path, tbl_nm, process_name, mydict, prefix='GER'):
        """
        Splits records in a table to create files in GCS bucket location with proper naming convention as required to send to rx claim
 
        :param env: The environment in which the process is running (e.g., 'dev', 'prod').
        :param path: The subfolder in which the file will be created.
        :param tbl_nm: The table from where the files are created.
        :param process_name: The name of the process for which the files are being created. It can be one of these values : CARELON, CAREMARK, TRUECOST or UCL
        :param mydict: A dictionary containing table names to be formatted into the SQL query.
        :param prefix: The prefix to be used in the file naming convention.
        """
        tables = mydict
        date_str = pd.Timestamp.now().strftime('%y%m%d')
        output_path = f"gs://fdl-gdp-ae-ent-cmk-{env}/{env}/caremark/egress/{path}/{datetime.now().date()}/"
        arch_output_path = f"gs://fdl-gdp-ae-ent-data-{env}/{env}/caremark/egress/{path}/archive/{datetime.now().date()}/" 

        process_key = process_name.upper()
        prefix = prefix.upper()
        query = f"""
SELECT
  start_index, end_index, chunk_size, prefix
FROM
  {tables["RXCLAIM FILE SUFFIX DTLS"]}
WHERE
  process_name = '{process_key}'
  AND prefix = '{prefix}'
;"""
        process_details = self.client.query(query).to_dataframe()
        chunk_size = int(process_details['chunk_size'])
        start_index = int(process_details['start_index'])
        end_index = int(process_details['end_index'])
        prefix = process_details['prefix'].to_string(index=False)

        suffix_range = list(string.ascii_uppercase[start_index:end_index])
        total_suffixes = len(suffix_range)

        egress_df = self.client.query(f"select * from {tbl_nm}").to_dataframe()
        sdf = spark.createDataFrame(egress_df)

        for c in sdf.columns:
            egress_df = sdf.withColumn(c, col(c).cast('string'))

        egress_df = egress_df.drop('last')

        df_concat = egress_df.select(concat(*[col(c) for c in egress_df.columns]).alias("all_columns"))
        df = df_concat.toPandas()
        total_rows = len(df)

        total_chunks = (total_rows + chunk_size - 1) // chunk_size
        chunks_assigned = 0
        current_round = 0

        while chunks_assigned < total_chunks:
            used_query = f"""
SELECT
  suffix
FROM
  {tables["RXCLAIM FILE SUFFIX CNTRL"]}
WHERE
  used_date = current_date("America/Chicago")
  AND process_name = '{process_key}'
  AND round = {current_round}
;"""
            used_df = self.client.query(used_query).to_dataframe()
            used_suffixes = set(used_df['suffix'].tolist()) if not used_df.empty else set()

            available_suffixes = [s for s in suffix_range if s not in used_suffixes]

            if not available_suffixes:
                current_round += 1
                continue

            for suffix in available_suffixes:
                if chunks_assigned >= total_chunks:
                    break

                start = chunks_assigned * chunk_size
                end = min(start + chunk_size, total_rows)
                chunk_df = df.iloc[start:end]

                if chunk_df.empty:
                    break
                
                chunk_rows = len(chunk_df)
                filename = f"{prefix}{date_str}{suffix}" 
                filepath = os.path.join(output_path,filename)
                arch_filepath = os.path.join(arch_output_path,filename)
                chunk_df.to_csv(filepath, index=False, header=False)
                chunk_df.to_csv(arch_filepath, index=False, header=False)
                
                insert_query = f"""
INSERT INTO
  {tables["RXCLAIM FILE SUFFIX CNTRL"]}
(
    used_date, suffix, round, process_name
)
VALUES
(
    current_date("America/Chicago"), '{suffix}', {current_round}, '{process_key}'
);
"""
                self.client.query(insert_query).result() 
                
                insert_hist_query = f"""
INSERT INTO
  {tables["RXCLAIM SPLIT FILE HIST"]}
(
    product_name, process_name, source, suffix_control_round, file_name, row_cnt, gcs_file_loc, gcs_arch_file_loc, created_ts
)
VALUES
(
    '{process_key}', '{path}', '{tbl_nm}', {current_round}, '{filename}', {chunk_rows}, '{output_path}', '{arch_output_path}', current_timestamp()
)
"""
                self.client.query(insert_hist_query).result()

                chunks_assigned += 1

class Crosswalk:

    def __init__(self, table_dict, crosswalk_type, process_gid, audit_loader=None, audit_updater=None):
        self.crosswalk_type = crosswalk_type
        self.my_dict = table_dict
        self.sfo = 'scale_factor_old'
        self.sfn = 'scale_factor_new'
        self.process_gid = process_gid
        self.audit_loader = audit_loader  # Function to load audit processes
        self.audit_updater = audit_updater  # Function to update audit processes
        # if crosswalk_type == 'TRU%':
        #     self.sfo = '100'
        #     self.sfn = '100'    

        self.start_queries = [[f"""STEP: CLEAR WORK TEMPLATE TABLE""", f"""Delete from  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where 1=1"""],
        [f"""STEP: INSERT INTO WORK TEMPLATE TABLE FROM WORK TEMPLATE STG TABLE""", f"""INSERT INTO {self.my_dict["GER OPT VCML CHANGE TEMP RW"]} (rownm, change_type_cd, change_type, customer_id, chnl_ind, customer_name, vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new, scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, notes, FILE_NAME, process_gid) SELECT DISTINCT RANK() OVER (ORDER BY vcml_id DESC) AS rownm, NULLIF(change_type_cd,''), NULLIF(change_type,''), NULLIF(customer_id,''), NULLIF(chnl_ind,''), NULLIF(customer_name,''), NULLIF(UPPER(vcml_id),''), NULLIF(base_mac_list_id_old,''), safe_cast(replace({self.sfo}, '%', '') as numeric), NULLIF(base_mac_list_id_new,''), safe_cast(replace({self.sfn}, '%', '') as numeric), SAFE_CAST(process_date as timestamp), NULLIF(floor_ind,''), NULLIF(lp_client,''), NULLIF(clone_vcml,''), NULLIF(notes,''), NULLIF(fle_nme,''), '{self.process_gid}' FROM {self.my_dict["GER OPT VCML CHANGE TEMP STG RO"]}"""],
        [f"""STEP: CLEAR TEMP REJECT TABLE""", f"""DELETE FROM  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  where 1=1"""]]
        
        self.end_queries = [[f"""END STEP 1: INSERT INTO REJECT CONCAT""",f"""INSERT INTO {self.my_dict["GER OPT VCML CHANGE TEMP REJ CONC RW"]}  (rownm, change_type_cd, change_type, customer_id, chnl_ind, customer_name, vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new, scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, notes, file_name, process_gid, rejection_reason, vcml_prefix) SELECT rownm, change_type_cd, change_type, customer_id, chnl_ind, customer_name, vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new, scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, notes, file_name, '{self.process_gid}', STRING_AGG(CONCAT(rejection_reason, ','), ' ' ORDER BY rownm) AS rejection_reason, '{self.crosswalk_type}' from {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20 """],
[f"""END STEP 2: UPDATED PROCESS DATE FOR CHANGE TEMPLATE""",f"""update {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  set PROCESS_DATE= (select cast(min(valid_process_date) as timestamp) from {self.my_dict["GER OPT VALID PROCESS DATES MAC RO"]}  where valid_process_date > current_date) where PROCESS_DATE is not null and PROCESS_DATE not in (select cast(valid_process_date as timestamp) from {self.my_dict["GER OPT VALID PROCESS DATES MAC RO"]}  where valid_process_date > current_date group by valid_process_date)"""],
[f"""END STEP 3: CLEAR WORK STG""",f"""delete from {self.my_dict["GER OPT VCML CHANGE WORK STG RW"]}  where 1=1"""],
[f"""END STEP 4: INSERT INTO WORK STG""",f"""INSERT INTO {self.my_dict["GER OPT VCML CHANGE WORK STG RW"]}  (vcml_reference_work_gid, customer_id, chnl_ind, base_mac_list_id_old, base_mac_list_id_new, vcml_id, scale_factor_old, scale_factor_new, process_date, client_type, rec_effective_date_old, rec_effective_date_new, rec_expiration_date_old, rec_expiration_date_new, rec_curr_ind, rec_add_user, rec_add_ts, rec_chg_user, rec_chg_ts, rec_del_user, rec_del_ts, base_factor, transaction_type_cd, transaction_type_desc, status_flag, etl_processed_timestamp, comments, user_action, floor_ind, brand_generic_cd, customer_name, lp_client, clone_vcml, file_name, process_gid) SELECT * from (SELECT 1, ct.customer_id, ct.chnl_ind, ct.base_mac_list_id_old, ct.base_mac_list_id_new, ct.vcml_id, ROUND(CAST(ct.scale_factor_old AS NUMERIC) / NUMERIC '100.00', 5, 'ROUND_HALF_EVEN'), ROUND(CAST(/* expression of unknown or erroneous type */ ct.scale_factor_new AS NUMERIC) / NUMERIC '100.00', 5, 'ROUND_HALF_EVEN'), CASE WHEN cast(ct.process_date as TIMESTAMP) IS NULL THEN ( SELECT MIN(cast(valid_process_date as TIMESTAMP)) FROM {self.my_dict["GER OPT VALID PROCESS DATES MAC RO"]}  WHERE cast(valid_process_date as TIMESTAMP) > CURRENT_TIMESTAMP() ) ELSE cast(ct.process_date as TIMESTAMP) END, '', DATE(NULL), DATE(NULL), DATE(NULL), DATE(NULL), 'Y', 'ETL_VCML_CHG_REQ_PRC', TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MILLISECOND), 'ETL_VCML_CHG_REQ_PRC', TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MILLISECOND), '', TIMESTAMP(NULL), NULL, ct.change_type_cd, ct.change_type, 'Approved', TIMESTAMP(NULL), ct.notes, '', ct.floor_ind, '', ct.customer_name, ct.lp_client, ct.clone_vcml, file_name, '{self.process_gid}' as process_gid FROM {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  ct WHERE ct.customer_id NOT IN( SELECT rej.customer_id FROM {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  AS rej )) """],
[f"""END STEP 5: UPDATE PROCESS DATE FOR WORK STG""",f"""UPDATE {self.my_dict["GER OPT VCML CHANGE WORK STG RW"]}  SET process_date = ( SELECT DISTINCT CASE WHEN EXTRACT(DAYOFWEEK FROM process_date)=6 THEN ( SELECT DISTINCT CAST(next_valid_date AS timestamp) FROM {self.my_dict["GER OPT VCML CHANGE WORK STG RW"]}  a JOIN ( SELECT distinct valid_process_date, LEAD(valid_process_date) OVER(ORDER BY valid_process_date) AS next_valid_date FROM {self.my_dict["GER OPT VALID PROCESS DATES MAC RO"]} ) b ON CAST(a.process_date AS date) = b.valid_process_date ) END FROM {self.my_dict["GER OPT VCML CHANGE WORK STG RW"]} ) WHERE TRUE"""],
[f"""INSERT INTO FINAL TABLE (REFERENCE WORK)""",f"""INSERT INTO {self.my_dict["GER OPT VCML CHANGE WORK RW"]}  (VCML_Reference_Work_GID, Customer_ID, CHNL_IND, Base_MAC_List_ID_Old, Base_MAC_List_ID_New, VCML_ID, Scale_Factor_Old, Scale_Factor_New, Process_Date, Client_Type, Rec_Effective_Date_Old, Rec_Effective_Date_New, Rec_Expiration_Date_Old, Rec_Expiration_Date_New, Rec_Curr_Ind, Rec_Add_User, Rec_Add_TS, Rec_Chg_User, Rec_Chg_TS, Rec_Del_User, Rec_Del_TS, Base_Factor, Transaction_Type_CD, Transaction_Type_Desc, Status_Flag, ETL_Processed_TimeStamp, Comments, User_Action, Floor_Ind, Brand_Generic_CD, CUSTOMER_NAME, LP_CLIENT, CLONE_VCML, vcml_prefix, file_name, process_gid) SELECT VCML_Reference_Work_GID, Customer_ID, CHNL_IND, Base_MAC_List_ID_Old, Base_MAC_List_ID_New, VCML_ID, Scale_Factor_Old, Scale_Factor_New, Process_Date, Client_Type, Rec_Effective_Date_Old, Rec_Effective_Date_New, Rec_Expiration_Date_Old, Rec_Expiration_Date_New, Rec_Curr_Ind, Rec_Add_User, Rec_Add_TS, Rec_Chg_User, Rec_Chg_TS, Rec_Del_User, Rec_Del_TS, Base_Factor, Transaction_Type_CD, Transaction_Type_Desc, Status_Flag, ETL_Processed_TimeStamp, Comments, User_Action, Floor_Ind, Brand_Generic_CD, CUSTOMER_NAME, LP_CLIENT, CLONE_VCML, '{self.crosswalk_type}', file_name, process_gid FROM {self.my_dict["GER OPT VCML CHANGE WORK STG RW"]} """],
]                           
        self.qc_queries = [[f"""QC-1: NULL CUSTOMER ID - REJECT FILE IF YES """,f"""SELECT COUNT(*) as record_count FROM   {self.my_dict["GER OPT VCML CHANGE TEMP STG RO"]}  WHERE CUSTOMER_ID IS NULL;"""],
[f"""QC-2: NULL CHNL_IND - REJECT RECORDS IF YES """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES, FILE_NAME, 'MISSING CHNL_IND' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE CHNL_IND IS NULL OR CHNL_IND='')"""],
[f"""QC-3: NULL VCML ID- REJECT RECORDS IF YES """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'MISSING VCML_ID' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE VCML_ID IS NULL or VCML_ID='')"""],
[f"""QC-4: NULL CUSTOMER_NAME - REJECT RECORDS IF YES """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'MISSING CUSTOMER_NAME' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE CUSTOMER_NAME IS NULL or CUSTOMER_NAME='')"""],
[f"""QC-5: INVALID OLD SCALE FACTOR """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'Invalid Old Scale Factor' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE (SCALE_FACTOR_OLD is not null) and LENGTH(TRIM(CAST(CAST((SCALE_FACTOR_OLD/100) AS INT) AS STRING))) > 1) """],
[f"""QC-6: INVALID NEW SCALE FACTOR """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'Invalid New Scale Factor' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE (SCALE_FACTOR_NEW is not null) and LENGTH(TRIM(CAST(CAST((SCALE_FACTOR_NEW/100) AS INT) AS STRING))) > 1) """],
[f"""QC-7 : BASE MAC LIST ID CURRENT SHOULD BE {self.crosswalk_type} """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_NEW FORMAT INCORRECT' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where (BASE_MAC_LIST_ID_NEW is not null or BASE_MAC_LIST_ID_NEW<>'') and BASE_MAC_LIST_ID_NEW not like '{self.crosswalk_type}')"""],
[f"""QC-8 : BASE MAC LIST ID OLD SHOULD BE {self.crosswalk_type} """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_OLD FORMAT INCORRECT' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where (BASE_MAC_LIST_ID_OLD is not null or BASE_MAC_LIST_ID_OLD<>'') and BASE_MAC_LIST_ID_OLD not like '{self.crosswalk_type}')"""],
[f"""QC-9 : INVALID LP_CLIENT """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'Invalid values for LP_Client' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where (LP_CLIENT is not null or LP_CLIENT<>'') and UPPER(LP_CLIENT) not in ('Y','N','YES','NO'))"""],
[f"""QC-10 : INVALID LP_CLIENT """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'INVALID CLONE_VCML' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where (CLONE_VCML is not null or CLONE_VCML<>'') and CLONE_VCML not like '{self.crosswalk_type}')"""],
[f"""QC-11 : VCML_ID LENGTH > 10 """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'VCML_ID LENGTH>10' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE LENGTH(VCML_ID)>10"""],
[f"""QC-12 : Transaction Type code validation""",f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'INCORRECT TRANSACTION TYPE' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE (trim(Upper(change_type)) = 'CREATE A NEW VCML' and CHANGE_TYPE_CD<>'3') OR (trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and CHANGE_TYPE_CD<>'2') OR (trim(Upper(change_type)) = 'BASE MAC CHANGE' and CHANGE_TYPE_CD<>'1')"""],
[f"""QC-1 : BASE_MAC_LIST_ID_NEW IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_NEW IS NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'BASE MAC CHANGE' and (BASE_MAC_LIST_ID_NEW is null or BASE_MAC_LIST_ID_NEW=''))"""],
[f"""QC-2 : BASE_MAC_LIST_ID_OLD IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_OLD IS NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'BASE MAC CHANGE' and (BASE_MAC_LIST_ID_OLD is null or BASE_MAC_LIST_ID_OLD=''))"""],
[f"""QC-3 : BASE_MAC_LIST_ID_OLD and BASE_MAC_LIST_ID_NEW ARE SAME """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_OLD AND NEW ARE SAME' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'BASE MAC CHANGE' and (BASE_MAC_LIST_ID_NEW=BASE_MAC_LIST_ID_OLD))"""],
[f"""QC-4 : SCALE_FACTOR_NEW IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'SCALE_FACTOR_NEW IS NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'BASE MAC CHANGE' and (SCALE_FACTOR_NEW is null))"""],
[f"""QC-5 : SCALE_FACTOR_OLD IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'SCALE_FACTOR_OLD IS NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'BASE MAC CHANGE' and (SCALE_FACTOR_OLD is null))"""],
[f"""QC-6 : INVALID VCML_ID """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'INVALID VCML_ID' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'BASE MAC CHANGE' and VCML_ID NOT IN ( SELECT VCML_ID FROM   {self.my_dict["GER OPT VCML REF RO"]}  where rec_curr_ind='Y' GROUP BY VCML_ID))"""],
[f"""QC-7 : FLOOR_IND IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'FLOOR_IND IS NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'BASE MAC CHANGE' and (FLOOR_IND is null or FLOOR_IND=''))"""],
[f"""QC-8 : VCML ID is not created in RxClaim """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'VCML ID is not created in RxClaim' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  TEMPLATE WHERE UPPER(TRIM(TEMPLATE.CHANGE_TYPE)) = 'BASE MAC CHANGE' AND TEMPLATE.VCML_ID IS NOT NULL AND VCML_ID not in (select MAC_LIST_ID from  {self.my_dict["GER OPT BASE MAC LIST RO"]}  group by MAC_LIST_ID having count(*)>10)"""],
[f"""QC-9 : RETIRED BASE MAC """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_OLD OR BASE_MAC_LIST_ID_NEW IS RETIRED' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'BASE MAC CHANGE' and (BASE_MAC_LIST_ID_OLD in (select DISTINCT BASE_MAC_LIST_ID from  {self.my_dict["RETIRED BASE MAC LIST RO"]} ) OR BASE_MAC_LIST_ID_NEW in (select DISTINCT BASE_MAC_LIST_ID from  {self.my_dict["RETIRED BASE MAC LIST RO"]} ) ))"""],
[f"""QC-1 : BASE_MAC_LIST_ID_OLD IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_OLD IS NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and (BASE_MAC_LIST_ID_OLD is null or BASE_MAC_LIST_ID_OLD=''))"""],
[f"""QC-2 : BASE_MAC_LIST_ID_NEW IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_NEW IS NOT NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and (BASE_MAC_LIST_ID_NEW is not null or BASE_MAC_LIST_ID_NEW<>''))"""],
[f"""QC-3 : SCALE_FACTOR_NEW IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'SCALE_FACTOR_NEW IS NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and (SCALE_FACTOR_NEW is null))"""],
[f"""QC-4 : SCALE_FACTOR_OLD IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'SCALE_FACTOR_OLD IS NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and (SCALE_FACTOR_OLD is null))"""],
[f"""QC-5 : INVALID VCML_ID """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'INVALID VCML_ID' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and VCML_ID NOT IN ( SELECT VCML_ID FROM   {self.my_dict["GER OPT VCML REF RO"]}  where rec_curr_ind='Y' GROUP BY VCML_ID))"""],
[f"""QC-6 : FLOOR_IND IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'FLOOR_IND IS NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and (FLOOR_IND is null or FLOOR_IND=''))"""],
[f"""QC-7 : VCML ID is not created in RxClaim """,f"""select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'VCML ID is not created in RxClaim' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  TEMPLATE WHERE UPPER(TRIM(TEMPLATE.CHANGE_TYPE)) = 'SCALE FACTOR CHANGE' AND TEMPLATE.VCML_ID IS NOT NULL AND VCML_ID not in (select MAC_LIST_ID from  {self.my_dict["GER OPT BASE MAC LIST RO"]}  group by MAC_LIST_ID having count(*)>10)"""],
[f"""QC-8 : It is an LP Client """,f"""select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'It is LP Client, Resubmit with correct CLIENT for Scale Factor Change' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and trim(CUSTOMER_ID) in (select distinct customer_id from  {self.my_dict["INCLUSION TABLE RO"]}  where ALGO = 'LP' and rec_curr_ind='Y' AND current_date between Start_Date and End_Date group by customer_id)) AND LP_Client<>'Y' AND CLONE_VCML IS NULL"""],
[f"""QC-9 : BASE_MAC_LIST_ID_OLD Mismatch """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'Base MAC ID Mismatch ' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and (VCML_ID||BASE_MAC_LIST_ID_OLD) not in (select vcml_id||Base_MAC_List_ID from  {self.my_dict["GER OPT VCML REF RO"]}  where rec_curr_ind ='Y' group by  vcml_id,Base_MAC_List_ID)"""],
[f"""QC-10: CUSTOMER_ID Mismatch """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'Customer ID Mismatch ' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and (VCML_ID||CUSTOMER_ID) not in (select vcml_id||CUSTOMER_ID from  {self.my_dict["GER OPT VCML REF RO"]}  where rec_curr_ind ='Y' group by  vcml_id,CUSTOMER_ID)"""],
[f"""QC-11 : RETIRED BASE MAC """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_OLD OR BASE_MAC_LIST_ID_NEW IS RETIRED' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and (BASE_MAC_LIST_ID_OLD in (select DISTINCT BASE_MAC_LIST_ID from  {self.my_dict["RETIRED BASE MAC LIST RO"]} ) OR BASE_MAC_LIST_ID_NEW in (select DISTINCT BASE_MAC_LIST_ID from  {self.my_dict["RETIRED BASE MAC LIST RO"]} ) ))"""],
[f"""QC-12 : INVALID CLONE_VCML """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'INVALID CLONE_VCML' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and CLONE_VCML is not null and CLONE_VCML NOT IN ( SELECT VCML_ID FROM   {self.my_dict["GER OPT VCML REF RO"]}  where rec_curr_ind='Y' GROUP BY VCML_ID))"""],
[f"""QC-13 : CLONE_VCML has less than 10 drugs""",f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'CLONE_VCML HAS LESS THAN 10 DRUGS' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  a JOIN (SELECT MAC_LIST_ID,count(*) as cnt FROM  {self.my_dict["GER OPT BASE MAC LIST RO"]}  where MAC_EXPRN_DT>CURRENT_DATE AND VALID_GPPC='Y' GROUP BY MAC_LIST_ID) b on a.CLONE_VCML = b.MAC_LIST_ID WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'SCALE FACTOR CHANGE' and CLONE_VCML is not null and b.cnt <=10)"""],
[f"""QC-2 : VCML_ID ALREADY EXISTS IN REF TABLE """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'VCML_ID ALREADY EXISTS IN REF TABLE' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and VCML_ID IN ( SELECT VCML_ID FROM  {self.my_dict["GER OPT VCML REF RO"]}  GROUP BY VCML_ID))"""],
[f"""QC-3 : BASE_MAC_LIST_ID_OLD SHOULD NOT EXIST""",f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_OLD SHOULD NOT EXIST' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and (BASE_MAC_LIST_ID_OLD is not null or BASE_MAC_LIST_ID_OLD<>''))"""],
[f"""QC-4 : BASE_MAC_LIST_ID_NEW SHOULD NOT BE NULL """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_NEW CANNOT BE NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and (BASE_MAC_LIST_ID_NEW is null or BASE_MAC_LIST_ID_NEW=''))"""],
[f"""QC-5 : SCALE_FACTOR_OLD IS NOT NULL """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'SCALE_FACTOR_OLD SHOULD NOT EXIST' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and (SCALE_FACTOR_OLD is not null))"""],
[f"""QC-6 : SCALE_FACTOR_NEW IS NULL OR BLANK""",f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'SCALE_FACTOR_NEW CANNOT BE NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and (SCALE_FACTOR_NEW is null))"""],
[f"""QC-7 : FLOOR_IND IS NULL OR BLANK """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'FLOOR_IND CANNOT BE NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and (FLOOR_IND is null or FLOOR_IND=''))"""],
[f"""QC-8 : SCALE_FACTOR_NEW IS LESS THAN 0.5 """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'SCALE FACTOR LESS THAN 0.5' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and Scale_Factor_New<50.0)"""],
[f"""QC-9 : It is an LP Client """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'It is LP Client, Resubmit with correct CLIENT for New VCML' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and trim(CUSTOMER_ID) in (select distinct customer_id from  {self.my_dict["INCLUSION TABLE RO"]}  where ALGO = 'LP' and rec_curr_ind='Y' AND current_date between Start_Date and End_Date group by customer_id)) AND LP_Client<>'Y' AND CLONE_VCML IS NULL"""],
[f"""QC-10 : It is an LP Client, clone_vcml cant be null """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'CLONE_VCML CANNOT BE NULL' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and LP_Client='Y' and (CLONE_VCML is null or CLONE_VCML=''))"""],
[f"""QC-11 : RETIRED BASE MAC """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID_OLD OR BASE_MAC_LIST_ID_NEW IS RETIRED' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and (BASE_MAC_LIST_ID_OLD in (select DISTINCT BASE_MAC_LIST_ID from  {self.my_dict["RETIRED BASE MAC LIST RO"]} ) OR BASE_MAC_LIST_ID_NEW in (select DISTINCT BASE_MAC_LIST_ID from  {self.my_dict["RETIRED BASE MAC LIST RO"]} ) ))"""],
[f"""QC-12 : BASEMAC, CLIENT CODE and SF match with clone VCML """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'BASE_MAC_LIST_ID, SCALE_FACTOR OR CUSTOMER_ID does not match with CLONE_VCML' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and (CLONE_VCML is not null or CLONE_VCML<>'') and BASE_MAC_LIST_ID_NEW <> (select DISTINCT BASE_MAC_LIST_ID from  {self.my_dict["GER OPT VCML REF RO"]}  where VCML_ID=CLONE_VCML and REC_CURR_IND='Y' and rec_expiration_date > current_date) and SCALE_FACTOR_NEW <> (select DISTINCT SCALE_FACTOR from  {self.my_dict["GER OPT VCML REF RO"]}  where VCML_ID=CLONE_VCML and REC_CURR_IND='Y' and rec_expiration_date > current_date) and CUSTOMER_ID <> (select DISTINCT CUSTOMER_ID from  {self.my_dict["GER OPT VCML REF RO"]}  where VCML_ID=CLONE_VCML and REC_CURR_IND='Y' and rec_expiration_date > current_date) )"""],
[f"""QC-13 : INVALID CLONE_VCML """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'INVALID CLONE_VCML' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and CLONE_VCML is not null and CLONE_VCML NOT IN ( SELECT VCML_ID FROM   {self.my_dict["GER OPT VCML REF RO"]}  where rec_curr_ind='Y' GROUP BY VCML_ID))"""],
[f"""QC-14 : VCML_ID Already exist in IRX """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'VCML_ID ALREADY EXIST IN CARELON_Irx DATABASE' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and VCML_ID IN ( SELECT VCML_ID FROM   {self.my_dict["GER OPT VCML REF RO"]}  GROUP BY VCML_ID union distinct SELECT BASE_MAC_LIST_ID FROM   {self.my_dict["GER OPT VCML REF RO"]}  GROUP BY BASE_MAC_LIST_ID))"""],
[f"""QC-15 : CLONE_VCML has less than 10 drugs""",f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'CLONE_VCML HAS LESS THAN 10 DRUGS' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  a JOIN (SELECT MAC_LIST_ID,count(*) as cnt FROM  {self.my_dict["GER OPT BASE MAC LIST RO"]}   where MAC_EXPRN_DT>CURRENT_DATE AND VALID_GPPC='Y' GROUP BY MAC_LIST_ID) b on a.CLONE_VCML = b.MAC_LIST_ID WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'CREATE A NEW VCML' and CLONE_VCML is not null and b.cnt <=10)"""],
[f"""QC-1 : INVALID VCML_ID - DOESNT EXIST IN IN REF TABLE """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'INVALID VCML_ID DOES NOT EXIST IN REF TABLE' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'VCML Deactivation' and TRIM(UPPER(VCML_ID))<>'ALL' and VCML_ID NOT IN ( SELECT VCML_ID FROM   {self.my_dict["GER OPT VCML REF RO"]}  where rec_curr_ind='Y' GROUP BY VCML_ID))"""],
[f"""QC-2 : INVALID VALUE FOR VCML_ID""",f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'INVALID VALUE FOR VCML_ID' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'VCML Deactivation' AND (VCML_ID not like '{self.crosswalk_type}' AND  TRIM(UPPER(VCML_ID))<>'ALL'))"""],
[f"""QC-1 : INVALID VCML_ID - VCML_ID IS NEVER CREATED BEFORE TO REACTIVATE """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'INVALID VCML_ID - VCML_ID does not exist' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'Reactivate VCML' and TRIM(UPPER(VCML_ID))<>'ALL' and VCML_ID NOT IN ( SELECT VCML_ID FROM   {self.my_dict["GER OPT VCML REF RO"]}  GROUP BY VCML_ID))"""],
[f"""QC-2 : VCML_ID IS ALREADY ACTIVE IN REFERENCE TABLE """,f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES ,FILE_NAME, 'VCML_ID IS ALREADY ACTIVE IN REFERENCE TABLE' AS REJECTION_REASON, '{self.process_gid}' as process_gid FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  where trim(Upper(change_type)) = 'Reactivate VCML' and TRIM(UPPER(VCML_ID))<>'ALL' and VCML_ID IN ( SELECT VCML_ID FROM   {self.my_dict["GER OPT VCML REF RO"]}  where rec_curr_ind='Y' GROUP BY VCML_ID)) and ROWNM not in (select distinct ROWNM from  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]} )"""]]
        #[[f"""QC-2: NULL CHNL_IND - REJECT RECORDS IF YES""", f"""INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]}  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES, FILE_NAME, 'MISSING CHNL_IND' AS REJECTION_REASON FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE CHNL_IND IS NULL OR CHNL_IND='')"""]]
        self.entire_file_fail_qc_queries = [[f"""NULL CUSTOMER ID FOUND - REJECTING FILE """,f"""INSERT INTO {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]} SELECT ROWNM, CHANGE_TYPE_CD, CHANGE_TYPE, CUSTOMER_ID, CHNL_IND, CUSTOMER_NAME, VCML_ID, BASE_MAC_LIST_ID_OLD, SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW, SCALE_FACTOR_NEW, PROCESS_DATE, FLOOR_IND, LP_CLIENT, CLONE_VCML, NOTES, FILE_NAME, 'CUSTOMER_ID IS NULL INSTANCE FOUND' AS REJECTION_REASON FROM {self.my_dict["GER OPT VCML CHANGE TEMP RW"]} WHERE 1 = 1;"""]]
    #define dict with query detail, query, 
    ### for now make these hardcoded, but later one, we can create a function that will create the dict on what type it is
    ###when you try to make blank queries modify the qc_query function to not run it if its a blank query or something idk
    #add functions here

    ###can lowkey may the run qc query more error handling by adding a second select part (would only need the error name right??) to print count + (after) add to audit as well
    

    def run_qc_query(self, query_details, qc_query):
            client = bigquery.Client()

            logging.info("********************************************************************************************************************")
            logging.info(f"""{query_details}""")
            query = f"""
                {qc_query}
                """
            try:
                query_job = client.query(query).result()
                print(query_details)
                print(query)
            except GoogleCloudError as e:
                error_msg = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
                # print(f"""QUERY FAILED ON {query_details}. HAULTING PROCESS DUE TO {str(e)}!!!""")
                logging.error(f"""QUERY FAILED ON {query_details}. HAULTING PROCESS DUE TO {str(e)}!!!""")
                raise
                
    def run_query(self, query_details, qc_query):
            client = bigquery.Client()

            logging.info("********************************************************************************************************************")
            logging.info(f"""{query_details}""")
            query = f"""
                {qc_query}
                """
            print(query_details)
            print(query)
            try:
                query_job = client.query(query).result()
            except GoogleCloudError as e:
                error_msg = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
                # print(f"""QUERY FAILED ON {query_details}. HAULTING PROCESS DUE TO {str(e)}!!!""")
                logging.error(f"""QUERY FAILED ON {query_details}. HAULTING PROCESS DUE TO {str(e)}!!!""")
                raise
    
    def return_query_count(self, query_details, qc_query):
            client = bigquery.Client()

            logging.info("********************************************************************************************************************")
            logging.info(f"""{query_details}""")
            query = f"""
                {qc_query}
                """
            print(query_details)
            print(query)
            
            try:
                results = client.query(query).result()
                record_count = [row['record_count'] for row in results][0]
                return record_count
            except GoogleCloudError as e:
                error_msg = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
                # print(f"""QUERY FAILED ON {query_details}. HAULTING PROCESS DUE TO {str(e)}!!!""")
                logging.error(f"""QUERY FAILED ON {query_details}. HAULTING PROCESS DUE TO {str(e)}!!!""")
                raise


    def run_crosswalk_process(self):
        """
        Orchestrates the execution of the Crosswalk process.
        This method handles the complete crosswalk workflow including audit logging.
        """
        step_name = f"RUNNING_CROSSWALK_PROCESS_{self.crosswalk_type.upper()}"
        
        # Log the start of the crosswalk process
        if self.audit_loader:
            self.audit_loader(step_name, self.my_dict)

        try:
            # Execute the core crosswalk process
            self.crosswalk_process()
            
            # Log success
            if self.audit_updater:
                self.audit_updater(step_name, self.my_dict)
            
            print(f"Crosswalk process for type '{self.crosswalk_type}' completed successfully.")
            return True

        except Exception as e:
            # Log failure
            if self.audit_updater:
                self.audit_updater(step_name, self.my_dict, failed_reason=e)
            
            print(f"Crosswalk process for type '{self.crosswalk_type}' failed: {e}")
            raise  # Re-raise the exception to propagate the failure

    def crosswalk_process(self):
        """
        Core crosswalk process execution - handles the actual SQL operations.
        This method is called by run_crosswalk_process for the main workflow.
        """
        # self.run_qc_query(self, """"/* QC-2: NULL CHNL_IND - REJECT RECORDS IF YES */"}""","""{"INSERT INTO  {self.my_dict["GER OPT VCML CHANGE TEMP REJ RW"]  select ROWNM,CHANGE_TYPE_CD,CHANGE_TYPE,CUSTOMER_ID, CHNL_IND,CUSTOMER_NAME,VCML_ID,BASE_MAC_LIST_ID_OLD,SCALE_FACTOR_OLD, BASE_MAC_LIST_ID_NEW,SCALE_FACTOR_NEW ,PROCESS_DATE ,FLOOR_IND ,LP_CLIENT,CLONE_VCML, NOTES, FILE_NAME, 'MISSING CHNL_IND' AS REJECTION_REASON FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE ROWNM IN (SELECT DISTINCT ROWNM FROM  {self.my_dict["GER OPT VCML CHANGE TEMP RW"]}  WHERE CHNL_IND IS NULL OR CHNL_IND='')"}""")

        for i in range(len(self.start_queries)):
            self.run_query(self.start_queries[i][0], self.start_queries[i][1])
        
        # results = client.query(query).result()

        # this hooks up to first check - if any null customer clients, fail the entire file
        if self.return_query_count(self.qc_queries[0][0], self.qc_queries[0][1]) > 0:
            self.run_qc_query(self.entire_file_fail_qc_queries[0][0], self.entire_file_fail_qc_queries[0][1])
        
        # Qc not needed for TRU
        for i in range(len(self.qc_queries)):
            if self.qc_queries[i][0] == f"""QC-10 : It is an LP Client, clone_vcml cant be null """ and self.crosswalk_type=="TRU%":
                continue
                 
            self.run_qc_query(self.qc_queries[i][0], self.qc_queries[i][1])

        for i in range(len(self.end_queries)):
            self.run_query(self.end_queries[i][0], self.end_queries[i][1])



            