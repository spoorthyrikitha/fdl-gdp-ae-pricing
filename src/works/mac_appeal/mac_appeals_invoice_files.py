# +
### ==================================================
###
### Script Name: MAC APPEALS BQ TO STAGING
###
### Description: load mac appeals to staging table
###
### Version: 1.0
###
### Date: 29-Oct-2025
###
### Author: Abhishek Teli
###
### ==============================================


import os
import sys
import pyspark
from google.cloud import bigquery, storage
from pyspark import SparkContext
sc = SparkContext.getOrCreate()
from datetime import datetime
import mimetypes
import time

# Content-Type mapping for common file extensions
CONTENT_TYPE_MAP = {
    '.pdf': 'application/pdf',
    '.png': 'image/png',
    '.jpg': 'image/jpeg',
    '.jpeg': 'image/jpeg',
    '.doc': 'application/msword',
    '.docx': 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
    '.xls': 'application/vnd.ms-excel',
    '.xlsx': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    '.txt': 'text/plain',
    '.html': 'text/html',
    '.xml': 'application/xml',
    '.zip': 'application/zip',
    '.rar': 'application/x-rar-compressed',
    '.tiff': 'image/tiff'
}

import pandas as pd
pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth',5000)
pd.options.display.float_format = '{:.2f}'.format



if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')

else:
    os.chdir("/home/aboorva_sathishkumar/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/algo")
    sys.path.insert(0, '../../dataprocessing')
    os.environ['PYSPARK_SUBMIT_ARGS']="--master   yarn   --deploy-mode   client   --conf   spark.driver.memory=8g   --conf   spark.executor.extraClassPath=./   --conf   spark.port.maxRetries=100   --conf   spark.shuffle.service.enabled=true   --conf   spark.dynamicAllocation.minExecutors=10   --conf   spark.dynamicAllocation.initialExecutors=10   --conf   spark.dynamicAllocation.maxExecutors=100   --conf   spark.dynamicAllocation.executorIdleTimeout=400s   --conf   spark.dynamicAllocation.enabled=true   --name   PySpark-ETL-Template-Test   --executor-memory   8g   --executor-cores   8   --files   /home/c109510/workStation/Spark_Home/conf/hive-site.xml   --jars /home/user_uat/workStation/PyFrameWork/development/src/jars/snowflake-jdbc-3.13.2.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-snowflake_2.11-2.8.5-spark_2.3.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/terajdbc4.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-bigquery-latest.jar   pyspark-shell "


from analyticProcUtil import AnalyticProcessor,FDPAnalyzer    
from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
from pandasUtil import pandasOps
from pysparkUtil import pysparkOps
from xlsxUtil import xlsxOps
from teradataUtil import teradataOps
from helperUtil import helperOps
from rdbmsUtil import rdbmsOps
import logging
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
from openpyxl.styles import Font, Alignment, Border, Side, PatternFill
from openpyxl import load_workbook

conf=fdpPySparkConfig()
ops=fdpPySparkOps()
ops.startOps(conf)
pdOps=pandasOps()  
pyOps=pysparkOps()
xOps=xlsxOps()
teraOps=teradataOps()
hpOps=helperOps()
dbOps=rdbmsOps()

hiveContext = ops.getHiveContext()
sc = ops.getSparkContext()


if os.path.exists('libs.zip'):
    sc.addPyFile("libs.zip")
    sys.path.insert(0, 'libs.zip')
else:
    sys.path.insert(0, '../../libs')


if os.path.exists('works.zip'):
    sc.addPyFile("works.zip")
    sys.path.insert(0, 'works.zip')


if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
else:
    sys.path.insert(0, '../../conf/sndbx')


def DataFrameToHiveTBWithPartition(myWriteDB,myWriteTB,needToDrop, partition,tempViewDB,tempDumpDB):
    if (needToDrop == "Yes"):
        HiveDDL=pyOps.DataFrameToHiveDDL(myWriteDB,partition,tempViewDB,tempDumpDB,myWriteTB )
        # Do not need to recreate the table
        print(HiveDDL)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print ("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").partitionBy(partition).format("HIVE").saveAsTable(myWriteTB)

def DataFrameToHiveTB(myWriteDB,myWriteTB,needToDrop,tempViewDB, tempDumpDB):
    if (needToDrop == "Yes"):
        HiveDDL=pyOps.DataFrameToHiveDDL(myWriteDB,"NoPartition",tempViewDB,tempDumpDB,myWriteTB )
        # Do not need to recreate the table
        print(HiveDDL)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print ("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").format("HIVE").saveAsTable(myWriteTB)


def get_environment_from_service_account():
    """
    Auto-detect environment from service account when running on cluster
    Queries GCP metadata server to get service account, then extracts env from domain
    
    Expected SA format: xxx@anbc-{env}-fdl-gdp-ae.iam.gserviceaccount.com
    - gcent-fdl-gdp-ae-onppp@anbc-prod-fdl-gdp-ae.iam.gserviceaccount.com → prod
    - gcent-fdl-gdp-ae-onppq@anbc-test-fdl-gdp-ae.iam.gserviceaccount.com → test
    - gcent-fdl-gdp-ae-onppd@anbc-dev-fdl-gdp-ae.iam.gserviceaccount.com → dev
    
    Returns:
        str: Environment name (dev/test/prod)
    """
    import re
    import requests
    
    try:
        # Query GCP metadata server for service account
        metadata_url = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email"
        headers = {"Metadata-Flavor": "Google"}
        
        response = requests.get(metadata_url, headers=headers, timeout=2)
        
        if response.status_code == 200:
            service_account = response.text.strip()
            print(f"✓ Service Account: {service_account}")
            
            # Extract environment from domain: @anbc-{env}-fdl-gdp-ae
            match = re.search(r'@anbc-(dev|test|prod)-', service_account.lower())
            if match:
                env = match.group(1)
                print(f"✓ Auto-detected environment: {env}")
                return env
            else:
                print(f"⚠ Could not extract environment from service account: {service_account}")
        else:
            print(f"⚠ Failed to get service account from metadata server (status: {response.status_code})")
    
    except Exception as e:
        print(f"⚠ Error querying metadata server: {e}")
        print(f"  This is normal if running locally (not on cluster)")
    
    # Default fallback
    print(f"⚠ Defaulting to environment: dev")
    return 'dev'



class mac_appeals_invoice_files(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("MAC Appeals BQ to Staging - processData ....")
        print("Target DB info:{} ".format(self.sysConf.targetDB))
        print("Classname info:{} ".format(self.__class__.__name__))
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** Start time: {} ******************************".format(current_time))
        return_from_main = 'success'
        import traceback
        import re
        import os
        try:
            from google.cloud import bigquery
            from google.cloud import storage
            from io import BytesIO, StringIO
            import pandas as pd
            from pyspark.sql.functions import col, lit
            import json
            from datetime import datetime, tzinfo
            import string
            from datetime import date
            
            # Line 201-208: Replace the simple print with full download logic

            # ============================================
            # PRINT MY_DICT FOR DEBUGGING
            # ============================================
            print("\n" + "="*80)
            print("METADATA CONFIGURATION")
            print("="*80)
            print(f"my_dict keys: {list(self.my_dict.keys())}")
            print("="*80)
            
            # ============================================
            # EXTRACT TABLE REFERENCES FROM METADATA
            # ============================================
            staging_table = self.my_dict.get("STAGING TABLE")
            pass_keys_table = self.my_dict.get("PASS KEYS TABLE")
            temp_invoice_table = self.my_dict.get("TEMP INVOICE FILES")
            invoice_hist_table = self.my_dict.get("INVOICE FILES HIST")
            
            if not staging_table:
                raise ValueError("STAGING_TABLE not found in metadata (my_dict)")
            if not pass_keys_table:
                raise ValueError("PASS_KEYS_TABLE not found in metadata (my_dict)")
            if not temp_invoice_table:
                raise ValueError("TEMP INVOICE FILES table not found in metadata (my_dict)")
            if not invoice_hist_table:
                raise ValueError("INVOICE FILES HIST table not found in metadata (my_dict)")
            
            print(f"\n✓ Staging Table: {staging_table}")
            print(f"✓ Pass Keys Table: {pass_keys_table}")
            print(f"✓ Temp Invoice Table: {temp_invoice_table}")
            print(f"✓ Invoice Files Hist Table: {invoice_hist_table}")
            
            # ============================================
            # ENVIRONMENT DETECTION
            # ============================================
            env = get_environment_from_service_account()
            print(f"\nEnvironment (auto-detected): {env}")
            
            # ============================================
            # GCS BUCKET CONFIGURATION
            # ============================================
            gcs_buckets = {
                'dev': 'gs://fdl-gdp-ae-ent-cmk-dev/macappeal/invoicefiles/',
                'test': 'gs://fdl-gdp-ae-ent-cmk-test/macappeal/invoicefiles/',
                'prod': 'gs://fdl-gdp-ae-ent-cmk-prod/macappeal/invoicefiles/'
            }
            gcs_bucket_path = gcs_buckets.get(env.lower(), gcs_buckets['dev'])
            print(f"✓ GCS Bucket: {gcs_bucket_path}")
            
            # ============================================
            # SQL SERVER CONFIGURATION
            # ============================================
            sql_server_config = {
                'host': '10.217.160.195',       # Working IP from temp script
                'port': 6795,                    # Correct port
                'database': 'PharmacyPortal'     # Correct database
            }
            smb_base_path = r'\\shea-x400s01.corp.cvscaremark.com\medd_web\Prod\BC\macappeal'  # Correct SMB path
            
            print(f"\n✓ SQL Server: {sql_server_config['host']}")
            print(f"✓ SMB Base Path: {smb_base_path}")
            
            # ============================================
            # INITIALIZE BIGQUERY CLIENT
            # ============================================
            print("\n" + "="*80)
            print("INITIALIZING BIGQUERY CLIENT")
            print("="*80)
            bq_client = bigquery.Client()
            print("✓ BigQuery client initialized")
            
            # ============================================
            # GET CREDENTIALS FROM PASS KEYS TABLE
            # ============================================
            print("\n" + "="*80)
            print("RETRIEVING CREDENTIALS FROM PASS KEYS TABLE")
            print("="*80)
            
            # Get SQL Server credentials
            sql_creds_query = f"""
                SELECT user, pass_key
                FROM `{pass_keys_table}`
                WHERE env = 'sql_server'
                LIMIT 1
            """
            print(f"Query: {sql_creds_query}")
            sql_creds_result = bq_client.query(sql_creds_query).result()
            sql_creds = None
            for row in sql_creds_result:
                sql_creds = {'user': row['user'], 'password': row['pass_key']}
                break
            
            if not sql_creds:
                raise ValueError("SQL Server credentials not found in pass_keys_table")
            print(f"✓ SQL Server User: {sql_creds['user']}")
            
            # Get SMB credentials
            smb_creds_query = f"""
                SELECT user, pass_key
                FROM `{pass_keys_table}`
                WHERE env = 'smb'
                LIMIT 1
            """
            print(f"Query: {smb_creds_query}")
            smb_creds_result = bq_client.query(smb_creds_query).result()
            smb_creds = None
            for row in smb_creds_result:
                smb_creds = {'user': row['user'], 'password': row['pass_key']}
                break
            
            if not smb_creds:
                raise ValueError("SMB credentials not found in pass_keys_table")
            print(f"✓ SMB User: {smb_creds['user']}")
            
            # ============================================
            # CHECK REQUIRED LIBRARIES
            # ============================================
            print("\n" + "="*80)
            print("CHECKING REQUIRED LIBRARIES")
            print("="*80)
            try:
                import pymssql
                print("✓ pymssql imported")
            except ImportError:
                raise ImportError(
                    "pymssql not installed!\n"
                    "Please install using cluster init script or manually:\n"
                    "  sudo apt-get update\n"
                    "  sudo apt-get install -y freetds-dev freetds-bin\n"
                    "  pip install pymssql"
                )
            
            try:
                import smbclient
                from smbclient import register_session
                print("✓ smbclient imported")
            except ImportError:
                raise ImportError(
                    "smbprotocol not installed!\n"
                    "Please install: pip install smbprotocol"
                )
            
            # ============================================
            # CONFIGURE SMB SESSION
            # ============================================
            print("\n" + "="*80)
            print("CONFIGURING SMB SESSION")
            print("="*80)
            # Configure SMB client with credentials
            smbclient.ClientConfig(
                username=smb_creds['user'],
                password=smb_creds['password']
            )
            print("✓ SMB client configured")
            
            # ============================================
            # GET APPEAL IDS FROM STAGING TABLE
            # ============================================
            print("\n" + "="*80)
            print("STEP 1: GET APPEAL IDS FROM STAGING TABLE")
            print("="*80)
            appeals_query = f"""
                SELECT DISTINCT appeal_id
                FROM `{staging_table}`
                ORDER BY appeal_id
            """
            print(f"Query: {appeals_query[:100]}...")
            appeals_result = bq_client.query(appeals_query).result()
            
            appeal_ids = [row['appeal_id'] for row in appeals_result]
            print(f"✓ Found {len(appeal_ids)} appeals in staging table")
            if len(appeal_ids) > 0:
                print(f"  Sample IDs: {appeal_ids[:5]}")
            
            if len(appeal_ids) == 0:
                print("\n⚠ No appeals found in staging table - nothing to process")
                return_from_main = 'success - no data'
                return return_from_main
            
            # ============================================
            # CONNECT TO SQL SERVER
            # ============================================
            print("\n" + "="*80)
            print("STEP 2: CONNECT TO SQL SERVER")
            print("="*80)
            conn = pymssql.connect(
                server=sql_server_config['host'],
                port=sql_server_config['port'],
                user=sql_creds['user'],
                password=sql_creds['password'],
                database=sql_server_config['database']
            )
            cursor = conn.cursor(as_dict=True)
            print(f"✓ Connected to SQL Server: {sql_server_config['host']}")
            
            # ============================================
            # QUERY SQL SERVER FOR INVOICE FILE PATHS
            # ============================================
            print("\n" + "="*80)
            print("STEP 3: QUERY INVOICE FILE PATHS FROM SQL SERVER")
            print("="*80)
            
            # Build IN clause for appeal_ids
            appeal_ids_str = ','.join([str(aid) for aid in appeal_ids])
            
            sql_query = f"""
                SELECT 
                    a.MacAppealID as appeal_id,
                    a.filepath as file_path
                FROM PharmacyPortal.dbo.MACAppealInvoiceDoc a 
                JOIN PharmacyPortal.dbo.MACAppeal b 
                    ON a.macappealid = b.macappealid 
                WHERE a.isActive = 1 
                    AND a.MacAppealID IN ({appeal_ids_str})
                    AND a.FilePath IS NOT NULL
                    AND a.FilePath != ''
                ORDER BY a.datemodified ASC
            """
            
            print(f"Executing SQL query for {len(appeal_ids)} appeals...")
            cursor.execute(sql_query)
            invoice_records = cursor.fetchall()
            
            print(f"✓ Found {len(invoice_records)} invoice file records in SQL Server")
            if len(invoice_records) > 0:
                print(f"  Sample: appeal_id={invoice_records[0]['appeal_id']}, file_path={invoice_records[0]['file_path']}")
            
            # ============================================
            # DOWNLOAD FILES AND UPLOAD TO GCS
            # ============================================
            print("\n" + "="*80)
            print("STEP 4: DOWNLOAD FROM SMB AND UPLOAD TO GCS")
            print("="*80)
            
            storage_client = storage.Client()
            gcs_bucket_name = gcs_bucket_path.replace('gs://', '').split('/')[0]
            bucket = storage_client.bucket(gcs_bucket_name)
            
            success_count = 0
            error_count = 0
            skipped_count = 0
            skipped_exists_count = 0
            
            # Track per-file upload status for temp table reporting
            # Key: index into invoice_records, Value: 'success' | 'skipped' | 'exists' | 'failed'
            file_upload_status = {}
            # Track per-file failure reason (short description) for diagnostics
            # Key: index into invoice_records, Value: short reason string or None
            file_failure_reason = {}
            
            MAX_RETRIES = 3  # Retry up to 3 times for transient SMB/network failures
            
            # Non-retryable errors — fail immediately instead of wasting time on retries
            NON_RETRYABLE = (FileNotFoundError, PermissionError)
            
            def classify_failure_reason(error):
                """Classify an exception into a short, human-readable failure reason."""
                err_type = type(error).__name__
                err_msg = str(error).lower()
                if isinstance(error, FileNotFoundError):
                    return "file_not_found"
                elif isinstance(error, PermissionError):
                    return "permission_denied"
                elif isinstance(error, ConnectionError) or "connection" in err_msg:
                    return "connection_error"
                elif isinstance(error, TimeoutError) or "timeout" in err_msg or "timed out" in err_msg:
                    return "network_timeout"
                elif "smb" in err_msg or "smbprotocol" in err_type.lower():
                    return "smb_error"
                elif "storage" in err_msg or "gcs" in err_msg or "upload" in err_msg:
                    return "gcs_upload_error"
                elif isinstance(error, OSError) or "errno" in err_msg:
                    return "os_error"
                elif isinstance(error, IOError):
                    return "io_error"
                else:
                    return f"unknown_error:{err_type}"
            
            for idx, record in enumerate(invoice_records, 1):
                appeal_id = record['appeal_id']
                file_path = record['file_path']
                
                if not file_path:
                    print(f"  [{idx}/{len(invoice_records)}] Appeal {appeal_id}: No file path - SKIPPED")
                    skipped_count += 1
                    file_upload_status[idx - 1] = 'skipped'
                    file_failure_reason[idx - 1] = 'empty_file_path'
                    continue
                
                try:
                    # Prepare GCS path - upload directly to appeal folder (not /files/ subfolder)
                    file_name = os.path.basename(file_path)
                    gcs_path = f"macappeal/invoicefiles/{appeal_id}/files/{file_name}"
                    blob = bucket.blob(gcs_path)
                    
                    # Check if file already exists in GCS
                    if blob.exists():
                        skipped_exists_count += 1
                        file_upload_status[idx - 1] = 'exists'
                        if idx % 10 == 0 or idx == len(invoice_records):
                            print(f"  Progress: {idx}/{len(invoice_records)} processed ({success_count} success, {error_count} errors, {skipped_count} skipped, {skipped_exists_count} already exist)")
                        continue
                    
                    # Normalize file path (remove leading/trailing slashes, handle Windows paths)
                    normalized_path = file_path.replace('/', '\\').strip('\\').strip('/')
                    smb_path = f"{smb_base_path}\\{normalized_path}"
                    
                    # Retry loop for SMB download + GCS upload
                    uploaded = False
                    last_error = None
                    for attempt in range(1, MAX_RETRIES + 1):
                        try:
                            # Download from SMB
                            with smbclient.open_file(smb_path, mode='rb') as smb_file:
                                file_content = smb_file.read()
                            
                            # Determine Content-Type based on file extension
                            content_type, _ = mimetypes.guess_type(file_name)
                            if not content_type:
                                # Use module-level constant for fallback mapping
                                file_ext = os.path.splitext(file_name)[1].lower()
                                content_type = CONTENT_TYPE_MAP.get(file_ext, 'application/octet-stream')
                            
                            # Upload to GCS with explicit Content-Type
                            blob.upload_from_string(file_content, content_type=content_type)
                            uploaded = True
                            print(f"  [{idx}/{len(invoice_records)}] Appeal {appeal_id}: ✓ Uploaded {file_name} to GCS ({content_type})")
                            break  # Success — exit retry loop
                        
                        except NON_RETRYABLE as nr_err:
                            # Permanent failure — do not retry
                            last_error = nr_err
                            print(f"  [{idx}/{len(invoice_records)}] Appeal {appeal_id}: NON-RETRYABLE ERROR (attempt {attempt}) - {type(nr_err).__name__}: {str(nr_err)[:100]}")
                            break
                        
                        except Exception as retry_err:
                            last_error = retry_err
                            if attempt < MAX_RETRIES:
                                backoff_secs = 2 ** attempt  # 2s, 4s, 8s
                                print(f"  [{idx}/{len(invoice_records)}] Appeal {appeal_id}: Attempt {attempt}/{MAX_RETRIES} failed - {str(retry_err)[:80]}. Retrying in {backoff_secs}s...")
                                time.sleep(backoff_secs)
                            else:
                                print(f"  [{idx}/{len(invoice_records)}] Appeal {appeal_id}: FAILED after {MAX_RETRIES} attempts - {str(retry_err)[:100]}")
                    
                    if uploaded:
                        success_count += 1
                        file_upload_status[idx - 1] = 'success'
                        file_failure_reason[idx - 1] = None
                    else:
                        error_count += 1
                        file_upload_status[idx - 1] = 'failed'
                        file_failure_reason[idx - 1] = classify_failure_reason(last_error) if last_error else 'unknown_error'
                    
                    if idx % 10 == 0 or idx == len(invoice_records):
                        print(f"  Progress: {idx}/{len(invoice_records)} processed ({success_count} success, {error_count} errors, {skipped_count} skipped, {skipped_exists_count} already exist)")
                
                except Exception as e:
                    print(f"  [{idx}/{len(invoice_records)}] Appeal {appeal_id}: UNEXPECTED ERROR - {str(e)[:100]}")
                    error_count += 1
                    file_upload_status[idx - 1] = 'failed'
                    file_failure_reason[idx - 1] = classify_failure_reason(e)
            
            # ============================================
            # WRITE RESULTS TO TEMP TABLE
            # ============================================
            print("\n" + "="*80)
            print("STEP 5: WRITE RESULTS TO TEMP TABLE")
            print("="*80)
            
            # Prepare DataFrame with results including per-file upload status
            results_data = []
            for rec_idx, record in enumerate(invoice_records):
                appeal_id = record['appeal_id']
                file_path = record['file_path']
                file_name = os.path.basename(file_path) if file_path else None
                gcs_uri = f"{gcs_bucket_path}{appeal_id}/files/{file_name}" if file_name else None
                status = file_upload_status.get(rec_idx, 'unknown')
                reason = file_failure_reason.get(rec_idx, None)
                
                results_data.append({
                    'appeal_id': appeal_id,
                    'file_name': file_name,
                    'gcs_uri': gcs_uri,
                    'upload_status': status,
                    'failure_reason': reason,
                    'processed_at': datetime.now().isoformat()
                })
            
            if len(results_data) > 0:
                results_df = pd.DataFrame(results_data)
                
                # Write to BigQuery temp table
                job_config = bigquery.LoadJobConfig(
                    write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
                )
                
                job = bq_client.load_table_from_dataframe(
                    results_df,
                    temp_invoice_table,
                    job_config=job_config
                )
                job.result()
                
                print(f"✓ Wrote {len(results_data)} records to {temp_invoice_table}")
            
            # ============================================
            # WRITE TO INVOICE FILES HISTORY TABLE
            # ============================================
            # Insert new records from temp table into hist table for historical tracking.
            # Deduplicates on (appeal_id, file_name) to avoid re-inserting files already recorded.
            print("\n" + "="*80)
            print("STEP 6: INSERT INTO INVOICE FILES HISTORY TABLE")
            print("="*80)
            
            try:
                hist_before_query = f"SELECT COUNT(*) as count FROM `{invoice_hist_table}`"
                hist_before_count = list(bq_client.query(hist_before_query).result())[0].count
                
                hist_insert_query = f"""
                    INSERT INTO `{invoice_hist_table}` (
                        appeal_id,
                        file_name,
                        gcs_uri,
                        upload_status,
                        failure_reason,
                        processed_at
                    )
                    SELECT
                        t.appeal_id,
                        t.file_name,
                        t.gcs_uri,
                        t.upload_status,
                        t.failure_reason,
                        t.processed_at
                    FROM `{temp_invoice_table}` t
                    WHERE NOT EXISTS (
                        SELECT 1
                        FROM `{invoice_hist_table}` h
                        WHERE h.appeal_id = t.appeal_id
                          AND h.file_name = t.file_name
                    )
                """
                bq_client.query(hist_insert_query).result()
                
                hist_after_query = f"SELECT COUNT(*) as count FROM `{invoice_hist_table}`"
                hist_after_count = list(bq_client.query(hist_after_query).result())[0].count
                hist_inserted_count = hist_after_count - hist_before_count
                
                print(f"  - Hist before: {hist_before_count}")
                print(f"  - New records inserted: {hist_inserted_count}")
                print(f"  - Hist after: {hist_after_count}")
            
            except Exception as hist_err:
                print(f"⚠️ WARNING: Could not insert into invoice files hist table: {hist_err}")
                import traceback
                print(traceback.format_exc())
                # Non-fatal — don't fail the pipeline for hist table issues
            
            # ============================================
            # CLOSE CONNECTIONS
            # ============================================
            cursor.close()
            conn.close()
            print("\n✓ SQL Server connection closed")
            
            # ============================================
            # SUMMARY
            # ============================================
            print("\n" + "="*80)
            print("INVOICE FILE DOWNLOAD SUMMARY")
            print("="*80)
            print(f"Total appeals in staging: {len(appeal_ids)}")
            print(f"Total invoice file records: {len(invoice_records)}")
            print(f"Successfully uploaded (new): {success_count}")
            print(f"Skipped (already exist in GCS): {skipped_exists_count}")
            print(f"Skipped (no path): {skipped_count}")
            print(f"Errors: {error_count}")
            print("="*80)
            
            return_from_main = 'success'

        except Exception as e:
            print("Error loading mac appeals to staging table")
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env=None,compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    # Auto-detect environment from service account if not provided
    print(f"start:{env}")
    if env is None:
        env = get_environment_from_service_account()
    else:
        print(f"✓ Using provided environment: {env}")
    print(f"end:{env}")
    
    myProcessor=mac_appeals_invoice_files(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
