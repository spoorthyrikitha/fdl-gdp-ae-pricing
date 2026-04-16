# +
### ==================================================
###
### Script Name: MAC APPEALS STAGE FROM SQL SERVER
###
### Description: Extract MacAppeal and MacAppealDetail 
###              from SQL Server and load to BigQuery
###              Uses last_read_at from control table
###
### Version: 1.0
###
### Date: 04-Dec-2024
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


class mac_appeals_stage_from_sqlserver(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("MAC Appeals Stage from SQL Server - processData ....")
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
            
            print("\n" + "=" * 80)
            print("METADATA CONFIGURATION")
            print("=" * 80)
            print(f"my_dict keys: {list(self.my_dict.keys())}")
            
            print("\n" + "=" * 80)
            print("INITIALIZING BIGQUERY CLIENT")
            print("=" * 80)
            bq_client = bigquery.Client()
            print("✓ BigQuery client initialized successfully")

            print("\n" + "=" * 80)
            print("LOADING TABLE REFERENCES FROM METADATA")
            print("=" * 80)
            
            # Get table references from metadata
            pass_keys_table = self.my_dict.get("PASS KEYS TABLE")
            control_table = self.my_dict.get("MAC APPEALS READ CONTROL RO")
            staging_table = self.my_dict.get("MAC APPEALS SQLSERVER STAGING WR")
            staging_hist_table = self.my_dict.get("MAC APPEALS SQLSERVER STAGING HIST WR")
            appeals_buffer_table = self.my_dict.get("AGENT IQ APPEALS BUFFER WR")
            chain_mac_list_table = self.my_dict.get("CHAINMACLIST STAGING WR")
            macpricing_stg_table = self.my_dict.get("MACPRICING STAGING WR")
            macpricing_hist_table = self.my_dict.get("MACPRICING STAGING HIST WR")

            if not pass_keys_table:
                raise ValueError("PASS KEYS TABLE not found in metadata (my_dict)")
            if not control_table:
                raise ValueError("MAC APPEALS READ CONTROL RO not found in metadata (my_dict)")
            if not staging_table:
                raise ValueError("MAC APPEALS SQLSERVER STAGING WR not found in metadata (my_dict)")
            if not staging_hist_table:
                raise ValueError("MAC APPEALS SQLSERVER STAGING HIST WR not found in metadata (my_dict)")
            if not appeals_buffer_table:
                raise ValueError("AGENT IQ APPEALS BUFFER WR not found in metadata (my_dict)")
            if not chain_mac_list_table:
                raise ValueError("CHAINMACLIST STAGING WR not found in metadata (my_dict)")
            if not macpricing_stg_table:
                raise ValueError("MACPRICING STAGING WR not found in metadata (my_dict)")
            if not macpricing_hist_table:
                raise ValueError("MACPRICING STAGING HIST WR not found in metadata (my_dict)")
            
            print(f"\n✓ Pass Keys Table: {pass_keys_table}")
            print(f"✓ Control Table: {control_table}")
            print(f"✓ Staging Table: {staging_table}")
            print(f"✓ Staging History Table: {staging_hist_table}")
            print(f"✓ Appeals Buffer Table: {appeals_buffer_table}")
            print(f"✓ Chain MAC List Table: {chain_mac_list_table}")
            print(f"✓ MacPricing Staging Table: {macpricing_stg_table}")
            print(f"✓ MacPricing History Table: {macpricing_hist_table}")
            
            # ============================================
            # ENVIRONMENT DETECTION
            # ============================================
            print("\n" + "=" * 80)
            print("ENVIRONMENT DETECTION")
            print("=" * 80)
            
            env = get_environment_from_service_account()
            print(f"Environment (auto-detected): {env}")
            
            # ============================================
            # GET SQL SERVER CREDENTIALS
            # ============================================
            print("\n" + "=" * 80)
            print("RETRIEVING SQL SERVER CREDENTIALS")
            print("=" * 80)
            
            sql_creds_query = f"""
                SELECT user, pass_key
                FROM `{pass_keys_table}`
                WHERE env = 'sql_server'
                LIMIT 1
            """
            
            sql_creds_result = bq_client.query(sql_creds_query).result()
            sql_creds = None
            for row in sql_creds_result:
                sql_creds = {'user': row['user'], 'password': row['pass_key']}
                break
            
            if not sql_creds:
                raise ValueError("SQL Server credentials not found in pass_keys_table")
            print(f"✓ SQL Server User: {sql_creds['user']}")
            
            # SQL Server connection config
            sql_config = {
                'host': '10.217.160.195',
                'port': 6795,
                'database': 'PharmacyPortal',
                'user': sql_creds['user'],
                'password': sql_creds['password']
            }
            
            # ============================================
            # GET LAST PROCESSED TIMESTAMP
            # ============================================
            print("\n" + "=" * 80)
            print("READING LAST PROCESSED TIMESTAMP FROM CONTROL TABLE")
            print("=" * 80)
            
            try:
                control_query = f"""
                    SELECT 
                        last_read_at as process_start_timestamp
                    FROM `{control_table}`
                    LIMIT 1
                """
                
                control_result = bq_client.query(control_query).result()
                control_data = list(control_result)
                
                if control_data and control_data[0].process_start_timestamp:
                    last_read_at = control_data[0].process_start_timestamp
                    print(f"✓ Found last_read_at: {last_read_at}")
                    
                    # Format for SQL Server compatibility:
                    # 1. Remove timezone (SQL Server doesn't accept +00:00)
                    # 2. Truncate microseconds to milliseconds (max 3 digits, not 6)
                    # SQL Server datetime format: 'YYYY-MM-DD HH:MM:SS.mmm' (3 digits max)
                    if hasattr(last_read_at, 'strftime'):
                        # It's a datetime object - format it properly
                        process_start_timestamp = last_read_at.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
                    else:
                        # It's a string - convert to proper format
                        timestamp_str = str(last_read_at)
                        # Remove timezone if present
                        if '+' in timestamp_str:
                            timestamp_str = timestamp_str.split('+')[0].strip()
                        # Truncate microseconds from 6 to 3 digits
                        if '.' in timestamp_str:
                            parts = timestamp_str.split('.')
                            if len(parts[1]) > 3:
                                timestamp_str = parts[0] + '.' + parts[1][:3]
                        process_start_timestamp = timestamp_str
                    
                    print(f"✓ Converted to SQL Server format: {process_start_timestamp}")
                else:
                    process_start_timestamp = '2025-10-01 00:00:00'
                    print(f"⚠ No control record found, using default: {process_start_timestamp}")
                    
            except Exception as ctrl_err:
                print(f"⚠ Error reading control table: {ctrl_err}")
                process_start_timestamp = '2025-10-01 00:00:00'
                print(f"  Using default timestamp: {process_start_timestamp}")
            
            print(f"Processing appeals created after: {process_start_timestamp}")
            
            # ============================================
            # CHECK REQUIRED LIBRARIES
            # ============================================
            print("\n" + "=" * 80)
            print("CHECKING REQUIRED LIBRARIES")
            print("=" * 80)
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
            
            # ============================================
            # EXTRACT FROM SQL SERVER
            # ============================================
            print("\n" + "=" * 80)
            print("EXTRACTING DATA FROM SQL SERVER")
            print("=" * 80)
            print(f"Server: {sql_config['host']}:{sql_config['port']}")
            print(f"Database: {sql_config['database']}")
            
            # Connect to SQL Server
            print("\nConnecting to SQL Server...")
            conn = pymssql.connect(
                server=sql_config['host'],
                port=sql_config['port'],
                user=sql_config['user'],
                password=sql_config['password'],
                database=sql_config['database']
            )
            print("✓ Connected to SQL Server")
            
            # Single query joining both tables
            query = f"""
            SELECT 
                -- MacAppeal columns
                a.MACAppealId as mac_appeal_id,
                a.ReferenceNumber as reference_number,
                a.NCPDP as ncpdp,
                a.IssueCode as issue_code,
                a.EmailAddress as email_address,
                a.Appealstatus as appeal_status,
                a.RecCreateTS as rec_create_ts,
                COALESCE(a.RespondedDate, '1900-01-01') as responded_date,
            
                -- MacAppealDetail columns
                d.TimeLimitDate as time_limit_date,
                d.MacAppealDetailId as mac_appeal_detail_id,
                d.ClaimNumber as claim_number,
                d.ClaimSequenceNumber as claim_sequence_number,
                d.State as state,
                d.Carrier as carrier,
                d.DueDate as due_date,
                d.GCN as gcn,
                d.LineOfBusinessIndicator as line_of_business_indicator
            FROM [PharmacyPortal].[dbo].[MACAppeal] a
            INNER JOIN [PharmacyPortal].[dbo].[MacAppealDetail] d
                ON a.MacAppealID = d.MacAppealId
            WHERE (a.RecCreateTS > '{process_start_timestamp}' OR a.LastUpdateTS > '{process_start_timestamp}')
                AND (a.AppealStatus = 15 
                OR (a.AppealStatus in (4, 5, 14) AND UPPER(a.IssueCode) IN ('MAC', 'NMAC') 
                AND (UPPER(LTRIM(RTRIM(d.State))) IN ('OK', 'AR', 'MS') OR (
                UPPER(LTRIM(RTRIM(d.State))) IN ('TN', 'IA', 'LA', 'NC', 'WA', 'MD', 'KY', 'NJ', 'PA', 'ID') AND UPPER(LTRIM(RTRIM(a.ReferenceNumber))) LIKE 'P%')
                )))
            ORDER BY a.RecCreateTS, d.MacAppealDetailId
            """
            
            print("Executing query...")
            df = pd.read_sql(query, conn)
            
            print(f"✓ Extracted {len(df):,} rows from SQL Server")
            
            # Close connection
            conn.close()
            print("✓ SQL Server connection closed")
            
            # ============================================
            # DATA TYPE CONVERSION (SQL Server → BigQuery)
            # ============================================
            if len(df) > 0:
                print("\n" + "=" * 80)
                print("CONVERTING DATA TYPES FOR BIGQUERY")
                print("=" * 80)
                
                # Convert columns to string (some come as float64 from SQL Server)
                # Need to handle: float64 → string (removing .0), NaN → None
                import numpy as np
                
                string_columns = [
                    'claim_number',
                    'claim_sequence_number',
                    'reference_number',
                    'ncpdp',
                    'state',
                    'carrier',
                    'gcn',
                    'line_of_business_indicator'
                ]
                
                for col in string_columns:
                    if col in df.columns:
                        # Convert to string, handling numeric types properly (remove .0)
                        # For numeric types: check if whole number before converting to int
                        # For string types: keep as-is
                        # For NaN/None: convert to None
                        df[col] = df[col].apply(
                            lambda x: str(int(x)) if pd.notna(x) and isinstance(x, (int, float)) and x == int(x) 
                            else (str(x) if pd.notna(x) else None)
                        )
                        print(f"✓ Converted {col} to STRING")
                
                print(f"✓ Data type conversion completed")
            
            # ============================================
            # TRUNCATE AND LOAD STAGING TABLE (FULL REFRESH)
            # ============================================
            print("\n" + "=" * 80)
            print("TRUNCATE AND LOAD STAGING TABLE")
            print("=" * 80)
            print(f"Target table: {staging_table}")
            
            # Step 1: TRUNCATE TABLE (always clear stale data, even if SQL Server returned 0 rows)
            print("\nStep 1: TRUNCATE TABLE (removing all existing data)...")
            truncate_sql = f"TRUNCATE TABLE `{staging_table}`"
            bq_client.query(truncate_sql).result()
            print("✓ Table truncated - all existing data removed")
            
            if len(df) > 0:
                print(f"Rows to load: {len(df):,}")
                print(f"Columns: {len(df.columns)}")
                
                # Step 2: LOAD data from SQL Server DataFrame
                print("\nStep 2: LOAD data from SQL Server...")
                load_job = bq_client.load_table_from_dataframe(df, staging_table)
                load_job.result()  # Wait for completion
                print("✓ Data loaded successfully")
                
                # Step 3: Verify loaded data
                print("\nStep 3: Verifying loaded data...")
                verify_sql = f"SELECT COUNT(*) as row_count FROM `{staging_table}`"
                result = bq_client.query(verify_sql).result()
                for row in result:
                    print(f"✓ Final row count in staging table: {row.row_count:,}")
                    if row.row_count != len(df):
                        print(f"⚠ Warning: Expected {len(df):,} rows but found {row.row_count:,}")
                
                
                # Step 4: INSERT into history table (append only)
                print("\nStep 4: INSERT into history table (maintaining historical data)...")
                print(f"History table: {staging_hist_table}")
                
                # Append to history table using SELECT *
                # This automatically includes all columns from staging + adds load_timestamp
                insert_sql = f"""
                INSERT INTO `{staging_hist_table}`
                SELECT 
                    *,
                    CURRENT_TIMESTAMP() as load_timestamp
                FROM `{staging_table}`
                """
                
                bq_client.query(insert_sql).result()
                print(f"✓ Inserted {len(df):,} rows into history table")
                
                # Verify history table
                hist_verify_sql = f"SELECT COUNT(*) as total_hist_rows FROM `{staging_hist_table}`"
                hist_result = bq_client.query(hist_verify_sql).result()
                for row in hist_result:
                    print(f"✓ Total rows in history table: {row.total_hist_rows:,}")
            else:
                print("\n⚠ No data extracted from SQL Server - skipping load and history insert")

            # ============================================
            # APPEND BUFFER APPEALS TO STAGING TABLE
            # Buffer appeals had claim_available=false in a prior run.
            # Re-insert them from staging history so bq_to_staging can
            # attempt to resolve their claim data on this run.
            # These are NOT re-inserted into staging_hist_table because
            # they already exist there from the original extract.
            # ============================================
            print("\n" + "=" * 80)
            print("APPENDING BUFFER APPEALS TO STAGING TABLE")
            print("=" * 80)
            try:
                # Count buffer appeals to reprocess
                buffer_count_query = f"SELECT COUNT(*) as count FROM `{appeals_buffer_table}`"
                buffer_count_result = bq_client.query(buffer_count_query).result()
                buffer_count = list(buffer_count_result)[0].count
                print(f"Buffer appeals to reprocess: {buffer_count:,}")

                if buffer_count > 0:
                    # Get staging count before buffer append
                    stg_before_query = f"SELECT COUNT(*) as count FROM `{staging_table}`"
                    stg_before_result = bq_client.query(stg_before_query).result()
                    stg_before_count = list(stg_before_result)[0].count

                    # Append buffer appeals from staging history into staging table.
                    # Use the most recent history row per appeal (latest load_timestamp).
                    # Skip appeals that are already present in the current staging load.
                    buffer_append_query = f"""
                        INSERT INTO `{staging_table}`
                        SELECT
                            hist.mac_appeal_id,
                            hist.reference_number,
                            hist.ncpdp,
                            hist.issue_code,
                            hist.email_address,
                            hist.appeal_status,
                            hist.rec_create_ts,
                            hist.responded_date,
                            hist.time_limit_date,
                            hist.mac_appeal_detail_id,
                            hist.claim_number,
                            hist.claim_sequence_number,
                            hist.state,
                            hist.carrier,
                            hist.due_date,
                            hist.gcn,
                            hist.line_of_business_indicator
                        FROM (
                            SELECT h.*,
                                    ROW_NUMBER() OVER (PARTITION BY h.mac_appeal_id ORDER BY h.load_timestamp DESC) as rn
                            FROM `{staging_hist_table}` h
                            INNER JOIN `{appeals_buffer_table}` buf
                                ON h.mac_appeal_id = buf.appeal_id
                        ) hist
                        WHERE hist.rn = 1
                            AND hist.mac_appeal_id NOT IN (
                                SELECT DISTINCT mac_appeal_id
                                FROM `{staging_table}`
                            )
                    """

                    print("Appending buffer appeals from staging history into staging table...")
                    bq_client.query(buffer_append_query).result()

                    # Verify staging count after buffer append
                    stg_after_query = f"SELECT COUNT(*) as count FROM `{staging_table}`"
                    stg_after_result = bq_client.query(stg_after_query).result()
                    stg_after_count = list(stg_after_result)[0].count
                    buffer_appended = stg_after_count - stg_before_count

                    print(f"✓ Buffer appeals appended to staging table")
                    print(f"  - Buffer appeals available: {buffer_count:,}")
                    print(f"  - Staging before append: {stg_before_count:,}")
                    print(f"  - Buffer appeals appended: {buffer_appended:,}")
                    print(f"  - Staging after append: {stg_after_count:,}")
                else:
                    print("✓ No buffer appeals to reprocess - skipping append")

            except Exception as buf_err:
                print(f"❌ ERROR: Could not append buffer appeals to staging table: {buf_err}")
                print(traceback.format_exc())
                raise Exception(f"Buffer appeals append failed: {buf_err}")
            
            # ============================================
            # SYNC CHAIN MAC LIST (SQL Server → BQ)
            # ============================================
            print("\n" + "=" * 80)
            print("SYNCING CHAIN MAC LIST")
            print("=" * 80)
            try:
                # Reconnect to SQL Server for ChainMacList
                print("Connecting to SQL Server for ChainMacList...")
                conn_cml = pymssql.connect(
                    server=sql_config['host'],
                    port=sql_config['port'],
                    user=sql_config['user'],
                    password=sql_config['password'],
                    database=sql_config['database']
                )

                cml_query = "SELECT ChainMacListId FROM [PharmacyPortal].[dbo].[ChainMacList]"
                cml_df = pd.read_sql(cml_query, conn_cml)
                sql_server_ids = set(cml_df['ChainMacListId'].astype(str).str.strip())
                print(f"✓ SQL Server ChainMacList IDs: {len(sql_server_ids)}")

                # Get current BQ chain mac list
                bq_cml_query = f"SELECT chain_mac_list_id FROM `{chain_mac_list_table}`"
                bq_cml_result = bq_client.query(bq_cml_query).result()
                bq_ids = set()
                for row in bq_cml_result:
                    bq_ids.add(str(row['chain_mac_list_id']).strip())
                print(f"✓ BQ ChainMacList IDs: {len(bq_ids)}")

                # Compare sets
                to_insert = sql_server_ids - bq_ids
                to_delete = bq_ids - sql_server_ids

                print(f"  IDs to insert: {len(to_insert)}")
                print(f"  IDs to delete: {len(to_delete)}")

                # INSERT new IDs
                if to_insert:
                    insert_df = pd.DataFrame({
                        'chain_mac_list_id': list(to_insert),
                        'created_at': [datetime.now()] * len(to_insert)
                    })
                    load_job = bq_client.load_table_from_dataframe(insert_df, chain_mac_list_table)
                    load_job.result()
                    print(f"✓ Inserted {len(to_insert)} new ChainMacList IDs: {', '.join(sorted(to_insert))}")

                # DELETE removed IDs
                if to_delete:
                    delete_ids = ', '.join([f"'{id}'" for id in to_delete])
                    delete_query = f"DELETE FROM `{chain_mac_list_table}` WHERE chain_mac_list_id IN ({delete_ids})"
                    bq_client.query(delete_query).result()
                    print(f"✓ Deleted {len(to_delete)} removed ChainMacList IDs: {', '.join(sorted(to_delete))}")

                if not to_insert and not to_delete:
                    print("✓ ChainMacList is already in sync - no changes needed")

                conn_cml.close()
                print("✓ ChainMacList sync completed")

            except Exception as cml_err:
                print(f"❌ ERROR: ChainMacList sync failed: {cml_err}")
                print(traceback.format_exc())
                raise Exception(f"ChainMacList sync failed: {cml_err}")

            # ============================================
            # EXTRACT MACPRICING (SQL Server → BQ)
            # ============================================
            print("\n" + "=" * 80)
            print("EXTRACTING MACPRICING FROM SQL SERVER")
            print("=" * 80)
            try:
                # Reconnect to SQL Server for MacPricing
                print("Connecting to SQL Server for MacPricing...")
                conn_mp = pymssql.connect(
                    server=sql_config['host'],
                    port=sql_config['port'],
                    user=sql_config['user'],
                    password=sql_config['password'],
                    database=sql_config['database']
                )

                mp_query = """
                SELECT
                    MacPricingId AS mac_pricing_id,
                    GPI AS gpi,
                    NDC AS ndc,
                    MACPricingSource AS pricing_source,
                    DiscountedUnitCost AS undiscounted_unit_cost,
                    DiscountedUnitCostChain AS discounted_unit_cost_chain,
                    UnitCost AS discounted_unit_cost_nonchain,
                    PricingStatus AS pricing_status,
                    RecCreateTS AS rec_create_ts,
                    LastUpdateTS AS last_update_ts
                FROM [PharmacyPortal].[dbo].[MacPricing]
                WHERE PricingStatus = 'A'
                """

                mp_df = pd.read_sql(mp_query, conn_mp)
                conn_mp.close()
                print(f"✓ Extracted {len(mp_df):,} MacPricing rows from SQL Server")

                if len(mp_df) > 0:
                    # Data type cleanup - convert numeric-looking strings
                    import numpy as np
                    mp_string_columns = ['gpi', 'ndc', 'pricing_source', 'pricing_status']
                    for col in mp_string_columns:
                        if col in mp_df.columns:
                            mp_df[col] = mp_df[col].apply(
                                lambda x: str(int(x)) if pd.notna(x) and isinstance(x, (int, float)) and x == int(x)
                                else (str(x) if pd.notna(x) else None)
                            )

                    # Apply NADAC/WAC discount calculation
                    # chain = undiscounted * 0.45, nonchain = undiscounted * 0.50
                    # PAC, CARDINAL, ELEVATE keep raw source values
                    nadac_wac_mask = mp_df['pricing_source'].isin(['NADAC', 'WAC'])
                    nadac_wac_count = nadac_wac_mask.sum()

                    mp_df.loc[nadac_wac_mask, 'discounted_unit_cost_chain'] = mp_df.loc[nadac_wac_mask, 'undiscounted_unit_cost'] * 0.45
                    mp_df.loc[nadac_wac_mask, 'discounted_unit_cost_nonchain'] = mp_df.loc[nadac_wac_mask, 'undiscounted_unit_cost'] * 0.50

                    print(f"  NADAC/WAC rows recalculated: {nadac_wac_count:,}")
                    print(f"  PAC/CARDINAL/ELEVATE rows kept as-is: {len(mp_df) - nadac_wac_count:,}")

                    # TRUNCATE + LOAD to macpricing staging
                    print(f"\nTruncating {macpricing_stg_table}...")
                    bq_client.query(f"TRUNCATE TABLE `{macpricing_stg_table}`").result()
                    print("✓ Table truncated")

                    print(f"Loading {len(mp_df):,} rows to {macpricing_stg_table}...")
                    load_job = bq_client.load_table_from_dataframe(mp_df, macpricing_stg_table)
                    load_job.result()
                    print(f"✓ Loaded {len(mp_df):,} rows to MacPricing staging")

                    # Verify
                    verify_query = f"SELECT COUNT(*) as cnt FROM `{macpricing_stg_table}`"
                    verify_result = list(bq_client.query(verify_query).result())
                    print(f"✓ Verified row count: {verify_result[0].cnt:,}")

                    # Summary by pricing source
                    src_query = f"""
                        SELECT pricing_source, COUNT(*) as cnt
                        FROM `{macpricing_stg_table}`
                        GROUP BY pricing_source
                        ORDER BY pricing_source
                    """
                    src_result = bq_client.query(src_query).result()
                    print("\nRows by pricing source:")
                    for row in src_result:
                        print(f"  {row.pricing_source}: {row.cnt:,}")

                    # Append to history table
                    print(f"\nAppending to history table {macpricing_hist_table}...")
                    hist_insert_query = f"""
                        INSERT INTO `{macpricing_hist_table}`
                        SELECT *, CURRENT_TIMESTAMP() as load_timestamp
                        FROM `{macpricing_stg_table}`
                    """
                    bq_client.query(hist_insert_query).result()
                    print(f"✓ Appended {len(mp_df):,} rows to MacPricing history")
                else:
                    print("⚠ No MacPricing data extracted - skipping load")

                print("✓ MacPricing extract completed")

            except Exception as mp_err:
                print(f"❌ ERROR: MacPricing extract failed: {mp_err}")
                print(traceback.format_exc())
                raise Exception(f"MacPricing extract failed: {mp_err}")

            # ============================================
            # SUMMARY
            # ============================================
            print("\n" + "=" * 80)
            print("STAGING COMPLETE")
            print("=" * 80)
            print(f"Process start timestamp: {process_start_timestamp}")
            print(f"Records extracted: {len(df):,}")
            print(f"Staging table (current): {staging_table}")
            print(f"History table (all loads): {staging_hist_table}")
            print(f"ChainMacList table: {chain_mac_list_table}")
            print(f"MacPricing staging: {macpricing_stg_table}")
            print("=" * 80)
            
            # Note: Control table will be updated by mac_appeals_bq_to_staging.py
            # after successful processing of all appeals
            
            return_from_main = 'success'

        except Exception as e:
            print("Error staging mac appeals from SQL Server")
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
    if env is None:
        env = get_environment_from_service_account()
    else:
        print(f"✓ Using provided environment: {env}")
    
    myProcessor=mac_appeals_stage_from_sqlserver(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
