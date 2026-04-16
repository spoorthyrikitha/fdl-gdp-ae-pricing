# +
### ==================================================
###
### Script Name: MAC APPEALS LOAD POSTGRES
###
### Description: Load MAC appeals data to PostgreSQL from BigQuery
###              - Loads 6 tables total:
###                * appeals (with LOB/appeal_type lookups)
###                * appeal_drug (UPSERT)
###                * appeal_pharmacy (UPSERT)
###                * appeal_drug_price_snapshot (INSERT only - history table)
###                * appeal_timeline (UPSERT)
###                * appeal_invoice_file_location (from temp table)
###              - Special handling for lookup columns and history tables
###              - Price rounding to 4 decimal places
###              - Auto-detects environment from service account
###
### Version: 1.4 
###
### Date: 10-Nov-2024
###
### Author: Abhishek Teli
###
### Note: Supports DEV, TEST, and PROD environments with auto-detection
###
### ==============================================


import os
import sys
import pyspark
from google.cloud import bigquery, storage
from pyspark import SparkContext
sc = SparkContext.getOrCreate()
from datetime import datetime
import psycopg2
from psycopg2.extras import execute_batch 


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


class mac_appeals_load_postgres(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("MAC Appeals Load Postgres - processData ....")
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
            import numpy as np
            
            print("\n" + "="*80)
            print("MAC APPEALS LOAD TO POSTGRESQL")
            print("="*80)
            
            client = bigquery.Client()
            
            # Get environment from class (passed from DAG via processing() function)
            env = self.env
            
            # Configuration - Select config based on target environment
            staging_table = my_dict.get("STAGING_TABLE", f"anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.v_agnt_iq_appls_stg")
            pass_keys_table = my_dict.get("PASS_KEYS_TABLE", f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_pass_keys")
            metadata_table = my_dict.get("METADATA_TABLE", f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_table_col_metadata")
            
            # Get target environment from my_dict or processor attribute
            target_env = my_dict.get("TARGET_ENV", "").upper()
            
            # Fallback 1: Try to get from processor attribute (set in processing function)
            if not target_env and hasattr(self, '_target_env'):
                target_env = self._target_env.upper()
            
            # Fallback 2: Try to determine from class name
            if not target_env:
                class_name = self.__class__.__name__.lower()
                if "dev" in class_name:
                    target_env = "DEV"
                elif "test" in class_name:
                    target_env = "TEST"
                elif "prod" in class_name:
                    target_env = "PROD"
                else:
                    target_env = "DEV"  # Default fallback
            
            # Validate TARGET_ENV
            if target_env not in ["DEV", "TEST", "PROD"]:
                error_msg = f"Invalid TARGET_ENV: {target_env}. Must be DEV, TEST, or PROD"
                print(f"\n✗ ERROR: {error_msg}")
                raise ValueError(error_msg)
            
            print(f"Environment: {env} → Target PostgreSQL: {target_env}")
            
            # Environment-specific PostgreSQL configuration
            postgres_configs = {
                'DEV': {
                    'host': '10.252.173.123',
                    'port': 5432,
                    'database': 'dsmart_dev',
                    'user': 'fdl_gdp_ae_dsmart_user',
                    'schema': 'agent_iq'
                    # No sslmode needed for DEV
                },
                'TEST': {
                    'host': '10.247.163.214',
                    'port': 5432,
                    'database': 'dsmart_test',
                    'user': 'fdl_gdp_ae_dsmart_user',
                    'schema': 'agent_iq',
                    'sslmode': 'require'  # SSL required for TEST
                },
                'PROD': {
                    'host': '10.247.10.210',
                    'port': 5432,
                    'database': 'dsmart_prod',
                    'user': 'fdl_gdp_ae_dsmart_user',
                    'schema': 'agent_iq',
                    'sslmode': 'require'  # SSL required for PROD
                }
            }
            
            # Get configuration for target environment
            postgres_config = postgres_configs.get(target_env)
            
            if not postgres_config:
                error_msg = f"PostgreSQL configuration not found for environment: {target_env}"
                print(f"\n✗ ERROR: {error_msg}")
                raise ValueError(error_msg)
            
            print(f"✓ Using PostgreSQL: {target_env} - {postgres_config['host']}:{postgres_config['port']}/{postgres_config['database']}")
            
            # Step 0: Read metadata table using BigQuery client
            print(f"\n[STEP 0] Reading table/column metadata...")
            
            query = f"""
                SELECT 
                    col_refrn_nm,
                    source_column_nm,
                    target_column_nm,
                    target_table_nm,
                    is_pk,
                    sort_order
                FROM `{metadata_table}`
                WHERE is_active = TRUE
            """
            metadata_rows = client.query(query).result()
            
            # Build metadata dictionary grouped by target_table_nm
            table_metadata = {}
            for row in metadata_rows:
                table_name = row['target_table_nm']
                if table_name not in table_metadata:
                    table_metadata[table_name] = []
                table_metadata[table_name].append({
                    'col_refrn_nm': row['col_refrn_nm'],
                    'source_column_nm': row['source_column_nm'],
                    'target_column_nm': row['target_column_nm'],
                    'is_pk': row['is_pk'],
                    'sort_order': row['sort_order']
                })
            
            print(f"✓ Loaded metadata for {len(table_metadata)} tables")
            
            # HARDCODED: List of PostgreSQL tables to load
            # These tables will be loaded in the order specified
            # Load order is CRITICAL - must respect foreign key dependencies!
            # Parent tables (no dependencies) must be loaded BEFORE child tables
            tables_to_load = [
                "appeal_carrier",                   # 1. Carrier lookup (FK parent - no dependencies)
                "appeal_drug",                      # 2. Drug information (FK parent - no dependencies)
                "appeal_pharmacy",                  # 3. Pharmacy information (FK parent - no dependencies)
                "appeal_drug_price_snapshot",       # 4. Drug pricing history (depends on appeal_drug)
                "appeal_pricing_benchmark",         # 4.5. Vendor pricing SCD2 (depends on appeal_drug)
                "appeals",                          # 5. Main appeals table (depends on appeal_drug)
                "appeal_timeline",                  # 6. Appeal timeline (depends on appeals)
                "appeal_invoice_file_location",     # 7. Invoice files (depends on appeals, loaded from temp table)
                "appeal_assignment"                 # 8. Appeal assignment table (depends on appeals)
            ]
            
            load_strategy = "UPSERT"  # Always use UPSERT (ON CONFLICT DO UPDATE)
            
            print(f"\n✓ Will load {len(tables_to_load)} tables using {load_strategy}")
            
            # Step 1: Get PostgreSQL credentials
            print("\n[STEP 1] Getting PostgreSQL credentials...")
            query = f"SELECT pass_key FROM `{pass_keys_table}` WHERE env = 'postgres' LIMIT 1"
            pg_creds_list = list(client.query(query).result())
            
            if not pg_creds_list or not pg_creds_list[0]['pass_key']:
                raise ValueError("PostgreSQL credentials not found")
            
            pg_password = pg_creds_list[0]['pass_key']
            print(f"✓ Retrieved credentials")
            
            # Step 2: Connect to PostgreSQL
            print(f"\n[STEP 2] Connecting to PostgreSQL {target_env}...")
            
            # Build connection parameters
            conn_params = {
                'host': postgres_config['host'],
                'port': postgres_config['port'],
                'database': postgres_config['database'],
                'user': postgres_config['user'],
                'password': pg_password
            }
            
            # Add SSL mode if specified in config
            if 'sslmode' in postgres_config:
                conn_params['sslmode'] = postgres_config['sslmode']
            
            pg_conn = psycopg2.connect(**conn_params)
            print(f"✓ Connected to PostgreSQL")
            
            # Step 3: Load staging data from BigQuery
            print("\n[STEP 3] Loading staging data...")
            query = f"SELECT * FROM `{staging_table}`"
            staging_df = client.query(query).result().to_dataframe()
            record_count = len(staging_df)
            print(f"✓ Loaded {record_count} records from staging")
            
            if record_count == 0:
                print("⚠ No records to load")
                pg_conn.close()
                return 'success'
            
            # Step 4: Load each table
            print(f"\n[STEP 4] Loading {len(tables_to_load)} tables to PostgreSQL...")
            
            schema = postgres_config['schema']
            total_loaded = 0
            tables_loaded = {}  # Track which tables loaded successfully
            tables_failed = {}  # Track which tables failed
            
            for table_name in tables_to_load:
                print(f"\n  ► Processing: {table_name}")
                
                # SPECIAL CASE 0: appeal_carrier - derived from anthem_ind
                if table_name == 'appeal_carrier':
                    try:
                        loaded = self.load_appeal_carrier(staging_df, pg_conn, schema)
                        print(f"    ✓ Loaded {loaded} records to {schema}.{table_name}")
                        total_loaded += loaded
                        tables_loaded[table_name] = loaded
                    except Exception as e:
                        print(f"    ✗ Failed to load {table_name}: {str(e)}")
                        import traceback
                        print(f"    {traceback.format_exc()}")
                        # Rollback the failed transaction
                        pg_conn.rollback()
                        print(f"    ↩️  Transaction rolled back")
                        tables_failed[table_name] = str(e)
                        continue
                    
                    continue  # Skip to next table
                
                # SPECIAL CASE: appeal_pricing_benchmark - SCD Type 2
                if table_name == 'appeal_pricing_benchmark':
                    try:
                        loaded = self.load_vendor_pricing_scd2(staging_df, pg_conn, schema)
                        print(f"    ✓ Loaded {loaded} records to {schema}.{table_name}")
                        total_loaded += loaded
                        tables_loaded[table_name] = loaded
                    except Exception as e:
                        print(f"    ✗ Failed to load {table_name}: {str(e)}")
                        import traceback
                        print(f"    {traceback.format_exc()}")
                        pg_conn.rollback()
                        print(f"    ↩️  Transaction rolled back")
                        tables_failed[table_name] = str(e)
                        continue

                    continue  # Skip to next table

                # SPECIAL CASE 1: appeals - needs LOB and appeal_type lookups
                if table_name == 'appeals':
                    try:
                        loaded = self.load_appeals_with_lookups(staging_df, pg_conn, schema)
                        print(f"    ✓ Loaded {loaded} records to {schema}.{table_name}")
                        total_loaded += loaded
                        tables_loaded[table_name] = loaded
                    except Exception as e:
                        print(f"    ✗ Failed to load {table_name}: {str(e)}")
                        import traceback
                        print(f"    {traceback.format_exc()}")
                        # Rollback the failed transaction
                        pg_conn.rollback()
                        print(f"    ↩️  Transaction rolled back")
                        tables_failed[table_name] = str(e)
                        continue
                    
                    continue  # Skip to next table
                
                # SPECIAL CASE 2: appeal_drug_price_snapshot - history table (INSERT only, no UPSERT)
                elif table_name == 'appeal_drug_price_snapshot':
                    try:
                        loaded = self.load_drug_price_snapshot_append_only(staging_df, pg_conn, schema)
                        total_loaded += loaded
                        tables_loaded[table_name] = loaded
                        print(f"    ✓ Loaded {loaded} records to {schema}.{table_name}")
                    except Exception as e:
                        print(f"    ✗ Failed to load {table_name}: {str(e)}")
                        import traceback
                        print(f"    {traceback.format_exc()}")
                        # Rollback the failed transaction
                        pg_conn.rollback()
                        print(f"    ↩️  Transaction rolled back")
                        tables_failed[table_name] = str(e)
                        continue
                    
                    continue  # Skip to next table
                
                # SPECIAL CASE 3: appeal_invoice_file_location - loads from temp table (not staging)
                elif table_name == 'appeal_invoice_file_location':
                    try:
                        # Get temp invoice table path from metadata
                        temp_invoice_table = self.my_dict.get("TEMP INVOICE FILES")
                        
                        if not temp_invoice_table:
                            print(f"    ⚠️  TEMP INVOICE FILES not found in metadata - skipping invoice files")
                            continue
                        
                        loaded = self.load_invoice_file_locations_from_temp_table(
                            client,
                            pg_conn,
                            schema,
                            temp_invoice_table
                        )
                        total_loaded += loaded
                        tables_loaded[table_name] = loaded
                        print(f"    ✓ Loaded {loaded} invoice file locations to {schema}.{table_name}")
                        
                    except Exception as e:
                        print(f"    ✗ Failed to load {table_name}: {str(e)}")
                        import traceback
                        print(f"    {traceback.format_exc()}")
                        # Rollback the failed transaction
                        pg_conn.rollback()
                        print(f"    ↩️  Transaction rolled back")
                        tables_failed[table_name] = str(e)
                        continue
                    
                    continue  # Skip to next table
                
                # STANDARD CASE: Load from staging table using metadata-driven UPSERT
                try:
                    loaded = self.load_table(
                        staging_df, 
                        pg_conn, 
                        schema, 
                        table_name, 
                        load_strategy,
                        table_metadata
                    )
                    total_loaded += loaded
                    tables_loaded[table_name] = loaded
                    print(f"    ✓ Loaded {loaded} records to {schema}.{table_name}")
                    
                except Exception as e:
                    print(f"    ✗ Failed to load {table_name}: {str(e)}")
                    # Rollback the failed transaction to allow subsequent queries
                    pg_conn.rollback()
                    print(f"    ↩️  Transaction rolled back")
                    tables_failed[table_name] = str(e)
                    continue
            
            pg_conn.close()
            
            # Step 5: Store carrier mismatches to BigQuery for email notification
            print(f"\n[STEP 5] Checking for carrier type mismatches...")
            try:
                self.store_carrier_mismatches_to_bq(client, env)
            except Exception as mismatch_err:
                print(f"    ⚠️  Warning: Could not store carrier mismatches: {mismatch_err}")
                # Don't fail the job - just log the warning
            
            print("\n" + "="*80)
            
            # Check if any tables failed
            if tables_failed:
                print(f"❌ FAILED: {len(tables_failed)} table(s) failed to load!")
                print("="*80)
                print("Tables loaded successfully:")
                for tbl, count in tables_loaded.items():
                    print(f"  ✓ {tbl}: {count} records")
                print("\nTables failed:")
                for tbl, error in tables_failed.items():
                    print(f"  ✗ {tbl}: {error[:100]}...")
                print("="*80)
                
                # Critical tables that MUST succeed (parent tables with foreign keys)
                critical_tables = ['appeals', 'appeal_drug', 'appeal_pharmacy']
                failed_critical = [tbl for tbl in critical_tables if tbl in tables_failed]
                
                if failed_critical:
                    error_msg = f"CRITICAL ERROR: {len(failed_critical)} critical table(s) failed: {', '.join(failed_critical)}"
                    print(f"\n⚠️  {error_msg}")
                    print("⚠️  These are parent tables required by foreign keys - child tables cannot be loaded.")
                    raise Exception(error_msg)
                else:
                    error_msg = f"ERROR: {len(tables_failed)} table(s) failed: {', '.join(tables_failed.keys())}"
                    print(f"\n⚠️  {error_msg}")
                    print("⚠️  Core tables loaded successfully but some child tables failed.")
                    raise Exception(error_msg)
            else:
                print(f"✓ COMPLETE: Loaded {total_loaded} records across {len(tables_loaded)} tables to {target_env}")
                print("="*80)
                print("Tables loaded successfully:")
                for tbl, count in tables_loaded.items():
                    print(f"  ✓ {tbl}: {count} records")
                print("="*80)

        except Exception as e:
            print("Error loading mac appeals to postgres")
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main
    
    def load_appeals_with_lookups(self, staging_df, pg_conn, schema):
        """
        Load appeals table with LOB and appeal_type lookups
        
        The staging table has string values for 'lob' and 'appeal_type',
        but PostgreSQL needs integer IDs from reference tables.
        
        This function:
        1. Queries PostgreSQL for LOB and appeal_type mappings
        2. Extracts data from staging
        3. Performs lookups to convert strings to IDs
        #4. Hardcodes appeal_owner_id = 0
        5. Uses UPSERT to load data
        """
        from psycopg2.extras import execute_batch
        
        # Step 1: Get LOB mapping from PostgreSQL
        cursor = pg_conn.cursor()
        cursor.execute(f"SELECT id, UPPER(TRIM(COALESCE(name, ''))) as name FROM {schema}.appeal_lob WHERE is_active = true")
        lob_map = {}
        other_lob_id = 1
        
        for row in cursor.fetchall():
            lob_id, lob_name = row
            lob_map[lob_name] = lob_id
            if lob_name.upper() in ('OTHER', ''):
                other_lob_id = lob_id
        
        # Step 2: Get appeal_type mapping from PostgreSQL
        cursor.execute(f"SELECT id, name FROM {schema}.appeal_type WHERE is_active = true")
        appeal_type_map = {}
        for row in cursor.fetchall():
            type_id, type_name = row
            appeal_type_map[type_name] = type_id
        
        # Step 3: Extract data from staging (all columns needed for appeals table)
        appeals_columns = [
            'appeal_id', 'claim_number', 'claim_seq_number', 'appeal_owner_id', 'pharmacy_ncpdp',
            'lob', 'price_basis', 'carrier_id', 'account_id', 'group_id',
            'reimbursed_per_unit', 'reimbursed_amt', 'date_of_fill', 'date_received',
            'due_date', 'created_at', 'cl_code', 'client_name', 'quantity_dispensed',
            'days_supply', 'drug_id', 'compound_indicator', 'RxNumber', 'base_mac_flag',
            'plan_id', 'state_specific_base_mac_flag', 'current_claim_status',
            'reference_number', 'claim_submit_date', 'cms_cntrct_id', 'mony_cd', 'maclist', 'appeal_type', 'g2_customer_id',
            'dispense_fee', 'nadac_clm_sub_dt', 'is_chain', 'lwst_aac_unit_cost', 'claim_parent_appeal_id'
        ]
        
        # Filter to only columns that exist in staging
        available_columns = staging_df.columns.tolist()
        valid_columns = [col for col in appeals_columns if col in available_columns]
        
        # Select valid columns from pandas DataFrame
        df = staging_df[valid_columns].copy()
        
        # Step 3: Build data with lookups
        data_to_insert = []
        
        # Convert pandas DataFrame to list of dictionaries for iteration
        rows = df.to_dict('records')
        
        for row in rows:
            # Map LOB (string to ID)
            lob_value = row.get('lob')
            if lob_value and str(lob_value).strip():
                lob_key = str(lob_value).strip().upper()
                lob_id = lob_map.get(lob_key, other_lob_id)
            else:
                lob_id = other_lob_id
            
            # Map appeal_type (string to ID)
            appeal_type_value = row.get('appeal_type')
            appeal_type_id = appeal_type_map.get(appeal_type_value, 1) if appeal_type_value else 1
            
            # Build tuple for INSERT (clean NaT/NaN values to None)
            values = (
                None if pd.isna(row.get('appeal_id')) else row.get('appeal_id'),
                None if pd.isna(row.get('claim_number')) else row.get('claim_number'),
                None if pd.isna(row.get('claim_seq_number')) else row.get('claim_seq_number'),
                None if pd.isna(row.get('appeal_owner_id')) else row.get('appeal_owner_id'),
                #0,  # appeal_owner_id - hardcoded to 0
                appeal_type_id,  # Looked up from appeal_type table
                None if pd.isna(row.get('pharmacy_ncpdp')) else row.get('pharmacy_ncpdp'),
                lob_id,  # Looked up from appeal_lob table
                None if pd.isna(row.get('price_basis')) else row.get('price_basis'),
                None if pd.isna(row.get('carrier_id')) else row.get('carrier_id'),
                None if pd.isna(row.get('account_id')) else row.get('account_id'),
                None if pd.isna(row.get('group_id')) else row.get('group_id'),
                round(float(row['reimbursed_per_unit']), 4) if pd.notna(row.get('reimbursed_per_unit')) else None,
                round(float(row['reimbursed_amt']), 4) if pd.notna(row.get('reimbursed_amt')) else None,
                None if pd.isna(row.get('date_of_fill')) else row.get('date_of_fill'),
                None if pd.isna(row.get('date_received')) else row.get('date_received'),
                None if pd.isna(row.get('due_date')) else row.get('due_date'),
                None if pd.isna(row.get('created_at')) else row.get('created_at'),
                None if pd.isna(row.get('cl_code')) else row.get('cl_code'),
                None if pd.isna(row.get('client_name')) else row.get('client_name'),
                None if pd.isna(row.get('quantity_dispensed')) else row.get('quantity_dispensed'),
                None if pd.isna(row.get('days_supply')) else row.get('days_supply'),
                None if pd.isna(row.get('drug_id')) else row.get('drug_id'),
                None if pd.isna(row.get('compound_indicator')) else row.get('compound_indicator'),
                None if pd.isna(row.get('RxNumber')) else row.get('RxNumber'),
                None if pd.isna(row.get('base_mac_flag')) else (str(row.get('base_mac_flag')).strip().upper() == 'Y'),
                None if pd.isna(row.get('plan_id')) else row.get('plan_id'),
                None if pd.isna(row.get('state_specific_base_mac_flag')) else (str(row.get('state_specific_base_mac_flag')).strip().upper() == 'Y'),
                None if pd.isna(row.get('current_claim_status')) else row.get('current_claim_status'),
                None if pd.isna(row.get('reference_number')) else row.get('reference_number'),
                None if pd.isna(row.get('claim_submit_date')) else row.get('claim_submit_date'),
                None if pd.isna(row.get('cms_cntrct_id')) else row.get('cms_cntrct_id'),
                None if pd.isna(row.get('mony_cd')) else row.get('mony_cd'),
                None if pd.isna(row.get('maclist')) else row.get('maclist'),
                None if pd.isna(row.get('g2_customer_id')) else row.get('g2_customer_id'),
                round(float(row['dispense_fee']), 4) if pd.notna(row.get('dispense_fee')) else None,
                round(float(row['nadac_clm_sub_dt']), 4) if pd.notna(row.get('nadac_clm_sub_dt')) else None,
                True if row.get('is_chain') else False,
                round(float(row['lwst_aac_unit_cost']), 4) if pd.notna(row.get('lwst_aac_unit_cost')) else None,
                None if pd.isna(row.get('claim_parent_appeal_id')) else row.get('claim_parent_appeal_id')
            )

            data_to_insert.append(values)
        
        # Step 4: UPSERT into PostgreSQL
        insert_query = f"""
        INSERT INTO {schema}.appeals (
            appeal_id, claim_number, claim_seq_number, appeal_owner_id,
            appeal_type_id, pharmacy_ncpdp, lob_id, price_basis,
            carrier_id, account_id, group_id,
            reimbursed_per_unit, reimbursed_amt,
            date_of_fill, date_received, due_date,
            created_at, cl_code, client_name,
            quantity_dispensed, days_supply, drug_id, compound_indicator,
            rxnumber, base_mac_flag, plan_id,
            state_specific_base_mac_flag, current_claim_status,
            portal_appeal_number, claim_submit_date, cms_cntrct_id, mony_cd, maclist, g2_customer_id, dispense_fee,
            nadac_clm_sub_dt, is_chain, lwst_aac_unit_cost, claim_parent_appeal_id
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s
        )
        ON CONFLICT (appeal_id) DO UPDATE SET
            claim_number = EXCLUDED.claim_number,
            claim_seq_number = EXCLUDED.claim_seq_number,
            appeal_owner_id = EXCLUDED.appeal_owner_id,
            appeal_type_id = EXCLUDED.appeal_type_id,
            pharmacy_ncpdp = EXCLUDED.pharmacy_ncpdp,
            lob_id = EXCLUDED.lob_id,
            price_basis = EXCLUDED.price_basis,
            carrier_id = EXCLUDED.carrier_id,
            account_id = EXCLUDED.account_id,
            group_id = EXCLUDED.group_id,
            reimbursed_per_unit = EXCLUDED.reimbursed_per_unit,
            reimbursed_amt = EXCLUDED.reimbursed_amt,
            date_of_fill = EXCLUDED.date_of_fill,
            date_received = EXCLUDED.date_received,
            due_date = EXCLUDED.due_date,
            created_at = EXCLUDED.created_at,
            cl_code = EXCLUDED.cl_code,
            client_name = EXCLUDED.client_name,
            quantity_dispensed = EXCLUDED.quantity_dispensed,
            days_supply = EXCLUDED.days_supply,
            drug_id = EXCLUDED.drug_id,
            compound_indicator = EXCLUDED.compound_indicator,
            rxnumber = EXCLUDED.rxnumber,
            base_mac_flag = EXCLUDED.base_mac_flag,
            plan_id = EXCLUDED.plan_id,
            state_specific_base_mac_flag = EXCLUDED.state_specific_base_mac_flag,
            current_claim_status = EXCLUDED.current_claim_status,
            portal_appeal_number = EXCLUDED.portal_appeal_number,
            claim_submit_date = EXCLUDED.claim_submit_date,
            cms_cntrct_id = EXCLUDED.cms_cntrct_id,
            mony_cd = EXCLUDED.mony_cd,
            maclist = EXCLUDED.maclist,
            g2_customer_id = EXCLUDED.g2_customer_id,
            dispense_fee = EXCLUDED.dispense_fee,
            nadac_clm_sub_dt = EXCLUDED.nadac_clm_sub_dt,
            is_chain = EXCLUDED.is_chain,
            lwst_aac_unit_cost = EXCLUDED.lwst_aac_unit_cost,
            claim_parent_appeal_id = EXCLUDED.claim_parent_appeal_id
        """
        
        execute_batch(cursor, insert_query, data_to_insert, page_size=1000)
        pg_conn.commit()
        cursor.close()
        
        return len(data_to_insert)
    
    def load_appeal_carrier(self, staging_df, pg_conn, schema):
        """
        Load appeal_carrier lookup table from staging data
        
        This table stores carrier types derived from anthem_ind column:
        - anthem_ind = 'Y' → carrier_type = 'Anthem'
        - anthem_ind = 'N' or other → carrier_type = 'Non_Anthem'
        
        Only inserts NEW carriers - skips if carrier_id already exists (DO NOTHING).
        Also detects and reports carrier_type mismatches for existing carriers.
        Stores mismatches in instance variable for email notification.
        """
        from psycopg2.extras import execute_batch
        
        # Check if required columns exist
        if 'carrier_id' not in staging_df.columns or 'anthem_ind' not in staging_df.columns:
            print(f"    ⚠️  Required columns not found in staging (carrier_id, anthem_ind)")
            return 0
        
        # Extract distinct carrier_id and anthem_ind combinations
        carrier_df = staging_df[['carrier_id', 'anthem_ind']].copy()
        
        # Filter out nulls and get distinct combinations
        carrier_df = carrier_df[carrier_df['anthem_ind'].notna()]
        carrier_df = carrier_df[carrier_df['carrier_id'].notna()]
        carrier_df = carrier_df.drop_duplicates()
        
        if len(carrier_df) == 0:
            print(f"    ⚠️  No valid carrier data found (anthem_ind or carrier_id is null)")
            return 0
        
        # Map anthem_ind to carrier_type
        carrier_df['carrier_type'] = carrier_df['anthem_ind'].apply(
            lambda x: 'Anthem' if str(x).upper() == 'Y' else 'Non_Anthem'
        )
        
        # Get existing carriers with their current carrier_type from PostgreSQL
        cursor = pg_conn.cursor()
        cursor.execute(f"SELECT carrier_id, carrier_type FROM {schema}.appeal_carrier")
        existing_carriers = {row[0]: row[1] for row in cursor.fetchall()}
        
        # Prepare data for insert - only NEW carriers
        # Also track mismatches for existing carriers
        data_to_insert = []
        skipped_count = 0
        mismatches = []
        
        for _, row in carrier_df.iterrows():
            carrier_id = str(row['carrier_id']) if row['carrier_id'] else None
            new_carrier_type = row['carrier_type']
            
            if carrier_id:
                # Check if carrier_id already exists
                if carrier_id in existing_carriers:
                    skipped_count += 1
                    # Check for carrier_type mismatch
                    existing_carrier_type = existing_carriers[carrier_id]
                    if existing_carrier_type != new_carrier_type:
                        mismatches.append({
                            'carrier_id': carrier_id,
                            'existing_type': existing_carrier_type,
                            'new_type': new_carrier_type
                        })
                else:
                    # New carrier - add to insert list
                    data_to_insert.append((carrier_id, new_carrier_type))
        
        # Store mismatches in instance variable for email notification
        self._carrier_mismatches = mismatches
        
        # Report carrier_type mismatches
        if mismatches:
            print(f"    ⚠️  CARRIER TYPE MISMATCHES DETECTED ({len(mismatches)} carriers):")
            print(f"        These carriers exist but have different carrier_type in new data:")
            for mismatch in mismatches:
                print(f"        • carrier_id={mismatch['carrier_id']}: "
                      f"DB={mismatch['existing_type']} vs NEW={mismatch['new_type']}")
        
        if len(data_to_insert) == 0:
            if mismatches:
                print(f"    ℹ️  All {skipped_count} carriers already exist - no new carriers to insert")
            else:
                print(f"    ℹ️  All {skipped_count} carriers already exist with matching types - no action needed")
            cursor.close()
            return 0
        
        # INSERT only (DO NOTHING on conflict - should not happen since we pre-filtered)
        insert_query = f"""
        INSERT INTO {schema}.appeal_carrier (carrier_id, carrier_type)
        VALUES (%s, %s)
        ON CONFLICT (carrier_id) DO NOTHING
        """
        
        execute_batch(cursor, insert_query, data_to_insert, page_size=1000)
        pg_conn.commit()
        cursor.close()
        
        print(f"    ✓ Inserted {len(data_to_insert)} new carriers (skipped {skipped_count} existing)")
        return len(data_to_insert)
    
    def store_carrier_mismatches_to_bq(self, client, env):
        """
        Store carrier mismatches to BigQuery temp table for email notification
        
        This function is called after load_appeal_carrier() to persist mismatch
        data for the email notification task.
        """
        if not hasattr(self, '_carrier_mismatches') or not self._carrier_mismatches:
            print("    ℹ️  No carrier mismatches to store")
            return
        
        import pandas as pd
        from datetime import datetime
        
        # Create temp table path
        temp_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_carrier_mismatches_temp"
        
        # Convert mismatches to DataFrame
        mismatch_df = pd.DataFrame(self._carrier_mismatches)
        mismatch_df['detected_at'] = datetime.now()
        mismatch_df['environment'] = env
        
        # Write to BigQuery (overwrite temp table each run)
        print(f"    ℹ️  Storing {len(self._carrier_mismatches)} carrier mismatches to {temp_table}")
        
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        
        job = client.load_table_from_dataframe(
            mismatch_df,
            temp_table,
            job_config=job_config
        )
        job.result()  # Wait for completion
        
        print(f"    ✓ Stored carrier mismatches to BigQuery temp table")
    
    def load_drug_price_snapshot_append_only(self, staging_df, pg_conn, schema):
        """
        Load appeal_drug_price_snapshot using INSERT only (no UPSERT)
        
        This is a history table that allows multiple snapshots per drug_id.
        We check for existing snapshots and only insert new ones.
        
        Duplicate detection based on: (drug_id, mac_effective_date, current_mac_price)
        """
        from psycopg2.extras import execute_batch
        
        # Step 1: Extract data from staging
        snapshot_columns = [
            'drug_id', 'GPI', 'current_nadac_unit_cost', 'current_awp_unit_cost',
            'current_mac_price', 'mac_eff_dt', 'mac_exprn_dt',
            'nadac_eff_dt', 'nadac_exprn_dt', 'awp_eff_dt', 'awp_exprn_dt'
        ]
        
        # Filter to only columns that exist in staging
        available_columns = staging_df.columns.tolist()
        valid_columns = [col for col in snapshot_columns if col in available_columns]
        
        # Select valid columns from pandas DataFrame
        df = staging_df[valid_columns].copy()
        rows = df.to_dict('records')
        
        # Step 2: Get existing snapshots from PostgreSQL
        cursor = pg_conn.cursor()
        cursor.execute(f"""
            SELECT drug_id, mac_effective_date, current_mac_price
            FROM {schema}.appeal_drug_price_snapshot
        """)
        existing_snapshots = {(row[0], row[1], row[2]) for row in cursor.fetchall()}
        
        # Step 3: Filter to only new snapshots
        new_snapshots = []
        skipped_count = 0
        
        for row in rows:
            drug_id = None if pd.isna(row.get('drug_id')) else row.get('drug_id')
            mac_eff_dt = None if pd.isna(row.get('mac_eff_dt')) else row.get('mac_eff_dt')
            current_mac_price = round(float(row['current_mac_price']), 4) if pd.notna(row.get('current_mac_price')) else None
            
            snapshot_key = (drug_id, mac_eff_dt, current_mac_price)
            
            if snapshot_key not in existing_snapshots:
                # Build tuple for INSERT (clean NaT/NaN values)
                values = (
                    drug_id,
                    None if pd.isna(row.get('GPI')) else row.get('GPI'),
                    round(float(row['current_nadac_unit_cost']), 4) if pd.notna(row.get('current_nadac_unit_cost')) else None,
                    round(float(row['current_awp_unit_cost']), 4) if pd.notna(row.get('current_awp_unit_cost')) else None,
                    current_mac_price,
                    mac_eff_dt,
                    None if pd.isna(row.get('mac_exprn_dt')) else row.get('mac_exprn_dt'),
                    None if pd.isna(row.get('nadac_eff_dt')) else row.get('nadac_eff_dt'),
                    None if pd.isna(row.get('nadac_exprn_dt')) else row.get('nadac_exprn_dt'),
                    None if pd.isna(row.get('awp_eff_dt')) else row.get('awp_eff_dt'),
                    None if pd.isna(row.get('awp_exprn_dt')) else row.get('awp_exprn_dt'),
                    datetime.now()  # loaded_at
                )
                new_snapshots.append(values)
            else:
                skipped_count += 1
        
        if not new_snapshots:
            cursor.close()
            return 0
        
        # Step 4: INSERT new snapshots only
        insert_query = f"""
        INSERT INTO {schema}.appeal_drug_price_snapshot (
            drug_id, gpi, current_nadac_price, current_awp_price,
            current_mac_price, mac_effective_date, mac_expiration_date,
            nadac_eff_dt, nadac_exprn_dt, awp_eff_dt, awp_exprn_dt, loaded_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        
        execute_batch(cursor, insert_query, new_snapshots, page_size=1000)
        pg_conn.commit()
        cursor.close()
        
        print(f"    ✓ Inserted {len(new_snapshots)} drug price snapshots")
        return len(new_snapshots)

    def load_vendor_pricing_scd2(self, staging_df, pg_conn, schema):
        """
        Load appeal_pricing_benchmark using SCD Type 2

        Composite key: (ndc, gpi, price_source)
        Tracked columns: undisc_unit_cost, disc_unit_cost_chain, disc_unit_cost_nonchain
        On change: expire old row (curr_ind='N', expiration_date=yesterday), insert new row
        New key: insert directly
        No change: skip
        """
        from psycopg2.extras import execute_batch
        from datetime import date, timedelta

        # Step 1: Pivot staging vendor pricing columns into per-source rows
        # Each appeal has 15 vendor columns (3 per source x 5 sources)
        source_map = {
            'nadac': ('undisc_nadac_price', 'chn_disc_nadac_price', 'non_chn_disc_nadac_price'),
            'wac': ('undisc_wac_price', 'chn_disc_wac_price', 'non_chn_disc_wac_price'),
            'pac': ('undisc_pac_price', 'chn_disc_pac_price', 'non_chn_disc_pac_price'),
            'elevate': ('undisc_elevate_price', 'chn_disc_elevate_price', 'non_chn_disc_elevate_price'),
            'card': ('undisc_cardinal_price', 'chn_disc_cardinal_price', 'non_chn_disc_cardinal_price'),
        }

        # Build unique vendor pricing rows from staging data
        # Key: (ndc, gpi, price_source) → (undisc, chain, nonchain)
        vendor_rows = {}
        rows = staging_df.to_dict('records')

        for row in rows:
            ndc = row.get('drug_id')
            gpi = row.get('GPI')
            if pd.isna(ndc) or ndc is None:
                continue

            ndc = str(ndc).strip()
            gpi = str(gpi).strip() if pd.notna(gpi) else None

            for source, (undisc_col, chain_col, nonchain_col) in source_map.items():
                undisc = row.get(undisc_col)
                chain = row.get(chain_col)
                nonchain = row.get(nonchain_col)

                # Skip if all prices are null
                if pd.isna(undisc) and pd.isna(chain) and pd.isna(nonchain):
                    continue

                key = (ndc, gpi, source)
                vendor_rows[key] = (
                    round(float(undisc), 4) if pd.notna(undisc) else None,
                    round(float(chain), 4) if pd.notna(chain) else None,
                    round(float(nonchain), 4) if pd.notna(nonchain) else None,
                )

            # floor_mac as a separate price_source
            floor_mac_val = row.get('floor_mac')
            if pd.notna(floor_mac_val):
                key = (ndc, gpi, 'floor_mac')
                vendor_rows[key] = (
                    round(float(floor_mac_val), 4),
                    None,
                    None,
                )

        if not vendor_rows:
            print(f"    ⚠ No vendor pricing data found in staging")
            return 0

        print(f"    Unique vendor pricing rows from staging: {len(vendor_rows)}")

        # Step 2: Get existing current rows from PostgreSQL
        cursor = pg_conn.cursor()
        cursor.execute(f"""
            SELECT ndc, gpi, price_source, undisc_unit_cost, disc_unit_cost_chain, disc_unit_cost_nonchain
            FROM {schema}.appeal_pricing_benchmark
            WHERE curr_ind = 'Y'
        """)

        existing = {}
        for row in cursor.fetchall():
            key = (str(row[0]).strip() if row[0] else None,
                   str(row[1]).strip() if row[1] else None,
                   str(row[2]).strip() if row[2] else None)
            existing[key] = (
                round(float(row[3]), 4) if row[3] is not None else None,
                round(float(row[4]), 4) if row[4] is not None else None,
                round(float(row[5]), 4) if row[5] is not None else None,
            )

        print(f"    Existing current rows in PG: {len(existing)}")

        # Step 3: Compare and build expire/insert lists
        today = date.today()
        yesterday = today - timedelta(days=1)
        default_exp = date(2039, 12, 31)

        to_expire = []  # Keys to expire
        to_insert = []  # New rows to insert

        for key, new_vals in vendor_rows.items():
            ndc, gpi, source = key
            if key in existing:
                old_vals = existing[key]
                if old_vals != new_vals:
                    # Changed - expire old, insert new
                    to_expire.append(key)
                    to_insert.append((ndc, gpi, source, new_vals[0], new_vals[1], new_vals[2],
                                      today, default_exp, 'Y', datetime.now(), datetime.now()))
                # else: no change, skip
            else:
                # New key - insert
                to_insert.append((ndc, gpi, source, new_vals[0], new_vals[1], new_vals[2],
                                  today, default_exp, 'Y', datetime.now(), datetime.now()))

        print(f"    Rows to expire: {len(to_expire)}")
        print(f"    Rows to insert: {len(to_insert)}")

        # Step 4: Expire changed rows
        if to_expire:
            expire_query = f"""
                UPDATE {schema}.appeal_pricing_benchmark
                SET curr_ind = 'N', expiration_date = %s, updated_at = %s
                WHERE ndc = %s AND gpi = %s AND price_source = %s AND curr_ind = 'Y'
            """
            expire_data = [(yesterday, datetime.now(), k[0], k[1], k[2]) for k in to_expire]
            execute_batch(cursor, expire_query, expire_data, page_size=1000)
            print(f"    ✓ Expired {len(to_expire)} changed rows")

        # Step 5: Insert new/changed rows
        if to_insert:
            insert_query = f"""
                INSERT INTO {schema}.appeal_pricing_benchmark
                    (ndc, gpi, price_source, undisc_unit_cost, disc_unit_cost_chain,
                     disc_unit_cost_nonchain, effective_date, expiration_date, curr_ind,
                     created_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """
            execute_batch(cursor, insert_query, to_insert, page_size=1000)
            print(f"    ✓ Inserted {len(to_insert)} new/changed rows")

        pg_conn.commit()
        cursor.close()

        return len(to_insert)

    def load_invoice_file_locations_from_temp_table(self, client, pg_conn, schema, temp_table_path):
        """
        Load appeal_invoice_file_location from BigQuery temp table
        
        The temp table is created by mac_appeals_invoice_files.py job and contains:
        - appeal_id: Appeal ID
        - file_name: Invoice file name
        - gcs_uri: Full GCS URI (gs://bucket/path/to/file)
        - processed_at: Timestamp when file was uploaded
        
        This function:
        1. Reads from BigQuery temp table using BigQuery client
        2. Checks for existing files in PostgreSQL (to avoid duplicates)
        3. Inserts only new files using INSERT (not UPSERT)
        
        Args:
            client: BigQuery client
            pg_conn: PostgreSQL connection
            schema: PostgreSQL schema name
            temp_table_path: Full BigQuery temp table path
        
        Returns:
            Number of records inserted
        """
        from psycopg2.extras import execute_batch
        
        # Check if temp table exists and has data using BigQuery client
        try:
            query = f"SELECT appeal_id, file_name, gcs_uri FROM `{temp_table_path}`"
            records = list(client.query(query).result())
            
            if len(records) == 0:
                return 0
            
            # Get existing files from PostgreSQL to avoid duplicates
            cursor = pg_conn.cursor()
            cursor.execute(f"SELECT appeal_id, file_name FROM {schema}.appeal_invoice_file_location")
            existing_files = {(row[0], row[1]) for row in cursor.fetchall()}
            
            # Filter to only new files
            new_files = []
            for row in records:
                appeal_id = int(row['appeal_id']) if row['appeal_id'] else None
                file_name = row['file_name']
                gcs_uri = row['gcs_uri']
                
                if not appeal_id or not file_name:
                    continue
                
                # Check if this (appeal_id, file_name) combination already exists
                if (appeal_id, file_name) not in existing_files:
                    new_files.append((appeal_id, file_name, gcs_uri))
            
            if len(new_files) == 0:
                cursor.close()
                return 0
            
            # Insert new files (no UPSERT needed - just skip duplicates)
            insert_query = f"""
            INSERT INTO {schema}.appeal_invoice_file_location (appeal_id, file_name, uri)
            VALUES (%s, %s, %s)
            """
            
            execute_batch(cursor, insert_query, new_files, page_size=1000)
            pg_conn.commit()
            cursor.close()
            
            print(f"    ✓ Inserted {len(new_files)} invoice file locations")
            return len(new_files)
            
        except Exception as e:
            print(f"    ✗ Error loading invoice files: {str(e)}")
            import traceback
            print(f"    {traceback.format_exc()}")
            return 0
    
    def load_table(self, staging_df, pg_conn, schema, table_name, load_strategy, table_metadata):
        """Load a specific table to PostgreSQL using UPSERT strategy"""
        
        # Map staging columns to table-specific columns using metadata
        table_data = self.extract_table_data(staging_df, table_name, table_metadata)
        
        if table_data is None or len(table_data) == 0:
            return 0
        
        cursor = pg_conn.cursor()
        
        try:
            # Always use UPSERT (ON CONFLICT DO UPDATE)
            # This ensures no data loss and handles both inserts and updates
            query = self.generate_upsert_query(schema, table_name, table_data[0].keys(), table_metadata)
            
            # Execute batch insert
            values = [tuple(row.values()) for row in table_data]
            execute_batch(cursor, query, values, page_size=1000)
            pg_conn.commit()
            
            return len(values)
            
        except Exception as e:
            pg_conn.rollback()
            raise e
        finally:
            cursor.close()
    
    def extract_table_data(self, staging_df, table_name, table_metadata):
        """Extract table-specific data from staging DataFrame using metadata"""
        from datetime import datetime
        
        # Get column mappings for this table from metadata
        if table_name not in table_metadata:
            print(f"    ⚠ No metadata found for table: {table_name}")
            return []
        
        columns_meta = table_metadata[table_name]
        
        # Sort by sort_order
        columns_meta = sorted(columns_meta, key=lambda x: x['sort_order'])
        
        # Build list of source columns to select
        source_columns = [col['source_column_nm'] for col in columns_meta]
        target_columns = [col['target_column_nm'] for col in columns_meta]
        
        # Get available columns in staging DataFrame (pandas)
        available_columns = staging_df.columns.tolist()
        
        # Filter to only columns that exist in staging (skip missing ones)
        valid_columns_idx = [i for i, col in enumerate(source_columns) if col in available_columns]
        valid_source_columns = [source_columns[i] for i in valid_columns_idx]
        valid_target_columns = [target_columns[i] for i in valid_columns_idx]
        
        # Check if this is a distinct table (drug, pharmacy)
        is_distinct = table_name in ['appeal_drug', 'appeal_pharmacy']
        
        # Identify price columns that need rounding (4 decimal places)
        price_keywords = ['price', 'cost', 'amt', 'reimbursed']
        
        # Select columns from staging DataFrame (pandas)
        try:
            df = staging_df[valid_source_columns].copy()
            
            if is_distinct:
                df = df.drop_duplicates()
            
            # Get primary key columns to check during row extraction
            temp_pk_columns = []
            if table_name in table_metadata:
                for col_meta in table_metadata[table_name]:
                    if col_meta.get('is_pk', False):
                        temp_pk_columns.append(col_meta['target_column_nm'])
            
            # Convert to list of dictionaries with target column names
            data = []
            skipped_during_extraction = 0
            
            # Convert pandas DataFrame to list of dictionaries
            rows = df.to_dict('records')
            
            for row in rows:
                row_dict = {}
                for i, source_col in enumerate(valid_source_columns):
                    target_col = valid_target_columns[i]
                    value = row.get(source_col)
                    
                    # Clean pandas NaT/NaN to None (PostgreSQL NULL)
                    if pd.isna(value):
                        value = None
                    
                    # Round ALL price/cost/amt columns to 4 decimal places
                    if value is not None and any(keyword in target_col.lower() for keyword in price_keywords):
                        try:
                            value = round(float(value), 4)
                        except (ValueError, TypeError):
                            pass  # Keep original value if conversion fails
                    
                    row_dict[target_col] = value
                
                # SKIP rows with NULL primary keys (like manual script does)
                if temp_pk_columns:
                    has_null_pk = any(row_dict.get(pk) is None for pk in temp_pk_columns)
                    if has_null_pk:
                        skipped_during_extraction += 1
                        continue  # Skip this row entirely
                
                # SPECIAL HANDLING FOR SPECIFIC TABLES
                
                # Convert Y/N strings to boolean for appeal_timeline
                if table_name == 'appeal_timeline':
                    for bool_col in ['tat_compliance', 'time_limit_met']:
                        if bool_col in row_dict and row_dict[bool_col] is not None:
                            row_dict[bool_col] = str(row_dict[bool_col]).strip().upper() == 'Y'
                
                # Add loaded_at = CURRENT_TIMESTAMP for appeal_drug_price_snapshot
                if table_name == 'appeal_drug_price_snapshot':
                    row_dict['loaded_at'] = datetime.now()
                
                data.append(row_dict)
            
            # Data is already clean (NULL PKs filtered during extraction)
            return data
            
        except Exception as e:
            print(f"    ✗ Error extracting data for {table_name}: {str(e)}")
            return []
    
    def generate_upsert_query(self, schema, table_name, columns, table_metadata):
        """Generate UPSERT query (INSERT ... ON CONFLICT DO UPDATE)"""
        
        col_str = ', '.join(columns)
        val_str = ', '.join(['%s'] * len(columns))
        
        # Get primary key columns from metadata
        pk_columns = []
        if table_name in table_metadata:
            for col_meta in table_metadata[table_name]:
                if col_meta.get('is_pk', False):
                    pk_columns.append(col_meta['target_column_nm'])
        
        # If no PK found in metadata, use first column as fallback
        if not pk_columns:
            pk_columns = [list(columns)[0]]
            print(f"    ⚠ No PK found in metadata for {table_name}, using {pk_columns[0]}")
        
        # Format PK for SQL
        if len(pk_columns) == 1:
            pk = pk_columns[0]
        else:
            pk = f"{', '.join(pk_columns)}"
        
        # Update clause (exclude primary key columns)
        update_cols = [col for col in columns if col not in pk_columns]
        
        # Handle edge case: table with only PK columns
        if not update_cols:
            # Table has only PK columns - use DO NOTHING instead of DO UPDATE
            print(f"    ℹ️  {table_name} has only PK columns, using ON CONFLICT DO NOTHING")
            query = f"""
            INSERT INTO {schema}.{table_name} ({col_str})
            VALUES ({val_str})
            ON CONFLICT ({pk}) DO NOTHING
            """
        else:
            # Normal case: UPSERT with UPDATE clause
            update_str = ', '.join([f"{col} = EXCLUDED.{col}" for col in update_cols])
            query = f"""
            INSERT INTO {schema}.{table_name} ({col_str})
            VALUES ({val_str})
            ON CONFLICT ({pk})
            DO UPDATE SET {update_str}
            """
        
        return query


def processing(sysConfName='fdl_gdp_ae_env', projConfName='mac_appeal.projConf_mac_appeal',tenantName='fdl-gdp-ae',env=None,compute_mtdt_identifier='fdl-gdp-ae-ent', targetEnv=None): # added for compute project:
    """
    Processing function for MAC Appeals PostgreSQL load
    
    Args:
        sysConfName: System configuration name
        projConfName: Project configuration name
        tenantName: Tenant name
        env: BigQuery environment (dev/test/prod) - also used for PostgreSQL target
        compute_mtdt_identifier: Compute metadata identifier
        targetEnv: Target PostgreSQL environment (DEV/TEST/PROD). If None, auto-detects from env parameter
    """
    import sys
    
    # Auto-detect environment from service account if not provided
    if env is None:
        env = get_environment_from_service_account()
    else:
        print(f"✓ Using provided environment: {env}")
    
    # Auto-detect TARGET_ENV from env parameter (dev/test/prod -> DEV/TEST/PROD)
    if targetEnv:
        target_env = targetEnv.upper()
    else:
        # Map env to TARGET_ENV (dev -> DEV, test -> TEST, prod -> PROD)
        env_lower = env.lower() if env else 'dev'
        if env_lower == 'dev':
            target_env = "DEV"
        elif env_lower == 'test':
            target_env = "TEST"
        elif env_lower == 'prod':
            target_env = "PROD"
        else:
            # Try to parse from command line args as fallback
            target_env = None
            for arg in sys.argv:
                if arg.startswith('--targetEnv='):
                    target_env = arg.split('=', 1)[1].upper()
                    break
            
            # Final fallback: default to DEV
            if not target_env:
                target_env = "DEV"
    
    # Validate TARGET_ENV
    if target_env not in ["DEV", "TEST", "PROD"]:
        raise ValueError(f"Invalid targetEnv: {target_env}. Must be DEV, TEST, or PROD")
    
    myProcessor = mac_appeals_load_postgres(
        sysConfName=sysConfName,
        projConfName=projConfName,
        tenantName=tenantName,
        env=env,
        compute_mtdt_identifier=compute_mtdt_identifier
    ) # added for compute project
    
    # Set TARGET_ENV - uses same environment as BigQuery (dev/test/prod -> DEV/TEST/PROD)
    myProcessor._target_env = target_env
    
    myProcessor.processing()

