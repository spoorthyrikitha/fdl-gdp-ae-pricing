# +
### ==================================================
###
### Script Name: MAC APPEALS POSTGRES TO BIGQUERY SYNC
###
### Description: Daily sync of PostgreSQL agent_iq tables to BigQuery
###              - Template-based: Works for all configured tables dynamically
###              - Partitioned append strategy (BEST PRACTICE for backup/audit)
###              - Environment-aware (DEV/TEST/PROD)
###              - FK-respecting load order
###              - Historical tracking (daily partitions with PERMANENT retention)
###              - Comprehensive error handling and statistics tracking
###
### Load Strategy (BEST PRACTICE):
###              - APPEND mode with daily partitioning
###              - Maintains complete history for audit/compliance
###              - PERMANENT retention (no auto-expiration)
###              - Point-in-time recovery capability for all time
###              - Change tracking over entire history
###
### Tables Synced (15 total):
###              - Core: appeal_drug, appeal_pharmacy
###              - Main: appeals, appeal_drug_price_snapshot
###              - Details: appeal_ai_recommendation, appeal_assignment, appeal_feedback,
###                         appeal_invoice_file_location, appeal_timeline
###              - Transactions: appeal_transaction_details, appeal_override, appeal_override_history
###              - History: appeal_transaction_history, appeal_rules, appeal_rules_history
###
### Excluded Tables (14 total - reference/user management):
###              - appeal_decision, appeal_internal_status (reference tables)
###              - appeal_type, appeal_user, appeal_user_history, appeal_user_role,
###                appeal_state, appeal_role, appeal_role_permission, appeal_override_old,
###                appeal_permission, appeal_override_event, appeal_lob, appeal_assignment_rules
###
### Version: 1.0
###
### Date: 11-Nov-2024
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
import re
import traceback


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


import psycopg2
from psycopg2.extras import execute_batch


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
    """
    try:
        import requests
        metadata_server = "http://metadata.google.internal/computeMetadata/v1/"
        metadata_flavor = {'Metadata-Flavor': 'Google'}
        
        # Get service account email
        sa_url = metadata_server + "instance/service-accounts/default/email"
        response = requests.get(sa_url, headers=metadata_flavor, timeout=5)
        
        if response.status_code == 200:
            service_account = response.text
            print(f"Service Account: {service_account}")
            
            # Extract environment from service account domain
            # Format: fdl-gdp-de-sa-{env}@anbc-{env}-fdl-gdp-ae.iam.gserviceaccount.com
            if '@anbc-' in service_account:
                env_part = service_account.split('@anbc-')[1].split('-')[0]  # Extract 'dev', 'test', or 'prod'
                print(f"Detected environment: {env_part.upper()}")
                return env_part
    
    except Exception as e:
        print(f"Could not detect environment from metadata server: {e}")
    
    # Fallback: return 'dev' as default
    print("Defaulting to environment: dev")
    return 'dev'


class mac_appeals_sync_postgres_to_bq(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("MAC Appeals Sync Postgres to BigQuery - processData ....")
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
            # ================================================================
            # STEP 1: ENVIRONMENT DETECTION
            # ================================================================
            print("\n" + "="*80)
            print("STEP 1: ENVIRONMENT DETECTION")
            print("="*80)
            
            # Get environment from class (passed from DAG via processing() function)
            env = self.env
            target_env = env.upper()
            
            print(f"\nEnvironment: {target_env}")
            print(f"BigQuery Project: anbc-{env}")
            print(f"BigQuery Dataset: fdl_gdp_ae_ent_enr_{env}")
            
            # ================================================================
            # STEP 2: POSTGRESQL CONFIGURATION
            # ================================================================
            print("\n" + "="*80)
            print("STEP 2: POSTGRESQL CONFIGURATION")
            print("="*80)
            
            postgres_configs = {
                'dev': {
                    'host': '10.252.173.123',
                    'port': 5432,
                    'database': 'dsmart_dev',
                    'user': 'fdl_gdp_ae_dsmart_user',
                    'schema': 'agent_iq'
                },
                'test': {
                    'host': '10.247.163.214',
                    'port': 5432,
                    'database': 'dsmart_test',
                    'user': 'fdl_gdp_ae_dsmart_user',
                    'schema': 'agent_iq',
                    'sslmode': 'require'
                },
                'prod': {
                    'host': '10.247.10.210',
                    'port': 5432,
                    'database': 'dsmart_prod',
                    'user': 'fdl_gdp_ae_dsmart_user',
                    'schema': 'agent_iq',
                    'sslmode': 'require'
                }
            }
            
            postgres_config = postgres_configs[env]
            
            print(f"✓ PostgreSQL Configuration:")
            print(f"  Host: {postgres_config['host']}")
            print(f"  Port: {postgres_config['port']}")
            print(f"  Database: {postgres_config['database']}")
            print(f"  Schema: {postgres_config['schema']}")
            if 'sslmode' in postgres_config:
                print(f"  SSL Mode: {postgres_config['sslmode']}")
            
            # ================================================================
            # STEP 3: BIGQUERY CONFIGURATION
            # ================================================================
            print("\n" + "="*80)
            print("STEP 3: BIGQUERY CONFIGURATION")
            print("="*80)
            
            bq_project = f"anbc-{env}"
            bq_dataset = f"fdl_gdp_ae_ent_enr_{env}"
            bq_pass_keys_table = f"{bq_project}.{bq_dataset}.agnt_iq_appls_pass_keys"
            
            print(f"BigQuery Project: {bq_project}")
            print(f"BigQuery Dataset: {bq_dataset}")
            print(f"Pass Keys Table: {bq_pass_keys_table}")
            
            # ================================================================
            # STEP 4: TABLES TO SYNC (FK-RESPECTING ORDER)
            # ================================================================
            print("\n" + "="*80)
            print("STEP 4: TABLES TO SYNC")
            print("="*80)
            
            # CRITICAL: Load order respects foreign key dependencies!
            # Parent tables must be loaded before child tables
            tables_to_sync = [
                # Level 1: Core data tables (no FK dependencies)
                "appeal_drug",
                "appeal_pharmacy",
                "appeal_user",
                
                # Level 2: Main tables (depend on Level 1)
                "appeal_drug_price_snapshot",  # depends on appeal_drug
                "appeals",                      # depends on appeal_drug, appeal_pharmacy
                
                # Level 3: Detail tables (depend on appeals)
                "appeal_ai_recommendation",
                #"appeal_assignment",
                "appeal_feedback",
                "appeal_invoice_file_location",
                "appeal_timeline",
                "appeal_transaction_details",
                
                # Level 4: Override/history tables (depend on transactions)
                "appeal_override",             # depends on appeal_transaction_details
                "appeal_override_history",     # depends on appeal_transaction_details
                "appeal_transaction_history",  # depends on appeals
                
                # Level 5: Rules tables
                "appeal_rules",
                "appeal_rules_history",
                "appeal_rule_scope",
                "appeal_assignment_rules", 
                "appeal_state",
                "appeal_type"
            ]
            
            print(f"Total tables to sync: {len(tables_to_sync)}")
            print("\nLoad order (respecting FK dependencies):")
            for i, table in enumerate(tables_to_sync, 1):
                print(f"  {i:2d}. {table}")
            
            print(f"\nExcluded tables (14 total - reference/user management):")
            excluded_tables = [
                "appeal_decision", "appeal_internal_status",  # Reference - not synced
                "appeal_user_history", "appeal_user_role",
                "appeal_role", "appeal_role_permission", "appeal_override_old",
                "appeal_permission", "appeal_override_event", "appeal_lob"
            ]
            for table in excluded_tables:
                print(f"  - {table}")
            
            # ================================================================
            # STEP 5: GET POSTGRESQL PASSWORD FROM BIGQUERY
            # ================================================================
            print("\n" + "="*80)
            print("STEP 5: RETRIEVING POSTGRESQL PASSWORD")
            print("="*80)
            
            # Use BigQuery client (Dataproc service account has permissions - no impersonation needed)
            from google.cloud import bigquery as bq
            
            # Initialize BigQuery client with default credentials (Dataproc SA)
            bq_client = bq.Client(project=f"anbc-{env}-fdl-gdp-ae")
            print(f"  BigQuery client initialized (using Dataproc SA credentials)")
            
            # Query pass_keys table for PostgreSQL password
            pass_keys_query = f"""
                SELECT pass_key 
                FROM `{bq_pass_keys_table}`
                WHERE env = 'postgres'
                LIMIT 1
            """
            
            print(f"  Querying: {bq_pass_keys_table}")
            pg_creds_result = list(bq_client.query(pass_keys_query).result())
            
            if not pg_creds_result:
                error_msg = f"PostgreSQL credentials not found in {bq_pass_keys_table}"
                print(f"\n✗ ERROR: {error_msg}")
                raise ValueError(error_msg)
            
            password = pg_creds_result[0].pass_key
            
            if not password:
                error_msg = "PostgreSQL password is empty in pass_keys table"
                print(f"\n✗ ERROR: {error_msg}")
                raise ValueError(error_msg)
            
            print(f"✓ Retrieved PostgreSQL credentials successfully")
            
            # ================================================================
            # STEP 6: CONNECT TO POSTGRESQL
            # ================================================================
            print("\n" + "="*80)
            print("STEP 6: CONNECTING TO POSTGRESQL")
            print("="*80)
            
            conn_params = {
                'host': postgres_config['host'],
                'port': postgres_config['port'],
                'database': postgres_config['database'],
                'user': postgres_config['user'],
                'password': password
            }
            
            if 'sslmode' in postgres_config:
                conn_params['sslmode'] = postgres_config['sslmode']
                print(f"  SSL Mode: {postgres_config['sslmode']}")
            
            pg_conn = psycopg2.connect(**conn_params)
            
            print(f"✓ Connected to PostgreSQL {target_env}")
            print(f"  {postgres_config['host']}:{postgres_config['port']}/{postgres_config['database']}")
            
            # ================================================================
            # STEP 7: SYNC ALL TABLES
            # ================================================================
            print("\n" + "="*80)
            print("STEP 7: SYNCING TABLES TO BIGQUERY")
            print("="*80)
            
            sync_stats = {
                'tables_synced': 0,
                'tables_failed': 0,
                'total_rows_synced': 0,
                'table_details': [],
                'failed_tables': []  # Track failed table names for error reporting
            }
            
            for table_name in tables_to_sync:
                try:
                    print(f"\n  ► Processing: {table_name}")
                    print(f"    {'─'*70}")
                    
                    # Step 7a: Read from PostgreSQL
                    pg_table = f"{postgres_config['schema']}.{table_name}"
                    bq_table = f"{bq_project}.{bq_dataset}.agnt_iq_{table_name}"
                    
                    print(f"    Source: {pg_table}")
                    print(f"    Target: {bq_table}")
                    
                    # Read all data from PostgreSQL table
                    cursor = pg_conn.cursor()
                    cursor.execute(f"SELECT COUNT(*) FROM {pg_table}")
                    row_count = cursor.fetchone()[0]
                    print(f"    Rows in PostgreSQL: {row_count:,}")
                    
                    if row_count == 0:
                        print(f"    ⚠️  Table is empty, skipping")
                        sync_stats['table_details'].append({
                            'table': table_name,
                            'rows': 0,
                            'status': 'skipped_empty'
                        })
                        continue
                    
                    # Read table using psycopg2 (more reliable than JDBC)
                    cursor = pg_conn.cursor()
                    
                    # Fetch all data
                    print(f"    Fetching data from PostgreSQL...")
                    cursor.execute(f"SELECT * FROM {pg_table}")
                    
                    # Get column names from PostgreSQL
                    column_names = [desc[0] for desc in cursor.description]
                    
                    # Fetch all rows
                    rows = cursor.fetchall()
                    cursor.close()
                    
                    print(f"    Fetched {len(rows):,} rows")
                    
                    # Convert to pandas DataFrame
                    import pandas as pd
                    df_pandas = pd.DataFrame(rows, columns=column_names)
                    
                    # Add synced_at timestamp for partitioning and sync_date for reference
                    from datetime import datetime as dt
                    df_pandas['synced_at'] = dt.now()
                    df_pandas['sync_date'] = dt.now().date()
                    
                    df_count = len(df_pandas)
                    print(f"    Loaded to DataFrame: {df_count:,} rows")
                    
                    # Get today's date for partition display
                    today = datetime.now().strftime('%Y-%m-%d')
                    
                    # Step 7b: Write to BigQuery using BigQuery client (APPEND mode with partitioning)
                    print(f"    Writing to BigQuery (partition: {today})...")
                    
                    from google.cloud import bigquery as bq
                    # Initialize BigQuery client with job submission project
                    job_project = f"anbc-{env}-fdl-gdp-ae"
                    bq_client = bq.Client(project=job_project)
                    
                    # Configure load job - partition on synced_at (no clustering)
                    job_config = bq.LoadJobConfig(
                        write_disposition=bq.WriteDisposition.WRITE_APPEND,
                        time_partitioning=bq.TimePartitioning(
                            type_=bq.TimePartitioningType.DAY,
                            field='synced_at'
                        )
                    )
                    
                    # Load DataFrame to BigQuery
                    load_job = bq_client.load_table_from_dataframe(
                        df_pandas,
                        bq_table,
                        job_config=job_config
                    )
                    
                    load_job.result()  # Wait for job to complete
                    
                    print(f"    ✓ Synced successfully: {df_count:,} rows")
                    print(f"    ✓ Appended to partition: {today}")
                    
                    sync_stats['tables_synced'] += 1
                    sync_stats['total_rows_synced'] += df_count
                    sync_stats['table_details'].append({
                        'table': table_name,
                        'rows': df_count,
                        'status': 'success'
                    })
                    
                except Exception as table_err:
                    error_msg = str(table_err)
                    print(f"    ✗ Failed to sync {table_name}: {error_msg}")
                    print(traceback.format_exc())
                    sync_stats['tables_failed'] += 1
                    sync_stats['failed_tables'].append(table_name)
                    sync_stats['table_details'].append({
                        'table': table_name,
                        'rows': 0,
                        'status': f'failed: {error_msg[:100]}'
                    })
                    # IMPORTANT: Continue processing remaining tables but will fail DAG at end
            
            # Close PostgreSQL connection
            pg_conn.close()
            print(f"\n✓ PostgreSQL connection closed")
            
            # ================================================================
            # STEP 8: SUMMARY
            # ================================================================
            print("\n" + "="*80)
            print("SYNC COMPLETE")
            print("="*80)
            
            print(f"\n📊 Summary:")
            print(f"  Tables synced successfully: {sync_stats['tables_synced']}")
            print(f"  Tables failed: {sync_stats['tables_failed']}")
            print(f"  Total rows synced: {sync_stats['total_rows_synced']:,}")
            print(f"  End time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            
            print(f"\n📋 Details:")
            for detail in sync_stats['table_details']:
                status_icon = "✓" if detail['status'] == 'success' else "✗"
                print(f"  {status_icon} {detail['table']:40s} {detail['rows']:>10,} rows - {detail['status']}")
            
            # ================================================================
            # STEP 9: FAIL DAG IF ANY TABLE FAILED
            # ================================================================
            if sync_stats['tables_failed'] > 0:
                failed_tables_str = ", ".join(sync_stats['failed_tables'])
                error_msg = f"SYNC FAILED: {sync_stats['tables_failed']} table(s) failed to sync: [{failed_tables_str}]"
                print(f"\n" + "="*80)
                print(f"❌ {error_msg}")
                print("="*80)
                # Set return value to failure message - this will fail the DAG
                return_from_main = error_msg

        except Exception as e:
            print("Error syncing postgres to bigquery")
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='mac_appeal.projConf_mac_appeal',tenantName='fdl-gdp-ae',env=None,compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    # Auto-detect environment from service account if not provided
    if env is None:
        env = get_environment_from_service_account()
    else:
        print(f"✓ Using provided environment: {env}")
    
    myProcessor=mac_appeals_sync_postgres_to_bq(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()

