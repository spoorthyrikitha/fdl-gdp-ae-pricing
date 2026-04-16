# +
### ==================================================
###
### Script Name: MAC APPEALS LOAD AI RECOMMENDATIONS
###
### Description: load ai recommendations to postgres from bigquery
###
### Version: 1.0
###
### Date: 09-Nov-2024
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


class mac_appeals_load_ai_recommendations(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("MAC Appeals Load AI Recommendations - processData ....")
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
            import psycopg2
            from psycopg2.extras import execute_batch
            import time
            
            print("\n" + "=" * 80)
            print("INITIALIZING BIGQUERY CLIENT")
            print("=" * 80)
            client = bigquery.Client()
            print("✓ BigQuery client initialized successfully")

            print("\n" + "=" * 80)
            print("ENVIRONMENT DETECTION")
            print("=" * 80)
            
            # Auto-detect environment from service account
            env = get_environment_from_service_account()
            print(f"Environment (auto-detected): {env}")
            print("=" * 80)
            
            # Hardcoded table names (environment-specific)
            ai_status_table = f"anbc-{env}.fdl_gdp_ds_ent_sandbox_{env}.appeal_runner_run_status_{env}"
            ai_output_table = f"anbc-{env}.fdl_gdp_ds_ent_sandbox_{env}.appeal_runner_pipeline_output_{env}"
            ai_control_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_ai_load_control"
            ai_qc_reject_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_ai_qc_rejects"
            pass_keys_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_pass_keys"
            
            # ================================================================
            # POSTGRESQL CONFIGURATION (ENVIRONMENT-SPECIFIC)
            # ================================================================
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
            # ================================================================
            
            print(f"\nAI Status Table: {ai_status_table}")
            print(f"AI Output Table: {ai_output_table}")
            print(f"Control Table: {ai_control_table}")
            print(f"QC Reject Table: {ai_qc_reject_table}")
            print(f"PostgreSQL: {postgres_config['host']}/{postgres_config['database']}")
            
            # Polling configuration
            poll_interval_minutes = 15
            max_poll_duration_minutes = 90
            max_polls = max_poll_duration_minutes // poll_interval_minutes
            
            # ================================================================
            # STEP 1: POLL FOR NEW AI OUTPUTS
            # ================================================================
            print("\n" + "=" * 80)
            print("STEP 1: POLLING FOR NEW AI OUTPUTS")
            print("=" * 80)
            print(f"Poll Interval: {poll_interval_minutes} minutes")
            print(f"Max Duration: {max_poll_duration_minutes} minutes")
            print(f"Max Polls: {max_polls}")
            
            # Get last processed timestamp from control table
            try:
                control_query = f"""
                    SELECT 
                        last_run_ts,
                        last_processed_at
                    FROM `{ai_control_table}`
                    LIMIT 1
                """
                control_result = list(client.query(control_query).result())
                
                if control_result:
                    last_run_ts = str(control_result[0].last_run_ts)
                    print(f"✓ Last processed timestamp: {last_run_ts}")
                else:
                    # First run - use yesterday's date
                    from datetime import date, timedelta
                    yesterday = date.today() - timedelta(days=1)
                    last_run_ts = f"{yesterday} 00:00:00"
                    print(f"⚠ No control record found, using: {last_run_ts}")
                    
                    # Create control table entry
                    create_query = f"""
                        INSERT INTO `{ai_control_table}` (last_run_ts, last_processed_at, total_run_ids, total_appeals_processed)
                        VALUES (TIMESTAMP('{last_run_ts}'), CURRENT_TIMESTAMP(), 0, 0)
                    """
                    client.query(create_query).result()
                    print("✓ Created initial control record")
            
            except Exception as e:
                print(f"⚠ Error reading control table: {e}")
                # Create control table if it doesn't exist
                create_table_query = f"""
                    CREATE TABLE IF NOT EXISTS `{ai_control_table}` (
                        last_run_ts TIMESTAMP,
                        last_processed_at TIMESTAMP,
                        total_run_ids INT64,
                        total_appeals_processed INT64
                    )
                """
                client.query(create_table_query).result()
                print("✓ Created control table")
                
                from datetime import date, timedelta
                yesterday = date.today() - timedelta(days=1)
                last_run_ts = f"{yesterday} 00:00:00"
                
                insert_query = f"""
                    INSERT INTO `{ai_control_table}` (last_run_ts, last_processed_at, total_run_ids, total_appeals_processed)
                    VALUES (TIMESTAMP('{last_run_ts}'), CURRENT_TIMESTAMP(), 0, 0)
                """
                client.query(insert_query).result()
                print(f"✓ Initialized control table with: {last_run_ts}")
            
            # Poll for new run_ids
            poll_count = 0
            all_run_ids = []
            
            while poll_count < max_polls:
                poll_count += 1
                print(f"\n📊 Poll #{poll_count}/{max_polls}")
                print(f"   Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
                
                # Query for new run_ids
                status_query = f"""
                    SELECT DISTINCT
                        run_id,
                        run_ts,
                        complete_flag,
                        success_appeals,
                        fail_appeals
                    FROM `{ai_status_table}`
                    WHERE run_ts > TIMESTAMP('{last_run_ts}')
                      AND complete_flag = 'I'
                    ORDER BY run_ts DESC
                """
                
                try:
                    results = list(client.query(status_query).result())
                    
                    if results:
                        new_run_ids = [row.run_id for row in results]
                        all_run_ids.extend(new_run_ids)
                        max_run_ts = max([row.run_ts for row in results])
                        
                        # Calculate total appeals from status table
                        total_success = sum([row.success_appeals or 0 for row in results])
                        total_fail = sum([row.fail_appeals or 0 for row in results])
                        
                        print(f"   ✓ Found {len(new_run_ids)} new run_ids")
                        print(f"   Run IDs: {new_run_ids}")
                        print(f"   Max run_ts: {max_run_ts}")
                        print(f"   Success appeals: {total_success}")
                        print(f"   Failed appeals: {total_fail}")
                        print(f"   Total appeals: {total_success + total_fail}")
                        
                        # Update last_run_ts for next poll
                        last_run_ts = str(max_run_ts)
                        
                    else:
                        print(f"   ⚠ No new run_ids found")
                
                except Exception as e:
                    print(f"   ✗ Error querying status table: {e}")
                
                # Wait before next poll (unless last poll or found run_ids)
                if poll_count < max_polls and not all_run_ids:
                    wait_seconds = poll_interval_minutes * 60
                    print(f"   ⏳ Waiting {poll_interval_minutes} minutes before next poll...")
                    time.sleep(wait_seconds)
                elif all_run_ids:
                    print(f"   ✓ Found run_ids, stopping poll")
                    break
            
            # Check results
            if not all_run_ids:
                current_date = datetime.now().strftime('%Y-%m-%d')
                message = f"No AI output found for {current_date}'s appeals after {max_poll_duration_minutes} minutes of polling"
                print(f"\n⚠ {message}")
                print("Skipping AI load - no new data to process")
                return 'skipped_no_data'
            
            # Remove duplicates
            unique_run_ids = list(set(all_run_ids))
            
            print("\n" + "=" * 80)
            print("POLLING COMPLETE")
            print("=" * 80)
            print(f"Total polls: {poll_count}")
            print(f"Unique run_ids found: {len(unique_run_ids)}")
            print(f"Run IDs: {unique_run_ids}")
            print("=" * 80)
            
            # ================================================================
            # STEP 2: PULL AI OUTPUT DATA
            # ================================================================
            print("\n" + "=" * 80)
            print("STEP 2: PULLING AI OUTPUT DATA FROM BIGQUERY")
            print("=" * 80)
            
            run_ids_str = "', '".join(unique_run_ids)
            ai_output_query = f"""
                SELECT 
                    appeal_id,
                    at_run_id as run_id,
                    extracted__unit_price as invoice_unit_cost,
                    safe.PARSE_DATE('%m/%d/%Y', extracted__invoice_date) as invoice_date,
                    decision as recommendation_decision,
                    override_unit_price as recommended_granted_price,
                    pharmacy_response as recommended_pharmacy_message,
                    CAST(confidence AS FLOAT64) * 100 as confidence_pct,
                    created_at as generated_at,
                    extracted__wholesaler_name as wholesaler_name,
                    flag__ndc_found_on_invoice as ndc_found_on_invoice,
                    flag__pharmacy_info_matches as pharmacy_info_matches,
                    flag__date_invoice_valid as date_invoice_valid,
                    flag__wholesaler_name_found_on_invoice as wholesaler_name_found_on_invoice,
                    flag__drug_info_matches_invoice as drug_info_matches_invoice,
                    flag__file_not_invoice as file_not_invoice,
                    flag__file_not_corrupt as corrupt_file,
                    flag__within_10_percent_nadac as within_10_percent_nadac,
                    flag__federal_plan as federal_plan, 
                    flag__medicare_plan as medicare_plan, 
                    flag__reimbursed_over_invoice as reimbursed_over_invoice, 
                    flag__state_mac_list as state_mac_list,
                    pharmacy_response_approve as pharmacy_response_approved,
                    pharmacy_response_denial as pharmacy_response_denied,
                    extracted__ndc_code as ndc_code,
                    flag__within_nadac_threshold as within_nadac_threshold,
                    nadac_threshold_used,
                    created_at
                FROM `{ai_output_table}`
                WHERE at_run_id IN ('{run_ids_str}')
            """
            
            ai_results = list(client.query(ai_output_query).result())
            print(f"✓ Pulled {len(ai_results)} AI recommendation records")
            
            if not ai_results:
                print("⚠ No AI output records found for run_ids")
                return 'skipped_no_records'
            
            # ================================================================
            # STEP 3: GET LATEST INSTANCE PER APPEAL
            # ================================================================
            print("\n" + "=" * 80)
            print("STEP 3: GETTING LATEST INSTANCE PER APPEAL")
            print("=" * 80)
            
            appeals_dict = {}
            for row in ai_results:
                appeal_id = str(row.appeal_id)
                created_at = row.created_at
                
                if appeal_id not in appeals_dict:
                    appeals_dict[appeal_id] = row
                else:
                    # Keep the latest based on created_at
                    if created_at > appeals_dict[appeal_id].created_at:
                        appeals_dict[appeal_id] = row
            
            latest_appeals = list(appeals_dict.values())
            print(f"✓ Identified {len(latest_appeals)} unique appeals (latest instances)")
            
            # ================================================================
            # STEP 4: QC VALIDATION - FLAG COLUMNS
            # ================================================================
            print("\n" + "=" * 80)
            print("STEP 4: PERFORMING QC VALIDATION")
            print("=" * 80)
            
            flag_columns = [
                'ndc_found_on_invoice',
                'pharmacy_info_matches',
                'date_invoice_valid',
                'wholesaler_name_found_on_invoice',
                'drug_info_matches_invoice',
                'file_not_invoice',
                'corrupt_file',
                'federal_plan', 
                'medicare_plan', 
                'reimbursed_over_invoice', 
                'state_mac_list',
                'within_nadac_threshold'
            ]
            
            qc_passed = []
            qc_failed = []
            
            for row in latest_appeals:
                appeal_id = str(row.appeal_id)
                has_invalid_flags = False
                invalid_flags_list = []
                
                for flag_col in flag_columns:
                    value = getattr(row, flag_col, None)
                    
                    if value is None:
                        continue
                    
                    str_value = str(value).lower() if value is not None else ''
                    
                    if str_value == 'none':
                        has_invalid_flags = True
                        invalid_flags_list.append(f"{flag_col}='none'")
                    elif str_value not in ('true', 'false', 't', 'f', '1', '0', ''):
                        has_invalid_flags = True
                        invalid_flags_list.append(f"{flag_col}='{value}'")
                
                if has_invalid_flags:
                    qc_failed.append({
                        'appeal_id': appeal_id,
                        'run_id': row.run_id,
                        'qc_reason': 'invalid_flag_values',
                        'qc_details': '; '.join(invalid_flags_list),
                        'rejected_at': datetime.now()
                    })
                else:
                    qc_passed.append(row)
            
            print(f"✓ QC Passed: {len(qc_passed)} appeals")
            print(f"✗ QC Failed: {len(qc_failed)} appeals (invalid flag values)")
            
            # ================================================================
            # STEP 5: GET POSTGRESQL PASSWORD
            # ================================================================
            print("\n" + "=" * 80)
            print("STEP 5: RETRIEVING POSTGRESQL CREDENTIALS")
            print("=" * 80)
            
            pass_keys_query = f"""
                SELECT pass_key
                FROM `{pass_keys_table}`
                WHERE env = 'postgres'
                LIMIT 1
            """
            
            pass_result = list(client.query(pass_keys_query).result())
            if not pass_result:
                raise ValueError("PostgreSQL password not found in pass_keys table (env='postgres')")
            pg_password = pass_result[0].pass_key
            print("✓ Retrieved PostgreSQL password")
            
            # ================================================================
            # STEP 6: CONNECT TO POSTGRESQL AND CHECK DECIDED APPEALS
            # ================================================================
            print("\n" + "=" * 80)
            print("STEP 6: CONNECTING TO POSTGRESQL")
            print("=" * 80)
            
            conn_params = {
                'host': postgres_config['host'],
                'port': postgres_config['port'],
                'database': postgres_config['database'],
                'user': postgres_config['user'],
                'password': pg_password
            }
            
            if 'sslmode' in postgres_config:
                conn_params['sslmode'] = postgres_config['sslmode']
            
            pg_conn = psycopg2.connect(**conn_params)
            print(f"✓ Connected to PostgreSQL: {postgres_config['host']}/{postgres_config['database']}")
            
            # Get decided appeal_ids (internal_status_id IN (1, 2) means finalized/locked)
            schema = postgres_config['schema']
            decided_query = f"""
                SELECT DISTINCT atd.appeal_id
                FROM {schema}.appeal_transaction_details atd
                WHERE atd.internal_status_id IN (1, 2)
            """
            
            cursor = pg_conn.cursor()
            cursor.execute(decided_query)
            decided_appeal_ids = set([str(row[0]) for row in cursor.fetchall()])
            print(f"✓ Found {len(decided_appeal_ids)} decided appeals (internal_status_id IN (1, 2))")
            
            # Get existing appeal_ids in AI recommendation table
            existing_query = f"""
                SELECT appeal_id
                FROM {schema}.appeal_ai_recommendation
            """
            
            cursor.execute(existing_query)
            existing_appeal_ids = set([str(row[0]) for row in cursor.fetchall()])
            print(f"✓ Found {len(existing_appeal_ids)} existing AI recommendations")
            
            # ================================================================
            # STEP 7: CATEGORIZE APPEALS FOR LOAD
            # ================================================================
            print("\n" + "=" * 80)
            print("STEP 7: CATEGORIZING APPEALS FOR LOAD")
            print("=" * 80)
            
            to_insert = []
            to_update = []
            decided_rejects = []
            
            for row in qc_passed:
                appeal_id = str(row.appeal_id)
                
                if appeal_id in existing_appeal_ids:
                    if appeal_id in decided_appeal_ids:
                        # Existing + Decided = Reject
                        decided_rejects.append({
                            'appeal_id': appeal_id,
                            'run_id': row.run_id,
                            'qc_reason': 'appeal_already_finalized',
                            'qc_details': 'Appeal has internal_status_id IN (1, 2) - finalized/locked',
                            'rejected_at': datetime.now()
                        })
                    else:
                        # Existing + Not Decided = Update
                        to_update.append(row)
                else:
                    # New appeal = Insert
                    to_insert.append(row)
            
            print(f"✓ To INSERT: {len(to_insert)} appeals")
            print(f"✓ To UPDATE: {len(to_update)} appeals")
            print(f"✗ Decided Rejects: {len(decided_rejects)} appeals")
            
            # ================================================================
            # STEP 8: PERFORM UPSERT TO POSTGRESQL
            # ================================================================
            print("\n" + "=" * 80)
            print("STEP 8: LOADING TO POSTGRESQL")
            print("=" * 80)
            
            def safe_bool(value):
                """Convert various boolean representations to Python bool"""
                if value is None or value == '':
                    return None
                if isinstance(value, bool):
                    return value
                str_val = str(value).lower().strip()
                if str_val in ('', 'none', 'null', 'nan'):
                    return None
                return str_val in ('true', '1', 't', 'yes')
            
            def safe_decimal(value, decimals=4):
                """Convert to decimal with rounding"""
                if value is None or value == '':
                    return None
                try:
                    return round(float(value), decimals)
                except (ValueError, TypeError):
                    return None
            
            # Prepare data for UPSERT
            all_records = to_insert + to_update
            
            if all_records:
                upsert_query = f"""
                    INSERT INTO {schema}.appeal_ai_recommendation (
                        appeal_id,
                        invoice_unit_cost,
                        recommendation_decision,
                        recommended_granted_price,
                        recommended_effective_date,
                        recommended_pharmacy_message,
                        confidence_pct,
                        generated_at,
                        wholesaler_name,
                        ndc_found_on_invoice,
                        pharmacy_info_matches,
                        date_invoice_valid,
                        wholesaler_name_found_on_invoice,
                        drug_info_matches_invoice,
                        file_not_invoice,
                        corrupt_file,
                        pharmacy_response_approved,
                        pharmacy_response_denied,
                        invoice_date,
                        federal_plan,
                        medicare_plan,
                        reimbursed_over_invoice,
                        state_mac_list,
                        extracted_ndc_code,
                        within_nadac_threshold,
                        nadac_threshold_used
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (appeal_id)
                    DO UPDATE SET
                        invoice_unit_cost = EXCLUDED.invoice_unit_cost,
                        recommendation_decision = EXCLUDED.recommendation_decision,
                        recommended_granted_price = EXCLUDED.recommended_granted_price,
                        recommended_effective_date = EXCLUDED.recommended_effective_date,
                        recommended_pharmacy_message = EXCLUDED.recommended_pharmacy_message,
                        confidence_pct = EXCLUDED.confidence_pct,
                        generated_at = EXCLUDED.generated_at,
                        wholesaler_name = EXCLUDED.wholesaler_name,
                        ndc_found_on_invoice = EXCLUDED.ndc_found_on_invoice,
                        pharmacy_info_matches = EXCLUDED.pharmacy_info_matches,
                        date_invoice_valid = EXCLUDED.date_invoice_valid,
                        wholesaler_name_found_on_invoice = EXCLUDED.wholesaler_name_found_on_invoice,
                        drug_info_matches_invoice = EXCLUDED.drug_info_matches_invoice,
                        file_not_invoice = EXCLUDED.file_not_invoice,
                        corrupt_file = EXCLUDED.corrupt_file,
                        pharmacy_response_approved = EXCLUDED.pharmacy_response_approved,
                        pharmacy_response_denied = EXCLUDED.pharmacy_response_denied,
                        invoice_date = EXCLUDED.invoice_date,
                        federal_plan = EXCLUDED.federal_plan,
                        medicare_plan = EXCLUDED.medicare_plan,
                        reimbursed_over_invoice =  EXCLUDED.reimbursed_over_invoice,
                        state_mac_list = EXCLUDED.state_mac_list,
                        extracted_ndc_code = EXCLUDED.extracted_ndc_code,
                        within_nadac_threshold = EXCLUDED.within_nadac_threshold,
                        nadac_threshold_used = EXCLUDED.nadac_threshold_used
                """
                
                values = []
                for row in all_records:
                    values.append((
                        int(row.appeal_id),
                        safe_decimal(row.invoice_unit_cost),
                        row.recommendation_decision,
                        safe_decimal(row.recommended_granted_price),
                        None,  # recommended_effective_date - not available in AI output
                        row.recommended_pharmacy_message,
                        safe_decimal(row.confidence_pct),
                        row.generated_at,
                        row.wholesaler_name,
                        safe_bool(row.ndc_found_on_invoice),
                        safe_bool(row.pharmacy_info_matches),
                        safe_bool(row.date_invoice_valid),
                        safe_bool(row.wholesaler_name_found_on_invoice),
                        safe_bool(row.drug_info_matches_invoice),
                        safe_bool(row.file_not_invoice),
                        safe_bool(row.corrupt_file),
                        row.pharmacy_response_approved,
                        row.pharmacy_response_denied,
                        row.invoice_date,
                        safe_bool(row.federal_plan),
                        safe_bool(row.medicare_plan),
                        safe_bool(row.reimbursed_over_invoice),
                        safe_bool(row.state_mac_list),
                        row.ndc_code,
                        safe_bool(row.within_nadac_threshold),
                        row.nadac_threshold_used
                    ))
                
                execute_batch(cursor, upsert_query, values, page_size=1000)
                pg_conn.commit()
                print(f"✓ Successfully loaded {len(all_records)} AI recommendations")
            else:
                print("⚠ No records to load")
            
            cursor.close()
            pg_conn.close()
            
            # ================================================================
            # STEP 9: LOG QC REJECTS TO BIGQUERY
            # ================================================================
            print("\n" + "=" * 80)
            print("STEP 9: LOGGING QC REJECTS TO BIGQUERY")
            print("=" * 80)
            
            all_rejects = qc_failed + decided_rejects
            
            if all_rejects:
                # Create QC reject table if not exists
                create_qc_table_query = f"""
                    CREATE TABLE IF NOT EXISTS `{ai_qc_reject_table}` (
                        appeal_id STRING,
                        run_id STRING,
                        qc_reason STRING,
                        qc_details STRING,
                        rejected_at TIMESTAMP
                    )
                """
                client.query(create_qc_table_query).result()
                
                # Insert rejects
                reject_rows = [
                    {
                        'appeal_id': str(reject['appeal_id']),
                        'run_id': reject['run_id'],
                        'qc_reason': reject['qc_reason'],
                        'qc_details': reject['qc_details'],
                        'rejected_at': reject['rejected_at'].isoformat()
                    }
                    for reject in all_rejects
                ]
                
                errors = client.insert_rows_json(ai_qc_reject_table, reject_rows)
                if errors:
                    print(f"⚠ Errors inserting QC rejects: {errors}")
                else:
                    print(f"✓ Logged {len(all_rejects)} QC rejects")
            else:
                print("✓ No QC rejects to log")
            
            # ================================================================
            # STEP 10: UPDATE CONTROL TABLE
            # ================================================================
            print("\n" + "=" * 80)
            print("STEP 10: UPDATING CONTROL TABLE")
            print("=" * 80)
            
            # Delete and insert to ensure clean update (single row control table)
            delete_query = f"DELETE FROM `{ai_control_table}` WHERE TRUE"
            client.query(delete_query).result()
            
            insert_query = f"""
                INSERT INTO `{ai_control_table}` (last_run_ts, last_processed_at, total_run_ids, total_appeals_processed)
                VALUES (
                    TIMESTAMP('{last_run_ts}'), 
                    CURRENT_TIMESTAMP(), 
                    {len(unique_run_ids)}, 
                    {len(all_records)}
                )
            """
            client.query(insert_query).result()
            print(f"✓ Updated control table (Run IDs: {len(unique_run_ids)}, Appeals: {len(all_records)})")
            
            # ================================================================
            # FINAL STATISTICS
            # ================================================================
            print("\n" + "=" * 80)
            print("MAC APPEALS AI LOAD COMPLETE - STATISTICS")
            print("=" * 80)
            print(f"Total Run IDs: {len(unique_run_ids)}")
            print(f"Total AI Records: {len(ai_results)}")
            print(f"Unique Appeals: {len(latest_appeals)}")
            print(f"QC Passed: {len(qc_passed)}")
            print(f"QC Failed: {len(all_rejects)}")
            print(f"  - Invalid Flags: {len(qc_failed)}")
            print(f"  - Already Decided: {len(decided_rejects)}")
            print(f"Inserted: {len(to_insert)}")
            print(f"Updated: {len(to_update)}")
            print(f"Total Loaded: {len(all_records)}")
            print("=" * 80)

        except Exception as e:
            print("Error loading AI recommendations to postgres")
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
    
    myProcessor=mac_appeals_load_ai_recommendations(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()

