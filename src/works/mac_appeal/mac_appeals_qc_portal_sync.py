# +
### ==================================================
###
### Script Name: MAC APPEALS QC PORTAL SYNC REPORT
###
### Description: Quality check report that compares 
###              decisioned appeals in AgentIQ (PostgreSQL)
###              against their live status in PharmacyPortal 
###              (SQL Server). Identifies appeals where the 
###              midnight sync job may have failed.
###
###              Steps:
###              1. PostgreSQL: Get appeals decisioned in last 3 days
###              2. SQL Server: Get live AppealStatus for those appeals
###              3. Compare: Find mismatches (status ≠ Pending Email / Complete)
###              4. Store: Success + mismatch in BigQuery (TRUNCATE + APPEND)
###
### Version: 1.0
###
### Date: 16-Feb-2026
###
### Author: Santosh Kumar Pottumuthu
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


# ============================================
# APPEAL STATUS CODE MAPPING (PharmacyPortal)
# ============================================
# Full status code mapping from SQL Server PharmacyPortal
PORTAL_STATUS_LABELS = {
    1: 'Submitted',
    2: 'In Progress',
    3: 'Error',
    4: 'Pending Review',
    5: 'Pending Additional Review',
    6: 'Pending Retro Review',
    7: 'Pending Email',
    8: 'Claim Not Found',
    9: 'BIN Excluded',
    10: 'BIN Excluded – In Progress',
    11: 'BIN Excluded – Claim Not Found',
    12: 'Completed',
    13: 'Pending Release',
    14: 'Pending Invoice Review',
    15: 'AgentIQ',
    99: 'Migrated/Manual Exclude'
}

# Expected portal statuses AFTER midnight sync processes AgentIQ decisions
# 7 = Pending Email, 12 = Completed
PORTAL_STATUS_PENDING_EMAIL = 7
PORTAL_STATUS_COMPLETE = 12
EXPECTED_PORTAL_STATUSES = (PORTAL_STATUS_PENDING_EMAIL, PORTAL_STATUS_COMPLETE)


class mac_appeals_qc_portal_sync(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("MAC Appeals QC Portal Sync Report - processData ....")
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
            from datetime import datetime, timedelta
            import psycopg2

            print("\n" + "=" * 80)
            print("INITIALIZING BIGQUERY CLIENT")
            print("=" * 80)
            bq_client = bigquery.Client()
            print("✓ BigQuery client initialized successfully")

            # ============================================
            # STEP 1: ENVIRONMENT DETECTION
            # ============================================
            print("\n" + "=" * 80)
            print("STEP 1: ENVIRONMENT DETECTION")
            print("=" * 80)

            env = get_environment_from_service_account()
            print(f"Environment (auto-detected): {env}")

            # ============================================
            # CONFIGURATION (from projConf - centralized, no duplication)
            # ============================================
            proj_metadata = self.projConf.metadata

            # Pass keys table (resolve {env} template from projConf)
            pass_keys_table = proj_metadata["PASS_KEYS_TABLE"].format(env=env)

            # PostgreSQL config from projConf (POSTGRES_DEV / POSTGRES_TEST / POSTGRES_PROD)
            pg_key = f"POSTGRES_{env.upper()}"
            postgres_config = proj_metadata.get(pg_key)
            if not postgres_config:
                raise ValueError(f"PostgreSQL config not found in projConf for key: {pg_key}")

            # SQL Server config from projConf
            sql_server_config = proj_metadata.get("SQL_SERVER")
            if not sql_server_config:
                raise ValueError("SQL Server config not found in projConf (key: SQL_SERVER)")

            print(f"\nPass Keys Table: {pass_keys_table}")
            print(f"PostgreSQL: {postgres_config['host']}/{postgres_config['database']} (from projConf.{pg_key})")
            print(f"SQL Server: {sql_server_config['host']}:{sql_server_config['port']}/{sql_server_config['database']} (from projConf.SQL_SERVER)")

            # ============================================
            # STEP 2: GET CREDENTIALS FROM BIGQUERY
            # ============================================
            print("\n" + "=" * 80)
            print("STEP 2: RETRIEVING CREDENTIALS")
            print("=" * 80)

            # PostgreSQL password (using password_key from projConf)
            pg_password_key = postgres_config.get('password_key', 'postgres')
            pg_pass_query = f"""
                SELECT pass_key
                FROM `{pass_keys_table}`
                WHERE env = '{pg_password_key}'
                LIMIT 1
            """
            pg_pass_result = list(bq_client.query(pg_pass_query).result())
            if not pg_pass_result:
                raise ValueError(f"PostgreSQL password not found in pass_keys table (env='{pg_password_key}')")
            pg_password = pg_pass_result[0].pass_key
            print(f"✓ Retrieved PostgreSQL password (key: {pg_password_key})")

            # SQL Server credentials (using password_key from projConf)
            sql_password_key = sql_server_config.get('password_key', 'sql_server')
            sql_creds_query = f"""
                SELECT pass_key
                FROM `{pass_keys_table}`
                WHERE env = '{sql_password_key}'
                LIMIT 1
            """
            sql_creds_result = list(bq_client.query(sql_creds_query).result())
            if not sql_creds_result:
                raise ValueError(f"SQL Server password not found in pass_keys table (env='{sql_password_key}')")
            sql_password = sql_creds_result[0].pass_key
            # User comes from projConf, password from pass_keys table
            sql_creds = {
                'user': sql_server_config['user'],
                'password': sql_password
            }
            print(f"✓ SQL Server User: {sql_creds['user']} (from projConf)")

            # ============================================
            # STEP 3: POSTGRESQL - GET DECISIONED APPEALS
            # ============================================
            print("\n" + "=" * 80)
            print("STEP 3: QUERYING POSTGRESQL - DECISIONED APPEALS (LAST 3 DAYS)")
            print("=" * 80)

            pg_conn_params = {
                'host': postgres_config['host'],
                'port': postgres_config['port'],
                'database': postgres_config['database'],
                'user': postgres_config['user'],
                'password': pg_password
            }
            if 'sslmode' in postgres_config:
                pg_conn_params['sslmode'] = postgres_config['sslmode']

            pg_conn = psycopg2.connect(**pg_conn_params)
            print(f"✓ Connected to PostgreSQL: {postgres_config['host']}/{postgres_config['database']}")

            schema = postgres_config['schema']

            # Get appeals decisioned in AgentIQ in the last 3 days
            # This mirrors the logic from the PharmacyPortal API query:
            # - decided_at IS NOT NULL
            # - appeal_decision IN ('approved', 'denied')
            # - ROW_NUMBER to get only the latest decision per appeal
            pg_query = f"""
                WITH appeals_with_completed AS (
                    SELECT DISTINCT atd.appeal_id
                    FROM {schema}.appeal_transaction_details atd
                    WHERE atd.internal_status_id = 3
                      AND atd.decided_at >= NOW() - INTERVAL '3 days'
                ),
                transaction_counts AS (
                    SELECT 
                        atd.appeal_id,
                        COUNT(*) AS transaction_count
                    FROM {schema}.appeal_transaction_details atd
                    WHERE atd.appeal_id IN (SELECT appeal_id FROM appeals_with_completed)
                    GROUP BY atd.appeal_id
                ),
                latest_transaction AS (
                    SELECT
                        atd.appeal_id,
                        atd.internal_status_id AS latest_status_id,
                        ad.name AS latest_decision,
                        atd.decided_at AS latest_decided_at,
                        ROW_NUMBER() OVER (
                            PARTITION BY atd.appeal_id
                            ORDER BY atd.updated_at DESC
                        ) AS row_num
                    FROM {schema}.appeal_transaction_details atd
                    LEFT JOIN {schema}.appeal_decision ad
                        ON atd.appeal_decision_id = ad.id
                    WHERE atd.appeal_id IN (SELECT appeal_id FROM appeals_with_completed)
                )
                SELECT
                    lt.appeal_id,
                    tc.transaction_count,
                    lt.latest_status_id,
                    lt.latest_decision,
                    lt.latest_decided_at
                FROM latest_transaction lt
                JOIN transaction_counts tc ON lt.appeal_id = tc.appeal_id
                WHERE lt.row_num = 1
                ORDER BY lt.latest_decided_at DESC NULLS LAST
            """

            pg_cursor = pg_conn.cursor()
            pg_cursor.execute(pg_query)
            pg_rows = pg_cursor.fetchall()

            # Store as dict: {appeal_id: {transaction_count, latest_status_id, latest_decision, latest_decided_at}}
            pg_decisions = {}
            for row in pg_rows:
                appeal_id = row[0]
                pg_decisions[appeal_id] = {
                    'transaction_count': row[1],
                    'latest_status_id': row[2],
                    'latest_decision': row[3],
                    'latest_decided_at': row[4]
                }

            pg_cursor.close()
            pg_conn.close()
            print(f"✓ PostgreSQL connection closed")
            print(f"✓ Found {len(pg_decisions)} appeals with Completed transactions in last 3 days")

            if not pg_decisions:
                print("\n⚠ No decisioned appeals found in the last 3 days. Nothing to check.")
                print("Truncating report table to prevent stale data in email...")
                report_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agent_iq_pharmacy_portal_sync_qc_report"
                bq_client.query(f"TRUNCATE TABLE `{report_table}`").result()
                print(f"✓ Report table truncated: {report_table}")
                print("Skipping QC report - no data to compare.")
                return 'success'


            # ============================================
            # STEP 4: SQL SERVER - GET LIVE PORTAL STATUS
            # ============================================
            print("\n" + "=" * 80)
            print("STEP 4: QUERYING SQL SERVER - LIVE PORTAL STATUS")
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

            sql_conn = pymssql.connect(
                server=sql_server_config['host'],
                port=sql_server_config['port'],
                user=sql_creds['user'], 
                password=sql_creds['password'],
                database=sql_server_config['database']
            )
            print(f"✓ Connected to SQL Server: {sql_server_config['host']}:{sql_server_config['port']}/{sql_server_config['database']}")

            # Build comma-separated appeal_ids for IN clause
            appeal_ids_list = list(pg_decisions.keys())
            appeal_ids_csv = ",".join([str(aid) for aid in appeal_ids_list])

            sql_query = f"""
                SELECT 
                    a.MACAppealId AS appeal_id,
                    a.AppealStatus AS portal_status,
                    a.IsReopened AS is_reopened
                FROM [PharmacyPortal].[dbo].[MACAppeal] a
                WHERE a.MACAppealId IN ({appeal_ids_csv})
            """

            sql_cursor = sql_conn.cursor()
            sql_cursor.execute(sql_query)
            sql_rows = sql_cursor.fetchall()

            # Store as dict: {appeal_id: {portal_status, is_reopened}}            
            portal_statuses = {}
            for row in sql_rows:
                appeal_id = row[0]
                portal_statuses[appeal_id] = {
                    'portal_status': row[1],
                    'is_reopened': row[2]
                }

            sql_cursor.close()
            sql_conn.close()
            print(f"✓ SQL Server connection closed")
            print(f"✓ Retrieved portal status + is_reopened for {len(portal_statuses)} appeals")

            # ============================================
            # STEP 5: COMPARE AND BUILD FULL REPORT
            # ============================================
            # Logic:
            # 1. Statuses align (NPP = Pending Email or Completed) → "Successful Sync"
            # 2. AgentIQ latest = Completed, NPP ≠ expected, IsReopened = 0 → "Unsuccessful Sync"
            # 3. AgentIQ latest = Completed, NPP ≠ expected, IsReopened = 1 → "Reopened in NPP"
            # 4. AgentIQ latest = Processing, txn_count > 1 → "Successful Sync but Reopened in AgentIQ"
            # 5. Appeal not found in NPP → "Unsuccessful Sync"
            
            print("\n" + "=" * 80)
            print("STEP 5: COMPARING AGENTIQ DECISIONS VS PORTAL STATUS")
            print("=" * 80)
            
            AGENTIQ_STATUS_COMPLETED = 3
            AGENTIQ_STATUS_PROCESSING = 2

            synced_count = 0
            mismatch_count = 0
            not_found_count = 0
            report_rows = []
            count_successful_sync = 0
            count_unsuccessful_sync = 0
            count_reopened_npp = 0
            count_reopened_agentiq = 0
            count_not_found = 0
            count_needs_review = 0

            for appeal_id, aiq in pg_decisions.items():
                portal = portal_statuses.get(appeal_id)

                latest_status_id = aiq['latest_status_id']
                txn_count = aiq['transaction_count']
                latest_decision = aiq['latest_decision']
                latest_decided_at = str(aiq['latest_decided_at']) if aiq['latest_decided_at'] else None

                # Resolve AgentIQ status label
                if latest_status_id == AGENTIQ_STATUS_COMPLETED:
                    agentiq_status_label = 'Completed'
                elif latest_status_id == AGENTIQ_STATUS_PROCESSING:
                    agentiq_status_label = 'Processing'
                else:
                    agentiq_status_label = str(latest_status_id)

                # Base row
                row = {
                    'appeal_id': appeal_id,
                    'agentiq_status': agentiq_status_label,
                    'agentiq_latest_decision': latest_decision,
                    'agentiq_decided_date': latest_decided_at,
                    'transaction_count': txn_count,
                    'portal_status_id': None,
                    'portal_status': None,
                    'npp_is_reopened': None,
                    'sync_status': None,
                    'remarks': None
                }

                if portal is None:
                    # CASE 5: Not found in NPP
                    row['portal_status'] = 'NOT FOUND IN PORTAL'
                    row['sync_status'] = 'Unsuccessful Sync'
                    row['remarks'] = 'Appeal not found in PharmacyPortal'
                    count_not_found += 1
                    count_unsuccessful_sync += 1

                else:
                    portal_status_id = portal['portal_status']
                    is_reopened = portal['is_reopened']
                    status_label = PORTAL_STATUS_LABELS.get(portal_status_id, str(portal_status_id))

                    row['portal_status_id'] = portal_status_id
                    row['portal_status'] = status_label
                    row['npp_is_reopened'] = is_reopened

                    if portal_status_id in EXPECTED_PORTAL_STATUSES and latest_status_id == AGENTIQ_STATUS_COMPLETED:
                        # CASE 1: Statuses align → Successful Sync
                        row['sync_status'] = 'Success'
                        row['remarks'] = 'Synced successfully'
                        count_successful_sync += 1

                    elif latest_status_id == AGENTIQ_STATUS_COMPLETED and (is_reopened == False or is_reopened is None):
                        # CASE 2: AgentIQ=Completed, NPP≠expected, IsReopened=False
                        row['sync_status'] = 'Unsuccessful Sync'
                        row['remarks'] = f'AgentIQ Completed but NPP status is {status_label} (not reopened)'
                        count_unsuccessful_sync += 1

                    elif latest_status_id == AGENTIQ_STATUS_COMPLETED and is_reopened == True:
                        # CASE 3: AgentIQ=Completed, NPP≠expected, IsReopened=True
                        row['sync_status'] = 'Reopened in NPP'
                        row['remarks'] = f'Appeal reopened in NPP - current NPP status: {status_label}'
                        count_reopened_npp += 1
                    #Actually I'm using txn_count just to figure out if an appeal is reopened in AgentIQ again.
                    #If someone clicks on process appeal and immediately changes decision and clicks on save , there will be 2 transactions with the latest one being the reopened one. And it's internal status can't be completed, unit and unless it's decisioned again.
                    elif portal_status_id in EXPECTED_PORTAL_STATUSES and (latest_status_id == AGENTIQ_STATUS_PROCESSING and txn_count > 1):
                        # CASE 4: Latest AgentIQ = Processing, but was completed before
                        row['sync_status'] = 'Successful Sync but Reopened in AgentIQ'
                        row['remarks'] = f'Appeal reopened in AgentIQ (txn count: {txn_count}) - currently Processing'
                        count_reopened_agentiq += 1
                    #In SQL Server if an Appeal is not in either Pending Complete / Email and if it's live status is Processing in AgentIQ then we're considering that AgentIQ decision was never sent to PSOT - Discussed and approved by Abhisehk!
                    elif portal_status_id not in EXPECTED_PORTAL_STATUSES and (latest_status_id == AGENTIQ_STATUS_PROCESSING and txn_count > 1):
                        # CASE 6: Latest AgentIQ = Processing, was completed before but NPP status is not expected
                        row['sync_status'] = 'Not yet Synced - Reopened in AgentIQ'
                        row['remarks'] = f'Appeal reopened in AgentIQ (txn count: {txn_count}) but NPP status is {status_label} (not reopened)'
                        count_unsuccessful_sync += 1
                    else:
                        # Edge case: unexpected combination
                        row['sync_status'] = 'Needs Review'
                        row['remarks'] = f'Unexpected: AgentIQ status={agentiq_status_label}, NPP={status_label}, txn_count={txn_count}, IsReopened={is_reopened}'
                        count_needs_review += 1

                report_rows.append(row)

            summary = {
                'total_appeals': len(pg_decisions),
                'successful_sync': count_successful_sync,
                'unsuccessful_sync': count_unsuccessful_sync,
                'reopened_npp': count_reopened_npp,
                'reopened_agentiq': count_reopened_agentiq,
                'not_found': count_not_found,
                'needs_review': count_needs_review,
                'total_decisioned': len(pg_decisions),
                'synced': synced_count,
                'mismatches': mismatch_count,
                'not_found': not_found_count
            }

            print(f"\n📊 QC Results:")
            print(f"  Total Appeals (Last 3 Days):           {summary['total_appeals']}")
            print(f"  ✓ Successful Sync:                     {summary['successful_sync']}")
            print(f"  ✗ Unsuccessful Sync:                   {summary['unsuccessful_sync']}")
            print(f"    - Not found in portal:               {summary['not_found']}")
            print(f"  ↻ Reopened in NPP:                     {summary['reopened_npp']}")
            print(f"  ↻ Successful Sync but Reopened in AIQ: {summary['reopened_agentiq']}")


            # ============================================
            # STEP 6: STORE QC REPORT IN BIGQUERY
            # ============================================
            # DAG will read this table and send the email
            print("\n" + "=" * 80)
            print("STEP 6: STORING QC REPORT IN BIGQUERY")
            print("=" * 80)

            import pandas as pd

            report_df = pd.DataFrame(report_rows)
            report_df['portal_status_id'] = report_df['portal_status_id'].astype('Int64')

            # Sort: Unsuccessful first, then by appeal_id
            sort_order = {'Unsuccessful Sync': 0, 'Not yet Synced - Reopened in AgentIQ': 1, 'Reopened in NPP': 2, 'Successful Sync but Reopened in AgentIQ': 3, 'Needs Review': 4, 'Success': 5}
            report_df['_sort'] = report_df['sync_status'].map(sort_order)
            report_df = report_df.sort_values(['_sort', 'appeal_id']).drop(columns=['_sort']).reset_index(drop=True)

            # Add metadata columns for audit
            report_df['qc_run_at'] = datetime.now()
            report_df['environment'] = env

            # --- Table 1: REPORT (TRUNCATE) ---
            # DAG reads this table to build the email (always latest run only)
            report_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agent_iq_pharmacy_portal_sync_qc_report"
            job_config_report = bigquery.LoadJobConfig(
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            )
            load_job = bq_client.load_table_from_dataframe(
                report_df, report_table, job_config=job_config_report
            )
            load_job.result()
            print(f"✓ Report table (TRUNCATE): {len(report_df)} rows → {report_table}")
            print(f"  - Synced: {synced_count}")
            print(f"  - Mismatches: {mismatch_count}")
            print(f"  - Not found in portal: {not_found_count}")

            # --- Table 2: HISTORY (APPEND) - Mismatches only ---
            # Only unsuccessful syncs accumulated over time for historical audit
            mismatch_df = report_df[report_df['sync_status'] != 'Success'].copy()
            hist_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agent_iq_pharmacy_portal_sync_qc_report_hist"
            job_config_hist = bigquery.LoadJobConfig(
                write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            )
            load_job = bq_client.load_table_from_dataframe(
                mismatch_df, hist_table, job_config=job_config_hist
            )
            load_job.result()
            print(f"✓ History table (APPEND): {len(mismatch_df)} mismatch rows → {hist_table}")

            # ============================================
            # STEP 7: GENERATE EXCEL AND UPLOAD TO GCS
            # ============================================
            # DAG downloads this file from GCS and attaches to email
            # (openpyxl is available on Dataproc but NOT on Airflow worker)
            print("\n" + "=" * 80)
            print("STEP 7: GENERATING EXCEL REPORT AND UPLOADING TO GCS")
            print("=" * 80)

            report_date_str = datetime.now().strftime('%Y-%m-%d')
            xlsx_filename = f"AgentIQ-PharmacyPortal-Sync-{report_date_str}.xlsx"
            local_xlsx_path = f"/tmp/{xlsx_filename}"

            # Pretty-label columns for the Excel attachment
            excel_df = report_df[['appeal_id', 'portal_status', 'sync_status']].rename(columns={
                'appeal_id': 'Appeal ID',
                'portal_status': 'Portal Status',
                'sync_status': 'Sync Status'
            })
            excel_df.to_excel(local_xlsx_path, index=False, engine='openpyxl')
            print(f"✓ Excel generated: {local_xlsx_path} ({len(excel_df)} rows)")

            # Upload to GCS
            gcs_bucket_name = f"fdl-gdp-ae-ent-cmk-{env}"
            gcs_object_path = f"macappeal/AgentIQ_NPP_Sync_QC_Report/{xlsx_filename}"
            storage_client = storage.Client()
            gcs_bucket = storage_client.get_bucket(gcs_bucket_name)
            blob = gcs_bucket.blob(gcs_object_path)
            blob.upload_from_filename(local_xlsx_path)
            print(f"✓ Excel uploaded to gs://{gcs_bucket_name}/{gcs_object_path}")

            # Cleanup local file
            if os.path.exists(local_xlsx_path):
                os.remove(local_xlsx_path)

            # ============================================
            # SUMMARY
            # ============================================
            print("\n" + "=" * 80)
            print("QC PORTAL SYNC REPORT COMPLETE")
            print("=" * 80)
            print(f"Environment: {env.upper()}")
            print(f"Total Decisioned: {summary['total_decisioned']}")
            print(f"Synced: {summary['synced']}")
            print(f"Mismatches: {summary['mismatches']}")
            print(f"Report table: {report_table} (TRUNCATE - latest run)")
            print(f"History table: {hist_table} (APPEND - mismatches only)")
            print(f"Excel report: gs://{gcs_bucket_name}/{gcs_object_path}")
            print(f"Email will be sent by DAG task")
            print("=" * 80)

            return_from_main = 'success'

        except Exception as e:
            print("Error in QC Portal Sync Report")
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='mac_appeal.projConf_mac_appeal',tenantName='fdl-gdp-ae',env=None,compute_mtdt_identifier='fdl-gdp-ae-ent'):
    # Auto-detect environment from service account if not provided
    if env is None:
        env = get_environment_from_service_account()
    else:
        print(f"✓ Using provided environment: {env}")
    
    myProcessor=mac_appeals_qc_portal_sync(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
    myProcessor.processing()

