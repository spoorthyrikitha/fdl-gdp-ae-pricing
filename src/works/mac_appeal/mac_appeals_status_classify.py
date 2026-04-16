# +
### ==================================================
###
### Script Name: MAC APPEALS STATUS CLASSIFY
###
### Description: Classify & enrich appeals with
###              load_status and load_reason for
###              user-friendly display. Reads raw
###              appeals from BQ, checks PG for loaded
###              IDs, applies classification rules,
###              writes to BQ status table.
###
### Version: 1.0
###
### Date: 09-Apr-2026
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


# -

def get_environment_from_service_account():
    """Auto-detect environment (dev/test/prod) from the GCE metadata service account."""
    try:
        import requests
        metadata_url = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email"
        headers = {"Metadata-Flavor": "Google"}
        response = requests.get(metadata_url, headers=headers, timeout=5)

        if response.status_code == 200:
            sa_email = response.text.strip()
            print(f"Service account: {sa_email}")

            if 'prod' in sa_email.lower():
                print(f"Detected environment: prod")
                return 'prod'
            elif 'test' in sa_email.lower():
                print(f"Detected environment: test")
                return 'test'
            else:
                print(f"Detected environment: dev")
                return 'dev'
        else:
            print(f"Failed to get service account from metadata server (status: {response.status_code})")

    except Exception as e:
        print(f"Error querying metadata server: {e}")
        print(f"  This is normal if running locally (not on cluster)")

    print(f"Defaulting to environment: dev")
    return 'dev'


class mac_appeals_status_classify(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("MAC Appeals Status Classify - processData ....")
        print("Target DB info:{} ".format(self.sysConf.targetDB))
        print("Classname info:{} ".format(self.__class__.__name__))
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")

        from datetime import datetime, date, timedelta
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** Start time: {} ******************************".format(current_time))
        return_from_main = 'success'
        import traceback
        import re
        try:
            from google.cloud import bigquery
            import pandas as pd
            import numpy as np

            print("\n" + "=" * 80)
            print("METADATA CONFIGURATION")
            print("=" * 80)
            print(f"my_dict keys: {list(self.my_dict.keys())}")

            print("\n" + "=" * 80)
            print("INITIALIZING BIGQUERY CLIENT")
            print("=" * 80)
            bq_client = bigquery.Client()
            print("BigQuery client initialized successfully")

            print("\n" + "=" * 80)
            print("LOADING TABLE REFERENCES FROM METADATA")
            print("=" * 80)

            # Get table references from metadata
            pass_keys_table = self.my_dict.get("PASS KEYS TABLE")
            source_table = self.my_dict.get("MAC APPEALS STATUS ALL RO")
            target_table = self.my_dict.get("MAC APPEALS STATUS WR")
            buffer_hist_table = self.my_dict.get("AGENT IQ APPEALS BUFFER HIST WR")

            if not pass_keys_table:
                raise ValueError("PASS KEYS TABLE not found in metadata (my_dict)")
            if not source_table:
                raise ValueError("MAC APPEALS STATUS ALL RO not found in metadata (my_dict)")
            if not target_table:
                raise ValueError("MAC APPEALS STATUS WR not found in metadata (my_dict)")
            if not buffer_hist_table:
                raise ValueError("AGENT IQ APPEALS BUFFER HIST WR not found in metadata (my_dict)")

            print(f"\nPass Keys Table: {pass_keys_table}")
            print(f"Source Table: {source_table}")
            print(f"Target Table: {target_table}")
            print(f"Buffer Hist Table: {buffer_hist_table}")

            # ============================================
            # ENVIRONMENT DETECTION
            # ============================================
            print("\n" + "=" * 80)
            print("ENVIRONMENT DETECTION")
            print("=" * 80)

            env = get_environment_from_service_account()
            print(f"Environment (auto-detected): {env}")

            # ============================================
            # CONSTANTS
            # ============================================
            APPEAL_STATUS_MAP = {
                1: 'Submitted',
                2: 'In Progress',
                3: 'Error',
                4: 'Pending Review',
                5: 'Pending Additional Review',
                6: 'Pending Retro Review',
                7: 'Pending Email',
                8: 'Claim Not Found',
                9: 'BIN Excluded',
                10: 'BIN Excluded - In Progress',
                11: 'BIN Excluded - Claim Not Found',
                12: 'Completed',
                13: 'Pending Release',
                14: 'Pending Invoice Review',
                15: 'Agent IQ',
                99: 'Migrated/Manual Exclude'
            }

            VALID_STATUSES = {4, 5, 14, 15}
            CONDITIONAL_STATES = {'TN', 'IA', 'LA', 'NC', 'WA', 'MD', 'KY', 'NJ', 'PA', 'ID'}

            # ============================================
            # STEP 1: READ RAW APPEALS FROM BQ
            # ============================================
            print("\n" + "=" * 80)
            print("STEP 1: READING RAW APPEALS FROM BIGQUERY")
            print("=" * 80)

            query = f"SELECT * FROM `{source_table}`"
            df = bq_client.query(query).result().to_dataframe()
            print(f"  Read {len(df):,} appeals from {source_table}")

            if len(df) == 0:
                print("  No data found in source table. Ensure extract step ran first.")
                raise ValueError("No data in source table")

            # ============================================
            # STEP 2: FETCH LOADED APPEAL IDS FROM PG
            # ============================================
            print("\n" + "=" * 80)
            print("STEP 2: FETCHING LOADED APPEAL IDS FROM POSTGRESQL")
            print("=" * 80)

            # Environment-specific PostgreSQL configuration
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

            postgres_config = postgres_configs.get(env)
            if not postgres_config:
                raise ValueError(f"PostgreSQL configuration not found for environment: {env}")

            print(f"Using PostgreSQL: {env} - {postgres_config['host']}:{postgres_config['port']}/{postgres_config['database']}")

            # Get PostgreSQL credentials from pass_keys table
            print("Getting PostgreSQL credentials...")
            query = f"SELECT pass_key FROM `{pass_keys_table}` WHERE env = 'postgres' LIMIT 1"
            pg_creds_list = list(bq_client.query(query).result())

            if not pg_creds_list or not pg_creds_list[0]['pass_key']:
                raise ValueError("PostgreSQL credentials not found in pass_keys table")

            pg_password = pg_creds_list[0]['pass_key']
            print("Retrieved PostgreSQL credentials")

            # Connect to PostgreSQL
            import psycopg2

            conn_params = {
                'host': postgres_config['host'],
                'port': postgres_config['port'],
                'database': postgres_config['database'],
                'user': postgres_config['user'],
                'password': pg_password
            }

            if 'sslmode' in postgres_config:
                conn_params['sslmode'] = postgres_config['sslmode']

            pg_schema = postgres_config['schema']

            pg_conn = psycopg2.connect(**conn_params)
            pg_cursor = pg_conn.cursor()

            pg_cursor.execute(f"SELECT DISTINCT appeal_id FROM {pg_schema}.appeals")
            loaded_appeal_ids = {row[0] for row in pg_cursor.fetchall()}
            print(f"  Found {len(loaded_appeal_ids):,} appeal IDs already loaded in Agent IQ")

            pg_cursor.execute(f"""
                SELECT appeal_id, created_at
                FROM {pg_schema}.appeals
                WHERE created_at IS NOT NULL
            """)
            loaded_at_map = {row[0]: row[1] for row in pg_cursor.fetchall()}
            print(f"  Found {len(loaded_at_map):,} appeals with created_at timestamps")

            pg_cursor.close()
            pg_conn.close()
            print("  PostgreSQL connection closed")

            # ============================================
            # STEP 2b: FETCH BUFFER HISTORY FROM BQ
            # ============================================
            print("\n" + "=" * 80)
            print("STEP 2b: FETCHING BUFFER HISTORY APPEAL IDS FROM BIGQUERY")
            print("=" * 80)

            buffer_query = f"""
                SELECT DISTINCT appeal_id
                FROM `{buffer_hist_table}`
                WHERE date_received < DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
            """
            buffer_rows = list(bq_client.query(buffer_query).result())
            buffer_appeal_ids = {row.appeal_id for row in buffer_rows}
            print(f"  Found {len(buffer_appeal_ids):,} appeals in buffer_hist with date_received < yesterday")

            # ============================================
            # STEP 3: CLASSIFICATION LOGIC
            # ============================================
            print("\n" + "=" * 80)
            print("STEP 3: CLASSIFYING APPEALS")
            print("=" * 80)

            today = date.today()
            yesterday = today - timedelta(days=1)
            classify_now = datetime.now()

            df['load_status'] = 'Pending'
            df['load_reason'] = ('Please wait till 2 PM CST for the appeal to be loaded. '
                                 'If not loaded yet, please reach out to the Agent IQ team')
            df['evaluated_at'] = classify_now

            # Rule 6 (lowest priority - applied first, higher-priority rules overwrite)
            mask_recent_fill = df['date_of_fill'].apply(lambda x: x >= yesterday if pd.notna(x) else False)
            df.loc[mask_recent_fill, 'load_status'] = 'To Be Loaded'
            df.loc[mask_recent_fill, 'load_reason'] = (
                'The claim linked with this appeal is not yet available in EDP '
                'and will be loaded tomorrow'
            )

            # Rule 4: In buffer_hist with date_received < yesterday (claim info missing)
            mask_buffer = (
                df['mac_appeal_id'].isin(buffer_appeal_ids)
                & ~df['mac_appeal_id'].isin(loaded_appeal_ids)
            )
            df.loc[mask_buffer, 'load_status'] = 'Will Not Be Loaded'
            df.loc[mask_buffer, 'load_reason'] = (
                'The claim information is missing for this appeal. '
                'Please reach out to the Agent IQ team'
            )

            # Rule 3: Batch appeals (B-prefix) for conditional states
            mask_batch = (
                df['appeal_status'].isin(VALID_STATUSES)
                & df['state'].apply(lambda x: str(x).strip().upper() in CONDITIONAL_STATES if pd.notna(x) else False)
                & df['reference_number'].apply(lambda x: str(x).strip().upper().startswith('B') if pd.notna(x) else False)
            )
            df.loc[mask_batch, 'load_status'] = 'Will Not Be Loaded'
            df.loc[mask_batch, 'load_reason'] = (
                'Batch appeals for states TN, IA, LA, NC, WA, MD, KY, NJ, PA, ID '
                'are currently out of scope for Agent IQ'
            )

            # Rule 2: Invalid appeal status
            mask_invalid_status = ~df['appeal_status'].isin(VALID_STATUSES)
            df.loc[mask_invalid_status, 'load_status'] = 'Will Not Be Loaded'
            df.loc[mask_invalid_status, 'load_reason'] = df.loc[mask_invalid_status, 'appeal_status'].apply(
                lambda s: f'This appeal has a status of {s} and Agent IQ does not load appeals with this status'
            )

            # Rule 1: Already loaded in Agent IQ
            mask_loaded = df['mac_appeal_id'].isin(loaded_appeal_ids)
            df.loc[mask_loaded, 'load_status'] = 'Loaded'
            df.loc[mask_loaded, 'load_reason'] = 'The appeal is already available in Agent IQ'

            # Rule 0 (highest priority - Heritage carrier, overwrites all others)
            mask_heritage = df['carrier'].apply(
                lambda x: str(x).strip().upper() == '21US' if pd.notna(x) else False
            )
            df.loc[mask_heritage, 'load_status'] = 'Will Not Be Loaded'
            df.loc[mask_heritage, 'load_reason'] = (
                'The Appeal is linked with Heritage Claim and it wont be loaded to RxClaim'
            )

            status_counts = df['load_status'].value_counts()
            print("  Classification results:")
            for status, count in status_counts.items():
                print(f"    {status}: {count:,}")

            # ============================================
            # STEP 4: ENRICH WITH DERIVED COLUMNS
            # ============================================
            print("\n" + "=" * 80)
            print("STEP 4: ENRICHING WITH DERIVED COLUMNS")
            print("=" * 80)

            # Appeal status description
            df['appeal_status_desc'] = df['appeal_status'].map(APPEAL_STATUS_MAP).fillna('Unknown')

            # Days since created
            df['days_since_created'] = df['rec_create_ts'].apply(
                lambda x: (today - x.date()).days if pd.notna(x) else None
            )

            # Days until due
            df['days_until_due'] = df['due_date'].apply(
                lambda x: (x - today).days if pd.notna(x) else None
            )

            # Overdue flag
            df['is_overdue'] = df['due_date'].apply(
                lambda x: x < today if pd.notna(x) else False
            )

            # Appeal age bucket
            def age_bucket(days):
                if pd.isna(days):
                    return 'Unknown'
                if days < 1:
                    return '< 1 day'
                elif days <= 3:
                    return '1-3 days'
                elif days <= 7:
                    return '4-7 days'
                elif days <= 14:
                    return '8-14 days'
                elif days <= 30:
                    return '15-30 days'
                else:
                    return '30+ days'

            df['appeal_age_bucket'] = df['days_since_created'].apply(age_bucket)

            # Estimated load date
            def get_estimated_load_date(row):
                if row['load_status'] == 'Loaded':
                    return None
                elif row['load_status'] == 'To Be Loaded':
                    return today + timedelta(days=1)
                elif row['load_status'] == 'Pending':
                    return today
                else:
                    return None

            df['estimated_load_date'] = df.apply(get_estimated_load_date, axis=1)

            # Last loaded at (from PostgreSQL created_at for loaded appeals)
            df['last_loaded_at'] = df['mac_appeal_id'].map(loaded_at_map)

            print("  Derived columns added:")
            print("    - appeal_status_desc")
            print("    - days_since_created")
            print("    - days_until_due")
            print("    - is_overdue")
            print("    - appeal_age_bucket")
            print("    - estimated_load_date")
            print("    - last_loaded_at")

            # ============================================
            # STEP 5: REORDER COLUMNS
            # ============================================
            column_order = [
                # Primary identifiers
                'mac_appeal_id',
                'reference_number',
                'claim_number',
                'claim_sequence_number',

                # Status & reason (main value for users)
                'load_status',
                'load_reason',
                'estimated_load_date',

                # Appeal context
                'appeal_status',
                'appeal_status_desc',
                'state',
                'carrier',
                'ncpdp',
                'issue_code',
                'line_of_business_indicator',

                # Timing & urgency
                'rec_create_ts',
                'days_since_created',
                'appeal_age_bucket',
                'due_date',
                'days_until_due',
                'is_overdue',
                'date_of_fill',
                'responded_date',
                'time_limit_date',

                # Claim details
                'gcn',
                'email_address',
                'mac_appeal_detail_id',

                # Metadata
                'last_loaded_at',
                'evaluated_at',
            ]

            df = df[[col for col in column_order if col in df.columns]]

            # ============================================
            # STEP 6: PREVIEW
            # ============================================
            print("\n" + "=" * 80)
            print("PREVIEW")
            print("=" * 80)

            print(f"Total rows: {len(df):,}")
            print(f"Total columns: {len(df.columns)}")
            print(f"\nSample (first 5 rows - key columns):")
            preview_cols = ['mac_appeal_id', 'reference_number', 'state', 'appeal_status_desc',
                            'load_status', 'days_since_created', 'is_overdue']
            print(df[preview_cols].head(10))

            print("\n" + "-" * 50)
            print("LOAD STATUS DISTRIBUTION:")
            print("-" * 50)
            status_summary = df.groupby(['load_status', 'load_reason']).size().reset_index(name='count')
            status_summary = status_summary.sort_values('count', ascending=False)
            for _, row in status_summary.iterrows():
                print(f"  [{row['load_status']}] {row['count']:,} -- {row['load_reason'][:90]}")

            print("\n" + "-" * 50)
            print("BY STATE AND LOAD STATUS:")
            print("-" * 50)
            state_summary = df.groupby(['state', 'load_status']).size().reset_index(name='count')
            print(state_summary)

            # ============================================
            # STEP 7: LOAD TO BIGQUERY STATUS TABLE
            # ============================================
            print("\n" + "=" * 80)
            print("LOADING TO BIGQUERY STATUS TABLE")
            print("=" * 80)

            print(f"Target: {target_table}")
            print(f"Rows to load: {len(df):,}")
            print(f"Write mode: WRITE_TRUNCATE (replace)")

            bq_schema = [
                bigquery.SchemaField("mac_appeal_id", "INTEGER"),
                bigquery.SchemaField("reference_number", "STRING"),
                bigquery.SchemaField("claim_number", "STRING"),
                bigquery.SchemaField("claim_sequence_number", "STRING"),
                bigquery.SchemaField("load_status", "STRING"),
                bigquery.SchemaField("load_reason", "STRING"),
                bigquery.SchemaField("estimated_load_date", "DATE"),
                bigquery.SchemaField("appeal_status", "INTEGER"),
                bigquery.SchemaField("appeal_status_desc", "STRING"),
                bigquery.SchemaField("state", "STRING"),
                bigquery.SchemaField("carrier", "STRING"),
                bigquery.SchemaField("ncpdp", "STRING"),
                bigquery.SchemaField("issue_code", "STRING"),
                bigquery.SchemaField("line_of_business_indicator", "STRING"),
                bigquery.SchemaField("rec_create_ts", "TIMESTAMP"),
                bigquery.SchemaField("days_since_created", "INTEGER"),
                bigquery.SchemaField("appeal_age_bucket", "STRING"),
                bigquery.SchemaField("due_date", "DATE"),
                bigquery.SchemaField("days_until_due", "INTEGER"),
                bigquery.SchemaField("is_overdue", "BOOLEAN"),
                bigquery.SchemaField("date_of_fill", "DATE"),
                bigquery.SchemaField("responded_date", "DATE"),
                bigquery.SchemaField("time_limit_date", "DATE"),
                bigquery.SchemaField("gcn", "STRING"),
                bigquery.SchemaField("email_address", "STRING"),
                bigquery.SchemaField("mac_appeal_detail_id", "INTEGER"),
                bigquery.SchemaField("last_loaded_at", "TIMESTAMP"),
                bigquery.SchemaField("evaluated_at", "TIMESTAMP"),
            ]

            job_config = bigquery.LoadJobConfig(
                schema=bq_schema,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            )

            job = bq_client.load_table_from_dataframe(df, target_table, job_config=job_config)
            job.result()

            table = bq_client.get_table(target_table)
            print(f"Loaded {table.num_rows:,} rows to {target_table}")

            # ============================================
            # STEP 8: LOAD TO POSTGRESQL
            # ============================================
            print("\n" + "=" * 80)
            print("LOADING TO POSTGRESQL - appeal_load_status")
            print("=" * 80)

            # Reconnect to PostgreSQL for loading
            pg_conn = psycopg2.connect(**conn_params)
            pg_cursor = pg_conn.cursor()

            # Truncate and reload
            print(f"  Truncating {pg_schema}.appeal_load_status...")
            pg_cursor.execute(f"TRUNCATE TABLE {pg_schema}.appeal_load_status")
            pg_conn.commit()
            print("  Table truncated")

            # Prepare INSERT statement
            insert_sql = f"""
                INSERT INTO {pg_schema}.appeal_load_status (
                    appeal_id,
                    claim_number,
                    load_status,
                    load_reason,
                    estimated_load_date,
                    reference_number,
                    appeal_status,
                    issue_code,
                    state,
                    carrier,
                    ncpdp,
                    line_of_business_indicator,
                    email_address,
                    appeal_created_at,
                    created_at
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (appeal_id) DO UPDATE SET
                    claim_number = EXCLUDED.claim_number,
                    load_status = EXCLUDED.load_status,
                    load_reason = EXCLUDED.load_reason,
                    estimated_load_date = EXCLUDED.estimated_load_date,
                    reference_number = EXCLUDED.reference_number,
                    appeal_status = EXCLUDED.appeal_status,
                    issue_code = EXCLUDED.issue_code,
                    state = EXCLUDED.state,
                    carrier = EXCLUDED.carrier,
                    ncpdp = EXCLUDED.ncpdp,
                    line_of_business_indicator = EXCLUDED.line_of_business_indicator,
                    email_address = EXCLUDED.email_address,
                    appeal_created_at = EXCLUDED.appeal_created_at,
                    created_at = EXCLUDED.created_at
            """

            from psycopg2.extras import execute_batch

            # Build rows for insert
            pg_rows = []
            for _, row in df.iterrows():
                pg_rows.append((
                    int(row['mac_appeal_id']) if pd.notna(row.get('mac_appeal_id')) else None,
                    str(row['claim_number']) if pd.notna(row.get('claim_number')) else None,
                    str(row['load_status']) if pd.notna(row.get('load_status')) else None,
                    str(row['load_reason']) if pd.notna(row.get('load_reason')) else None,
                    row['estimated_load_date'] if pd.notna(row.get('estimated_load_date')) else None,
                    str(row['reference_number']) if pd.notna(row.get('reference_number')) else None,
                    str(row['appeal_status_desc']) if pd.notna(row.get('appeal_status_desc')) else None,
                    str(row['issue_code']) if pd.notna(row.get('issue_code')) else None,
                    str(row['state']) if pd.notna(row.get('state')) else None,
                    str(row['carrier']) if pd.notna(row.get('carrier')) else None,
                    str(row['ncpdp']) if pd.notna(row.get('ncpdp')) else None,
                    str(row['line_of_business_indicator']) if pd.notna(row.get('line_of_business_indicator')) else None,
                    str(row['email_address']) if pd.notna(row.get('email_address')) else None,
                    row['rec_create_ts'] if pd.notna(row.get('rec_create_ts')) else None,
                    classify_now
                ))

            print(f"  Inserting {len(pg_rows):,} rows...")
            execute_batch(pg_cursor, insert_sql, pg_rows, page_size=500)
            pg_conn.commit()
            print(f"  Loaded {len(pg_rows):,} rows to {pg_schema}.appeal_load_status")

            pg_cursor.close()
            pg_conn.close()
            print("  PostgreSQL connection closed")

            # ============================================
            # SUMMARY
            # ============================================
            elapsed = (datetime.now() - now).total_seconds()

            print("\n" + "=" * 80)
            print("SUMMARY")
            print("=" * 80)
            print(f"  Source:  {source_table}")
            print(f"  BQ Target:  {target_table}")
            print(f"  PG Target:  {pg_schema}.appeal_load_status")
            print(f"  Rows:    {len(df):,}")
            print(f"  Columns: {len(df.columns)}")
            print(f"  Elapsed: {elapsed:.1f}s")
            print(f"  End time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print("=" * 80)

        except Exception as e:
            print("Error in MAC Appeals Status Classify")
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env=None,compute_mtdt_identifier='fdl-gdp-ae-ent'):
    if env is None:
        env = get_environment_from_service_account()
    else:
        print(f"Using provided environment: {env}")

    myProcessor=mac_appeals_status_classify(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
    myProcessor.processing()
