# +
### ==================================================
###
### Script Name: MAC APPEALS STATUS EXTRACT
###
### Description: Extract all MAC/NMAC appeals from
###              SQL Server and load to BigQuery
###              status staging table (WRITE_TRUNCATE)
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


class mac_appeals_status_extract(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("MAC Appeals Status Extract - processData ....")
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
        import time
        try:
            from google.cloud import bigquery
            import pandas as pd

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
            target_table = self.my_dict.get("MAC APPEALS STATUS ALL WR")

            if not pass_keys_table:
                raise ValueError("PASS KEYS TABLE not found in metadata (my_dict)")
            if not target_table:
                raise ValueError("MAC APPEALS STATUS ALL WR not found in metadata (my_dict)")

            print(f"\nPass Keys Table: {pass_keys_table}")
            print(f"Target Table: {target_table}")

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
            print(f"SQL Server User: {sql_creds['user']}")

            # SQL Server connection config
            sql_config = {
                'host': '10.217.160.195',
                'port': 6795,
                'database': 'PharmacyPortal',
                'user': sql_creds['user'],
                'password': sql_creds['password']
            }

            # ============================================
            # CONNECT TO SQL SERVER
            # ============================================
            print("\n" + "=" * 80)
            print("CONNECTING TO SQL SERVER")
            print("=" * 80)

            try:
                import pymssql
                print("pymssql imported")
            except ImportError:
                os.system('pip install pymssql')
                import pymssql
                print("pymssql installed and imported")

            print(f"Server: {sql_config['host']}:{sql_config['port']}")
            print(f"Database: {sql_config['database']}")

            conn = pymssql.connect(
                server=sql_config['host'],
                port=sql_config['port'],
                user=sql_config['user'],
                password=sql_config['password'],
                database=sql_config['database']
            )
            print("Connected to SQL Server")

            # ============================================
            # BUILD AND EXECUTE QUERY
            # ============================================
            print("\n" + "=" * 80)
            print("BUILDING QUERY")
            print("=" * 80)

            query = """
SELECT
    a.MACAppealId           AS mac_appeal_id,
    a.ReferenceNumber       AS reference_number,
    a.NCPDP                 AS ncpdp,
    a.IssueCode             AS issue_code,
    a.EmailAddress          AS email_address,
    a.AppealStatus          AS appeal_status,
    a.RecCreateTS           AS rec_create_ts,
    a.FillDate              AS date_of_fill,
    COALESCE(a.RespondedDate, '1900-01-01') AS responded_date,
    d.TimeLimitDate         AS time_limit_date,
    d.MacAppealDetailId     AS mac_appeal_detail_id,
    d.ClaimNumber           AS claim_number,
    d.ClaimSequenceNumber   AS claim_sequence_number,
    d.State                 AS state,
    d.Carrier               AS carrier,
    d.DueDate               AS due_date,
    d.GCN                   AS gcn,
    d.LineOfBusinessIndicator AS line_of_business_indicator
FROM [PharmacyPortal].[dbo].[MACAppeal] a WITH (NOLOCK)
INNER JOIN [PharmacyPortal].[dbo].[MacAppealDetail] d WITH (NOLOCK)
    ON a.MacAppealID = d.MacAppealId
WHERE UPPER(a.IssueCode) IN ('MAC', 'NMAC') AND CAST(a.RecCreateTS AS DATE) >= DATEADD(DAY, -7, CAST(GETDATE() AS DATE))
    AND (
        UPPER(LTRIM(RTRIM(d.State))) IN ('OK', 'AR', 'MS')
        OR (
            UPPER(LTRIM(RTRIM(d.State))) IN ('TN', 'IA', 'LA', 'NC', 'WA', 'MD', 'KY', 'NJ', 'PA', 'ID')
            AND UPPER(LTRIM(RTRIM(a.ReferenceNumber))) LIKE 'P%'
        )
    )
ORDER BY a.RecCreateTS DESC, d.MacAppealDetailId
"""

            print("FINAL QUERY:")
            print(query)

            # ============================================
            # EXECUTE QUERY WITH RETRY LOGIC
            # ============================================
            print("\n" + "=" * 80)
            print("EXECUTING QUERY")
            print("=" * 80)

            MAX_RETRIES = 3
            RETRY_DELAY = 5

            df = None
            for attempt in range(1, MAX_RETRIES + 1):
                try:
                    print(f"Attempt {attempt}/{MAX_RETRIES}...")
                    df = pd.read_sql(query, conn)
                    print(f"Retrieved {len(df):,} rows")
                    break
                except Exception as e:
                    if 'deadlock' in str(e).lower() and attempt < MAX_RETRIES:
                        print(f"Deadlock detected, retrying in {RETRY_DELAY} seconds...")
                        time.sleep(RETRY_DELAY)
                        try:
                            conn.close()
                        except:
                            pass
                        conn = pymssql.connect(
                            server=sql_config['host'],
                            port=sql_config['port'],
                            user=sql_config['user'],
                            password=sql_config['password'],
                            database=sql_config['database']
                        )
                    else:
                        print(f"Query failed: {e}")
                        print(traceback.format_exc())
                        conn.close()
                        raise

            conn.close()
            print("SQL Server connection closed")

            # ============================================
            # DATA TYPE CONVERSION
            # ============================================
            if df is not None and len(df) > 0:
                print("\n" + "=" * 80)
                print("CONVERTING DATA TYPES")
                print("=" * 80)

                string_columns = [
                    'claim_number', 'claim_sequence_number', 'reference_number',
                    'ncpdp', 'state', 'carrier', 'gcn', 'line_of_business_indicator',
                    'issue_code', 'email_address'
                ]

                for col in string_columns:
                    if col in df.columns:
                        df[col] = df[col].apply(
                            lambda x: str(int(x)) if pd.notna(x) and isinstance(x, (int, float)) and x == int(x)
                            else (str(x).strip() if pd.notna(x) else None)
                        )

                date_columns = ['date_of_fill', 'responded_date', 'time_limit_date', 'due_date']
                for col in date_columns:
                    if col in df.columns:
                        df[col] = pd.to_datetime(df[col], errors='coerce').dt.date

                int_columns = ['mac_appeal_id', 'appeal_status', 'mac_appeal_detail_id']
                for col in int_columns:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Int64')

                print("Data type conversion completed")

            # ============================================
            # PREVIEW DATA
            # ============================================
            print("\n" + "=" * 80)
            print("PREVIEW")
            print("=" * 80)

            if df is not None and len(df) > 0:
                print(f"Columns: {list(df.columns)}")
                print(f"Row count: {len(df):,}")
                print(f"\nSample (first 5 rows):")
                print(df.head())

                print("\n" + "-" * 40)
                print("SUMMARY BY STATE AND ISSUE CODE:")
                print("-" * 40)
                summary = df.groupby(['state', 'issue_code', 'appeal_status']).size().reset_index(name='count')
                print(summary)
            else:
                print("No data found matching the criteria")

            # ============================================
            # LOAD TO BIGQUERY
            # ============================================
            print("\n" + "=" * 80)
            print("LOADING TO BIGQUERY")
            print("=" * 80)

            if df is not None and len(df) > 0:
                print(f"Target: {target_table}")
                print(f"Rows to load: {len(df):,}")
                print(f"Write mode: WRITE_TRUNCATE (replace)")

                bq_schema = [
                    bigquery.SchemaField("mac_appeal_id", "INTEGER"),
                    bigquery.SchemaField("reference_number", "STRING"),
                    bigquery.SchemaField("ncpdp", "STRING"),
                    bigquery.SchemaField("issue_code", "STRING"),
                    bigquery.SchemaField("email_address", "STRING"),
                    bigquery.SchemaField("appeal_status", "INTEGER"),
                    bigquery.SchemaField("rec_create_ts", "TIMESTAMP"),
                    bigquery.SchemaField("date_of_fill", "DATE"),
                    bigquery.SchemaField("responded_date", "DATE"),
                    bigquery.SchemaField("time_limit_date", "DATE"),
                    bigquery.SchemaField("mac_appeal_detail_id", "INTEGER"),
                    bigquery.SchemaField("claim_number", "STRING"),
                    bigquery.SchemaField("claim_sequence_number", "STRING"),
                    bigquery.SchemaField("state", "STRING"),
                    bigquery.SchemaField("carrier", "STRING"),
                    bigquery.SchemaField("due_date", "DATE"),
                    bigquery.SchemaField("gcn", "STRING"),
                    bigquery.SchemaField("line_of_business_indicator", "STRING"),
                ]

                job_config = bigquery.LoadJobConfig(
                    schema=bq_schema,
                    write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                )

                job = bq_client.load_table_from_dataframe(df, target_table, job_config=job_config)
                job.result()

                table = bq_client.get_table(target_table)
                print(f"Loaded {table.num_rows:,} rows to {target_table}")
            else:
                print("No data to load")

            # ============================================
            # SUMMARY
            # ============================================
            elapsed = (datetime.now() - now).total_seconds()

            print("\n" + "=" * 80)
            print("SUMMARY")
            print("=" * 80)
            print(f"  Source:  SQL Server {sql_config['host']}:{sql_config['port']}/{sql_config['database']}")
            print(f"  Target:  {target_table}")
            print(f"  Rows:    {len(df):,}" if df is not None else "  Rows:    0")
            print(f"  Columns: {len(df.columns)}" if df is not None else "  Columns: 0")
            print(f"  Elapsed: {elapsed:.1f}s")
            print(f"  End time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print("=" * 80)

        except Exception as e:
            print("Error in MAC Appeals Status Extract")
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

    myProcessor=mac_appeals_status_extract(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
    myProcessor.processing()
