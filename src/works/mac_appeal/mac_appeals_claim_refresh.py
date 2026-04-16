# +
### ==================================================
###
### Script Name: MAC APPEALS CLAIM REFRESH
###
### Description: Detect and refresh stale claim data for pending MAC appeals.
###              - Queries PostgreSQL for appeals in Pending/Processing state
###              - Joins with EDP v_phmcy_clm to detect claim status or
###                claim sequence number changes
###              - Re-enriches changed appeals using the same JOIN logic
###                as mac_appeals_bq_to_staging (drug/pharmacy/pricing)
###              - Writes refreshed data to staging table for load_postgres
###
### Version: 1.0
###
### Date: 19-Mar-2026
###
### Author: Hrishikesh Pawar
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
pd.set_option('max_colwidth', 5000)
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
    Auto-detect environment from service account when running on cluster.
    Expected SA format: xxx@anbc-{env}-fdl-gdp-ae.iam.gserviceaccount.com
    """
    import re
    import requests
    
    try:
        metadata_url = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email"
        headers = {"Metadata-Flavor": "Google"}
        
        response = requests.get(metadata_url, headers=headers, timeout=2)
        
        if response.status_code == 200:
            service_account = response.text.strip()
            print(f"✓ Service Account: {service_account}")
            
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
    
    print(f"⚠ Defaulting to environment: dev")
    return 'dev'


def get_postgres_config(env):
    """Return PostgreSQL connection parameters for the given environment."""
    configs = {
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
    return configs.get(env, configs['dev'])


class mac_appeals_claim_refresh(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("MAC Appeals Claim Refresh - processData ....")
        print("Target DB info:{} ".format(self.sysConf.targetDB))
        print("Classname info:{} ".format(self.__class__.__name__))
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
            import pandas as pd
            import psycopg2
            from datetime import datetime, date
            import json

            print("\n" + "=" * 80)
            print("INITIALIZING BIGQUERY CLIENT")
            print("=" * 80)
            client = bigquery.Client()
            print("✓ BigQuery client initialized successfully")

            # ============================================================
            # LOAD TABLE REFERENCES FROM METADATA
            # ============================================================
            print("\n" + "=" * 80)
            print("LOADING TABLE REFERENCES FROM METADATA")
            print("=" * 80)
            print(f"my_dict keys: {list(self.my_dict.keys())}")

            claims_src = self.my_dict["CLAIMS SOURCE ALL"]
            vcml_ref_src = self.my_dict["VCML REFERENCE SOURCE DEV"]
            client_acct_src = self.my_dict["CLIENT ACCOUNT SOURCE DEV"]
            drug_hist_src = self.my_dict["DRUG HIST SOURCE DEV"]
            ndc_lookup_src = self.my_dict["NDC LOOKUP SOURCE DEV"]
            drug_charge_src = self.my_dict["DRUG CHARGE SOURCE DEV"]
            pharmacy_src = self.my_dict["PHARMACY SOURCE DEV"]
            drug_mac_hist_src = self.my_dict["DRUG MAC HIST SOURCE DEV"]
            claims_cmk_src = self.my_dict["CLAIMS CMK SOURCE DEV"]
            claims_irx_src = self.my_dict["CLAIMS IRX SOURCE DEV"]
            claims_ber_src = self.my_dict["CLAIMS BER SOURCE DEV"]
            claims_tru_src = self.my_dict["CLAIMS TRU SOURCE DEV"]
            appeals_hist_wr = self.my_dict["MAC APPEALS HISTORY WR"]
            appeals_stg_wr = self.my_dict["MAC APPEALS STAGING WR"]
            appeals_carriers_ro = self.my_dict["APPEALS CARRIERS RO"]
            appeals_drug_cost_list = self.my_dict["MAC APPEALS DRUG COST LIST RO"]
            holiday_list_src = self.my_dict["HOLIDAY LIST SOURCE"]

            print("✓ All table references loaded from metadata")

            # ============================================================
            # ENVIRONMENT DETECTION
            # ============================================================
            print("\n" + "=" * 80)
            print("ENVIRONMENT DETECTION")
            print("=" * 80)

            # Prefer an explicitly configured environment (e.g., from DAG/job),
            # and only fall back to auto-detection when not set.
            env = getattr(self, "env", None)
            if env:
                print(f"Environment (from job configuration): {env}")
            else:
                env = get_environment_from_service_account()
                print(f"Environment (auto-detected from service account): {env}")

            # BQ temp table paths
            pending_temp_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_claim_refresh_pending"
            changed_temp_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_claim_refresh_changed"
            source_temp_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_claim_refresh_source"
            pass_keys_table = f"anbc-{env}.fdl_gdp_ae_ent_enr_{env}.agnt_iq_appls_pass_keys"

            # ============================================================
            # STEP 1: QUERY POSTGRESQL FOR PENDING APPEALS
            # ============================================================
            print("\n" + "=" * 80)
            print("STEP 1: QUERYING POSTGRESQL FOR PENDING APPEALS")
            print("=" * 80)

            pg_config = get_postgres_config(env)
            print(f"Connecting to PostgreSQL {env.upper()} - {pg_config['host']}:{pg_config['port']}/{pg_config['database']}")

            # Get PostgreSQL password from BigQuery pass_keys table
            pass_key_query = f"SELECT pass_key FROM `{pass_keys_table}` WHERE env = 'postgres' LIMIT 1"
            pass_key_result = list(client.query(pass_key_query).result())
            if not pass_key_result or not pass_key_result[0]['pass_key']:
                raise ValueError("PostgreSQL credentials not found in pass_keys table")
            pg_password = pass_key_result[0]['pass_key']
            print("✓ Retrieved PostgreSQL credentials")

            conn_params = {
                'host': pg_config['host'],
                'port': pg_config['port'],
                'database': pg_config['database'],
                'user': pg_config['user'],
                'password': pg_password
            }
            if 'sslmode' in pg_config:
                conn_params['sslmode'] = pg_config['sslmode']

            pg_conn = psycopg2.connect(**conn_params)
            print("✓ Connected to PostgreSQL")

            schema = pg_config['schema']

            pending_query = f"""
                SELECT DISTINCT
                    a.appeal_id,
                    a.claim_number,
                    CAST(a.claim_seq_number AS INTEGER) AS claim_seq_number,
                    a.date_of_fill,
                    a.current_claim_status
                FROM {schema}.appeal_transaction_details atd
                JOIN {schema}.appeal_internal_status ist ON atd.internal_status_id = ist.id
                JOIN {schema}.appeal_decision ad  ON atd.appeal_decision_id = ad.id
                JOIN {schema}.appeals a            ON atd.appeal_id = a.appeal_id
                WHERE DATE(a.created_at) < CURRENT_DATE
                AND (
                    ist.name = 'Pending'
                    OR (ist.name = 'Processing' AND ad.name = 'Pending')
                )
            """

            try:
                cursor = pg_conn.cursor()
                cursor.execute(pending_query)
                columns = [desc[0] for desc in cursor.description]
                rows = cursor.fetchall()
                cursor.close()
            finally:
                pg_conn.close()

            pending_df = pd.DataFrame(rows, columns=columns)
            pending_count = len(pending_df)

            print(f"✓ Found {pending_count} pending appeals eligible for claim refresh")

            if pending_count == 0:
                print("No pending appeals found - nothing to refresh. Exiting.")
                empty_stg_query = f"""
                    CREATE OR REPLACE TABLE `{appeals_stg_wr}` AS
                    SELECT * FROM `{appeals_stg_wr}` WHERE FALSE
                """
                try:
                    client.query(empty_stg_query).result()
                except Exception:
                    pass
                from datetime import datetime
                now = datetime.now()
                current_time = now.strftime("%Y-%m-%d %H:%M:%S")
                print(" **************************** End time: {} ******************************".format(current_time))
                return 'success'

            print(f"  - Unique appeals: {pending_df['appeal_id'].nunique()}")
            print(f"  - Date of fill range: {pending_df['date_of_fill'].dropna().min()} to {pending_df['date_of_fill'].dropna().max()}")

            # ============================================================
            # STEP 2: WRITE PENDING APPEALS TO BIGQUERY TEMP TABLE
            # ============================================================
            print("\n" + "=" * 80)
            print("STEP 2: WRITING PENDING APPEALS TO BIGQUERY TEMP TABLE")
            print("=" * 80)

            # Cast types for BQ compatibility
            pending_df['appeal_id'] = pending_df['appeal_id'].astype(str)
            pending_df['claim_number'] = pending_df['claim_number'].astype(str)
            pending_df['claim_seq_number'] = pending_df['claim_seq_number'].astype('Int64')
            pending_df['current_claim_status'] = pending_df['current_claim_status'].astype(str)

            job_config = bigquery.LoadJobConfig(
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            )
            load_job = client.load_table_from_dataframe(
                pending_df, pending_temp_table, job_config=job_config
            )
            load_job.result()
            print(f"✓ Wrote {pending_count} pending appeals to {pending_temp_table}")

            # ============================================================
            # STEP 3: DETECT CLAIM CHANGES VIA EDP JOIN
            # ============================================================
            print("\n" + "=" * 80)
            print("STEP 3: DETECTING CLAIM CHANGES VIA EDP JOIN")
            print("=" * 80)

            # Detect two types of changes:
            # 1. Status change: same clm_nbr + clm_seq_nbr but clm_stus_cd differs
            # 2. Sequence change: new CLM_SEQ_NBR for the same clm_nbr
            # fill_dt is used as a partition filter for performance
            change_detection_query = f"""
                CREATE OR REPLACE TABLE `{changed_temp_table}` AS

                -- Type 1: Status changed on existing clm_seq_nbr
                SELECT DISTINCT
                    cast(p.appeal_id as INT64) as appeal_id,
                    p.claim_number,
                    CAST(claim.CLM_SEQ_NBR AS INT64) AS new_claim_seq_number,
                    p.current_claim_status AS pg_claim_status,
                    claim.clm_stus_cd AS edp_claim_status,
                    'STATUS_CHANGE' AS change_type
                FROM `{pending_temp_table}` p
                JOIN `{claims_src}` claim
                    ON CAST(p.claim_number AS STRING) = claim.clm_nbr
                    AND claim.fill_dt = p.date_of_fill
                    AND CAST(claim.CLM_SEQ_NBR AS INT64) = p.claim_seq_number
                WHERE claim.clm_stus_cd != p.current_claim_status

                UNION DISTINCT

                -- Type 2: New CLM_SEQ_NBR appeared for the same claim
                SELECT DISTINCT
                    cast(p.appeal_id as INT64) as appeal_id,
                    p.claim_number,
                    CAST(claim.CLM_SEQ_NBR AS INT64) AS new_claim_seq_number,
                    p.current_claim_status AS pg_claim_status,
                    claim.clm_stus_cd AS edp_claim_status,
                    'SEQ_CHANGE' AS change_type
                FROM `{pending_temp_table}` p
                JOIN `{claims_src}` claim
                    ON CAST(p.claim_number AS STRING) = claim.clm_nbr
                    AND claim.fill_dt = p.date_of_fill
                WHERE CAST(claim.CLM_SEQ_NBR AS INT64) < p.claim_seq_number
            """

            print("Executing change detection query...")
            client.query(change_detection_query).result()

            # Get change statistics
            stats_query = f"""
                SELECT
                    COUNT(DISTINCT appeal_id) AS appeals_changed,
                    COUNT(*) AS total_changes,
                    COUNTIF(change_type = 'STATUS_CHANGE') AS status_changes,
                    COUNTIF(change_type = 'SEQ_CHANGE') AS seq_changes
                FROM `{changed_temp_table}`
            """
            stats_result = list(client.query(stats_query).result())
            change_stats = stats_result[0]
            appeals_changed = change_stats['appeals_changed']
            total_changes = change_stats['total_changes']
            status_changes = change_stats['status_changes']
            seq_changes = change_stats['seq_changes']

            print(f"✓ Change detection complete:")
            print(f"  - Appeals with changes: {appeals_changed}")
            print(f"  - Total change records: {total_changes}")
            print(f"  - Status changes: {status_changes}")
            print(f"  - Sequence changes: {seq_changes}")

            if appeals_changed == 0:
                print("No claim changes detected - nothing to refresh. Exiting.")
                empty_stg_query = f"""
                    CREATE OR REPLACE TABLE `{appeals_stg_wr}` AS
                    SELECT * FROM `{appeals_stg_wr}` WHERE FALSE
                """
                try:
                    client.query(empty_stg_query).result()
                except Exception:
                    pass
                from datetime import datetime
                now = datetime.now()
                current_time = now.strftime("%Y-%m-%d %H:%M:%S")
                print(" **************************** End time: {} ******************************".format(current_time))
                return 'success'

            # ============================================================
            # STEP 4: BUILD SOURCE TABLE FROM HISTORY FOR CHANGED APPEALS
            # ============================================================
            print("\n" + "=" * 80)
            print("STEP 4: BUILDING SOURCE TABLE FROM HISTORY FOR CHANGED APPEALS")
            print("=" * 80)

            # Build a source table that mirrors the sqlserver staging structure
            # so the enrichment query can reuse the same JOIN logic.
            # Use the latest claim_seq_number from the change detection.
            source_query = f"""
                CREATE OR REPLACE TABLE `{source_temp_table}` AS
                SELECT
                    hist.appeal_id AS mac_appeal_id,
                    hist.claim_number,
                    CAST(COALESCE(changed.new_claim_seq_number, CAST(hist.claim_seq_number AS INT64)) AS STRING) AS claim_sequence_number,
                    hist.pharmacy_ncpdp AS ncpdp,
                    hist.lob AS line_of_business_indicator,
                    hist.pharmacy_email AS email_address,
                    hist.gcn,
                    hist.date_responded AS responded_date,
                    hist.due_date,
                    hist.time_limit_met AS time_limit_date,
                    CAST(hist.date_received AS TIMESTAMP) AS rec_create_ts,
                    hist.reference_number,
                    hist.pharmacy_state AS state
                FROM `{appeals_hist_wr}` hist
                INNER JOIN (
                    SELECT appeal_id, MIN(new_claim_seq_number) AS new_claim_seq_number
                    FROM `{changed_temp_table}`
                    GROUP BY appeal_id
                ) changed ON hist.appeal_id = changed.appeal_id
            """

            print("Building source table from history + changed appeals...")
            client.query(source_query).result()

            source_count_result = list(client.query(
                f"SELECT COUNT(*) as cnt FROM `{source_temp_table}`"
            ).result())
            source_count = source_count_result[0]['cnt']
            print(f"✓ Source table built with {source_count} records")

            # ============================================================
            # STEP 5: RE-ENRICH CHANGED APPEALS (bq_to_staging JOIN logic)
            # ============================================================
            print("\n" + "=" * 80)
            print("STEP 5: RE-ENRICHING CHANGED APPEALS WITH FULL CLAIM/DRUG/PHARMACY JOINS")
            print("=" * 80)

            # This query mirrors the enrichment SQL from mac_appeals_bq_to_staging.py
            # but sources from the claim_refresh_source temp table instead of sqlserver staging.
            # The history exclusion filter is removed since these appeals already exist.
            enrichment_query = f"""CREATE OR REPLACE TABLE `{appeals_stg_wr}`
                        AS
                        WITH ms_holidays AS (
                            SELECT ARRAY_AGG(holiday) as holidays FROM `{holiday_list_src}`
                        )
                        SELECT 
                        appeal_id,
                        claim_number,
                        claim_seq_number,
                        appeal_type,
                        pharmacy_ncpdp,
                        lob,
                        price_basis,
                        carrier_id,
                        account_id,
                        group_id,
                        reimbursed_amt,
                        reimbursed_per_unit,
                        date_of_fill,
                        maclist,
                        date_received,
                        date_responded,
                        due_date,
                        time_limit_met,
                        created_at,
                        cl_code,
                        g2_customer_id,
                        client_name,
                        quantity_dispensed,
                        days_supply,
                        drug_id,
                        compound_indicator,
                        RxNumber,
                        GPI,
                        plan_id,
                        ndc_package_size,
                        ndc_package_qty,
                        ndc_total_qty,
                        drug_name,
                        current_nadac_unit_cost,
                        nadac_eff_dt,
                        nadac_exprn_dt,
                        current_awp_unit_cost,
                        awp_eff_dt,
                        awp_exprn_dt,
                        pharmacy_name,
                        pharmacy_state,
                        state_specific_base_mac_flag,
                        chain_affiliate_name,
                        chain_code,
                        pharmacy_email,
                        gcn,
                        current_mac_price,
                        mac_eff_dt,
                        mac_exprn_dt,
                        current_claim_status,
                        base_mac_flag,
                        reference_number,
                        time_limit_met_flag,
                        CASE 
                        WHEN date_responded IS NULL THEN 'N'
                        WHEN pharmacy_state in ('NC', 'NJ', 'KY', 'WA', 'PA', 'ID', 'MD', 'TN', 'OK', 'MS', 'AR', 'LA', 'IA') 
                            AND time_limit_met_flag = 'Y' 
                            AND due_date IS NOT NULL 
                            AND date_responded > due_date THEN 'N'
                        WHEN due_date IS NULL THEN NULL
                        ELSE 'Y'
                        END as tat_complaince_flag,
                        claim_submit_date,
                        cms_cntrct_id,
                        mony_cd,
                        pharmacy_address,
                        anthem_ind,
                        NULL AS appeal_owner_id,
                        'undefined' AS ownership_type,
                        claim_available,
                        dispense_fee
                        FROM 
                        (
                        SELECT appeal_id,
                        claim_number,
                        claim_seq_number,
                        appeal_type,
                        pharmacy_ncpdp,
                        lob,
                        price_basis,
                        carrier_id,
                        account_id,
                        group_id,
                        reimbursed_amt,
                        reimbursed_per_unit,
                        date_of_fill,
                        maclist,
                        date_received,
                        date_responded,
                        DATE(CASE 
                        WHEN pharmacy_state = 'TN' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 7 DAY
                        WHEN pharmacy_state = 'OK' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 10 DAY
                        WHEN pharmacy_state = 'MS' AND time_limit_met_flag = 'Y' THEN (
                            SELECT d FROM UNNEST(GENERATE_DATE_ARRAY(
                                DATE_ADD(date_received, INTERVAL 1 DAY),
                                DATE_ADD(date_received, INTERVAL 60 DAY)
                            )) AS d
                            WHERE EXTRACT(DAYOFWEEK FROM d) NOT IN (1, 7)
                            AND d NOT IN UNNEST(ms_hol.holidays)
                            ORDER BY d
                            LIMIT 1 OFFSET 29
                        )
                        WHEN pharmacy_state = 'AR' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 30 DAY
                        WHEN pharmacy_state = 'LA' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 15 DAY
                        WHEN pharmacy_state = 'IA' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 7 DAY
                        WHEN pharmacy_state = 'NC' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 10 DAY
                        WHEN pharmacy_state = 'NJ' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 14 DAY
                        WHEN pharmacy_state = 'KY' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 10 DAY
                        WHEN pharmacy_state = 'WA' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 30 DAY
                        WHEN pharmacy_state = 'PA' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 14 DAY
                        WHEN pharmacy_state = 'ID' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 30 DAY
                        WHEN pharmacy_state = 'MD' AND time_limit_met_flag = 'Y' THEN date_received + INTERVAL 21 DAY
                        ELSE NULL
                        END) as due_date,
                        time_limit_met,
                        created_at,
                        cl_code,
                        g2_customer_id,
                        client_name,
                        quantity_dispensed,
                        days_supply,
                        drug_id,
                        compound_indicator,
                        RxNumber,
                        GPI,
                        plan_id,
                        ndc_package_size,
                        ndc_package_qty,
                        ndc_total_qty,
                        drug_name,
                        current_nadac_unit_cost,
                        nadac_eff_dt,
                        nadac_exprn_dt,
                        current_awp_unit_cost,
                        awp_eff_dt,
                        awp_exprn_dt,
                        pharmacy_name,
                        pharmacy_state,
                        state_specific_base_mac_flag,
                        chain_affiliate_name,
                        chain_code,
                        pharmacy_email,
                        gcn,
                        current_mac_price,
                        mac_eff_dt,
                        mac_exprn_dt,
                        current_claim_status,
                        base_mac_flag,
                        reference_number,
                        time_limit_met_flag,
                        claim_submit_date,
                        cms_cntrct_id,
                        mony_cd,
                        pharmacy_address,
                        CASE 
                            WHEN SUBSTR(maclist,4,1)='6' AND SUBSTR(maclist,4,2) <> '65' and length(maclist) >= 8 THEN 'Y'
                            WHEN maclist is not null and maclist not like 'MAC%' and maclist <> 'MAC' THEN 'N' 
                            ELSE NULL 
                        END as anthem_ind,
                        claim_available,
                        dispense_fee
                            FROM (
                        SELECT DISTINCT sqlsrv.mac_appeal_id as appeal_id, 
                        sqlsrv.claim_number, 
                        sqlsrv.claim_sequence_number as claim_seq_number, 
                        CASE 
                            WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) = 'MAC' THEN 'NMAC'
                            WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'MAC%' THEN 'MAC'
                            WHEN (COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'TRU%' 
                                OR COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'UCL%') 
                                AND COALESCE(drug_ndc.UCL_MAC_APEAL_CD, drug_gpi.UCL_MAC_APEAL_CD) = 'Y' THEN 'MAC'
                            ELSE 'NMAC'
                        END as appeal_type, 
                        sqlsrv.ncpdp as pharmacy_ncpdp,  
                        CASE 
                            WHEN client.lvl1_acct_id in (select distinct carr.carrier_id from `{appeals_carriers_ro}` carr where carr.carrier_type = 'medd') THEN "MEDD" 
                            WHEN client.lvl1_acct_id in (select distinct carr.carrier_id from `{appeals_carriers_ro}` carr where carr.carrier_type = 'fed_plan') THEN "Federal Plan" 
                            ELSE sqlsrv.line_of_business_indicator 
                        END as lob, 
                        COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) as price_basis, 
                        client.lvl1_acct_id as carrier_id, 
                        client.lvl2_acct_id as account_id, 
                        client.lvl3_acct_id as group_id, 
                        CASE 
                            WHEN CASE 
                                WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) = 'MAC' THEN 'NMAC'
                                WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'MAC%' THEN 'MAC'
                                WHEN (COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'TRU%' 
                                    OR COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'UCL%') 
                                    AND COALESCE(drug_ndc.UCL_MAC_APEAL_CD, drug_gpi.UCL_MAC_APEAL_CD) = 'Y' THEN 'MAC'
                                ELSE 'NMAC'
                            END = 'MAC' THEN ROUND(claim.PHMCY_REIM_INGRD_COST_AMT, 4)
                            ELSE ROUND(claim.PHMCY_REIM_INGRD_COST_AMT, 2)
                        END as reimbursed_amt,
                        CASE 
                            WHEN CASE 
                                WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) = 'MAC' THEN 'NMAC'
                                WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'MAC%' THEN 'MAC'
                                WHEN (COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'TRU%' 
                                    OR COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'UCL%') 
                                    AND COALESCE(drug_ndc.UCL_MAC_APEAL_CD, drug_gpi.UCL_MAC_APEAL_CD) = 'Y' THEN 'MAC'
                                ELSE 'NMAC'
                            END = 'MAC' THEN ROUND(claim.PHMCY_REIM_INGRD_COST_AMT / claim.dspns_unt_qty, 4)
                            ELSE ROUND(claim.PHMCY_REIM_INGRD_COST_AMT / claim.dspns_unt_qty, 2)
                        END as reimbursed_per_unit,
                        claim.fill_dt as date_of_fill, 
                        coalesce(TRIM(claim.PAY_MAC_LIST_ID), claim.bill_mac_list_id) as maclist,
                        date(sqlsrv.rec_create_ts) as date_received, 
                        sqlsrv.responded_date as date_responded,
                        sqlsrv.due_date, 
                        date(sqlsrv.time_limit_date) as time_limit_met,
                        current_timestamp() as created_at,
                        claim.clnt_cd as cl_code,
                        coalesce(vcml.customer_id, base_mac.customer_id, clm_std_cmk.customer_id, clm_std_irx.customer_id, clm_std_ber.customer_id, clm_std_tru.customer_id) as g2_customer_id,
                        coalesce(client.LVL1_ACCT_NM, clm_std_cmk.client_name, clm_std_irx.client_name, clm_std_ber.client_name, clm_std_tru.client_name) as client_name, 
                        claim.dspns_unt_qty as quantity_dispensed, 
                        claim.day_sply_qty as days_supply, 
                        drug.drug_id as drug_id, 
                        claim.cmpnd_ind as compound_indicator, 
                        claim.rx_nbr as RxNumber, 
                        drug.gpi_cd as GPI, 
                        claim.bnft_plan_id as plan_id,
                        ndc.package_size as ndc_package_size,
                        ndc.package_qty as ndc_package_qty,
                        ndc.total_package_qty as ndc_total_qty,
                        drug.drug_lbl_nm as drug_name,
                        CASE 
                            WHEN CASE 
                                WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) = 'MAC' THEN 'NMAC'
                                WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'MAC%' THEN 'MAC'
                                WHEN (COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'TRU%' 
                                    OR COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'UCL%') 
                                    AND COALESCE(drug_ndc.UCL_MAC_APEAL_CD, drug_gpi.UCL_MAC_APEAL_CD) = 'Y' THEN 'MAC'
                                ELSE 'NMAC'
                            END = 'MAC' THEN ROUND(nadac.CHRG_AMT, 4)
                            ELSE ROUND(nadac.CHRG_AMT, 2)
                        END as current_nadac_unit_cost,
                        nadac.eff_dt as nadac_eff_dt,
                        nadac.exprn_dt as nadac_exprn_dt,
                        CASE 
                            WHEN CASE 
                                WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) = 'MAC' THEN 'NMAC'
                                WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'MAC%' THEN 'MAC'
                                WHEN (COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'TRU%' 
                                    OR COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'UCL%') 
                                    AND COALESCE(drug_ndc.UCL_MAC_APEAL_CD, drug_gpi.UCL_MAC_APEAL_CD) = 'Y' THEN 'MAC'
                                ELSE 'NMAC'
                            END = 'MAC' THEN ROUND(awp.CHRG_AMT, 4)
                            ELSE ROUND(awp.CHRG_AMT, 2)
                        END as current_awp_unit_cost,
                        awp.eff_dt as awp_eff_dt,
                        awp.exprn_dt as awp_exprn_dt,
                        pharm.phmcy_nm as pharmacy_name,
                        pharm.addr_st_abbr_cd as pharmacy_state,
                        CASE WHEN pharm.addr_st_abbr_cd = 'LA' AND TRIM(claim.PAY_MAC_LIST_ID) = 'MAC024' THEN 'Y'
                        WHEN pharm.addr_st_abbr_cd = 'AR' AND TRIM(claim.PAY_MAC_LIST_ID) = 'MAC029' THEN 'Y'
                        WHEN pharm.addr_st_abbr_cd = 'WA' AND TRIM(claim.PAY_MAC_LIST_ID) = 'MAC101' THEN  'Y'
                        WHEN pharm.addr_st_abbr_cd = 'TN' AND TRIM(claim.PAY_MAC_LIST_ID) = 'MAC027' THEN 'Y'
                        else 'N'
                        END as state_specific_base_mac_flag,
                        pharm.MSTR_GRP_NM as chain_affiliate_name,
                        pharm.MSTR_GRP_CD as chain_code,
                        sqlsrv.email_address as pharmacy_email,
                        sqlsrv.gcn,
                        CASE 
                            WHEN CASE 
                                WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) = 'MAC' THEN 'NMAC'
                                WHEN COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'MAC%' THEN 'MAC'
                                WHEN (COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'TRU%' 
                                    OR COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) LIKE 'UCL%') 
                                    AND COALESCE(drug_ndc.UCL_MAC_APEAL_CD, drug_gpi.UCL_MAC_APEAL_CD) = 'Y' THEN 'MAC'
                                ELSE 'NMAC'
                            END = 'MAC' THEN ROUND(coalesce(mac_ndc.mac_cost_amt, mac_gpi.mac_cost_amt), 4)
                            ELSE ROUND(coalesce(mac_ndc.mac_cost_amt, mac_gpi.mac_cost_amt), 2)
                        END as current_mac_price,
                        coalesce(mac_ndc.mac_eff_dt, mac_gpi.mac_eff_dt) as mac_eff_dt,
                        coalesce(mac_ndc.mac_exprn_dt, mac_gpi.mac_exprn_dt) as mac_exprn_dt,
                        claim.clm_stus_cd AS current_claim_status,
                        CASE WHEN claim.pay_mac_list_id = base_mac.base_mac_list_id THEN 'Y'
                        else 'N' 
                        END AS base_mac_flag,
                        sqlsrv.reference_number,
                        CASE 
                            WHEN pharm.addr_st_abbr_cd = 'TN' and DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 7 THEN 'N'
                            WHEN pharm.addr_st_abbr_cd = 'OK' and DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 44 THEN 'N'
                            WHEN (pharm.addr_st_abbr_cd = 'MS' OR pharm.addr_st_abbr_cd = 'AR') AND DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 30 THEN 'N'
                            WHEN pharm.addr_st_abbr_cd = 'LA' AND DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 15 THEN 'N'
                            WHEN pharm.addr_st_abbr_cd = 'IA' AND DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 30 THEN 'N'
                            WHEN pharm.addr_st_abbr_cd = 'NC' AND DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 10 THEN 'N'
                            WHEN pharm.addr_st_abbr_cd = 'NJ' AND DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 14 THEN 'N'
                            WHEN pharm.addr_st_abbr_cd = 'KY' AND DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 60 THEN 'N'
                            WHEN pharm.addr_st_abbr_cd = 'WA' AND DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 90 THEN 'N'
                            WHEN pharm.addr_st_abbr_cd = 'PA' AND DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 14 THEN 'N'
                            WHEN pharm.addr_st_abbr_cd = 'ID' AND DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 30 THEN 'N'
                            WHEN pharm.addr_st_abbr_cd = 'MD' AND DATE_DIFF(date(sqlsrv.rec_create_ts) , claim.fill_dt, DAY) > 21 THEN 'N'
                            ELSE 'Y'
                        END as time_limit_met_flag, 
                        claim.evnt_dt as claim_submit_date,
                        claim.cms_cntrct_id,
                        drug.PBM_DRUG_MULTI_SRC_CD as mony_cd,
                        concat(pharm.phmcy_nm, ',', pharm.addr_line1, ',', pharm.addr_line2,pharm.addr_city_nm, ',', pharm.addr_zip9_cd) as pharmacy_address,
                        CASE WHEN claim.CLM_EVNT_GID is not null and pharm.PHMCY_PTY_GID is not null and drug.PROD_GID is not null then true
                        ELSE false end as claim_available,
                        claim.phmcy_dspns_fee_amt as dispense_fee
                        from 
                        (
                            SELECT src.* 
                            FROM `{source_temp_table}` src
                        ) sqlsrv
                        left join `{claims_src}` claim
                        on cast(sqlsrv.claim_number as string) = claim.clm_nbr and cast(claim.CLM_SEQ_NBR as string) = sqlsrv.claim_sequence_number
                        left join `{vcml_ref_src}` vcml
                        on claim.BILL_MAC_LIST_ID = vcml.vcml_id and vcml.rec_curr_ind = 'Y'
                        left join `{vcml_ref_src}` base_mac
                        on claim.BILL_MAC_LIST_ID = base_mac.base_mac_list_id and base_mac.rec_curr_ind = 'Y'
                        left join `{client_acct_src}` client
                        on claim.LVL3_ACCT_GID = client.LVL3_ACCT_GID 
                        left join `{drug_hist_src}` drug
                        on drug.PROD_GID = claim.DRUG_PROD_GID AND claim.FILL_DT BETWEEN drug.REC_EFF_DT-1 AND drug.REC_EXPRN_DT-1
                        left join `{ndc_lookup_src}` ndc
                        on drug.drug_id = ndc.ndc_cd
                        left join `{drug_charge_src}` nadac
                        on nadac.DRUG_PROD_GID = drug.PROD_GID and nadac.DRUG_ID_TYP_CD = 'NDC' and nadac.CHRG_BASIS_QLFR = 'NADAC' and claim.fill_dt between nadac.eff_dt and nadac.exprn_dt
                        left join `{drug_charge_src}` awp
                        on awp.DRUG_PROD_GID = drug.PROD_GID and awp.DRUG_ID_TYP_CD = 'NDC' and awp.CHRG_BASIS_QLFR = 'AWP' and claim.fill_dt between awp.eff_dt and awp.exprn_dt
                        left join `{pharmacy_src}` pharm
                        on claim.PHMCY_PTY_GID = pharm.PHMCY_PTY_GID
                        left join `{drug_mac_hist_src}` mac_ndc
                        on drug.DRUG_ID = mac_ndc.mac_ndc_lblr_id || mac_ndc.mac_ndc_prod_cd || mac_ndc.mac_ndc_pkg_cd and TRIM(claim.PAY_MAC_LIST_ID) = mac_ndc.mac_list_id 
                        and mac_ndc.mac_gppc_cd = drug.gnrc_drug_pkg_cd and claim.fill_dt between mac_ndc.mac_Eff_dt and mac_ndc.mac_exprn_Dt and mac_ndc.mac_stus_cd = 'A'
                        left join `{drug_mac_hist_src}` mac_gpi
                        on drug.gpi_cd = mac_gpi.mac_gpi_cd and TRIM(claim.PAY_MAC_LIST_ID) = mac_gpi.mac_list_id and mac_gpi.mac_ndc_pkg_cd = '**' and claim.fill_dt between mac_gpi.mac_Eff_dt and mac_gpi.mac_exprn_Dt and mac_gpi.mac_stus_cd = 'A'
                        left join `{claims_cmk_src}` clm_std_cmk
                        on clm_std_cmk.claimnbr = claim.clm_nbr 
                        left join `{claims_irx_src}` clm_std_irx
                        on clm_std_irx.claimnbr = claim.clm_nbr 
                        left join `{claims_ber_src}` clm_std_ber
                        on clm_std_ber.claimnbr = claim.clm_nbr 
                        left join `{claims_tru_src}` clm_std_tru
                        on clm_std_tru.claimnbr = claim.clm_nbr 
                        left join `{appeals_drug_cost_list}` drug_ndc
                        on coalesce(TRIM(claim.PAY_MAC_LIST_ID), claim.bill_mac_list_id) = TRIM(drug_ndc.MAC_LIST_ID) and drug.gpi_cd = TRIM(drug_ndc.MAC_GPI_CD) and drug.drug_id = TRIM(drug_ndc.MAC_NDC_LBLR_ID) || TRIM(drug_ndc.MAC_NDC_PROD_CD) || TRIM(drug_ndc.MAC_NDC_PKG_CD)
                        left join `{appeals_drug_cost_list}` drug_gpi
                        on coalesce(TRIM(claim.PAY_MAC_LIST_ID), claim.bill_mac_list_id) = TRIM(drug_gpi.MAC_LIST_ID) and drug.gpi_cd = TRIM(drug_gpi.MAC_GPI_CD) and drug_gpi.MAC_NDC_PKG_CD = '**' 
                        )
                        CROSS JOIN ms_holidays ms_hol
                    )"""

            print("Executing enrichment query...")
            client.query(enrichment_query).result()

            # Validate enrichment output
            stg_count_query = f"""
                SELECT 
                    COUNT(*) as record_count,
                    COUNT(DISTINCT appeal_id) as unique_appeals,
                    COUNTIF(claim_available = TRUE) as claims_matched,
                    COUNTIF(claim_available = FALSE) as claims_unmatched
                FROM `{appeals_stg_wr}`
            """
            stg_result = list(client.query(stg_count_query).result())
            stg_row = stg_result[0]

            print(f"✓ Enrichment complete:")
            print(f"  - Total records in staging: {stg_row['record_count']}")
            print(f"  - Unique appeals: {stg_row['unique_appeals']}")
            print(f"  - Claims matched: {stg_row['claims_matched']}")
            print(f"  - Claims unmatched: {stg_row['claims_unmatched']}")

            print("\n" + "=" * 80)
            print("CLAIM REFRESH PROCESSING COMPLETE")
            print("=" * 80)
            print(f"  Pending appeals checked: {pending_count}")
            print(f"  Appeals with changes: {appeals_changed}")
            print(f"  Status changes: {status_changes}")
            print(f"  Sequence changes: {seq_changes}")
            print(f"  Records written to staging: {stg_row['record_count']}")

        except Exception as e:
            print("\n" + "="*80)
            print("CRITICAL ERROR: MAC Appeals Claim Refresh failed")
            print("="*80)
            print(traceback.format_exc())
            return_from_main = re.sub(r'[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)
            raise

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo', tenantName='fdl-gdp-ae', env=None, compute_mtdt_identifier='fdl-gdp-ae-ent'):
    """
    Main entry point for MAC Appeals Claim Refresh processing.
    
    Detects stale claim data for pending appeals and refreshes it by
    re-querying the EDP claims table and re-running the full enrichment.
    """
    if env is None:
        env = get_environment_from_service_account()
    else:
        print(f"✓ Using provided environment: {env}")

    myProcessor = mac_appeals_claim_refresh(
        sysConfName=sysConfName,
        projConfName=projConfName,
        tenantName=tenantName,
        env=env,
        compute_mtdt_identifier=compute_mtdt_identifier
    )
    myProcessor.processing()
