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


class mac_appeals_bq_to_staging(FDPAnalyzer):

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
            
            print("\n" + "=" * 80)
            print("METADATA CONFIGURATION")
            print("=" * 80)
            print(f"my_dict keys: {list(self.my_dict.keys())}")
            
            print("\n" + "=" * 80)
            print("INITIALIZING BIGQUERY CLIENT")
            print("=" * 80)
            client = bigquery.Client()
            print("✓ BigQuery client initialized successfully")

            print("\n" + "=" * 80)
            print("LOADING TABLE REFERENCES FROM METADATA")
            print("=" * 80)
            
            # Get mode (default to 'fast' if not set)
            mode = getattr(self, 'mode', 'fast')
            print(f"Processing Mode: {mode}")
            
            # Get table references from metadata
            sqlserver_staging_src = self.my_dict["SQL SERVER STAGING SOURCE DEV"]
            
            # Select claims source based on mode
            if mode == 'catchup':
                claims_src = self.my_dict["CLAIMS SOURCE ALL"]
                print(f"✓ Using CLAIMS SOURCE ALL (historical) for catchup mode")
            else:
                claims_src = self.my_dict["CLAIMS SOURCE DEV"]
                print(f"✓ Using CLAIMS SOURCE DEV (6-month window) for fast mode")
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
            appeals_read_ctrl_ro = self.my_dict["MAC APPEALS READ CONTROL RO"]
            appeals_read_ctrl_wr = self.my_dict["MAC APPEALS READ CONTROL WR"]
            appeals_stg_vw = self.my_dict["MAC APPEALS STAGING VIEW"]
            appeals_carriers_ro = self.my_dict["APPEALS CARRIERS RO"]
            appeals_drug_cost_list = self.my_dict["MAC APPEALS DRUG COST LIST RO"]
            appeals_buffer_wr = self.my_dict["AGENT IQ APPEALS BUFFER WR"]
            appeals_buffer_hist_wr = self.my_dict["AGENT IQ APPEALS BUFFER HIST WR"]
            holiday_list_src = self.my_dict["HOLIDAY LIST SOURCE"]
            sqlserver_staging_hist_src = self.my_dict["SQL SERVER STAGING SOURCE DEV HIST"]
            macpricing_stg_src = self.my_dict["MACPRICING STAGING SOURCE DEV"]
            chain_mac_list_src = self.my_dict["CHAINMACLIST STAGING SOURCE DEV"]
            vendor_pricing_stg_wr = self.my_dict["VENDOR PRICING STAGING WR"]
            floor_mac_src = self.my_dict["FLOOR MAC SOURCE"]


            print("\n" + "=" * 80)
            print("ENVIRONMENT DETECTION")
            print("=" * 80)
            
            # Auto-detect environment from service account
            env = get_environment_from_service_account()
            print(f"Environment (auto-detected): {env}")
            print("=" * 80)
            
            # Get the last processed timestamp from control table
            print("\nReading last processed timestamp from control table")
            try:
                control_query = f"""
                    SELECT 
                        last_read_at as process_start_timestamp
                    FROM `{appeals_read_ctrl_ro}`
                    LIMIT 1
                """
                
                control_result = client.query(control_query).result()
                control_data = list(control_result)
                
                if control_data and control_data[0].process_start_timestamp:
                    process_start_timestamp = str(control_data[0].process_start_timestamp)
                    print(f"Found last_read_at: {process_start_timestamp}")
                else:
                    # Default to initial timestamp if no control record exists
                    process_start_timestamp = '2025-10-01 00:00:00'
                    print("No control record found, using default timestamp: 2025-10-01 00:00:00")
            except Exception as ctrl_err:
                print(f"Warning: Could not read from control table: {ctrl_err}")
                print("Using default timestamp: 2025-10-01 00:00:00")
                process_start_timestamp = '2025-10-01 00:00:00'
            
            print(f"Processing appeals created after: {process_start_timestamp}")

            # Define catchup filter for catchup mode
            # In catchup mode, only process appeals that are in the buffer table (claim_available = FALSE from fast run)
            if mode == 'catchup':
                catchup_filter = f"""
                    AND src.mac_appeal_id IN (
                        SELECT DISTINCT appeal_id 
                        FROM `{appeals_buffer_wr}`
                    )
                """
                print(f"✓ Catchup mode: Processing only appeals from buffer table (missed in fast path)")
            else:
                catchup_filter = ""
                print(f"✓ Fast mode: Processing all eligible appeals")

            # ============================================
            # BUILD VENDOR PRICING STAGING TABLE
            # UNION ALL of NADAC/WAC from v_drug_chrg + PAC/CARDINAL/ELEVATE from MacPricing
            # ============================================
            print("\n" + "=" * 80)
            print("BUILDING VENDOR PRICING STAGING TABLE")
            print("=" * 80)

            vendor_pricing_query = f"""
                CREATE OR REPLACE TABLE `{vendor_pricing_stg_wr}` AS
                SELECT
                    CAST(drug.DRUG_ID AS STRING) AS ndc,
                    CAST(drug.GPI_CD AS STRING) AS gpi,
                    'NADAC' AS price_source,
                    chrg.CHRG_AMT AS undisc_unit_cost,
                    ROUND(chrg.CHRG_AMT * 0.45, 4) AS disc_unit_cost_chain,
                    ROUND(chrg.CHRG_AMT * 0.50, 4) AS disc_unit_cost_nonchain,
                    chrg.eff_dt AS effective_date,
                    chrg.exprn_dt AS expiration_date
                FROM `{drug_charge_src}` chrg
                JOIN `{drug_hist_src}` drug
                ON chrg.DRUG_PROD_GID = drug.PROD_GID
                JOIN `{macpricing_stg_src}` mac
                ON mac.ndc = CAST(drug.DRUG_ID AS STRING)
                AND mac.GPI = CAST(drug.GPI_CD AS STRING)
                AND mac.pricing_source = 'NADAC'
                WHERE chrg.CHRG_BASIS_QLFR = 'NADAC' AND chrg.DRUG_ID_TYP_CD = 'NDC'
                AND CURRENT_DATE BETWEEN chrg.eff_dt AND chrg.exprn_dt

                UNION ALL

                SELECT
                    CAST(drug.DRUG_ID AS STRING) AS ndc,
                    CAST(drug.GPI_CD AS STRING) AS gpi,
                    'WAC' AS price_source,
                    chrg.CHRG_AMT AS undisc_unit_cost,
                    ROUND(chrg.CHRG_AMT * 0.45, 4) AS disc_unit_cost_chain,
                    ROUND(chrg.CHRG_AMT * 0.50, 4) AS disc_unit_cost_nonchain,
                    chrg.eff_dt AS effective_date,
                    chrg.exprn_dt AS expiration_date
                FROM `{drug_charge_src}` chrg
                JOIN `{drug_hist_src}` drug
                ON chrg.DRUG_PROD_GID = drug.PROD_GID
                JOIN `{macpricing_stg_src}` mac
                ON mac.ndc = CAST(drug.DRUG_ID AS STRING)
                AND mac.GPI = CAST(drug.GPI_CD AS STRING)
                AND mac.pricing_source = 'WAC'
                WHERE chrg.CHRG_BASIS_QLFR = 'WAC' AND chrg.DRUG_ID_TYP_CD = 'NDC'
                AND CURRENT_DATE BETWEEN chrg.eff_dt AND chrg.exprn_dt

                UNION ALL

                SELECT
                    CAST(ndc AS STRING) AS ndc,
                    CAST(gpi AS STRING) AS gpi,
                    pricing_source AS price_source,
                    undiscounted_unit_cost AS undisc_unit_cost,
                    discounted_unit_cost_chain AS disc_unit_cost_chain,
                    discounted_unit_cost_nonchain AS disc_unit_cost_nonchain,
                    CAST(rec_create_ts AS DATE) AS effective_date,
                    DATE '2039-12-31' AS expiration_date
                FROM `{macpricing_stg_src}`
                WHERE pricing_source IN ('PAC', 'CARDINAL', 'ELEVATE')

                UNION ALL

                SELECT
                    CAST(flr.drug_id AS STRING) AS ndc,
                    CAST(flr.mac_gpi_cd AS STRING) AS gpi,
                    'FLOOR_MAC' AS price_source,
                    ROUND(flr.mac_cost_amt, 4) AS undisc_unit_cost,
                    CAST(NULL AS FLOAT64) AS disc_unit_cost_chain,
                    CAST(NULL AS FLOAT64) AS disc_unit_cost_nonchain,
                    flr.mac_eff_dt AS effective_date,
                    flr.mac_exprn_dt AS expiration_date
                FROM `{floor_mac_src}` flr
                WHERE flr.mac_list_id = 'MAC1026'
                AND flr.mac_exprn_dt > CURRENT_DATE()
                AND flr.valid_gppc = 'Y'
            """

            print("Executing vendor pricing staging query...")
            client.query(vendor_pricing_query).result()

            # Verify vendor pricing staging
            vp_count_query = f"SELECT price_source, COUNT(*) as cnt FROM `{vendor_pricing_stg_wr}` GROUP BY price_source ORDER BY price_source"
            vp_count_result = client.query(vp_count_query).result()
            print("✓ Vendor pricing staging table created")
            print("Rows by pricing source:")
            for row in vp_count_result:
                print(f"  {row.price_source}: {row.cnt:,}")

            query = f"""CREATE OR REPLACE TABLE `{appeals_stg_wr}`
                        AS
                        WITH ms_holidays AS (
                            SELECT ARRAY_AGG(holiday) as holidays FROM `{holiday_list_src}`
                        ),
                        deduped AS (
                            SELECT DISTINCT
                                claim_number,
                                mac_appeal_id,
                                MIN(rec_create_ts) AS first_created_ts
                            FROM `{sqlserver_staging_hist_src}`
                            WHERE mac_appeal_id IN (
                                SELECT DISTINCT appeal_id
                                FROM `{appeals_hist_wr}`
                            )
                            GROUP BY claim_number, mac_appeal_id
                        ),
                        first_appeal_per_claim AS (
                            SELECT claim_number, mac_appeal_id AS first_appeal_id
                            FROM deduped
                            QUALIFY ROW_NUMBER() OVER (
                                PARTITION BY claim_number
                                ORDER BY first_created_ts ASC, mac_appeal_id ASC
                            ) = 1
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
                        dispense_fee,
                        nadac_clm_sub_dt,
                        undisc_nadac_price,
                        chn_disc_nadac_price,
                        non_chn_disc_nadac_price,
                        undisc_wac_price,
                        chn_disc_wac_price,
                        non_chn_disc_wac_price,
                        undisc_pac_price,
                        chn_disc_pac_price,
                        non_chn_disc_pac_price,
                        undisc_elevate_price,
                        chn_disc_elevate_price,
                        non_chn_disc_elevate_price,
                        undisc_cardinal_price,
                        chn_disc_cardinal_price,
                        non_chn_disc_cardinal_price,
                        floor_mac,
                        is_chain,
                        lwst_aac_unit_cost,
                        claim_parent_appeal_id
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
                        dispense_fee,
                        nadac_clm_sub_dt,
                        undisc_nadac_price,
                        chn_disc_nadac_price,
                        non_chn_disc_nadac_price,
                        undisc_wac_price,
                        chn_disc_wac_price,
                        non_chn_disc_wac_price,
                        undisc_pac_price,
                        chn_disc_pac_price,
                        non_chn_disc_pac_price,
                        undisc_elevate_price,
                        chn_disc_elevate_price,
                        non_chn_disc_elevate_price,
                        undisc_cardinal_price,
                        chn_disc_cardinal_price,
                        non_chn_disc_cardinal_price,
                        floor_mac,
                        is_chain,
                        lwst_aac_unit_cost,
                        claim_parent_appeal_id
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
                        date(sqlsrv.time_limit_date) as time_limit_met , --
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
                        ndc.package_size as ndc_package_size, --NDC
                        ndc.package_qty as ndc_package_qty,-- NDC
                        ndc.total_package_qty as ndc_total_qty,-- NDC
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
                        CASE WHEN pharm.addr_st_abbr_cd = 'LA' AND TRIM(claim.PAY_MAC_LIST_ID) = 'MAC024' THEN 'Y' --sqlsrv.state can used as well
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
                        claim.phmcy_dspns_fee_amt as dispense_fee,
                        ROUND(nadac_cs.CHRG_AMT, 4) AS nadac_clm_sub_dt,
                        ROUND(vp_nadac.undisc_unit_cost, 4) AS undisc_nadac_price,
                        ROUND(vp_nadac.disc_unit_cost_chain, 4) AS chn_disc_nadac_price,
                        ROUND(vp_nadac.disc_unit_cost_nonchain, 4) AS non_chn_disc_nadac_price,
                        ROUND(vp_wac.undisc_unit_cost, 4) AS undisc_wac_price,
                        ROUND(vp_wac.disc_unit_cost_chain, 4) AS chn_disc_wac_price,
                        ROUND(vp_wac.disc_unit_cost_nonchain, 4) AS non_chn_disc_wac_price,
                        ROUND(vp_pac.undisc_unit_cost, 4) AS undisc_pac_price,
                        ROUND(vp_pac.disc_unit_cost_chain, 4) AS chn_disc_pac_price,
                        ROUND(vp_pac.disc_unit_cost_nonchain, 4) AS non_chn_disc_pac_price,
                        ROUND(vp_elev.undisc_unit_cost, 4) AS undisc_elevate_price,
                        ROUND(vp_elev.disc_unit_cost_chain, 4) AS chn_disc_elevate_price,
                        ROUND(vp_elev.disc_unit_cost_nonchain, 4) AS non_chn_disc_elevate_price,
                        ROUND(vp_card.undisc_unit_cost, 4) AS undisc_cardinal_price,
                        ROUND(vp_card.disc_unit_cost_chain, 4) AS chn_disc_cardinal_price,
                        ROUND(vp_card.disc_unit_cost_nonchain, 4) AS non_chn_disc_cardinal_price,
                        ROUND(vp_floor.undisc_unit_cost, 4) AS floor_mac,
                        CASE WHEN cml.chain_mac_list_id IS NOT NULL THEN TRUE ELSE FALSE END AS is_chain,
                        NULLIF(CASE
                            WHEN cml.chain_mac_list_id IS NOT NULL THEN
                                LEAST(
                                    COALESCE(vp_nadac.disc_unit_cost_chain, 999999),
                                    COALESCE(vp_wac.disc_unit_cost_chain, 999999),
                                    COALESCE(vp_pac.disc_unit_cost_chain, 999999),
                                    COALESCE(vp_elev.disc_unit_cost_chain, 999999),
                                    COALESCE(vp_card.disc_unit_cost_chain, 999999),
                                    COALESCE(vp_floor.undisc_unit_cost, 999999)
                                )
                            ELSE
                                LEAST(
                                    COALESCE(vp_nadac.disc_unit_cost_nonchain, 999999),
                                    COALESCE(vp_wac.disc_unit_cost_nonchain, 999999),
                                    COALESCE(vp_pac.disc_unit_cost_nonchain, 999999),
                                    COALESCE(vp_elev.disc_unit_cost_nonchain, 999999),
                                    COALESCE(vp_card.disc_unit_cost_nonchain, 999999),
                                    COALESCE(vp_floor.undisc_unit_cost, 999999)
                                )
                        END, 999999) AS lwst_aac_unit_cost,
                        CASE
                            WHEN fa.first_appeal_id != sqlsrv.mac_appeal_id
                                AND CAST(fa.claim_number AS STRING) = CAST(sqlsrv.claim_number AS STRING)
                            THEN fa.first_appeal_id
                            ELSE NULL
                        END AS claim_parent_appeal_id
                        from
                        (
                            SELECT src.*
                            FROM `{sqlserver_staging_src}` src
                            WHERE 1=1
                            {catchup_filter}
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
                        left join `{vendor_pricing_stg_wr}` vp_nadac
                        on drug.drug_id = vp_nadac.ndc and drug.gpi_cd = vp_nadac.gpi and vp_nadac.price_source = 'NADAC' and claim.fill_dt between vp_nadac.effective_date and vp_nadac.expiration_date
                        left join `{vendor_pricing_stg_wr}` vp_wac
                        on drug.drug_id = vp_wac.ndc and drug.gpi_cd = vp_wac.gpi and vp_wac.price_source = 'WAC' and claim.fill_dt between vp_wac.effective_date and vp_wac.expiration_date
                        left join `{vendor_pricing_stg_wr}` vp_pac
                        on drug.drug_id = vp_pac.ndc and drug.gpi_cd = vp_pac.gpi and vp_pac.price_source = 'PAC'
                        left join `{vendor_pricing_stg_wr}` vp_elev
                        on drug.drug_id = vp_elev.ndc and drug.gpi_cd = vp_elev.gpi and vp_elev.price_source = 'ELEVATE'
                        left join `{vendor_pricing_stg_wr}` vp_card
                        on drug.drug_id = vp_card.ndc and drug.gpi_cd = vp_card.gpi and vp_card.price_source = 'CARDINAL'
                        left join `{vendor_pricing_stg_wr}` vp_floor
                        on drug.drug_id = vp_floor.ndc and drug.gpi_cd = vp_floor.gpi and vp_floor.price_source = 'FLOOR_MAC'
                        left join `{drug_charge_src}` nadac_cs
                        on nadac_cs.DRUG_PROD_GID = drug.PROD_GID and nadac_cs.DRUG_ID_TYP_CD = 'NDC' and nadac_cs.CHRG_BASIS_QLFR = 'NADAC' and claim.fill_dt between nadac_cs.eff_dt and nadac_cs.exprn_dt and CAST(nadac_cs.src_chg_ts AS DATE) <= claim.evnt_dt
                        left join `{chain_mac_list_src}` cml
                        on COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) = cml.chain_mac_list_id
                        left join first_appeal_per_claim fa
                        on cast(sqlsrv.claim_number as string) = cast(fa.claim_number as string)
                        )
                        CROSS JOIN ms_holidays ms_hol
                        where TRIM(UPPER(appeal_type)) IN ('MAC', 'NMAC') -- MAC & non-MAC appeals ONLY
                        and (
                            claim_available = FALSE
                            OR (
                                (TRIM(UPPER(appeal_type)) = 'NMAC' and COALESCE(pharmacy_state, 'other') not in ('ID'))
                                or (
                                    TRIM(UPPER(appeal_type)) = 'MAC'
                                    and carrier_id NOT IN ('6500', '7117', '7118', '5526', '5527', '1412', '2408')
                                    and COALESCE(lob, 'Other') NOT IN ('MEDD', 'Federal Plan') 
                                    and pharmacy_state not in ('MD', 'KY', 'NJ', 'PA')
                                )
                            )
                        )
                        and appeal_id not in (select distinct appeal_id from `{appeals_hist_wr}`) -- Exclude appeals already in history
                    )"""
            
            print("Executing query")
            results = client.query(query).result()
            print("Loaded mac appeals to staging table")
            
            # ============================================
            # LOAD REJECTED MAC APPEALS (appeal_status = 15)
            # Appeals that were reclassified to MAC but rejected by carrier/LOB filters
            # ============================================
            print("\n" + "=" * 80)
            print("LOADING REJECTED MAC APPEALS (appeal_status = 15)")
            print("=" * 80)
            
            # Get count before insert
            before_count_query = f"SELECT COUNT(*) as count FROM `{appeals_stg_wr}`"
            before_count_result = client.query(before_count_query).result()
            before_count = list(before_count_result)[0].count
            print(f"Staging table count before rejected appeals: {before_count}")
            
            # Insert rejected appeals - same SQL but for appeals that would have been filtered out
            # These are MAC appeals (after reclassification) with appeal_status = 15 that were rejected
            rejected_appeals_query = f"""
                INSERT INTO `{appeals_stg_wr}`
                WITH ms_holidays AS (
                    SELECT ARRAY_AGG(holiday) as holidays FROM `{holiday_list_src}`
                ),
                deduped AS (
                    SELECT DISTINCT
                        claim_number,
                        mac_appeal_id,
                        MIN(rec_create_ts) AS first_created_ts
                    FROM `{sqlserver_staging_hist_src}`
                    WHERE mac_appeal_id IN (
                        SELECT DISTINCT appeal_id
                        FROM `{appeals_hist_wr}`
                    )
                    GROUP BY claim_number, mac_appeal_id
                ),
                first_appeal_per_claim AS (
                    SELECT claim_number, mac_appeal_id AS first_appeal_id
                    FROM deduped
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY claim_number
                        ORDER BY first_created_ts ASC, mac_appeal_id ASC
                    ) = 1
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
                dispense_fee,
                nadac_clm_sub_dt,
                undisc_nadac_price,
                chn_disc_nadac_price,
                non_chn_disc_nadac_price,
                undisc_wac_price,
                chn_disc_wac_price,
                non_chn_disc_wac_price,
                undisc_pac_price,
                chn_disc_pac_price,
                non_chn_disc_pac_price,
                undisc_elevate_price,
                chn_disc_elevate_price,
                non_chn_disc_elevate_price,
                undisc_cardinal_price,
                chn_disc_cardinal_price,
                non_chn_disc_cardinal_price,
                floor_mac,
                is_chain,
                lwst_aac_unit_cost,
                claim_parent_appeal_id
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
                dispense_fee,
                nadac_clm_sub_dt,
                undisc_nadac_price,
                chn_disc_nadac_price,
                non_chn_disc_nadac_price,
                undisc_wac_price,
                chn_disc_wac_price,
                non_chn_disc_wac_price,
                undisc_pac_price,
                chn_disc_pac_price,
                non_chn_disc_pac_price,
                undisc_elevate_price,
                chn_disc_elevate_price,
                non_chn_disc_elevate_price,
                undisc_cardinal_price,
                chn_disc_cardinal_price,
                non_chn_disc_cardinal_price,
                floor_mac,
                is_chain,
                lwst_aac_unit_cost,
                claim_parent_appeal_id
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
                claim.phmcy_dspns_fee_amt as dispense_fee,
                ROUND(nadac_cs.CHRG_AMT, 4) AS nadac_clm_sub_dt,
                ROUND(vp_nadac.undisc_unit_cost, 4) AS undisc_nadac_price,
                ROUND(vp_nadac.disc_unit_cost_chain, 4) AS chn_disc_nadac_price,
                ROUND(vp_nadac.disc_unit_cost_nonchain, 4) AS non_chn_disc_nadac_price,
                ROUND(vp_wac.undisc_unit_cost, 4) AS undisc_wac_price,
                ROUND(vp_wac.disc_unit_cost_chain, 4) AS chn_disc_wac_price,
                ROUND(vp_wac.disc_unit_cost_nonchain, 4) AS non_chn_disc_wac_price,
                ROUND(vp_pac.undisc_unit_cost, 4) AS undisc_pac_price,
                ROUND(vp_pac.disc_unit_cost_chain, 4) AS chn_disc_pac_price,
                ROUND(vp_pac.disc_unit_cost_nonchain, 4) AS non_chn_disc_pac_price,
                ROUND(vp_elev.undisc_unit_cost, 4) AS undisc_elevate_price,
                ROUND(vp_elev.disc_unit_cost_chain, 4) AS chn_disc_elevate_price,
                ROUND(vp_elev.disc_unit_cost_nonchain, 4) AS non_chn_disc_elevate_price,
                ROUND(vp_card.undisc_unit_cost, 4) AS undisc_cardinal_price,
                ROUND(vp_card.disc_unit_cost_chain, 4) AS chn_disc_cardinal_price,
                ROUND(vp_card.disc_unit_cost_nonchain, 4) AS non_chn_disc_cardinal_price,
                ROUND(vp_floor.undisc_unit_cost, 4) AS floor_mac,
                CASE WHEN cml.chain_mac_list_id IS NOT NULL THEN TRUE ELSE FALSE END AS is_chain,
                NULLIF(CASE
                    WHEN cml.chain_mac_list_id IS NOT NULL THEN
                        LEAST(
                            COALESCE(vp_nadac.disc_unit_cost_chain, 999999),
                            COALESCE(vp_wac.disc_unit_cost_chain, 999999),
                            COALESCE(vp_pac.disc_unit_cost_chain, 999999),
                            COALESCE(vp_elev.disc_unit_cost_chain, 999999),
                            COALESCE(vp_card.disc_unit_cost_chain, 999999),
                            COALESCE(vp_floor.undisc_unit_cost, 999999)
                        )
                    ELSE
                        LEAST(
                            COALESCE(vp_nadac.disc_unit_cost_nonchain, 999999),
                            COALESCE(vp_wac.disc_unit_cost_nonchain, 999999),
                            COALESCE(vp_pac.disc_unit_cost_nonchain, 999999),
                            COALESCE(vp_elev.disc_unit_cost_nonchain, 999999),
                            COALESCE(vp_card.disc_unit_cost_nonchain, 999999),
                            COALESCE(vp_floor.undisc_unit_cost, 999999)
                        )
                END, 999999) AS lwst_aac_unit_cost,
                CASE
                    WHEN fa.first_appeal_id != sqlsrv.mac_appeal_id
                        AND CAST(fa.claim_number AS STRING) = CAST(sqlsrv.claim_number AS STRING)
                    THEN fa.first_appeal_id
                    ELSE NULL
                END AS claim_parent_appeal_id
                from
                (
                    -- EARLY FILTER: Only appeal_status=15, not in history, not in staging
                    -- Using LEFT JOIN + IS NULL pattern (faster than NOT IN/NOT EXISTS)
                    SELECT src.*
                    FROM `{sqlserver_staging_src}` src
                    LEFT JOIN `{appeals_hist_wr}` hist ON src.mac_appeal_id = hist.appeal_id
                    LEFT JOIN `{appeals_stg_wr}` stg ON src.mac_appeal_id = stg.appeal_id
                    WHERE src.appeal_status = 15
                    AND hist.appeal_id IS NULL  -- Not in history
                    AND stg.appeal_id IS NULL   -- Not in staging
                    {catchup_filter}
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
                left join `{vendor_pricing_stg_wr}` vp_nadac
                on drug.drug_id = vp_nadac.ndc and drug.gpi_cd = vp_nadac.gpi and vp_nadac.price_source = 'NADAC' and claim.fill_dt between vp_nadac.effective_date and vp_nadac.expiration_date
                left join `{vendor_pricing_stg_wr}` vp_wac
                on drug.drug_id = vp_wac.ndc and drug.gpi_cd = vp_wac.gpi and vp_wac.price_source = 'WAC' and claim.fill_dt between vp_wac.effective_date and vp_wac.expiration_date
                left join `{vendor_pricing_stg_wr}` vp_pac
                on drug.drug_id = vp_pac.ndc and drug.gpi_cd = vp_pac.gpi and vp_pac.price_source = 'PAC'
                left join `{vendor_pricing_stg_wr}` vp_elev
                on drug.drug_id = vp_elev.ndc and drug.gpi_cd = vp_elev.gpi and vp_elev.price_source = 'ELEVATE'
                left join `{vendor_pricing_stg_wr}` vp_card
                on drug.drug_id = vp_card.ndc and drug.gpi_cd = vp_card.gpi and vp_card.price_source = 'CARDINAL'
                left join `{vendor_pricing_stg_wr}` vp_floor
                on drug.drug_id = vp_floor.ndc and drug.gpi_cd = vp_floor.gpi and vp_floor.price_source = 'FLOOR_MAC'
                left join `{drug_charge_src}` nadac_cs
                on nadac_cs.DRUG_PROD_GID = drug.PROD_GID and nadac_cs.DRUG_ID_TYP_CD = 'NDC' and nadac_cs.CHRG_BASIS_QLFR = 'NADAC' and claim.evnt_dt between nadac_cs.eff_dt and nadac_cs.exprn_dt and CAST(nadac_cs.src_chg_ts AS DATE) <= claim.evnt_dt
                left join `{chain_mac_list_src}` cml
                on COALESCE(NULLIF(TRIM(claim.pay_mac_list_id), ''), claim.PHMCY_CHRG_BASIS_QLFR_CD) = cml.chain_mac_list_id
                left join first_appeal_per_claim fa
                on cast(sqlsrv.claim_number as string) = cast(fa.claim_number as string)
                )
                CROSS JOIN ms_holidays ms_hol
                )
                WHERE TRIM(UPPER(appeal_type)) = 'MAC'  -- Only reclassified MAC appeals
            """
            print("Executing rejected appeals query (appeal_status = 15)...")
            rejected_result = client.query(rejected_appeals_query).result()
            
            # Get count after insert
            after_count_query = f"SELECT COUNT(*) as count FROM `{appeals_stg_wr}`"
            after_count_result = client.query(after_count_query).result()
            after_count = list(after_count_result)[0].count
            
            rejected_count = after_count - before_count
            print(f"✓ Loaded {rejected_count} rejected MAC appeals (appeal_status = 15)")
            print(f"  - Staging count before: {before_count}")
            print(f"  - Staging count after: {after_count}")
            print(f"  - Rejected appeals inserted: {rejected_count}")
            
            # Update control table with actual max timestamp from loaded data.
            # Only update in FAST mode. Catchup mode processes buffer appeals
            # and should NOT advance last_read_at -- new appeals that arrived
            # between fast and catchup sit in the staging table but were not
            # processed (filtered out by catchup_filter). Advancing past them
            # would cause those appeals to be lost.
            if mode == 'catchup':
                print("Catchup mode: Skipping control table update (only fast mode advances last_read_at)")
            else:
                print("Updating control table with actual max rec_create_ts from loaded data")
                try:
                    max_ts_query = f"""
                        SELECT 
                            COUNT(*) as record_count,
                            MAX(rec_create_ts) as max_rec_create_ts
                        FROM `{sqlserver_staging_src}`
                        WHERE rec_create_ts > TIMESTAMP('{process_start_timestamp}')
                    """
                    
                    max_ts_result = client.query(max_ts_query).result()
                    max_ts_data = list(max_ts_result)[0]
                    record_count = max_ts_data.record_count
                    max_rec_create_ts = max_ts_data.max_rec_create_ts
                    
                    if max_rec_create_ts:
                        update_control_query = f"""
                            UPDATE `{appeals_read_ctrl_wr}` 
                            SET 
                                last_read_at = TIMESTAMP('{max_rec_create_ts}'),
                                updated_at = CURRENT_TIMESTAMP()
                            WHERE TRUE
                        """
                        
                        client.query(update_control_query).result()
                        print(f"✓ Control table updated successfully")
                        print(f"  - Previous last_read_at: {process_start_timestamp}")
                        print(f"  - New last_read_at: {max_rec_create_ts}")
                        print(f"  - Records processed: {record_count}")
                    else:
                        print(f"⚠ No new records found to process")
                        print(f"  - last_read_at unchanged: {process_start_timestamp}")
                        
                except Exception as update_err:
                    print(f"Warning: Could not update control table: {update_err}")
            
            # ============================================
            # LOAD CLAIM-UNAVAILABLE APPEALS TO BUFFER TABLE
            # Keep a list of appeals with missing claim context for downstream AgentIQ handling.
            # ============================================
            print("\n" + "=" * 80)
            print("LOADING CLAIM-UNAVAILABLE APPEALS TO BUFFER TABLE")
            print("=" * 80)
            try:
                # Get buffer count before for audit logging.
                buffer_before_query = f"SELECT COUNT(*) as count FROM `{appeals_buffer_wr}`"
                buffer_before_result = client.query(buffer_before_query).result()
                buffer_before_count = list(buffer_before_result)[0].count

                # Truncate and reload buffer table with any remaining claim-unavailable appeals.
                # Both fast and catchup modes follow the same flow:
                #   1. Truncate buffer
                #   2. Insert appeals still missing claim data
                #   3. Persist new entries to buffer history
                print(f"  - Mode: {mode.upper()}")
                truncate_buffer_query = f"TRUNCATE TABLE `{appeals_buffer_wr}`"
                client.query(truncate_buffer_query).result()

                buffer_insert_query = f"""
                    INSERT INTO `{appeals_buffer_wr}` (
                        appeal_id,
                        date_received,
                        created_at
                    )
                    SELECT DISTINCT
                        stg.appeal_id,
                        DATE(stg.date_received) as date_received,
                        COALESCE(stg.created_at, CURRENT_TIMESTAMP()) as created_at
                    FROM `{appeals_stg_vw}` stg
                    WHERE stg.claim_available = FALSE
                      AND stg.appeal_id IS NOT NULL;
                """

                print(f"Truncating and loading claim-unavailable appeals into buffer table...")
                client.query(buffer_insert_query).result()

                buffer_after_query = f"SELECT COUNT(*) as count FROM `{appeals_buffer_wr}`"
                buffer_after_result = client.query(buffer_after_query).result()
                buffer_after_count = list(buffer_after_result)[0].count
                buffer_inserted_count = buffer_after_count

                print(f"✓ Buffer table load completed")
                print(f"  - Buffer before: {buffer_before_count}")
                print(f"  - Buffer truncated rows: {buffer_before_count}")
                print(f"  - New records inserted: {buffer_inserted_count}")
                print(f"  - Buffer after: {buffer_after_count}")

                # Persist current buffer snapshot to buffer history table.
                buffer_hist_before_query = f"SELECT COUNT(*) as count FROM `{appeals_buffer_hist_wr}`"
                buffer_hist_before_result = client.query(buffer_hist_before_query).result()
                buffer_hist_before_count = list(buffer_hist_before_result)[0].count

                buffer_hist_insert_query = f"""
                    INSERT INTO `{appeals_buffer_hist_wr}` (
                        appeal_id,
                        date_received,
                        created_at
                    )
                    SELECT
                        appeal_id,
                        date_received,
                        created_at
                    FROM `{appeals_buffer_wr}` stg
                    WHERE NOT EXISTS (
                          SELECT 1
                          FROM `{appeals_buffer_hist_wr}` buf
                          WHERE buf.appeal_id = stg.appeal_id
                      )
                """
                print(f"Inserting buffer records into buffer history table...")
                client.query(buffer_hist_insert_query).result()

                buffer_hist_after_query = f"SELECT COUNT(*) as count FROM `{appeals_buffer_hist_wr}`"
                buffer_hist_after_result = client.query(buffer_hist_after_query).result()
                buffer_hist_after_count = list(buffer_hist_after_result)[0].count
                buffer_hist_inserted_count = buffer_hist_after_count - buffer_hist_before_count

                print(f"✓ Buffer history table load completed")
                print(f"  - Buffer hist before: {buffer_hist_before_count}")
                print(f"  - New records inserted: {buffer_hist_inserted_count}")
                print(f"  - Buffer hist after: {buffer_hist_after_count}")

            except Exception as buffer_err:
                print(f"❌ ERROR: Could not complete buffer table truncate/load process: {buffer_err}")
                print(traceback.format_exc())
                raise Exception(f"Buffer table truncate/load failed: {buffer_err}")
            
            # ============================================
            # REMOVE CLAIM-UNAVAILABLE APPEALS FROM STAGING TABLE
            # Appeals without valid claim data should not proceed to history or downstream processing.
            # ============================================
            print("\n" + "=" * 80)
            print("REMOVING CLAIM-UNAVAILABLE APPEALS FROM STAGING TABLE")
            print("=" * 80)
            try:
                # Count claim-unavailable appeals before deletion for audit trail
                unavailable_count_query = f"""
                    SELECT COUNT(*) as count
                    FROM `{appeals_stg_wr}`
                    WHERE claim_available = FALSE
                """
                unavailable_count_result = client.query(unavailable_count_query).result()
                unavailable_count = list(unavailable_count_result)[0].count
                print(f"Found {unavailable_count} appeal(s) with claim_available = false in staging")

                if unavailable_count > 0:
                    # Delete appeals where claim data could not be resolved
                    delete_query = f"""
                        DELETE FROM `{appeals_stg_wr}`
                        WHERE COALESCE(claim_available, FALSE) = FALSE
                    """
                    print(f"Deleting claim-unavailable appeals from staging table...")
                    client.query(delete_query).result()

                    # Verify deletion by re-counting staging table
                    stg_after_delete_query = f"SELECT COUNT(*) as count FROM `{appeals_stg_wr}`"
                    stg_after_delete_result = client.query(stg_after_delete_query).result()
                    stg_after_delete_count = list(stg_after_delete_result)[0].count

                    print(f"✓ Claim-unavailable appeals removed from staging")
                    print(f"  - Appeals deleted: {unavailable_count}")
                    print(f"  - Staging count after deletion: {stg_after_delete_count}")
                else:
                    print(f"✓ No claim-unavailable appeals to remove from staging")

            except Exception as del_err:
                print(f"❌ ERROR: Could not remove claim-unavailable appeals from staging: {del_err}")
                print(traceback.format_exc())
                raise Exception(f"Staging claim-unavailable deletion failed: {del_err}")

            # Load staging data to history table
            print("\n" + "=" * 80)
            print("LOADING STAGING TO HISTORY TABLE")
            print("=" * 80)
            try:
                # Get staging count before insert
                staging_count_query = f"SELECT COUNT(*) as count FROM `{appeals_stg_vw}`"
                staging_count_result = client.query(staging_count_query).result()
                staging_count = list(staging_count_result)[0].count
                
                # Get history count before insert
                hist_before_query = f"SELECT COUNT(*) as count FROM `{appeals_hist_wr}`"
                hist_before_result = client.query(hist_before_query).result()
                hist_before_count = list(hist_before_result)[0].count
                
                # Simple insert query - only insert appeals not already in history
                history_insert_query = f"""
                    INSERT INTO `{appeals_hist_wr}` (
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
                        tat_complaince_flag,
                        time_limit_met_flag,
                        claim_submit_date,
                        cms_cntrct_id,
                        mony_cd,
                        load_timestamp,
                        pharmacy_address,
                        anthem_ind,
                        appeal_owner_id,
                        ownership_type,
                        claim_available,
                        dispense_fee,
                        nadac_clm_sub_dt,
                        undisc_nadac_price,
                        chn_disc_nadac_price,
                        non_chn_disc_nadac_price,
                        undisc_wac_price,
                        chn_disc_wac_price,
                        non_chn_disc_wac_price,
                        undisc_pac_price,
                        chn_disc_pac_price,
                        non_chn_disc_pac_price,
                        undisc_elevate_price,
                        chn_disc_elevate_price,
                        non_chn_disc_elevate_price,
                        undisc_cardinal_price,
                        chn_disc_cardinal_price,
                        non_chn_disc_cardinal_price,
                        floor_mac,
                        is_chain,
                        lwst_aac_unit_cost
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
                        tat_complaince_flag,
                        time_limit_met_flag,
                        claim_submit_date,
                        cms_cntrct_id,
                        mony_cd,
                        current_timestamp() as load_timestamp,
                        pharmacy_address,
                        anthem_ind,
                        appeal_owner_id,
                        ownership_type,
                        claim_available,
                        dispense_fee,
                        nadac_clm_sub_dt,
                        undisc_nadac_price,
                        chn_disc_nadac_price,
                        non_chn_disc_nadac_price,
                        undisc_wac_price,
                        chn_disc_wac_price,
                        non_chn_disc_wac_price,
                        undisc_pac_price,
                        chn_disc_pac_price,
                        non_chn_disc_pac_price,
                        undisc_elevate_price,
                        chn_disc_elevate_price,
                        non_chn_disc_elevate_price,
                        undisc_cardinal_price,
                        chn_disc_cardinal_price,
                        non_chn_disc_cardinal_price,
                        floor_mac,
                        is_chain,
                        lwst_aac_unit_cost
                    FROM `{appeals_stg_vw}`
                    WHERE appeal_id NOT IN (
                        SELECT DISTINCT appeal_id
                        FROM `{appeals_hist_wr}`
                    )
                    AND claim_available = TRUE
                """
                
                print(f"Inserting new appeals from staging to history...")
                history_result = client.query(history_insert_query).result()
                
                # Get history count after insert
                hist_after_query = f"SELECT COUNT(*) as count FROM `{appeals_hist_wr}`"
                hist_after_result = client.query(hist_after_query).result()
                hist_after_count = list(hist_after_result)[0].count
                
                inserted_count = hist_after_count - hist_before_count
                
                print(f"✓ History table load completed")
                print(f"  - Staging records: {staging_count}")
                print(f"  - History before: {hist_before_count}")
                print(f"  - New records inserted: {inserted_count}")
                print(f"  - History after: {hist_after_count}")
                print(f"  - Duplicates skipped: {staging_count - inserted_count}")
                
            except Exception as hist_err:
                print(f"❌ ERROR: Could not load to history table: {hist_err}")
                print(traceback.format_exc())
                print("\n⚠️  CRITICAL: History table load failed - this is required for data integrity!")
                print("⚠️  The staging table was created but history table was not updated.")
                print("⚠️  Re-running the DAG will attempt to load the same records again.")
                raise Exception(f"History table load failed: {hist_err}")

        except Exception as e:
            print("\n" + "="*80)
            print("❌ CRITICAL ERROR: MAC Appeals to staging table failed")
            print("="*80)
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)
            
            from datetime import datetime
            now = datetime.now()
            current_time = now.strftime("%Y-%m-%d %H:%M:%S")
            print(" **************************** End time: {} ******************************".format(current_time))
            print("="*80)
            
            # Re-raise the exception to fail the DAG
            raise

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return 'success'


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env=None,compute_mtdt_identifier='fdl-gdp-ae-ent', mode='fast'): # added for compute project:
    """
    Main entry point for MAC Appeals BQ to Staging processing.
    
    Args:
        mode: 'fast' (default) - Uses CLAIMS SOURCE DEV (6-month window), processes all appeals
              'catchup' - Uses CLAIMS SOURCE ALL (historical), processes only missed appeals
    
    Note: For catchup mode, use mac_appeals_bq_to_staging_catchup.py wrapper
    """
    # Auto-detect environment from service account if not provided
    if env is None:
        env = get_environment_from_service_account()
    else:
        print(f"✓ Using provided environment: {env}")
    
    print(f"✓ Using mode: {mode}")
    
    print(f"\n{'='*80}")
    print(f"PROCESSING MODE: {mode.upper()}")
    print(f"{'='*80}")
    if mode == 'fast':
        print("  - Using: CLAIMS SOURCE DEV (6-month window)")
        print("  - Processing: All new appeals")
    elif mode == 'catchup':
        print("  - Using: CLAIMS SOURCE ALL (historical)")
        print("  - Processing: Only missed appeals (claim_available = FALSE)")
    print(f"{'='*80}\n")
    
    myProcessor=mac_appeals_bq_to_staging(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.mode = mode  # Pass mode to the processor
    myProcessor.processing()
