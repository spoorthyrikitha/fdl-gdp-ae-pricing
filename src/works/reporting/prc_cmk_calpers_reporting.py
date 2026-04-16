# +
### ==================================================
###
### Script Name: CalPERS Reporting 
###
### Description: Generates weekly price impact report for CalPERS (644C)
###
### Version: 1.0
###
### Date: 30-MAR-2026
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


class prc_cmk_calpers_reporting(FDPAnalyzer):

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
            env = get_environment_from_service_account()
            client = bigquery.Client()
            storage_client = storage.Client()
            bucket_name = f"fdl-gdp-ae-ent-data-{env}"
            bucket = storage_client.get_bucket(bucket_name)

            imp_model_data = my_dict.get("IMP MODEL DATA")
            audit_report =  my_dict.get("AUDIT REPORT")
            pricing_hist = my_dict.get("PRICING HIST")
            vcml_ref = my_dict.get("VCML REF")
            v_drug_mac_hist = my_dict.get("DRUG MAC HIST")
            base_mac_snapshot_data = my_dict.get("BASE MAC SNAPSHOT DATA")
            v_drug_denorm = my_dict.get("V DRUG DENORM")
            medispan_gpi_ndc_updts = my_dict.get("MEDISPAN GPI NDC")


            imp_query = f"""
                SELECT COUNT(*) AS record_count 
                FROM {imp_model_data} imp_data
                JOIN {vcml_ref} vcml_ref
                ON trim(imp_data.mac_list_id) = trim(vcml_ref.vcml_id)
                WHERE DATE(process_ts) BETWEEN CURRENT_DATE() - INTERVAL 7 DAY AND CURRENT_DATE() - INTERVAL 1 DAY
            """

            algo_query = f"""
                SELECT COUNT(*) AS record_count
                FROM {pricing_hist} hist
                JOIN {audit_report} rprt
                ON hist.customer_id = rprt.customer_id
                AND hist.mac_list_id = rprt.mac_list_id
                AND hist.process_gid = rprt.process_gid
                AND hist.run_id      = rprt.run_id
                WHERE DATE(hist.process_ts) BETWEEN CURRENT_DATE() - INTERVAL 7 DAY AND CURRENT_DATE() - INTERVAL 1 DAY
            """


            imp_model_count = client.query(imp_query).to_dataframe().iloc[0]['record_count']
            algo_query_count = client.query(algo_query).to_dataframe().iloc[0]['record_count']

            print(f"IMP MODEL DATA count: {imp_model_count}, PRICING HIST/AUDIT REPORT count: {algo_query_count}")

            if imp_model_count == 0 and algo_query_count == 0:
                print("No records found in either source for the past 7 days. Skipping report.")

            else:
                # ---- Define SQL CTE parts ----

                mac_cost_cte = f"""
                    mac_cost_at_process_time AS (
                        SELECT
                            txt_hist.mac_list_id,
                            txt_hist.mac_gpi_cd,
                            txt_hist.mac_gppc_cd,
                            txt_hist.ndclabel                AS mac_ndc_lblr_id,
                            txt_hist.ndcprod                 AS mac_ndc_prod_cd,
                            txt_hist.ndcpkg                  AS mac_ndc_pkg_cd,
                            DATE(txt_hist.process_ts)        AS process_date,
                            snp.load_date,
                            snp.mac_cost_amt                 AS mac_cost_at_process_time,
                            snp.mac_eff_dt                   AS current_mac_eff_dt,
                            snp.mac_exprn_dt                 AS current_mac_exprn_dt
                        FROM {imp_model_data} txt_hist
                        JOIN (
                            SELECT *,
                                ROW_NUMBER() OVER (
                                    PARTITION BY mac_list_id, mac_gpi_cd, mac_ndc_lblr_id,
                                                mac_ndc_prod_cd, mac_ndc_pkg_cd, load_date
                                    ORDER BY load_date DESC
                                ) AS rn
                            FROM {base_mac_snapshot_data}
                        ) snp
                            ON  txt_hist.mac_list_id = snp.mac_list_id
                            AND txt_hist.mac_gpi_cd  = snp.mac_gpi_cd
                            AND txt_hist.mac_gppc_cd = snp.mac_gppc_cd
                            AND txt_hist.ndclabel    = snp.mac_ndc_lblr_id
                            AND txt_hist.ndcprod     = snp.mac_ndc_prod_cd
                            AND txt_hist.ndcpkg      = snp.mac_ndc_pkg_cd
                            AND snp.load_date       <= DATE(txt_hist.process_ts)
                            AND snp.rn               = 1
                            AND snp.mac_list_id      = 'MAC664C1'
                        QUALIFY ROW_NUMBER() OVER (
                            PARTITION BY txt_hist.mac_list_id, txt_hist.mac_gpi_cd, txt_hist.mac_gppc_cd,
                                        txt_hist.ndclabel, txt_hist.ndcprod, txt_hist.ndcpkg,
                                        DATE(txt_hist.process_ts)
                            ORDER BY snp.load_date DESC
                        ) = 1
                    )"""

                gcp_data_cte = f"""
                    gcp_data AS (
                        SELECT
                            hist.customer_id,
                            hist.mac_list_id,
                            hist.mac_gpi_cd,
                            hist.mac_gppc_cd,
                            hist.mac_ndc_lblr_id,
                            hist.mac_ndc_prod_cd,
                            hist.mac_ndc_pkg_cd,
                            hist.vcml_gnrc_unt_cost_amt                              AS current_mac_cost_amt,
                            hist.vcml_mac_eff_dt                                     AS current_mac_eff_dt,
                            hist.vcml_mac_exprn_dt                                   AS current_mac_exprn_dt,
                            hist.final_mac_eff_dt                                    AS proposed_mac_eff_dt,
                            hist.final_mac_exprn_dt                                  AS proposed_mac_exprn_dt,
                            DATE(hist.process_ts)                                    AS change_date,
                            hist.gnrc_calc_amt                                       AS proposed_mac_cost,
                            hist.vcml_gnrc_unt_cost_amt - hist.gnrc_calc_amt         AS mac_change,
                            ROUND(
                                SAFE_DIVIDE(
                                    hist.gnrc_calc_amt - hist.vcml_gnrc_unt_cost_amt,
                                    hist.vcml_gnrc_unt_cost_amt
                                ) * 100, 2
                            )                                                        AS mac_change_pct,
                            hist.process_name                                        AS change_reason,
                            'GCP_HIST'                                               AS data_source
                        FROM {pricing_hist} hist
                        JOIN {audit_report} rprt
                            ON  hist.customer_id = rprt.customer_id
                            AND hist.mac_list_id = rprt.mac_list_id
                            AND hist.process_gid = rprt.process_gid
                            AND hist.run_id      = rprt.run_id
                        WHERE DATE(hist.process_ts) BETWEEN CURRENT_DATE() - INTERVAL 7 DAY AND CURRENT_DATE() - INTERVAL 1 DAY
                        AND rprt.load_success      = 'SUCCESS'
                        AND hist.pricing_sent_flag = 'Y'
                        AND hist.mac_list_id       = 'MAC664C1'
                    )"""

                dnorm_ctes = [
                    f"""dnorm_old AS (
                        SELECT DISTINCT gpi_cd, gpi_nm
                        FROM {v_drug_denorm} dnorm
                        WHERE gpi_nm IS NOT NULL AND gpi_nm != ''
                    )""",
                    f"""dnorm_new_1 AS (
                        SELECT DISTINCT coalesce(new_gpi, gpi) as gpi_cd, gpi_name as gpi_nm
                        FROM {medispan_gpi_ndc_updts} medispn
                        WHERE gpi_name IS NOT NULL AND gpi_name != ''
                    )""",
                    f"""dnorm_new_2 AS (
                        SELECT DISTINCT coalesce(gpi, new_gpi) as gpi_cd, gpi_name as gpi_nm
                        FROM {medispan_gpi_ndc_updts} medispn
                        WHERE gpi_name IS NOT NULL AND gpi_name != ''
                    )""",
                    """dnorm AS (
                        SELECT gpi_cd, gpi_nm
                        FROM (
                            SELECT * FROM dnorm_old
                            UNION ALL
                            SELECT * FROM dnorm_new_1
                            UNION ALL
                            SELECT * FROM dnorm_new_2
                        )QUALIFY ROW_NUMBER() OVER(PARTITION BY gpi_cd ORDER BY gpi_nm DESC) = 1
                    )"""
                ]

                # Part 1 of complete_data: TXT_HIST (uses mac_cost_at_process_time)
                txt_hist_select = f"""
                    SELECT
                        ref.customer_id,
                        txt_hist.mac_list_id,
                        txt_hist.mac_gpi_cd,
                        txt_hist.mac_gppc_cd,
                        txt_hist.ndclabel                                            AS mac_ndc_lblr_id,
                        txt_hist.ndcprod                                             AS mac_ndc_prod_cd,
                        txt_hist.ndcpkg                                              AS mac_ndc_pkg_cd,
                        mcp.mac_cost_at_process_time                                 AS current_mac_cost_amt,
                        mcp.current_mac_eff_dt,
                        mcp.current_mac_exprn_dt,
                        PARSE_DATE('%Y-%m-%d', CONCAT(
                            CAST(1900 + CAST(SUBSTR(fromdt, 1, 3) AS INT64) AS STRING),
                            '-', SUBSTR(fromdt, 4, 2), '-', SUBSTR(fromdt, 6, 2)
                        ))                                                           AS proposed_mac_eff_dt,
                        PARSE_DATE('%Y-%m-%d', CONCAT(
                            CAST(1900 + CAST(SUBSTR(thrudt, 1, 3) AS INT64) AS STRING),
                            '-', SUBSTR(thrudt, 4, 2), '-', SUBSTR(thrudt, 6, 2)
                        ))                                                           AS proposed_mac_exprn_dt,
                        DATE(txt_hist.process_ts)                                    AS change_date,
                        CAST(txt_hist.macprc AS INT64) / 100000.0                    AS proposed_mac_cost,
                        mcp.mac_cost_at_process_time
                            - (CAST(txt_hist.macprc AS INT64) / 100000.0)           AS mac_change,
                        ROUND(
                            SAFE_DIVIDE(
                                (CAST(txt_hist.macprc AS INT64) / 100000.0) - mcp.mac_cost_at_process_time,
                                mcp.mac_cost_at_process_time
                            ) * 100, 2
                        )                                                            AS mac_change_pct,
                        CASE
                            WHEN created_text_file_name LIKE 'Work_Table_Option_2_Scale_Factor_Change%' THEN 'Scale Factor Change'
                            WHEN created_text_file_name LIKE 'ger_daily_maintenance%'                   THEN 'Mac Maintenance Updates'
                            WHEN created_text_file_name LIKE 'Work_Table_Option_3_New_VCML%'            THEN 'New VCML Creation'
                            WHEN created_text_file_name LIKE 'Work_Table_Option_3_New_Clone_VCML%'      THEN 'New VCML Clone Creation'
                            WHEN created_text_file_name LIKE 'Work_Table_Option_1_Base_MAC_Change%'     THEN 'Base Mac Change'
                            WHEN created_text_file_name LIKE 'Work_Table_Option_2_SF_Clone_VCML%'       THEN 'Scale Factor Clone Change'
                            ELSE 'Others'
                        END                                                          AS change_reason,
                        'TXT_HIST'                                                   AS data_source
                    FROM {imp_model_data} txt_hist
                    JOIN {vcml_ref} ref
                        ON txt_hist.mac_list_id = ref.vcml_id
                    JOIN mac_cost_at_process_time mcp
                        ON  txt_hist.mac_list_id      = mcp.mac_list_id
                        AND txt_hist.mac_gpi_cd       = mcp.mac_gpi_cd
                        AND txt_hist.ndclabel         = mcp.mac_ndc_lblr_id
                        AND txt_hist.ndcprod          = mcp.mac_ndc_prod_cd
                        AND txt_hist.ndcpkg           = mcp.mac_ndc_pkg_cd
                        AND DATE(txt_hist.process_ts) = mcp.process_date
                    WHERE DATE(txt_hist.process_ts) BETWEEN CURRENT_DATE() - INTERVAL 7 DAY AND CURRENT_DATE() - INTERVAL 1 DAY
                    AND ref.vcml_id                 = 'MAC664C1'"""

                # Part 2 of complete_data: GCP_HIST (uses gcp_data)
                gcp_hist_select = """
                    SELECT
                        customer_id,
                        mac_list_id,
                        mac_gpi_cd,
                        mac_gppc_cd,
                        mac_ndc_lblr_id,
                        mac_ndc_prod_cd,
                        mac_ndc_pkg_cd,
                        current_mac_cost_amt,
                        current_mac_eff_dt,
                        current_mac_exprn_dt,
                        proposed_mac_eff_dt,
                        proposed_mac_exprn_dt,
                        change_date,
                        proposed_mac_cost,
                        mac_change,
                        mac_change_pct,
                        change_reason,
                        data_source
                    FROM gcp_data"""

                get_1_1_data_cte = f"""get_1_1_data AS (
                        SELECT DISTINCT
                        hist.mac_list_id,
                        hist.mac_gpi_cd,
                        hist.mac_gppc_cd,
                        hist.mac_ndc_lblr_id,
                        hist.mac_ndc_prod_cd,
                        hist.mac_ndc_pkg_cd,
                        hist.mac_cost_amt AS mac_cost_amt_as_of_1_1
                    FROM {v_drug_mac_hist} hist
                    JOIN complete_data all_dt
                        ON  hist.mac_list_id    = all_dt.mac_list_id
                        AND hist.mac_gpi_cd     = all_dt.mac_gpi_cd
                        AND hist.mac_gppc_cd    = all_dt.mac_gppc_cd
                        AND hist.mac_ndc_lblr_id = all_dt.mac_ndc_lblr_id
                        AND hist.mac_ndc_prod_cd = all_dt.mac_ndc_prod_cd
                        AND hist.mac_ndc_pkg_cd  = all_dt.mac_ndc_pkg_cd
                    WHERE TRIM(hist.mac_list_id) = 'MAC664C1'
                        AND hist.mac_stus_cd       = 'A'
                        AND hist.mac_eff_dt       <= '2026-01-01'
                        AND (hist.mac_exprn_dt    >= '2026-01-01' OR hist.mac_exprn_dt = '9999-12-31')
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY hist.mac_list_id, hist.mac_gpi_cd, hist.mac_gppc_cd,
                                    hist.mac_ndc_lblr_id, hist.mac_ndc_prod_cd, hist.mac_ndc_pkg_cd
                        ORDER BY hist.mac_eff_dt DESC
                    ) = 1
                    )"""

                final_select = """
                    SELECT
                        customer_id,
                        all_dt.mac_list_id as MACLIST,
                        CONCAT(all_dt.mac_gpi_cd) as GPI,
                        dnorm.gpi_nm as GPI_Name,
                        all_dt.mac_gppc_cd as GPPC,
                        CONCAT(all_dt.mac_ndc_lblr_id,all_dt.mac_ndc_prod_cd,all_dt.mac_ndc_pkg_cd) as NDC,
                        Current_Mac_Cost_Amt,
                        Current_Mac_Eff_Dt,
                        Current_Mac_Exprn_Dt,
                        Mac_Cost_Amt_As_Of_1_1,
                        CASE
                            WHEN mac_change > 0 THEN 'Decrease'
                            WHEN mac_change < 0 THEN 'Increase'
                            ELSE 'No_Change'
                        END as Change_Type,
                        Change_Date,
                        Proposed_Mac_Cost,
                        Proposed_Mac_Eff_Dt,
                        Proposed_Mac_Exprn_Dt,
                        Mac_Change,
                        Mac_Change_Pct,
                        CASE WHEN Change_Reason like 'LP%' OR Change_Reason like 'Scale Factor%' THEN 'Guarantee Management'
                            ELSE Change_Reason
                        END AS Change_Reason,
                        FROM  complete_data all_dt
                        LEFT JOIN get_1_1_data hist
                        ON hist.mac_list_id = all_dt.mac_list_id
                        AND hist.mac_gpi_cd = all_dt.mac_gpi_cd
                        AND hist.mac_ndc_lblr_id = all_dt.mac_ndc_lblr_id
                        AND hist.mac_ndc_prod_cd = all_dt.mac_ndc_prod_cd
                        AND hist.mac_ndc_pkg_cd = all_dt.mac_ndc_pkg_cd
                        LEFT JOIN dnorm
                        ON TRIM(all_dt.mac_gpi_cd) = TRIM(dnorm.gpi_cd)
                        WHERE mac_change != 0
                        ORDER BY change_date asc;"""

                # ---- Build query dynamically based on counts ----
                cte_list = []

                if imp_model_count > 0:
                    cte_list.append(mac_cost_cte)

                if algo_query_count > 0:
                    cte_list.append(gcp_data_cte)

                cte_list.extend(dnorm_ctes)

                # Build complete_data UNION parts
                union_parts = []
                if imp_model_count > 0:
                    union_parts.append(txt_hist_select)
                if algo_query_count > 0:
                    union_parts.append(gcp_hist_select)

                complete_data_body = "\n                    UNION ALL\n".join(union_parts)
                cte_list.append(f"complete_data AS ({complete_data_body}\n                    ORDER BY change_date DESC\n                    )")

                cte_list.append(get_1_1_data_cte)

                report_query = "WITH " + ",\n".join(cte_list) + "\n" + final_select

                print("Executing report query...")
                results = client.query(report_query).result()
                rows = [dict(row) for row in results]
                res_df = pd.DataFrame(rows)
                print(f"Query returned {len(res_df)} rows.")

                # ---- Export to Excel and upload to GCS ----
                tmp_dir = '/tmp/price_overrides'
                if not os.path.exists(tmp_dir):
                    os.makedirs(tmp_dir)

                excel_filename = f"CalPERS_Reporting_{datetime.today().date()}.xlsx"
                local_file_path = os.path.join(tmp_dir, excel_filename)

                res_df.to_excel(local_file_path, index=False, engine='openpyxl')

                wb = load_workbook(local_file_path)
                ws = wb.active

                header_fill = PatternFill(start_color='FF0000', end_color='FF0000', fill_type='solid')
                border = Border(left=Side(style='thin', color='000000'),
                                right=Side(style='thin', color='000000'),
                                top=Side(style='thin', color='000000'),
                                bottom=Side(style='thin', color='000000')
                )

                for cell in ws[1]:
                    cell.fill = header_fill
                    cell.font = Font(bold=True, color='FFFFFF')
                    cell.border = border

                for row in ws.iter_rows(min_row=2, max_row=ws.max_row, max_col=ws.max_column):
                    for cell in row:
                        cell.border = border

                wb.save(local_file_path)

                gcs_file_name = f'reporting/calpers/{excel_filename}'
                bucket = storage_client.get_bucket(bucket_name)
                blob = bucket.blob(gcs_file_name)
                blob.upload_from_filename(local_file_path)

                print(f"File uploaded to GCS: gs://{bucket_name}/{gcs_file_name}")
                logging.info(f"File uploaded to GCS: {gcs_file_name}")

                if os.path.exists(local_file_path):
                    os.remove(local_file_path)
            
        except Exception as e:
            print("Error generating the report")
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
    
    myProcessor=prc_cmk_calpers_reporting(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
