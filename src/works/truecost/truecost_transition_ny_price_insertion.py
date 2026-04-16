#!/usr/bin/env python
# coding: utf-8

# In[ ]:


### =============================================
###
### Script Name: truecost_transition_ny_price_insertion
###
### Version: 1.1
###
### Date: November 19,2025
###
### Author: Sayantan Bhaumik
###
### ==============================================

import os
import sys
import pyspark
from pyspark import SparkContext
sc = SparkContext.getOrCreate()
from gms_prc_process_runs import GMSProcessRuns
from gms_unified_pricing_engine import UnifiedPricingEngine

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
    
import flask 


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


# In[ ]:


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


import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())

import pyspark.sql.functions as F  
from pyspark.sql.types import *  

spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())
# upe = UnifiedPricingEngine(lob,product,process_name,sub_process,cloning=False)

class price_insertion(FDPAnalyzer):   
    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("frw_000_job_template_v5 processData ....")
        print("Target DB info:{} ".format(self.sysConf.targetDB))
        print("Project Sql info:{} ".format(self.projConf.sql))
        print("Project Sql info:{} ".format(self.projConf.projString))
        print("classname info:{} ".format(self.__class__.__name__))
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
            print(self.my_dict)
            client = bigquery.Client()
            my_dict = self.my_dict
            pricing_table = self.my_dict["GMS ENR PRICING TABLE WR"]

            # prc_runs.load_audit_prcs(f"{sub_process_name}_PRICING_INSERT", my_dict)

            print("**************************************************************************")
            query = f"""
begin

DECLARE scan_st_dt DATE;
DECLARE scan_end_dt DATE;
DECLARE flag STRING DEFAULT 'no_error';

SET scan_st_dt = DATE_TRUNC(DATE_ADD(CURRENT_DATE("America/Chicago"), INTERVAL 1 QUARTER), QUARTER);
SET scan_end_dt = DATE_SUB(DATE_TRUNC(DATE_ADD(CURRENT_DATE("America/Chicago"), INTERVAL 2 QUARTER), QUARTER), INTERVAL 1 DAY);

-- Calculating PCD prices for the transitioning year

TRUNCATE TABLE `{my_dict["GDP ENT ENR PRC CMK TRU NEW YR PCD WR"]}`;

INSERT INTO `{my_dict["GDP ENT ENR PRC CMK TRU NEW YR PCD WR"]}`
WITH gpi_list AS (
    SELECT 
        FAF_ID,
        GPI,
        BRAND_GENERIC,
        GUARANTEED_TRUECOST_NET_PRICE_YEAR_1,
        GUARANTEED_TRUECOST_NET_PRICE_YEAR_2,
        GUARANTEED_TRUECOST_NET_PRICE_YEAR_3,
        BENCHMARK_PRICE,
        GROSS_PRICE_YEAR_1,
        GROSS_PRICE_YEAR_2,
        GROSS_PRICE_YEAR_3,
        1 AS medispan_mapped_gpi
    FROM `{my_dict["GDP ENT ENR PRC CMK TRU MEDISPAN PCD WR"]}`

    UNION ALL

    SELECT 
        FAF_ID,
        GPI,
        BRAND_GENERIC,
        GUARANTEED_TRUECOST_NET_PRICE_YEAR_1,
        GUARANTEED_TRUECOST_NET_PRICE_YEAR_2,
        GUARANTEED_TRUECOST_NET_PRICE_YEAR_3,
        BENCHMARK_PRICE,
        GROSS_PRICE_YEAR_1,
        GROSS_PRICE_YEAR_2,
        GROSS_PRICE_YEAR_3,
        0 AS medispan_mapped_gpi
    FROM `{my_dict["GDP ENT ENR GMS TRU GPI PCD WR"]}`
)
SELECT
    customer_id,
    client_name,
    faf_id,
    client_type,
    reinvested_rebates,
    gpi,
    PRICING_YEAR,
    PRICING_START_DT,
    PRICING_END_DT,
    pcd_amt_brnd,
    adjusted_pcd_amt_brnd,
    CASE WHEN pcd_amt_brnd IS NOT NULL THEN pcd_category END AS pcd_brnd_category,
    pcd_amt_gnrc,
    CASE WHEN pcd_amt_gnrc IS NOT NULL THEN pcd_category END AS pcd_gnrc_category
FROM (
    SELECT DISTINCT
        cust.customer_id,
        cust.client_name,
        cust.faf_id,
        cust.client_type,
        cust.reinvested_rebates,
        cust.CONTRACT_START,
        cust.CONTRACT_END,
        PRICING_YEAR,
        PRICING_START_DT,
        PRICING_END_DT,
        gpi_list.gpi,
        CASE 
            WHEN UPPER(gpi_list.brand_generic) = 'B' THEN 'brnd'
            WHEN UPPER(gpi_list.brand_generic) = 'G' THEN 'gnrc'
            ELSE 'UNKNOWN'
        END AS brand_generic,
        CASE 
            WHEN cust.reinvested_rebates = 'Y' THEN 
                CASE 
                    WHEN PRICING_YEAR = '1' THEN gpi_list.guaranteed_truecost_net_price_year_1
                    WHEN PRICING_YEAR = '2' THEN gpi_list.guaranteed_truecost_net_price_year_2
                    WHEN PRICING_YEAR = '3' THEN gpi_list.guaranteed_truecost_net_price_year_3
                END
            ELSE 
                CASE
                    WHEN PRICING_YEAR = '1' THEN gpi_list.gross_price_year_1
                    WHEN PRICING_YEAR = '2' THEN gpi_list.gross_price_year_2
                    WHEN PRICING_YEAR = '3' THEN gpi_list.gross_price_year_3
                END
        END AS pcd_amt,
        CASE 
            WHEN cust.reinvested_rebates = 'Y' THEN 
                CASE 
                    WHEN PRICING_YEAR = '1' THEN adjusted_gpi_list.guaranteed_truecost_net_price_year_1
                    WHEN PRICING_YEAR = '2' THEN adjusted_gpi_list.guaranteed_truecost_net_price_year_2
                    WHEN PRICING_YEAR = '3' THEN adjusted_gpi_list.guaranteed_truecost_net_price_year_3
                END
            ELSE NULL
        END AS adjusted_pcd_amt,
        CASE WHEN cust.reinvested_rebates = 'Y' THEN 'Net' ELSE 'Gross' END AS pcd_category
    FROM `{my_dict["ENT ENRV TRU CLNT INF RO"]}` cust
    JOIN gpi_list
        ON gpi_list.faf_id = cust.faf_id
    LEFT JOIN `{my_dict["GDP ENT ENR ADJ BRND PCD RO"]}` adjusted_gpi_list
        ON adjusted_gpi_list.faf_id = cust.faf_id
        AND adjusted_gpi_list.GPI14 = gpi_list.GPI
        AND gpi_list.brand_generic = 'B'
    WHERE cust.faf_status = 'Implemented'
        AND PRICING_START_DT BETWEEN scan_st_dt AND scan_end_dt
        AND CAST(PRICING_YEAR AS INT64) > 1
        AND cust.CONTRACT_START < scan_end_dt
        AND cust.CONTRACT_END > scan_st_dt
) PIVOT (
    SUM(pcd_amt) AS pcd_amt,
    SUM(adjusted_pcd_amt) AS adjusted_pcd_amt
    FOR brand_generic IN ('brnd', 'gnrc')
);

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_pcd_prices_found';
SELECT 1/0;
END IF;

-- Isolating clients who will transition in the whole of next month with respect to reference date

TRUNCATE TABLE `{my_dict["GDP ENT ENR PRC CMK TRU CLNT TRANS DTLS WR"]}`;

INSERT INTO `{my_dict["GDP ENT ENR PRC CMK TRU CLNT TRANS DTLS WR"]}`
SELECT DISTINCT
    cust.customer_id,
    cust.client_name,
    cust.faf_id,
    cust.client_type,
    cust.reinvested_rebates,
    cust.CONTRACT_START,
    cust.CONTRACT_END,
    PRICING_YEAR,
    PRICING_START_DT,
    PRICING_END_DT
FROM `{my_dict["ENT ENRV TRU CLNT INF RO"]}` cust
WHERE cust.faf_status = 'Implemented'
    AND PRICING_START_DT BETWEEN scan_st_dt AND scan_end_dt
    AND CONTRACT_START <= scan_end_dt
    AND CONTRACT_END >= scan_st_dt
    AND CAST(PRICING_YEAR AS INT64) > 1;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_clients_transitioning';
SELECT 1/0;
END IF;

-- Create new pricing

TRUNCATE TABLE `{my_dict["GMS ENR PRICING TABLE WR"]}`;

INSERT INTO `{my_dict["GMS ENR PRICING TABLE WR"]}`
SELECT
    temp.customer_id,
    temp.chnl_ind,
    temp.base_mac_list_id,
    temp.brnd_scale_factor,
    temp.gnrc_scale_factor,
    temp.mac_list_id,
    temp.mac_gpi_cd,
    temp.mac_gppc_cd,
    temp.mac_ndc_lblr_id,
    temp.mac_ndc_prod_cd,
    temp.mac_ndc_pkg_cd,
    temp.drug_id,
    temp.base_brnd_unt_cost_amt,
    temp.base_gnrc_unt_cost_amt,
    temp.base_mac_eff_dt,
    temp.base_mac_exprn_dt,
    temp.vcml_brnd_unt_cost_amt,
    temp.vcml_gnrc_unt_cost_amt,
    temp.vcml_mac_eff_dt,
    temp.vcml_mac_exprn_dt,
    temp.floor_amt,
    temp.cap_amt,
    temp.floor_eff_dt,
    temp.floor_exprn_dt,
    temp.brnd_price_ovrd_amt,
    temp.gnrc_price_ovrd_amt,
    temp.price_ovrd_eff_dt,
    temp.price_ovrd_exprn_dt,
    temp.brnd_calc_amt,
    temp.gnrc_calc_amt,
    temp.mac_apeal_cd,
    temp.brnd_unt_cost_amt,
    temp.gnrc_unt_cost_amt,
    temp.brnd_price_category,
    temp.gnrc_price_category,
    CASE
        WHEN COALESCE(temp.vcml_brnd_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
        ELSE ((temp.brnd_unt_cost_amt - temp.vcml_brnd_unt_cost_amt) / temp.vcml_brnd_unt_cost_amt) * 100
    END AS brnd_change_percent,
    CASE
        WHEN COALESCE(temp.vcml_gnrc_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
        ELSE ((temp.gnrc_unt_cost_amt - temp.vcml_gnrc_unt_cost_amt) / temp.vcml_gnrc_unt_cost_amt) * 100
    END AS gnrc_change_percent,
    temp.calc_eff_dt AS final_mac_eff_dt,
    temp.calc_exprn_dt AS final_mac_exprn_dt,
    CASE WHEN medd.customer_id IS NOT NULL THEN 'Y' ELSE 'N' END AS medd_client_indicator,
    'Y' AS pricing_sent_flag,
    temp.run_id,
    temp.lob,
    temp.product_name,
    temp.process_gid,
    temp.process_name,
    CURRENT_TIMESTAMP() AS process_ts,
    'TRUECOST_Transitioning_Clients_To_New_Year' || CAST(CURRENT_DATE("America/Chicago") AS STRING) AS created_text_file_name
FROM (
    SELECT *,
        calc.brnd_calc_amt AS brnd_unt_cost_amt,
        CASE
            WHEN calc.gnrc_calc_amt = 0.00000 THEN 0.00000
            WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN calc.gnrc_price_ovrd_amt
            WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt
            WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt
            ELSE calc.gnrc_calc_amt
        END AS gnrc_unt_cost_amt,
        calc.brnd_calc_category AS brnd_price_category,
        CASE
            WHEN calc.gnrc_calc_amt = 0.00000 THEN 'Base'
            WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN 'Override'
            WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt_category
            WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt_category
            ELSE calc.gnrc_calc_category
        END AS gnrc_price_category
    FROM (
        SELECT
            tc.customer_id,
            tc.client_name,
            vr.chnl_ind,
            vr.base_mac_list_id,
            vr.scale_factor AS brnd_scale_factor,
            vr.scale_factor AS gnrc_scale_factor,
            tru.mac_list_id,
            tru.mac_gpi_cd,
            tru.mac_gppc_cd,
            tru.mac_ndc_lblr_id,
            tru.mac_ndc_prod_cd,
            tru.mac_ndc_pkg_cd,
            tru.drug_id,
            mac.ucl_brnd_unt_cost_amt AS base_brnd_unt_cost_amt,
            mac.ucl_gnrc_unt_cost_amt AS base_gnrc_unt_cost_amt,
            mac.mac_eff_dt AS base_mac_eff_dt,
            mac.mac_exprn_dt AS base_mac_exprn_dt,
            tru.ucl_brnd_unt_cost_amt AS vcml_brnd_unt_cost_amt,
            tru.ucl_gnrc_unt_cost_amt AS vcml_gnrc_unt_cost_amt,
            tru.mac_eff_dt AS vcml_mac_eff_dt,
            tru.mac_exprn_dt AS vcml_mac_exprn_dt,
            pr.floor_amt,
            'Floor' AS floor_amt_category,
            pr.cap_amt,
            'Cap' AS cap_amt_category,
            pr.rec_effective_date AS floor_eff_dt,
            pr.rec_expiration_date AS floor_exprn_dt,
            ovd.brnd_price_ovrd_amt,
            ovd.gnrc_price_ovrd_amt,
            ovd.price_ovrd_eff_dt,
            ovd.price_ovrd_exprn_dt,
            CASE
                WHEN tru.mac_list_id LIKE 'MAC%' THEN NULL
                WHEN tru.mac_ndc_pkg_cd <> '**' AND tru.ucl_brnd_unt_cost_amt = 0.00000 THEN 0.00000
                ELSE COALESCE(pcd.pcd_amt_brnd, dp.brnd_nwa_price, mac.ucl_brnd_unt_cost_amt * vr.scale_factor)
            END AS brnd_calc_amt,
            CASE
                WHEN tru.mac_ndc_pkg_cd <> '**' AND tru.ucl_gnrc_unt_cost_amt = 0.00000 THEN 0.00000
                ELSE COALESCE(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.ucl_gnrc_unt_cost_amt * vr.scale_factor)
            END AS gnrc_calc_amt,
            CASE
                WHEN tru.mac_list_id LIKE 'MAC%' THEN NULL
                WHEN tru.mac_ndc_pkg_cd <> '**' AND tru.ucl_brnd_unt_cost_amt = 0.00000 THEN 'Base'
                ELSE COALESCE(pcd.pcd_brnd_category, dp.brnd_nwa_price_type, 'Base')
            END AS brnd_calc_category,
            CASE
                WHEN tru.mac_ndc_pkg_cd <> '**' AND tru.ucl_gnrc_unt_cost_amt = 0.00000 THEN 'Base'
                ELSE COALESCE(pcd.pcd_gnrc_category, dp.gnrc_nwa_price_type, 'Base')
            END AS gnrc_calc_category,
            CASE 
                WHEN tru.mac_list_id LIKE 'MAC%' then NULL 
                ELSE mac.ucl_mac_apeal_cd 
            END AS mac_apeal_cd,
            tc.pricing_start_dt AS calc_eff_dt,
            tru.mac_exprn_dt AS calc_exprn_dt,
            '' AS run_id,
            'Caremark' AS lob,
            'TRUECOST' AS product_name,
            '' AS process_gid,
            'TrueCost Transitional clients to new year' AS process_name,
            NULL AS transaction_type_cd,
            'Y' AS pricing_sent_flag
        FROM `{my_dict["GDP ENT ENR PRC CMK TRU CLNT TRANS DTLS WR"]}` tc
        INNER JOIN `{my_dict["GMS ENRV VCML REF RO"]}` vr
            ON tc.customer_id = vr.customer_id AND vr.rec_curr_ind = 'Y'
        LEFT JOIN `{my_dict["GDP ENT ENRV V CMK TRU DRG CUR PRC RO"]}` tru
            ON vr.vcml_id = tru.mac_list_id
            AND tru.mac_exprn_dt > scan_st_dt
            AND tru.valid_gppc = 'Y'
            AND tru.ucl_stus_cd = 'A'
            AND tru.curr_ind = 'Y'
        LEFT JOIN `{my_dict["GDP ENT ENRV V CMK TRU DRG CUR PRC RO"]}` mac
            ON mac.mac_list_id = vr.base_mac_list_id
            AND mac.mac_gpi_cd = tru.mac_gpi_cd
            AND mac.drug_id = tru.drug_id
            AND mac.mac_exprn_dt > scan_st_dt
            AND mac.valid_gppc = 'Y'
            AND mac.ucl_stus_cd = 'A'
            AND mac.curr_ind = 'Y'
        LEFT JOIN `{my_dict["GDP ENT ENR PRC CMK TRU NEW YR PCD WR"]}` pcd
            ON pcd.customer_id = tc.customer_id AND pcd.gpi = tru.mac_gpi_cd
        LEFT JOIN `{my_dict["GMS ENRV DRUG NWA PRICING RO"]}` dp
            ON dp.gpi_cd = tru.mac_gpi_cd AND dp.drug_id = tru.drug_id
        LEFT JOIN `{my_dict["GMS ENRV OVERRIDE PRICING RO"]}` ovd
            ON ovd.vcml_id = tru.mac_list_id
            AND ovd.mac_gpi_cd = tru.mac_gpi_cd
            AND ovd.mac_gppc_cd = tru.mac_gppc_cd
            AND ovd.drug_id = tru.drug_id
            AND CURRENT_DATE("America/Chicago") BETWEEN ovd.price_ovrd_eff_dt AND ovd.price_ovrd_exprn_dt
        LEFT JOIN `{my_dict["GMS ENRV FLOOR PRICING RO"]}` pr
            ON pr.vcml_id = tru.mac_list_id
            AND pr.mac_gpi_cd = tru.mac_gpi_cd
            AND pr.mac_gppc_cd = tru.mac_gppc_cd
            AND pr.drug_id = tru.drug_id
            AND pr.rec_curr_ind = 'Y'
            AND pr.rec_expiration_date = '2039-12-31'
            AND pr.floor_amt <> 0.00000
            AND CURRENT_DATE("America/Chicago") BETWEEN pr.rec_effective_date AND pr.rec_expiration_date
    ) calc
) temp
LEFT JOIN `{my_dict["GMS ENRV MEDD PLAN FINDER DATES"]}` medd
    ON temp.customer_id = medd.customer_id;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'pricing_table_not_populated';
SELECT 1/0;
END IF;

EXCEPTION WHEN ERROR THEN

IF flag = 'no_pcd_prices_found'
THEN
RAISE USING MESSAGE = "No PCD prices were found for date "|| cast(scan_st_dt as string) ;

ELSEIF flag = 'no_clients_transitioning'
THEN
RAISE USING MESSAGE = "No TrueCost Clients were found who are transitioning into new year";

ELSEIF flag = 'pricing_table_not_populated'
THEN
RAISE USING MESSAGE = "No pricing records were inserted for transitioning clients";
END IF;


END;

"""
            print(query)
            query_job = client.query(query).result()

            # prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_INSERT", my_dict)
        except Exception as e:
            # prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_INSERT", my_dict, e)
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=price_insertion(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()



