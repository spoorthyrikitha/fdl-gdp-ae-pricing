#!/usr/bin/env python
# coding: utf-8

# In[ ]:



### =============================================
###
### Script Name: ger_type_3_tru_price_insertion
###
### Version: 1.0
###
### Date: Oct 21,2025
###
### Author: Hari Nagisetty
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

lob = 'caremark'
product = 'ger'
process_name = 'imp_model'
sub_process = 'type3'

sub_process_name = "ger_type_3"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)

import pyspark.sql.functions as F  
from pyspark.sql.types import *  

spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())
upe = UnifiedPricingEngine(lob,product,process_name,sub_process,cloning=False)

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

            prc_runs.load_audit_prcs(f"{sub_process_name}_PRICING_INSERT", my_dict)

            print("**************************************************************************")
            print(f"*****Emptying table {pricing_table} to insert new pricing records******** ")
            query = f"TRUNCATE TABLE {pricing_table};"
            print(query)
            query_job = client.query(query).result()

            print("**************************************************************************")
            print(f"*****Inserting active pricing records into {pricing_table}******** ")
            #query=upe.generate_pricing_insert_query().format(**my_dict)
            from datetime import datetime
            today = datetime.now()
            current_timestamp = today.strftime('%Y%m%d%H%M%S%f')
            dynamic_run_id = f"IM-T3-{current_timestamp}"
            current_date = today.strftime('%m-%d-%Y')

            
            # Direct SQL query for pricing insertion
            query = """
INSERT INTO
 `{GMS ENR PRICING TABLE WR}`
(
  customer_id, chnl_ind, base_mac_list_id, brnd_scale_factor, gnrc_scale_factor, mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id,
  mac_ndc_prod_cd, mac_ndc_pkg_cd, drug_id, base_brnd_unt_cost_amt, base_gnrc_unt_cost_amt, base_mac_eff_dt, base_mac_exprn_dt,
  vcml_brnd_unt_cost_amt, vcml_gnrc_unt_cost_amt, vcml_mac_eff_dt, vcml_mac_exprn_dt, floor_amt, cap_amt, floor_eff_dt, floor_exprn_dt,
  brnd_price_ovrd_amt, gnrc_price_ovrd_amt, price_ovrd_eff_dt, price_ovrd_exprn_dt, brnd_calc_amt, gnrc_calc_amt, mac_apeal_cd,
  brnd_unt_cost_amt, gnrc_unt_cost_amt, brnd_price_category, gnrc_price_category, brnd_change_percent, gnrc_change_percent,  
  final_mac_eff_dt, final_mac_exprn_dt, medd_client_indicator, pricing_sent_flag, run_id, lob, product_name, process_gid,    
  process_name, process_ts, created_text_file_name
)
SELECT
  temp.customer_id
  , temp.chnl_ind
  , temp.base_mac_list_id
  , temp.brnd_scale_factor
  , temp.gnrc_scale_factor
  , temp.mac_list_id
  , temp.mac_gpi_cd
  , temp.mac_gppc_cd
  , temp.mac_ndc_lblr_id
  , temp.mac_ndc_prod_cd
  , temp.mac_ndc_pkg_cd
  , temp.drug_id
  , temp.base_brnd_unt_cost_amt
  , temp.base_gnrc_unt_cost_amt
  , temp.base_mac_eff_dt
  , temp.base_mac_exprn_dt
  , temp.vcml_brnd_unt_cost_amt
  , temp.vcml_gnrc_unt_cost_amt
  , temp.vcml_mac_eff_dt
  , temp.vcml_mac_exprn_dt
  , temp.floor_amt
  , temp.cap_amt
  , temp.floor_eff_dt
  , temp.floor_exprn_dt
  , temp.brnd_price_ovrd_amt
  , temp.gnrc_price_ovrd_amt
  , temp.price_ovrd_eff_dt
  , temp.price_ovrd_exprn_dt
  , temp.brnd_calc_amt
  , temp.gnrc_calc_amt
  , temp.mac_apeal_cd
  , temp.brnd_unt_cost_amt
  , temp.gnrc_unt_cost_amt
  , temp.brnd_price_category
  , temp.gnrc_price_category
  , NULL AS brnd_change_percent
  , CASE
      WHEN COALESCE(temp.vcml_gnrc_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
      ELSE ((temp.gnrc_unt_cost_amt - temp.vcml_gnrc_unt_cost_amt) / temp.vcml_gnrc_unt_cost_amt) * 100
    END AS gnrc_change_percent
  , CASE
      WHEN medd.customer_id IS NOT NULL AND temp.vcml_gnrc_unt_cost_amt IS NOT NULL
        AND ((temp.brnd_unt_cost_amt > temp.vcml_brnd_unt_cost_amt) OR (temp.gnrc_unt_cost_amt > temp.vcml_gnrc_unt_cost_amt))
        AND medd.medicare_gov_display_start >= CURRENT_DATE() + 1
        AND medd.medicare_gov_display_start <> '2039-12-31'
        #THEN COALESCE(custom_date.inc_eff_dt, medd.medicare_gov_display_start)
        THEN  medd.medicare_gov_display_start
      WHEN medd.customer_id IS NULL
        AND ((brnd_unt_cost_amt > vcml_brnd_unt_cost_amt) OR (gnrc_unt_cost_amt > vcml_gnrc_unt_cost_amt))
        THEN temp.calc_eff_dt
      ELSE  temp.calc_eff_dt
    END AS final_mac_eff_dt
  , COALESCE(temp.base_mac_exprn_dt, temp.vcml_mac_exprn_dt) AS final_mac_exprn_dt
  , CASE
      WHEN medd.customer_id IS NOT NULL THEN 'Y'
      ELSE 'N'
    END AS medd_client_indicator
  , temp.pricing_sent_flag
  , temp.run_id
  , temp.lob
  , temp.product_name
  , temp.process_gid
  , temp.process_name
  , CURRENT_TIMESTAMP() AS process_ts
  , 'GER_Work_Table_Option_3_New_VCML_Creation_{current_date}.txt' AS created_text_file_name
FROM (
  SELECT *
    , calc.brnd_calc_amt AS brnd_unt_cost_amt
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 0.00000
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN calc.gnrc_price_ovrd_amt
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt
        ELSE calc.gnrc_calc_amt
      END AS gnrc_unt_cost_amt
    , calc.brnd_calc_category AS brnd_price_category
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 'Base'
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN 'Override'
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt_category
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt_category
        ELSE calc.gnrc_calc_category
      END AS gnrc_price_category
  FROM (
    SELECT
      src.customer_id AS customer_id
      , src.chnl_ind AS chnl_ind
      , src.base_mac_list_id_new AS base_mac_list_id
      , NULL AS brnd_scale_factor
      , src.scale_factor_new AS gnrc_scale_factor
      , src.vcml_id AS mac_list_id
      , mac.mac_gpi_cd AS mac_gpi_cd
      , mac.mac_gppc_cd AS mac_gppc_cd
      , mac.mac_ndc_lblr_id AS mac_ndc_lblr_id
      , mac.mac_ndc_prod_cd AS mac_ndc_prod_cd
      , mac.mac_ndc_pkg_cd AS mac_ndc_pkg_cd
      , mac.drug_id AS drug_id
      , NULL AS base_brnd_unt_cost_amt
      , mac.mac_cost_amt AS base_gnrc_unt_cost_amt
      , mac.mac_eff_dt AS base_mac_eff_dt
      , mac.mac_exprn_dt AS base_mac_exprn_dt
      , NULL AS vcml_brnd_unt_cost_amt
      , vcml_price.mac_cost_amt AS vcml_gnrc_unt_cost_amt
      , vcml_price.mac_eff_dt AS vcml_mac_eff_dt
      , vcml_price.mac_exprn_dt AS vcml_mac_exprn_dt
      , pr.floor_amt AS floor_amt
      , 'Floor' AS floor_amt_category
      , pr.cap_amt AS cap_amt
      , 'Cap' AS cap_amt_category
      , pr.rec_effective_date AS floor_eff_dt
      , pr.rec_expiration_date AS floor_exprn_dt
      , NULL AS brnd_price_ovrd_amt
      #, ovd.price_ovrd_amt AS gnrc_price_ovrd_amt
      , ovd.ovrd_cost_amt AS gnrc_price_ovrd_amt
      , ovd.price_ovrd_eff_dt AS price_ovrd_eff_dt
      , ovd.price_ovrd_exprn_dt AS price_ovrd_exprn_dt
      , NULL AS brnd_calc_amt
      #, ROUND(mac.mac_cost_amt * src.scale_factor_new, 4) AS gnrc_calc_amt
      ,CASE WHEN SFS.final_price IS NOT NULL THEN SFS.final_price else ROUND(mac.mac_cost_amt * src.scale_factor_new, 4) END AS gnrc_calc_amt
      , CAST(NULL AS STRING) AS brnd_calc_category
      , 'Base' AS gnrc_calc_category
      , 'Y' AS mac_apeal_cd
      , mac.mac_eff_dt AS calc_eff_dt
      , mac.mac_exprn_dt AS calc_exprn_dt
      , '{dynamic_run_id}' AS run_id
      , 'Caremark' AS lob
      , 'GER' AS product_name
      , prcs.process_gid AS process_gid
      , 'IMP_MODEL - New VCML Creation' AS process_name
      , '3' AS transaction_type_cd
      , 'Y' AS pricing_sent_flag

    FROM
      `{GMS ENR VCML REFERENCE WRK}` src
    LEFT JOIN
      `{GMS ENRV VCML REF RO}` ref
    ON
      ref.vcml_id = src.vcml_id
      AND ref.rec_curr_ind = 'Y'
    INNER JOIN
      `{GMS ENRV CURRENT PRICING RO}` vcml_price
    ON
      vcml_price.mac_list_id = src.vcml_id
      AND vcml_price.mac_exprn_dt > Current_Date
      AND vcml_price.valid_gppc = 'Y'
      AND vcml_price.mac_stus_cd = 'A'
      AND vcml_price.curr_ind = 'Y'
    LEFT JOIN
      `{GMS ENRV CURRENT PRICING RO}` mac
    ON
      mac.mac_list_id = src.base_mac_list_id_new
      AND mac.mac_gpi_cd = vcml_price.mac_gpi_cd
      AND mac.mac_gppc_cd = vcml_price.mac_gppc_cd
      AND mac.drug_id = vcml_price.drug_id
      AND mac.mac_exprn_dt > Current_Date
      AND mac.valid_gppc = 'Y'
      AND mac.mac_stus_cd = 'A'
      AND mac.curr_ind = 'Y'
    LEFT JOIN
      `{GMS ENR PRICING TABLE RO}` pricing_table
    ON
      pricing_table.mac_list_id = src.vcml_id
      AND pricing_table.mac_gpi_cd = vcml_price.mac_gpi_cd
      AND pricing_table.mac_gppc_cd = vcml_price.mac_gppc_cd
      AND pricing_table.drug_id = vcml_price.drug_id

    LEFT JOIN
      `{GMS ENRV OVERRIDE PRICING RO}` ovd
    ON
      ovd.vcml_id = src.vcml_id
      AND ovd.mac_gpi_cd = mac.mac_gpi_cd
      AND ovd.mac_gppc_cd = mac.mac_gppc_cd
      AND ovd.drug_id = mac.drug_id
      -- AND ovd.rec_curr_ind = 'Y'
      AND Current_Date BETWEEN ovd.price_ovrd_eff_dt AND ovd.price_ovrd_exprn_dt
    LEFT JOIN
      `{GMS ENRV FLOOR PRICING RO}` pr
    ON
      pr.vcml_id = src.vcml_id
      AND pr.mac_gpi_cd = mac.mac_gpi_cd
      AND pr.mac_gppc_cd = mac.mac_gppc_cd
      AND pr.drug_id = mac.drug_id
      AND pr.rec_curr_ind = 'Y'
      AND pr.rec_expiration_date = '2039-12-31'
      AND pr.floor_amt <> 0.00000
      AND Current_Date BETWEEN pr.rec_effective_date AND pr.rec_expiration_date
    LEFT JOIN `{GMS SFS PRICING RO}` sfs
    ON
      sfs.vcml_id = src.vcml_id
      AND sfs.mac_gpi_cd = mac.mac_gpi_cd
      AND sfs.mac_gppc_cd = mac.mac_gppc_cd
      AND CONCAT(sfs.mac_ndc_lblr_id, sfs.mac_ndc_prod_cd, sfs.mac_ndc_pkg_cd)= mac.drug_id


    INNER JOIN
  `{GMS ENR PROCESS ID RO}` prcs
ON
  prcs.client_segment = 'Caremark'
  AND prcs.product = 'GER'
  AND prcs.process_name = 'IMP_MODEL'
  AND prcs.process_status = 'active'
  AND DATE(prcs.process_ts) = Current_Date
    WHERE EXTRACT(DATE FROM src.process_date) = CURRENT_DATE
      AND src.rec_curr_ind = 'Y'
      AND src.transaction_type_cd = '3'
      AND src.etl_processed_timestamp IS NULL
      AND src.clone_vcml IS NULL

    ) calc
  ) temp
LEFT JOIN
  `{GMS ENRV MEDD PLAN FINDER DATES}` medd
ON
  temp.customer_id = medd.customer_id
;
            """.format(dynamic_run_id=dynamic_run_id, current_date=current_date, **my_dict)
            print(query)
            query_job = client.query(query)
            print("***************************************************************************")
            while query_job.state != 'DONE':
                query_job.reload()
            if query_job.num_dml_affected_rows == 0:
                print(f"No Active pricing records inserted into table {pricing_table}.So halting the process")
                return_from_main = f"No Active pricing records inserted into table {pricing_table}.So halting the process"
                prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_INSERT", my_dict, f"No Active pricing records inserted into table {pricing_table}.So halting the process")
            else: 
                print("**********************************************************************")
                print(f"Inserting deactivated pricing records into {pricing_table}")
                query = upe.generate_pricing_deactivate_query().format(**my_dict)
                print(query)
                query_job = client.query(query).result()
                print(query_job)
                print("***************************************************************************")
                print("Load completed successfully")

                prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_INSERT", my_dict)
        except Exception as e:
            prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_INSERT", my_dict, e)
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



