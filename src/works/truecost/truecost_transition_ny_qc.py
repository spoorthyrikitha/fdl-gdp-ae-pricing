### =============================================
###
### Script Name: truecost_transition_ny_qc
###
### Description: This python file has the python file for QC on prices for TrueCost Clients transitioning to new year.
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
   # print("**** Use local dependency - ../../cvsPySpark ****")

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
        print(HiveDDL)
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print ("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").partitionBy(partition).format("HIVE").saveAsTable(myWriteTB)



def DataFrameToHiveTB(myWriteDB,myWriteTB,needToDrop,tempViewDB, tempDumpDB):
    if (needToDrop == "Yes"):
        HiveDDL=pyOps.DataFrameToHiveDDL(myWriteDB,"NoPartition",tempViewDB,tempDumpDB,myWriteTB )
        print(HiveDDL)
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print ("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").format("HIVE").saveAsTable(myWriteTB)


import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())

class pricing_qc(FDPAnalyzer):   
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

            # prc_runs.load_audit_prcs(f"{sub_process_name}_QC", my_dict)

            print("**************************************************************************")
            print("**************************************************************************")
            query = f"""
TRUNCATE TABLE `{my_dict["GMS ENR PRC TRU QC WR"]}`;
INSERT INTO `{my_dict["GMS ENR PRC TRU QC WR"]}` (
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  drug_id,
  brnd_macprc,
  gnrc_macprc,
  eff_date,
  exprn_dt,
  run_id,
  product_name,
  process_gid,
  process_name,
  process_ts,
  rejection_reason
)
SELECT
  prct.customer_id,
  prct.mac_list_id,
  prct.mac_gpi_cd,
  prct.mac_gppc_cd,
  prct.drug_id,
  prct.brnd_unt_cost_amt AS brnd_macprc,
  prct.gnrc_unt_cost_amt AS gnrc_macprc,
  prct.final_mac_eff_dt AS eff_date,
  prct.final_mac_exprn_dt AS exprn_dt,
  prct.run_id,
  prct.product_name,
  prct.process_gid,
  prct.process_name,
  prct.process_ts,
  ARRAY_TO_STRING([

    -- Length issues
    CASE WHEN CHAR_LENGTH(TRIM(prcv.gpi)) = 14 THEN NULL ELSE 'GPI length is not 14 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.gppc)) = 8 THEN NULL ELSE 'GPPC length is not 8 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.ndc_label)) = 5 THEN NULL ELSE 'NDC label code length is not 5 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.ndcprod)) = 4 THEN NULL ELSE 'NDC product code length is not 4 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.ndcpkg)) = 2 THEN NULL ELSE 'NDC package code length is not 2 characters' END,
    CASE WHEN CHAR_LENGTH(prcv.gnrc_macprc) = 13 THEN NULL ELSE 'Generic Drug price length is not 13 characters' END,
    CASE WHEN maclist like 'TRU%' and CHAR_LENGTH(prcv.brnd_macprc) <> 13 then 'Brand Drug price length is not 13 characters' ELSE NULL END,
    CASE WHEN CHAR_LENGTH(prcv.fromdt) = 7 THEN NULL ELSE 'From date is not 7 characters' END,
    CASE WHEN CHAR_LENGTH(prcv.thrudt) = 7 THEN NULL ELSE 'Expiration date is not 7 characters' END,

    -- Value issues
    CASE WHEN (prcv.maclist LIKE 'TRU%' OR prcv.maclist LIKE 'UCL%') AND prcv.mac_apeal <> base.ucl_mac_apeal_cd THEN 'MAC Apeal Code mismatch' ELSE NULL END,
    CASE WHEN prct.final_mac_eff_dt > prct.vcml_mac_eff_dt AND prct.vcml_mac_eff_dt > CURRENT_DATE("America/Chicago") THEN 'Potential date gap issue' END
  ], '; ') AS rejection_reason
FROM 
  `{my_dict["GMS ENRV PRC TRU VW RO"]}` prcv
LEFT JOIN
  `{my_dict["GMS ENR PRICING TABLE WR"]}` prct
  ON TRIM(prcv.maclist) = prct.mac_list_id
  AND prcv.gpi = prct.mac_gpi_cd
  AND prcv.gppc = prct.mac_gppc_cd
  AND prcv.ndc_label = prct.mac_ndc_lblr_id
  AND prcv.ndcpkg = prct.mac_ndc_pkg_cd
  AND prcv.ndcprod = prct.mac_ndc_prod_cd
  AND PARSE_DATE('%y%m%d', SUBSTR(prcv.fromdt,2)) = prct.final_mac_eff_dt
  AND PARSE_DATE('%y%m%d', SUBSTR(prcv.thrudt,2)) = prct.final_mac_exprn_dt
LEFT JOIN 
  `{my_dict["GMS ENRV CURRENT PRICING RO"]}` base
  ON prct.base_mac_list_id = base.mac_list_id
  AND prcv.gpi = base.mac_gpi_cd
  AND prcv.gppc = base.mac_gppc_cd
  AND prcv.ndc_label = base.mac_ndc_lblr_id
  AND prcv.ndcprod = base.mac_ndc_prod_cd
  AND prcv.ndcpkg = base.mac_ndc_pkg_cd
  AND base.mac_exprn_dt > CURRENT_DATE
  AND base.valid_gppc = 'Y'
  
ORDER BY 
  rejection_reason DESC;


-- QC for MAC VCMLs

TRUNCATE TABLE `{my_dict["GMS ENR PRC TRU MAC QC WR"]}`;
INSERT INTO `{my_dict["GMS ENR PRC TRU MAC QC WR"]}` (
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  drug_id,
  brnd_macprc,
  gnrc_macprc,
  eff_date,
  exprn_dt,
  run_id,
  product_name,
  process_gid,
  process_name,
  process_ts,
  rejection_reason
)
SELECT
  prct.customer_id,
  prct.mac_list_id,
  prct.mac_gpi_cd,
  prct.mac_gppc_cd,
  prct.drug_id,
  prct.brnd_unt_cost_amt AS brnd_macprc,
  prct.gnrc_unt_cost_amt AS gnrc_macprc,
  prct.final_mac_eff_dt AS eff_date,
  prct.final_mac_exprn_dt AS exprn_dt,
  prct.run_id,
  prct.product_name,
  prct.process_gid,
  prct.process_name,
  prct.process_ts,
  ARRAY_TO_STRING([

    -- Length issues
    CASE WHEN CHAR_LENGTH(TRIM(prcv.gpi)) = 14 THEN NULL ELSE 'GPI length is not 14 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.gppc)) = 8 THEN NULL ELSE 'GPPC length is not 8 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.ndc_label)) = 5 THEN NULL ELSE 'NDC label code length is not 5 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.ndcprod)) = 4 THEN NULL ELSE 'NDC product code length is not 4 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.ndcpkg)) = 2 THEN NULL ELSE 'NDC package code length is not 2 characters' END,
    CASE WHEN CHAR_LENGTH(prcv.gnrc_macprc) = 13 THEN NULL ELSE 'Generic Drug price length is not 13 characters' END,
    CASE WHEN maclist like 'TRU%' and CHAR_LENGTH(prcv.brnd_macprc) <> 13 then 'Brand Drug price length is not 13 characters' ELSE NULL END,
    CASE WHEN CHAR_LENGTH(prcv.fromdt) = 7 THEN NULL ELSE 'From date is not 7 characters' END,
    CASE WHEN CHAR_LENGTH(prcv.thrudt) = 7 THEN NULL ELSE 'Expiration date is not 7 characters' END,

    -- Value issues
    CASE WHEN (prcv.maclist LIKE 'TRU%' OR prcv.maclist LIKE 'UCL%') AND prcv.mac_apeal <> base.ucl_mac_apeal_cd THEN 'MAC Apeal Code mismatch' ELSE NULL END,
    CASE WHEN prct.final_mac_eff_dt > prct.vcml_mac_eff_dt AND prct.vcml_mac_eff_dt > CURRENT_DATE("America/Chicago") THEN 'Potential date gap issue' END
  ], '; ') AS rejection_reason
FROM 
  `{my_dict["GMS ENRV PRC TRU MAC VW RO"]}` prcv
LEFT JOIN
  `{my_dict["GMS ENR PRICING TABLE WR"]}` prct
  ON TRIM(prcv.maclist) = prct.mac_list_id
  AND prcv.gpi = prct.mac_gpi_cd
  AND prcv.gppc = prct.mac_gppc_cd
  AND prcv.ndc_label = prct.mac_ndc_lblr_id
  AND prcv.ndcpkg = prct.mac_ndc_pkg_cd
  AND prcv.ndcprod = prct.mac_ndc_prod_cd
  AND PARSE_DATE('%y%m%d', SUBSTR(prcv.fromdt,2)) = prct.final_mac_eff_dt
  AND PARSE_DATE('%y%m%d', SUBSTR(prcv.thrudt,2)) = prct.final_mac_exprn_dt
LEFT JOIN 
  `{my_dict["GMS ENRV CURRENT PRICING RO"]}` base
  ON prct.base_mac_list_id = base.mac_list_id
  AND prcv.gpi = base.mac_gpi_cd
  AND prcv.gppc = base.mac_gppc_cd
  AND prcv.ndc_label = base.mac_ndc_lblr_id
  AND prcv.ndcprod = base.mac_ndc_prod_cd
  AND prcv.ndcpkg = base.mac_ndc_pkg_cd
  AND base.mac_exprn_dt > CURRENT_DATE
  AND base.valid_gppc = 'Y'
  
ORDER BY 
  rejection_reason DESC;

-- Deleting rejected records from table:   FROM `{my_dict["GMS ENR PRICING TABLE WR"]}` qc

DELETE FROM `{my_dict["GMS ENR PRICING TABLE WR"]}` prc
WHERE NOT EXISTS (
  SELECT *
  FROM  `{my_dict["GMS ENR PRC TRU QC WR"]}` qc
  WHERE qc.mac_list_id = prc.mac_list_id
    AND qc.mac_gpi_cd = prc.mac_gpi_cd
    AND qc.mac_gppc_cd = prc.mac_gppc_cd
    AND qc.drug_id = prc.drug_id
    AND qc.rejection_reason = ''
    
  UNION ALL

  SELECT *
  FROM  `{my_dict["GMS ENR PRC TRU MAC QC WR"]}` qc
  WHERE qc.mac_list_id = prc.mac_list_id
    AND qc.mac_gpi_cd = prc.mac_gpi_cd
    AND qc.mac_gppc_cd = prc.mac_gppc_cd
    AND qc.drug_id = prc.drug_id
    AND qc.rejection_reason = ''
)
;

-- Updating history table with rejected records
INSERT INTO `{my_dict["GMS ENR PRC REJECT HIST"]}` (
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  drug_id,
  brnd_macprc,
  gnrc_macprc,
  eff_date,
  exprn_dt,
  run_id,
  product_name,
  process_gid,
  process_name,
  process_ts,
  rejection_reason
)
SELECT
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  drug_id,
  brnd_macprc,
  gnrc_macprc,
  eff_date,
  exprn_dt,
  run_id,
  product_name,
  process_gid,
  process_name,
  process_ts,
  rejection_reason
FROM `{my_dict["GMS ENR PRC TRU QC WR"]}`
WHERE rejection_reason <> '';
"""
            print(query)
            query_job = client.query(query).result()
            print("***************************************************************************")
            print("*Checking if there are valid pricing records in the pricing table after qc*")
            print("***************************************************************************")
            pricing_table =self.my_dict["GMS ENR PRICING TABLE WR"]
            query = f"""select count(*) as rc from {pricing_table};
            """
            print(query)
            query_job = client.query(query).result()

            for row in query_job:
                if row['rc'] == 0:
                    print(f"""No records in {pricing_table} after qc.So halting the process""")
                    return_from_main = f"""No records in {pricing_table} after qc. So halting the process"""
                    # prc_runs.update_audit_prcs(f"{sub_process_name}_QC", my_dict, f"""No records in {pricing_table} after qc. So halting the process""")
            if return_from_main == 'success':
                print("Load completed successfully")
                # prc_runs.update_audit_prcs(f"{sub_process_name}_QC", my_dict)
        except Exception as e:
            # prc_runs.update_audit_prcs(f"{sub_process_name}_QC", my_dict, e)  
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


print('gs://fdm-data-pss-dev/gms_de/'.split(':')[1].split('/')[2]+"/")

def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    #fdp_env.fdp_conf(tenantName=tenantName)
    myProcessor=pricing_qc(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
