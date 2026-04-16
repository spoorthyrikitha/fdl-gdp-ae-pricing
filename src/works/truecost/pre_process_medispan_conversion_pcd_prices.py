### =============================================
###
### Script Name: pre_process_medispan_conversion_pcd_prices.py
###
### Description: This job updates medispan mapping for PCD prices needed for TrueCost
###
### Version: 1.0
###
### Date: 11-Nov-2025
###
### Author: Sayantan Bhaumik
###
### ==============================================

import os
import sys
from pyspark import SparkContext
sc = SparkContext.getOrCreate()

import pyspark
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
    os.chdir("/home/sayantan_bhaumik/workStation/PyFrameWork/de-gms-pricing/src/works/truecost")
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
from gms_common_utility import GMSUtility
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
else:
    sys.path.insert(0, '../../works')
    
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
    
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())

class preprocess(FDPAnalyzer):   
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
            
            print("**********************************************************************")
            query = f"""
TRUNCATE TABLE {self.my_dict['ENT ENR PRC CMK MED CON']};

INSERT INTO {self.my_dict['ENT ENR PRC CMK MED CON']}
WITH all_GPI_and_NDCs AS (
    SELECT 
        DH.gpi_cd AS OLD_GPI,
        DH.prod_gid,
        DH.drug_id,
        MIN(DH.rec_eff_dt) AS OLD_EFF_DT,
        MAX(DH.rec_exprn_dt) AS OLD_EXPRN_DT
    FROM {self.my_dict['ENT CNFV V DRG HST']} DH
    WHERE TRIM(DH.SRC_CD) = 'D'
      AND DH.rec_exprn_dt >= '2024-01-01'
      AND DH.rec_exprn_dt <> '2999-12-31'
    GROUP BY DH.gpi_cd, DH.prod_gid, DH.drug_id
)

SELECT
    OLD.OLD_GPI,
    DH.gpi_cd AS NEW_GPI,
    OLD.OLD_EFF_DT,
    OLD.OLD_EXPRN_DT,
    MIN(DH.rec_eff_dt) AS NEW_EFF_DT,
    MAX(DH.rec_exprn_dt) AS NEW_EXPRN_DT
FROM all_GPI_and_NDCs OLD
JOIN {self.my_dict['ENT CNFV V DRG HST']} DH
  ON OLD.prod_gid = DH.prod_gid
  AND OLD.drug_id = DH.drug_id
  AND OLD.OLD_EXPRN_DT < DH.rec_eff_dt
  AND OLD.OLD_GPI <> DH.gpi_cd
GROUP BY 
    OLD.OLD_GPI,
    DH.gpi_cd,
    OLD.OLD_EFF_DT,
    OLD.OLD_EXPRN_DT
HAVING DATE_DIFF(NEW_EFF_DT, OLD_EXPRN_DT, DAY) = 1;

TRUNCATE TABLE {self.my_dict['ENT CNFV MED CON CLNT PCD INF']};

INSERT INTO {self.my_dict['ENT CNFV MED CON CLNT PCD INF']}
WITH faf_med_con AS (
    SELECT DISTINCT 
        clnt.faf_id,
        med_conv.New_GPI,
        med_conv.Old_GPI,
        med_conv.new_eff_dt AS medispan_conv_dt,
        DATE_SUB(clnt.contract_start, INTERVAL 1 YEAR) AS one_yr_prior_cntrct_st_dt
    FROM {self.my_dict['ENT ENR GMS TRU CLNT INF']} clnt,
         {self.my_dict['ENT ENR PRC CMK MED CON']} med_conv
    WHERE med_conv.NEW_EFF_DT >= DATE_SUB(clnt.contract_start, INTERVAL 1 YEAR)
)

SELECT DISTINCT
    faf_med_con.FAF_ID,
    faf_med_con.New_GPI,
    faf_med_con.Old_GPI,
    faf_med_con.medispan_conv_dt,
    faf_med_con.one_yr_prior_cntrct_st_dt,
    IF(old_pcd.GPI IS NULL, 0, 1) AS old_gpi_pcd_flag,
    old_pcd.BRAND_GENERIC,
    old_pcd.GUARANTEED_TRUECOST_NET_PRICE_YEAR_1,
    old_pcd.GUARANTEED_TRUECOST_NET_PRICE_YEAR_2,
    old_pcd.GUARANTEED_TRUECOST_NET_PRICE_YEAR_3,
    old_pcd.BENCHMARK_PRICE,
    old_pcd.GROSS_PRICE_YEAR_1,
    old_pcd.GROSS_PRICE_YEAR_2,
    old_pcd.GROSS_PRICE_YEAR_3
FROM faf_med_con
LEFT JOIN {self.my_dict['ENT ENR GMS TRU GPI DRG LST']} new_pcd
    ON faf_med_con.New_GPI = new_pcd.GPI
    AND faf_med_con.faf_id = new_pcd.FAF_ID
LEFT JOIN {self.my_dict['ENT ENR GMS TRU GPI DRG LST']} old_pcd
    ON faf_med_con.Old_GPI = old_pcd.GPI
    AND faf_med_con.faf_id = old_pcd.FAF_ID
WHERE new_pcd.GPI IS NULL;


TRUNCATE TABLE {self.my_dict['ENT ENR TRU MED CON CHN']};

INSERT INTO {self.my_dict['ENT ENR TRU MED CON CHN']}
WITH RECURSIVE transition_chain AS (
  SELECT
    FAF_ID,
    old_gpi_pcd_flag,
    New_GPI,
    Old_GPI,
    medispan_conv_dt,
    BRAND_GENERIC,
    GUARANTEED_TRUECOST_NET_PRICE_YEAR_1,
    GUARANTEED_TRUECOST_NET_PRICE_YEAR_2,
    GUARANTEED_TRUECOST_NET_PRICE_YEAR_3,
    BENCHMARK_PRICE,
    GROSS_PRICE_YEAR_1,
    GROSS_PRICE_YEAR_2,
    GROSS_PRICE_YEAR_3,
    1 AS depth
  FROM {self.my_dict['ENT CNFV MED CON CLNT PCD INF']}

  UNION ALL

  SELECT
    tc.FAF_ID,
    t.old_gpi_pcd_flag,
    tc.New_GPI,
    t.Old_GPI,
    t.medispan_conv_dt,
    t.BRAND_GENERIC,
    t.GUARANTEED_TRUECOST_NET_PRICE_YEAR_1,
    t.GUARANTEED_TRUECOST_NET_PRICE_YEAR_2,
    t.GUARANTEED_TRUECOST_NET_PRICE_YEAR_3,
    t.BENCHMARK_PRICE,
    t.GROSS_PRICE_YEAR_1,
    t.GROSS_PRICE_YEAR_2,
    t.GROSS_PRICE_YEAR_3,
    tc.depth + 1
  FROM transition_chain tc
  JOIN {self.my_dict['ENT CNFV MED CON CLNT PCD INF']} t
    ON tc.Old_GPI = t.New_GPI
    AND t.FAF_ID = tc.FAF_ID
    AND t.medispan_conv_dt < tc.medispan_conv_dt
    AND tc.old_gpi_pcd_flag = 0
)
SELECT *
FROM transition_chain
WHERE Old_GPI <> New_GPI
  AND old_gpi_pcd_flag = 1;


TRUNCATE TABLE {self.my_dict['ENT ENR TRU MED CON PCD PRC']};
INSERT INTO {self.my_dict['ENT ENR TRU MED CON PCD PRC']}
SELECT
  FAF_ID,
  NEW_GPI AS GPI,
  BRAND_GENERIC,
  MAX(GUARANTEED_TRUECOST_NET_PRICE_YEAR_1) AS GUARANTEED_TRUECOST_NET_PRICE_YEAR_1,
  MAX(GUARANTEED_TRUECOST_NET_PRICE_YEAR_2) AS GUARANTEED_TRUECOST_NET_PRICE_YEAR_2,
  MAX(GUARANTEED_TRUECOST_NET_PRICE_YEAR_3) AS GUARANTEED_TRUECOST_NET_PRICE_YEAR_3,
  MAX(BENCHMARK_PRICE) AS BENCHMARK_PRICE,
  MAX(GROSS_PRICE_YEAR_1) AS GROSS_PRICE_YEAR_1,
  MAX(GROSS_PRICE_YEAR_2) AS GROSS_PRICE_YEAR_2,
  MAX(GROSS_PRICE_YEAR_3) AS GROSS_PRICE_YEAR_3,
  CURRENT_TIMESTAMP() AS load_timestamp
FROM {self.my_dict['ENT ENR TRU MED CON CHN']}
WHERE old_gpi_pcd_flag = 1
GROUP BY
  FAF_ID,
  NEW_GPI,
  BRAND_GENERIC;
    """
            print(query)
            query_job = client.query(query).result()
            print(query_job)
            print("***************************************************************************")
            print("**********************************************************************")
            print("Load completed successfully")

        except:
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main

def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=preprocess(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()