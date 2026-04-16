### =============================================
###
### Script Name: prc_cmk_specialty_overrides_maintenance.py
###
### Description: This script handles specialty overrides maintenance.
###
### Version: 1.0
###
### Date: 28-Jun-2023
###
### Author: Nagaraj Pethe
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
    #print("**** Use zip dataprocessing.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")
else:
    os.chdir("/home/sayantan_bhaumik/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/mac_maintenance")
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
#spark.conf.set("spark.sql.crossJoin.enabled", "true")
#pd.reset_option('^display.', silent=True)

if os.path.exists('libs.zip'):
    sc.addPyFile("libs.zip")
    sys.path.insert(0, 'libs.zip')
#     print("**** Use zip libs.zip ****")
#     print(os.environ['PYTHONPATH'])
#     print("**** Use zip dependency ****")

else:
    sys.path.insert(0, '../../libs')
#     print("**** Use local dependency - ../../libs ****")

if os.path.exists('works.zip'):
    sc.addPyFile("works.zip")
    sys.path.insert(0, 'works.zip')
#     print("**** Use zip works.zip ****")
#     print(os.environ['PYTHONPATH'])
#     print("**** Use zip dependency ****")
else:
    sys.path.insert(0, '../../works')
#     print("**** Use local dependency - ../../libs ****")
    
import flask 

if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
   # print("**** Use zip conf.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")

else:
    sys.path.insert(0, '../../conf/sndbx')
#     print("**** Use local dependency - ../../conf/sndbx ****")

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



import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())

class SpecialityOverrideMaintenance(FDPAnalyzer):   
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
            tbl_nms = self.my_dict
            
            placholdered_query_array=[
"""
TRUNCATE TABLE
  {GMS ENR SPL GPI NDC LIST WR} ;
""",

"""
INSERT INTO
  {GMS ENR SPL GPI NDC LIST WR}
SELECT
  'gpi' AS prc_lvl,
  gpi_cd AS value
FROM
  {GMS CNFV DRUG DENORM RO}
WHERE
  SPCLT_CTGRY_CD IN ('B','L','H','T','V','R','P')
  AND (exprn_dt + 1095) > current_date
  AND drug_bus_use_exprn_dt >= current_date
  AND CONCAT(spclt_offr_cd,spclt_chrct_cd) IN ('101','001','002','003','004','007','008','009','011')
  AND spclt_drug_ind = 'Y'
  AND TRIM(gpi_cd) NOT IN ('','6240502500E520','21101040102110','86101070002005','12353077100120','3950004010E520')
GROUP BY
  ALL
UNION ALL
SELECT
  'ndc' AS prc_lvl,
  drug_id AS value
FROM
  {GMS CNFV DRUG DENORM RO}
WHERE
  SPCLT_CTGRY_CD IN ('B','L','H','T','V','R','P')
  AND (exprn_dt + 1095) > current_date
  AND drug_bus_use_exprn_dt >= current_date
  AND CONCAT(spclt_offr_cd,spclt_chrct_cd) IN ('101','001','002','003','004','007','008','009','011')
  AND spclt_drug_ind = 'Y'
  AND TRIM(gpi_cd) NOT IN ('','6240502500E520','21101040102110','86101070002005','12353077100120','3950004010E520')
GROUP BY
  ALL;
""",
"""

TRUNCATE TABLE
  `{GMS STG MAC PRC ORD WR}` ;
""",

"""
INSERT INTO
  `{GMS STG MAC PRC ORD WR}`
SELECT
  *
FROM (
  SELECT
    SPEC.CUSTOMER_ID,
    SPEC.VCML_ID,
    SPEC.MAC_GPI_CD,
    SPEC.MAC_GPPC_CD,
    SPEC.DRUG_ID,
    'Fixed_Price' AS PRICE_OVRD_CD,
    CASE
      WHEN MERG.OVRD_COST_AMT IS NULL THEN SPEC.PRICE_OVRD_AMOUNT
      ELSE MERG.OVRD_COST_AMT
  END
    AS PRICE_OVRD_AMOUNT,
    SPEC.PRICE_OVRD_EFF_DT,
    SPEC.PRICE_OVRD_EXPRN_DT,
    'Specialty Freeze Refresh ' || FORMAT_DATE('%m/%d/%Y', CURRENT_DATE('America/Chicago')) AS COMMENTS,
    'Y' AS REC_CURR_IND,
    'Specialty_Freeze_Override' AS REC_ADD_USER,
    CURRENT_TIMESTAMP() AS REC_ADD_TS,
    'Specialty_Freeze_Override' AS REC_CHG_USER,
    CURRENT_TIMESTAMP() AS REC_CHG_TS,
    ROW_NUMBER() OVER (ORDER BY SPEC.Customer_ID, SPEC.VCML_ID) AS Unique_GID,
    CAST(NULL AS string) AS PRICE_OVRD_SOURCE,
    CAST (NULL AS date) AS RXCLAIM_EFF_DT,
    CAST(NULL AS string) AS PRICEOVRD_CREATE_RXC_UPLOADFILE_IND
  FROM
    {GMS ENRV SPL CMP DATA RO} SPEC
  LEFT JOIN
    {GMS ENRV OVERRIDE PRICING RO} MERG
  ON
    SPEC.VCML_ID = MERG.VCML_ID
    AND SPEC.MAC_GPI_CD = MERG.MAC_GPI_CD
    AND SPEC.MAC_GPPC_CD = MERG.MAC_GPPC_CD
    AND SPEC.DRUG_ID = MERG.DRUG_ID
    AND CURRENT_DATE BETWEEN MERG.PRICE_OVRD_EFF_DT
    AND MERG.PRICE_OVRD_EXPRN_DT
  WHERE
    SPEC.VCML_ID NOT LIKE '%MACA%'
    AND (SPEC.PRICE_OVRD_AMOUNT != MERG.OVRD_COST_AMT
      OR MERG.VCML_ID IS NULL)
    AND NOT EXISTS (
    SELECT
      1
    FROM
      {GMS ENR CUST GPI EXCL RO} exc
    WHERE
      exc.CUSTOMER_ID = SPEC.CUSTOMER_ID
      AND (exc.MAC_GPI_CD = SPEC.MAC_GPI_CD
        OR exc.MAC_GPI_CD IS NULL)
      AND (exc.DRUG_ID = SPEC.DRUG_ID
        OR exc.DRUG_ID IS NULL)
      AND exc.REC_CURR_IND = 'Y' ) ) a;
""",
"""
INSERT INTO
  {GMS ENR MAC PRC ORD WR}
SELECT
  stg.Customer_ID,
  stg.VCML_ID,
  stg.MAC_GPI_CD,
  stg.MAC_GPPC_CD,
  stg.Drug_ID,
  stg.Price_Ovrd_CD,
  stg.Price_Ovrd_Amount,
  stg.Price_Ovrd_Eff_DT,
  stg.Price_Ovrd_Exprn_DT,
  stg.Comments,
  stg.Rec_Curr_Ind,
  stg.Rec_Add_User,
  stg.Rec_Add_TS,
  stg.Rec_Chg_User,
  stg.Rec_Chg_TS,
  stg.Unique_GID ,
  stg.Price_Override_Source,
  stg.RxClaim_Eff_Dt,
  stg.PriceOvrd_Create_RxC_UploadFile_Ind
FROM
  `{GMS STG MAC PRC ORD WR}` stg
LEFT JOIN
  {GMS ENRV OVERRIDE PRICING RO} MERG
ON
  stg.VCML_ID = MERG.VCML_ID
  AND stg.MAC_GPI_CD = MERG.MAC_GPI_CD
  AND stg.MAC_GPPC_CD = MERG.MAC_GPPC_CD
  AND stg.DRUG_ID = MERG.DRUG_ID
  AND stg.PRICE_OVRD_AMOUNT !=MERG.OVRD_COST_AMT;

    """]

            for placholdered_query in placholdered_query_array:
                query = placholdered_query.format(**tbl_nms)
                print("Executing query: {}".format(query))
                query_job = client.query(query)
                print("Query Execution Successful!!!")
                query_job.result()
            
            print("***************************************************************************")
            print("**********************************************************************")
            print("Load completed successfully")

        except Exception as e:
           
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main

def processing(sysConfName='fdl_gdp_ae_env', projConfName='mac_maintenance.projConf_mac_maintenance',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=SpecialityOverrideMaintenance(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()