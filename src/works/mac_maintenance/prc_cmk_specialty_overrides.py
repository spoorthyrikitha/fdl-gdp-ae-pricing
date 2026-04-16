
### ==================================================
###
### Script Name: prc_cmk_specialty_overrides
###
### Description: This job creates specialty overrides for GPI and NDC,
###              then populates the GER_OPT_MAC_Price_Override table
###
###
### Version: 1.0
###
### Date: 05-Nov-2024
###
### Author: Hari
###

import os
import sys
from pyspark import SparkContext

sc = SparkContext.getOrCreate()


import pyspark
import pandas as pd

pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth', 5000)
pd.options.display.float_format = '{:.2f}'.format

if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
    # print("**** Use zip dataprocessing.zip ****")
    # print(os.environ['PYTHONPATH'])
    # print("**** Use zip dependency ****")
else:
    os.chdir("/home/hari_nagisetty/workStation/PyFrameWork/development/src/works/mac_maintenance")
    sys.path.insert(0, '../../dataprocessing')
    os.environ[
        'PYSPARK_SUBMIT_ARGS'] = "--master   yarn   --deploy-mode   client   --conf   spark.driver.memory=8g   --conf   spark.executor.extraClassPath=./   --conf   spark.port.maxRetries=100   --conf   spark.shuffle.service.enabled=true   --conf   spark.dynamicAllocation.minExecutors=10   --conf   spark.dynamicAllocation.initialExecutors=10   --conf   spark.dynamicAllocation.maxExecutors=100   --conf   spark.dynamicAllocation.executorIdleTimeout=400s   --conf   spark.dynamicAllocation.enabled=true   --name   PySpark-ETL-Template-Test   --executor-memory   8g   --executor-cores   8   --files   /home/c109510/workStation/Spark_Home/conf/hive-site.xml   --jars /home/user_uat/workStation/PyFrameWork/development/src/jars/snowflake-jdbc-3.13.2.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-snowflake_2.11-2.8.5-spark_2.3.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/terajdbc4.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-bigquery-latest.jar   pyspark-shell "

from analyticProcUtil import AnalyticProcessor, FDPAnalyzer
from fdpPySparkUtil import fdpPySparkConfig, fdpPySparkOps
from pandasUtil import pandasOps
from pysparkUtil import pysparkOps
from xlsxUtil import xlsxOps
from teradataUtil import teradataOps
from helperUtil import helperOps
from rdbmsUtil import rdbmsOps

conf = fdpPySparkConfig()
ops = fdpPySparkOps()
ops.startOps(conf)
pdOps = pandasOps()
pyOps = pysparkOps()
xOps = xlsxOps()
teraOps = teradataOps()
hpOps = helperOps()
dbOps = rdbmsOps()

hiveContext = ops.getHiveContext()
sc = ops.getSparkContext()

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

import flask

if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
# print("**** Use zip conf.zip ****")
# print(os.environ['PYTHONPATH'])
# print("**** Use zip dependency ****")

else:
    sys.path.insert(0, '../../conf/sndbx')



# - If the function could be reused, please migrate the function into dataprocessing package

def DataFrameToHiveTBWithPartition(myWriteDB, myWriteTB, needToDrop, partition, tempViewDB, tempDumpDB):
    if (needToDrop == "Yes"):
        HiveDDL = pyOps.DataFrameToHiveDDL(myWriteDB, partition, tempViewDB, tempDumpDB, myWriteTB)
        # Do not need to recreate the table
        print(HiveDDL)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").partitionBy(partition).format("HIVE").saveAsTable(myWriteTB)


def DataFrameToHiveTB(myWriteDB, myWriteTB, needToDrop, tempViewDB, tempDumpDB):
    if (needToDrop == "Yes"):
        HiveDDL = pyOps.DataFrameToHiveDDL(myWriteDB, "NoPartition", tempViewDB, tempDumpDB, myWriteTB)
        # Do not need to recreate the table
        print(HiveDDL)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").format("HIVE").saveAsTable(myWriteTB)


import pyspark.sql.functions as F
from pyspark.sql.types import *

spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())



class populate_ger_opt_specialty_overrides(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("ger_opt_specialty_overrides processData ....")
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
            from datetime import datetime
            from datetime import date

            print(self.my_dict)

            client = bigquery.Client()

            ## Step 1: Create temporary tables for specialty overrides (GPI and NDC)
            ## Step 2: Populate staging table
            ## Step 3: Insert into final table

            query = f"""
-- Truncate specialty overrides GPI table
Truncate Table {self.my_dict["GER OPT SPECIALTY OVERRIDES GPI WR"]};


INSERT INTO {self.my_dict["GER OPT SPECIALTY OVERRIDES GPI WR"]}
  SELECT DISTINCT gpi_cd
  FROM {self.my_dict["DRUG DENORM RO"]}
  WHERE SPCLT_CTGRY_CD IN ('B','L','H','T','V','R','P')
    AND DATE_ADD(exprn_dt, INTERVAL 1095 DAY) > CURRENT_DATE()
    AND drug_bus_use_exprn_dt >= CURRENT_DATE()
    AND CONCAT(spclt_offr_cd, spclt_chrct_cd) IN ('101','001','002','003','004','007','008','009','011')
    AND spclt_drug_ind = 'Y'
    AND TRIM(gpi_cd) NOT IN ('',
      '6240502500E520',
      '21101040102110',
      '86101070002005',
      '12353077100120',
      '3950004010E520')
;

-- Truncate specialty overrides NDC table
Truncate Table {self.my_dict["GER OPT SPECIALTY OVERRIDES NDC WR"]};

INSERT INTO {self.my_dict["GER OPT SPECIALTY OVERRIDES NDC WR"]}
  SELECT DISTINCT drug_id
  FROM {self.my_dict["DRUG DENORM RO"]}
  WHERE SPCLT_CTGRY_CD IN ('B','L','H','T','V','R','P')
    AND DATE_ADD(exprn_dt, INTERVAL 1095 DAY) > CURRENT_DATE()
    AND drug_bus_use_exprn_dt >= CURRENT_DATE()
    AND CONCAT(spclt_offr_cd, spclt_chrct_cd) IN ('101','001','002','003','004','007','008','009','011')
    AND spclt_drug_ind = 'Y'
    AND TRIM(gpi_cd) NOT IN ('',
      '6240502500E520',
      '21101040102110',
      '86101070002005',
      '12353077100120',
      '3950004010E520')
;

-- Truncate and insert into staging table
Truncate Table {self.my_dict["GER OPT MAC PRICE OVERRIDE STAGING WR"]};

INSERT INTO {self.my_dict["GER OPT MAC PRICE OVERRIDE STAGING WR"]}
SELECT * FROM (
  	SELECT
	SPEC.CUSTOMER_ID
	,SPEC.VCML_ID
	,SPEC.MAC_GPI_CD
	,SPEC.MAC_GPPC_CD
	,SPEC.DRUG_ID
	,'Fixed_Price' as PRICE_OVRD_CD
	,case when MERG.OVRD_COST_AMT is null then SPEC.PRICE_OVRD_AMOUNT else MERG.OVRD_COST_AMT end as PRICE_OVRD_AMOUNT
	,SPEC.PRICE_OVRD_EFF_DT
	,SPEC.PRICE_OVRD_EXPRN_DT
	,'Specialty Freeze Refresh ' || current_date() as COMMENTS
	,'Y' as REC_CURR_IND
	,'Specialty_Freeze_Override' as REC_ADD_USER
	,current_Timestamp() as REC_ADD_TS
	,'Specialty_Freeze_Override' as REC_CHG_USER
	,current_Timestamp() as REC_CHG_TS
	,mx.max_gid + Row_Number() Over (ORDER BY SPEC.Customer_ID, SPEC.VCML_ID)  AS Unique_GID
	,cast (null as string) as PRICE_OVRD_SOURCE
	,cast(null  as date) as RXCLAIM_EFF_DT
	,cast( null as string) as PRICEOVRD_CREATE_RXC_UPLOADFILE_IND
  FROM {self.my_dict["GER OPT SPECIALTY OVERRIDES COMPARE DATA RO"]} SPEC
  LEFT JOIN {self.my_dict["GER OPT VW PRICE OVERRIDE MERGE RO"]} MERG
    ON SPEC.VCML_ID = MERG.VCML_ID
    AND SPEC.MAC_GPI_CD = MERG.MAC_GPI_CD
    AND SPEC.MAC_GPPC_CD = MERG.MAC_GPPC_CD
    AND SPEC.DRUG_ID = MERG.DRUG_ID
    AND CURRENT_DATE() BETWEEN MERG.PRICE_OVRD_EFF_DT AND MERG.PRICE_OVRD_EXPRN_DT
  CROSS JOIN (
    SELECT COALESCE(MAX(CAST(Unique_GID AS INT64)), 0) AS max_gid 
    FROM {self.my_dict["GER OPT MAC PRICE OVERRIDE RO"]}
  ) mx
  WHERE SPEC.VCML_ID NOT LIKE '%MACA%'
    AND (
      CAST(SPEC.PRICE_OVRD_AMOUNT AS NUMERIC) <> CAST(MERG.OVRD_COST_AMT AS NUMERIC) 
      OR MERG.VCML_ID IS NULL
    )
    AND NOT EXISTS (
      SELECT 1 
      FROM {self.my_dict["GER OPT CUSTOMER GPI EXCLUSION RO"]} exc
      WHERE exc.CUSTOMER_ID = SPEC.CUSTOMER_ID
        AND (exc.MAC_GPI_CD = SPEC.MAC_GPI_CD OR exc.MAC_GPI_CD IS NULL)
        AND (exc.DRUG_ID = SPEC.DRUG_ID OR exc.DRUG_ID IS NULL)
        AND exc.REC_CURR_IND = 'Y'
    )
) a;

-- Insert from staging into final table
INSERT INTO {self.my_dict["GER OPT MAC PRICE OVERRIDE WR"]}
SELECT 
  stg.Customer_ID,
  stg.VCML_ID,
  stg.MAC_GPI_CD,
  stg.MAC_GPPC_CD,
  stg.Drug_ID,
  stg.Price_Ovrd_CD,
  cast(stg.Price_Ovrd_Amount as numeric) as Price_Ovrd_Amount,
  stg.Price_Ovrd_Eff_DT AS Price_Ovrd_Eff_DT,
  stg.Price_Ovrd_Exprn_DT AS Price_Ovrd_Exprn_DT,
  stg.Comments,
  stg.Rec_Curr_Ind,
  stg.Rec_Add_User,
   stg.Rec_Add_TS AS Rec_Add_TS,
  stg.Rec_Chg_User,
  stg.Rec_Chg_TS AS Rec_Chg_TS,
  stg.Unique_GID,
  stg.Price_Override_Source,
  stg.RxClaim_Eff_Dt AS RxClaim_Eff_Dt,
  stg.PriceOvrd_Create_RxC_UploadFile_Ind
FROM {self.my_dict["GER OPT MAC PRICE OVERRIDE STAGING WR"]} stg
LEFT JOIN {self.my_dict["GER OPT VW PRICE OVERRIDE MERGE RO"]} MERG
  ON stg.VCML_ID = MERG.VCML_ID
  AND stg.MAC_GPI_CD = MERG.MAC_GPI_CD
  AND stg.MAC_GPPC_CD = MERG.MAC_GPPC_CD
  AND stg.DRUG_ID = MERG.DRUG_ID
  where CAST(stg.PRICE_OVRD_AMOUNT AS NUMERIC) <> CAST(MERG.OVRD_COST_AMT AS NUMERIC);
            """

            print(query)
            query_job = client.query(query).result()

            print("Specialty overrides load completed successfully")

        except:
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


# +
# file_path_dtl='gs://fdm-data-pss-dev/gms_de/'.split(':')[1].split('/')[2]+"/"
# print(file_path_dtl)
# inpath='fdm-data-pss-dev/gms_de'
# outpath='fdm-data-pss-dev/gms_de_out'

# from google.cloud import storage

# storage_client = storage.Client()

# b1=inpath.split('/')[0]
# prefix='gms_de/test/'
# delimitor='/'
# destpath='gms_de_out/'

# source_bucket = storage_client.bucket(b1)
# blobs = storage_client.list_blobs(b1,prefix=prefix,delimiter=delimitor)
# blob_name='gms_de/test/2022_ABB SFS.xlsm'
# source_blob = source_bucket.blob(blob_name)

# destpath='gms_de_out/'+blob.name[::-1].split('/')[0][::-1]
# blob_copy = source_bucket.copy_blob(source_blob, source_bucket, destpath)
# source_blob.delete()
# from datetime import datetime
# import re
# print(re.sub('[- :.]','',str(datetime.now())))
#print('gs://fdm-data-pss-dev/gms_de/'.split(':')[1].split('/')[2] + "/")
#s1 = 'husodjfydaoaDjabaoas,'
#print(s1[:-1])
# import os
# print(os.env(python --version))
#import os

#print(os.system("python --version"))
#os.system("pip install gcsfs")


# -

# ### Step 8 - Edit the Function name to match Step 7

# ### Runnable Function
# - Action 1: Enable the following processing() function => when using build
#     - Disable processing calling => when using driver => otherwise it will run twice
# - Action 2: change class name
# - Action 3: be aware the projConfName will be different:
#         - when running on jupyter notebook: do not need package name = projConf_tempalte_deleteme
#         - when running with Driver: use package name = template.projConf_tempalte_deleteme
#         - When running through spark-submit = template.projConf_tempalte_deleteme


def processing(sysConfName='fdl_gdp_ae_env', projConfName='template.projConf_sampleDemo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'):
    myProcessor=populate_ger_opt_specialty_overrides(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
    myProcessor.processing()


# ### Step 9 - Test run on local within Jupyter notebook - To make sure the function works

# ### Run on local (Need to disable if doing spark-submit)
# - projConfName => should not have template prefix => projConfName='projConf_template_deleteme'
# - Need to be disabled when running as spark-submit


# ### Step 10 - Disable Step 9 and enable Step 10 to run spark-submit on integration_process_name.py

# ## Run as Spark-submit - Troubleshooting (Need to be disabled when run on jupter notebook or run with Driver)
# - Also need to disable when running through driver => otherwise it will run twice

# +
# To run as cluster = even run this file through spark-submit directly

# processing(sysConfName='fdp_env',projConfName='projConf_integration_process_name',tenantName='fdm',env='dev')