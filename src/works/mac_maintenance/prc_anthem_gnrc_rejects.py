
### ==================================================
###
### Script Name: prc_cmk_gnrc_rejects
###
### Description: This job validates anthem price overrides and populates
###              the GER_OPT_MAC_Price_Override_Rejects table with rejection reasons
###
###
### Version: 1.0
###
### Date: 14-Nov-2024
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



class process_ger_opt_gnrc_rejects(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("ger_opt_gnrc_rejects processData ....")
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

            ## Step 1: Delete existing records from rejects table
            ## Step 2: Insert records with rejection reasons using UNION ALL pattern
            ## Step 3: Group and aggregate rejection reasons
            ## Step 4: Load new rejects into history table

            query = f"""
-- Step 1: Delete existing records from rejects table
DELETE FROM {self.my_dict["GER OPT MAC PRICE OVERRIDE REJECTS WR"]}
WHERE SOURCE='ANTHEM';

-- Insert rejected records with aggregated rejection reasons
INSERT INTO {self.my_dict["GER OPT MAC PRICE OVERRIDE REJECTS WR"]}
(
    Customer_ID,
    VCML_ID,
    MAC_GPI_CD,
    MAC_GPPC_CD,
    Drug_ID,
    Price_Ovrd_CD,
    Price_Ovrd_Amount,
    Price_Ovrd_Eff_DT,
    Price_Ovrd_Exprn_DT,
    Comments,
    Rej_Res,
    SOURCE
)
SELECT 
    Customer_ID,
    VCML_ID,
    MAC_GPI_CD,
    MAC_GPPC_CD,
    Drug_ID,
    Price_Ovrd_CD,
    Price_Ovrd_Amount,
    PARSE_DATE('%m/%d/%Y', Price_Ovrd_Eff_DT) AS Price_Ovrd_Eff_DT,
    PARSE_DATE('%m/%d/%Y', Price_Ovrd_Exprn_DT) AS Price_Ovrd_Exprn_DT,
    Comments,
    STRING_AGG(REJECTION_REASON, ' | ' ORDER BY REJECTION_REASON) AS Rej_Res,
    'ANTHEM' AS SOURCE
FROM (
    -- Duplicate check
    SELECT 
        CAST(Customer_ID AS STRING) AS Customer_ID,
        CAST(VCML_ID AS STRING) AS VCML_ID,
        CAST(MAC_GPI_CD AS STRING) AS MAC_GPI_CD,
        CAST(MAC_GPPC_CD AS STRING) AS MAC_GPPC_CD,
        CAST(Drug_ID AS STRING) AS Drug_ID,
        Price_Ovrd_CD,
        Price_Ovrd_Amount,
        Price_Ovrd_Eff_DT,
        Price_Ovrd_Exprn_DT,
        Comments,
        'Duplicate record found' AS REJECTION_REASON
    FROM {self.my_dict["GER OPT PRICE OVERRIDE TEMP RO"]}
    WHERE REGEXP_CONTAINS(FLE_NME, r'_ANTHEM|Carelon')
      CONCAT(
        CAST(Customer_ID AS STRING), '|',
        CAST(VCML_ID AS STRING), '|',
        CAST(MAC_GPI_CD AS STRING), '|',
        CAST(MAC_GPPC_CD AS STRING), '|',
        CAST(Drug_ID AS STRING)
    ) IN (
        SELECT CONCAT(
            CAST(Customer_ID AS STRING), '|',
            CAST(VCML_ID AS STRING), '|',
            CAST(MAC_GPI_CD AS STRING), '|',
            CAST(MAC_GPPC_CD AS STRING), '|',
            CAST(Drug_ID AS STRING)
        )
        FROM {self.my_dict["GER OPT PRICE OVERRIDE TEMP RO"]}
        WHERE REGEXP_CONTAINS(FLE_NME, r'_ANTHEM|Carelon')
        GROUP BY Customer_ID, VCML_ID, MAC_GPI_CD, MAC_GPPC_CD, Drug_ID
        HAVING COUNT(*) > 1
    )

    UNION ALL

    -- Null VCML_ID check
    SELECT 
        Customer_ID,
        VCML_ID,
        MAC_GPI_CD,
        MAC_GPPC_CD,
        Drug_ID,
        Price_Ovrd_CD,
        Price_Ovrd_Amount,
        Price_Ovrd_Eff_DT,
        Price_Ovrd_Exprn_DT,
        Comments,
        'VCML_ID is NULL' AS REJECTION_REASON
    FROM {self.my_dict["GER OPT PRICE OVERRIDE TEMP RO"]}
    WHERE VCML_ID IS NULL
    AND REGEXP_CONTAINS(FLE_NME, r'_ANTHEM|Carelon')

    UNION ALL

    -- Null Customer_ID check
    SELECT 
        Customer_ID,
        VCML_ID,
        MAC_GPI_CD,
        MAC_GPPC_CD,
        Drug_ID,
        Price_Ovrd_CD,
        Price_Ovrd_Amount,
        Price_Ovrd_Eff_DT,
        Price_Ovrd_Exprn_DT,
        Comments,
        'Customer_ID is NULL' AS REJECTION_REASON
    FROM {self.my_dict["GER OPT PRICE OVERRIDE TEMP RO"]}
    WHERE Customer_ID IS NULL
    AND REGEXP_CONTAINS(FLE_NME, r'_ANTHEM|Carelon')

    UNION ALL

    -- VCML_ID doesn't exist in reference table
    SELECT 
        Customer_ID,
        VCML_ID,
        MAC_GPI_CD,
        MAC_GPPC_CD,
        Drug_ID,
        Price_Ovrd_CD,
        Price_Ovrd_Amount,
        Price_Ovrd_Eff_DT,
        Price_Ovrd_Exprn_DT,
        Comments,
        'VCML_ID doesnot exist in Vcml Ref table' AS REJECTION_REASON
    FROM {self.my_dict["GER OPT PRICE OVERRIDE TEMP RO"]}
    WHERE VCML_ID NOT IN (
        SELECT DISTINCT VCML_ID 
        FROM {self.my_dict["GER OPT VCML REFERENCE RO"]}
        WHERE Rec_Curr_Ind = 'Y'
    )
    AND VCML_ID <> 'ALL'
    AND VCML_ID IS NOT NULL
    AND REGEXP_CONTAINS(FLE_NME, r'_ANTHEM|Carelon')

    UNION ALL

    -- MAC_GPI_CD length validation
    SELECT 
        Customer_ID,
        VCML_ID,
        MAC_GPI_CD,
        MAC_GPPC_CD,
        Drug_ID,
        Price_Ovrd_CD,
        Price_Ovrd_Amount,
        Price_Ovrd_Eff_DT,
        Price_Ovrd_Exprn_DT,
        Comments,
        'MAC_GPI_CD LENGTH IS NOT EQUAL TO 14' AS REJECTION_REASON
    FROM {self.my_dict["GER OPT PRICE OVERRIDE TEMP RO"]}
    WHERE LENGTH(TRIM(MAC_GPI_CD)) <> 14
    AND REGEXP_CONTAINS(FLE_NME, r'_ANTHEM|Carelon')

    UNION ALL

    -- Drug_ID length validation
    SELECT 
        Customer_ID,
        VCML_ID,
        MAC_GPI_CD,
        MAC_GPPC_CD,
        Drug_ID,
        Price_Ovrd_CD,
        Price_Ovrd_Amount,
        Price_Ovrd_Eff_DT,
        Price_Ovrd_Exprn_DT,
        Comments,
        'Drug_ID LENGTH IS NOT EQUAL TO 11' AS REJECTION_REASON
    FROM {self.my_dict["GER OPT PRICE OVERRIDE TEMP RO"]}
    WHERE LENGTH(TRIM(Drug_ID)) <> 11
    AND REGEXP_CONTAINS(FLE_NME, r'_ANTHEM|Carelon')

    UNION ALL

    -- MAC_GPPC_CD length validation
    SELECT 
        Customer_ID,
        VCML_ID,
        MAC_GPI_CD,
        MAC_GPPC_CD,
        Drug_ID,
        Price_Ovrd_CD,
        Price_Ovrd_Amount,
        Price_Ovrd_Eff_DT,
        Price_Ovrd_Exprn_DT,
        Comments,
        'MAC_GPPC_CD LENGTH IS NOT EQUAL TO 8' AS REJECTION_REASON
    FROM {self.my_dict["GER OPT PRICE OVERRIDE TEMP RO"]}
    WHERE LENGTH(TRIM(MAC_GPPC_CD)) <> 8
    AND REGEXP_CONTAINS(FLE_NME, r'_ANTHEM|Carelon')

    UNION ALL

    -- Invalid date format validation
    SELECT 
        Customer_ID,
        VCML_ID,
        MAC_GPI_CD,
        MAC_GPPC_CD,
        Drug_ID,
        Price_Ovrd_CD,
        Price_Ovrd_Amount,
        Price_Ovrd_Eff_DT,
        Price_Ovrd_Exprn_DT,
        Comments,
        'Invalid Date Format - Must be mm/dd/yyyy' AS REJECTION_REASON
    FROM {self.my_dict["GER OPT PRICE OVERRIDE TEMP RO"]}
    WHERE (
        NOT REGEXP_CONTAINS(CAST(Price_Ovrd_Eff_DT AS STRING), r'^[0-9]{{1,2}}/[0-9]{{1,2}}/[0-9]{{4}}$')
        OR NOT REGEXP_CONTAINS(CAST(Price_Ovrd_Exprn_DT AS STRING), r'^[0-9]{{1,2}}/[0-9]{{1,2}}/[0-9]{{4}}$')
    )
    AND REGEXP_CONTAINS(FLE_NME, r'_ANTHEM|Carelon')
) temp
GROUP BY 
    Customer_ID,
    VCML_ID,
    MAC_GPI_CD,
    MAC_GPPC_CD,
    Drug_ID,
    Price_Ovrd_CD,
    Price_Ovrd_Amount,
    Price_Ovrd_Eff_DT,
    Price_Ovrd_Exprn_DT,
    Comments;

-- Step 4: Load reject records into history table
INSERT INTO {self.my_dict["GER OPT MAC PRICE OVERRIDE REJECTS HIST WR"]}
(
    Customer_ID,
    VCML_ID,
    MAC_GPI_CD,
    MAC_GPPC_CD,
    Drug_ID,
    Price_Ovrd_CD,
    Price_Ovrd_Amount,
    Price_Ovrd_Eff_DT,
    Price_Ovrd_Exprn_DT,
    Comments,
    Rej_Res,
    source,
    process_ts
)
SELECT 
    Customer_ID,
    VCML_ID,
    MAC_GPI_CD,
    MAC_GPPC_CD,
    Drug_ID,
    Price_Ovrd_CD,
    Price_Ovrd_Amount,
    Price_Ovrd_Eff_DT,
    Price_Ovrd_Exprn_DT,
    Comments,
    Rej_Res,
    'ANTHEM' AS source,
    CURRENT_TIMESTAMP() AS process_ts
FROM {self.my_dict["GER OPT MAC PRICE OVERRIDE REJECTS WR"]}
where source='ANTHEM';
            """

            print(query)
            query_job = client.query(query).result()

            print("Generic price override rejects processing completed successfully")

        except:
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


### Step 8 - Edit the Function name to match Step 7

### Runnable Function
# - Action 1: Enable the following processing() function => when using build
#     - Disable processing calling => when using driver => otherwise it will run twice
# - Action 2: change class name
# - Action 3: be aware the projConfName will be different:
#         - when running on jupyter notebook: do not need package name = projConf_tempalte_deleteme
#         - when running with Driver: use package name = template.projConf_tempalte_deleteme
#         - When running through spark-submit = template.projConf_tempalte_deleteme


def processing(sysConfName='fdl_gdp_ae_env', projConfName='template.projConf_sampleDemo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'):
    myProcessor=process_ger_opt_gnrc_rejects(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
    myProcessor.processing()


### Step 9 - Test run on local within Jupyter notebook - To make sure the function works

### Run on local (Need to disable if doing spark-submit)
# - projConfName => should not have template prefix => projConfName='projConf_template_deleteme'
# - Need to be disabled when running as spark-submit


### Step 10 - Disable Step 9 and enable Step 10 to run spark-submit on integration_process_name.py

## Run as Spark-submit - Troubleshooting (Need to be disabled when run on jupter notebook or run with Driver)
# - Also need to disable when running through driver => otherwise it will run twice

# +
# To run as cluster = even run this file through spark-submit directly

# processing(sysConfName='fdp_env',projConfName='projConf_integration_process_name',tenantName='fdm',env='dev')

