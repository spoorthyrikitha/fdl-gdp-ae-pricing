
### ==================================================
###
### Script Name: prc_clone_overrides
###
### Description: This job clones price overrides for new VCML creation
###              from the work table based on clone VCML references
###
###
### Version: 1.0
###
### Date: 03-Dec-2024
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



class process_clone_mac_overrides(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("clone_mac_overrides processData ....")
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

            ## Step 1: Check if records are available to clone (excluding already processed records for rerun capability)
            ## Step 2: If records available, insert cloned overrides into final table

           
            check_query = f"""
SELECT COUNT(*) AS record_count
FROM
(
    SELECT ovrd.VCML_ID 
    FROM 
        {self.my_dict["GER OPT VCML REFERENCE WORK WR"]} wrk 
    INNER JOIN {self.my_dict["GER OPT VCML REFERENCE RO"]} vcml 
        ON wrk.customer_id = vcml.customer_id 
        AND wrk.CLONE_VCML = vcml.vcml_id
        AND wrk.rec_curr_ind = 'Y'
        AND wrk.Rec_Add_User = 'ETL_VCML_CHG_REQ_PRC'
        AND wrk.TRANSACTION_TYPE_CD = '3'
        AND wrk.CLONE_VCML IS NOT NULL
        AND CAST(wrk.rec_add_ts AS DATE) = CURRENT_DATE()
    INNER JOIN {self.my_dict["GER OPT MAC PRICE OVERRIDE RO"]} ovrd
        ON ovrd.VCML_ID = wrk.CLONE_VCML
        AND ovrd.rec_curr_ind = 'Y' 
        AND ovrd.price_ovrd_exprn_dt > CURRENT_DATE()
    -- Exclude records that have already been cloned today (rerun capability)
    LEFT JOIN (
        SELECT DISTINCT customer_id, VCML_ID, MAC_GPI_CD, MAC_GPPC_CD, Drug_ID
        FROM {self.my_dict["GER OPT MAC PRICE OVERRIDE RO"]}
        WHERE Rec_Add_User LIKE 'Clone_Overrides_%'
        AND CAST(Rec_Add_TS AS DATE) = CURRENT_DATE()
        AND rec_curr_ind = 'Y'
    ) already_cloned
        ON wrk.customer_id = already_cloned.customer_id
        AND wrk.VCML_ID = already_cloned.VCML_ID
        AND ovrd.MAC_GPI_CD = already_cloned.MAC_GPI_CD
        AND ovrd.MAC_GPPC_CD = already_cloned.MAC_GPPC_CD
        AND ovrd.Drug_ID = already_cloned.Drug_ID
    WHERE already_cloned.VCML_ID IS NULL
    GROUP BY ovrd.VCML_ID
) A
            """

            print("Step 1: Checking if records are available to clone...")
            print(check_query)
            
            check_result = client.query(check_query).result()
            record_count = 0
            for row in check_result:
                record_count = row.record_count
                break

            print(f"Records found: {record_count}")

            if record_count == 0:
                print("***************************************************")
                print("No overrides available to clone for new VCML creation through cloning in work table")
                print("(This could also mean records were already cloned today - rerun safe)")
                print("***************************************************")
                return_from_main = 'success'
            else:
                # Step 2: Insert cloned overrides into final table
                insert_query = f"""
INSERT INTO {self.my_dict["GER OPT MAC PRICE OVERRIDE WR"]}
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
    Rec_Curr_Ind,
    Rec_Add_User,
    Rec_Add_TS,
    Rec_Chg_User,
    Rec_Chg_TS,
    Unique_GID
)
SELECT DISTINCT
    wrk.Customer_ID,
    wrk.VCML_ID,
    ovride.MAC_GPI_CD,
    ovride.MAC_GPPC_CD,
    ovride.Drug_ID,
    ovride.Price_Ovrd_CD,
    ovride.Price_Ovrd_Amount,
    CURRENT_DATE() AS Price_Ovrd_Eff_DT,
    ovride.Price_Ovrd_Exprn_DT,
    ovride.Comments,
    'Y' AS Rec_Curr_Ind,
    CONCAT('Clone_Overrides_', FORMAT_DATE('%Y-%m-%d', CURRENT_DATE())) AS Rec_Add_User,
    CURRENT_TIMESTAMP() AS Rec_Add_TS,
    CONCAT('Clone_Overrides_', FORMAT_DATE('%Y-%m-%d', CURRENT_DATE())) AS Rec_Chg_User,
    CURRENT_TIMESTAMP() AS Rec_Chg_TS,
    mx.max_gid + ROW_NUMBER() OVER (ORDER BY wrk.Customer_ID, wrk.VCML_ID) AS Unique_GID

FROM {self.my_dict["GER OPT VCML REFERENCE WORK WR"]} wrk  
JOIN 
(
    SELECT * FROM {self.my_dict["GER OPT MAC PRICE OVERRIDE RO"]} ovrd
    WHERE ovrd.rec_curr_ind = 'Y' 
    AND ovrd.price_ovrd_exprn_dt > CURRENT_DATE()
    AND ovrd.VCML_ID IN 
    (
        SELECT vcml.VCML_ID 
        FROM {self.my_dict["GER OPT VCML REFERENCE RO"]} vcml 
        JOIN {self.my_dict["GER OPT VCML REFERENCE WORK WR"]} wrk
            ON vcml.customer_id = wrk.customer_id 
            AND vcml.vcml_id = wrk.CLONE_VCML
            AND wrk.rec_curr_ind = 'Y'
            AND wrk.Rec_Add_User = 'ETL_VCML_CHG_REQ_PRC'
        GROUP BY vcml.vcml_id
    )
) ovride 
    ON ovride.vcml_id = wrk.CLONE_VCML
    AND CAST(wrk.rec_add_ts AS DATE) = CURRENT_DATE()
    AND wrk.REC_CURR_IND = 'Y' 
    AND TRIM(wrk.TRANSACTION_TYPE_CD) = '3'
    AND wrk.CLONE_VCML IS NOT NULL
    AND wrk.ETL_PROCESSED_TIMESTAMP IS NULL 
LEFT JOIN {self.my_dict["GER OPT MAC PRICE OVERRIDE RO"]} ovrds
    ON wrk.customer_id = ovrds.customer_id 
    AND wrk.VCML_ID = ovrds.VCML_ID 
    AND ovride.MAC_GPI_CD = ovrds.MAC_GPI_CD 
    AND ovride.MAC_GPPC_CD = ovrds.MAC_GPPC_CD 
    AND ovride.Drug_ID = ovrds.Drug_ID 
    AND ovrds.rec_curr_ind = 'Y' 
    AND ovrds.price_ovrd_exprn_dt > CURRENT_DATE()
CROSS JOIN (
    SELECT COALESCE(MAX(CAST(Unique_GID AS INT64)), 0) AS max_gid 
    FROM {self.my_dict["GER OPT MAC PRICE OVERRIDE RO"]}
) mx
WHERE ovrds.VCML_ID IS NULL
                """

                print("Step 2: Inserting cloned overrides...")
                print(insert_query)
                query_job = client.query(insert_query).result()

                print("Clone MAC price override processing completed successfully")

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
    myProcessor=process_clone_mac_overrides(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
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



