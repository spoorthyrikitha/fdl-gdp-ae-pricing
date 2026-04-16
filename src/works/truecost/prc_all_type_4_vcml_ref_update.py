
### ==================================================
###
### Script Name: prc_all_type_4_vcml_ref_update
###
### Description: This job updates the VCML Reference table for all Type 4 VCML Deactivation.
###              Corresponds to the script's of UPDATE on GER_OPT_VCML_REFERENCE
###              setting Rec_Curr_Ind = 'N' and Rec_Expiration_Date = Current_Date
###              for VCMLs with Transaction_Type_CD = '4'.
###              Step 1: Deactivation for ALL - deactivates all VCMLs for a customer
###
### Version: 2.1
###
### Date: 19-Feb-2026
###
### Author: Puneeth Kumar Ravilla
###

import os
import sys
from pyspark import SparkContext
from gms_prc_process_runs import GMSProcessRuns 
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
    os.chdir("/home/aboorva_sathishkumar/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/algo")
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
lob = 'all'
product = 'all'
process_name = 'imp_model'
sub_process = 'type4'

sub_process_name = "vcml_deact_ref_update"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)

class prc_all_type_4_vcml_ref_update(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("prc_all_type_4_vcml_ref_update processData ....")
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

            ## Step 1: UPDATE Reference table - Deactivate ALL VCMLs for a customer (VCML_ID = 'ALL')
            mydict = self.my_dict
            prc_runs.load_audit_prcs(f"{sub_process_name}_vcml_deactivation", mydict)
            
            query = f"""
-- =====================================================================================
-- Step 1: VCML Reference Table - Deactivation for ALL
-- =====================================================================================
UPDATE `{self.my_dict["GMS ENR VCML REF WR"]}` AS ref
SET ref.rec_curr_ind = 'N',
    ref.rec_chg_ts = CURRENT_TIMESTAMP(),
    ref.rec_chg_user = 'DAILY_JOB_ETL',
    ref.rec_expiration_date = CURRENT_DATE()
WHERE ref.customer_id IN (
    SELECT wrk.customer_id
    FROM `{self.my_dict["GMS ENR VCML REFERENCE WRK RO"]}` wrk
    WHERE wrk.transaction_type_cd = '4'
    AND wrk.transaction_type_desc = 'VCML Deactivation'
    AND wrk.vcml_id = 'ALL'
    AND wrk.rec_curr_ind = 'Y'
    AND EXTRACT(DATE FROM wrk.process_date) = CURRENT_DATE()
    AND wrk.etl_processed_timestamp IS NULL
)
AND ref.rec_curr_ind = 'Y';

-- =====================================================================================
-- Step 2: VCML Reference Table - Deactivation for specific VCML ID
-- =====================================================================================
UPDATE `{self.my_dict["GMS ENR VCML REF WR"]}` AS ref
SET ref.rec_curr_ind = 'N',
    ref.rec_chg_ts = CURRENT_TIMESTAMP(),
    ref.rec_chg_user = 'DAILY_JOB_ETL',
    ref.rec_expiration_date = CURRENT_DATE()
WHERE ref.vcml_id IN (
    SELECT wrk.vcml_id
    FROM `{self.my_dict["GMS ENR VCML REFERENCE WRK"]}` wrk
    WHERE wrk.rec_curr_ind = 'Y'
    AND wrk.transaction_type_cd = '4'
    AND wrk.transaction_type_desc = 'VCML Deactivation'
    AND wrk.vcml_id IS NOT NULL
    AND EXTRACT(DATE FROM wrk.process_date) = CURRENT_DATE()
    AND wrk.etl_processed_timestamp IS NULL
)
AND ref.rec_curr_ind = 'Y';
            """.format(**mydict)

            print(query)
            query_job = client.query(query).result()
            prc_runs.update_audit_prcs(f"{sub_process_name}_vcml_deactivation", mydict)
           
            print("Type 4 VCML Deactivation - Reference table update completed successfully")

        except Exception as e:
            prc_runs.update_audit_prcs(f"{sub_process_name}_vcml_deactivation", mydict, e)

            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='template.projConf_sampleDemo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'):
    myProcessor=prc_all_type_4_vcml_ref_update(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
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
