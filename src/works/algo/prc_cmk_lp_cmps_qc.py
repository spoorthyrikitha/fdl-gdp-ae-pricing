
### ==================================================
###
### Script Name: PRC CMK MEDD REPORTING
###
### Description: This job loads the approved runs
###
### Version: 1.0
###
### Date: 04-Aug-2025
###
### Author: Ajay B Nawale
###
### ==============================================

import os
import sys
import pyspark
from google.cloud import bigquery, storage
from pyspark import SparkContext
sc = SparkContext.getOrCreate()
from gms_prc_process_runs import GMSProcessRuns 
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
    os.chdir("/home/ajay_nawale/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/algo")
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
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
from openpyxl.styles import Font, Alignment, Border, Side, PatternFill
from openpyxl import load_workbook
import logging
from datetime import datetime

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

lob = 'caremark'
product = 'ger'
process_name = 'algo'
sub_process = 'lp_cmps'

#sub_process_name = "LP_CMPS"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process, use_overrides=False)

import pyspark.sql.functions as F
from pyspark.sql.types import *
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), F.StringType())

class LPQC(FDPAnalyzer):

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

            client = bigquery.Client()
                        
            print(self.my_dict)

            prc_runs.load_audit_prcs(f"{sub_process.upper()}_QC_CHECK", self.my_dict)
            #prc_runs.truncate_table(f"{self.my_dict['GMS ENR LP PRICE QC WR']}")

            query = f"""
            Delete from {self.my_dict["GMS ENR LP PRICE QC WR"]} where process_name='{sub_process.upper()}'; 
            """
            client = bigquery.Client()
            print(f"Executing Query: \n{query}")
            results = client.query(query).result()
            print(f"Delete from {self.my_dict['GMS ENR LP PRICE QC WR']} completed successfully.")

            #Delete from Audit Report table for re-runs 
            query = f"""
            DELETE FROM `{self.my_dict["GMS ENR PRICING AUDIT REPORT RO"]}`
            WHERE lower(run_id) like 'cmplp%' AND run_id IN (
            SELECT DISTINCT run_id 
            FROM `{self.my_dict["GMS ENR LP APPROVED RO"]}`
            );
            """
            client = bigquery.Client()
            print(f"Executing Query: \n{query}")
            results = client.query(query).result()
            print(f"Delete from {self.my_dict['GMS ENR PRICING AUDIT REPORT RO']} completed successfully.")


            prc_runs.algo_trigger_process(f"{sub_process.upper()}_QC_CHECK", "qc_check", self.my_dict)
            
            # Check for QC failures
            print("Checking for QC failures...")
            status = prc_runs.check_qc_failures(env=self.env, qc_table=f"{self.my_dict['GMS ENR LP PRICE QC RO']}")
            if status == "No QC Failures Found":
                print("No QC Failures Found")
            else:
                qc_hist = f"""
INSERT INTO `{self.my_dict["GMS ENR LP PRICE QC HIST WR"]}`
SELECT * FROM `{self.my_dict["GMS ENR LP PRICE QC RO"]}`
WHERE valid_record_ind = 'N';
"""
                print(f"Executing Query: \n{qc_hist}")
                result = client.query(qc_hist).result()
                print(f"Insert into {self.my_dict['GMS ENR LP PRICE QC HIST WR']} completed successfully.")
                #raise Exception("QC Failures Found. Check the QC history table for details.")

            prc_runs.update_audit_prcs(f"{sub_process.upper()}_QC_CHECK", self.my_dict)


        except Exception as e:

            prc_runs.update_audit_prcs(f"{sub_process.upper()}_QC_CHECK", self.my_dict, e)
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=LPQC(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
