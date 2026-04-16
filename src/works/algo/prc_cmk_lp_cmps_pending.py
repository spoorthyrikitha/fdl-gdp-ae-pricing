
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
from pyspark import SparkContext
from google.cloud import bigquery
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



import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), F.StringType())


lob = 'caremark'
product = 'ger'
process_name = 'algo'
sub_process = 'lp_cmps'

#sub_process_name = "LP_CMPS"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process, use_overrides=False)



class LPPending(FDPAnalyzer):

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

            #mydict = self.my_dict

            prc_runs.load_audit_prcs(f"{sub_process.upper()}_APPROVED_INSERT", self.my_dict)

            query = f"""
            DELETE FROM {self.my_dict["GMS ENR LP APPROVED HIST WR"]}
            WHERE run_id like 'CMPLP%' AND run_id IN (
              SELECT DISTINCT run_id
              FROM `{self.my_dict["GMS RUN REVIEW STUS RO"]}`
              WHERE data_science_approval IS NULL
              ) AND DATE(process_ts) <> CURRENT_DATE();
              """
            
            client = bigquery.Client()
            print(f"Executing Query: \n{query}")
            results = client.query(query).result()
            print(f"Delete from {self.my_dict['GMS ENR LP APPROVED HIST WR']} completed successfully where DS didnt took decision previous day.")
            #prc_runs.truncate_table(f"{self.my_dict['GMS ENR LP APPROVED WR']}")

            query = f"""
            Delete from {self.my_dict["GMS ENR LP APPROVED WR"]} where true; 
            """
            client = bigquery.Client()
            print(f"Executing Query: \n{query}")
            results = client.query(query).result()
            print(f"Delete from {self.my_dict['GMS ENR LP APPROVED WR']} completed successfully.")


            prc_runs.algo_trigger_process(f"{sub_process.upper()}_APPROVED_INSERT", "ins_app_recs", self.my_dict)
            
            query = f"""
                Delete from {my_dict["GMS ENR LP APPROVED WR"]} 
                where run_id like 'CMPLP%' and run_id in (
                    Select distinct run_id from {my_dict["GMS ENR LP CLIENT FILTER WR"]}  
                );

                Delete from {my_dict["GMS ENR LP CLIENT FILTER WR"]} where run_id like 'CMPLP%';
            """
            client = bigquery.Client()
            print(f"Executing Query: \n{query}")
            results = client.query(query).result()
            print(f"Delete from {self.my_dict['GMS ENR LP APPROVED WR']}, for filter completed successfully.")

            # hist_ins = f"""insert into `{self.my_dict["GMS ENR LP APPROVED HIST WR"]}` 
            # SELECT * FROM `{self.my_dict["GMS ENR LP APPROVED WR"]}`;
            # """

            # print(f"Executing Query: \n{hist_ins}")
            # results = client.query(hist_ins).result()
            # print(f"Insert into {self.my_dict['GMS ENR LP APPROVED HIST WR']} completed successfully.")

            prc_runs.update_audit_prcs(f"{sub_process.upper()}_APPROVED_INSERT", self.my_dict)
           
        except Exception as e:

            prc_runs.update_audit_prcs(f"{sub_process.upper()}_APPROVED_INSERT", self.my_dict, e)
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=LPPending(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()


