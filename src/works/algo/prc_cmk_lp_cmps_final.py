
# +
### ==================================================
###
### Script Name: PRC CMK LP CMPS FINALIZATION
###
### Description: This job handles LP CMPS finalization including status updates and outbound pricing generation
###
### Version: 1.0
###
### Date: 22-May-2025
###
### Author: Lekhitha Ammaresh
###
### ==============================================


import os
import sys
import pyspark
from pyspark import SparkContext
from pyspark.sql import SparkSession
from google.cloud import bigquery, storage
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
from pyspark.sql.types import StructType, StringType, StructField  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), F.StringType())


lob = 'caremark'
product = 'ger'
process_name = 'algo' #this may be where I need to change
sub_process = 'lp_cmps'

sub_process_name = "LP_CMPS"

prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)
client = bigquery.Client()


class prc_cmk_lp_cmps_final(FDPAnalyzer):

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
        
        curr_step = 'START'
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

            mydict = self.my_dict


            curr_step = f"{sub_process.upper()}_FIN_STATUS_SNAPSHOT"
            prc_runs.load_audit_prcs(curr_step, my_dict)
            prc_runs.truncate_table(f"{my_dict['GMS ENR CMPS STATUS WORK TABLE WR']}")
            query = f"""
            INSERT INTO `{my_dict['GMS ENR CMPS STATUS WORK TABLE WR']}`
            SELECT *
            FROM `{my_dict['GMS ENR CMPS STATUS TABLE RO']}` AS rs
            WHERE 
              (rs.filename IS NULL OR rs.filename = '')
              AND (
                (rs.business_approval = true AND rs.data_science_approval = true) OR
                (rs.business_approval = false OR rs.data_science_approval = false)
              )
            """
            results = client.query(query).result()
            prc_runs.update_audit_prcs(curr_step, my_dict)

            curr_step = f"{sub_process.upper()}_FIN_OUTBOUND_PRICING"
            prc_runs.load_audit_prcs(curr_step, my_dict)
            prc_runs.truncate_table(f"{my_dict['GMS ENR DRUG PRICING CMPS OUTBOUND TABLE WR']}")
            query = f"""
            INSERT INTO `{my_dict['GMS ENR DRUG PRICING CMPS OUTBOUND TABLE WR']}` 
            SELECT 
              src.*
            FROM 
              `{my_dict['GMS ENR DRUG PRICING CMPS TABLE RO']}` AS src
            JOIN 
              `{my_dict['GMS ENR CMPS STATUS WORK TABLE RO']}` AS rs
            ON 
              src.run_id=rs.run_id
            WHERE 
              rs.business_approval = true
              AND rs.data_science_approval = true
            """
            results = client.query(query).result()
            prc_runs.update_audit_prcs(f"{sub_process.upper()}_FIN_OUTBOUND_PRICING", my_dict)

          

            
          

            
        except Exception as e:

            prc_runs.update_audit_prcs(curr_step, mydict, e)

            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='prod',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=prc_cmk_lp_cmps_final(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project

    myProcessor.processing()

