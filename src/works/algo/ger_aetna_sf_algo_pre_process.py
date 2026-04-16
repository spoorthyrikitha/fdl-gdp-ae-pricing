
# +
### ==================================================
###
### Script Name: PRC CMK MEDD REPORTING
###
### Description: This job splits rxclaim files
###
### Version: 1.0
###
### Date: 22-May-2025
###
### Author: Sai Gowtham Reddy Talakanti
###
### ==============================================


import os
import sys
import pyspark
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



lob = 'aetna'
product = 'ger'
process_name = 'algo'
sub_process = 'sf'

sub_process_name = "SF"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)


import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())


class prc_cmk_lp_cust_audit_report(FDPAnalyzer):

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
            prc_runs.load_prc_audit(f"{sub_process_name}_AUDIT_REPORT", self.my_dict)

            
            query = f'''
            TRUNCATE TABLE {self.my_dict["GMS ENR SF APPROVED WR"]};
            INSERT INTO {self.my_dict["GMS ENR SF APPROVED WR"]}
(
customer_id, mac_list_id, base_mac_list_id, scale_factor, eff_date, exprn_date,
ds_timestamp, run_id, process_gid, process_name, process_ts
)
SELECT
  TRIM(a.customer_id) as customer_id
  , TRIM(a.vcml_id) as mac_list_id
  , TRIM(a.base_mac_list_id) as base_mac_list_id
  , CAST (a.scale_factor AS numeric) as scale_factor
  , PARSE_DATE('%Y%m%d', TRIM(a.effdate)) as eff_date
  , PARSE_DATE('%Y%m%d', TRIM(a.termdate)) as exprn_date
  , CAST(a.timestamp AS TIMESTAMP) as ds_timestamp
  , a.at_run_id as run_id
  , '1747172504' as process_gid
  , 'CP ALGO' as process_name
  , CURRENT_TIMESTAMP() as process_ts
FROM {self.my_dict["GMS ENRV SF FACTORS RO"]} a
  
INNER JOIN (
  SELECT
    r.*
    , RANK() OVER (PARTITION BY r.run_id, r.vcml_id ORDER BY dm_begn_dtm DESC ) AS rank
  FROM {self.my_dict["GMS ENRV SF RUN REVIEW STATUS RO"]} r
    
) rs
ON
  TRIM(rs.run_id) = TRIM(a.at_run_id)
  AND TRIM(rs.vcml_id) = TRIM(a.vcml_id)
WHERE
  rs.rank = 1
  AND FORMAT_DATE("%Y%m%d",rs.dm_begn_dtm) >= FORMAT_DATE("%Y%m%d",DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 7 day))
  AND LOWER(TRIM(rs.status)) = 'approved'
  AND rs.run_id NOT IN (
  SELECT
    DISTINCT run_id
  FROM {self.my_dict["GMS ENR AUDIT LOG RO"]}
    
  WHERE
    load_success = 'SUCCESS'
  );
  
  
  INSERT INTO {self.my_dict["GMS ENR SF APPROVED HIST WR"]}   
SELECT * FROM {self.my_dict["GMS ENR SF APPROVED RO"]};


INSERT INTO {self.my_dict["GMS ENR SF APPROVED BOUNDS WR"]}
(
customer_id, mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id,
lower_bound, upper_bound, run_id, process_gid, process_name, process_ts
)
SELECT
  TRIM(cp.customer_id) as customer_id
  , TRIM(a.vcml_id) as mac_list_id
  , TRIM(a.gpi) as mac_gpi_cd
  , CAST(NULL AS STRING) as mac_gppc_cd
  , CAST(NULL AS STRING) as drug_id
  , CAST (a.lower_bound AS numeric) as lower_bound
  , CAST (a.upper_bound AS numeric) as upper_bound
  , a.at_run_id as run_id
  , cp.process_gid
  , 'SF ALGO' as process_name
  , CURRENT_TIMESTAMP() as process_ts
FROM
  {self.my_dict["GMS ENRV SF BOUNDS RO"]} a
INNER JOIN
  {self.my_dict["GMS ENR SF APPROVED RO"]} cp
ON
  cp.run_id = a.at_run_id
  AND cp.mac_list_id = a.vcml_id;
  
  INSERT INTO {self.my_dict["GMS ENR SF APPROVED BOUNDS HIST WR"]}   
SELECT * FROM {self.my_dict["GMS ENR SF APPROVED BOUNDS RO"]};

'''

            client = bigquery.Client()
            results = client.query(query).result()
            prc_runs.load_prc_audit_update(f"{sub_process_name}_APPROVED_INSERT", self.my_dict)
            prc_runs.update_prc_id(f"{sub_process_name}_APPROVED_INSERT", self.my_dict)
    
            
        except Exception as e:

            prc_runs.load_prc_audit_update(f"{sub_process_name}_APPROVED_INSERT", self.my_dict, e)

            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=prc_cmk_lp_cust_audit_report(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
