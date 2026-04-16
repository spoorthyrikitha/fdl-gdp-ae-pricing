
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



lob = 'caremark'
product = 'ger'
process_name = 'algo'
sub_process = 'cp'

sub_process_name = "CP"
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
            prc_runs.load_audit_prcs(f"{sub_process_name}_AUDIT_REPORT", self.my_dict)

            
            query = f'''
            TRUNCATE TABLE {self.my_dict["GMS ENR CP VCML REF STG WR"]};
            INSERT INTO {self.my_dict["GMS ENR CP VCML REF STG WR"]}
SELECT
  customer_id,
  TRIM(chnl_ind),
  TRIM(base_mac_list_id),
  TRIM(vcml_id),
  scale_factor,
  rec_effective_date,
  rec_expiration_date,
  reporting_gid,
  rec_curr_ind,
  rec_add_user,
  rec_add_ts,
  rec_chg_user,
  rec_chg_ts,
  unique_row_id,
  base_factor,
  vcml_reference_worktable_gid,
  floor_ind,
  brand_generic_cd,
  NULL,
  NULL,
  NULL
FROM {self.my_dict["GMS ENRV VCML REF RO"]};

  
  
  INSERT INTO {self.my_dict["GMS ENR CP VCML REF STG WR"]}
SELECT
  DISTINCT sf.customer_id,
  TRIM(vcml.CHNL_IND),
  TRIM(vcml.BASE_MAC_LIST_ID),
  TRIM(sf.vcml_id),
  CAST(sf.SCALE_FACTOR AS decimal),
  CURRENT_DATE AS REC_EFFECTIVE_DATE,
  CAST('2039-12-31' AS date) AS REC_EXPIRATION_DATE,
  vcml.REPORTING_GID,
  'Y' AS REC_CURR_IND,
  'Composite_Algo_'||CURRENT_DATE AS REC_ADD_USER,
  CURRENT_TIMESTAMP() AS REC_ADD_TS,
  'Composite_Algo_'||CURRENT_DATE AS REC_CHG_USER,
  CURRENT_TIMESTAMP() AS REC_CHG_TS,
  MAX_GID.UNIQUE_ROW_ID+ROW_NUMBER() OVER(ORDER BY vcml.VCML_ID) AS UNIQUE_ROW_ID,
  vcml.BASE_FACTOR,
  NULL AS VCML_Reference_WorkTable_GID,
  '' AS FLOOR_IND,
  vcml.BRAND_GENERIC_CD,
  vcml.timestamp,
  vcml.run_id,
  b.process_gid
FROM
  {self.my_dict["GMS ENR CP VCML REF STG WR"]}  vcml
  join {self.my_dict["GMS ENR PROCESS ID RO"]}  b
  on client_segment ='Caremark' and product ='GER' and process_name ='CP_ALGO' and process_status ='active'
JOIN (
  SELECT
    DISTINCT *
  FROM
    {self.my_dict["GMS ENRV CP FACTORS RO"]}

  WHERE
    DATE(timestamp)>='2022-12-29') sf
ON
  vcml.CUSTOMER_ID=sf.customer_id
  AND vcml.vcml_id=sf.vcml_id
  AND vcml.base_mac_list_id=sf.base_mac_list_id
  AND vcml.rec_curr_ind='Y'
CROSS JOIN (
  SELECT
    MAX(UNIQUE_ROW_ID) AS UNIQUE_ROW_ID
  FROM
    {self.my_dict["GMS ENR CP VCML REF STG WR"]}) MAX_GID
WHERE
  sf.customer_id NOT IN (
  SELECT
    DISTINCT customer_id
  FROM
    {self.my_dict["GMS ENR CP PRICE QC  HIST RO"]})

  AND sf.at_run_id IN (
  SELECT
    DISTINCT run_id
  FROM
    {self.my_dict["GMS ENR CP APPROVED RO"]}) ;


UPDATE
    {self.my_dict["GMS ENR CP VCML REF STG WR"]} vcml
SET
  REC_CURR_IND = 'N',
  REC_EXPIRATION_DATE=CURRENT_DATE-1,
  REC_CHG_USER = 'Composite_Algo_'||CURRENT_DATE,
  REC_CHG_TS = CURRENT_TIMESTAMP()
  
FROM (
  SELECT
    DISTINCT *
  FROM
    {self.my_dict["GMS ENRV CP FACTORS RO"]}
  WHERE
    DATE(timestamp)>='2022-12-29') sf
WHERE
  vcml.CUSTOMER_ID=sf.customer_id
  AND vcml.vcml_id=sf.vcml_id
  AND vcml.base_mac_list_id=sf.base_mac_list_id
  AND vcml.rec_curr_ind='Y'
  AND vcml.rec_effective_date<>current_date
  AND sf.customer_id NOT IN (
  SELECT
    DISTINCT customer_id
  FROM
    {self.my_dict["GMS ENR CP PRICE QC  HIST RO"]}
)
  AND sf.at_run_id IN (
  SELECT
    DISTINCT run_id
  FROM
    {self.my_dict["GMS ENR CP APPROVED RO"]}) ;

'''

            client = bigquery.Client()
            results = client.query(query).result()
            prc_runs.load_audit_prcs(f"{sub_process_name}_VCML_REF_UPD", self.my_dict)
            prc_runs.update_prcs_gid(f"{sub_process_name}_VCML_REF_UPD", self.my_dict)
    
            
        except Exception as e:

            prc_runs.update_audit_prcs(f"{sub_process_name}_VCML_REF_UPD", self.my_dict, e)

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



