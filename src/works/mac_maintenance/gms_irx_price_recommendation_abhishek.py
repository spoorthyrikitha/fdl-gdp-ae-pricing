### =============================================
###
### Script Name: "PUTNAME"
###
### Description: This job populates the GER_OPT_MAC_PRICE_OVERRIDES table with latest overrides 
### data from the EDP tables
###
### Version: 1.0
###
### Date: 3-Nov-2024
###
### Author: Abhishek Teli
###
### ==============================================

import os
import sys
from pyspark import SparkContext
sc = SparkContext.getOrCreate()
from google.cloud import bigquery
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
import traceback
import re
from analyticProcUtil import AnalyticProcessor,FDPAnalyzer    
from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
from pandasUtil import pandasOps
from pysparkUtil import pysparkOps
from xlsxUtil import xlsxOps
from teradataUtil import teradataOps
from helperUtil import helperOps
from rdbmsUtil import rdbmsOps
from de_gms_price_override_process import Overrides
from google.api_core.exceptions import BadRequest
sys.path.insert(0, "/home/airflow/gcs/dags/fdm-pss/fdm-email-utils")
import pandas as pd
import time
from gms_unified_pricing_engine import UnifiedPricingEngine as upe

# Define tenant
TENANT = "de-gms"
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-pss-dev")
resource_sa = f"gcpss-{TENANT}-ontpd@{PROJECT_ID}.iam.gserviceaccount.com"
env = "dev"

pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth',5000)
pd.options.display.float_format = '{:.2f}'.format

if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
else:
    os.chdir("/home/abhishek_teli/workStation/PyFrameWork/de-gms-pricing/src/works/truecost")
    sys.path.insert(0, '../../dataprocessing')
    os.environ['PYSPARK_SUBMIT_ARGS']="--master   yarn   --deploy-mode   client   --conf   spark.driver.memory=8g   --conf   spark.executor.extraClassPath=./   --conf   spark.port.maxRetries=100   --conf   spark.shuffle.service.enabled=true   --conf   spark.dynamicAllocation.minExecutors=10   --conf   spark.dynamicAllocation.initialExecutors=10   --conf   spark.dynamicAllocation.maxExecutors=100   --conf   spark.dynamicAllocation.executorIdleTimeout=400s   --conf   spark.dynamicAllocation.enabled=true   --name   PySpark-ETL-Template-Test   --executor-memory   8g   --executor-cores   8   --files   /home/c109510/workStation/Spark_Home/conf/hive-site.xml   --jars /home/user_uat/workStation/PyFrameWork/development/src/jars/snowflake-jdbc-3.13.2.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-snowflake_2.11-2.8.5-spark_2.3.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/terajdbc4.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-bigquery-latest.jar   pyspark-shell "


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

else:
    sys.path.insert(0, '../../works')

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


spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), F.StringType())

class gms_irx_price_recommendation(FDPAnalyzer):

    def processData(self, my_dict):

        client = bigquery.Client()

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

        
        print("***********************************************************************", end='\n')
        print(f"Starting Floor Creation Process for CAREMARK", end='\n')
        
        table_dict = self.my_dict
        LOB = 'irx' 
        process= 'floors'
        product = ''
        sub_process= ''

        try:
            # cmk_flr = upe(LOB,product,process,sub_process)
            # pharmacy_fin_query,flr_stg_query, flr_fin_query =cmk_flr.generate_floors(table_dict)

            pharmacy_fin_query = f"""
INSERT INTO {self.my_dict['FLOOR VCML PHMY GRP MAP']}
(VCML_ID, Pharmacy_Group , Independent_Ind ,
Rec_Effective_Date, Rec_Expiration_Date, Rec_Curr_Ind, Rec_Add_User ,Rec_Add_TS, Rec_Chg_User , Rec_Chg_TS )

WITH pharmacy_staging as (
Select  v1.vcml_id,v1.rec_Curr_Ind from (
SELECT distinct vcml_id, rec_Curr_Ind
FROM {self.my_dict['FLOOR VCML REF WK']} -- de_gms_vcml_reference_work
WHERE rec_Curr_Ind = 'Y'
AND Floor_ind = 'Y'
AND date(Process_Date) = Current_date
group by 1,2
) v1 
LEFT JOIN 
(select * from {self.my_dict['FLOOR VCML PHMY GRP MAP']} -- fdm_pharmacy_table
where rec_curr_ind = 'Y') v2
ON v1.vcml_id = v2.vcml_id AND v1.rec_Curr_Ind=v2.rec_Curr_Ind
WHERE v2.vcml_id IS NULL
)

SELECT vcml_id
,'IND' as Pharmacy_Group
,'TRUE' as Independent_Ind
,Current_Date as Rec_Effective_Date
,date(2039,12,31) as Rec_Expiration_Date
,'Y' as Rec_Curr_Ind
,Concat('ETL_JOB_INITIAL_CREATE_',format_date('%m%d%Y', current_date())) as Rec_Add_User
,Current_Timestamp as Rec_Add_TS
,Concat('ETL_JOB_INITIAL_CREATE_',format_date('%m%d%Y', current_date())) as Rec_Chg_User
,Current_Timestamp as Rec_Chg_TS
FROM pharmacy_staging;
"""
            flr_stg_query = f"""
delete from {self.my_dict['FLOOR STG TABLE']} where true;
INSERT INTO {self.my_dict['FLOOR STG TABLE']}
(VCML_ID, MAC_GPI_CD, MAC_GPPC_CD, DRUG_ID, Cap_amt, Floor_amt,Rec_Effective_Date, Rec_Expiration_Date, Rec_Curr_Ind, Rec_Add_User,
Rec_Add_TS, Rec_Chg_User, Rec_Chg_TS) 


with pharmacy_final_data as (
SELECT 
VCML_ID
,'1' AS key1
FROM {self.my_dict['FLOOR VCML PHMY GRP MAP']}
WHERE
Independent_Ind = 'TRUE'
AND Rec_Curr_Ind = 'Y'
AND Rec_Add_User = Concat('ETL_JOB_INITIAL_CREATE_',format_date('%m%d%Y', current_date()))
GROUP BY VCML_ID
),

MAC_1026 as (
SELECT
MAC_GPI_CD,
MAC_GPPC_CD,
MAC_COST_AMT,
MAC_NDC_LBLR_ID || MAC_NDC_PROD_CD || MAC_NDC_PKG_CD AS DRUG_ID,
'1' AS key2
FROM {self.my_dict['FLOOR BASE MAC LIST']} 
WHERE
MAC_LIST_ID = 'MAC1026'
AND  Valid_gppc = 'Y' AND MAC_EXPRN_DT =  date(2039,12,31)
)

SELECT
v1.VCML_ID
,v2.MAC_GPI_CD
,v2.MAC_GPPC_CD
,v2.DRUG_ID
,Cast('100000000.00000' AS numeric) AS cap_amt
,Cast(v2.MAC_COST_AMT AS numeric) AS floor_amt
,current_date() AS REC_EFFECTIVE_DATE
,date(2039,12,31) AS REC_EXPIRATION_DATE
,'Y' AS REC_CURR_IND
,'ETL_JOB_INITIAL_CREATE' AS REC_ADD_USER
,current_date AS REC_ADD_TS
,'ETL_JOB_INITIAL_CREATE' AS REC_CHG_USER
,current_date AS REC_CHG_TS
FROM
pharmacy_final_data v1
join 
MAC_1026 v2
ON
v1.key1=v2.key2 ;
"""
            flr_fin_query = f"""
merge into {self.my_dict['FLOOR FINAL TABLE']} t
using {self.my_dict['FLOOR STG TABLE']} s
on t.vcml_id = s.vcml_id
and t.mac_gpi_cd = s.mac_gpi_cd
and t.mac_gppc_cd = s.mac_gppc_cd
and t.drug_id = s.drug_id
and t.rec_curr_ind = s.rec_curr_ind
when not matched then insert row;
"""
            
            pharmacy_fin_res = client.query(pharmacy_fin_query).result()
            flr_stg_res = client.query(flr_stg_query).result()
            flr_fin_res = client.query(flr_fin_query).result()
        except:
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        print(f"Finished Price Override Process for {LOB}", end='\n')
        print("***********************************************************************", end='\n')

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main
    
def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=gms_irx_price_recommendation(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()