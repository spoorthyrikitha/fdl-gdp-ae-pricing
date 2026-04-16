### =============================================
###
### Script Name: preprocess_gms_drug_prices
###
### Description: This job updates the NADAC, WAC and AWP prices for drugs
###
### Version: 1.0
###
### Date: 16-Dec-2024
###
### Author: Sayantan Bhaumik
###
### ==============================================

import os
import sys
from pyspark import SparkContext
sc = SparkContext.getOrCreate()

#import pandas as pd
#import numpy as np

#print(os.environ['HADOOP_HOME'])
#print(os.environ['SPARK_HOME'])
#print(os.environ['PYSPARK_SUBMIT_ARGS'])
#os.environ['PYTHONPATH']='/home/c109510/workStation/PyFrameWork/customModules:/usr/hdp/current/spark2-client/python/lib/py4j-0.10.4-src.zip:/usr/hdp/current/spark2-client/python/:'


import pyspark
import pandas as pd
pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth',5000)
pd.options.display.float_format = '{:.2f}'.format

if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
    #print("**** Use zip dataprocessing.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")
else:
    os.chdir("/home/sayantan_bhaumik/workStation/PyFrameWork/de-gms-pricing/src/works/truecost")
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
from gms_common_utility import GMSUtility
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
#spark.conf.set("spark.sql.crossJoin.enabled", "true")
#pd.reset_option('^display.', silent=True)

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
else:
    sys.path.insert(0, '../../works')
#     print("**** Use local dependency - ../../libs ****")
    
import flask 

if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
   # print("**** Use zip conf.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")

else:
    sys.path.insert(0, '../../conf/sndbx')
#     print("**** Use local dependency - ../../conf/sndbx ****")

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
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())

class preprocess(FDPAnalyzer):   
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

            client = bigquery.Client()
            
#             print("**********************************************************************")
#             print("***Checking if there are unique NADAC, WAC and AWP prices for drugs***")
#             query = f"""
# select max(drug_count) as max_drug_count
# from
# (
# select
# drug_prod_gid
# ,CHRG_BASIS_QLFR
# ,DRUG_ID_TYP_CD
# ,count(CHRG_AMT) as drug_count
# from
# {self.my_dict['FDM CNFV V DRG CHRG']} drug
# where
# UPPER(CHRG_UOM) = 'UNIT'
# AND Current_Date BETWEEN EFF_DT AND EXPRN_DT
# AND Current_Date BETWEEN SRC_EFF_DT AND SRC_EXPRN_DT
# AND LATEST_CHRG_AMT_IND = 'Y'
# AND ((upper(CHRG_BASIS_QLFR) = 'NADAC' and UPPER(PRICE_LIST_SRC_CD) = '6-115') OR (upper(CHRG_BASIS_QLFR) = 'WAC' and UPPER(PRICE_LIST_SRC_CD) = 'MEDISPAN') OR (upper(CHRG_BASIS_QLFR) = 'AWP' and UPPER(PRICE_LIST_SRC_CD) = 'MEDISPAN'))
# group by 1,2,3
# )
# ;
# """
#             print("**********************************************************************")
#             print(query)
#             query_job = client.query(query).result()
#             query_job_row = next(query_job)
#             if query_job_row.max_drug_count != 1:
#                 print("Issues found while checking for unique NADAC, WAC and AWP prices for drugs and therefore failing the process")
#                 return_from_main = "Issues found while checking for unique NADAC, WAC and AWP prices for drugs and therefore failing the process"
#             else:
#                 print("**********************************************************************")
#                 print("Unique NADAC, WAC and AWP prices for drugs found.So loading those prices")
#                 print("**********************************************************************")
            query = f"""
declare flag int64 default 0;            

begin

-- Pulling NADAC, WAC and AWP prices of all drugs.

truncate table {self.my_dict['GMS ENR PRC DRG CHRG']};
insert into {self.my_dict['GMS ENR PRC DRG CHRG']}
select
drug.drug_prod_gid
,drug.drug_id
,drug.gpi_cd
,drug.brnd_gnrc_cd
,chrg.CHRG_BASIS_QLFR
,chrg.DRUG_ID_TYP_CD
,chrg.CHRG_AMT
from
{self.my_dict['FDM CNFV V DRG DEN']} drug
left join {self.my_dict['FDM CNFV V DRG CHRG']} chrg
on drug.drug_prod_gid = chrg.drug_prod_gid
where
UPPER(chrg.CHRG_UOM) = 'UNIT'
AND Current_Date BETWEEN chrg.EFF_DT AND chrg.EXPRN_DT
AND Current_Date BETWEEN chrg.SRC_EFF_DT AND chrg.SRC_EXPRN_DT
AND chrg.LATEST_CHRG_AMT_IND = 'Y'
AND ((upper(chrg.CHRG_BASIS_QLFR) = 'NADAC' and UPPER(chrg.PRICE_LIST_SRC_CD) = '6-115') OR (upper(chrg.CHRG_BASIS_QLFR) = 'WAC' and UPPER(chrg.PRICE_LIST_SRC_CD) = 'MEDISPAN') OR (upper(chrg.CHRG_BASIS_QLFR) = 'AWP' and UPPER(chrg.PRICE_LIST_SRC_CD) = 'MEDISPAN'))
and chrg.DRUG_ID_TYP_CD not in ('DUMMY')
and current_date between drug.eff_dt and drug.exprn_dt
and chrg.drug_prod_gid is not null
;

-- Checking for multiple same price for same drug 

truncate table {self.my_dict['GMS ENR PRC MULTI DRG PRC']};
insert into {self.my_dict['GMS ENR PRC MULTI DRG PRC']}
select
dp.*
from {self.my_dict['GMS ENR PRC DRG CHRG']} dp
inner join
(select drug_prod_gid, CHRG_BASIS_QLFR from {self.my_dict['GMS ENR PRC DRG CHRG']} group by all having count(CHRG_AMT) > 1) mul
on dp.drug_prod_gid = mul.drug_prod_gid
and dp.CHRG_BASIS_QLFR = mul.CHRG_BASIS_QLFR
;


truncate table {self.my_dict['GMS ENR DRG PRC']};
insert into {self.my_dict['GMS ENR DRG PRC']}
with nwa_prices
as
(
select
drug_prod_gid
,drug_id
,gpi_cd
,brnd_gnrc_cd
,nadac as nadac_price
,wac as wac_price
,awp as awp_price
from
(
select
drug_prod_gid
,drug_id
,gpi_cd
,brnd_gnrc_cd
,CHRG_BASIS_QLFR
,approx_quantiles(CHRG_AMT,100)[offset(50)] as CHRG_AMT
from {self.my_dict['GMS ENR PRC DRG CHRG']}
group by all
)
pivot(sum(CHRG_AMT) for upper(CHRG_BASIS_QLFR) in ('NADAC','WAC','AWP'))
)
select
nwa.drug_prod_gid
,nwa.drug_id
,nwa.gpi_cd
,nwa.brnd_gnrc_cd
,case when ldd.drug_prod_gid is null then 0 else 1 end as ldd_flag
,nwa.nadac_price
,nwa.wac_price
,nwa.awp_price
from nwa_prices nwa
left join {self.my_dict['V FDM CNFV SPCLT DRG HST']} ldd
on nwa.drug_prod_gid = ldd.drug_prod_gid
and ldd.DISTRIBUTION_CD like 'LIMITED%'
and current_date between ldd.eff_dt and ldd.exprn_dt
;

-- If no inserts happened raise error

if @@row_count = 0
then
set flag = 1;
select 1/0;
end if;

-- Maintaining a separate table with original drug prices for general use


TRUNCATE TABLE `{self.my_dict['GDP ENT ENR PRC DRG PRCS']}`;

INSERT INTO `{self.my_dict['GDP ENT ENR PRC DRG PRCS']}`
SELECT DISTINCT
    gpi_cd,
    '***********' AS drug_id,
    brnd_gnrc_cd,
    PERCENTILE_CONT(nadac_price, 0.5) OVER (PARTITION BY gpi_cd, brnd_gnrc_cd) AS nadac_price,
    PERCENTILE_CONT(wac_price, 0.5) OVER (PARTITION BY gpi_cd, brnd_gnrc_cd) AS wac_price,
    PERCENTILE_CONT(awp_price, 0.5) OVER (PARTITION BY gpi_cd, brnd_gnrc_cd) AS awp_price
FROM `{self.my_dict['GMS ENR DRG PRC']}`

UNION ALL

SELECT DISTINCT
    gpi_cd,
    drug_id,
    brnd_gnrc_cd,
    nadac_price,
    wac_price,
    awp_price
FROM `{self.my_dict['GMS ENR DRG PRC']}`
;

-- Taking median at GPI level. Assigning prices as per hierarchy and availability with multiplication factor adjustment.
CREATE TEMP FUNCTION myLeast(x ARRAY<FLOAT64>) AS
((SELECT MIN(y) FROM UNNEST(x) AS y));

truncate table {self.my_dict['GMS ENR PRC ALL NWA DRG PRC']};
insert into {self.my_dict['GMS ENR PRC ALL NWA DRG PRC']}
with
ldd_flag as
(
select
gpi_cd
, '***********' as drug_id
, brnd_gnrc_cd
, max(ldd_flag) as ldd_flag
from {self.my_dict['GMS ENR DRG PRC']}
group by all
union all
select gpi_cd
, drug_id
, brnd_gnrc_cd
, ldd_flag
from {self.my_dict['GMS ENR DRG PRC']}
group by all
),
ldd_nwa as
(
select
nwa.gpi_cd
,nwa.drug_id
,nwa.brnd_gnrc_cd
,ldd.ldd_flag
,nwa.nadac_price
,nwa.wac_price
,nwa.awp_price
from `{self.my_dict['GDP ENT ENR PRC DRG PRCS']}` nwa
left join ldd_flag ldd
on nwa.gpi_cd = ldd.gpi_cd
and nwa.drug_id = ldd.drug_id
and nwa.brnd_gnrc_cd = ldd. brnd_gnrc_cd
),
adjusted_nwa_prices as
(
  select
  gpi_cd
  ,drug_id
  ,brnd_gnrc_cd
  ,ldd_flag
  ,nadac_price as nadac_orig
  ,wac_price as wac_orig
  ,awp_price as awp_orig
  ,1.02 * nadac_price as nadac_price
  ,1.02 * wac_price as wac_price
  ,case when ldd_flag = 1 then 0.9 * awp_price when brnd_gnrc_cd = 'BRND' then 0.85 * awp_price else 0.75 * awp_price end as awp_price
  from ldd_nwa
)
select
gpi_cd
,drug_id
,brnd_gnrc_cd
,safe_cast(case when ldd_flag = 1 then awp_price else safe_cast(round(myLeast([nadac_price,wac_price,awp_price]), 4) as numeric) end as numeric) as gms_drug_price,
case when ldd_flag = 1 then 'LDD_AWP'
when myLeast([nadac_price,wac_price,awp_price]) = nadac_price then 'NADAC'
when myLeast([nadac_price,wac_price,awp_price]) = wac_price then 'WAC'
when myLeast([nadac_price,wac_price,awp_price]) = awp_price then 'AWP'
else 'UNKNOWN' end as gms_drug_price_type
from
adjusted_nwa_prices
;

-- If no inserts happened raise error

if @@row_count = 0
then
set flag = 3;
select 1/0;
end if;

-- Deleting snapshot older that 15 days
delete from {self.my_dict['GMS ENR DRG PRC SNAP']}
where load_date = current_date() or load_date < current_date() - 15;
-- Inserting latest snapshot
insert into {self.my_dict['GMS ENR DRG PRC SNAP']}
select a.*, current_date() as load_date
from {self.my_dict['GMS ENR PRC ALL NWA DRG PRC']} a ;




-- If no inserts happened raise error
if @@row_count = 0
then
set flag = 2;
select 1/0;
end if;

exception when error then
if flag = 1
then
raise using message = "No records were inserted into table {self.my_dict['GMS ENR DRG PRC']}";
else
if flag = 2
then
raise using message = "No records were inserted into table {self.my_dict['GMS ENR DRG PRC SNAP']}";
else
if flag = 3
then
raise using message = "No records were inserted into table {self.my_dict['GMS ENR PRC ALL NWA DRG PRC']}";
else
raise using message = @@error.message || @@error.statement_text;
end if;
end if;
end if;
end;
    """
            print(query)
            query_job = client.query(query).result()
            print(query_job)
            print("***************************************************************************")
            print("**********************************************************************")
            print("Load completed successfully")

        except:
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=preprocess(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()