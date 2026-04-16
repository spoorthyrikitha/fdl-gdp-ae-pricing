### =============================================
###
### Script Name: pre_process_prc_unit_cost_lists.py
###
### Description: This job updates the pricing table with current active records for Unit Cost Lists
###
### Version: 1.0
###
### Date: 28-Jun-2025
###
### Author: Nagaraj Pethe
###
### ==============================================

import os
import sys
from pyspark import SparkContext
from gms_prc_process_runs import GMSProcessRuns
sc = SparkContext.getOrCreate()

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
    os.chdir("/home/nagaraj_pethe/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/base_pricing")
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
    
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())

lob = 'all'
product = 'all'
process_name = 'core_data'
sub_process = 'base_pricing'

sub_process_name = sub_process.upper()
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)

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
            
            print("**********************************************************************")
#             print(f"self.my)
            query = f"""
DECLARE flag STRING DEFAULT 'no_error';

BEGIN

TRUNCATE TABLE `{self.my_dict['GDP STG ALL PRC MAC COST LIST WR']}`;

INSERT INTO `{self.my_dict['GDP STG ALL PRC MAC COST LIST WR']}`
SELECT * FROM (
SELECT DISTINCT
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  mac_ndc_lblr_id,
  mac_ndc_prod_cd,
  mac_ndc_pkg_cd,
  drug_id,
  ucl_seq_nbr AS seq_nbr,
  src_chg_pgm_nm,
  src_chg_user_nm,
  a.curr_ind,
  ucl_brnd_unt_cost_amt AS brnd_unt_cost_amt,
  ucl_gnrc_unt_cost_amt AS gnrc_unt_cost_amt,
  ucl_mac_apeal_cd AS mac_apeal_cd,
  mac_eff_dt,
  mac_exprn_dt,
  ucl_stus_cd AS stus_cd,
  a.rec_add_ts,
  a.rec_chg_ts,
  EXTRACT(DATE FROM src_add_ts) as src_add_dt,
  src_chg_ts,
  valid_gppc,
  gnrc_drug_pkg_cd,
  mac_prefix,
  rnk,
  a.process_gid,
  COALESCE(mstr_clnt_lst.client_segment, CAST(NULL AS STRING)) AS client_segment,
  COALESCE(mstr_clnt_lst.lob, CAST(NULL AS STRING)) AS lob
FROM
  `{self.my_dict['GDP STG ALL UNIT COST LISTS STG RO']}` a
LEFT JOIN {self.my_dict["GDP ENRV VCML REF RO"]} vcml_ref
ON vcml_ref.vcml_id = a.mac_list_id
AND vcml_ref.rec_curr_ind = 'Y'
LEFT JOIN (SELECT DISTINCT customer_id, client_segment, lob FROM {self.my_dict["GDP ENRV PRC MSTR CLNT LIST"]}) mstr_clnt_lst
ON mstr_clnt_lst.customer_id = vcml_ref.customer_id
)
WHERE mac_exprn_dt >= CURRENT_DATE OR rnk < 3
;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_from_stg_unit_cost_list';
SELECT 1/0;
END IF;


INSERT INTO `{self.my_dict['GDP STG ALL PRC MAC COST LIST WR']}`
SELECT * FROM (
SELECT DISTINCT
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  mac_ndc_lblr_id,
  mac_ndc_prod_cd,
  mac_ndc_pkg_cd,
  drug_id,
  mac_seq_nbr AS seq_nbr,
  chg_pgm_nm AS src_chg_pgm_nm,
  chg_user_nm AS src_chg_user_nm,
  a.curr_ind,
  CAST(NULL AS NUMERIC ) AS brnd_unt_cost_amt,
  mac_cost_amt AS gnrc_unt_cost_amt,
  'Y' AS mac_apeal_cd,
  mac_eff_dt,
  mac_exprn_dt,
  mac_stus_cd AS stus_cd,
  a.rec_add_ts,
  a.rec_chg_ts,
  src_add_dt,
  src_chg_ts,
  valid_gppc,
  gnrc_drug_pkg_cd,
  mac_prefix,
  rnk,
  a.process_gid,
  COALESCE(mstr_clnt_lst.client_segment, CAST(NULL AS STRING)) AS client_segment,
  COALESCE(mstr_clnt_lst.lob, CAST(NULL AS STRING)) AS lob
FROM
  `{self.my_dict['GDP STG ALL PRC MAC HST STG RO']}` a
LEFT JOIN {self.my_dict["GDP ENRV VCML REF RO"]} vcml_ref
ON vcml_ref.vcml_id = a.mac_list_id
AND vcml_ref.rec_curr_ind = 'Y'
LEFT JOIN (SELECT DISTINCT customer_id, client_segment, lob FROM {self.my_dict["GDP ENRV PRC MSTR CLNT LIST"]}) mstr_clnt_lst
ON mstr_clnt_lst.customer_id = vcml_ref.customer_id 
)
WHERE mac_exprn_dt >= CURRENT_DATE OR rnk < 3
;
-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_from_stg_mac_hist';
SELECT 1/0;
END IF;


TRUNCATE TABLE `{self.my_dict['GDP ENR ALL PRC MAC COST LIST WR']}`;

INSERT INTO `{self.my_dict['GDP ENR ALL PRC MAC COST LIST WR']}`
SELECT * FROM `{self.my_dict['GDP STG ALL PRC MAC COST LIST RO']}` WHERE rnk=1;


-- Deleting snapshot older that 15 days

DELETE FROM `{self.my_dict['GDP ENR ALL PRC MAC COST LIST SNP WR']}`
WHERE load_date = CURRENT_DATE() OR load_date < CURRENT_DATE() - 15;

-- Inserting latest snapshot

INSERT INTO `{self.my_dict['GDP ENR ALL PRC MAC COST LIST SNP WR']}`
SELECT a.*, CURRENT_DATE() AS load_date
FROM {self.my_dict['GDP ENR ALL PRC MAC COST LIST RO']} a ;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_into_snapshot';
SELECT 1/0;
END IF;


EXCEPTION WHEN ERROR THEN
IF flag = 'no_insert_from_stg_unit_cost_list'
THEN
RAISE USING MESSAGE = "No Unit Cost List records were inserted into table {self.my_dict['GDP ENR ALL PRC MAC COST LIST WR']} from stage table {self.my_dict['GDP STG ALL UNIT COST LISTS STG RO']}";
ELSEIF flag = 'no_insert_from_stg_mac_hist'
THEN
RAISE USING MESSAGE = "No MAC history records were inserted into table {self.my_dict['GDP ENR ALL PRC MAC COST LIST WR']} from stage table {self.my_dict['GDP STG ALL PRC MAC HST STG RO']}";
ELSEIF flag = 'no_insert_into_snapshot'
THEN
RAISE USING MESSAGE = "No Snapshot records were inserted into table {self.my_dict['GDP ENR ALL PRC MAC COST LIST SNP WR']} ";
ELSE
RAISE USING MESSAGE = @@error.message || @@error.statement_text;

END IF;


END;
    """.format(**self.my_dict)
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