
### ==================================================
###
### Script Name: prc_cmk_gnrc_rejects
###
### Description: This job validates generic price overrides and populates
###              the GER_OPT_MAC_Price_Override_Rejects table with rejection reasons
###
###
### Version: 1.0
###
### Date: 14-Nov-2024
###
### Author: Hari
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
lob = 'all'
product = 'all'
process_name = 'core_data'
sub_process = 'override'

sub_process_name = "overrides_rejects"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)

class process_ger_opt_gnrc_rejects(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("ger_opt_gnrc_rejects processData ....")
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

            ## Step 1: Delete existing records from rejects table
            ## Step 2: Insert records with rejection reasons using UNION ALL pattern
            ## Step 3: Group and aggregate rejection reasons
            ## Step 4: Load new rejects into history table
            mydict = self.my_dict
            prc_runs.load_audit_prcs(f"{sub_process_name}_overrides_rejects", mydict)
            
            query = f"""
-- Step 0: Load OVERRIDE LND approved records into history table
INSERT INTO {self.my_dict["PRC ENR ALL OVD PRC LND HIST WR"]}
SELECT lnd.*,
prcs.process_gid AS process_gid,
CURRENT_TIMESTAMP() AS process_ts
FROM {self.my_dict["PRC STG V ALL OVD PRC LND RO"]} lnd
{prc_runs.upe.process_gid_join};


-- Step 1: Delete existing records from staging rejects table
TRUNCATE TABLE {self.my_dict["PRC STG ALL OVD REJ WR"]};

-- Insert rejected records with aggregated rejection reasons
INSERT INTO {self.my_dict["PRC STG ALL OVD REJ WR"]}
    (
      customer_id,
      vcml_id,
      mac_gpi_cd,
      mac_gppc_cd,
      drug_id,
      price_ovrd_cd,
      brnd_price_ovrd_amt,
      gnrc_price_ovrd_amt,
      price_ovrd_eff_dt,
      price_ovrd_exprn_dt,
      comments,
      rej_res,
      fle_nme,
      lob,
      process_gid
    )
SELECT
  lnd.customer_id,
  lnd.vcml_id,
  lnd.mac_gpi_cd,
  lnd.mac_gppc_cd,
  lnd.drug_id,
  lnd.price_ovrd_cd,
  lnd.brnd_price_ovrd_amt,
  lnd.gnrc_price_ovrd_amt,
  SAFE.PARSE_DATE('%m/%d/%Y', price_ovrd_eff_dt) AS price_ovrd_eff_dt,
  SAFE.PARSE_DATE('%m/%d/%Y', price_ovrd_exprn_dt) AS price_ovrd_exprn_dt,
  lnd.comments,
  ARRAY_TO_STRING(
    [
      -- Duplicate check
      CASE
        WHEN check_dup.concat_str IS NOT NULL THEN 'Duplicate record found'
        ELSE NULL
      END,
      -- Null VCML_ID check
      CASE
        WHEN lnd.vcml_id IS NULL THEN 'VCML_ID is NULL'
        ELSE NULL
      END,
      -- Null Customer_ID check
      CASE
        WHEN lnd.customer_id IS NULL THEN 'Customer_ID is NULL'
        ELSE NULL
      END,
      -- VCML_ID doesn't exist in reference table
      CASE
        WHEN vcml_ref.vcml_id IS NULL
          THEN 'VCML_ID doesnot exist in Vcml Ref table'
        ELSE NULL
      END,
      -- MAC_GPI_CD length validation
      CASE
        WHEN LENGTH(TRIM(lnd.mac_gpi_cd)) <> 14
          THEN 'MAC_GPI_CD LENGTH IS NOT EQUAL TO 14'
        ELSE NULL
      END,
      -- Drug_ID length validation
      CASE
        WHEN LENGTH(TRIM(lnd.drug_id)) <> 11
          THEN 'Drug_ID LENGTH IS NOT EQUAL TO 11'
        ELSE NULL
      END,
       -- MAC_GPPC_CD length validation
      CASE
        WHEN LENGTH(TRIM(lnd.mac_gppc_cd)) <> 8
          THEN 'MAC_GPPC_CD LENGTH IS NOT EQUAL TO 8'
        ELSE NULL
      END,
       -- Invalid date format validation
      CASE
        WHEN
          NOT REGEXP_CONTAINS(
            CAST(price_ovrd_eff_dt AS STRING),
            r'^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$')
          OR NOT REGEXP_CONTAINS(
            CAST(price_ovrd_exprn_dt AS STRING),
            r'^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$')
          THEN 'Invalid Date Format - Must be mm/dd/yyyy'
        ELSE NULL
      END
  ],
  ' | ') AS rej_res,
  lnd.fle_nme,
  lnd.lob,
  prcs.process_gid AS process_gid,
FROM {self.my_dict["PRC STG V ALL OVD PRC LND RO"]} lnd
LEFT JOIN
  (
    SELECT
      CONCAT(
        CAST(Customer_ID AS STRING),
        '|',
        CAST(VCML_ID AS STRING),
        '|',
        CAST(MAC_GPI_CD AS STRING),
        '|',
        CAST(MAC_GPPC_CD AS STRING),
        '|',
        CAST(Drug_ID AS STRING)) AS concat_str
    FROM {self.my_dict["PRC STG V ALL OVD PRC LND RO"]}
    GROUP BY customer_id, vcml_id, mac_gpi_cd, mac_gppc_cd, drug_id
    HAVING COUNT(*) > 1
  ) check_dup
  ON
    check_dup.concat_str = CONCAT(
      CAST(lnd.customer_id AS STRING),
      '|',
      CAST(lnd.vcml_id AS STRING),
      '|',
      CAST(lnd.mac_gpi_cd AS STRING),
      '|',
      CAST(lnd.mac_gppc_cd AS STRING),
      '|',
      CAST(lnd.drug_id AS STRING))
LEFT JOIN {self.my_dict["GMS ENRV VCML REF RO"]} vcml_ref
  ON
    vcml_ref.vcml_id = lnd.vcml_id
    AND lnd.vcml_id IS NOT NULL
    AND vcml_ref.rec_curr_ind = 'Y'
    AND lnd.vcml_id <> 'ALL'
{prc_runs.upe.process_gid_join};


-- Step 4: Load reject records into history table
INSERT INTO {self.my_dict["PRC ENR ALL OVD REJ HIST WR"]}
(
    customer_id,
    vcml_id,
    mac_gpi_cd,
    mac_gppc_cd,
    drug_id,
    price_ovrd_cd,
    brnd_price_ovrd_amt,
    gnrc_price_ovrd_amt,
    price_ovrd_eff_dt,
    price_ovrd_exprn_dt,
    comments,
    rej_res,
    fle_nme,
    lob,
    process_gid,
    process_ts
)
SELECT
    customer_id,
    vcml_id,
    mac_gpi_cd,
    mac_gppc_cd,
    drug_id,
    price_ovrd_cd,
    brnd_price_ovrd_amt,
    gnrc_price_ovrd_amt,
    price_ovrd_eff_dt,
    price_ovrd_exprn_dt,
    comments,
    rej_res,
    fle_nme,
    lob,
    process_gid,
    CURRENT_TIMESTAMP() AS process_ts
FROM {self.my_dict["PRC STG ALL OVD REJ RO"]};
            """.format(**mydict)

            print(query)
            query_job = client.query(query).result()
            prc_runs.update_audit_prcs(f"{sub_process_name}_overrides_rejects", mydict)
           
            print("Generic price override rejects processing completed successfully")

        except Exception as e:
            prc_runs.update_audit_prcs(f"{sub_process_name}_overrides_rejects", mydict)
           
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
    myProcessor=process_ger_opt_gnrc_rejects(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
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

