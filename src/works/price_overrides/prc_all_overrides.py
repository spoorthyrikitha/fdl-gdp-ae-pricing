
### ==================================================
###
### Script Name: prc_cmk_gnrc_overrides
###
### Description: This job processes generic price overrides and populates
###              the Price_Override table from staging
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

sc = SparkContext.getOrCreate()
from gms_prc_process_runs import GMSProcessRuns 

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

sub_process_name = "load_approved"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)

class process_ger_opt_gnrc_overrides(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("ger_opt_gnrc_overrides processData ....")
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

            ## Step 1: Delete all from staging table
            ## Step 2: Insert into staging with transformations and deduplication
            ## Step 3: Delete rejected records from staging
            ## Step 4: Insert from staging into final table
            mydict = self.my_dict
            prc_runs.load_audit_prcs(f"{sub_process_name}_override_load", mydict)
            query = f"""
-- Step 1: Delete all records from staging table
TRUNCATE TABLE {self.my_dict["PRC STG ALL PRC OVD WR"]};

-- Step 2: Insert into staging table with transformations
INSERT INTO {self.my_dict["PRC STG ALL PRC OVD WR"]}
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
    ovrd_stus_cd,
    rec_curr_ind,
    rec_add_user,
    rec_add_ts,
    rec_chg_user,
    rec_chg_ts,
    unique_gid,
    fle_nme,
    lob,
    process_gid
)
SELECT
    t.customer_id,
    t.vcml_id,
    t.mac_gpi_cd,
    t.mac_gppc_cd,
    t.new_drug_id as drug_id,
    t.price_ovrd_cd,
    t.brnd_price_ovrd_amt,
    t.gnrc_price_ovrd_amt,
    t.price_ovrd_eff_dt,
    t.price_ovrd_exprn_dt,
    t.comments,
    'A' as ovrd_stus_cd,
    'Y' AS rec_curr_ind,
    CONCAT('New_File_Traditional_', FORMAT_DATE('%Y-%m-%d', CURRENT_DATE())) AS rec_add_user,
    CURRENT_TIMESTAMP() AS rec_add_ts,
    CONCAT('New_File_Traditional_', FORMAT_DATE('%Y-%m-%d', CURRENT_DATE())) AS rec_chg_user,
    CURRENT_TIMESTAMP() AS rec_chg_ts,
    mx.max_gid + ROW_NUMBER() OVER (ORDER BY t.customer_id, t.vcml_id) AS unique_gid,
    t.fle_nme,
    t.lob,
    prcs.process_gid AS process_gid

FROM (
    SELECT DISTINCT
        BP.customer_id,
        BP.vcml_id,
        BP.mac_gpi_cd,
        BP.mac_gppc_cd,
        CASE 
            WHEN BP.drug_id LIKE '%***%' THEN '***********' 
            ELSE BP.drug_id 
        END AS new_drug_id,
        BP.price_ovrd_cd,
        BP.brnd_price_ovrd_amt,
        BP.gnrc_price_ovrd_amt,
        PARSE_DATE('%m/%d/%Y', BP.price_ovrd_eff_dt) AS price_ovrd_eff_dt,
        PARSE_DATE('%m/%d/%Y', BP.price_ovrd_exprn_dt) AS price_ovrd_exprn_dt,
        LTRIM(RTRIM(BP.comments)) AS comments,
        ROW_NUMBER() OVER (
            PARTITION BY 
                BP.customer_id, 
                BP.vcml_id, 
                BP.mac_gpi_cd, 
                BP.mac_gppc_cd, 
                CASE WHEN BP.drug_id LIKE '%***%' THEN '***********' ELSE BP.drug_id END,
                BP.price_ovrd_cd 
            ORDER BY BP.gnrc_price_ovrd_amt DESC
        ) AS RNK,
        BP.fle_nme,
        BP.lob
    FROM {self.my_dict["PRC STG V ALL OVD PRC LND RO"]} BP
    WHERE  CASE 
            WHEN BP.drug_id LIKE '%***%' THEN '***********' 
            ELSE BP.drug_id 
          END IN (
              SELECT drug_id 
              FROM {self.my_dict["GMS ENRV CURRENT PRICING RO"]}
          )
) t
CROSS JOIN (
    SELECT COALESCE(MAX(CAST(unique_gid AS INT64)), 0) AS max_gid 
    FROM {self.my_dict["PRC ENR ALL PRC OVD RO"]}
) mx
{prc_runs.upe.process_gid_join}
WHERE t.RNK = 1;

-- Step 3: Delete rejected records from staging
DELETE FROM {self.my_dict["PRC STG ALL PRC OVD WR"]}
WHERE  CONCAT(
    CAST(customer_id AS STRING), '|',
    CAST(vcml_id AS STRING), '|',
    CAST(mac_gpi_cd AS STRING), '|',
    CAST(mac_gppc_cd AS STRING), '|',
    CAST(drug_id AS STRING)
) IN (
    SELECT CONCAT(
        CAST(customer_id AS STRING), '|',
        CAST(vcml_id AS STRING), '|',
        CAST(mac_gpi_cd AS STRING), '|',
        CAST(mac_gppc_cd AS STRING), '|',
        CAST(drug_id AS STRING)
    )
    FROM {self.my_dict["PRC STG ALL OVD REJ RO"]}
);

--Terming of Override
MERGE {self.my_dict["PRC ENR ALL PRC OVD WR"]} ovd
USING {self.my_dict["PRC STG ALL PRC OVD RO"]}  stg_ovd
ON ovd.customer_id = stg_ovd.customer_id
AND ovd.vcml_id = stg_ovd.vcml_id
AND ovd.mac_gpi_cd = stg_ovd.mac_gpi_cd
AND ovd.mac_gppc_cd = stg_ovd.mac_gppc_cd
AND ovd.drug_id = stg_ovd.drug_id
AND ovd.price_ovrd_cd = stg_ovd.price_ovrd_cd
AND ovd.rec_curr_ind = 'Y'
AND ovd.ovrd_stus_cd='A'
AND ovd.gnrc_price_ovrd_amt = stg_ovd.gnrc_price_ovrd_amt
AND ovd.brnd_price_ovrd_amt = stg_ovd.brnd_price_ovrd_amt
AND ovd.price_ovrd_eff_dt = stg_ovd.price_ovrd_eff_dt
AND stg_ovd.price_ovrd_exprn_dt != '2039-12-31'
AND ovd.price_ovrd_exprn_dt = '2039-12-31'
WHEN MATCHED THEN
    UPDATE SET ovd.price_ovrd_exprn_dt = stg_ovd.price_ovrd_exprn_dt,
                ovd.rec_chg_user = 'OVERRIDE_TERM_process_gid_'|| stg_ovd.process_gid ,
                ovd.rec_chg_ts = stg_ovd.rec_chg_ts;    

                
--UDPATE EXISTING OVERRIDE RECORDS TO NEW OVERRIDE EFF DT -1
MERGE {self.my_dict["PRC ENR ALL PRC OVD WR"]} ovd
USING {self.my_dict["PRC STG ALL PRC OVD RO"]}  stg_ovd
ON ovd.customer_id = stg_ovd.customer_id
AND ovd.vcml_id = stg_ovd.vcml_id
AND ovd.mac_gpi_cd = stg_ovd.mac_gpi_cd
AND ovd.mac_gppc_cd = stg_ovd.mac_gppc_cd
AND ovd.drug_id = stg_ovd.drug_id
AND ovd.price_ovrd_cd = stg_ovd.price_ovrd_cd
AND ovd.rec_curr_ind = 'Y'
AND ovd.ovrd_stus_cd='A'
AND stg_ovd.price_ovrd_exprn_dt = '2039-12-31'
WHEN MATCHED THEN
    UPDATE SET ovd.price_ovrd_exprn_dt = stg_ovd.price_ovrd_eff_dt-1,
                ovd.rec_chg_user = 'OVERRIDE_UPDATE_process_gid_'|| stg_ovd.process_gid ,
                ovd.rec_chg_ts = stg_ovd.rec_chg_ts,
                ovd.rec_curr_ind = 'N';  


-- Step 4: Insert from staging into final table
INSERT INTO {self.my_dict["PRC ENR ALL PRC OVD WR"]}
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
    ovrd_stus_cd,
    rec_curr_ind,
    rec_add_user,
    rec_add_ts,
    rec_chg_user,
    rec_chg_ts,
    unique_gid,
    fle_nme,
    lob,
    process_gid
)
SELECT 
    a.customer_id,
    a.vcml_id,
    a.mac_gpi_cd,
    a.mac_gppc_cd,
    a.drug_id,
    a.price_ovrd_cd,
    CAST(a.brnd_price_ovrd_amt AS NUMERIC) as brnd_price_ovrd_amt ,
    CAST(a.gnrc_price_ovrd_amt AS NUMERIC) as gnrc_price_ovrd_amt ,
    a.price_ovrd_eff_dt,
    a.price_ovrd_exprn_dt,
    a.comments,
    a.ovrd_stus_cd,
    a.rec_curr_ind,
    a.rec_add_user,
    a.rec_add_ts,
    a.rec_chg_user,
    a.rec_chg_ts,
    mx.max_gid + ROW_NUMBER() OVER (ORDER BY a.customer_id, a.vcml_id) AS unique_gid,
    a.fle_nme,
    a.lob,
    a.process_gid
FROM {self.my_dict["PRC STG ALL PRC OVD RO"]} a
INNER JOIN {self.my_dict["GMS ENRV VCML REF RO"]} b
    ON b.vcml_id = a.vcml_id
CROSS JOIN (
    SELECT COALESCE(MAX(CAST(unique_gid AS INT64)), 0) AS max_gid 
    FROM {self.my_dict["PRC ENR ALL PRC OVD RO"]}
) mx
WHERE b.rec_curr_ind = 'Y';
            """.format(**mydict)

            print(query)
            query_job = client.query(query).result()

            print("Generic price override processing completed successfully")
            prc_runs.update_audit_prcs(f"{sub_process_name}_override_load", mydict)
        except Exception as e:
            prc_runs.update_audit_prcs(f"{sub_process_name}_override_load", mydict, e)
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
    myProcessor=process_ger_opt_gnrc_overrides(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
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




