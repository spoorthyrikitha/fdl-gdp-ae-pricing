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
sc = SparkContext.getOrCreate()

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
            
            print("**********************************************************************")
#             print(f"self.my)
            query = f"""
DECLARE flag STRING DEFAULT 'no_error';

BEGIN

TRUNCATE TABLE `{self.my_dict['GMS ENR PRC UNIT COST LISTS STG WR']}`;

INSERT INTO `{self.my_dict['GMS ENR PRC UNIT COST LISTS STG WR']}`
SELECT
  row_number() OVER () AS row_num
  ,a.drug_unit_cost_list_gid
  , a.lvl1_acct_gid
  , a.mac_list_id
  , a.mac_gpi_cd
  , a.mac_gppc_cd
  , a.mac_ndc_lblr_id
  , a.mac_ndc_prod_cd
  , a.mac_ndc_pkg_cd
  , a.ucl_seq_nbr
  , a.src_chg_pgm_nm
  , a.src_chg_user_nm
  , TRIM(a.curr_ind) AS curr_ind
  , a.ucl_brnd_unt_cost_amt
  , a.ucl_gnrc_unt_cost_amt
  , a.ucl_mac_apeal_cd
  , a.mac_eff_dt
  , a.mac_exprn_dt
  , TRIM(a.ucl_stus_cd) AS ucl_stus_cd
  , a.rec_add_ts
  , a.rec_chg_ts
  , EXTRACT(DATE FROM a.src_add_ts) AS src_add_dt
  , a.src_chg_ts
  , a.rec_hist_gid
  , a.mac_ndc_lblr_id||a.mac_ndc_prod_cd||a.mac_ndc_pkg_cd AS drug_id
  , CASE WHEN a.mac_gppc_cd = '********' THEN 'Y'
      WHEN a.mac_gppc_cd = b.gnrc_drug_pkg_cd THEN 'Y'
      ELSE 'N'
    END AS valid_gppc
  , CASE WHEN b.gnrc_drug_pkg_cd = '?' THEN NULL
      ELSE b.gnrc_drug_pkg_cd
    END AS gnrc_drug_pkg_cd
  , DENSE_RANK() OVER (PARTITION BY a.mac_list_id, a.mac_gpi_cd, a.mac_gppc_cd, a.mac_ndc_lblr_id, a.mac_ndc_prod_cd, a.mac_ndc_pkg_cd ORDER BY a.mac_exprn_dt DESC) AS rnk

FROM
  `{self.my_dict['EDP DRUG UNIT COST LIST RO']}` a
LEFT OUTER JOIN
  `{self.my_dict['EDP DRUG DENORM RO']}` b
ON
  b.drug_id = a.mac_ndc_lblr_id||a.mac_ndc_prod_cd||a.mac_ndc_pkg_cd
WHERE
  TRIM(a.curr_ind) = 'Y'
  AND TRIM(a.UCL_STUS_CD) = 'A'
  AND a.mac_exprn_dt >= CURRENT_DATE-7
;


TRUNCATE TABLE `{self.my_dict['GMS ENR PRC UNIT COST LISTS WR']}`;
INSERT INTO `{self.my_dict['GMS ENR PRC UNIT COST LISTS WR']}`
with t1 as(
select min(row_num) as min_row_num, a.mac_list_id, a.mac_gpi_cd, a.mac_gppc_cd, a.drug_id, a.ucl_brnd_unt_cost_amt, a.ucl_gnrc_unt_cost_amt, a.ucl_mac_apeal_cd, a.mac_eff_dt, a.mac_exprn_dt 
from `{self.my_dict['GMS ENR PRC UNIT COST LISTS STG RO']}` a
group by all 
)
select stg.* except(row_num) from `{self.my_dict['GMS ENR PRC UNIT COST LISTS STG RO']}` stg
inner join t1 on 
stg.row_num=t1.min_row_num;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_unit_cost_list';
SELECT 1/0;
END IF;


TRUNCATE TABLE `{self.my_dict['GDP STG PRC MAC HST STG']}`;

INSERT INTO `{self.my_dict['GDP STG PRC MAC HST STG']}`
SELECT
  ROW_NUMBER() OVER () AS row_num,
  a.drug_mac_hist_gid,
  a.lvl1_acct_gid,
  a.mac_list_id,
  a.mac_gpi_cd,
  a.mac_gppc_cd,
  a.mac_ndc_lblr_id,
  a.mac_ndc_prod_cd,
  a.mac_ndc_pkg_cd,
  a.mac_seq_nbr,
  a.chg_pgm_nm,
  a.chg_user_nm,
  TRIM(a.curr_ind) AS curr_ind,
  a.mac_cost_amt,
  a.mac_eff_dt,
  a.mac_exprn_dt,
  TRIM(a.mac_stus_cd) AS mac_stus_cd,
  a.rec_add_ts,
  a.rec_chg_ts,
  a.src_add_dt,
  a.src_chg_ts,
  a.rec_hist_gid,
  a.mac_ndc_lblr_id || a.mac_ndc_prod_cd || a.mac_ndc_pkg_cd AS drug_id,
  CASE
    WHEN a.mac_gppc_cd = '********' THEN 'Y'
    WHEN a.mac_gppc_cd = b.gnrc_drug_pkg_cd THEN 'Y'
    ELSE 'N'
  END AS valid_gppc,
  CASE
    WHEN b.gnrc_drug_pkg_cd = '?' THEN NULL
    ELSE b.gnrc_drug_pkg_cd
  END AS gnrc_drug_pkg_cd,
  DENSE_RANK() OVER (
    PARTITION BY a.mac_list_id, a.mac_gpi_cd, a.mac_gppc_cd, a.mac_ndc_lblr_id, a.mac_ndc_prod_cd, a.mac_ndc_pkg_cd
    ORDER BY a.mac_exprn_dt DESC
  ) AS rnk
FROM `{self.my_dict['FDL CNFV V DRG MAC HST RO']}` AS a
LEFT OUTER JOIN `{self.my_dict['EDP DRUG DENORM RO']}` AS b
  ON b.drug_id = a.mac_ndc_lblr_id || a.mac_ndc_prod_cd || a.mac_ndc_pkg_cd
WHERE
  -- TRIM(a.curr_ind) = 'Y'
  TRIM(a.mac_stus_cd) = 'A'
  AND a.mac_exprn_dt >= CURRENT_DATE() - 7;


TRUNCATE TABLE `{self.my_dict['GDP ENR PC MAC HST WR']}`;

INSERT INTO `{self.my_dict['GDP ENR PC MAC HST WR']}`
WITH t1 AS (
  SELECT
    MIN(row_num) AS min_row_num,
    a.mac_list_id,
    a.mac_gpi_cd,
    a.mac_gppc_cd,
    a.drug_id,
    a.mac_cost_amt,
    a.mac_eff_dt,
    a.mac_exprn_dt
  FROM `{self.my_dict['GDP STG PRC MAC HST STG']}` AS a
  GROUP BY ALL
)
SELECT
  stg.* EXCEPT (row_num)
FROM `{self.my_dict['GDP STG PRC MAC HST STG']}` AS stg
INNER JOIN t1
  ON stg.row_num = t1.min_row_num;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_mac_hist';
SELECT 1/0;
END IF;

-- ####################
-- TRU Pricing
-- ####################

-- populate the Current pricing table with latest records

TRUNCATE TABLE `{self.my_dict['GMS ENR PRC TRU CURRENT PRICING WR']}`;
-- TRU prices from Unit Cost Lists table
INSERT INTO `{self.my_dict['GMS ENR PRC TRU CURRENT PRICING WR']}`
SELECT
  mac_list_id
  , mac_gpi_cd
  , mac_gppc_cd
  , mac_ndc_lblr_id
  , mac_ndc_prod_cd
  , mac_ndc_pkg_cd
  , drug_id
  , ucl_seq_nbr
  , src_chg_pgm_nm AS chg_pgm_nm
  , src_chg_user_nm AS chg_user_nm
  , curr_ind
  , ucl_brnd_unt_cost_amt
  , ucl_gnrc_unt_cost_amt
  , ucl_mac_apeal_cd
  , mac_eff_dt
  , mac_exprn_dt
  , ucl_stus_cd
  , rec_add_ts
  , rec_chg_ts
  , src_add_dt
  , src_chg_ts
  , valid_gppc
FROM
  `{self.my_dict['GMS ENR PRC UNIT COST LISTS RO']}`
WHERE
  rnk = 1
  AND mac_list_id IN (
    SELECT mac_list_id FROM `{self.my_dict['GMS CMK TRU MAC LISTS RO']}`
  )
;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_tru_current_pricing';
SELECT 1/0;
END IF;

-- MAC prices from Base MAC Lists table
INSERT INTO `{self.my_dict['GMS ENR PRC TRU CURRENT PRICING WR']}`
SELECT
  mac_list_id
  , mac_gpi_cd
  , mac_gppc_cd
  , mac_ndc_lblr_id
  , mac_ndc_prod_cd
  , mac_ndc_pkg_cd
  , drug_id
  , mac_seq_nbr AS ucl_seq_nbr
  , chg_pgm_nm
  , chg_user_nm
  , curr_ind
  , NULL AS ucl_brnd_unt_cost_amt
  , mac_cost_amt AS ucl_gnrc_unt_cost_amt
  , 'Y' AS ucl_mac_apeal_cd
  , mac_eff_dt
  , mac_exprn_dt
  , mac_stus_cd AS ucl_stus_cd
  , rec_add_ts
  , rec_chg_ts
  , src_add_dt
  , src_chg_ts
  , valid_gppc
FROM
  `{self.my_dict['GMS ENR PRC BASE MAC LISTS RO']}`
WHERE
  mac_list_id IN (
    SELECT mac_list_id FROM `{self.my_dict['GMS CMK TRU MAC LISTS RO']}`
  )
;


-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_mac_tru_current_pricing';
SELECT 1/0;
END IF;


-- Deleting snapshot older that 15 days

DELETE FROM `{self.my_dict['GMS ENR PRC TRU CURRENT PRICING SNP WR']}`
WHERE load_date = CURRENT_DATE() OR load_date < CURRENT_DATE() - 15;

-- Inserting latest snapshot

INSERT INTO `{self.my_dict['GMS ENR PRC TRU CURRENT PRICING SNP WR']}`
SELECT a.*, CURRENT_DATE() AS load_date
FROM {self.my_dict['GMS ENR PRC TRU CURRENT PRICING RO']} a ;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_tru_current_pricing_snapshot';
SELECT 1/0;
END IF;


-- ####################
-- UCL Pricing
-- ####################

-- Populate UCL (Brand strategy) data into UCL current pricing table

TRUNCATE TABLE `{self.my_dict['GMS ENR PRC UCL CURRENT PRICING WR']}`;
-- UCL prices from Unit Cost Lists table
INSERT INTO `{self.my_dict['GMS ENR PRC UCL CURRENT PRICING WR']}`
SELECT
  mac_list_id
  , mac_gpi_cd
  , mac_gppc_cd
  , mac_ndc_lblr_id
  , mac_ndc_prod_cd
  , mac_ndc_pkg_cd
  , drug_id
  , ucl_seq_nbr
  , src_chg_pgm_nm AS chg_pgm_nm
  , src_chg_user_nm AS chg_user_nm
  , curr_ind
  , ucl_brnd_unt_cost_amt
  , ucl_gnrc_unt_cost_amt
  , ucl_mac_apeal_cd
  , mac_eff_dt
  , mac_exprn_dt
  , ucl_stus_cd
  , rec_add_ts
  , rec_chg_ts
  , src_add_dt
  , src_chg_ts
  , valid_gppc
FROM
  `{self.my_dict['GMS ENR PRC UNIT COST LISTS RO']}`
WHERE
  rnk = 1
  AND mac_list_id IN (
    SELECT mac_list_id FROM `{self.my_dict['GMS CMK UCL MAC LISTS RO']}`
  )
;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_ucl_current_pricing';
SELECT 1/0;
END IF;


-- MAC prices from Base MAC Lists table
INSERT INTO `{self.my_dict['GMS ENR PRC UCL CURRENT PRICING WR']}`
SELECT
  mac_list_id
  , mac_gpi_cd
  , mac_gppc_cd
  , mac_ndc_lblr_id
  , mac_ndc_prod_cd
  , mac_ndc_pkg_cd
  , drug_id
  , mac_seq_nbr AS ucl_seq_nbr
  , chg_pgm_nm
  , chg_user_nm
  , curr_ind
  , NULL AS ucl_brnd_unt_cost_amt
  , mac_cost_amt AS ucl_gnrc_unt_cost_amt
  , 'Y' AS ucl_mac_apeal_cd
  , mac_eff_dt
  , mac_exprn_dt
  , mac_stus_cd AS ucl_stus_cd
  , rec_add_ts
  , rec_chg_ts
  , src_add_dt
  , src_chg_ts
  , valid_gppc
FROM
  `{self.my_dict['GMS ENR PRC BASE MAC LISTS RO']}`
WHERE
  mac_list_id IN (
    SELECT mac_list_id FROM `{self.my_dict['GMS CMK UCL MAC LISTS RO']}`
  )
;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_mac_ucl_current_pricing';
SELECT 1/0;
END IF;


-- Deleting snapshot older that 15 days

DELETE FROM `{self.my_dict['GMS ENR PRC UCL CURRENT PRICING SNP WR']}`
WHERE load_date = CURRENT_DATE() OR load_date < CURRENT_DATE() - 15;

-- Inserting latest snapshot

INSERT INTO `{self.my_dict['GMS ENR PRC UCL CURRENT PRICING SNP WR']}`
SELECT a.*, CURRENT_DATE() AS load_date
FROM {self.my_dict['GMS ENR PRC UCL CURRENT PRICING RO']} a ;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_ucl_current_pricing_snapshot';
SELECT 1/0;
END IF;


EXCEPTION WHEN ERROR THEN
IF flag = 'no_insert_unit_cost_list'
THEN
RAISE USING MESSAGE = "No records were inserted into table {self.my_dict['GMS ENR PRC UNIT COST LISTS WR']}";
ELSEIF flag = 'no_insert_mac_hist'
THEN
RAISE USING MESSAGE = "No MAC history records were inserted into table {self.my_dict['GDP ENR PC MAC HST WR']}";
ELSEIF flag = 'no_insert_tru_current_pricing'
THEN
RAISE USING MESSAGE = "No TRU pricing records were inserted into table {self.my_dict['GMS ENR PRC TRU CURRENT PRICING WR']}";
ELSEIF flag = 'no_insert_mac_tru_current_pricing'
THEN
RAISE USING MESSAGE = "No MAC pricing records were inserted into table {self.my_dict['GMS ENR PRC TRU CURRENT PRICING WR']}";
ELSEIF flag = 'no_insert_tru_current_pricing_snapshot'
THEN
RAISE USING MESSAGE = "No snapshot records were inserted into table {self.my_dict['GMS ENR PRC TRU CURRENT PRICING SNP WR']}";
ELSEIF flag = 'no_insert_ucl_current_pricing'
THEN
RAISE USING MESSAGE = "No UCL pricing records were inserted into table {self.my_dict['GMS ENR PRC UCL CURRENT PRICING WR']}";
ELSEIF flag = 'no_insert_mac_ucl_current_pricing'
THEN
RAISE USING MESSAGE = "No MAC pricing records were inserted into table {self.my_dict['GMS ENR PRC UCL CURRENT PRICING WR']}";
ELSEIF flag = 'no_insert_ucl_current_pricing_snapshot'
THEN
RAISE USING MESSAGE = "No snapshot records were inserted into table {self.my_dict['GMS ENR PRC UCL CURRENT PRICING SNP WR']}";
ELSE
RAISE USING MESSAGE = @@error.message || @@error.statement_text;
END IF;


END;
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