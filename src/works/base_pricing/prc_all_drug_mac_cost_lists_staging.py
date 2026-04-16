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

TRUNCATE TABLE `{self.my_dict['GDP STG ALL UNIT COST LISTS STG WR']}`;

CREATE TEMP TABLE temp_v_drug_unit_cost_list_stg as
SELECT
  row_number() OVER () AS row_num
  , a.mac_list_id
  , a.mac_gpi_cd
  , a.mac_gppc_cd
  , a.mac_ndc_lblr_id
  , a.mac_ndc_prod_cd
  , a.mac_ndc_pkg_cd
  , a.mac_ndc_lblr_id || a.mac_ndc_prod_cd || a.mac_ndc_pkg_cd AS drug_id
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
  , a.src_add_ts
  , a.src_chg_ts
  , CASE WHEN a.mac_gppc_cd = '********' THEN 'Y'
      WHEN a.mac_gppc_cd = b.gnrc_drug_pkg_cd THEN 'Y'
      ELSE 'N'
    END AS valid_gppc
  , CASE WHEN b.gnrc_drug_pkg_cd = '?' THEN NULL
      ELSE b.gnrc_drug_pkg_cd
    END AS gnrc_drug_pkg_cd
  , SUBSTRING(a.mac_list_id, 1, 3) AS mac_prefix
  , prcs.process_gid AS process_gid
  , DENSE_RANK() OVER (PARTITION BY a.mac_list_id, a.mac_gpi_cd, a.mac_gppc_cd, a.mac_ndc_lblr_id, a.mac_ndc_prod_cd, a.mac_ndc_pkg_cd ORDER BY a.mac_exprn_dt DESC) AS rnk

FROM
  `{self.my_dict['EDP DRUG UNIT COST LIST RO']}` a
LEFT OUTER JOIN
  `{self.my_dict['EDP DRUG DENORM RO']}` b
ON
  b.drug_id = a.mac_ndc_lblr_id||a.mac_ndc_prod_cd||a.mac_ndc_pkg_cd
{prc_runs.upe.process_gid_join}
WHERE
  TRIM(a.curr_ind) = 'Y'
  AND TRIM(a.UCL_STUS_CD) = 'A'
  AND a.mac_exprn_dt >= CURRENT_DATE-7
;

CREATE TEMP TABLE temp_v_drug_unit_cost_list_stg_qc_failed AS
WITH t1 AS (
 SELECT
   mac_list_id,
   mac_gpi_cd,
   mac_gppc_cd,
   drug_id,
   MIN(ucl_seq_nbr) AS min_ucl_seq_nbr,
   mac_exprn_dt
 FROM temp_v_drug_unit_cost_list_stg
 GROUP BY ALL
 HAVING COUNT(*)>1
),
t2 AS (
 SELECT
   mac_list_id,
   mac_gpi_cd,
   mac_gppc_cd,
   drug_id,
   MIN(ucl_seq_nbr) AS min_ucl_seq_nbr,
   mac_eff_dt
 FROM temp_v_drug_unit_cost_list_stg
 GROUP BY ALL
 HAVING COUNT(*)>1
),
t3 as (
SELECT
   mac_list_id,
   mac_gpi_cd,
   mac_gppc_cd,
   drug_id,
   ucl_seq_nbr,
   MAX(row_num) as max_row_num
 FROM temp_v_drug_unit_cost_list_stg
 GROUP BY ALL
 HAVING COUNT(*)>1

)

SELECT
  main.row_num,
  main.mac_list_id,
  main.mac_gpi_cd,
  main.mac_gppc_cd,
  main.drug_id,
  main.ucl_seq_nbr,
  CASE 
    WHEN t3.mac_list_id IS NOT NULL THEN 'EXACT Duplicate record'
    WHEN t1.mac_list_id IS NOT NULL OR t2.mac_list_id IS NOT NULL THEN 'Improper Record'
  END as qc_failed_reason
FROM temp_v_drug_unit_cost_list_stg main
LEFT JOIN t1 ON
  main.mac_list_id=t1.mac_list_id AND
  main.mac_gpi_cd=t1.mac_gpi_cd AND
  main.mac_gppc_cd=t1.mac_gppc_cd AND
  main.drug_id=t1.drug_id AND
  main.mac_exprn_dt=t1.mac_exprn_dt AND
  main.ucl_seq_nbr>t1.min_ucl_seq_nbr
LEFT JOIN t2 ON
  main.mac_list_id=t2.mac_list_id AND
  main.mac_gpi_cd=t2.mac_gpi_cd AND
  main.mac_gppc_cd=t2.mac_gppc_cd AND
  main.drug_id=t2.drug_id AND
  main.mac_eff_dt=t2.mac_eff_dt AND
  main.ucl_seq_nbr>t2.min_ucl_seq_nbr
LEFT JOIN t3 ON
  main.mac_list_id=t3.mac_list_id AND
  main.mac_gpi_cd=t3.mac_gpi_cd AND
  main.mac_gppc_cd=t3.mac_gppc_cd AND
  main.drug_id=t3.drug_id AND
  main.ucl_seq_nbr=t3.ucl_seq_nbr AND
  main.row_num< t3.max_row_num
WHERE
  t1.mac_list_id IS NOT NULL  OR t2.mac_list_id IS NOT NULL or t3.mac_list_id IS NOT NULL
;

DELETE FROM temp_v_drug_unit_cost_list_stg
WHERE STRUCT(row_num,mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, ucl_seq_nbr) IN (
SELECT STRUCT(row_num,mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id , ucl_seq_nbr) FROM temp_v_drug_unit_cost_list_stg_qc_failed
WHERE qc_failed_reason = 'EXACT Duplicate record'
);


DELETE FROM temp_v_drug_unit_cost_list_stg
WHERE STRUCT(mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, ucl_seq_nbr) IN (
SELECT STRUCT(mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id , ucl_seq_nbr) FROM temp_v_drug_unit_cost_list_stg_qc_failed 
WHERE qc_failed_reason = 'Improper Record'
);


INSERT INTO `{self.my_dict['GDP STG ALL UNIT COST LISTS STG WR']}`
SELECT * FROM temp_v_drug_unit_cost_list_stg
;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_unit_cost_list';
SELECT 1/0;
END IF;


CREATE TEMP TABLE temp_v_drug_mac_hist_stg as 
SELECT
  ROW_NUMBER() OVER () AS row_num,
  a.mac_list_id,
  a.mac_gpi_cd,
  a.mac_gppc_cd,
  a.mac_ndc_lblr_id,
  a.mac_ndc_prod_cd,
  a.mac_ndc_pkg_cd,
  a.mac_ndc_lblr_id || a.mac_ndc_prod_cd || a.mac_ndc_pkg_cd AS drug_id,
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
  CASE
    WHEN a.mac_gppc_cd = '********' THEN 'Y'
    WHEN a.mac_gppc_cd = b.gnrc_drug_pkg_cd THEN 'Y'
    ELSE 'N'
  END AS valid_gppc,
  CASE
    WHEN b.gnrc_drug_pkg_cd = '?' THEN NULL
    ELSE b.gnrc_drug_pkg_cd
  END AS gnrc_drug_pkg_cd,
  SUBSTRING(a.mac_list_id, 1, 3) AS mac_prefix,
  prcs.process_gid AS process_gid,
  DENSE_RANK() OVER (
    PARTITION BY a.mac_list_id, a.mac_gpi_cd, a.mac_gppc_cd, a.mac_ndc_lblr_id, a.mac_ndc_prod_cd, a.mac_ndc_pkg_cd
    ORDER BY a.mac_exprn_dt DESC
  ) AS rnk
FROM `{self.my_dict['FDL CNFV V DRG MAC HST RO']}` AS a
LEFT OUTER JOIN `{self.my_dict['EDP DRUG DENORM RO']}` AS b
  ON b.drug_id = a.mac_ndc_lblr_id || a.mac_ndc_prod_cd || a.mac_ndc_pkg_cd
{prc_runs.upe.process_gid_join}
WHERE
  -- TRIM(a.curr_ind) = 'Y'
  TRIM(a.mac_stus_cd) = 'A'
  AND a.mac_exprn_dt >= CURRENT_DATE() - 7;

  
CREATE TEMP TABLE temp_v_drug_mac_hist_qc_failed AS
WITH t1 AS (
 SELECT 
      mac_list_id,
      mac_gpi_cd, 
      mac_gppc_cd,
      drug_id,
      MIN(mac_seq_nbr) AS min_mac_seq_nbr,
      mac_exprn_dt
    FROM temp_v_drug_mac_hist_stg
    GROUP BY ALL
    HAVING COUNT(*)>1

),
t2 AS (
  SELECT 
      mac_list_id,
      mac_gpi_cd, 
      mac_gppc_cd,
      drug_id,
      MIN(mac_seq_nbr) AS min_mac_seq_nbr,
      mac_eff_dt
    FROM temp_v_drug_mac_hist_stg
    GROUP BY ALL
    HAVING COUNT(*)>1
),
t3 AS (
  SELECT 
      mac_list_id,
      mac_gpi_cd, 
      mac_gppc_cd,
      drug_id,
      mac_seq_nbr,
      MAX(row_num) AS max_row_num
    FROM temp_v_drug_mac_hist_stg
    GROUP BY ALL
    HAVING COUNT(*)>1
)
SELECT
    main.row_num,
    main.mac_list_id,
    main.mac_gpi_cd,
    main.mac_gppc_cd,
    main.drug_id,
    main.mac_seq_nbr,
    CASE 
        WHEN t3.mac_list_id IS NOT NULL THEN 'EXACT Duplicate record'
        WHEN t1.mac_list_id IS NOT NULL OR t2.mac_list_id IS NOT NULL THEN 'Improper Record'
    END as qc_failed_reason
FROM temp_v_drug_mac_hist_stg main
LEFT JOIN t1 ON 
    main.mac_list_id=t1.mac_list_id AND
    main.mac_gpi_cd=t1.mac_gpi_cd AND
    main.mac_gppc_cd=t1.mac_gppc_cd AND
    main.drug_id=t1.drug_id AND
    main.mac_exprn_dt=t1.mac_exprn_dt AND
    main.mac_seq_nbr>t1.min_mac_seq_nbr
LEFT JOIN t2 ON 
    main.mac_list_id=t2.mac_list_id AND
    main.mac_gpi_cd=t2.mac_gpi_cd AND
    main.mac_gppc_cd=t2.mac_gppc_cd AND
    main.drug_id=t2.drug_id AND
    main.mac_eff_dt=t2.mac_eff_dt AND
    main.mac_seq_nbr>t2.min_mac_seq_nbr
LEFT JOIN t3 ON 
    main.mac_list_id=t3.mac_list_id AND
    main.mac_gpi_cd=t3.mac_gpi_cd AND
    main.mac_gppc_cd=t3.mac_gppc_cd AND
    main.drug_id=t3.drug_id AND
    main.mac_seq_nbr=t3.mac_seq_nbr AND
    main.row_num< t3.max_row_num
WHERE 
    t1.mac_list_id IS NOT NULL  OR t2.mac_list_id IS NOT NULL or t3.mac_list_id IS NOT NULL
;

DELETE FROM temp_v_drug_mac_hist_stg
WHERE STRUCT(row_num, mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, mac_seq_nbr) IN (
SELECT STRUCT(row_num, mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, mac_seq_nbr) FROM temp_v_drug_mac_hist_qc_failed where qc_failed_reason = 'EXACT Duplicate record'
);

DELETE FROM  temp_v_drug_mac_hist_stg
WHERE STRUCT(mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, mac_seq_nbr) IN (
SELECT STRUCT(mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, mac_seq_nbr) FROM temp_v_drug_mac_hist_qc_failed where qc_failed_reason = 'Improper Record'
);






TRUNCATE TABLE `{self.my_dict['GDP STG ALL PRC MAC HST STG WR']}`;

INSERT INTO `{self.my_dict['GDP STG ALL PRC MAC HST STG WR']}`
SELECT * FROM temp_v_drug_mac_hist_stg;

-- IF no inserts; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_mac_hist';
SELECT 1/0;
END IF;



EXCEPTION WHEN ERROR THEN
IF flag = 'no_insert_unit_cost_list'
THEN
RAISE USING MESSAGE = "No records were inserted into table {self.my_dict['GDP STG ALL UNIT COST LISTS STG WR']}";
ELSEIF flag = 'no_insert_mac_hist'
THEN
RAISE USING MESSAGE = "No MAC history records were inserted into table {self.my_dict['GDP STG ALL PRC MAC HST STG WR']}";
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