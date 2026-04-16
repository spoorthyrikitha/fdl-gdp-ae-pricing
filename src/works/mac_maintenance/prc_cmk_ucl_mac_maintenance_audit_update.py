### =============================================
###
### Script Name: prc_cmk_tru_pricing_maintenance.py
###
### Description: This job updates the pricing for active TrueCost "TRU" MAC Lists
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
    os.chdir("/home/sayantan_bhaumik/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/mac_maintenance")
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


from gms_prc_process_runs import GMSProcessRuns 

lob="Caremark"
product="UCL"
process_name="IMP_MODEL"
sub_process="maint"

prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)
    
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())

class TrueCostPricingMaintenance(FDPAnalyzer):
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
            my_dict = self.my_dict

            client = bigquery.Client()
            
            print("**********************************************************************")

            prc_runs.load_audit_prcs(f"{process_name}_PRICING_MAINTENANCE_AUDIT_LOG", my_dict)
            print("**********************************************************************")
            print("**********************************************************************")
            print(prc_runs.upe.generate_audit_report())
            query="""
INSERT INTO `{GMS ENR PRICING AUDIT LOG WR}`
(
customer_id, mac_list_id, run_id, process_gid, process_name, process_ts, total_records_received,
total_qc_failed, total_future_dated_overlaps, total_non_termed_records, total_termed_records,
total_excluded, total_records_sent_to_rxclaim, brand_floors_used, brand_overrides_used,
brand_total_inc_records, brand_tot_inc_0_to_10, brand_tot_inc_10_to_25, brand_tot_inc_25_to_100,
brand_tot_inc_gt_100, brand_total_dec_records, brand_tot_dec_0_to_10, brand_tot_dec_10_to_25,
brand_tot_dec_25_to_100, brand_tot_dec_gt_100, brand_total_no_chg_records,
generic_floors_used, generic_overrides_used, generic_total_inc_records, generic_tot_inc_0_to_10,
generic_tot_inc_10_to_25, generic_tot_inc_25_to_100, generic_tot_inc_gt_100, generic_total_dec_records,
generic_tot_dec_0_to_10, generic_tot_dec_10_to_25, generic_tot_dec_25_to_100, generic_tot_dec_gt_100,
generic_total_no_chg_records, inc_go_live_dt, dec_go_live_dt, no_chg_go_live_dt
)
SELECT 
    *, -- Calculation Loading...... AS load_success
FROM (
SELECT
  audit.customer_id
  , audit.mac_list_id
  , audit.run_id
  , audit.process_gid
  , audit.process_name
  , audit.process_ts
  , audit.total_records_received
  , audit.total_qc_failed
  , audit.total_future_dated_overlaps
  , audit.total_non_termed_records
  , audit.total_termed_records
  , audit.total_excluded
  , audit.total_records_sent_to_rxclaim
  , audit.brand_floors_used
  , audit.brand_overrides_used
  , audit.brand_total_inc_records
  , audit.brand_tot_inc_0_to_10
  , audit.brand_tot_inc_10_to_25
  , audit.brand_tot_inc_25_to_100
  , audit.brand_tot_inc_gt_100
  , audit.brand_total_dec_records
  , audit.brand_tot_dec_0_to_10
  , audit.brand_tot_dec_10_to_25
  , audit.brand_tot_dec_25_to_100
  , audit.brand_tot_dec_gt_100
  , audit.brand_total_no_chg_records
  , audit.generic_floors_used
  , audit.generic_overrides_used
  , audit.generic_total_inc_records
  , audit.generic_tot_inc_0_to_10
  , audit.generic_tot_inc_10_to_25
  , audit.generic_tot_inc_25_to_100
  , audit.generic_tot_inc_gt_100
  , audit.generic_total_dec_records
  , audit.generic_tot_dec_0_to_10
  , audit.generic_tot_dec_10_to_25
  , audit.generic_tot_dec_25_to_100
  , audit.generic_tot_dec_gt_100
  , audit.generic_total_no_chg_records
  , dates.inc_go_live_dt
  , dates.dec_go_live_dt
  , dates.no_chg_go_live_dt
 -- , -- Calculation Loading...... AS qc_status
  --, -- Calculation Loading...... AS processed_status
FROM
(
  SELECT
    prc.customer_id
    , prc.mac_list_id
    , prc.run_id
    , prc.process_gid
    , prc.process_name
    , prc.process_ts
    , NULL as total_records_received
    , NULL as total_qc_failed
    , NULL as total_future_dated_overlaps
    , NULL as total_non_termed_records
    , NULL as total_termed_records
    , NULL as total_excluded
    , COUNT(prc.mac_list_id) AS total_records_sent_to_rxclaim
    , SUM(CASE WHEN prc.brnd_price_category = 'Floor' THEN 1 ELSE 0 END) AS brand_floors_used
    , SUM(CASE WHEN prc.brnd_price_category = 'Override' THEN 1 ELSE 0 END) AS brand_overrides_used
    , SUM(CASE WHEN prc.brnd_change_percent > 0 THEN 1 ELSE 0 END) AS brand_total_inc_records
    , SUM(CASE WHEN prc.brnd_change_percent > 0 AND prc.brnd_change_percent < 10 THEN 1 ELSE 0 END) AS brand_tot_inc_0_to_10
    , SUM(CASE WHEN prc.brnd_change_percent >= 10 AND prc.brnd_change_percent < 25 THEN 1 ELSE 0 END) AS brand_tot_inc_10_to_25
    , SUM(CASE WHEN prc.brnd_change_percent >= 25 AND prc.brnd_change_percent < 100 THEN 1 ELSE 0 END) AS brand_tot_inc_25_to_100
    , SUM(CASE WHEN prc.brnd_change_percent >= 100 THEN 1 ELSE 0 END) AS brand_tot_inc_gt_100
    , SUM(CASE WHEN prc.brnd_change_percent < 0 THEN 1 ELSE 0 END) AS brand_total_dec_records
    , SUM(CASE WHEN prc.brnd_change_percent > -10 AND prc.brnd_change_percent < 0 THEN 1 ELSE 0 END) AS brand_tot_dec_0_to_10
    , SUM(CASE WHEN prc.brnd_change_percent > -25 AND prc.brnd_change_percent <= -10 THEN 1 ELSE 0 END) AS brand_tot_dec_10_to_25
    , SUM(CASE WHEN prc.brnd_change_percent > -100 AND prc.brnd_change_percent <= -25 THEN 1 ELSE 0 END) AS brand_tot_dec_25_to_100
    , SUM(CASE WHEN prc.brnd_change_percent <= -100 THEN 1 ELSE 0 END) AS brand_tot_dec_gt_100
    , SUM(CASE WHEN prc.brnd_change_percent = 0 THEN 1 ELSE 0 END) AS brand_total_no_chg_records
    , SUM(CASE WHEN prc.gnrc_price_category = 'Floor' THEN 1 ELSE 0 END) AS generic_floors_used
    , SUM(CASE WHEN prc.gnrc_price_category = 'Override' THEN 1 ELSE 0 END) AS generic_overrides_used
    , SUM(CASE WHEN prc.gnrc_change_percent > 0 THEN 1 ELSE 0 END) AS generic_total_inc_records
    , SUM(CASE WHEN prc.gnrc_change_percent > 0 AND prc.gnrc_change_percent < 10 THEN 1 ELSE 0 END) AS generic_tot_inc_0_to_10
    , SUM(CASE WHEN prc.gnrc_change_percent >= 10 AND prc.gnrc_change_percent < 25 THEN 1 ELSE 0 END) AS generic_tot_inc_10_to_25
    , SUM(CASE WHEN prc.gnrc_change_percent >= 25 AND prc.gnrc_change_percent < 100 THEN 1 ELSE 0 END) AS generic_tot_inc_25_to_100
    , SUM(CASE WHEN prc.gnrc_change_percent >= 100 THEN 1 ELSE 0 END) AS generic_tot_inc_gt_100
    , SUM(CASE WHEN prc.gnrc_change_percent < 0 THEN 1 ELSE 0 END) AS generic_total_dec_records
    , SUM(CASE WHEN prc.gnrc_change_percent > -10 AND prc.gnrc_change_percent < 0 THEN 1 ELSE 0 END) AS generic_tot_dec_0_to_10
    , SUM(CASE WHEN prc.gnrc_change_percent > -25 AND prc.gnrc_change_percent <= -10 THEN 1 ELSE 0 END) AS generic_tot_dec_10_to_25
    , SUM(CASE WHEN prc.gnrc_change_percent > -100 AND prc.gnrc_change_percent <= -25 THEN 1 ELSE 0 END) AS generic_tot_dec_25_to_100
    , SUM(CASE WHEN prc.gnrc_change_percent <= -100 THEN 1 ELSE 0 END) AS generic_tot_dec_gt_100
    , SUM(CASE WHEN prc.gnrc_change_percent = 0 THEN 1 ELSE 0 END) AS generic_total_no_chg_records
    -- , inc_go_live_dt
    -- , dec_go_live_dt
    -- , no_chg_go_live_dt
    -- , qc_status
    -- , processed_status
    -- , load_success
  FROM
    `{GMS ENR PRICING TABLE RO}` prc
  -- Approved table join not applicable for this process
  INNER JOIN
  `{GMS ENR PROCESS ID RO}` prcs
ON
  prcs.client_segment  = 'Caremark'
  AND prcs.product = 'UCL'
  AND prcs.process_name = 'IMP_MODEL'
  AND prcs.process_status = 'active'
  AND DATE(prcs.process_ts) = Current_Date

  AND prcs.process_gid = prc.process_gid
  GROUP BY ALL
) audit
LEFT JOIN
(
  SELECT
    customer_id
    , run_id
    , process_gid
    , mac_list_id
    , eff_dt_inc as inc_go_live_dt
    , eff_dt_dec as dec_go_live_dt
    , eff_dt_no_chg as no_chg_go_live_dt
  FROM
  (
    SELECT
      customer_id
      , run_id
      , process_gid
      , mac_list_id
      , CASE
          WHEN (brnd_change_percent > 0 OR gnrc_change_percent > 0) THEN 'inc'
          WHEN (brnd_change_percent is null and gnrc_change_percent = 0)  THEN 'no_chg'
          WHEN (brnd_change_percent = 0 and gnrc_change_percent is null) THEN 'no_chg'
          WHEN (brnd_change_percent = 0 AND gnrc_change_percent = 0) THEN 'no_chg'
          ELSE 'dec'
        END as change_ind
      , APPROX_TOP_COUNT(final_mac_eff_dt, 1) as eff_dt
    FROM
      `{GMS ENR PRICING TABLE RO}`
    GROUP BY ALL
  )
  PIVOT (
    MAX(eff_dt[0][0]) as eff_dt FOR change_ind IN ('inc', 'dec', 'no_chg')
  )
) dates
ON
  dates.customer_id = audit.customer_id
  AND dates.run_id = audit.run_id
  AND dates.process_gid = audit.process_gid
  AND dates.mac_list_id = audit.mac_list_id
);

            
            """
            print("**********************************************************************")
            print("**********************************************************************")
            query = query.format(**my_dict)
            print(query)
            query_job = client.query(query).result()
            print(query_job)
            print("***************************************************************************")
            print("**********************************************************************")
            print("Load completed successfully")
            prc_runs.update_audit_prcs(f"{process_name}_PRICING_MAINTENANCE_AUDIT_LOG", my_dict)

        except Exception as err:
            prc_runs.update_audit_prcs(f"{process_name}_PRICING_MAINTENANCE_AUDIT_LOG", my_dict, err)
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main

def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=TrueCostPricingMaintenance(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()