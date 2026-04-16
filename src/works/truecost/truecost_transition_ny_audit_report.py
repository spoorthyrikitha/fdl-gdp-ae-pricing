
# +
### ==================================================
###
### Script Name: truecost_transition_ny_audit_report
###
### Description: This job updates audit report history.
###
### Version: 1.0
###
### Date: 11-November-2025
###
### Author: Sayantan Bhaumik
###
### ==============================================


import os
import sys
import pyspark
from pyspark import SparkContext
sc = SparkContext.getOrCreate()
from gms_prc_process_runs import GMSProcessRuns 
from google.cloud import bigquery, storage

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
import pyspark.sql.functions as F  
from pyspark.sql.types import *  

from datetime import datetime
import logging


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

# lob = 'caremark'
# product = 'truecost'
# process_name = 'imp_model'
# sub_process = 'type3'

# sub_process_name = "tru_type3"
# prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)

spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), F.StringType())

client = bigquery.Client()

env = 'prod'  # Change this to 'dev' or 'prod' as needed

class prc_cmk_truecost_type_3_tru_audit_report(FDPAnalyzer):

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
            my_dict = self.my_dict
            # prc_runs.load_audit_prcs(f"{sub_process_name}_AUDIT_REPORT", my_dict)
            # prc_runs.algo_trigger_process(f"{sub_process_name}_AUDIT_REPORT", "pricing_audit_report", my_dict)
            # prc_runs.update_audit_prcs(f"{sub_process_name}_AUDIT_REPORT", my_dict)
            
            query = f"""
INSERT INTO `{my_dict["GMS ENR PRICING AUDIT REPORT WR"]}`
(
customer_id, medd_client_indicator, mac_list_id, run_id, product_name, process_gid, process_name, process_ts,
total_records_received, total_qc_failed, total_future_dated_overlaps, total_non_termed_records,
total_termed_records, total_excluded, total_records_sent_to_rxclaim, brand_floors_used, brand_overrides_used,
brand_total_inc_records, brand_tot_inc_0_to_10, brand_tot_inc_10_to_25, brand_tot_inc_25_to_100,
brand_tot_inc_gt_100, brand_total_dec_records, brand_tot_dec_0_to_10, brand_tot_dec_10_to_25,
brand_tot_dec_25_to_100, brand_tot_dec_gt_100, brand_total_no_chg_records,
generic_floors_used, generic_overrides_used, generic_total_inc_records, generic_tot_inc_0_to_10,
generic_tot_inc_10_to_25, generic_tot_inc_25_to_100, generic_tot_inc_gt_100, generic_total_dec_records,
generic_tot_dec_0_to_10, generic_tot_dec_10_to_25, generic_tot_dec_25_to_100, generic_tot_dec_gt_100,
generic_total_no_chg_records, 
inc_go_live_dt, dec_go_live_dt, no_chg_go_live_dt, qc_status,
processed_status, pricing_type, brand_pcd_used_count, brand_nadac_used_count, brand_wac_used_count
, brand_awp_used_count, brand_base_used_count, generic_pcd_used_count, generic_nadac_used_count, generic_wac_used_count
, generic_awp_used_count, generic_base_used_count, load_success
)
SELECT 
    *, 'True' AS load_success
FROM (
SELECT
  audit.customer_id
  , CASE
      WHEN medd.CUSTOMER_ID IS NOT NULL THEN 'Y'
      ELSE 'N'
    END AS medd_client_indicator
  , audit.mac_list_id
  , audit.run_id
  , audit.product_name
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
  , 'True' AS qc_status
  , 'True' AS processed_status
  , audit.pricing_type, audit.brand_pcd_used_count
  , audit.brand_nadac_used_count
  , audit.brand_wac_used_count
  , audit.brand_awp_used_count
  , audit.brand_base_used_count
  , audit.generic_pcd_used_count
  , audit.generic_nadac_used_count
  , audit.generic_wac_used_count
  , audit.generic_awp_used_count
  , audit.generic_base_used_count
FROM
(
  SELECT
    prc.customer_id
    , prc.mac_list_id
    , prc.run_id
    , prc.product_name
    , prc.process_gid
    , prc.process_name
    , prc.process_ts
    , NULL AS total_records_received
    , NULL AS total_qc_failed
    , NULL AS total_future_dated_overlaps
    , NULL AS total_non_termed_records
    , NULL AS total_termed_records
    , NULL AS total_excluded
    , NULL AS total_excl_termed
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
    , CASE WHEN prc.mac_ndc_pkg_cd = '**' THEN 'GPI' ELSE 'NDC' END AS pricing_type     
    , SUM(CASE WHEN UPPER(brnd_price_category) in ('GROSS','NET') THEN 1 ELSE 0 END) AS brand_pcd_used_count
    , SUM(CASE WHEN UPPER(brnd_price_category) in ('NADAC') THEN 1 ELSE 0 END) AS brand_nadac_used_count
    , SUM(CASE WHEN UPPER(brnd_price_category) in ('WAC') THEN 1 ELSE 0 END) AS brand_wac_used_count
    , SUM(CASE WHEN UPPER(brnd_price_category) in ('AWP') THEN 1 ELSE 0 END) AS brand_awp_used_count
    , SUM(CASE WHEN UPPER(brnd_price_category) in ('BASE') THEN 1 ELSE 0 END) AS brand_base_used_count
    , SUM(CASE WHEN UPPER(gnrc_price_category) in ('GROSS','NET') THEN 1 ELSE 0 END) AS generic_pcd_used_count
    , SUM(CASE WHEN UPPER(gnrc_price_category) in ('NADAC') THEN 1 ELSE 0 END) AS generic_nadac_used_count
    , SUM(CASE WHEN UPPER(gnrc_price_category) in ('WAC') THEN 1 ELSE 0 END) AS generic_wac_used_count
    , SUM(CASE WHEN UPPER(gnrc_price_category) in ('AWP') THEN 1 ELSE 0 END) AS generic_awp_used_count
    , SUM(CASE WHEN UPPER(gnrc_price_category) in ('BASE') THEN 1 ELSE 0 END) AS generic_base_used_count
  FROM
    `{my_dict["GMS ENR PRICING TABLE RO"]}` prc
  WHERE
    prc.pricing_sent_flag = 'Y'
  GROUP BY ALL
) audit
LEFT JOIN
  `{my_dict["GMS ENRV MEDD EGWP CLIENT LIST"]}` medd
ON 
  audit.customer_id = medd.customer_id AND medd.calendar_year = EXTRACT(YEAR FROM CURRENT_DATE)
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
      `{my_dict["GMS ENR PRICING TABLE RO"]}`
    WHERE pricing_sent_flag = 'Y'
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
)
;
"""
            print(query)
            query_job = client.query(query).result()


        except Exception as e:

            # prc_runs.update_audit_prcs(f"{sub_process_name}_AUDIT_REPORT", my_dict, e)

            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='prod',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=prc_cmk_truecost_type_3_tru_audit_report(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
