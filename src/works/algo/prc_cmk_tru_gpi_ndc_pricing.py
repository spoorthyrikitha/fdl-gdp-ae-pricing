
# +
### ==================================================
###
### Script Name: PRC CMK MEDD REPORTING
###
### Description: This job splits rxclaim files
###
### Version: 1.0
###
### Date: 16-July-2025
###
### Author: Rahul Rajaram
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
product = 'truecost'
process_name = 'adhoc'
sub_process = 'gpi_ndc'

sub_process_name = "GPI_NDC"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)

import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())


class prc_cmk_gpi_ndc_pricing(FDPAnalyzer):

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

            mydict = self.my_dict
            
            query = f"""
            Delete from {mydict["GMS ENR PRICING TABLE WR"]} where true
            """
            client = bigquery.Client()
            results = client.query(query).result()

            prc_runs.load_audit_prcs(f"{sub_process_name}_PRICING_INSERT", mydict)
            # prc_runs.algo_trigger_process(f"{sub_process_name}_PRICING_INSERT", "pricing_generation", mydict)
            query="""
-- LOB: Caremark; Product: TRUECOST; Process: Adhoc; Sub-process: GPI_NDC;
-- Using Overrides: True; Using Floors: True

-- Pricing will be loaded to {GMS ENR PRICING TABLE WR}, and pricing file will be generated from this table.

INSERT INTO
 `{GMS ENR PRICING TABLE WR}`
(customer_id, chnl_ind, base_mac_list_id, brnd_scale_factor, gnrc_scale_factor, mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id,
mac_ndc_prod_cd, mac_ndc_pkg_cd, drug_id, base_brnd_unt_cost_amt, base_gnrc_unt_cost_amt, base_mac_eff_dt, base_mac_exprn_dt, vcml_brnd_unt_cost_amt,
vcml_gnrc_unt_cost_amt, vcml_mac_eff_dt, vcml_mac_exprn_dt, floor_amt, cap_amt, floor_eff_dt, floor_exprn_dt, brnd_price_ovrd_amt, gnrc_price_ovrd_amt,
price_ovrd_eff_dt, price_ovrd_exprn_dt, brnd_calc_amt, gnrc_calc_amt, mac_apeal_cd, brnd_unt_cost_amt, gnrc_unt_cost_amt, brnd_price_category,
gnrc_price_category, brnd_change_percent, gnrc_change_percent, final_mac_eff_dt, final_mac_exprn_dt, medd_client_indicator, pricing_sent_flag, run_id,
lob, product_name, process_gid, process_name, process_ts, created_text_file_name)
SELECT
  temp.customer_id
  , temp.chnl_ind
  , temp.base_mac_list_id
  , temp.brnd_scale_factor
  , temp.gnrc_scale_factor
  , temp.mac_list_id
  , temp.mac_gpi_cd
  , temp.mac_gppc_cd
  , temp.mac_ndc_lblr_id
  , temp.mac_ndc_prod_cd
  , temp.mac_ndc_pkg_cd
  , temp.drug_id
  , temp.base_brnd_unt_cost_amt
  , temp.base_gnrc_unt_cost_amt
  , temp.base_mac_eff_dt
  , temp.base_mac_exprn_dt
  , temp.vcml_brnd_unt_cost_amt
  , temp.vcml_gnrc_unt_cost_amt
  , temp.vcml_mac_eff_dt
  , temp.vcml_mac_exprn_dt
  , temp.floor_amt
  , temp.cap_amt
  , temp.floor_eff_dt
  , temp.floor_exprn_dt
  , temp.brnd_price_ovrd_amt
  , temp.gnrc_price_ovrd_amt
  , temp.price_ovrd_eff_dt
  , temp.price_ovrd_exprn_dt
  , temp.brnd_calc_amt
  , temp.gnrc_calc_amt
  , temp.mac_apeal_cd
  , temp.brnd_unt_cost_amt
  , temp.gnrc_unt_cost_amt
  , temp.brnd_price_category
  , temp.gnrc_price_category
  , CASE
      WHEN COALESCE(temp.vcml_brnd_unt_cost_amt, 0.0000) = 0.00000 THEN 0.00000
      ELSE ((temp.brnd_unt_cost_amt - temp.vcml_brnd_unt_cost_amt) / temp.vcml_brnd_unt_cost_amt) * 100
    END AS brnd_change_percent
  , CASE
      WHEN COALESCE(temp.vcml_gnrc_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
      ELSE ((temp.gnrc_unt_cost_amt - temp.vcml_gnrc_unt_cost_amt) / temp.vcml_gnrc_unt_cost_amt) * 100
    END AS gnrc_change_percent
  , CASE
      WHEN medd.CUSTOMER_ID IS NOT NULL
        AND ((temp.brnd_unt_cost_amt > temp.vcml_brnd_unt_cost_amt) or (temp.gnrc_unt_cost_amt > temp.vcml_gnrc_unt_cost_amt))
        AND mpf.medicare_gov_display_start >= CURRENT_DATE() + 1
        AND mpf.medicare_gov_display_start <> '2039-12-31'
        THEN COALESCE(custom_date.inc_eff_dt, mpf.medicare_gov_display_start)
      WHEN medd.CUSTOMER_ID IS NULL
        AND ((brnd_unt_cost_amt > vcml_brnd_unt_cost_amt) or (gnrc_unt_cost_amt > vcml_gnrc_unt_cost_amt))
        THEN COALESCE(custom_date.inc_eff_dt, temp.calc_eff_dt)
      ELSE COALESCE(custom_date.dec_eff_dt, temp.calc_eff_dt)
    END AS final_mac_eff_dt
  , COALESCE(temp.base_mac_exprn_dt, temp.vcml_mac_exprn_dt) AS final_mac_exprn_dt
  , CASE
      WHEN medd.CUSTOMER_ID IS NOT NULL THEN 'Y'
      ELSE 'N'
    END AS medd_client_indicator
  , 'Y' as pricing_sent_flag
  , temp.run_id
  , temp.lob
  , temp.product_name
  , temp.process_gid
  , temp.process_name
  , CURRENT_TIMESTAMP() AS process_ts
  , temp.customer_id || '_' || temp.run_id || '_' || temp.process_gid || '_07-16-2025.txt' AS created_text_file_name
FROM (
  SELECT *
    , calc.brnd_calc_amt as brnd_unt_cost_amt
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 0.00000
        -- WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN calc.gnrc_price_ovrd_amt
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt
        ELSE calc.gnrc_calc_amt
      END as gnrc_unt_cost_amt
    , calc.brnd_calc_category as brnd_price_category
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 'Base'
        -- WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN 'Override'
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN 'Floor'
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN 'Cap'
        ELSE calc.gnrc_calc_category
      END as gnrc_price_category
  FROM (
    SELECT
      ref.customer_id AS customer_id
      , ref.chnl_ind AS chnl_ind
      , ref.base_mac_list_id AS base_mac_list_id
      , ref.scale_factor as brnd_scale_factor
      , ref.scale_factor as gnrc_scale_factor
      , src.mac_list_id AS mac_list_id
      , mac.mac_gpi_cd AS mac_gpi_cd
      , mac.mac_gppc_cd AS mac_gppc_cd
      , mac.mac_ndc_lblr_id AS mac_ndc_lblr_id
      , mac.mac_ndc_prod_cd AS mac_ndc_prod_cd
      , mac.mac_ndc_pkg_cd AS mac_ndc_pkg_cd
      , mac.drug_id AS drug_id
      , mac.ucl_brnd_unt_cost_amt AS base_brnd_unt_cost_amt
      , mac.ucl_gnrc_unt_cost_amt AS base_gnrc_unt_cost_amt
      , mac.mac_eff_dt AS base_mac_eff_dt
      , mac.mac_exprn_dt AS base_mac_exprn_dt
      , vcml_price.ucl_brnd_unt_cost_amt AS vcml_brnd_unt_cost_amt
      , vcml_price.ucl_gnrc_unt_cost_amt AS vcml_gnrc_unt_cost_amt
      , vcml_price.mac_eff_dt AS vcml_mac_eff_dt
      , vcml_price.mac_exprn_dt AS vcml_mac_exprn_dt
      , pr.floor_amt AS floor_amt
      , pr.cap_amt AS cap_amt
      , pr.rec_effective_date AS floor_eff_dt
      , pr.rec_expiration_date AS floor_exprn_dt
      , NULL AS brnd_price_ovrd_amt
      , NULL AS gnrc_price_ovrd_amt
      , CAST(NULL as DATE) AS price_ovrd_eff_dt
      , CAST(NULL as DATE) AS price_ovrd_exprn_dt
      , coalesce(src.brnd_macprc, vcml_price.ucl_brnd_unt_cost_amt) as brnd_calc_amt
      , coalesce(src.gnrc_macprc, vcml_price.ucl_gnrc_unt_cost_amt) as gnrc_calc_amt
      , CASE WHEN src.brnd_macprc IS NULL THEN 'VCML' ELSE 'GPI_NDC' END as brnd_calc_category
      , CASE WHEN src.gnrc_macprc IS NULL THEN 'VCML' ELSE 'GPI_NDC' END as gnrc_calc_category
      , mac.ucl_mac_apeal_cd as mac_apeal_cd
      , CASE WHEN vcml_price.mac_eff_dt > Current_Date THEN vcml_price.mac_eff_dt
          ELSE Current_Date + 2
        END as calc_eff_dt
      , vcml_price.mac_exprn_dt as calc_exprn_dt
      , src.run_id as run_id
      , 'Caremark' as lob
      , 'TRUECOST' as product_name
      , prcs.process_gid    -- WIP: change to pickup from PROCESS ID table
      , 'GPI_NDC' as process_name
      , 'gpi_ndc' as transaction_type_cd

    FROM
      `{GMS ENRV GPI NDC RO}` src
    LEFT JOIN
      `{GMS ENRV VCML REF RO}` ref
    ON
      ref.vcml_id = src.mac_list_id
      AND ref.rec_curr_ind = 'Y'
    INNER JOIN
      `{GMS ENRV CURRENT PRICING RO}` mac
    ON
      mac.mac_list_id = ref.base_mac_list_id
      AND mac.mac_gpi_cd = src.mac_gpi_cd
      AND mac.mac_gppc_cd = src.mac_gppc_cd
      AND mac.drug_id = src.drug_id
      AND mac.mac_exprn_dt > Current_Date
      AND mac.valid_gppc = 'Y'
      AND mac.ucl_stus_cd = 'A'
      AND mac.curr_ind = 'Y'
    LEFT JOIN
      `{GMS ENRV CURRENT PRICING RO}` vcml_price
    ON
      vcml_price.mac_list_id = ref.vcml_id
      AND vcml_price.mac_gpi_cd = mac.mac_gpi_cd
      AND vcml_price.mac_gppc_cd = mac.mac_gppc_cd
      AND vcml_price.drug_id = mac.drug_id
      AND vcml_price.mac_exprn_dt > Current_Date
      AND vcml_price.valid_gppc = 'Y'
      AND vcml_price.ucl_stus_cd = 'A'
      AND vcml_price.curr_ind = 'Y'

    LEFT JOIN
      `{GMS ENRV OVERRIDE PRICING RO}` ovd
    ON
      ovd.vcml_id = src.mac_list_id
      AND ovd.mac_gpi_cd = mac.mac_gpi_cd
      AND ovd.mac_gppc_cd = mac.mac_gppc_cd
      AND ovd.drug_id = mac.drug_id
      -- AND ovd.rec_curr_ind = 'Y'
      AND Current_Date BETWEEN ovd.price_ovrd_eff_dt AND ovd.price_ovrd_exprn_dt
    LEFT JOIN
      `{GMS ENRV FLOOR PRICING RO}` pr
    ON
      pr.vcml_id = src.mac_list_id
      AND pr.mac_gpi_cd = mac.mac_gpi_cd
      AND pr.mac_gppc_cd = mac.mac_gppc_cd
      AND pr.drug_id = mac.drug_id
      AND pr.rec_curr_ind = 'Y'
      AND pr.rec_expiration_date = '2039-12-31'
      AND pr.floor_amt <> 0.00000
      AND Current_Date BETWEEN pr.rec_effective_date AND pr.rec_expiration_date


    INNER JOIN
  `{GMS ENR PROCESS ID RO}` prcs
ON
  prcs.client_segment = 'Caremark'
  AND prcs.product = 'TRUECOST'
  AND prcs.process_name = 'GPI_NDC'
  AND prcs.process_status = 'active'
  AND DATE(prcs.process_ts) = Current_Date

    WHERE src.valid_record_ind = 'Y'
    AND ref.vcml_id IS NOT NULL
    ) calc
  ) temp

LEFT JOIN
  `{GMS ENRV MEDD EGWP CLIENT LIST}` medd
ON
  medd.customer_id = temp.customer_id
  AND medd.mpf = 'Y'
  AND medd.rec_curr_ind = 'Y'
  AND medd.calendar_year = EXTRACT(YEAR FROM DATE(DATETIME(CURRENT_TIMESTAMP(), "America/Chicago")))
LEFT JOIN (
  SELECT
    medicare_gov_display_start,
    coding_deadline
  FROM
    `{GMS ENRV PLAN FINDER DATES}`
  WHERE
    coding_deadline >= DATE(DATETIME(CURRENT_TIMESTAMP(), "America/Chicago"))
    AND calendar_year = EXTRACT(YEAR FROM DATE(DATETIME(CURRENT_TIMESTAMP(), "America/Chicago")))
  QUALIFY
    ROW_NUMBER() OVER (PARTITION BY calendar_year ORDER BY coding_deadline) = 1
  ) mpf
ON
  1 = 1
  AND medicare_gov_display_start IS NOT NULL
LEFT JOIN
  `{GMS ENRV PRICING CUSTOM EFF DATE}` custom_date
ON
  custom_date.customer_id = temp.customer_id
  AND custom_date.run_id = temp.run_id
;

""".format(**mydict)
            results = client.query(query).result()
            prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_INSERT", mydict)

            prc_runs.load_audit_prcs(f"{sub_process_name}_PRICING_HIST", mydict)
            prc_runs.algo_trigger_process(f"{sub_process_name}_PRICING_HIST", "pricing_history", mydict)
            prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_HIST", mydict)
            
        except Exception as e:

            prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_INSERT", mydict, e)

            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='prod',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=prc_cmk_gpi_ndc_pricing(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
