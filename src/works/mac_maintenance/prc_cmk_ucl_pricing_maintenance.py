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

            prc_runs.load_audit_prcs(f"{process_name}_PRICING_MAINTENANCE", my_dict)
            query = f"""
DECLARE flag STRING DEFAULT 'no_error';

BEGIN

TRUNCATE TABLE `{self.my_dict['GMS ENR PRC DRUG BASE MAINT STG WR']}`;
INSERT INTO `{self.my_dict['GMS ENR PRC DRUG BASE MAINT STG WR']}`
WITH base_pricing AS
(
SELECT
  *
FROM
  `{self.my_dict['GMS ENR PRC UNIT COST LISTS RO']}`
WHERE
  src_add_dt >= CURRENT_DATE() - 7
  AND mac_list_id IN (
    select distinct mac_list_id from `{self.my_dict['GMS CMK UCL MAC LISTS RO']}` where mac_type='BASE'
  )
)
SELECT
  r1.mac_list_id
  , r1.mac_gpi_cd
  , r1.mac_gppc_cd
  , r1.mac_ndc_lblr_id
  , r1.mac_ndc_prod_cd
  , r1.mac_ndc_pkg_cd
  , r1.drug_id
  , r1.ucl_seq_nbr
  , r1.src_chg_pgm_nm AS chg_pgm_nm
  , r1.src_chg_user_nm AS chg_user_nm
  , r1.curr_ind
  , r1.ucl_brnd_unt_cost_amt
  , r1.ucl_gnrc_unt_cost_amt
  , r1.ucl_mac_apeal_cd
  , r1.mac_eff_dt
  , r1.mac_exprn_dt
  , r1.ucl_stus_cd
  , r1.rec_add_ts
  , r1.rec_chg_ts
  , r1.src_add_dt
  , r1.src_chg_ts
  , r1.valid_gppc
  , CASE
      WHEN r2.mac_list_id IS NULL AND r1.mac_exprn_dt = '2039-12-31' THEN 'Drug Add'
      WHEN r2.mac_list_id IS NULL AND r1.mac_exprn_dt <> '2039-12-31' THEN 'Drug Term'
      WHEN r1.ucl_brnd_unt_cost_amt <> r2.ucl_brnd_unt_cost_amt
        AND r1.ucl_gnrc_unt_cost_amt <> r2.ucl_gnrc_unt_cost_amt
        THEN 'Brand & Generic Price Change'
      WHEN r1.ucl_brnd_unt_cost_amt <> r2.ucl_brnd_unt_cost_amt THEN 'Brand Price Change'
      WHEN r1.ucl_gnrc_unt_cost_amt <> r2.ucl_gnrc_unt_cost_amt THEN 'Generic Price Change'
      WHEN r1.ucl_mac_apeal_cd <> r2.ucl_mac_apeal_cd THEN 'MAC Apeal Code Change'
      ELSE NULL
    END as chg_desc
FROM
  base_pricing r1
LEFT OUTER JOIN
  base_pricing r2
ON
  r2.mac_list_id = r1.mac_list_id
  AND r2.mac_gpi_cd = r1.mac_gpi_cd
  AND r2.mac_gppc_cd = r1.mac_gppc_cd
  AND r2.drug_id = r1.drug_id
  AND r2.rnk = 2
WHERE
  r1.rnk = 1
;

TRUNCATE TABLE `{self.my_dict['GMS ENR PRC DRUG BASE MAINT WR']}`;
INSERT INTO `{self.my_dict['GMS ENR PRC DRUG BASE MAINT WR']}`
with t1 as(
select min(ucl_seq_nbr) as min_ucl_seq_nbr, mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id 
from `{self.my_dict['GMS ENR PRC DRUG BASE MAINT HIST RO']}`  group by all
)

select base_chg.* from `{self.my_dict['GMS ENR PRC DRUG BASE MAINT STG RO']}` base_chg
left join t1 on
base_chg.mac_list_id=t1.mac_list_id
and base_chg.mac_gpi_cd=t1.mac_gpi_cd
and base_chg.mac_gppc_cd=t1.mac_gppc_cd
and base_chg.drug_id=t1.drug_id
and t1.min_ucl_seq_nbr<= base_chg.ucl_seq_nbr
WHERE t1.mac_list_id IS NULL;

-- if no data found; then no mac maintenance is needed
-- else run the mac maintenance process
IF @@row_count > 0
THEN

TRUNCATE TABLE `{self.my_dict['GMS ENR PRICING TABLE WR']}`;
INSERT INTO
  `{self.my_dict['GMS ENR PRICING TABLE WR']}`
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
      WHEN ((brnd_unt_cost_amt > vcml_brnd_unt_cost_amt) or (gnrc_unt_cost_amt > vcml_gnrc_unt_cost_amt)) 
        THEN COALESCE(custom_date.inc_eff_dt, temp.calc_eff_dt)
      ELSE COALESCE(custom_date.dec_eff_dt, temp.calc_eff_dt)
    END AS final_mac_eff_dt
  , temp.calc_exprn_dt AS final_mac_exprn_dt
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
  , 'UCL_daily_maintenance_' || CAST(CURRENT_DATE AS STRING FORMAT 'MM-DD-YYYY') || '.txt' AS created_text_file_name
FROM (
  SELECT *
    , CASE 
        WHEN calc.brnd_price_ovrd_amt IS NOT NULL THEN calc.brnd_price_ovrd_amt
        ELSE calc.brnd_calc_amt
      END AS brnd_unt_cost_amt
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 0.00000
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN calc.gnrc_price_ovrd_amt
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt
        ELSE calc.gnrc_calc_amt  
      END AS gnrc_unt_cost_amt
    , CASE 
        WHEN calc.brnd_price_ovrd_amt IS NOT NULL THEN 'Override'
        ELSE calc.brnd_calc_category 
      END AS brnd_price_category
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 'Base'
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN 'Override'
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN 'Floor'
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN 'Cap'
        ELSE calc.gnrc_calc_category
    END AS gnrc_price_category
  FROM (
    SELECT
      ref.customer_id AS customer_id
      , ref.chnl_ind AS chnl_ind
      , ref.base_mac_list_id AS base_mac_list_id
      , ref.scale_factor AS brnd_scale_factor
      , ref.scale_factor AS gnrc_scale_factor
      , ref.vcml_id AS mac_list_id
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
      , ovd.brnd_price_ovrd_amt AS brnd_price_ovrd_amt
      , ovd.gnrc_price_ovrd_amt AS gnrc_price_ovrd_amt
      , CAST(ovd.price_ovrd_eff_dt AS DATE) AS price_ovrd_eff_dt
      , CAST(ovd.price_ovrd_exprn_dt AS DATE) AS price_ovrd_exprn_dt
      , CASE
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Brand Price Change','Drug Add') THEN mac.ucl_brnd_unt_cost_amt*ref.scale_factor
          ELSE COALESCE(vcml_price.ucl_brnd_unt_cost_amt, mac.ucl_brnd_unt_cost_amt*ref.scale_factor)
        END AS brnd_calc_amt
      , CASE
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Generic Price Change','Drug Add') THEN mac.ucl_gnrc_unt_cost_amt*ref.scale_factor
          ELSE COALESCE(vcml_price.ucl_gnrc_unt_cost_amt, mac.ucl_gnrc_unt_cost_amt*ref.scale_factor)
        END AS gnrc_calc_amt
      , CASE
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Brand Price Change','Drug Add') THEN 'Base'
          WHEN vcml_price.ucl_brnd_unt_cost_amt IS NULL THEN 'Base'
          ELSE 'VCML'
        END AS brnd_calc_category
      , CASE
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Generic Price Change','Drug Add') THEN 'Base'
          WHEN vcml_price.ucl_gnrc_unt_cost_amt IS NULL THEN 'Base'
          ELSE 'VCML'
        END AS gnrc_calc_category
      , COALESCE(mac.ucl_mac_apeal_cd, vcml_price.ucl_mac_apeal_cd) AS mac_apeal_cd
      , CASE
          WHEN mac.chg_desc = 'Drug Term' THEN vcml_price.mac_eff_dt
          WHEN mac.src_add_dt < CURRENT_DATE() - 1 THEN CURRENT_DATE + 1
          WHEN mac.chg_desc = 'Drug Add' THEN mac.mac_eff_dt
          ELSE COALESCE(mac.mac_eff_dt + 2, CURRENT_DATE + 2)
        END AS calc_eff_dt
      , CASE
          WHEN mac.chg_desc = 'Drug Term' THEN
          (
            CASE 
              WHEN mac.mac_exprn_dt + 2 < CURRENT_DATE THEN CURRENT_DATE + 1
              ELSE mac.mac_exprn_dt + 2
            END
          )
          ELSE mac.mac_exprn_dt
        END AS calc_exprn_dt
      , 'IM-UCL-MM-' || FORMAT_TIMESTAMP('%Y%m%d%H%M%S', Current_timestamp()) AS run_id
      , 'Caremark' AS lob
      , 'UCL' AS product_name
      , prcs.process_gid
      , 'IMP_MODEL' AS process_name
      , 'maint' AS transaction_type_cd

    FROM
      `{self.my_dict['GMS ENR PRC DRUG BASE MAINT RO']}` mac
    INNER JOIN
      `{self.my_dict['GMS CMK VCML REFERENCE RO']}` ref
    ON
      ref.base_mac_list_id = mac.mac_list_id
      AND ref.rec_curr_ind = 'Y'
      AND ref.vcml_id like 'UCL%'
      AND DATE(ref.rec_chg_ts) <> CURRENT_DATE()
    LEFT JOIN
      `{self.my_dict['GMS ENRV CURRENT PRICING RO']}` vcml_price
    ON
      vcml_price.mac_list_id = ref.vcml_id
      AND vcml_price.mac_gpi_cd = mac.mac_gpi_cd
      AND vcml_price.mac_gppc_cd = mac.mac_gppc_cd
      AND vcml_price.drug_id = mac.drug_id
      AND vcml_price.mac_exprn_dt > Current_Date
      AND vcml_price.ucl_stus_cd = 'A'
      AND vcml_price.curr_ind = 'Y'
    LEFT JOIN
      `{self.my_dict['GMS ENRV OVERRIDE PRICING RO']}` ovd
    ON
      ovd.vcml_id = ref.vcml_id
      AND ovd.mac_gpi_cd = mac.mac_gpi_cd
      AND ovd.mac_gppc_cd = mac.mac_gppc_cd
      AND ovd.drug_id = mac.drug_id
      -- AND ovd.rec_curr_ind = 'Y'
      AND Current_Date BETWEEN ovd.price_ovrd_eff_dt AND ovd.price_ovrd_exprn_dt
    LEFT JOIN
      `{self.my_dict['GMS ENRV FLOOR PRICING RO']}` pr
    ON
      pr.vcml_id = ref.vcml_id
      AND pr.mac_gpi_cd = mac.mac_gpi_cd
      AND pr.mac_gppc_cd = mac.mac_gppc_cd
      AND pr.drug_id = mac.drug_id
      AND pr.rec_curr_ind = 'Y'
      AND pr.rec_expiration_date = '2039-12-31'
      AND pr.floor_amt <> 0.00000
      AND Current_Date BETWEEN pr.rec_effective_date AND pr.rec_expiration_date
    INNER JOIN
      `{self.my_dict['GMS ENR PROCESS ID RO']}` prcs
    ON
      prcs.client_segment  = 'Caremark'
      AND prcs.product = 'UCL'
      AND prcs.process_name = 'IMP_MODEL'
      AND prcs.process_status = 'active'
      AND DATE(prcs.process_ts) = Current_Date
    WHERE COALESCE(ovd.rec_add_user,'')!='Manual_MFP_Override_Load'
  ) calc
) temp

LEFT JOIN
  `{self.my_dict['GMS ENRV MEDD EGWP CLIENT LIST RO']}` medd
ON
  medd.customer_id = temp.customer_id
  AND medd.mpf = 'Y'
  AND medd.rec_curr_ind = 'Y'
  AND medd.calendar_year = EXTRACT(YEAR FROM DATE(DATETIME(CURRENT_TIMESTAMP(), "America/Chicago")))
LEFT JOIN
  `{self.my_dict['GMS ENRV PRICING CUSTOM EFF DATE RO']}` custom_date
ON
  custom_date.customer_id = temp.customer_id
  AND custom_date.transaction_type_cd = temp.transaction_type_cd
;


-- if no data found; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_pricing_table';
SELECT 1/0;
END IF;


INSERT INTO `{self.my_dict['GMS ENR PRICING TABLE REJ HIST WR']}`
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
      WHEN ((brnd_unt_cost_amt > vcml_brnd_unt_cost_amt) or (gnrc_unt_cost_amt > vcml_gnrc_unt_cost_amt)) 
        THEN COALESCE(custom_date.inc_eff_dt, temp.calc_eff_dt)
      ELSE COALESCE(custom_date.dec_eff_dt, temp.calc_eff_dt)
    END AS final_mac_eff_dt
  , temp.calc_exprn_dt AS final_mac_exprn_dt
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
  , 'UCL_daily_maintenance_' || CAST(CURRENT_DATE AS STRING FORMAT 'MM-DD-YYYY') || '.txt' AS created_text_file_name
FROM (
  SELECT *
    , CASE 
        WHEN calc.brnd_price_ovrd_amt IS NOT NULL THEN calc.brnd_price_ovrd_amt
        ELSE calc.brnd_calc_amt
      END AS brnd_unt_cost_amt
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 0.00000
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN calc.gnrc_price_ovrd_amt
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt
        ELSE calc.gnrc_calc_amt  
      END AS gnrc_unt_cost_amt
    , CASE 
        WHEN calc.brnd_price_ovrd_amt IS NOT NULL THEN 'Override'
        ELSE calc.brnd_calc_category 
      END AS brnd_price_category
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 'Base'
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN 'Override'
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN 'Floor'
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN 'Cap'
        ELSE calc.gnrc_calc_category
    END AS gnrc_price_category
  FROM (
    SELECT
      ref.customer_id AS customer_id
      , ref.chnl_ind AS chnl_ind
      , ref.base_mac_list_id AS base_mac_list_id
      , ref.scale_factor AS brnd_scale_factor
      , ref.scale_factor AS gnrc_scale_factor
      , ref.vcml_id AS mac_list_id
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
      , ovd.brnd_price_ovrd_amt AS brnd_price_ovrd_amt
      , ovd.gnrc_price_ovrd_amt AS gnrc_price_ovrd_amt
      , CAST(ovd.price_ovrd_eff_dt AS DATE) AS price_ovrd_eff_dt
      , CAST(ovd.price_ovrd_exprn_dt AS DATE) AS price_ovrd_exprn_dt
      , CASE
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Brand Price Change','Drug Add') THEN mac.ucl_brnd_unt_cost_amt*ref.scale_factor
          ELSE COALESCE(vcml_price.ucl_brnd_unt_cost_amt, mac.ucl_brnd_unt_cost_amt*ref.scale_factor)
        END AS brnd_calc_amt
      , CASE
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Generic Price Change','Drug Add') THEN mac.ucl_gnrc_unt_cost_amt*ref.scale_factor
          ELSE COALESCE(vcml_price.ucl_gnrc_unt_cost_amt, mac.ucl_gnrc_unt_cost_amt*ref.scale_factor)
        END AS gnrc_calc_amt
      , CASE
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Brand Price Change','Drug Add') THEN 'Base'
          WHEN vcml_price.ucl_brnd_unt_cost_amt IS NULL THEN 'Base'
          ELSE 'VCML'
        END AS brnd_calc_category
      , CASE
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Generic Price Change','Drug Add') THEN 'Base'
          WHEN vcml_price.ucl_gnrc_unt_cost_amt IS NULL THEN 'Base'
          ELSE 'VCML'
        END AS gnrc_calc_category
      , COALESCE(mac.ucl_mac_apeal_cd, vcml_price.ucl_mac_apeal_cd) AS mac_apeal_cd
      , CASE
          WHEN mac.chg_desc = 'Drug Term' THEN vcml_price.mac_eff_dt
          WHEN mac.src_add_dt < CURRENT_DATE() - 1 THEN CURRENT_DATE + 1
          WHEN mac.chg_desc = 'Drug Add' THEN mac.mac_eff_dt
          ELSE COALESCE(mac.mac_eff_dt + 2, CURRENT_DATE + 2)
        END AS calc_eff_dt
      , CASE
          WHEN mac.chg_desc = 'Drug Term' THEN
          (
            CASE 
              WHEN mac.mac_exprn_dt + 2 < CURRENT_DATE THEN CURRENT_DATE + 1
              ELSE mac.mac_exprn_dt + 2
            END
          )
          ELSE mac.mac_exprn_dt
        END AS calc_exprn_dt
      , 'IM-UCL-MM-' || FORMAT_TIMESTAMP('%Y%m%d%H%M%S', Current_timestamp()) AS run_id
      , 'Caremark' AS lob
      , 'UCL' AS product_name
      , prcs.process_gid
      , 'IMP_MODEL' AS process_name
      , 'maint' AS transaction_type_cd

    FROM
      `{self.my_dict['GMS ENR PRC DRUG BASE MAINT RO']}` mac
    INNER JOIN
      `{self.my_dict['GMS CMK VCML REFERENCE RO']}` ref
    ON
      ref.base_mac_list_id = mac.mac_list_id
      AND ref.rec_curr_ind = 'Y'
      AND ref.vcml_id like 'UCL%'
      AND DATE(ref.rec_chg_ts) <> CURRENT_DATE()
    LEFT JOIN
      `{self.my_dict['GMS ENRV CURRENT PRICING RO']}` vcml_price
    ON
      vcml_price.mac_list_id = ref.vcml_id
      AND vcml_price.mac_gpi_cd = mac.mac_gpi_cd
      AND vcml_price.mac_gppc_cd = mac.mac_gppc_cd
      AND vcml_price.drug_id = mac.drug_id
      AND vcml_price.mac_exprn_dt > Current_Date
      AND vcml_price.ucl_stus_cd = 'A'
      AND vcml_price.curr_ind = 'Y'
    LEFT JOIN
      `{self.my_dict['GMS ENRV OVERRIDE PRICING RO']}` ovd
    ON
      ovd.vcml_id = ref.vcml_id
      AND ovd.mac_gpi_cd = mac.mac_gpi_cd
      AND ovd.mac_gppc_cd = mac.mac_gppc_cd
      AND ovd.drug_id = mac.drug_id
      -- AND ovd.rec_curr_ind = 'Y'
      AND Current_Date BETWEEN ovd.price_ovrd_eff_dt AND ovd.price_ovrd_exprn_dt
    LEFT JOIN
      `{self.my_dict['GMS ENRV FLOOR PRICING RO']}` pr
    ON
      pr.vcml_id = ref.vcml_id
      AND pr.mac_gpi_cd = mac.mac_gpi_cd
      AND pr.mac_gppc_cd = mac.mac_gppc_cd
      AND pr.drug_id = mac.drug_id
      AND pr.rec_curr_ind = 'Y'
      AND pr.rec_expiration_date = '2039-12-31'
      AND pr.floor_amt <> 0.00000
      AND Current_Date BETWEEN pr.rec_effective_date AND pr.rec_expiration_date
    INNER JOIN
      `{self.my_dict['GMS ENR PROCESS ID RO']}` prcs
    ON
      prcs.client_segment = 'Caremark'
      AND prcs.product = 'UCL'
      AND prcs.process_name = 'IMP_MODEL'
      AND prcs.process_status = 'active'
      AND DATE(prcs.process_ts) = Current_Date
    WHERE COALESCE(ovd.rec_add_user,'')='Manual_MFP_Override_Load'
  ) calc
) temp

LEFT JOIN
  `{self.my_dict['GMS ENRV MEDD EGWP CLIENT LIST RO']}` medd
ON
  medd.customer_id = temp.customer_id
  AND medd.mpf = 'Y'
  AND medd.rec_curr_ind = 'Y'
  AND medd.calendar_year = EXTRACT(YEAR FROM DATE(DATETIME(CURRENT_TIMESTAMP(), "America/Chicago")))
LEFT JOIN
  `{self.my_dict['GMS ENRV PRICING CUSTOM EFF DATE RO']}` custom_date
ON
  custom_date.customer_id = temp.customer_id
  AND custom_date.transaction_type_cd = temp.transaction_type_cd
;

-- Insert into historical table
INSERT INTO
  `{self.my_dict['GMS ENR PRICING HIST WR']}`
SELECT
  customer_id, chnl_ind, base_mac_list_id, brnd_scale_factor, gnrc_scale_factor, mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id,
mac_ndc_prod_cd, mac_ndc_pkg_cd, drug_id, base_brnd_unt_cost_amt, base_gnrc_unt_cost_amt, base_mac_eff_dt, base_mac_exprn_dt, vcml_brnd_unt_cost_amt,
vcml_gnrc_unt_cost_amt, vcml_mac_eff_dt, vcml_mac_exprn_dt, floor_amt, cap_amt, floor_eff_dt, floor_exprn_dt, brnd_price_ovrd_amt, gnrc_price_ovrd_amt,
price_ovrd_eff_dt, price_ovrd_exprn_dt, brnd_calc_amt, gnrc_calc_amt, mac_apeal_cd, brnd_unt_cost_amt, gnrc_unt_cost_amt, brnd_price_category,
gnrc_price_category, brnd_change_percent, gnrc_change_percent, final_mac_eff_dt, final_mac_exprn_dt, medd_client_indicator, pricing_sent_flag, run_id,
lob, product_name, process_gid, process_name, process_ts, created_text_file_name
FROM
  `{self.my_dict['GMS ENR PRICING TABLE RO']}`
WHERE
  DATE(process_ts) = CURRENT_DATE()
;


-- if no data found; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_pricing_hist_table';
SELECT 1/0;
END IF;


ELSE
SELECT 'No Data Found' AS message;
END IF;

INSERT INTO `{self.my_dict['GMS ENR PRC DRUG BASE MAINT HIST WR']}`

SELECT base_prc.*, current_timestamp() AS process_ts, prcs.process_gid AS process_gid  
from `{self.my_dict['GMS ENR PRC DRUG BASE MAINT RO']}` base_prc
INNER JOIN
      `{self.my_dict['GMS ENR PROCESS ID RO']}` prcs
    ON
      prcs.client_segment = 'Caremark'
      AND prcs.product = 'UCL'
      AND prcs.process_name = 'IMP_MODEL'
      AND prcs.process_status = 'active'
      AND DATE(prcs.process_ts) = Current_Date;

EXCEPTION WHEN ERROR THEN
IF flag = 'no_insert_pricing_table'
THEN
RAISE USING MESSAGE = "No records were inserted into table {self.my_dict['GMS ENR PRICING TABLE WR']}";
ELSEIF flag = 'no_insert_pricing_hist_table'
THEN
RAISE USING MESSAGE = "No records were inserted into table {self.my_dict['GMS ENR PRICING HIST WR']}";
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
            prc_runs.update_audit_prcs(f"{process_name}_PRICING_MAINTENANCE", my_dict)

        except Exception as err:
            prc_runs.update_audit_prcs(f"{process_name}_PRICING_MAINTENANCE", my_dict, err)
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