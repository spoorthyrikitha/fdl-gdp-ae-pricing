### =============================================
###
### Script Name: prc_cmk_glob_pricing_maintenance.py
###
### Description: This job updates the pricing for active GLOB MAC Lists
###
### Version: 1.0
###
### Date: 16-Feb-2025
###
### Author: Hrishikesh S. Pawar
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
product="GER"
process_name="adhoc"
sub_process="glob_maint"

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

TRUNCATE TABLE `{self.my_dict['GMS ENR PRC DRUG GLOB BASE WR']}`;
INSERT INTO `{self.my_dict['GMS ENR PRC DRUG GLOB BASE WR']}`
WITH base_pricing AS (
  SELECT
    * 
  FROM `{self.my_dict['GMS ENR GER OPT BASE MAC LISTS RO']}`
  WHERE mac_list_id = 'MAC382'
)
SELECT
  r1.mac_list_id
  , r1.mac_gpi_cd
  , r1.mac_gppc_cd
  , r1.mac_ndc_lblr_id
  , r1.mac_ndc_prod_cd
  , r1.mac_ndc_pkg_cd
  , r1.drug_id
  , r1.mac_seq_nbr
  , r1.chg_pgm_nm AS chg_pgm_nm
  , r1.chg_user_nm AS chg_user_nm
  , r1.curr_ind
  , r1.mac_cost_amt
  , r1.mac_eff_dt
  , r1.mac_exprn_dt
  , r1.mac_stus_cd
  , r1.rec_add_ts
  , r1.rec_chg_ts
  , r1.src_add_dt
  , r1.src_chg_ts
  , r1.valid_gppc
FROM
  base_pricing r1
WHERE valid_gppc = 'Y'
AND mac_list_id = 'MAC382'
AND trim(mac_stus_cd) = 'A'
AND trim(curr_ind) = 'Y'
AND mac_exprn_dt > Current_Date;

TRUNCATE TABLE `{self.my_dict['GMS ENR PRC DRUG GLOB MAINT STG WR']}`;
INSERT INTO `{self.my_dict['GMS ENR PRC DRUG GLOB MAINT STG WR']}`
SELECT distinct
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
  , temp.base_brnd_mac_cost_amt
  , temp.base_gnrc_mac_cost_amt
  , temp.base_mac_eff_dt
  , temp.base_mac_exprn_dt
  , temp.vcml_brnd_mac_cost_amt
  , temp.vcml_gnrc_mac_cost_amt
  , temp.vcml_mac_eff_dt
  , temp.vcml_mac_exprn_dt
  , temp.nadac_ndc_chrg_amt
  , temp.nadac_gpi_chrg_amt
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
  , temp.brnd_price_category
  , temp.gnrc_price_category
  , NULL brnd_change_percent
  , CASE
      WHEN COALESCE(temp.vcml_gnrc_mac_cost_amt, 0.00000) = 0.00000 THEN 0.00000
      ELSE ((temp.gnrc_calc_amt - temp.vcml_gnrc_mac_cost_amt) / temp.vcml_gnrc_mac_cost_amt) * 100
    END AS gnrc_change_percent
  , temp.final_mac_eff_dt
  , temp.final_mac_exprn_dt
  , temp.pricing_sent_flag
  , temp.run_id
  , temp.client_segment
  , temp.product_name
  , temp.process_gid
  , temp.process_name
  , temp.process_ts
  , temp.created_text_file_name

FROM
(
  select calc.*
  , NULL as brnd_calc_amt
  , CASE WHEN nadac_price IS NOT NULL THEN greatest(nadac_price, calc.vcml_gnrc_mac_cost_amt)
         WHEN nadac_price IS NULL THEN greatest(base_times_sf, non_null_floor_amt, calc.vcml_gnrc_mac_cost_amt)
    END AS gnrc_calc_amt
  , cast(NULL AS STRING) as brnd_price_category
  , CASE WHEN nadac_price IS NOT NULL AND nadac_price > calc.vcml_gnrc_mac_cost_amt then 'NADAC Price'
         WHEN nadac_price IS NOT NULL AND nadac_price <= calc.vcml_gnrc_mac_cost_amt then 'Current VCML Price'
         WHEN nadac_price IS NULL AND base_times_sf > non_null_floor_amt AND base_times_sf > calc.vcml_gnrc_mac_cost_amt then 'Base MAC times SF'
         WHEN nadac_price IS NULL AND non_null_floor_amt >= base_times_sf AND non_null_floor_amt >= calc.vcml_gnrc_mac_cost_amt then 'Floor price'
         WHEN nadac_price IS NULL AND calc.vcml_gnrc_mac_cost_amt >= base_times_sf AND calc.vcml_gnrc_mac_cost_amt > non_null_floor_amt then 'Current VCML Price'
         ELSE 'NA'
    END AS gnrc_price_category
  , calc.calc_eff_dt AS final_mac_eff_dt
  , calc.calc_exprn_dt AS final_mac_exprn_dt
  , 'Y' as pricing_sent_flag
  , CURRENT_TIMESTAMP() AS process_ts
  , 'GLOB_NADAC_maintenance_' || CAST(CURRENT_DATE AS STRING FORMAT 'MM-DD-YYYY') || '.txt' AS created_text_file_name

  FROM 
  (
    SELECT ref.customer_id AS customer_id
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
      , NULL AS base_brnd_mac_cost_amt
      , mac.mac_cost_amt AS base_gnrc_mac_cost_amt
      , mac.mac_eff_dt AS base_mac_eff_dt
      , mac.mac_exprn_dt AS base_mac_exprn_dt
      , NULL AS vcml_brnd_mac_cost_amt
      , IFNULL(vcml_price.mac_cost_amt, -1) AS vcml_gnrc_mac_cost_amt
      , vcml_price.mac_eff_dt AS vcml_mac_eff_dt
      , vcml_price.mac_exprn_dt AS vcml_mac_exprn_dt
      , floor_price as floor_amt
      , IFNULL(pr.floor_price,-1) AS non_null_floor_amt
      , pr.cap_price AS cap_amt
      , pr.rec_effective_date AS floor_eff_dt
      , pr.rec_expiration_date AS floor_exprn_dt
      , NULL AS brnd_price_ovrd_amt
      , NULL AS gnrc_price_ovrd_amt
      , CAST(NULL AS DATE) AS price_ovrd_eff_dt
      , CAST(NULL AS DATE) AS price_ovrd_exprn_dt
      , NADAC_NDC.chrg_amt as nadac_ndc_chrg_amt
      , NADAC_GPI.chrg_amt as nadac_gpi_chrg_amt
      , COALESCE(NADAC_NDC.chrg_amt,NADAC_GPI.chrg_amt) as nadac_price
      , IFNULL(mac.MAC_COST_AMT*REF.SCALE_FACTOR,-1) as base_times_sf
      , CURRENT_DATE + 2 AS calc_eff_dt
      , vcml_price.mac_exprn_dt AS calc_exprn_dt
      , 'GLOB-LA-' || FORMAT_TIMESTAMP('%Y%m%d%H%M%S', Current_timestamp()) AS run_id
      , 'Caremark' AS client_segment
      , 'GER' AS product_name
      , prcs.process_gid
      , 'adhoc' AS process_name
      , 'glob_maint' AS transaction_type_cd

    FROM
      `{self.my_dict['GMS ENR PRC DRUG GLOB BASE RO']}` mac
    INNER JOIN
      `{self.my_dict['GMS CMK VCML REFERENCE RO']}` ref
    ON
      ref.base_mac_list_id = mac.mac_list_id
      AND ref.rec_curr_ind = 'Y'
      AND ref.vcml_id='MACGLOBLA'
    
    LEFT JOIN
      `{self.my_dict['GMS CMK OUTPUT TEXT HIST RO']}` hist
      ON hist.mac_list_id = ref.vcml_id
      AND hist.mac_gpi_cd = mac.mac_gpi_cd
      AND hist.mac_gppc_cd = mac.mac_gppc_cd
      AND hist.drug_id = mac.drug_id
      AND hist.created_text_file_name like '%daily_maintenance%'
      AND cast(hist.process_ts as date) >= current_date - 2     

    LEFT JOIN
    (
      select drug.drug_prod_gid, drug.gpi_cd, drug.drug_id, trunc(chrg.chrg_amt ,4) as chrg_amt
    from `{self.my_dict['GMS DRUG CHRG RO']}` chrg
    inner join 
    `{self.my_dict['GMS DRUG DENORM RO']}` drug
    on chrg.drug_prod_gid = drug.drug_prod_gid
    where chrg.CHRG_BASIS_QLFR = 'NADAC' and chrg.CHRG_UOM = 'UNIT' and LATEST_CHRG_AMT_IND = 'Y' and current_date between chrg.eff_dt and chrg.exprn_dt
    and drug.gpi_cd in (select mac_gpi_cd from `{self.my_dict['GMS ENR PRC DRUG GLOB BASE RO']}`)
    ) nadac_ndc
    ON trim(nadac_ndc.gpi_cd) = trim(mac.mac_gpi_cd)
    and trim(nadac_ndc.drug_id) = trim(mac.drug_id)
    and mac.drug_id <> '***********'

    LEFT JOIN
    (
      select drug.gpi_cd, trunc(min(chrg.chrg_amt),4) as chrg_amt
    from `{self.my_dict['GMS DRUG CHRG RO']}` chrg
    inner join 
    `{self.my_dict['GMS DRUG DENORM RO']}` drug
    on chrg.drug_prod_gid = drug.drug_prod_gid
    where chrg.CHRG_BASIS_QLFR = 'NADAC' and chrg.CHRG_UOM = 'UNIT' and LATEST_CHRG_AMT_IND = 'Y' and current_date between chrg.eff_dt and chrg.exprn_dt
    and drug.gpi_cd in (select mac_gpi_cd from `{self.my_dict['GMS ENR PRC DRUG GLOB BASE RO']}`)
    group by 1
    ) nadac_gpi
    ON trim(nadac_gpi.gpi_cd) = trim(mac.mac_gpi_cd)
    and mac.drug_id = '***********'

    LEFT JOIN
      `{self.my_dict['GMS DRUG MAC HIST RO']}` vcml_price
    ON
      vcml_price.mac_list_id = ref.vcml_id
      AND trim(vcml_price.mac_gpi_cd) = mac.mac_gpi_cd
      AND trim(vcml_price.mac_gppc_cd) = mac.mac_gppc_cd
      AND trim(vcml_price.drug_id) = mac.drug_id
      AND vcml_price.mac_exprn_dt > Current_Date
      AND trim(vcml_price.mac_stus_cd) = 'A'
      AND trim(vcml_price.curr_ind) = 'Y'

    LEFT JOIN
      `{self.my_dict['GMS PRC REC REF MRG RO']}` pr
    ON
      pr.vcml_id = ref.vcml_id
      AND pr.mac_gpi_cd = mac.mac_gpi_cd
      AND pr.mac_gppc_cd = mac.mac_gppc_cd
      AND pr.drug_id = mac.drug_id
      AND pr.rec_curr_ind = 'Y'
      AND pr.rec_expiration_date = '2039-12-31'
      AND pr.floor_price <> 0.00000
      AND Current_Date BETWEEN pr.rec_effective_date AND pr.rec_expiration_date

    INNER JOIN
      `{self.my_dict['GMS ENR PROCESS ID RO']}` prcs
    ON
      prcs.client_segment = 'Caremark'
      AND prcs.product = 'GER'
      AND prcs.process_name = 'GLOB_MAINT'
      AND prcs.process_status = 'active'
      AND DATE(prcs.process_ts) = Current_Date
    WHERE hist.mac_list_id IS NULL
  ) calc
)temp
;

-- if no data found; then no mac maintenance is needed
-- else run the mac maintenance process
IF @@row_count > 0
THEN

TRUNCATE TABLE `{self.my_dict['GMS ENR PRC DRUG GLOB MAINT WR']}`;

insert into `{self.my_dict['GMS ENR PRC DRUG GLOB MAINT WR']}`
select stg.*
from `{self.my_dict['GMS ENR PRC DRUG GLOB MAINT STG RO']}` stg
left join
`{self.my_dict['GMS DRUG MAC HIST RO']}` vcml_price
  ON
    vcml_price.mac_list_id = stg.mac_list_id
    AND trim(vcml_price.mac_gpi_cd) = stg.mac_gpi_cd
    AND trim(vcml_price.mac_gppc_cd) = stg.mac_gppc_cd
    AND trim(vcml_price.drug_id) = stg.drug_id
    AND vcml_price.mac_cost_amt = stg.gnrc_calc_amt
    AND vcml_price.mac_exprn_dt > Current_Date
    AND trim(vcml_price.mac_stus_cd) = 'A'
    AND trim(vcml_price.curr_ind) = 'Y'
where vcml_price.mac_list_id IS NULL;

-- if no data found; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_pricing_table';
SELECT 1/0;
END IF;


-- Insert into historical table
INSERT INTO `{self.my_dict['GMS ENR PRICING HIST WR']}`
SELECT
  customer_id, chnl_ind, base_mac_list_id, brnd_scale_factor, gnrc_scale_factor, mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id,
mac_ndc_prod_cd, mac_ndc_pkg_cd, drug_id, base_brnd_mac_cost_amt as base_brnd_unt_cost_amt, base_gnrc_mac_cost_amt as base_gnrc_unt_cost_amt, base_mac_eff_dt, base_mac_exprn_dt, vcml_brnd_mac_cost_amt as vcml_brnd_unt_cost_amt,
vcml_gnrc_mac_cost_amt as vcml_gnrc_unt_cost_amt, vcml_mac_eff_dt, vcml_mac_exprn_dt, floor_amt, cap_amt, floor_eff_dt, floor_exprn_dt, brnd_price_ovrd_amt, gnrc_price_ovrd_amt,
price_ovrd_eff_dt, price_ovrd_exprn_dt, brnd_calc_amt, gnrc_calc_amt, NULL as mac_apeal_cd, NULL as brnd_unt_cost_amt, NULL as gnrc_unt_cost_amt, brnd_price_category, gnrc_price_category, brnd_change_percent, gnrc_change_percent, final_mac_eff_dt, final_mac_exprn_dt, NULL as medd_client_indicator,pricing_sent_flag, run_id, lob, product_name, process_gid, process_name, process_ts, created_text_file_name
FROM
  `{self.my_dict['GMS ENR PRC DRUG GLOB MAINT RO']}`
WHERE
  DATE(process_ts) = CURRENT_DATE();


-- if no data found; raise error
IF @@row_count = 0
THEN
SET flag = 'no_insert_pricing_hist_table';
SELECT 1/0;
END IF;

INSERT INTO `{self.my_dict['GMS ENR PRC DRUG GLOB MAINT HIST WR']}`
SELECT maint.* except(process_ts,process_gid),
  CURRENT_TIMESTAMP() AS process_ts,
  '' AS process_gid -- prcs.process_gid AS process_gid
FROM `{self.my_dict['GMS ENR PRC DRUG GLOB MAINT RO']}` AS maint
LEFT JOIN `{self.my_dict['GMS ENR PROCESS ID RO']}` AS prcs
  ON prcs.client_segment = 'Caremark'
 AND prcs.product = 'GLOB'
 AND prcs.process_name = 'IMP_MODEL'
 AND prcs.process_status = 'active'
 AND DATE(prcs.process_ts) = CURRENT_DATE();

ELSE
SELECT 'No Data Found' AS message;
END IF;



EXCEPTION WHEN ERROR THEN
IF flag = 'no_insert_pricing_table'
THEN
RAISE USING MESSAGE = "No records were inserted into table {self.my_dict['GMS ENR PRC DRUG GLOB MAINT WR']}";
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