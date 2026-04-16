# +
### ==================================================
###
### Script Name: PRC CMK MEDD REPORTING
###
### Description: This job splits rxclaim files
###
### Version: 1.0
###
### Date: 22-May-2025
###
### Author: Abhishek Teli
###
### ==============================================


import os
import sys
import pyspark
from google.cloud import bigquery, storage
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
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
from openpyxl.styles import Font, Alignment, Border, Side, PatternFill
from openpyxl import load_workbook
import logging
from datetime import datetime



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
product = 'ger'
process_name = 'algo'
sub_process = 'lp_psot'

sub_process_name = "LP_PSOT"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)


spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), F.StringType())


def check_qc_failures(env = 'dev'):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client()
    bucket = storage_client.get_bucket(bucket_name)
    
    client = bigquery.Client()

    query = f"""Select count(*) as record_count
                from (
                select customer_id, run_id, process_gid,
                case when pricing_qc_status is not null then pricing_qc_status else '' end as pricing_qc,
                case when multi_run_status is not null then multi_run_status else '' end as multi_run,
                case when overlap_run_status is not null then overlap_run_status else '' end as overlap_run,
                case when hard_locked_status is not null then hard_locked_status else '' end as hard_locked,
                case when future_dated_status is not null then future_dated_status else '' end as future_dated,
                from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_lp_psot_qc_check`
                where qc_failed_ind = 'Y' 
                )"""
  
    results = client.query(query).result()

    record_count = [row['record_count'] for row in results][0]
    if record_count == 0:
        logging.info(f"No QC Failures Found: {datetime.today().date()}.")
    else:
        query = f"""
            with failed_reason as (
            select distinct customer_id as Client_ID, run_id as Run_ID, process_gid as Process_GID, 
            concat(pricing_qc, multi_run, overlap_run, hard_locked, future_dated) as Reason
            from (
            select customer_id, run_id, process_gid,
            case when pricing_qc_status is not null then pricing_qc_status else '' end as pricing_qc,
            case when multi_run_status is not null then multi_run_status else '' end as multi_run,
            case when overlap_run_status is not null then overlap_run_status else '' end as overlap_run,
            case when hard_locked_status is not null then hard_locked_status else '' end as hard_locked,
            case when future_dated_status is not null then future_dated_status else '' end as future_dated
            from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_lp_psot_qc_check`
            where qc_failed_ind = 'Y'  
            )
            ),
            total_recs as (
            select a.process_gid, a.customer_id, a.run_id, count(*) as total_records
            from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_ger_drug_lp_psot_qc_check` a
            WHERE  (run_id like 'LP%' OR  run_id like 'ALP%')
            group by a.process_gid, a.customer_id, a.run_id
            )
            select a.process_gid, a.customer_id, a.run_id, b.reason, total_records
            from total_recs a
            join failed_reason b 
            on a.process_gid = b.process_gid and a.customer_id = b.Client_ID and a.run_id = b.run_id
        """
        

        results = client.query(query).result()
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)

        tmp_dir = '/tmp/price_overrides'
        if not os.path.exists(tmp_dir):
            os.makedirs(tmp_dir)

        excel_filename = f"LP_PSOT_QC_Failures_{datetime.today().date()}.xlsx"
        local_file_path = os.path.join(tmp_dir, excel_filename)

        res_df.to_excel(local_file_path, index=False, engine='openpyxl')
        gcs_file_name = f'algo_files/{excel_filename}'

        wb = load_workbook(local_file_path)
        ws = wb.active

        header_fill = PatternFill(start_color='007BFF', end_color='007BFF', fill_type='solid')
        border = Border(left=Side(style='thin', color='000000'),
                        right=Side(style='thin', color='000000'),
                        top=Side(style='thin', color='000000'),
                        bottom=Side(style='thin', color='000000')
        )

        for cell in ws[1]:
            cell.fill = header_fill
            cell.font = Font(bold=True, color='FFFFFF')
            cell.border = border
            
        for row in ws.iter_rows(min_row=2, max_row=ws.max_row, max_col=ws.max_column):
            for cell in row:
                cell.border = border

        wb.save(local_file_path)

        gcs_file_name = f'algo_files/{excel_filename}'
        bucket = storage_client.get_bucket(bucket_name)
        blob = bucket.blob(gcs_file_name)
        blob.upload_from_filename(local_file_path)

        logging.info(f"QC Failures found. File uploaded to GCS: {gcs_file_name}")

        if os.path.exists(local_file_path):
            os.remove(local_file_path)

env = 'prod'
class prc_cmk_lp_psot_qc(FDPAnalyzer):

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
            Truncate table {mydict["GMS ENR LP PRICE QC WR"]}  
            
              
            """
            client = bigquery.Client()
            results = client.query(query).result()

            prc_runs.load_audit_prcs(f"{sub_process_name}_QC_CHECK", mydict)
            query ="""
INSERT INTO `anbc-prod.fdl_gdp_ae_ent_enr_prod.prc_cmk_ger_drug_lp_cust_qc_check`
(
customer_id, mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, eff_date, exprn_date,
brnd_macprc, gnrc_macprc, brnd_currentmac, gnrc_currentmac, run_id, product_name, process_gid,
process_name, process_ts, pricing_qc_status, multi_run_status, overlap_run_status,
termed_status, hard_locked_status, excluded_status, future_dated_status,
qc_failed_ind, valid_record_ind
)
SELECT
  customer_id
  , mac_list_id
  , mac_gpi_cd
  , mac_gppc_cd
  , drug_id
  , eff_date
  , exprn_date
  , brnd_macprc
  , gnrc_macprc
  , brnd_currentmac
  , gnrc_currentmac
  , run_id
  , product_name
  , process_gid
  , process_name
  , process_ts
  , pricing_qc_status
  , multi_run_status
  , overlap_run_status
  , termed_status
  , hard_locked_status
  , excluded_status
  , CAST (future_dated_status AS STRING) AS future_dated_status
  , CASE
      WHEN (pricing_qc_status IS NOT NULL OR multi_run_status IS NOT NULL
            OR overlap_run_status IS NOT NULL OR hard_locked_status IS NOT NULL OR future_dated_status IS NOT NULL) THEN 'Y'
      ELSE 'N'
    END AS qc_failed_ind,
  # modified valid_record_ind for future dated records to be marked as valid as part of CMPSS Future Stacking
  #  CASE
  #     WHEN (pricing_qc_status IS NULL AND multi_run_status IS NULL
  #           AND overlap_run_status IS NULL AND termed_status IS NULL
  #           AND hard_locked_status IS NULL AND excluded_status IS NULL
  #           AND future_dated_status IS NULL) THEN 'Y'
  #     ELSE 'N'
  #   END AS valid_record_ind
CASE
  WHEN (pricing_qc_status IS NULL 
       AND multi_run_status IS NULL
       AND overlap_run_status IS NULL 
       AND termed_status IS NULL
       AND hard_locked_status IS NULL 
       AND excluded_status IS NULL
       AND future_dated_status IS NULL
       ) THEN 'Y'
  ELSE 'N'
END AS valid_record_ind
FROM
(
  SELECT
    lp.customer_id
    , lp.mac_list_id
    , lp.mac_gpi_cd
    , lp.mac_gppc_cd
    , lp.drug_id
    , lp.eff_date
    , lp.exprn_date
    , lp.brnd_macprc
    , lp.gnrc_macprc
    , lp.brnd_currentmac
    , lp.gnrc_currentmac
    , lp.run_id
    , 'GER' AS product_name
    , lp.process_gid
    , lp.process_name
    , lp.process_ts
    , CASE
        WHEN (lp.mac_list_id IS NOT NULL AND LENGTH(lp.mac_list_id) <= 10)
            AND (lp.mac_gpi_cd IS NOT NULL AND LENGTH(lp.mac_gpi_cd) = 14)
            AND (lp.mac_gppc_cd IS NOT NULL AND LENGTH(lp.mac_gppc_cd) = 8)
            AND (lp.drug_id IS NOT NULL AND LENGTH(lp.drug_id) = 11)
            AND (lp.brnd_macprc IS NULL OR lp.brnd_macprc > 0)
            AND (lp.gnrc_macprc IS NULL OR lp.gnrc_macprc > 0)
            THEN NULL
        ELSE 'Pricing column values are either NULL or invalid'
      END AS pricing_qc_status
    , CASE
        WHEN COUNT(DISTINCT lp.run_id) OVER (PARTITION BY lp.customer_id, lp.mac_list_id, lp.mac_gpi_cd, lp.mac_gppc_cd, lp.drug_id) > 1 THEN 'Same pricing record exists with multiple run_ids'
        ELSE NULL
      END AS multi_run_status
    , CASE
        WHEN prcng.customer_id IS NOT NULL 
            THEN 'Client and drugs already processed either yesterday or today'
        ELSE NULL
      END AS overlap_run_status
    , CASE
        WHEN base_price.mac_exprn_dt <= CURRENT_DATE THEN 'Drug expired on BaseMAC'
        WHEN ref.vcml_id IS NULL THEN 'VCML not found or termed in VCML Reference table'
        WHEN base_price.mac_list_id IS NULL THEN 'Pricing not found in BaseMAC for the GPI/NDC combination'
        ELSE NULL
      END AS termed_status
    , CASE
        WHEN lp.customer_id IN (SELECT DISTINCT customer_id FROM `anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_prc_cmk_hard_locked_clients`
                WHERE hard_lock_client_flag = 'Y')
            THEN 'Rejected - Hard Locked Client'
        ELSE NULL
      END AS hard_locked_status
    , CASE
        WHEN pricing_hist.mac_list_id IS NOT NULL THEN 'Rejected as part of MAC Maintenance exclusion'
        ELSE NULL
      END AS excluded_status
    ,  NULL AS future_dated_status
       
  FROM
    `anbc-prod.fdl_gdp_ae_ent_stg_prod.prc_cmk_ger_drug_lp_cust_approved` lp
  LEFT JOIN
    `anbc-prod.fdl_ent_cnfv_prod.gms_v_ger_opt_vcml_reference_lp` ref
  ON
    ref.vcml_id = lp.mac_list_id
    AND ref.rec_curr_ind = 'Y'
  LEFT JOIN
    `anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_base_mac_lists` base_price
  ON
    base_price.mac_list_id = ref.base_mac_list_id
    AND base_price.mac_gpi_cd = lp.mac_gpi_cd
    AND base_price.mac_gppc_cd = lp.mac_gppc_cd
    AND base_price.drug_id = lp.drug_id
    AND base_price.valid_gppc = 'Y'
    AND base_price.mac_stus_cd = 'A'
    AND base_price.curr_ind = 'Y'
  LEFT JOIN
    `anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_base_mac_lists` vcml_price
  ON
    vcml_price.mac_list_id = lp.mac_list_id
    AND vcml_price.mac_gpi_cd = lp.mac_gpi_cd
    AND vcml_price.mac_gppc_cd = lp.mac_gppc_cd
    AND vcml_price.drug_id = lp.drug_id
    AND vcml_price.valid_gppc = 'Y'
    AND vcml_price.mac_stus_cd = 'A'
    AND vcml_price.curr_ind = 'Y'
  LEFT JOIN (
    SELECT
      DISTINCT mnt.mac_list_id
      , mnt.mac_gpi_cd
      , mnt.mac_gppc_cd
      , mnt.drug_id
      --, mnt.process_ts
    FROM
      `anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_prc_cmk_output_text_files_hist` mnt
    INNER JOIN
      `anbc-prod.fdl_gdp_ae_ent_stg_prod.prc_cmk_ger_drug_lp_cust_approved` lp
    ON
      lp.mac_list_id = mnt.mac_list_id
      AND lp.mac_gpi_cd = mnt.mac_gpi_cd
      AND lp.mac_gppc_cd = mnt.mac_gppc_cd
      AND lp.drug_id = mnt.drug_id
    WHERE
      mnt.created_text_file_name like '%maintenance%'
      AND DATE(mnt.process_ts) >= DATE(lp.ds_timestamp) - 2
  ) pricing_hist
  ON
    pricing_hist.mac_list_id = lp.mac_list_id
    AND pricing_hist.mac_gpi_cd = lp.mac_gpi_cd
    AND pricing_hist.mac_gppc_cd = lp.mac_gppc_cd
    AND pricing_hist.drug_id = lp.drug_id
  LEFT JOIN 
   (
   select  DISTINCT   
   audit.customer_id,
   prc.mac_list_id,
   prc.mac_gpi_cd,
   prc.mac_gppc_cd,
   prc.drug_id
   from
   `anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_prc_cmk_output_text_files_hist` prc
   INNER JOIN 
   `anbc-prod.fdl_gdp_ae_ent_enr_prod.prc_cmk_pricing_audit_report` audit 
   ON audit.mac_list_id = prc.mac_list_id
   where DATE(prc.process_ts) >= CURRENT_DATE - 1 AND audit.load_success = 'SUCCESS' AND DATE(audit.process_ts) >= CURRENT_DATE - 1
    ) prcng
   ON
   lp.mac_list_id = prcng.mac_list_id
   AND lp.mac_gpi_cd = prcng.mac_gpi_cd
   AND lp.mac_gppc_cd = prcng.mac_gppc_cd
   AND lp.drug_id = prcng.drug_id
  )
;




"""            
            results = client.query(query).result()

            prc_runs.update_audit_prcs(f"{sub_process_name}_QC_CHECK", mydict)


            qc_hist = f"""
            INSERT INTO {mydict["GMS ENR LP PRICE QC HIST WR"]}
            SELECT * FROM {mydict["GMS ENR LP PRICE QC WR"]}
            
            """
            results = client.query(qc_hist).result()

            check_qc_failures(env)
            
        except Exception as e:

            prc_runs.update_audit_prcs(f"{sub_process_name}_QC_CHECK", mydict, e)

            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=prc_cmk_lp_psot_qc(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project

    myProcessor.processing()

