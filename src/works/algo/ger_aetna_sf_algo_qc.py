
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
### Author: Sai Gowtham Reddy Talakanti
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

lob = 'Aetna'
product = 'ger'
process_name = 'algo'
sub_process = 'sf'

sub_process_name = "SF"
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
                case when hard_locked_status is not null then hard_locked_status else '' end as hard_locked
                from `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.prc_aet_ger_drug_sf_algo_qc_check`
                where qc_failed_ind = 'Y'
                )"""
  
    results = client.query(query).result()

    record_count = [row['record_count'] for row in results][0]
    if record_count == 0:
        logging.info(f"No SF QC Failures Found: {datetime.today().date()}.")
    else:
        query = f"""
            with failed_reason as (
            select distinct customer_id, run_id, process_gid, concat(pricing_qc, multi_run, overlap_run, hard_locked ) as reason
            from (
            select customer_id, run_id, process_gid,
            case when pricing_qc_status is not null then pricing_qc_status else '' end as pricing_qc,
            case when multi_run_status is not null then multi_run_status else '' end as multi_run,
            case when overlap_run_status is not null then overlap_run_status else '' end as overlap_run,
            case when hard_locked_status is not null then hard_locked_status else '' end as hard_locked
            from `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.prc_aet_ger_drug_sf_algo_qc_check`
            where qc_failed_ind = 'Y' 
            )
            ),
            total_recs as (
            select a.process_gid, a.customer_id, a.run_id, count(*) as total_records
            from `anbc-{env}.fdl_gdp_ae_ent_stg_{env}.prc_aet_ger_drug_sf_algo_qc_check` a
            group by a.process_gid, a.customer_id, a.run_id
            )
            select a.process_gid, a.customer_id, a.run_id, b.reason, total_records
            from total_recs a
            join failed_reason b 
            on a.process_gid = b.process_gid and a.customer_id = b.customer_id and a.run_id = b.run_id
        """
        

        results = client.query(query).result()
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)

        tmp_dir = '/tmp/price_overrides'
        if not os.path.exists(tmp_dir):
            os.makedirs(tmp_dir)

        excel_filename = f"SF_QC_Failures_{datetime.today().date()}.xlsx"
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

        logging.info(f"SF QC Failures found. File uploaded to GCS: {gcs_file_name}")

        if os.path.exists(local_file_path):
            os.remove(local_file_path)

env = 'dev'


class prc_cmk_lp_cust_audit_report(FDPAnalyzer):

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
            prc_runs.load_prc_audit(f"{sub_process_name}_AUDIT_REPORT", self.my_dict)

            
            query = f'''
            TRUNCATE TABLE {self.my_dict["GMS ENR SF PRICE QC WR"]};
            INSERT INTO {self.my_dict["GMS ENR SF PRICE QC WR"]}
            
(
customer_id, mac_list_id, base_mac_list_id, scale_factor, eff_date, exprn_date,
run_id, process_gid, process_name, process_ts, pricing_qc_status, multi_run_status,
overlap_run_status, hard_locked_status, excluded_status, qc_failed_ind, valid_record_ind
)
SELECT
  customer_id
  , mac_list_id
  , base_mac_list_id
  , scale_factor
  , eff_date
  , exprn_date
  , run_id
  , process_gid
  , process_name
  , process_ts
  , pricing_qc_status
  , multi_run_status
  , overlap_run_status
  , hard_locked_status
  , excluded_status
  , CASE
      WHEN (pricing_qc_status IS NOT NULL OR multi_run_status IS NOT NULL
          OR overlap_run_status IS NOT NULL OR hard_locked_status IS NOT NULL
          OR excluded_status IS NOT NULL) THEN 'Y'
      ELSE 'N'
    END AS qc_failed_ind
  , CASE
      WHEN (pricing_qc_status IS NULL AND multi_run_status IS NULL
            AND overlap_run_status IS NULL AND hard_locked_status IS NULL
            AND excluded_status IS NULL) THEN 'Y'
      ELSE 'N'
    END AS valid_record_ind
FROM
(
  SELECT
    cp.customer_id
    , cp.mac_list_id
    , cp.base_mac_list_id
    , cp.scale_factor
    , cp.eff_date
    , cp.exprn_date
    , cp.run_id
    , cp.process_gid
    , cp.process_name
    , cp.process_ts
    , CASE
        WHEN (cp.mac_list_id IS NOT NULL AND LENGTH(cp.mac_list_id) <= 10)
            AND (cp.base_mac_list_id IS NOT NULL AND LENGTH(cp.base_mac_list_id) <= 10)
            AND (cp.scale_factor IS NOT NULL AND CAST(cp.scale_factor AS numeric) > 0)
            -- > 25% check
            -- > Duplicate Bounds info
            THEN NULL
        ELSE 'Pricing column values are either NULL or invalid'
      END AS pricing_qc_status
    , CASE
        WHEN COUNT(DISTINCT cp.run_id) OVER (PARTITION BY cp.customer_id, cp.mac_list_id) > 1 THEN 'Same MAC_LIST_ID exists with multiple run_ids'
        ELSE NULL
      END AS multi_run_status
    , CASE
        WHEN cp.customer_id in (SELECT DISTINCT customer_id FROM {self.my_dict["GMS ENR AUDIT LOG RO"]}
                WHERE load_success = 'SUCCESS' AND DATE(process_ts) >= CURRENT_DATE - 1)
            THEN 'Client already processed either yesterday or today'
        ELSE NULL
      END AS overlap_run_status
    , CASE
        WHEN cp.customer_id IN 
        (SELECT DISTINCT customer_id FROM {self.my_dict["GMS ENRV HARD LOCK CLIENTS RO"]}
                WHERE hard_lock_client_flag = 'Y')
            THEN 'Rejected - Hard Locked Client'
        ELSE NULL
      END AS hard_locked_status
    , CASE
        WHEN cp.base_mac_list_id <> ref.base_mac_list_id THEN 'Base MAC List ID mismatch'
        WHEN cp.scale_factor = ref.scale_factor THEN 'New & Existing Scale Factor are same'
        ELSE NULL
      END AS excluded_status
  FROM
    {self.my_dict["GMS ENR SF APPROVED RO"]} cp
  LEFT JOIN
    {self.my_dict["GMS ENRV VCML REF RO"]} ref
  ON
    ref.vcml_id = cp.mac_list_id
    AND ref.rec_curr_ind = 'Y'
);

  INSERT INTO {self.my_dict["GMS ENR SF PRICE QC  HIST WR"]}   
SELECT * FROM {self.my_dict["GMS ENR SF PRICE QC RO"]};

'''

            prc_runs.load_prc_audit_update(f"{sub_process_name}_QC_CHECK", self.my_dict)
            prc_runs.update_prc_id(f"{sub_process_name}_QC_CHECK", self.my_dict)
    
            
        except Exception as e:

            prc_runs.load_prc_audit_update(f"{sub_process_name}_QC_CHECK", self.my_dict, e)

            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='prod',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=prc_cmk_lp_cust_audit_report(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
