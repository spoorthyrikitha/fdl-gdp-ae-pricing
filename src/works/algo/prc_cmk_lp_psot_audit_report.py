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
from datetime import datetime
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
import logging
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
from openpyxl.styles import Font, Alignment, Border, Side, PatternFill
from openpyxl import load_workbook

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

client = bigquery.Client()


def check_audit_failures(env = 'dev'):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client()
    bucket = storage_client.get_bucket(bucket_name)

    query = f"""Select count(*) as record_count
                from (
                select customer_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_pricing_audit_report
                where load_success = 'FAILED' and (run_id like 'LP%' OR  run_id like 'ALP%' or run_id like 'SPLP%')and process_gid in (
                select process_gid
                from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
                where client_segment = 'Caremark' and product = 'GER' and process_name = 'LP_PSOT'
                order by process_ts desc limit 1)
            )"""

    results = client.query(query).result()

    record_count = [row['record_count'] for row in results][0]
    if record_count == 0:
        logging.info(f"No Audit Failures found today: {datetime.today().date()}")

    else:
        query = f"""
            select distinct process_gid, customer_id, run_id
            from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_pricing_audit_report
            where load_success = 'FAILED'and (run_id like 'LP%' OR  run_id like 'ALP%') and process_gid in (
            select process_gid
            from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
            where client_segment = 'Caremark' and product = 'GER' and process_name = 'LP_PSOT'
            order by process_ts desc limit 1
            )
        """
            

        results = client.query(query).result()
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)

        tmp_dir = '/tmp/price_overrides'
        if not os.path.exists(tmp_dir):
            os.makedirs(tmp_dir)

        excel_filename = f"LP_PSOT_AUDIT_FAILURES_{datetime.today().date()}.xlsx"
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

        logging.info(f"Audit Failure found. File uploaded to GCS: {gcs_file_name}")

        if os.path.exists(local_file_path):
            os.remove(local_file_path)

def audit_medd_report(env = 'dev'):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client()
    bucket = storage_client.get_bucket(bucket_name)

    current_year = datetime.today().year

    query = f"""Select count(*) as record_count
                from (
                select customer_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_pricing_audit_report
                where load_success = 'SUCCESS' and (run_id like 'LP%' OR  run_id like 'ALP%' or run_id like 'SPLP%') and process_gid in (
                select process_gid
                from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
                where client_segment = 'Caremark' and product = 'GER' and process_name = 'LP_PSOT'
                order by process_ts desc limit 1
                )
            and medd_client_indicator = 'Y'
            )"""
    
    results = client.query(query).result()        

    record_count = [row['record_count'] for row in results][0]
    if record_count == 0:
        logging.info(f"No MEDD Clients found today: {datetime.today().date()}")
        email_subject = f"No MEDD Clients found in LP Custom run: {datetime.today().date()}."
        email_body = f"""
        <p>No MEDD Clients found in LP Custom's current run: {datetime.today().date()}.</p> 
        """

    else:
        query = f"""
            select customer_id as CLIENT_ID, 
            b.client_name as CLIENT_NAME,
            sum(total_records_received) as TOTAL_RECORDS_RECEIVED, 
            sum(total_records_sent_to_rxclaim) as TOTAL_RECORDS_SENT_TO_RXCLAIM, 
            sum(total_termed_records) as TOTAL_TERMED_RECORDS, 
            sum(generic_floors_used) as FLOORS_USED, 
            sum(generic_overrides_used) as OVERRIDES_USED, 
            sum(total_excluded) as MAC_MAINTENANCE,
            SUM(total_future_dated_overlaps) as TOTAL_FUTURE_DATED_OVERLAPS,
            a.run_id as RUN_ID, 
            sum(generic_total_inc_records) as INCREASES, 
            string_agg(distinct cast(inc_go_live_dt as string), ', ') as INC_GO_LIVE_DATE,
            sum(generic_total_dec_records) as DECREASES, 
            string_agg(distinct cast(dec_go_live_dt as string), ', ') as DEC_GO_LIVE_DATE,
            sum(generic_total_no_chg_records) as NO_CHANGE,
            string_agg(distinct cast(no_chg_go_live_dt as string), ', ') as NO_CHG_GO_LIVE_DATE
            from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_pricing_audit_report` a
            join (
            select distinct client_id_list, client_name, run_id
            from `anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.pm_run_review_status`
            ) b
            on a.customer_id = b.client_id_list and a.run_id = b.run_id
            where load_success = 'SUCCESS' and (a.run_id like 'LP%' OR  a.run_id like 'ALP%' or a.run_id like 'SPLP%')and process_gid in (
            select process_gid
            from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
            where client_segment = 'Caremark' and product = 'GER' and process_name = 'LP_PSOT'
            order by process_ts desc limit 1)
            and medd_client_indicator = 'Y'
            group by customer_id, client_name, run_id"""
        

        results = client.query(query).result()
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)

        tmp_dir = '/tmp/price_overrides'
        if not os.path.exists(tmp_dir):
            os.makedirs(tmp_dir)

        excel_filename = f"LP_PSOT_MEDD_{datetime.today().date()}.xlsx"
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

        logging.info(f"MEDD Clients found. File uploaded to GCS: {gcs_file_name}")

        if os.path.exists(local_file_path):
            os.remove(local_file_path)


def audit_non_medd_report(env = 'dev'):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client()
    bucket = storage_client.get_bucket(bucket_name)
    
    current_year = datetime.today().year

    query = f"""Select count(*) as record_count
                from (
                select customer_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_pricing_audit_report
                where load_success = 'SUCCESS' and (run_id like 'LP%' OR  run_id like 'ALP%' or run_id like 'SPLP%') and process_gid in (
                select process_gid
                from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
                where client_segment = 'Caremark' and product = 'GER' and process_name = 'LP_PSOT'
                order by process_ts desc limit 1)
            and medd_client_indicator = 'N'
            )"""
    
    results = client.query(query).result()

    record_count = [row['record_count'] for row in results][0]

    print(f"records_count: {record_count}")

    if record_count == 0:
        logging.info(f"No Non-MEDD Clients found today: {datetime.today().date()}")
    else:
        query = f"""
            select customer_id as CLIENT_ID, 
            b.client_name as CLIENT_NAME,
            sum(total_records_received) as TOTAL_RECORDS_RECEIVED, 
            sum(total_records_sent_to_rxclaim) as TOTAL_RECORDS_SENT_TO_RXCLAIM, 
            sum(total_termed_records) as TOTAL_TERMED_RECORDS, 
            sum(generic_floors_used) as FLOORS_USED, 
            sum(generic_overrides_used) as OVERRIDES_USED, 
            sum(total_excluded) as MAC_MAINTENANCE,
            SUM(total_future_dated_overlaps) as TOTAL_FUTURE_DATED_OVERLAPS,
            a.run_id as RUN_ID, 
            sum(generic_total_inc_records) as INCREASES, 
            string_agg(distinct cast(inc_go_live_dt as string), ', ') as INC_GO_LIVE_DATE,
            sum(generic_total_dec_records) as DECREASES, 
            string_agg(distinct cast(dec_go_live_dt as string), ', ') as DEC_GO_LIVE_DATE,
            sum(generic_total_no_chg_records) as NO_CHANGE,
            string_agg(distinct cast(no_chg_go_live_dt as string), ', ') as NO_CHG_GO_LIVE_DATE
            from `anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_pricing_audit_report` a
            join (
            select distinct client_id_list, client_name, run_id
            from `anbc-{env}.fdl_gdp_ae_ent_enrv_{env}.pm_run_review_status`
            ) b
            on a.customer_id = b.client_id_list and a.run_id = b.run_id
            where load_success = 'SUCCESS' and process_gid in (
            select process_gid
            from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_process_gid
            where client_segment = 'Caremark' and product = 'GER' and process_name = 'LP_PSOT'
            order by process_ts desc limit 1)
            and medd_client_indicator = 'N' and (a.run_id like 'LP%' OR  a.run_id like 'ALP%' or a.run_id like 'SPLP%')
            group by customer_id, client_name, run_id
            """
            


        results = client.query(query).result()
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)

        tmp_dir = '/tmp/price_overrides'
        if not os.path.exists(tmp_dir):
            os.makedirs(tmp_dir)

        excel_filename = f"LP_PSOT_NON_MEDD_{datetime.today().date()}.xlsx"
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

        logging.info(f"Non MEDD Clients found. File uploaded to GCS: {gcs_file_name}")

        if os.path.exists(local_file_path):
            os.remove(local_file_path)

env = 'prod'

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

            mydict = self.my_dict
            prc_runs.load_audit_prcs(f"{sub_process_name}_AUDIT_REPORT", mydict)
            prc_runs.algo_trigger_process(f"{sub_process_name}_AUDIT_REPORT", "pricing_audit_report", mydict)
            prc_runs.update_audit_prcs(f"{sub_process_name}_AUDIT_REPORT", mydict)

            check_audit_failures(env)
            audit_medd_report(env)
            audit_non_medd_report(env)
    
            
        except Exception as e:

            prc_runs.update_audit_prcs(f"{sub_process_name}_AUDIT_REPORT", mydict, e)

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
