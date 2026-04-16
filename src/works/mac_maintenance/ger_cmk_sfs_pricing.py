# +
### ==================================================
###
### Script Name: PRC CMK SFS Pricing
###
### Description: This job create sfs pricing 
###
### Version: 1.0
###
### Date: 16-Oct-2025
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
    os.chdir("/home/sai/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/mac_maintenance")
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




import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())

def sfs_report(env = 'dev'):

    bucket_name = f"fdl-gdp-ae-ent-data-{env}"
    storage_client = storage.Client()
    bucket = storage_client.get_bucket(bucket_name)
    
    client = bigquery.Client()

    query = f"""Select count(*) as record_count
                from (
                select customer_id,vcml_id,scale_factor_new,transaction_type_cd,process_date from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_vcml_reference_work wrk
where wrk.Rec_Curr_Ind = 'Y'
  AND wrk.Transaction_Type_CD = '3'
  AND wrk.ETL_Processed_TimeStamp IS NULL
  AND wrk.Clone_VCML IS NULL and date(wrk.process_date) = current_date
and vcml_id like '%SX' and vcml_id not in (select distinct vcml_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_drug_sfs_pricing)


                )
                """
  
    results = client.query(query).result()

    record_count = [row['record_count'] for row in results][0]
    if record_count == 0:
        logging.info(f"No Missing SFS VCML's found in today's run: {datetime.today().date()}.")
    else:
        query = f"""
       
          
            select customer_id,vcml_id,scale_factor_new,transaction_type_cd,process_date from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_all_vcml_reference_work wrk
where  wrk.Rec_Curr_Ind = 'Y'
  AND wrk.Transaction_Type_CD = '3'
  AND wrk.ETL_Processed_TimeStamp IS NULL
  AND wrk.Clone_VCML IS NULL and date(wrk.process_date) = current_date
and vcml_id like '%SX' and vcml_id not in (select distinct vcml_id from anbc-{env}.fdl_gdp_ae_ent_enr_{env}.prc_cmk_drug_sfs_pricing)
        """
        

        results = client.query(query).result()
        rows = [dict(row) for row in results]
        res_df = pd.DataFrame(rows)

        tmp_dir = '/tmp/price_overrides'
        if not os.path.exists(tmp_dir):
            os.makedirs(tmp_dir)

        excel_filename = f"SFS_Survelliance_report_{datetime.today().date()}.xlsx"
        local_file_path = os.path.join(tmp_dir, excel_filename)

        res_df.to_excel(local_file_path, index=False, engine='openpyxl')

         # Upload to GCS
        gcs_file_name = f'algo_files/{excel_filename}'
        logging.info(f"Uploading file to bucket: {bucket_name}, path: {gcs_file_name}")
        blob = bucket.blob(gcs_file_name)
        try:
            blob.upload_from_filename(local_file_path)
            logging.info(f"VCML's are missing for SFS pricing. File uploaded to GCS: {gcs_file_name}")
        except Exception as e:
            logging.error(f"Failed to upload file to GCS: {str(e)}")
            raise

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

        logging.info(f"SFS Pricing had missing VCML's. File uploaded to GCS: {gcs_file_name}")

        if os.path.exists(local_file_path):
            os.remove(local_file_path)
env = 'prod'

class ger_sfs_pricing(FDPAnalyzer):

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
            

            
            query = f'''
            DELETE FROM {self.my_dict["GMS ENR SFS PRICING WR"]} WHERE TRUE;
  INSERT INTO {self.my_dict["GMS ENR SFS PRICING WR"]}


  ------------GET ALL THE DRUGS ON BASE MAC NEW AND ALSO GET THE AWP PRICE AND ATTACH TO NEW VCML--------------------------
  WITH specialty_vcmls as (
  select 
    customer_id, 
    wrk.scale_factor_new, 
    vcml_id,
    mac_gpi_cd, 
    mac_gppc_cd, 
    mac_ndc_lblr_id, 
    mac_ndc_prod_cd, 
    mac_ndc_pkg_cd, 
    mac.drug_id, 
    cast (awp_price  as numeric)as AWP_Price, 
    cast((gnrc_unt_cost_amt * scale_factor_new) as numeric) as scaled_price
  FROM {self.my_dict["GMS ENR VCML REF WORK RO"]} wrk
  JOIN {self.my_dict["GMS ENRV BASE MAC LIST RO"]} mac
  ON wrk.Base_MAC_List_ID_New = mac.MAC_LIST_ID
  left join {self.my_dict["GMS ENRV AWP PRICES RO"]} awp_prices
  on mac.drug_id = awp_prices.drug_id and mac.mac_gpi_cd = awp_prices.gpi_cd and brnd_gnrc_cd ='GNRC' --and gms_drug_price_type = 'AWP'
  where wrk.Rec_Curr_Ind = 'Y'
  AND wrk.Transaction_Type_CD = '3'
  AND wrk.ETL_Processed_TimeStamp IS NULL
  AND wrk.Clone_VCML IS NULL
  AND mac.STUS_CD = 'A'
  AND mac.CURR_IND = 'Y'
  AND mac.VALID_GPPC = 'Y'
  AND mac.MAC_EXPRN_DT > Current_Date
  AND date(wrk.process_date) = current_date and wrk.vcml_id like '%SX'
  --AND lower(chnl_ind) = 'specialty'
  --AND sfs_ovrd_ind = 'Y' 
  ),


  -------------------GET DISC RATE FOR ALL THE DRUGS CURRENTLY ( WILL BE CHANGED TO PULL ONLY ON FAF PROVIDED BY AMI) -----------------------

  spclty_disc_rates as (
  select distinct spclty_fee.drug_brnd_nm, b.customer_id, disc_rate, spclty_hist.spclt_ndc_cd, spclty_hist.spclt_gpi_cd, FAF_ID_SPCLT, MAC_EOS
  from {self.my_dict["SPECALTY DRUG FEE RO"]}  spclty_fee
  join {self.my_dict["CAG XREF MASTER RO"]} xref 
  on spclty_fee.LVL1_ACCT_ID = xref.level_1_id
  join {self.my_dict["SPECALTY DRUG HIST RO"]} spclty_hist
  on spclty_fee.DRUG_BRND_NM = spclty_hist.UNDERWRITING_DRUG_NM 
  join {self.my_dict["GMS ENR VCML REF WORK RO"]} b
  ON SUBSTR(xref.vcml1, 4, LENGTH(b.customer_id)) = b.customer_id
  --ON xref.vcml1 LIKE CONCAT('%', b.customer_id, '%')
  --AND b.vcml_id LIKE CONCAT('MAC', b.customer_id, '%')
  where spclty_fee.drug_prod_gid is not null 
  and mac_eos = 'TRUE' and spclty_hist.curr_ind = 'Y' and disc_rate not like '0.0' and disc_rate is not NULL
  ),
  
  --select * from spclty_disc_rates

  --------------------------------GET GPI LEVEL Disc Rate---------------------------------------------------------

  gpi_disc_rate as (
  select customer_id, faf_id_spclt, spclt_gpi_cd, max(disc_rate) as disc_rate
  from spclty_disc_rates
  group by customer_id, faf_id_spclt, spclt_gpi_cd
  )


  -------------------------------CALCULATE THE SFS PRICING FOR THE DRUGS ----------------------------------------------------------------------------
  Select *
    from (
  select distinct a.customer_id, a.vcml_id, a.mac_gpi_cd, a.mac_gppc_cd, a.mac_ndc_lblr_id, a.mac_ndc_prod_cd, a.mac_ndc_pkg_cd,a.drug_id,
  disc_rate, awp_price, 
  case 
    when awp_price is not null then awp_price * (1 - cast(coalesce(c.ovrd_disc_rate, disc_rate) as numeric)) 
    else null
  end as sfs_pricing, a.scaled_price, coalesce(awp_price * (1 - cast(disc_rate as numeric)), a.scaled_price) as final_price
  from specialty_vcmls a
  left join spclty_disc_rates b
  on a.drug_id = b.spclt_ndc_cd and a.mac_gpi_cd = b.spclt_gpi_cd and a.customer_id = b.customer_id
  left join {self.my_dict["SFS DRUG OVERRIDES RO"]} c
  on a.vcml_id = c.vcml_id and a.mac_gpi_cd =c.mac_gpi_cd and a.mac_gppc_cd = c.mac_gppc_cd and a.drug_id = c.drug_id
  where a.drug_id not like '%*%' 

  union distinct 

  select distinct a.customer_id, a.vcml_id, a.mac_gpi_cd, a.mac_gppc_cd, a.mac_ndc_lblr_id, a.mac_ndc_prod_cd, a.mac_ndc_pkg_cd,a.drug_id,
  disc_rate, awp_price, 
  case 
    when awp_price is not null  then awp_price * (1 - cast(coalesce(c.ovrd_disc_rate, disc_rate) as numeric)) 
    else null 
  end as sfs_pricing, a.scaled_price, coalesce(awp_price * (1 - cast(disc_rate as numeric)), a.scaled_price) as final_price
  from specialty_vcmls a
  left join gpi_disc_rate b
  on a.mac_gpi_cd = b.spclt_gpi_cd and a.customer_id = b.customer_id
  left join {self.my_dict["SFS DRUG OVERRIDES RO"]} c
  on a.vcml_id = c.vcml_id and a.mac_gpi_cd =c.mac_gpi_cd and a.mac_gppc_cd = c.mac_gppc_cd and a.drug_id = c.drug_id
  where a.drug_id like '%*%'
  )where sfs_pricing is not null;

'''

            print(query)
            query_job = client.query(query).result()

            print("Load completed successfully")

        except:
            print(traceback.format_exc())
            return_from_main = re.sub('[\\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

    
            

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=ger_sfs_pricing(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
