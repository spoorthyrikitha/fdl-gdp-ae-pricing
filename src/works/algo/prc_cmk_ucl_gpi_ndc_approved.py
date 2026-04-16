
# +
### ==================================================
###
### Script Name: prc_cmk_ucl_gpi_ndc_approved
###
### Description: this job inserts approved gpi ndc data into the approved table
###
### Version: 1.0
###
### Date: 
###
### Author: Aboorva Sathishkumar
###
### ==============================================


import os
import sys
import pyspark
from pyspark import SparkContext
from pyspark.sql import SparkSession
from google.cloud import bigquery, storage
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



import pyspark.sql.functions as F  
from pyspark.sql.types import StructType, StringType, StructField  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), F.StringType())


lob = 'caremark'
product = 'ucl'
process_name = 'adhoc'
sub_process = 'gpi_ndc'

sub_process_name = "GPI_NDC"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)
client = bigquery.Client()

# def load_files(env):

#     import csv

#     spark = SparkSession.builder.appName("GPI_NDC_PRICING_LOAD").getOrCreate()

#     bucket_name = f"fdl-gdp-ae-ent-data-{env}"
#     xlsx_blob_name = f"gpi_ndc/GPI_NDC_PRICING.xlsx"
#     csv_blob_name = f"gpi_ndc/GPI_NDC_PRICING.csv"
#     table_id = f"anbc-{env}.fdl_gdp_ae_ent_stg_{env}.prc_cmk_gpi_ndc_pricing"
    
#     local_xlsx_path = f"/tmp/temp.xlsx"
#     local_csv_path = f"/tmp/temp.csv"

#     storage_client = storage.Client()
#     bucket = storage_client.bucket(bucket_name)
#     xlsx_blob = bucket.blob(xlsx_blob_name)
#     xlsx_blob.download_to_filename(local_xlsx_path)

#     df = pd.read_excel(local_xlsx_path, engine='openpyxl')

#     table = client.get_table(table_id)

#     df.columns = df.columns.str.lower()
    
#     bq_fields = [field.name for field in table.schema]

#     df = df[bq_fields]  # Keep only the columns that match the BigQuery table schema

#     df = df.astype(str)

#     columns = df.columns.tolist()

#     schema = StructType([StructField(col, StringType(), True) for col in columns])

#     df_spark = spark.createDataFrame(df, schema=schema)

#     df_spark.write.format("bigquery").option("table", table_id).option("temporaryGcsBucket", f"fdl-gdp-ae-ent-data-{env}").mode("overwrite").save()

# env = 'prod'

class prc_cmk_tru_gpi_ndc_approved(FDPAnalyzer):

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

            prc_runs.load_audit_prcs(f"{sub_process_name}_APPROVED_INSERT", mydict)

            # gpi_query = f"""
            #     delete from {my_dict["GMS ENR LP GPI NDC APPROVED WR"]} where true
            #     """
            # results = client.query(gpi_query).result()

            # load_files(env)

            app_query = f"""



            TRUNCATE TABLE `{my_dict["GMS ENR LP APPROVED WR"]}`;
insert into `{my_dict["GMS ENR LP APPROVED WR"]}` 

select DISTINCT
  TRIM(a.maclist) AS mac_list_id
  , TRIM(a.gpi) AS mac_gpi_cd
  , TRIM(a.gppc) AS mac_gppc_cd
  , TRIM(a.drug_id) AS drug_id
  , date(PARSE_TIMESTAMP('%F %T', TRIM(a.eff_date))) AS eff_date
  , PARSE_DATE('%Y%m%d', "20391231") AS exprn_date
  , CAST (a.brand_price AS numeric) as brnd_macprc
  , CAST (a.generic_price AS numeric) as gnrc_macprc
  , CAST(a.current_brand_price AS numeric) as brnd_currentmac
  , CAST(a.current_generic_price AS numeric) as gnrc_currentmac
  , TRIM(a.customer_id,"'") AS customer_id
-- , a.timestamp AS ds_timestamp
  , CURRENT_TIMESTAMP() AS ds_timestamp
  , 'ADHOC-GPINDC-'||UNIX_SECONDS(CURRENT_TIMESTAMP()) AS run_id
  , prcs.process_gid AS process_gid    -- WIP: change to pickup from PROCESS ID table
  , prcs.process_name AS process_name
  , CURRENT_TIMESTAMP() AS process_ts 
  FROM
  (
     select * from `{my_dict["GMS ENR LP GPI NDC APPROVED WR"]}`
    ) a
    INNER JOIN
      `{my_dict["GMS ENR PROCESS ID RO"]}` prcs
    ON
      prcs.client_segment = 'Caremark'
      AND prcs.product = 'UCL'
      AND prcs.process_name = 'GPI_NDC'
      AND prcs.process_status = 'active'
      AND DATE(prcs.process_ts) = Current_Date
    WHERE 
    TRIM(a.maclist) IN (
            SELECT
                mac_list_id
            FROM
                `{my_dict['GMS ENRV UCL MAC LISTS RO']}`
    )
            """
            print(app_query)
            results = client.query(app_query).result()

            prc_runs.update_audit_prcs(f"{sub_process_name}_APPROVED_INSERT", mydict)

            hist_ins = f"""insert into {my_dict["GMS ENR LP APPROVED HIST WR"]}  
            SELECT * FROM {my_dict["GMS ENR LP APPROVED WR"]}
            """
            results = client.query(hist_ins).result()

            
        except Exception as e:

            prc_runs.update_audit_prcs(f"{sub_process_name}_APPROVED_INSERT", mydict, e)

            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='prod',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=prc_cmk_tru_gpi_ndc_approved(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
