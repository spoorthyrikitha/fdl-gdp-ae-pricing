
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
import re
from datetime import datetime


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

from gms_common_utility import GMSUtility
import traceback
from google.cloud import storage 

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


TENANT = "fdl-gdp-ae"
# PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
# env="dev"
# if( PROJECT_ID == "anbc-test"):
#     env="test"
# elif ( PROJECT_ID == "anbc-prod"):
#     env="prod"

class ucl_gpi_ndc:

    def __init__(self, file,bucket, client, table_dict,folder):
        self.client = client
        self.bucket = bucket
        self.file = file
        self.table_dict = table_dict
        self.folder = folder
        self.storage_client = storage.Client()

    def truc_load_load_ucl_gpi_ndc(self):
        try:
        # stg_df = pd.read_excel(self.file, sheet_name=0)
            pattern = r'.*/UCL_GPI_NDC.*\.xlsx$'
            bucket_obj= self.storage_client.bucket(self.bucket)
            blobs_list=bucket_obj.list_blobs(prefix=self.folder)
            for blob_item in blobs_list:
                print("Found file in the bucket:", blob_item.name)
                if re.match(pattern, blob_item.name):
                    blob = bucket_obj.blob(blob_item.name)
                    filename = blob.name.split('/')[-1]
                    local_pdf_path = "/tmp/ucl_gpi_ndc.xlsx"
                    blob.download_to_filename(local_pdf_path)
                    print("blob got downloaded to local path:", local_pdf_path)

                    col_names=[
                        'customer_id','maclist','gpi','gppc','drug_id','brand_price','generic_price',
                        'current_brand_price','current_generic_price','eff_date'
                    ]

                    stg_df = pd.read_excel(
                                    local_pdf_path,
                                    skiprows=1,
                                    header=None,
                                    names=col_names,
                                    usecols=range(len(col_names)),
                                    dtype=str
                    )
                    # Remove rows where all values are missing (if desired, use how='any' to drop rows with any missing value)
                    stg_df = stg_df.dropna(how='all')
                    # Optionally, replace string 'nan' with actual NaN, then drop or filter
                    stg_df = stg_df.replace('nan', pd.NA)
                    # Remove keys with missing values from each record
                    json_data = [
                        {k: v for k, v in record.items() if pd.notna(v)}
                        for record in stg_df.to_dict(orient='records')
                    ]

                    print("Excel file read into pandas dataframe")
                    print(stg_df.head())

                    table_id = self.table_dict["GMS ENR UCL RAW GPI NDC WR"]


                    query_trunc_give_tbl=f"""
                        TRUNCATE TABLE {table_id};
                    """
                    print(query_trunc_give_tbl)
                    results_final = self.client.query(query_trunc_give_tbl).result()
                    print("Truncated the table successfully")
                    print("Attempting to load data into the table: {}".format(table_id))
                    today = datetime.today().strftime('%Y-%m-%d')
                    now = datetime.today()
                    formatted = now.strftime('%Y-%m-%d_%H_%M_%S_') + f"{int(now.microsecond / 1000):03d}"
                    new_filename = f'processed_at_{formatted}_{filename}'
                    destination_path = f'{self.folder}/processed/{today}/{new_filename}'
                    errors = self.client.insert_rows_json(table_id, json_data)
                    if errors:
                        print(f"Error(s) occurred while inserting rows into {table_id}: {errors}")
                        raise Exception(f"Failed to insert data: {errors}")
                    else:
                        print("Data loaded successfully into the table: {}".format(table_id))
                        new_blob = bucket_obj.blob(destination_path)
                        new_blob.upload_from_filename(local_pdf_path)
                        blob.delete()
                        print("File was changed to processed location and deleted from the raw location.")
                    
                else:
                    print("the file found did not match the pattern.")
        except Exception as e:
            print(f"Failed to Truncate the table due to: {str(e)}")
            raise
        

    def load_ucl_gpi_ndc_given(self):
        self.truc_load_load_ucl_gpi_ndc()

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
        print("Environment info:{} ".format(self.env))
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

            prc_runs.load_audit_prcs(f"{sub_process_name}_EXTRACT_EXCEL", mydict)
            env=self.env
            client = bigquery.Client()
            bucket = f"{TENANT}-ent-data-{env}"
            print("Using bucket:", bucket)
            folder = "UCL_GPI_NDC"
            file = f'{folder}/UCL_GPI_NDC_PRICING.xlsx'
            print(f"Loading file from: {file}", end='\n')
            obj = ucl_gpi_ndc(file,bucket, client, my_dict,folder)
            obj.load_ucl_gpi_ndc_given()

            prc_runs.update_audit_prcs(f"{sub_process_name}_EXTRACT_EXCEL", mydict)


            
        except Exception as e:

            prc_runs.update_audit_prcs(f"{sub_process_name}_EXTRACT_EXCEL", mydict, e)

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
