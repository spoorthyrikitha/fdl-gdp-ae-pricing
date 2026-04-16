### =============================================
###
### Script Name: "PUTNAME"
###
### Description: This job populates the GER_OPT_MAC_PRICE_OVERRIDES table with latest overrides 
### data from the EDP tables
###
### Version: 1.0
###
### Date: 13-Sept-2024
###
### Author: Abhishek Teli
###
### ==============================================

import os
import sys
from pyspark import SparkContext
sc = SparkContext.getOrCreate()
from google.cloud import bigquery
from google.cloud import storage
from io import BytesIO, StringIO
import pandas as pd
from pyspark.sql.functions import col, lit
from datetime import datetime, tzinfo
from datetime import date
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
import traceback
import re
from analyticProcUtil import AnalyticProcessor,FDPAnalyzer    
from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
from pandasUtil import pandasOps
from pysparkUtil import pysparkOps
from xlsxUtil import xlsxOps
from teradataUtil import teradataOps
from helperUtil import helperOps
from rdbmsUtil import rdbmsOps

from datetime import datetime
import os
import sys
import logging
sys.path.insert(0, "/home/airflow/gcs/dags/fdm-pss/fdm-email-utils")
import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery
from google.cloud.exceptions import GoogleCloudError
import pandas as pd
import time

# Define tenant
TENANT = "de-gms"
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-pss-dev")
resource_sa = f"gcpss-{TENANT}-ontpd@{PROJECT_ID}.iam.gserviceaccount.com"
env = "dev"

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
    os.chdir("/home/abhishek_teli/workStation/PyFrameWork/de-gms-pricing/src/works/truecost")
    sys.path.insert(0, '../../dataprocessing')
    os.environ['PYSPARK_SUBMIT_ARGS']="--master   yarn   --deploy-mode   client   --conf   spark.driver.memory=8g   --conf   spark.executor.extraClassPath=./   --conf   spark.port.maxRetries=100   --conf   spark.shuffle.service.enabled=true   --conf   spark.dynamicAllocation.minExecutors=10   --conf   spark.dynamicAllocation.initialExecutors=10   --conf   spark.dynamicAllocation.maxExecutors=100   --conf   spark.dynamicAllocation.executorIdleTimeout=400s   --conf   spark.dynamicAllocation.enabled=true   --name   PySpark-ETL-Template-Test   --executor-memory   8g   --executor-cores   8   --files   /home/c109510/workStation/Spark_Home/conf/hive-site.xml   --jars /home/user_uat/workStation/PyFrameWork/development/src/jars/snowflake-jdbc-3.13.2.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-snowflake_2.11-2.8.5-spark_2.3.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/terajdbc4.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-bigquery-latest.jar   pyspark-shell "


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

else:
    sys.path.insert(0, '../../works')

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


spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), F.StringType())

class ger_opt_mac_price_override_check_customer_ids(FDPAnalyzer):
    

    def processData(self, my_dict):

        client = bigquery.Client()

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

        def check_customer_id(table_dict):
            client = bigquery.Client()

            logging.info("****************************************************************************************************\n")
            logging.info(f"""Checking for Customer_IDs in table {table_dict['GER OPT MAC PRICE OVERRIDE CAREMARK STAGING']}: \n""")
            query = f"""
                    SELECT count(*) as record_count
                    FROM {table_dict['GER OPT MAC PRICE OVERRIDE CAREMARK STAGING']}
                    WHERE CUSTOMER_ID NOT IN 
                            (
                                SELECT DISTINCT CUSTOMER_ID 
                                FROM {table_dict["GER OPT VCML REFERENCE CAREMARK"]} 
                                WHERE Rec_Curr_Ind='Y'
                            )
                    """
            try:
                results = client.query(query).result()

                record_count = [row['record_count'] for row in results][0]
                if record_count > 0:
                    logging.info(f"""Records exists with Customer_id not found in VCML_REF table, Moving those records to table : {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")
                    query = f"""
                    INSERT INTO {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}
                    SELECT 
                        Customer_ID, 
                        VCML_ID, 
                        MAC_GPI_CD, 
                        MAC_GPPC_CD, 
                        Drug_ID, 
                        Price_Ovrd_CD, 
                        cast(Price_Ovrd_Amount as string) AS Price_Ovrd_Amount, 
                        Price_Ovrd_Eff_DT, 
                        Price_Ovrd_Exprn_DT, 
                        Comments, 
                        fle_nme as File_name, 
                        "CUSTOMER_ID doesnot exist in Ref table" AS FAILED_STATUS, 
                        CURRENT_TIMESTAMP() AS INSERT_TS 
                    FROM 
                        {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK STAGING"]}
                    WHERE 
                        CUSTOMER_ID NOT IN 
                            (
                                SELECT DISTINCT CUSTOMER_ID 
                                FROM {table_dict["GER OPT VCML REFERENCE CAREMARK"]} 
                                WHERE Rec_Curr_Ind='Y'
                            )
                    """
                    
                    try:
                        results = client.query(query)
                        while results.state != 'DONE':
                            time.sleep(2)
                            results.reload()
                        if results.error_result is None:
                            logging.info(f"""Successfully inserted {record_count} NULL or Invalid Customer_ID records into FAILED table: {table_dict["GER OPT MAC PRICE OVERRIDE CAREMARK FAILED QC"]}""")
                    except GoogleCloudError as e:
                        print(f"""INSERT QUERY FAILED TO CHECK NULL OR INVALID CUSTOMER_IDS. HAULTING PROCESS DUE TO {str(e)}!!!\n""")
                        error_msg =  re.sub('[\W_]+', ' ', str(traceback.format_exc()))
                        query = f"""
                            INSERT INTO {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]}
                            VALUES ('PRICE_OVERRIDE', 'Check Customer IDs', "INSERT QUERY FAILED ON INSERT NULL OR INVALID CUSTOMER IDS! \n Error: \n {error_msg}", current_timestamp())
                        """
                        try:
                            query_job = client.query(query).result()
                        except GoogleCloudError as e:
                            logging.error(f"Failed to log error")

                else:
                    print(f"""All the Customer IDs are found in the table : {table_dict["GER OPT VCML REFERENCE CAREMARK"]}""")

            except GoogleCloudError as e:
                print(f"""INSERT QUERY FAILED TO CHECK NULL OR INVALID CUSTOMER_IDS. HAULTING PROCESS DUE TO {str(e)}!!!\n""")
                error_msg =  re.sub('[\W_]+', ' ', str(traceback.format_exc()))
                query = f"""
                        INSERT INTO {table_dict["GER OPT PRICE OVERRIDE AUDIT LOG"]}
                        VALUES ('PRICE_OVERRIDE', 'Check Customer IDs', "INSERT QUERY FAILED ON INSERT NULL OR INVALID CUSTOMER IDS! \n Error : \n {error_msg}", current_timestamp())
                        """
                try:
                    query_job = client.query(query).result()
                except GoogleCloudError as e:
                    logging.error(f"Failed to log error")

        
        LOB = "CAREMARK" 
        print("***************************************************", end='')
        print(f"Starting MAC OVERRIDE Process for {LOB}", end='')
        table_dict = self.my_dict

        try:
            check_customer_id(table_dict)
        except:
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main
    
def processing(sysConfName='fdp_env', projConfName='template.projConf_sampleDemo', tenantName='fdm', env='dev'):
    myProcessor = ger_opt_mac_price_override_check_customer_ids(sysConfName=sysConfName, projConfName=projConfName, tenantName=tenantName, env=env)
    myProcessor.processing()