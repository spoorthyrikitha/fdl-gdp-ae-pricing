from datetime import datetime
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
import traceback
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


TENANT = "fdl-gdp-ae"
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
env="dev"
if( PROJECT_ID == "anbc-test"):
    env="test"
elif ( PROJECT_ID == "anbc-prod"):
    env="prod"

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

class egwp_medd:

    def __init__(self, file, client, table_dict):
        self.client = client
        self.file = file
        self.table_dict = table_dict

    def truc_load_medd_egwp(self):

        stg_df = pd.read_excel(self.file, sheet_name=0)
        table_id = self.table_dict["MEDD EGWP STG TABLE"]
        dataframes = []

        for col in stg_df.columns:
            if "Customer ID" in col:
                year = col.split(" ")[0]
                temp_df = stg_df.drop(columns = [c for c in stg_df.columns if "Customer ID" in c and c != col]).rename(columns={col:"Customer_ID"})
                temp_df["Year"] = year
                dataframes.append(temp_df)
                
            final_df = pd.concat(dataframes, ignore_index=True)

        final_df = final_df.rename(columns = {'MEDD/ EGWP': 'MEDD_EGWP', 'MPF Aligned' : 'MPF'})
        final_df['Customer_ID'] = final_df['Customer_ID'].astype(str)

        query_del_final = f"""
           truncate table {self.table_dict["MEDD EGWP FINAL TABLE"]};
        """
        query_del_stg = f"""
           truncate table {self.table_dict["MEDD EGWP STG TABLE"]};
        """

        try:
            results_final = self.client.query(query_del_final).result()
            results_stg = self.client.query(query_del_stg).result()
            query_job = self.client.load_table_from_dataframe(final_df, table_id)
            return final_df

        except Exception as e:
            print(f"Failed to Truncate the table due to: {str(e)}")
            raise

    
    def load_data_medd_egwp(self):

        final_df = self.truc_load_medd_egwp()
        req_df = final_df [["Customer_ID", "Client_Name", "Algorithm", "MEDD_EGWP", "MPF", "Owner", "Year"]]
        req_df = req_df[req_df['Customer_ID'].str.match(r'^\d+$|^\d+[A-Za-z]+$|^[A-Za-z]+\d+$', na=False)] 
        req_df['Rec_Curr_Ind'] = 'Y'
        req_df['Rec_Add_User'] = f'Data Load on {datetime.now().today().date()}'
        req_df['Rec_Add_TS'] = pd.Timestamp.now()
        req_df['Rec_Chg_User'] = f'Data Load on {datetime.now().today().date()}'
        req_df['Rec_Chg_TS'] = pd.Timestamp.now()

        req_df['Client_Name'] = req_df['Client_Name'].astype(str)
        req_df['Algorithm'] = req_df['Algorithm'].astype(str)
        req_df['MEDD_EGWP'] = req_df['MEDD_EGWP'].astype(str)
        req_df['Owner'] = req_df['Owner'].astype(str)
        req_df['MPF'] = req_df['MPF'].astype(str)
        req_df['Rec_Curr_Ind'] = req_df['Rec_Curr_Ind'].astype(str)
        req_df['Rec_Add_User'] = req_df['Rec_Add_User'].astype(str)
        req_df['Rec_Chg_User'] = req_df['Rec_Chg_User'].astype(str)
        req_df['Year'] = req_df['Year'].astype(int)

        req_df = req_df [["Customer_ID", "Client_Name", "Algorithm", "MEDD_EGWP", "Owner", "MPF", "Rec_Curr_Ind", "Rec_Add_User", "Rec_Add_TS", "Rec_Chg_User", "Rec_Chg_TS", "Year"]]

        table_id = self.table_dict["MEDD EGWP FINAL TABLE"]

        table_id_hist = self.table_dict["MEDD EGWP HIST TABLE"]

        try:
            query_job = self.client.load_table_from_dataframe(req_df, table_id)
            query_job = self.client.load_table_from_dataframe(req_df, table_id_hist)
        except Exception as e:
            print(f"Error inserting the records into Final Table due to:{str(e)}")

from google.cloud import bigquery    
import re
class ger_opt_egwp(FDPAnalyzer):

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

        
        print("***********************************************************************", end='\n')
        print(f"Starting process to load MEDD/EGWP Client table", end='\n')
        

        try:
            client = bigquery.Client()
            bucket = f"{TENANT}-ent-data-{env}"
            folder = "medd_egwp_table_load"
            file = f'gs://{bucket}/{folder}/MedD_and_EGWP_Master_List.xlsx'
            print(f"Loading file from: {file}", end='\n')
            obj = egwp_medd(file, client, my_dict)
            obj.load_data_medd_egwp()

        except:
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        print(f"Finished loading MEDD/EGWP Client table", end='\n')
        print("***********************************************************************", end='\n')

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main

def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=ger_opt_egwp(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()