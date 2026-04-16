from __future__ import annotations
from datetime import datetime
import os
import sys
from gms_gcp_dag_monitoring_variables import config 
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
import re 


from typing import Any
import logging

import google.auth
from google.auth.transport.requests import AuthorizedSession
import requests

AUTH_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
CREDENTIALS, _ = google.auth.default(scopes=[AUTH_SCOPE])

def make_composer2_web_server_request(
    url: str, method: str = "GET", **kwargs: Any
) -> google.auth.transport.Response:
    """
    Make a request to Cloud Composer 2 environment's web server.
    """
    authed_session = AuthorizedSession(CREDENTIALS)

    if "timeout" not in kwargs:
        kwargs["timeout"] = 90

    return authed_session.request(method, url, **kwargs)

def get_dag_run_status(web_server_url: str, dag_id: str) -> dict:
    """
    Get the DAG run status for the current day using the Airflow 2 REST API.
    
    Args:
      web_server_url: The URL of the Airflow 2 web server.
      dag_id: The DAG ID to check.
    
    Returns:
      dict: Contains 'status' (success/failed/running/no_runs/error) and 'message'
    """
    today = datetime.today().date() 
    start_date = f"{today}T00:00:00-06:00"
    end_date = f"{today}T23:59:59-06:00"
    
    endpoint = f"api/v1/dags/{dag_id}/dagRuns"
    request_url = f"{web_server_url}/{endpoint}"
    
    params = {
        "start_date_gte": start_date,
        "start_date_lte": end_date,
        "order_by": "-execution_date"

    }
    try:
        response = make_composer2_web_server_request(
            request_url, method="GET", params=params
        )
        
        if response.status_code == 403:
            raise requests.HTTPError(
                "You do not have permission to perform this operation. "
                "Check Airflow RBAC roles for your account."
            )
        elif response.status_code != 200:
            response.raise_for_status()
        

        response=response.json()
        return response.get("dag_runs", [])
    except Exception as e:
        logging.error(f"Error getting DAG run status: {str(e)}")
        return {
            "status": "error",
            "message": f"Error checking DAG status: {str(e)}"
        }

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


from google.cloud import bigquery    
class gcp_dag_status(FDPAnalyzer):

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
        print("env info:{} ".format(self.env))
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")

        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** Start time: {} ******************************".format(current_time))
        return_from_main = 'success'

        
        print("***********************************************************************", end='\n')
        print(f"Starting process to update the DAG Run Status", end='\n')
        

        try:
            my_dict=self.my_dict
            client = bigquery.Client()
            # query=f"""
            # select * from {my_dict['DAG LIST']}            
            # """
            # print(query)
            # results = client.query(query).result()
            dag_ids = config['dag_list']
            print(dag_ids)


#             query=f"""
#                 select airflow_url from {my_dict['AIRFLOW ENV']}  where env='{self.env}' 
# """
#             print(query)
#             results = client.query(query).result()
            web_server_url =  config['airflow_url'][self.env]
            keys_to_keep=['dag_id','dag_run_id','start_date','run_type','state','end_date']
            key_map={
               'dag_id':"dag_id",
               'dag_run_id':"run_id",
               'start_date':"start_ts",
               'run_type':"run_type",
               'state':"status",
               'end_date':"end_ts"
            }
            wanted_dag_status=[]
            dag_ids_set = set(dag_ids)
            for dag_id in dag_ids:
                result = get_dag_run_status(web_server_url, dag_id)
                print(f"{dag_id} : {len(result)}")
                for i in result:
                    if(i['dag_id'] in dag_ids_set):
                        subset={key_map[key]: i[key] for key in keys_to_keep if key in i}
                        wanted_dag_status.append(subset)
            if(len(wanted_dag_status)!=0):
                query=f"""
                truncate table {my_dict['DAG STAT STG']}
                """
                print(query)
                results = client.query(query).result()

                client.insert_rows_json(my_dict['DAG STAT STG'], wanted_dag_status)
                print("inserted into the staging table successfully")

                query=f"""
                merge {my_dict['DAG STAT ENR']}  main
                using {my_dict['DAG STAT STG']} stg

                on 
                main.dag_id = stg.dag_id
                and main.run_id = stg.run_id
                and main.start_ts = stg.start_ts

                when matched then 
                update set
                main.end_ts = stg.end_ts,
                main.status = stg.status,
                updated_ts=current_timestamp


                WHEN NOT MATCHED THEN
                  INSERT (dag_id , date , status , run_type , run_id , start_ts , end_ts , created_ts , updated_ts)
                  VALUES 

                (stg.dag_id ,
                stg.date ,
                stg.status ,
                stg.run_type ,
                stg.run_id ,
                stg.start_ts ,
                stg.end_ts ,
                current_timestamp ,
                current_timestamp );
               
                 MERGE
                  `{my_dict['DAG STAT ENR']}` main
                USING
                  (
                  SELECT
                    running.dag_id,
                    running.run_id,
                    running.start_ts,
                    MIN(main.start_ts) AS new_end_ts
                  FROM
                    {my_dict['DAG STAT ENR']} main
                  JOIN (
                    SELECT
                      *
                    FROM
                      {my_dict['DAG STAT ENR']}
                    WHERE
                      status='running' ) running
                  ON
                    running.dag_id=main.dag_id
                    AND running.run_id=main.run_id
                    AND running.start_ts<main.start_ts
                  GROUP BY
                    ALL ) t1
                ON
                  main.dag_id=t1.dag_id
                  AND main.run_id=t1.run_id
                  AND main.start_ts=t1.start_ts
                  WHEN MATCHED
                  THEN
                UPDATE
                SET
                  updated_ts=CURRENT_TIMESTAMP(),
                  status='failed',
                  end_ts=t1.new_end_ts

                """
                print(query)
                results = client.query(query).result()
            else:
                print("No DAG status to update")
        except Exception:
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        print(f"Finished loading GCP Monitoring table", end='\n')
        print("***********************************************************************", end='\n')

        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main

def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=gcp_dag_status(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()