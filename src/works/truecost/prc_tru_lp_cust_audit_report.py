#!/usr/bin/env python
# coding: utf-8

# In[ ]:



### =============================================
###
### Script Name: prc_tru_lp_cust_audit_report
###
### Description: This python file has the Audit SQL for TRUECOST LP CUSTOM algorithm.
###
### Version: 1.1
###
### Date: June 7,2025
###
### Author: Aboorva Sathish Kumar
###
### ==============================================


# ## Step 1 - System package
# - These packages will be provided by the environment
# - These packages cannot be overwriten by customized packaging or dependency
# - The system will give error when we include these packages in libs.zip or cvsPySpark.zip

# In[ ]:





# In[ ]:



import os
import sys
from pyspark import SparkContext
sc = SparkContext.getOrCreate()

#import pandas as pd
#import numpy as np

#print(os.environ['HADOOP_HOME'])
#print(os.environ['SPARK_HOME'])
#print(os.environ['PYSPARK_SUBMIT_ARGS'])
#os.environ['PYTHONPATH']='/home/c109510/workStation/PyFrameWork/customModules:/usr/hdp/current/spark2-client/python/lib/py4j-0.10.4-src.zip:/usr/hdp/current/spark2-client/python/:'


import pyspark
import pandas as pd
pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth',5000)
pd.options.display.float_format = '{:.2f}'.format


# In[ ]:





# ## Step 2 - activate CVS PySpark package
# - These packages are CVS developed reuseable coding modules
# - When developing with jupyter notebook, we need to make sure the package was included in ../cvsPySpark
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build 
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit

# In[ ]:


if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
    #print("**** Use zip dataprocessing.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")
else:
    os.chdir("/home/aboorva_sathishkumar/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/algo")
    sys.path.insert(0, '../../dataprocessing')
    os.environ['PYSPARK_SUBMIT_ARGS']="--master   yarn   --deploy-mode   client   --conf   spark.driver.memory=8g   --conf   spark.executor.extraClassPath=./   --conf   spark.port.maxRetries=100   --conf   spark.shuffle.service.enabled=true   --conf   spark.dynamicAllocation.minExecutors=10   --conf   spark.dynamicAllocation.initialExecutors=10   --conf   spark.dynamicAllocation.maxExecutors=100   --conf   spark.dynamicAllocation.executorIdleTimeout=400s   --conf   spark.dynamicAllocation.enabled=true   --name   PySpark-ETL-Template-Test   --executor-memory   8g   --executor-cores   8   --files   /home/c109510/workStation/Spark_Home/conf/hive-site.xml   --jars /home/user_uat/workStation/PyFrameWork/development/src/jars/snowflake-jdbc-3.13.2.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-snowflake_2.11-2.8.5-spark_2.3.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/terajdbc4.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-bigquery-latest.jar   pyspark-shell "
   # print("**** Use local dependency - ../../cvsPySpark ****")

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
#spark.conf.set("spark.sql.crossJoin.enabled", "true")
#pd.reset_option('^display.', silent=True)


# ## Step 3 - activate Conda environment package
# - These packages are third party packages we installed with pip install or conda install
# - To import third party packages, please make sure you include them into the libs directory with:
#     - pip install -r requirements_pip.txt -t /home/c109510/workStation/PyFrameWork/development/src/libs
# - When developing with jupyter notebook, we need to make sure the package was included in ../libs
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build 
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit

# In[ ]:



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
    
import flask 


# ## Step 4 - Activate global Configuration file
# - development/Makefile will pick up the correct global configration file into conf.zip to deploy
# - build & deploy => will use conf/sndbx => development environment
# - release => will use the conf/prod => production environment

# In[ ]:


if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
   # print("**** Use zip conf.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")

else:
    sys.path.insert(0, '../../conf/sndbx')
#     print("**** Use local dependency - ../../conf/sndbx ****")


# ## Step 5 - Local Function
# - This section hold the highly customized function for this specific project
# - If the function cold be re-used, please migrate the function into cvsPySpark package

# In[ ]:





# In[ ]:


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


# In[ ]:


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


# In[ ]:


import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())


# ## Step 6 - Project level code
# - This is the project level coding
# - All code in this Step should be comment out
# - Use this section to do free style development

# ## Step 7 - Copy productionalized code in Step 6 into the following function

# - Action 1: Change class name
# - Action 2: override def processData(self)
# - Action 3: use the configuration file: 
#         - self.sysConf => global configuration file
#         - self.projConf => project specific configuration file
# - Action 4 - replace hard coded value with value specified in configuration file

# In[ ]:


class lp_cust_algo(FDPAnalyzer):
   
    def processData(self,my_dict):     
        self.jobTracker.insert( "processData", "initiated" , "Customized ProcessData()"  )
        print ("***************************************************")
        print ("***************************************************")
        print ("***************************************************")
        print ("***************************************************")
        print ("frw_000_job_template_v5 processData ....")        
        print ( "Target DB info:{} ".format(self.sysConf.targetDB))
        print ( "Project Sql info:{} ".format(self.projConf.sql))
        print ( "Project Sql info:{} ".format(self.projConf.projString))
        print ( "classname info:{} ".format(self.__class__.__name__))
        print ("***************************************************")
        print ("***************************************************")
        print ("***************************************************")
        print ("***************************************************")


        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")  
        print( " **************************** Start time: {} ******************************".format(current_time))
        return_from_main='success'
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
 #       from google.cloud import bigquery 
 #       if self.my_dict:
            #return_from_main=self.ingestion_process()
            print(self.my_dict)
            #print(self.my_dict["SFS SRC RD"])
            #print(self.my_dict["SFS CNF WR"])
            
            client = bigquery.Client()
            # Step 1: Get the latest process_id
            get_process_id_query = f"""
            SELECT CAST(process_id AS STRING) AS process_id
            FROM `{self.my_dict["GMS ENR TRU LP CUST PROCESS ID RO"]}`
            ORDER BY process_id DESC
            LIMIT 1
            """
            process_id_df = client.query(get_process_id_query).to_dataframe()
            process_id = process_id_df['process_id'][0]
            print(f"Latest process_id: {process_id}")

            # Step 2: Insert into load log
            insert_load_log_query = f"""
            INSERT INTO `{self.my_dict["GMS ENR TRU LP CUST LOAD LOG WR"]}`
            values(cast('{process_id}' as string),'TRUECOST', 'LP CUST AUDIT LOG',current_timestamp(),NULL,'STARTED','','',current_timestamp());
            """
            client.query(insert_load_log_query).result()
            print("Inserted into load log successfully.")
            # Step 3: Execute the audit SQL
            audit_sql = f"""
            INSERT INTO `{self.my_dict["GMS ENR TRU LP CUST AUDIT LOG WR"]}`
            SELECT
            DISTINCT FINAL.client_name,
            FINAL.process_gid,
            FINAL.run_id,
            FINAL.Total_Records_Received,
            FINAL.Total_QC_Failed,
            FINAL.Total_Non_Termed_Records,
            FINAL.Total_Termed_Records,
            FINAL.Total_Records_Sent_To_RxClaim,
            FINAL.Floors_Used,
            FINAL.Overrides_Used,
            -- FINAL.Floors_Used_Error,
            FINAL.TIMESTAMP,
            FINAL.QC_STATUS,
            FINAL.Processed_Status,
            CASE
                WHEN FINAL.QC_STATUS='True' AND FINAL.Processed_Status ='True' --AND Final.Floors_Used_Error =0 
                THEN 'SUCCESS'
            -- WHEN Final.QC_STATUS='True'
            --AND Final.Processed_Status ='FLOORS FAILED'
            --AND Final.Floors_Used_Error >0 THEN 'FLOORS FAILED'
                ELSE 'FAILED'
            END
            AS Load_Success,
            FINAL.go_live_dt,
            FINAL.Total_Excluded
            FROM (
            SELECT
                AUDIT.*,
                CASE
                WHEN AUDIT.total_qc_failed > 0 THEN 'False'
                WHEN AUDIT.Total_Records_Received=AUDIT.Total_QC_Failed+AUDIT.Total_Non_Termed_Records + AUDIT.Total_Termed_Records THEN 'True'
                ELSE 'False'
            END
                AS QC_STATUS,
            CASE
            
                WHEN AUDIT.Total_Non_Termed_Records-AUDIT.Total_Excluded=AUDIT.Total_Records_Sent_To_RxClaim THEN 'True'
                ELSE 'False'
            END
                AS Processed_Status,
            FROM (
                SELECT
                PARSE_DATE('%Y%m%d',A.effdate) AS go_live_dt,
                A.client_name,
                A.process_gid,
                A.run_id,
                A.Total_Records_Received,
                Coalesce(G.Total_QC_Failed, 0) AS Total_QC_Failed,
                Coalesce(H.Total_Non_Termed_Records, 0) AS Total_Non_Termed_Records,
                Coalesce(C.Total_Termed_Records, 0) AS Total_Termed_Records,
                Coalesce(B.Total_Records_Sent_To_RxClaim, 0) AS Total_Records_Sent_To_RxClaim,
                Coalesce(D.Floors_Used, 0) AS Floors_Used,
                Coalesce(E.Overrides_Used, 0) AS Overrides_Used,
                --COALESCE(F.Floors_Used_Error, 0) AS Floors_Used_Error,
                Coalesce(I.Total_Excluded, 0) AS Total_Excluded,
                Current_Timestamp() AS TIMESTAMP
                FROM (
                SELECT
                    DISTINCT First_Value(effdate) Over (PARTITION BY client_name, process_gid, run_id ORDER BY effdate ) AS effdate,
                    First_Value(process_gid) Over (PARTITION BY client_name, process_gid, run_id ORDER BY process_gid ) AS process_gid,
                    First_Value(run_id) Over (PARTITION BY client_name, process_gid, run_id ORDER BY run_id ) AS run_id,
                    First_Value(client_name) Over (PARTITION BY client_name, process_gid, run_id ORDER BY client_name ) AS client_name,
                    Count(process_gid) Over (PARTITION BY client_name, process_gid, run_id ORDER BY effdate ) AS Total_Records_Received
                FROM
                    `{self.my_dict["GMS ENR TRU LP CUST APPROVED RO"]}` ) A
                LEFT JOIN (
                SELECT
                    client_name,
                    process_gid,
                    run_id,
                    Count(*) AS Total_Records_Sent_To_RxClaim
                FROM
                    `{self.my_dict["GMS ENR TRU LP CUST PRICING RXCLAIM RO"]}`
                GROUP BY
                    client_name,
                    process_gid,
                    run_id) B
                ON
                A.client_name = B.client_name
                AND A.run_id=B.run_id
                AND A.process_gid = B.process_gid
                LEFT JOIN (
                SELECT
                    client_name,
                    process_gid,
                    run_id,
                    Count(*) AS Total_Termed_Records
                FROM
                    `{self.my_dict["GMS ENR TRU LP CUST PRICE TERMED HIST RO"]}`
                GROUP BY
                    client_name,
                    process_gid,
                    run_id ) C
                ON
                A.client_name = C.client_name
                AND A.run_id=C.run_id
                AND A.process_gid = C.process_gid
                LEFT JOIN (
                SELECT
                    client_name,
                    process_gid,
                    run_id,
                    Count(*) AS Floors_Used
                FROM
                    `{self.my_dict["GMS ENR TRU LP CUST PRICING RO"]}`
                WHERE
                    BRND_PRICE_CATEGORY = 'floor' OR GNRC_PRICE_CATEGORY ='floor'
                GROUP BY
                    client_name,
                    process_gid,
                    run_id ) D
                ON
                A.client_name = D.client_name
                AND A.run_id=D.run_id
                AND A.process_gid = D.process_gid
                LEFT JOIN (
                SELECT
                    client_name,
                    process_gid,
                    run_id,
                    Count(*) AS Overrides_Used
                FROM
                    `{self.my_dict["GMS ENR TRU LP CUST PRICING RO"]}`
                WHERE
                    BRND_PRICE_CATEGORY = 'ovd' OR GNRC_PRICE_CATEGORY ='ovd'
                GROUP BY
                    client_name,
                    process_gid,
                    run_id ) E
                ON
                A.client_name = E.client_name
                AND A.run_id=E.run_id
                AND A.process_gid = E.process_gid
                /*LEFT JOIN (
                SELECT
                    client_name,
                    process_gid,
                    run_id,
                    COUNT(*) AS Floors_Used_Error
                FROM
                    pbm-mac-lp-prod-de.publish.LP_FLOORS_OVERRIDE_USED_ERROR_HIST
                WHERE
                    ( UPPER(TRIM(final_used_floor)) = 'Y'
                    AND CAST(SUBSTR(maclist, LENGTH(maclist), LENGTH(maclist) - 1) AS string) = '2' )
                GROUP BY
                    client_name,
                    process_gid,
                    run_id ) F
                ON
                A.client_name = F.client_name
                AND A.run_id=F.run_id
                AND A.process_gid = F.process_gid*/
                LEFT JOIN (
                SELECT
                    client_name,
                    process_gid,
                    run_id,
                    Count(*) AS Total_QC_Failed
                FROM
                    `{self.my_dict["GMS ENR TRU LP CUST PRICE RECOM QC FAILED HIST RO"]}`
                GROUP BY
                    client_name,
                    process_gid,
                    run_id ) G
                ON
                A.client_name = G.client_name
                AND A.run_id=G.run_id
                AND A.process_gid = G.process_gid
                LEFT JOIN (
                SELECT
                    client_name,
                    run_id,
                    Count(*) AS Total_Non_Termed_Records
                FROM
                `{self.my_dict["GMS ENR TRU LP CUST PRICE QC TERMED RO"]}`
                WHERE
                    Termed_Reason = "NON TERMED"
                GROUP BY
                    client_name,
                    run_id ) H
                ON
                A.client_name = H.client_name
                AND A.run_id=H.run_id
                LEFT JOIN (
                SELECT
                    client_name,
                    process_gid,
                    run_id,
                    Count(*) AS Total_Excluded
                FROM
                    `{self.my_dict["GMS ENR TRU LP CUST PRICE EXCLUDED RO"]}`
                GROUP BY
                    client_name,
                    process_gid,
                    run_id ) I
                ON
                A.client_name = I.client_name
                AND A.run_id=I.run_id
                AND A.process_gid = I.process_gid) AUDIT ) FINAL;
            """
            print("Executing audit SQL...")
            client.query(audit_sql).result()
            print("Audit SQL executed successfully.")

            # Step 4: Truncate RxClaim Export table
            truncate_rxclaim_export_query = f"""
            truncate TABLE `{self.my_dict["GMS ENR TRU LP CUST RXCLAIM EXPORT WR"]}`;
            """
            client.query(truncate_rxclaim_export_query).result()
            print("RxClaim Export table truncated successfully.")

            # Step 5: Update the RxClaim Export table
            insert_rxclaim_export_query = f"""
            INSERT INTO `{self.my_dict["GMS ENR TRU LP CUST RXCLAIM EXPORT WR"]}`
            SELECT
            RPad(LP.default_column,8,' ') AS default_column,
            RPad(LP.filler,1,' ') AS filler,
            RPad(LP.maclist,10,' ') AS maclist,
            RPad(LP.gpi,14,' ') AS gpi,
            RPad(LP.gppc,8,' ') AS gppc,
            RPad(LP.ndc_label,5,' ') AS ndc_label,
            RPad(LP.ndcprod,4,' ') AS ndcprod,
            RPad(LP.ndcpkg,2,' ') AS ndcpkg,
            RPad(LP.STATUS,1,' ') AS status,
            RPad('1'||Substr(LTrim(RTrim(LP.go_live_dt)),3,6),7,' ') AS fromdt,
            RPad('1'||Substr(LTrim(RTrim(THRUDT)),3,6),7,' ') AS thrudt,
            RPad(BRND_MACPRC,13,' ') AS BRNDPRC,
            RPad(GNRC_MACPRC,13,' ') AS GNRCPRC,
            RPad(UCL_MAC_APEAL_CD,1,' ') AS MACAPEAL,
            NULL AS LAST
            FROM
            `{self.my_dict["GMS ENR TRU LP CUST PRICING RXCLAIM RO"]}` LP
            INNER JOIN
            `{self.my_dict["GMS ENR TRU LP CUST AUDIT LOG RO"]}`AUDIT_LOG
            ON
            AUDIT_LOG.process_gid=LP.process_gid
            AND AUDIT_LOG.run_id=LP.run_id
            WHERE
            AUDIT_LOG.Load_Success='SUCCESS';

            """
            print("Updating RxClaim Export table...")

            client.query(insert_rxclaim_export_query).result()
            
            # Step 5: Update load log success
            update_load_log_success_query = f"""
            UPDATE `{self.my_dict["GMS ENR TRU LP CUST LOAD LOG WR"]}`
            SET process_end_time = CURRENT_TIMESTAMP(), failed_reason = '', logfile_path = '/home/C569875/', status = 'SUCCESS'
            WHERE process_id = '{process_id}' AND process_nm = 'TRUECOST' AND sub_process = 'LP CUST AUDIT LOG';
            """
            client.query(update_load_log_success_query).result()

            print("Load log updated successfully.")

            print ("Load completed successfully")
                       
        except:
            print(traceback.format_exc())
            return_from_main=re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)
        
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")  
        print( " **************************** End time: {} ******************************".format(current_time))
        return return_from_main   
        


# In[ ]:


#file_path_dtl='gs://fdm-data-pss-dev/gms_de/'.split(':')[1].split('/')[2]+"/"
#print(file_path_dtl)
#inpath='fdm-data-pss-dev/gms_de'
#outpath='fdm-data-pss-dev/gms_de_out'

#from google.cloud import storage

#storage_client = storage.Client()

#b1=inpath.split('/')[0]
#prefix='gms_de/test/'
#delimitor='/'
#destpath='gms_de_out/'

#source_bucket = storage_client.bucket(b1)
#blobs = storage_client.list_blobs(b1,prefix=prefix,delimiter=delimitor)
#blob_name='gms_de/test/2022_ABB SFS.xlsm'
#source_blob = source_bucket.blob(blob_name)

#destpath='gms_de_out/'+blob.name[::-1].split('/')[0][::-1]
#blob_copy = source_bucket.copy_blob(source_blob, source_bucket, destpath)
#source_blob.delete()
#from datetime import datetime
#import re
#print(re.sub('[- :.]','',str(datetime.now())))
print('gs://fdm-data-pss-dev/gms_de/'.split(':')[1].split('/')[2]+"/")


# ### Step 8 - Edit the Function name to match Step 7

# ### Runnable Function
# - Action 1: Enable the following processing() function => when using build
#     - Disable processing calling => when using driver => otherwise it will run twice
# - Action 2: change class name
# - Action 3: be aware the projConfName will be different:
#         - when running on jupyter notebook: do not need package name = projConf_tempalte_deleteme
#         - when running with Driver: use package name = template.projConf_tempalte_deleteme
#         - When running through spark-submit = template.projConf_tempalte_deleteme

# In[ ]:


def processing(sysConfName='fdp_env', projConfName='template.projConf_sampleDemo',tenantName='fdm',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    #fdp_env.fdp_conf(tenantName=tenantName)
    myProcessor=lp_cust_algo(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()


# ### Step 9 - Test run on local within Jupyter notebook - To make sure the function works

# ### Run on local (Need to disable if do spark-submit)
# - projConfName => should not have template prefix => projConfName='projConf_template_deleteme'
# - Need to be disabled when running as spark-submit

# In[ ]:





# ### Step 10 - Disable Step 9 and enable Step 10 to run spark-submit on sampleDemo.py

# ## Run as Spark-submit - Troubleshooting (Need to be disabled when run on jupter notebook or run with Driver)
# - projConfName => should not have template prefix => projConfName='template.projConf_template_deleteme'
# - Also need to disable when running through driver => otherwise it will run twice

# In[ ]:


# To run as cluster = even run this file through spark-submit directly

#processing(sysConfName='mcdh_env',projConfName='sampleBigQuerySparkDemo.projConf_dev_sampleBigQuerySparkDemo')


# In[ ]:





# In[ ]:





# In[ ]:



