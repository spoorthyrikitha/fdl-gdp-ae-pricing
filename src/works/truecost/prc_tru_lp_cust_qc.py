#!/usr/bin/env python
# coding: utf-8

# In[ ]:



### =============================================
###
### Script Name: prc_tru_lp_cust_qc
###
### Description: This python file has the QC config SQL for LP CUST Algo run
###
### Version: 1.1
###
### Date: May 10,2025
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
            insert into `{self.my_dict["GMS ENR TRU LP CUST LOAD LOG WR"]}` 
            values(cast('{process_id}' as string),'TRUECOST', 'LP CUST QC CHECK',current_timestamp(),NULL,'STARTED','','',current_timestamp()) ;

            """   
            client.query(insert_load_log_query).result()
            print("Inserted into load log successfully.")

            #
            # Step 3: QC Queries
            qc_query = f""" 

            TRUNCATE TABLE
            `{self.my_dict["GMS ENR TRU LP CUST PRICE QC CHECK WR"]}`;


            INSERT INTO
            `{self.my_dict["GMS ENR TRU LP CUST PRICE QC CHECK WR"]}`
            SELECT
            client_name,
            maclist,
            gpi,
            gppc,
            ndc11,
            run_id,
            qc_status,
            multi_run_status,
            overlap_run_status
            FROM (
            SELECT
                client_name,
                maclist,
                gpi,
                gppc,
                ndc11,
                run_id,
                CASE
                WHEN maclist IS NOT NULL AND LENGTH(maclist)<=15 AND gpi IS NOT NULL AND LENGTH(GPI)=14 AND LENGTH(GPPC)=8 AND LENGTH(ndc11)=11 AND LENGTH(COALESCE(NAME,''))<=10 AND REGEXP_CONTAINS(EFFDATE, r'^[0-9]{8}$') AND REGEXP_CONTAINS(TERMDATE,r'^[0-9]{8}$') AND (BRND_MACPRC >= 0 OR BRND_MACPRC IS NULL) AND (GNRC_MACPRC IS NULL OR GNRC_MACPRC >= 0 ) AND (BRND_CurrentMAC IS NULL OR BRND_CurrentMAC >= 0)AND(GNRC_CurrentMAC IS NULL OR GNRC_CurrentMAC >= 0) AND effdate <>'99991231' THEN 0
                ELSE 1
            END
                AS QC_status,
                CASE
                WHEN COUNT(run_id) OVER (PARTITION BY (client_name||maclist||gpi||gppc||ndc11) ORDER BY run_id) > 1 THEN "Same Client records with multiple run_id"
                ELSE NULL
            END
                AS MULTI_RUN_status,
                CASE
                WHEN client_name IN ( SELECT DISTINCT client_name FROM `{self.my_dict["GMS ENR TRU LP CUST AUDIT LOG RO"]}` WHERE CAST(TIMESTAMP AS DATE)>=Current_Date-1 AND Load_success='SUCCESS') THEN "Client already process Today or Yesterday"
                ELSE NULL
            END
                AS OVERLAP_RUN_status
            FROM
                `{self.my_dict["GMS ENR TRU LP CUST APPROVED RO"]}`);


            INSERT INTO
            `{self.my_dict["GMS ENR TRU LP CUST PRICE RECOM QC FAILED HIST WR"]}`
            SELECT
            DISTINCT lp.maclist,
            lp.gpi,
            lp.gppc,
            lp.ndc11,
            lp.NAME,
            lp.effdate,
            lp.termdate,
            CAST (lp.BRND_MACPRC AS STRING),
            CAST (lp.GNRC_MACPRC AS STRING),
            CAST(lp.BRND_CurrentMAC AS STRING),
            CAST(lp.GNRC_CurrentMAC AS STRING),
            lp.client_name,
            lp.TIMESTAMP,
            lp.run_id,
            lp.process_gid,
            CURRENT_TIMESTAMP(),
            CURRENT_DATE(),
            CASE
                WHEN a.multi_run_status IS NOT NULL AND a.overlap_run_status IS NULL THEN a.multi_run_status
                WHEN a.multi_run_status IS NULL
            AND a.overlap_run_status IS NOT NULL THEN a.overlap_run_status
                WHEN a.overlap_run_status IS NOT NULL AND a.multi_run_status IS NOT NULL THEN "Failed because client has multi run_ids and has been processed today or yesterday"
                ELSE "Failed On Incorrect column values of the maclist"
            END
            AS Failed_Reason
            FROM
            `{self.my_dict["GMS ENR TRU LP CUST APPROVED RO"]}` lp
            JOIN
            `{self.my_dict["GMS ENR TRU LP CUST PRICE QC CHECK RO"]}` a
            ON
            lp.client_name = a.client_name
            AND lp.maclist = a.maclist
            AND lp.gpi = a.gpi
            AND lp.gppc = a.gppc
            AND lp.ndc11 = a.ndc11
            WHERE
            (qc_status=1)
            OR (a.multi_run_status IS NOT NULL)
            OR (overlap_run_status IS NOT NULL
                AND qc_status = 0);


            TRUNCATE TABLE
            `{self.my_dict["GMS ENR TRU LP CUST PRICE QC TERMED WR"]}`;


            INSERT INTO
            `{self.my_dict["GMS ENR TRU LP CUST PRICE QC TERMED WR"]}`
            WITH
            TRUECOSTLIST AS(
            SELECT
                * EXCEPT(rnk)
            FROM (
                SELECT
                *,
                ROW_NUMBER() OVER (PARTITION BY mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id ORDER BY mac_eff_dt DESC) AS rnk
                FROM
                `{self.my_dict["GMS ENRV TRU LP CUST UNIT COST LISTS RO"]}` ) a
            WHERE
                a.rnk = 1 )
            SELECT
            DISTINCT maclist,
            gpi,
            gppc,
            ndc11,
            client_name,
            VCML_REF.chnl_ind,
            VCML_REF.base_mac_list_id,
            BASE_VCML.UCL_BRND_UNT_COST_AMT AS vcml_brnd_mac_prc,
            BASE_VCML.UCL_GNRC_UNT_COST_AMT AS vcml_gnrc_mac_prc,
            BASE_VCML.mac_eff_dt,
            BASE_VCML.mac_exprn_dt,
            BASE_VCML.UCL_MAC_APEAL_CD,
            run_id,
            CASE
                WHEN base.mac_exprn_dt <= CURRENT_DATE() THEN "DRUG EXPIRED ON BASE MAC"
                WHEN VCML_ID IS NULL THEN "VCML IS TERMED IN REFERENCE TABLE"
                WHEN BASE.MAC_LIST_ID || BASE.MAC_GPI_CD || BASE.MAC_GPPC_CD || BASE.DRUG_ID IS NULL THEN "GPI/DRUG ID not found in BASE MAC"
                ELSE "NON TERMED"
            END
            AS Termed_Reason
            FROM
            `{self.my_dict["GMS ENR TRU LP CUST PRICE QC CHECK WR"]}` LP
            LEFT JOIN
            `{self.my_dict["GMS ENRV TRU LP CUST GER OPT VCML REF RO"]}` VCML_REF
            ON
            LP.MACLIST = VCML_REF.VCML_ID
            AND VCML_REF.rec_curr_ind ='Y'
            LEFT JOIN
            TRUECOSTLIST BASE
            ON
            TRIM(VCML_REF.Base_MAC_List_ID) = TRIM(BASE.MAC_LIST_ID)
            AND TRIM(LP.GPI) = TRIM(BASE.MAC_GPI_CD)
            AND TRIM(LP.GPPC)= TRIM(BASE.MAC_GPPC_CD)
            AND TRIM(LP.NDC11)=TRIM(BASE.DRUG_ID)
            AND BASE.VALID_GPPC = 'Y'
            AND BASE.UCL_STUS_CD ='A'
            LEFT JOIN
            TRUECOSTLIST BASE_VCML
            ON
            LP.MACLIST = BASE_VCML.MAC_LIST_ID
            AND LP.GPI = BASE_VCML.MAC_GPI_CD
            AND LP.GPPC= BASE_VCML.MAC_GPPC_CD
            AND LP.NDC11=BASE_VCML.DRUG_ID
            AND BASE_VCML.VALID_GPPC = 'Y'
            WHERE
            lp.qc_status = 0
            AND maclist LIKE 'TRU%' ;


            INSERT INTO
            `{self.my_dict["GMS ENR TRU LP CUST PRICE QC TERMED WR"]}`
            SELECT
            DISTINCT maclist,
            gpi,
            gppc,
            ndc11,
            client_name,
            VCML_REF.chnl_ind,
            VCML_REF.base_mac_list_id,
            NULL AS vcml_brnd_mac_prc,
            BASE_VCML.mac_cost_amt AS vcml_gnrc_mac_prc,
            BASE_VCML.mac_eff_dt,
            BASE_VCML.mac_exprn_dt,
            CAST (NULL AS STRING) AS UCL_MAC_APEAL_CD,
            run_id,
            CASE
                WHEN base.mac_exprn_dt <= CURRENT_DATE() THEN "DRUG EXPIRED ON BASE MAC"
                WHEN VCML_ID IS NULL THEN "VCML IS TERMED IN REFERENCE TABLE"
                WHEN BASE.MAC_LIST_ID || BASE.MAC_GPI_CD || BASE.MAC_GPPC_CD || BASE.DRUG_ID IS NULL THEN "GPI/DRUG ID not found in BASE MAC"
                ELSE "NON TERMED"
            END
            AS Termed_Reason
            FROM
            `{self.my_dict["GMS ENR TRU LP CUST PRICE QC CHECK RO"]}` LP
            LEFT JOIN
            ``{self.my_dict["GMS ENRV TRU LP CUST GER OPT VCML REF RO"]}`` VCML_REF
            ON
            LP.MACLIST = VCML_REF.VCML_ID
            AND VCML_REF.rec_curr_ind ='Y'
            LEFT JOIN
            `{self.my_dict["GMS ENRV TRU LP CUST GER OPT BASE MAC LISTS RO"]}` BASE
            ON
            TRIM(VCML_REF.Base_MAC_List_ID) = TRIM(BASE.MAC_LIST_ID)
            AND TRIM(LP.GPI) = TRIM(BASE.MAC_GPI_CD)
            AND TRIM(LP.GPPC)= TRIM(BASE.MAC_GPPC_CD)
            AND TRIM(LP.NDC11)=TRIM(BASE.DRUG_ID)
            AND BASE.VALID_GPPC = 'Y' --AND BASE.UCL_STUS_CD ='A'
            LEFT JOIN
            `{self.my_dict["GMS ENRV TRU LP CUST GER OPT BASE MAC LISTS RO"]}` BASE_VCML
            ON
            LP.MACLIST = BASE_VCML.MAC_LIST_ID
            AND LP.GPI = BASE_VCML.MAC_GPI_CD
            AND LP.GPPC= BASE_VCML.MAC_GPPC_CD
            AND LP.NDC11=BASE_VCML.DRUG_ID
            AND BASE_VCML.VALID_GPPC = 'Y'
            WHERE
            lp.qc_status = 0
            AND maclist LIKE 'MAC%' ;


            INSERT INTO
            `{self.my_dict["GMS ENR TRU LP CUST PRICE TERMED HIST WR"]}`
            SELECT
            A.maclist,
            A.gpi,
            A.gppc,
            A.ndc11,
            A.NAME,
            A.effdate,
            A.termdate,
            CAST(A.BRND_MACPRC AS string) AS BRND_MACPRC,
            CAST(A.GNRC_MACPRC AS string) AS GNRC_MACPRC,
            CAST(A.BRND_CurrentMAC AS string) AS BRND_CurrentMAC,
            CAST(A.GNRC_CurrentMAC AS string) AS GNRC_CurrentMAC,
            A.client_name,
            TIMESTAMP,
            A.run_id,
            A.process_gid,
            CURRENT_TIMESTAMP(),
            CURRENT_DATE(),
            B.Termed_Reason
            FROM
            `{self.my_dict["GMS ENR TRU LP CUST APPROVED RO"]}` A
            JOIN
            `{self.my_dict["GMS ENR TRU LP CUST PRICE QC TERMED WR"]}` B
            ON
            A.client_name = b.client_name
            AND A.maclist = b.maclist
            AND A.gpi = b.gpi
            AND A.gppc = b.gppc
            AND A.ndc11 = b.ndc11
            WHERE
            B.termed_reason != "NON TERMED";


            INSERT INTO
            `{self.my_dict["GMS ENR TRU LP CUST PRICE EXCLUDED WR"]}`
            SELECT
            DISTINCT JA.maclist,
            JA.gpi,
            JA.gppc,
            JA.ndc11,
            JA.NAME,
            JA.effdate,
            JA.termdate,
            CAST (JA.BRND_MACPRC AS STRING),
            CAST (JA.GNRC_MACPRC AS STRING),
            CAST(JA.BRND_CurrentMAC AS STRING),
            CAST(JA.GNRC_CurrentMAC AS STRING),
            JA.client_name,
            JA.TIMESTAMP,
            JA.run_id,
            JA.process_gid,
            JA.insert_ts
            FROM (
            SELECT
                run_id,
                run_date,
                status
            FROM
                `{self.my_dict["GMS ENRV TRU LP CUST PM RUN REVIEW STATUS UCL RO"]}`) RV
            JOIN (
            SELECT
                HIST.CREATE_DATETIME,
                LP.*
            FROM
                `{self.my_dict["GMS ENRV TRU LP CUST OUTPUT TEXT FILE HIST RO"]}` HIST
            JOIN
                `{self.my_dict["GMS ENR TRU LP CUST PRICE QC TERMED WR"]}` NT
            ON
                HIST.maclist=NT.maclist
                AND HIST.gpi=NT.gpi
                AND HIST.gppc=NT.gppc
                AND TRIM(HIST.ndclabel)||TRIM(HIST.ndcprod)||TRIM(HIST.ndcpkg)=NT.NDC11
                AND LOWER(HIST.CREATED_TEXT_FILE_NAME) LIKE 'ger_daily_maintenance_%'
                AND NT.TERMED_REASON = "NON TERMED"
            JOIN
                `{self.my_dict["GMS ENR TRU LP CUST APPROVED RO"]}` lp
            ON
                lp.client_name = NT.client_name
                AND lp.maclist = NT.maclist
                AND lp.gpi = NT.gpi
                AND lp.gppc = NT.gppc
                AND lp.ndc11 = NT.ndc11 ) JA
            ON
            RV.run_id=JA.run_id
            WHERE
            FORMAT_DATE("%Y%m%d",JA.CREATE_DATETIME)>=FORMAT_DATE("%Y%m%d",DATE_SUB(RV.RUN_Date,INTERVAL 1 DAY))
            AND RV.status='Approved';


            TRUNCATE TABLE
            `{self.my_dict["GMS ENR TRU LP CUST PRICE NON EXCLUDED WR"]}`;


            INSERT INTO
            `{self.my_dict["GMS ENR TRU LP CUST PRICE NON EXCLUDED WR"]}`
            SELECT
            DISTINCT B.chnl_ind,
            B.base_mac_list_id,
            A.maclist,
            A.gpi,
            A.gppc,
            A.ndc11,
            A.NAME,
            A.effdate,
            A.termdate,
            A.BRND_MACPRC,
            A.GNRC_MACPRC,
            B.vcml_brnd_mac_prc,
            B.vcml_gnrc_mac_prc,
            A.BRND_CurrentMAC,
            A.GNRC_CurrentMAC,
            B.UCL_MAC_APEAL_CD,
            b.mac_eff_dt,
            b.mac_exprn_dt,
            A.client_name,
            A.TIMESTAMP,
            A.run_id,
            A.process_gid,
            B.Termed_Reason,
            CURRENT_TIMESTAMP()
            FROM
            `{self.my_dict["GMS ENR TRU LP CUST APPROVED RO"]}` A
            JOIN
            `{self.my_dict["GMS ENR TRU LP CUST PRICE QC TERMED WR"]}` b
            ON
            A.client_name = b.client_name
            AND A.maclist = b.maclist
            AND A.gpi = b.gpi
            AND A.gppc = b.gppc
            AND A.ndc11 = b.ndc11
            LEFT JOIN
            `{self.my_dict["GMS ENR TRU LP CUST PRICE EXCLUDED WR"]}` c
            ON
            b.gpi=c.gpi
            AND b.maclist=c.maclist
            AND b.gppc=c.gppc
            AND b.run_id=c.run_id
            AND b.ndc11=c.ndc11
            AND A.process_gid=c.process_gid
            WHERE
            b.termed_reason = "NON TERMED"
            AND c.gpi IS NULL
            AND c.maclist IS NULL
            AND c.gppc IS NULL
            AND c.run_id IS NULL
            AND c.ndc11 IS NULL;
            """

            # Step 5: Update load log with success status
            update_load_log_query = f"""
            UPDATE `{self.my_dict["GMS ENR TRU LP CUST LOAD LOG WR"]}`
            SET process_end_time = current_timestamp(),
            status = 'SUCCESS'
            WHERE process_id = '{process_id}'

            """

            client.query(update_load_log_query).result()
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



