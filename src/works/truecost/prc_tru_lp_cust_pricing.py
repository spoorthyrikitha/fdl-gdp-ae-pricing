#!/usr/bin/env python
# coding: utf-8

# In[ ]:



### =============================================
###
### Script Name: prc_tru_lp_cust_approved
###
### Description: This python file has the pre config SQL for LP CUST Algo run
###
### Version: 1.1
###
### Date: June 05,2025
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
import pyspark
from pyspark import SparkContext
sc = SparkContext.getOrCreate()

#import pandas as pd
#import numpy as np

#print(os.environ['HADOOP_HOME'])
#print(os.environ['SPARK_HOME'])
#print(os.environ['PYSPARK_SUBMIT_ARGS'])
#os.environ['PYTHONPATH']='/home/c109510/workStation/PyFrameWork/customModules:/usr/hdp/current/spark2-client/python/lib/py4j-0.10.4-src.zip:/usr/hdp/current/spark2-client/python/:'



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
            values(cast('{process_id}' as string),'TRUECOST', 'LP CUST FINAL PROCESS',current_timestamp(),NULL,'STARTED','','',current_timestamp())
            """

            client.query(insert_load_log_query).result()


            # Step 2: Truncate the pricing table
            truncate_pricing_query = f"""
            truncate TABLE `{self.my_dict["GMS ENR TRU LP CUST PRICING WR"]}`;
            """
            client.query(truncate_pricing_query).result()

            # Step 3: Load the pricing table
            insert_pricing_query = f"""
            
            INSERT INTO `{self.my_dict["GMS ENR TRU LP CUST PRICING WR"]}`
            SELECT
            a.maclist,
            a.GPI,
            a.GPPC,
            a.NDC_LABEL,
            a.NDCPROD,
            a.NDCPKG,
            a.FROMDT,
            a.THRUDT,
            a.out_BRNDPrice,
            a.out_GNRCPrice,
            a.floor_price,
            a.BRND_override_price,
            a.GNRC_override_price,
            a.vcml_brnd_mac_prc,
            a.vcml_gnrc_mac_prc,
            a.UCL_MAC_APEAL_CD,
            a.BRND_final_price,
            a.GNRC_final_price,
            a.BRND_PRICE_CATEGORY,
            a.GNRC_PRICE_CATEGORY,
            Cast(
            CASE 
                WHEN Cast(a.vcml_brnd_mac_prc AS NUMERIC) = 0 THEN 0
                ELSE ((a.BRND_final_price - Cast(a.vcml_brnd_mac_prc AS NUMERIC)) / Cast(a.vcml_brnd_mac_prc AS NUMERIC)) * 100
            END AS STRING
            ) AS brnd_change_percent,

            Cast(
            CASE 
                WHEN Cast(a.vcml_gnrc_mac_prc AS NUMERIC) = 0 THEN 0
                ELSE ((a.GNRC_final_price - Cast(a.vcml_gnrc_mac_prc AS NUMERIC)) / Cast(a.vcml_gnrc_mac_prc AS NUMERIC)) * 100
            END AS STRING
            ) AS gnrc_change_percent,
            client_name,
            TIMESTAMP,
            run_id,
            process_gid,
            Current_Timestamp AS insert_ts,
            a.Termed
            FROM(
            SELECT
            LPEXC.maclist,
            LPEXC.GPI,
            LPEXC.GPPC,
            Substr(LPEXC.ndc11,1,5) AS NDC_LABEL,
            Substr(LPEXC.ndc11,6,4) AS NDCPROD,
            Substr(LPEXC.ndc11,10,2) AS NDCPKG,
            LPEXC.effdate AS FROMDT,
            LPEXC.TERMDATE AS THRUDT,
            LPEXC.BRND_MACPRC AS out_BRNDPrice,
            LPEXC.GNRC_MACPRC AS out_GNRCPrice,
            FLR.floor_price AS floor_price,
            OVRD.BRND_Price_Ovrd_Amount AS BRND_override_price,
            OVRD.GNRC_Price_Ovrd_Amount AS GNRC_override_price,
            LPEXC.vcml_brnd_mac_prc,
            LPEXC.vcml_gnrc_mac_prc,
            LPEXC.UCL_MAC_APEAL_CD,
            CASE
                WHEN BRND_MACPRC IS NULL THEN LPEXC.vcml_brnd_mac_prc
            --    WHEN OVRD.BRND_Price_Ovrd_Amount IS NOT NULL THEN OVRD.BRND_Price_Ovrd_Amount
            --    WHEN FLR.floor_Price > LPEXC.BRND_MACPRC THEN FLR.floor_price
                ELSE LPEXC.BRND_MACPRC
            END
            AS BRND_final_price,
            CASE
                WHEN GNRC_MACPRC IS NULL THEN LPEXC.vcml_gnrc_mac_prc
            --    WHEN OVRD.GNRC_Price_Ovrd_Amount IS NOT NULL THEN OVRD.GNRC_Price_Ovrd_Amount
                WHEN FLR.floor_price > LPEXC.GNRC_MACPRC THEN FLR.floor_price
                ELSE LPEXC.GNRC_MACPRC
            END
            AS GNRC_final_price,
            CASE
                WHEN BRND_MACPRC IS NULL THEN 'vcml'
            --    WHEN OVRD.BRND_Price_Ovrd_Amount IS NOT NULL THEN 'ovd'
            --    WHEN FLR.floor_Price > LPEXC.BRND_MACPRC THEN 'floor'
                ELSE 'calc'
            END
            AS BRND_PRICE_CATEGORY,
            CASE
                WHEN GNRC_MACPRC IS NULL THEN 'vcml'
            --    WHEN OVRD.GNRC_Price_Ovrd_Amount IS NOT NULL THEN 'ovd'
                WHEN FLR.floor_price > LPEXC.GNRC_MACPRC THEN 'floor'
                ELSE 'calc'
            END
            AS GNRC_PRICE_CATEGORY,
            

            client_name,
            TIMESTAMP,
            run_id,
            LPEXC.process_gid,
            Current_Timestamp AS insert_ts,
            CASE
                WHEN LPEXC.Termed_Reason != 'NON TERMED' THEN 'Y'
                ELSE 'N'
            END
            AS Termed
            FROM
            `{self.my_dict["GMS ENR TRU LP CUST PRICE NON EXCLUDED RO"]}` LPEXC
            LEFT JOIN
            `{self.my_dict["GMS ENR TRU LP CUST DRUG FLOOR PRICING WR"]}` FLR
            ON
            LPEXC.maclist = FLR.VCML_ID
            AND LPEXC.gpi = FLR.MAC_GPI_CD
            AND LPEXC.GPPC = FLR.MAC_GPPC_CD
            AND LPEXC.ndc11 = FLR.DRUG_ID
            AND FLR.rec_curr_ind = 'Y'
            AND Current_Date() BETWEEN FLR.rec_effective_date
            AND FLR.rec_expiration_date
            LEFT JOIN
            `{self.my_dict["GMS ENRV TRU LP CUST OVERRIDE PRICING WR"]}` OVRD
            ON
            LPEXC.maclist = OVRD.VCML_ID
            AND LPEXC.gpi = OVRD.MAC_GPI_CD
            AND LPEXC.GPPC = OVRD.MAC_GPPC_CD
            AND LPEXC.ndc11 = OVRD.DRUG_ID
            AND Current_Date() BETWEEN OVRD.price_ovrd_eff_dt
            AND OVRD.price_ovrd_exprn_dt
            WHERE LPEXC.process_gid = '{process_id}'
            )a;

            """

            client.query(insert_pricing_query).result()

            # Step 4: Load the RXCLAIM pricing table
            truncate_rxclaim_query = f"""
            truncate TABLE `{self.my_dict["GMS ENR TRU LP CUST PRICING RXCLAIM WR"]}`;
            """
            client.query(truncate_rxclaim_query).result()

            # Step 5: Insert into RXCLAIM pricing table
            insert_rxclaim_query = f"""

            INSERT INTO `{self.my_dict["GMS ENR TRU LP CUST PRICING RXCLAIM WR"]}`
            WITH
            medd_egwp AS (
            SELECT
                DISTINCT b.customer_id,
                CASE
                WHEN Current_Date > '2024-11-29' AND MPF = 'Y' THEN Max(b.calendar_year)
                ELSE Min(b.calendar_year)
            END
                AS YEAR,
                b.mpf
            FROM
                `{self.my_dict["GMS ENR TRU LP CUST PRICING RO"]}` a
            LEFT JOIN
                `{self.my_dict["GMS ENRV TRU LP CUST MEDD EGWP LIST RO"]}` b
            ON
                a.client_name = b.customer_id
            WHERE
                calendar_year >= Extract(YEAR From Current_Date())
            GROUP BY
                b.customer_id,
                b.mpf),
            medd_dates AS (
            SELECT
                *
            FROM (
                SELECT
                a.*,
                Row_Number() Over (PARTITION BY calendar_year ORDER BY coding_deadline) AS earliest_deadline
                FROM
                `{self.my_dict["GMS ENRV TRU LP CUST PLAN FINDER DATES RO"]}` a
                WHERE
                coding_deadline >= Current_Date()
                --AND curr_ind = 'Y'
                )
            WHERE
                earliest_deadline = 1),
            clients_withdates AS (
            SELECT
                a.*,
                b.medicare_gov_display_start
            FROM
                medd_egwp a
            JOIN
                medd_dates b
            ON
                a.YEAR = Cast(b.calendar_year AS INT))
            SELECT
            "*DEFAULT" AS DEFAULT_COLUMN,
            '' AS FILLER,
            a.MACLIST,
            a.GPI,
            a.GPPC,
            a.NDC_LABEL,
            a.NDCPROD,
            a.NDCPKG,
            '' AS STATUS,
            CASE
                WHEN c.MPF = 'Y' OR c.MPF = 'N' THEN 'true'
                ELSE 'false'
            END
            AS medd_client_indicator,
            CASE
                WHEN c.MPF = 'N' OR MPF IS NULL THEN FORMAT_DATE("%Y%m%d",Current_Date() + 2)
                WHEN c.MPF = 'Y'
            AND (a.brnd_change_percent <= '0'
                OR a.brnd_change_percent ='0' OR a.gnrc_change_percent <= '0'OR a.gnrc_change_percent ='0' ) THEN FORMAT_DATE("%Y%m%d",Current_Date() + 2)
                WHEN c.MPF = 'Y' AND a.brnd_change_percent >= '0' AND a.gnrc_change_percent >='0' THEN ( SELECT CASE
                WHEN FORMAT_DATE("%Y%m%d",Current_Date()+1) > FORMAT_DATE("%Y%m%d", c.medicare_gov_display_start) THEN FORMAT_DATE("%Y%m%d",Current_Date() + 2)
                WHEN FORMAT_DATE("%Y%m%d",c.medicare_gov_display_start) = FORMAT_DATE("%Y%m%d", '2039-12-31') THEN FORMAT_DATE("%Y%m%d",Current_Date() + 2)
                ELSE FORMAT_DATE("%Y%m%d",c.medicare_gov_display_start)
            END
                AS go_live )
            END
            AS go_live_dt,
            --b.price_change_indicator,
            a.brnd_change_percent,
            a.gnrc_change_percent,
            THRUDT,
            Format('%.5f', Cast(Round(Cast(BRND_final_price AS float64),4) AS NUMERIC)) AS BRND_Rounded_Price,
            Format('%.5f', Cast(Round(Cast(GNRC_final_price AS float64),4) AS NUMERIC)) AS GNRC_Rounded_Price,
            LPad(REPLACE(Cast(Format('%.5f', Cast(Round(Cast(BRND_final_price AS float64),4) AS NUMERIC))AS string),'.',''),13,'0') AS BRND_MACPRC,
            LPad(REPLACE(Cast(Format('%.5f', Cast(Round(Cast(GNRC_final_price AS float64),4) AS NUMERIC))AS string),'.',''),13,'0') AS GNRC_MACPRC,
            a.UCL_MAC_APEAL_CD,
            ' ' AS CHR13,
            Current_Timestamp AS CREATE_DATETIME,
            a.client_name || '_' || a.run_id || '_' || process_gid AS CREATED_TEXT_FILE_NAME,
            Cast(a.BRND_override_price AS STRING) AS BRND_override_price ,
            Cast(a.GNRC_override_price AS STRING) AS GNRC_override_price,
            Termed,
            a.client_name,
            TIMESTAMP,
            a.run_id,
            process_gid,
            Current_Timestamp AS insert_ts
            FROM
            `{self.my_dict["GMS ENR TRU LP CUST PRICING RO"]}` a
            /*JOIN
            pbm-mac-lp-prod-de.staging.INCREASE_DECREASES b
            ON
            a.maclist = b.maclist
            AND a.gpi = b.gpi
            AND a.gppc = b.gppc
            AND a.NDC_LABEL = b.NDC_LABEL
            AND a.NDCPROD = b.NDCPROD
            AND a.NDCPKG = b.NDCPKG*/
            LEFT JOIN
            clients_withdates c
            ON
            a.client_name = c.customer_id
            /*WHERE
            a.client_name NOT IN (
            SELECT
                client_name
            FROM
                pbm-mac-lp-prod-de.publish.LP_FLOORS_OVERRIDE_USED_ERROR_HIST
            WHERE
                process_gid ='{process_id}' )*/;
            """
            client.query(insert_rxclaim_query).result()
            # Step 6: Update go_live_dt in RXCLAIM table based on effective date
            # This step updates the go_live_dt based on the effective date from the custom effective date table
            print("Updating go_live_dt in RXCLAIM table based on effective date")
            
            update_eff_date_query = f"""

            MERGE INTO
            `{self.my_dict["GMS ENR TRU LP CUST PRICING RXCLAIM WR"]}` Rx
            USING
            (
            SELECT
                client_name,
                run_id,
                change_indicator,
                eff_date
            FROM (
                SELECT
                client_name,
                run_id,
                change_indicator,
                Rank() Over (PARTITION BY client_name, run_id, change_indicator ORDER BY insert_ts DESC) AS lastest_effdate,
                eff_date
                FROM
                `{self.my_dict["GMS ENR TRU LP CUST CUSTOM EFF DATE RO"]}` )
            WHERE
                lastest_effdate = 1) dt
            ON
            rx.client_name = dt.client_name
            AND rx.run_id = dt.run_id
            AND dt.change_indicator =CASE 
                    WHEN Rx.brnd_change_percent > '0' OR Rx.gnrc_change_percent > '0' THEN 'increase' 
                    ELSE 'decrease' 
                END 
            WHEN MATCHED
            THEN
            UPDATE
            SET
            Rx.go_live_dt = dt.eff_date;
            """
            client.query(update_eff_date_query).result()

            # Step 7: Inserting into pricing history table

            insert_pricing_history_query = f"""
            INSERT INTO
            `{self.my_dict["GMS ENR TRU LP CUST PRICING HIST WR"]}`
            SELECT
            DISTINCT DEFAULT_COLUMN,
            FILLER,
            MACLIST,
            GPI,
            GPPC,
            NDC_LABEL,
            NDCPROD,
            NDCPKG,
            STATUS,
            '1'||Substr(LTrim(RTrim(go_live_dt)),3,6) AS FROMDT,
            '1'||Substr(LTrim(RTrim(THRUDT)),3,6) AS THRUDT,
            BRND_MACPRC,
            GNRC_MACPRC,
            UCL_MAC_APEAL_CD,
            CREATE_DATETIME,
            CREATED_TEXT_FILE_NAME,
            client_name,
            TIMESTAMP,
            run_id,
            process_gid,
            insert_ts
            FROM
            `{self.my_dict["GMS ENR TRU LP CUST PRICING RXCLAIM WR"]}`
            WHERE
            PROCESS_GID = '{process_id}';
            """
            client.query(insert_pricing_history_query).result()

            # Step 8: Update load log success
            update_load_log_success_query = f"""
            UPDATE `{self.my_dict["GMS ENR TRU LP CUST LOAD LOG WR"]}`
            SET process_end_time = CURRENT_TIMESTAMP(), 
                failed_reason = '', 
                logfile_path = '/home/C569875/', 
                status = 'SUCCESS' 
            WHERE process_id = '{process_id}' AND process_nm = 'TRUECOST' AND sub_process = 'LP CUST FINAL PROCESS'
            """
            client.query(update_load_log_success_query).result()
            print("Load log updated successfully")
            print("Load completed successfully")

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



