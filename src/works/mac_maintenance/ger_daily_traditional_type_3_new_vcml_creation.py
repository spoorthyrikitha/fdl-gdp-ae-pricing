# %%
### =============================================
###
### Script Name: pre_process_ger_opt_base_mac_lists
###
### Description: This job populates the GER_OPT_BASE_MAC_LISTS table with latest pricing 
### data from the EDP tables
###
### Version: 1.0
###
### Date: 01-Jun-2024
###
### Author: Nagaraj Pethe
###
### ==============================================

# %%
### ==============================================
###
###   INSTRUCTIONS:
###
###   Before running this code, you must follow these steps:
###   1. Change the directory in step 2 to your specific user id in os.chdir()
###   2. Update the name of the files "integration_process_name" and "projConf_integration_process_name" to
###   match the metadata entry process name this program refers to. The "integration_process_name" file name
###   must exactly match the 'prcs_nm' field in both the control metadata tables for the job to run
###   sucessfully. 
###   3. Update any references to "integration_process_name" and "projConf_integration_process_name" to the 
###   the new names of the files you just updated
###   4. Update the code in step 7 to your specific data needs for this process (see TODO comment)
###   5. Save file and use build file to convert all jupyter notebooks to python files through build command
###   6. If running locally: Run all the code through Step 9 as is
###   7. If running with cluster or driver: Comment out the code in step 9, build code,
###   deploy code, and submit a spark job
###
### ==============================================

# %% [markdown]
# ## Step 1 - System package
# - These packages will be provided by the environment
# - These packages cannot be overwriten by customized packaging or dependency
# - The system will give error when we include these packages in libs.zip or dataprocessing.zip

# %%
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


# %% [markdown]
# ## Step 2 - Activate Data Processing package
# - These packages are CVS developed reuseable coding modules
# - When developing with jupyter notebook, we need to make sure the package was included in ../dataprocessing
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build 
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit

# %%
if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
    #print("**** Use zip dataprocessing.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")
else:
    os.chdir("/home/rahul_rajaram/workStation/PyFrameWork/de-gms-pricing/src/works/mac_maintenance")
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
#spark.conf.set("spark.sql.crossJoin.enabled", "true")
#pd.reset_option('^display.', silent=True)

# %% [markdown]
# ## Step 3 - activate Conda environment package
# - These packages are third party packages we installed with pip install or conda install
# - To import third party packages, please make sure you include them into the libs directory with:
#     - pip install -r requirements_pip.txt -t /home/user_id/workStation/PyFrameWork/development/src/libs
# - When developing with jupyter notebook, we need to make sure the package was included in ../libs
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build 
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit

# %%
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

# %% [markdown]
# ## Step 4 - Activate global Configuration file
# - Development/Makefile will pick up the correct global configration file into conf.zip to deploy
# - Build & deploy => will use conf/sndbx => development environment
# - Release => will use the conf/prod => production environment

# %%
if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
   # print("**** Use zip conf.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")

else:
    sys.path.insert(0, '../../conf/sndbx')
#     print("**** Use local dependency - ../../conf/sndbx ****")

# %% [markdown]
# ## Step 5 - Local Function
# - This section holds the highly customized function for this specific project
# - If the function could be reused, please migrate the function into dataprocessing package

# %%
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

# %%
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

# %%
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())

# %% [markdown]
# ## Step 6 - Project level code
# - This is for project-level coding
# - All code in this step should be commented out
# - Use this section to do freestyle development

# %% [markdown]
# ## Step 7 - Copy productionalized code in Step 6 into the following function

# %% [markdown]
# - Action 1: Change class name
# - Action 2: override def processData(self) with code for this specific process
# - Action 3: use the configuration file: 
#         - self.sysConf => global configuration file
#         - self.projConf => project specific configuration file
# - Action 4: Replace any hardcoded values with values specified in the configuration files

# %%
class type_3_vcml_creation(FDPAnalyzer):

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
            
            ## TODO: !! ADD IN INTEGRATION CODE PER TENANT REQUIREMENTS HERE !!
            ## Below is a templae query as a placeholder, not real code
            ## Please fill in with your integration process requirements
            # print(self.my_dict["GMS ENR GER OPT BASE MAC LISTS WR"])
            print("**********************************************************************")
            print("query 1")
            query =f"""
             SELECT  * from {self.my_dict["GMS ENR GER OPT VCML REFERENCE WK"]}
            WHERE extract(DATE from Process_Date) = Current_Date
            AND Rec_Curr_Ind = 'Y'
            AND Transaction_Type_CD = '3'
            AND ETL_Processed_TimeStamp IS NULL
            AND Clone_VCML IS NULL limit 1;
            """


            print(query)
            query_job = client.query(query).result()
            print(query_job)
            print("***************************************************************************")
            print("**********************************************************************")
            print("query 2")
            query =f"""
            Truncate table {self.my_dict["GMS ENR GER OPT PRICING TYPE3"]}
            """


            print(query)
            query_job = client.query(query).result()
            print(query_job)
            print("***************************************************************************")
            print("**********************************************************************")
            print("query3")
            query =f"""
           INSERT INTO
    {self.my_dict["GMS ENR GER OPT PRICING TYPE3"]}

SELECT DISTINCT
    '*DEFAULT' AS DEFAULT_COLUMN,
    ' ' AS FILLER,
    MACLIST,
    GPI,
    GPPC,
    NDCLABEL,
    NDCPROD,
    NDCPKG,
    ' ' AS STATUS,
    '1' || format_timestamp('%y%m%d',MAC_EFF_DT) AS FROMDT,
    '1' || format_timestamp('%y%m%d',MAC_EXPRN_DT) AS THRUDT,
    Cast(
        LPad (
            Replace (
                Cast(
                    format('%.5f',round(Cast(Round(Final_Price, 4) AS Numeric ),5)) AS STRING
                ),
                '.',
                ''
            ),
            13,
            '0'
        ) AS STRING
    )  AS MACPRC,
    Chr (13) AS LAST,
    Current_Timestamp() AS CREATE_DATETIME,
    'Work_Table_Option_3_New_VCML_' || format_date ('%m-%d-%Y',Current_Date) || '.txt' AS CREATED_TEXT_FILE_NAME
FROM
    (
        select
            *,
            CASE
                WHEN Scaled_Price = 0.00000 THEN 0.00000 -- If Base Price is 0, then propogate it to VCML as 0
                WHEN Price_Ovrd_Amount IS NOT NULL THEN Price_Ovrd_Amount -- If Override price exists, then use it..
                WHEN (
                    Floor_Price IS NULL
                    OR Cap_Price IS NULL
                ) THEN Scaled_Price -- If Floor or Cap price is not found, apply Base times Scale Price
                WHEN Floor_Price > Scaled_Price
                AND Floor_Price <= Cap_Price THEN Floor_Price -- If Floor Price is higher than calc price, then set Floor price
                WHEN Floor_Price > Scaled_Price
                AND Floor_Price > Cap_Price THEN Cap_Price -- If Floor Price is higher than Cap price, then set Cap price
                WHEN Floor_Price <= Scaled_Price
                AND Scaled_Price <= Cap_Price THEN Scaled_Price -- If Calc price is higher than floor price, then set Calc price
                WHEN Floor_Price < Scaled_Price
                AND Scaled_Price > Cap_Price THEN Cap_Price -- If Calc price is higher than Cap price, then set Cap price
                ELSE Scaled_Price
            END AS Final_Price
        from
            (
                SELECT
                    wrk.Customer_ID,
                    wrk.CHNL_IND,
                    wrk.Base_MAC_List_ID_New as Base_MAC_List_ID,
                    wrk.Scale_Factor_New AS Scale_Factor,
                    wrk.VCML_ID AS MACLIST,
                    mac.MAC_GPI_CD AS GPI,
                    mac.MAC_GPPC_CD AS GPPC,
                    mac.MAC_NDC_LBLR_ID AS NDCLABEL,
                    mac.MAC_NDC_PROD_CD AS NDCPROD,
                    mac.MAC_NDC_PKG_CD AS NDCPKG,
                    mac.DRUG_ID,
                    mac.MAC_EFF_DT,
                    mac.MAC_EXPRN_DT,
                    pr.Floor_Price,
                    pr.Cap_Price,
                    pr.Rec_Effective_Date,
                    pr.Rec_Expiration_Date,
                    ovd.Price_Ovrd_Amount,
                    ovd.Price_Ovrd_Eff_DT,
                    ovd.Price_Ovrd_Exprn_DT,
                    round(Cast(
                        (mac.MAC_COST_AMT * wrk.Scale_Factor_New) AS Numeric 
                    ),5) AS Scaled_Price
                FROM
                    {self.my_dict["GMS ENR GER OPT VCML REFERENCE WK"]} wrk
                    INNER JOIN {self.my_dict["FDM CNFV GER OPT BASE MAC LIST"]} mac ON wrk.Base_MAC_List_ID_New = mac.MAC_LIST_ID
                    LEFT JOIN {self.my_dict["FDM CNFV GER OPT VW PRICE RECOMM REF MERGE"]} pr ON pr.VCML_ID = wrk.VCML_ID
                    AND pr.MAC_GPI_CD = mac.MAC_GPI_CD
                    AND pr.MAC_GPPC_CD = mac.MAC_GPPC_CD
                    AND pr.DRUG_ID = mac.DRUG_ID
                    AND pr.REC_CURR_IND = 'Y'
                    AND pr.FLOOR_PRICE <> 0.00000
                    AND pr.REC_EXPIRATION_DATE = '2039-12-31'
                    LEFT JOIN {self.my_dict["FDM CNFV VW PRICE OVERRIDE MERGE"]} ovd ON ovd.VCML_ID = wrk.VCML_ID
                    AND ovd.MAC_GPI_CD = mac.MAC_GPI_CD
                    AND ovd.MAC_GPPC_CD = mac.MAC_GPPC_CD
                    AND ovd.DRUG_ID = mac.DRUG_ID
                    AND Current_Date BETWEEN ovd.Price_Ovrd_Eff_DT AND ovd.Price_Ovrd_exprn_DT
                WHERE
                    extract(
                        date
                        from
                            wrk.Process_Date
                    ) = Current_Date
                    AND wrk.Rec_Curr_Ind = 'Y'
                    AND wrk.Transaction_Type_CD = '3'
                    AND wrk.ETL_Processed_TimeStamp IS NULL
                    AND wrk.Clone_VCML IS NULL
                    AND (
                        wrk.LP_CLIENT IS NULL
                        OR Upper(Trim(wrk.LP_CLIENT)) = 'N'
                        OR Upper(Trim(wrk.LP_CLIENT)) = ''
                    )
                    AND mac.MAC_STUS_CD = 'A'
                    AND mac.CURR_IND = 'Y'
                    AND mac.VALID_GPPC = 'Y'
                    AND mac.MAC_EXPRN_DT > Current_Date
            )
    ) calc
            """


            print(query)
            query_job = client.query(query).result()
            print(query_job)
            print("***************************************************************************")
            print("**********************************************************************")
            print("query 4")
            query =f"""
           INSERT INTO
    {self.my_dict["GMS ENR GER OPT PRICING TYPE3"]}
SELECT DISTINCT
    '*DEFAULT' AS DEFAULT_COLUMN,
    ' ' AS FILLER,
    MACLIST,
    GPI,
    GPPC,
    NDCLABEL,
    NDCPROD,
    NDCPKG,
    ' ' AS STATUS,
    FROMDT,
    THRUDT,
    Cast(
        LPad (
            Replace (
                Cast(
                    format('%.5f',round(Cast(Round(MAC_COST_AMT, 4) AS Numeric ),5)) AS STRING
                ),
                '.',
                ''
            ),
            13,
            '0'
        ) AS STRING
    )  AS MACPRC,
    Chr (13) AS LAST,
    Current_Timestamp() AS CREATE_DATETIME,
    'Work_Table_Option_3_New_VCML_' || format_date ('%m-%d-%Y',Current_Date) || '.txt' AS CREATED_TEXT_FILE_NAME
FROM
    (
        SELECT
            wrk.VCML_ID AS MACLIST,
            mac.MAC_GPI_CD AS GPI,
            mac.MAC_GPPC_CD AS GPPC,
            mac.MAC_NDC_LBLR_ID AS NDCLABEL,
            mac.MAC_NDC_PROD_CD AS NDCPROD,
            mac.MAC_NDC_PKG_CD AS NDCPKG,
            '1' || format_timestamp('%y%m%d',MAC_EFF_DT) AS FROMDT,
            '1' || format_timestamp('%y%m%d',MAC_EXPRN_DT) AS THRUDT,
            mac.MAC_COST_AMT,
            mac.curr_ind,
            mac.mac_stus_cd
        FROM
            {self.my_dict["GMS ENR GER OPT VCML REFERENCE WK"]} wrk
            INNER JOIN {self.my_dict["FDM CNFV GER OPT BASE MAC LIST"]} mac 
            ON wrk.VCML_ID = mac.MAC_LIST_ID
        WHERE
            extract(
                        date
                        from
                            wrk.Process_Date
                    ) = Current_Date
            AND wrk.Rec_Curr_Ind = 'Y'
            AND wrk.Transaction_Type_CD = '3'
            AND wrk.ETL_Processed_TimeStamp IS NULL
            AND wrk.Clone_VCML IS NULL
            AND (
                wrk.LP_CLIENT IS NULL
                OR Upper(Trim(wrk.LP_CLIENT)) = 'N'
                OR Upper(Trim(wrk.LP_CLIENT)) = ''
            )
            AND mac.MAC_STUS_CD = 'A'
            AND mac.CURR_IND = 'Y'
            AND mac.VALID_GPPC = 'Y'
            AND mac.MAC_EXPRN_DT > Current_Date
    ) calc
            """


            print(query)
            query_job = client.query(query).result()
            print(query_job)
            print("***************************************************************************")
            print("query 5")
            query =f"""
            SELECT DEFAULT_COLUMN, FILLER, MACLIST, GPI, GPPC, NDCLABEL, NDCPROD,
NDCPKG, STATUS, FROMDT, THRUDT, MACPRC, "LAST"
FROM {self.my_dict["GMS ENR GER OPT PRICING TYPE3"]}
WHERE extract(
  date
  from
  CREATE_DATETIME
 ) = Current_Date
ORDER BY MACLIST, GPI, GPPC, NDCLABEL, NDCPROD, NDCPKG, FROMDT;
            """


            print(query)
            query_job = client.query(query).result()
            print(query_job)
            print("***************************************************************************")
            print("***************************************************************************")
            print("query 6")
            query =f"""
           INSERT INTO
    {self.my_dict["GMS ENR GER OPT VCML REFERENCE"]} (
        Customer_ID,
        CHNL_IND,
        Base_MAC_List_ID,
        VCML_ID,
        Scale_Factor,
        Rec_Effective_Date,
        Rec_Expiration_Date,
        Reporting_GID,
        Rec_Curr_Ind,
        Rec_Add_User,
        Rec_Add_TS,
        Rec_Chg_User,
        Rec_Chg_TS,
        Unique_Row_ID,
        Base_Factor,
        VCML_Reference_WorkTable_GID,
        Floor_Ind,
        Brand_Generic_CD
    )
SELECT
    wrk.Customer_ID AS Customer_ID,
    wrk.CHNL_IND AS CHNL_IND,
    wrk.Base_MAC_List_ID_New AS Base_MAC_List_ID,
    wrk.VCML_ID AS VCML_ID,
    wrk.Scale_Factor_New AS Scale_Factor,
    Current_Date AS Rec_Effective_Date,
    date(parse_timestamp('%Y-%m-%d','2039-12-31')) AS Rec_Expiration_Date,
    NULL AS Reporting_GID,
    'Y' AS Rec_Curr_Ind,
    'Informatica ETL New VCML Option 3 Worktable' AS Rec_Add_User,
    Current_Timestamp AS Rec_Add_TS,
    'Informatica ETL New VCML Option 3 Worktable' AS Rec_Chg_User,
    Current_Timestamp AS Rec_Chg_TS,
    mx.max_id + Row_Number() Over (
        ORDER BY
            VCML_ID
    ) AS Unique_Row_ID,
    CASE
        WHEN wrk.Base_Factor IS NULL THEN 1.00000
        ELSE wrk.Base_Factor
    END AS Base_Factor,
    wrk.VCML_Reference_Work_GID AS VCML_Reference_WorkTable_GID,
    CASE
        WHEN wrk.Floor_Ind IS NULL
        or trim(wrk.Floor_Ind) = '' THEN 'N'
        ELSE 'Y'
    END AS Floor_Ind,
    Coalesce(wrk.Brand_Generic_CD, 'G') AS Brand_Generic_CD
FROM
    {self.my_dict["GMS ENR GER OPT VCML REFERENCE WK"]} wrk
    JOIN (
       
        SELECT
            Coalesce(Max(unique_row_id), 0) AS max_id
        FROM
            {self.my_dict["GMS ENR GER OPT VCML REFERENCE"]}
      ) mx ON 1 = 1
WHERE
    extract(
        date
        from
            wrk.Process_Date
    ) = Current_Date
    AND wrk.Rec_Curr_Ind = 'Y'
    AND wrk.Transaction_Type_CD = '3'
    AND wrk.ETL_Processed_TimeStamp IS NULL
    AND wrk.Clone_VCML IS NULL
    AND (
        wrk.LP_CLIENT IS NULL
        OR Upper(Trim(wrk.LP_CLIENT)) = 'N'
        OR Upper(Trim(wrk.LP_CLIENT)) = ''
    )
            """


            print(query)
            query_job = client.query(query).result()
            print(query_job)
            print("***************************************************************************")
            print("***************************************************************************")
            print("query 7")
            query =f"""
            UPDATE {self.my_dict["GMS ENR GER OPT VCML REFERENCE WK"]}
SET REC_CURR_IND = 'N'
,REC_CHG_USER = 'Informatica ETL New VCML Option 3 Worktable'
,REC_CHG_TS = Current_Timestamp
,ETL_PROCESSED_TIMESTAMP = Current_Timestamp
,REC_EXPIRATION_DATE_NEW = Current_Date
WHERE Cast(PROCESS_DATE AS DATE)= Current_Date
AND REC_CURR_IND = 'Y'
AND Trim(TRANSACTION_TYPE_CD) = '3'
AND VCML_ID IN (SELECT VCML_ID FROM {self.my_dict["GMS ENR GER OPT VCML REFERENCE"]} WHERE 
Rec_Curr_Ind = 'Y' AND extract ( date from Rec_Add_TS) = Current_Date AND REC_ADD_USER = 'Informatica ETL New VCML Option 3 Worktable')

            """


            print(query)
            query_job = client.query(query).result()
            print(query_job)
            print("***************************************************************************")

            
            # query_job = client.query(query).result()
            # for i in query_job:
            #     print(i)
            print("Load completed successfully")

        except:
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


# %%


# %% [markdown]
# ### Step 8 - Edit the Function name to match Step 7

# %% [markdown]
# ### Runnable Function
# - Action 1: Enable the following processing() function => when using build
#     - Disable processing calling => when using driver => otherwise it will run twice
# - Action 2: change class name
# - Action 3: be aware the projConfName will be different:
#         - when running on jupyter notebook: do not need package name = projConf_tempalte_deleteme
#         - when running with Driver: use package name = template.projConf_tempalte_deleteme
#         - When running through spark-submit = template.projConf_tempalte_deleteme

# %%
def processing(sysConfName='fdp_env', projConfName='template.projConf_sampleDemo', tenantName='fdm', env='dev'):
    myProcessor=type_3_vcml_creation(sysConfName=sysConfName, projConfName=projConfName, tenantName=tenantName, env=env)
    myProcessor.processing()


