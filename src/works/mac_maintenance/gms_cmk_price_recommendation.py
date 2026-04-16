#!/usr/bin/env python
# coding: utf-8

# In[ ]:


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


# In[ ]:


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


# ## Step 1 - System package
# - These packages will be provided by the environment
# - These packages cannot be overwriten by customized packaging or dependency
# - The system will give error when we include these packages in libs.zip or dataprocessing.zip

# In[1]:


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


# ## Step 2 - Activate Data Processing package
# - These packages are CVS developed reuseable coding modules
# - When developing with jupyter notebook, we need to make sure the package was included in ../dataprocessing
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build 
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit

# In[2]:


if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
    #print("**** Use zip dataprocessing.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")
else:
    os.chdir("/home/nagaraj_pethe/workStation/PyFrameWork/development/src/works/mac_maintenance")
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


# ## Step 3 - activate Conda environment package
# - These packages are third party packages we installed with pip install or conda install
# - To import third party packages, please make sure you include them into the libs directory with:
#     - pip install -r requirements_pip.txt -t /home/user_id/workStation/PyFrameWork/development/src/libs
# - When developing with jupyter notebook, we need to make sure the package was included in ../libs
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build 
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit

# In[3]:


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
# - Development/Makefile will pick up the correct global configration file into conf.zip to deploy
# - Build & deploy => will use conf/sndbx => development environment
# - Release => will use the conf/prod => production environment

# In[4]:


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
# - This section holds the highly customized function for this specific project
# - If the function could be reused, please migrate the function into dataprocessing package

# In[5]:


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


# In[6]:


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


# In[7]:


import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())


# ## Step 6 - Project level code
# - This is for project-level coding
# - All code in this step should be commented out
# - Use this section to do freestyle development

# ## Step 7 - Copy productionalized code in Step 6 into the following function

# - Action 1: Change class name
# - Action 2: override def processData(self) with code for this specific process
# - Action 3: use the configuration file: 
#         - self.sysConf => global configuration file
#         - self.projConf => project specific configuration file
# - Action 4: Replace any hardcoded values with values specified in the configuration files

# In[8]:


class gms_cmk_price_recommendation(FDPAnalyzer):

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
            
            query = f"""
INSERT INTO {self.my_dict['FLOOR VCML PHMY GRP MAP']}
(VCML_ID, Pharmacy_Group , Independent_Ind ,
Rec_Effective_Date, Rec_Expiration_Date, Rec_Curr_Ind, Rec_Add_User ,Rec_Add_TS, Rec_Chg_User , Rec_Chg_TS )

WITH pharmacy_staging as (
Select  v1.vcml_id,v1.rec_Curr_Ind from (
SELECT distinct vcml_id, rec_Curr_Ind
FROM {self.my_dict['FLOOR VCML REF WK']} -- de_gms_vcml_reference_work
WHERE rec_Curr_Ind = 'Y'
AND Floor_ind = 'Y'
AND date(Process_Date) = Current_date
group by 1,2
) v1 
LEFT JOIN 
(select * from {self.my_dict['FLOOR VCML PHMY GRP MAP']} -- fdm_pharmacy_table
where rec_curr_ind = 'Y') v2
ON v1.vcml_id = v2.vcml_id AND v1.rec_Curr_Ind=v2.rec_Curr_Ind
WHERE v2.vcml_id IS NULL
)

SELECT vcml_id
,'IND' as Pharmacy_Group
,'TRUE' as Independent_Ind
,Current_Date as Rec_Effective_Date
,date(2039,12,31) as Rec_Expiration_Date
,'Y' as Rec_Curr_Ind
,Concat('ETL_JOB_INITIAL_CREATE_',format_date('%m%d%Y', current_date())) as Rec_Add_User
,Current_Timestamp as Rec_Add_TS
,Concat('ETL_JOB_INITIAL_CREATE_',format_date('%m%d%Y', current_date())) as Rec_Chg_User
,Current_Timestamp as Rec_Chg_TS
FROM pharmacy_staging;

delete from {self.my_dict['FLOOR STG TABLE']} where true;
INSERT INTO {self.my_dict['FLOOR STG TABLE']}
(VCML_ID, MAC_GPI_CD, MAC_GPPC_CD, DRUG_ID, Cap_amt, Floor_amt,Rec_Effective_Date, Rec_Expiration_Date, Rec_Curr_Ind, Rec_Add_User,
Rec_Add_TS, Rec_Chg_User, Rec_Chg_TS) 


with pharmacy_final_data as (
SELECT 
VCML_ID
,'1' AS key1
FROM {self.my_dict['FLOOR VCML PHMY GRP MAP']}
WHERE
Independent_Ind = 'TRUE'
AND Rec_Curr_Ind = 'Y'
AND Rec_Add_User = Concat('ETL_JOB_INITIAL_CREATE_',format_date('%m%d%Y', current_date()))
GROUP BY VCML_ID
),

MAC_1026 as (
SELECT
MAC_GPI_CD,
MAC_GPPC_CD,
MAC_COST_AMT,
MAC_NDC_LBLR_ID || MAC_NDC_PROD_CD || MAC_NDC_PKG_CD AS DRUG_ID,
'1' AS key2
FROM {self.my_dict['FLOOR BASE MAC LIST']} 
WHERE
MAC_LIST_ID = 'MAC1026'
AND  Valid_gppc = 'Y' AND MAC_EXPRN_DT =  date(2039,12,31)
)

SELECT
v1.VCML_ID
,v2.MAC_GPI_CD
,v2.MAC_GPPC_CD
,v2.DRUG_ID
,Cast('100000000.00000' AS numeric) AS cap_amt
,Cast(v2.MAC_COST_AMT AS numeric) AS floor_amt
,current_date() AS REC_EFFECTIVE_DATE
,date(2039,12,31) AS REC_EXPIRATION_DATE
,'Y' AS REC_CURR_IND
,'ETL_JOB_INITIAL_CREATE' AS REC_ADD_USER
,current_date AS REC_ADD_TS
,'ETL_JOB_INITIAL_CREATE' AS REC_CHG_USER
,current_date AS REC_CHG_TS
FROM
pharmacy_final_data v1
join 
MAC_1026 v2
ON
v1.key1=v2.key2 ;

merge into {self.my_dict['FLOOR FINAL TABLE']} t
using {self.my_dict['FLOOR STG TABLE']} s
on t.vcml_id = s.vcml_id
and t.mac_gpi_cd = s.mac_gpi_cd
and t.mac_gppc_cd = s.mac_gppc_cd
and t.drug_id = s.drug_id
and t.rec_curr_ind = s.rec_curr_ind
when not matched then insert row;

            """

            print(query)
            query_job = client.query(query).result()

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


# In[ ]:





# ### Step 8 - Edit the Function name to match Step 7

# ### Runnable Function
# - Action 1: Enable the following processing() function => when using build
#     - Disable processing calling => when using driver => otherwise it will run twice
# - Action 2: change class name
# - Action 3: be aware the projConfName will be different:
#         - when running on jupyter notebook: do not need package name = projConf_tempalte_deleteme
#         - when running with Driver: use package name = template.projConf_tempalte_deleteme
#         - When running through spark-submit = template.projConf_tempalte_deleteme

# In[10]:


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    #fdp_env.fdp_conf(tenantName=tenantName)
    myProcessor=gms_cmk_price_recommendation(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()