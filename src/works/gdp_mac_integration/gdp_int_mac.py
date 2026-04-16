#!/usr/bin/env python
# coding: utf-8

# In[ ]:


### =============================================
###
### Script Name: 
###
### Description: This is the template for an FDP tenant's development team to create 
### a pySpark submitable program for tenant integration in FDP, involving any
### data manipulation they need to do via code.  
###
### Version: 1.1
###
### Date: 11-17-2022
###
### Author: c109510 - Yuntao Liu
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


# ## Step 2 - Activate Data Processing package
# - These packages are CVS developed reuseable coding modules
# - When developing with jupyter notebook, we need to make sure the package was included in ../dataprocessing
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
    os.chdir("/home/c012209/workStation/PyFrameWork/development/src/works/demo_integration")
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
# - Development/Makefile will pick up the correct global configration file into conf.zip to deploy
# - Build & deploy => will use conf/sndbx => development environment
# - Release => will use the conf/prod => production environment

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
# - This section holds the highly customized function for this specific project
# - If the function could be reused, please migrate the function into dataprocessing package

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

# In[ ]:


class integration_sample_demo(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("frw_000_job_template_v5 processData ....")
        #print("Target DB info:{} ".format(self.sysConf.targetDB))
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
            import time

            client = bigquery.Client()
            print(self.my_dict)
            
            ## TODO: !! ADD IN INTEGRATION CODE PER TENANT REQUIREMENTS HERE !!
            ## Below is a templae query as a placeholder, not real code
            ## Please fill in with your integration process requirements
            
            
            
            #################################################################
           
            
            
            #################################################################            
       
            
            
  

            
            # make an entry in apc reference table after apc processing is done for the quarter
            query = f"""
                           insert into `{self.my_dict['gdpinopcmkaac']}`
						(

						SELECT
						  a.GPI,
						  a.NDC,
						  a.DRUG_NAME,
						  a.PCKG_SZ,
						  a.TMAC_PCKG_SZ,
						  a.UNDISCOUNTED_UNIT_PRICE,
						  a.DISCOUNTED_UNIT_PRICE,
						  b.macprc AS floor_cost,
						  a.WAC_CRNT_QTY,
						  a.EXP_RES,
						  a.SOURCE,
						  a.load_date,
						  a.DISCOUNTED_UNIT_PRICE_CHAIN
						FROM
						  `{self.my_dict['gdpintcmkaac']}` a
						LEFT JOIN
						`{self.my_dict['gdpintmac1026']}` b
						ON
						  a.gpi=b.gpi
						  AND a.ndc=b.ndc
						WHERE
						  a.load_date=CAST(current_date AS date)
						  AND b.load_date=CAST(current_date AS date)
						  AND b.ndc NOT LIKE '%***%'
						UNION ALL
						SELECT
						  a.GPI,
						  a.NDC,
						  a.DRUG_NAME,
						  a.PCKG_SZ,
						  a.TMAC_PCKG_SZ,
						  a.UNDISCOUNTED_UNIT_PRICE,
						  a.DISCOUNTED_UNIT_PRICE,
						  b.macprc AS floor_cost,
						  a.WAC_CRNT_QTY,
						  a.EXP_RES,
						  a.SOURCE,
						  a.load_date,
						  a.DISCOUNTED_UNIT_PRICE_CHAIN
						FROM
						`{self.my_dict['gdpintcmkaac']}` a
						LEFT JOIN
						`{self.my_dict['gdpintmac1026']}` b b
						ON
						  a.gpi=b.gpi
						WHERE
						  a.load_date=CAST(current_date AS date)
						  AND b.load_date=CAST(current_date AS date)
						  AND b.ndc LIKE '%***%'
						UNION ALL
						SELECT
						  a.GPI,
						  a.NDC,
						  a.DRUG_NAME,
						  a.PCKG_SZ,
						  a.TMAC_PCKG_SZ,
						  a.UNDISCOUNTED_UNIT_PRICE,
						  a.DISCOUNTED_UNIT_PRICE,
						  NULL AS floor_cost,
						  a.WAC_CRNT_QTY,
						  a.EXP_RES,
						  a.SOURCE,
						  a.load_date,
						  a.DISCOUNTED_UNIT_PRICE_CHAIN
						FROM
						`{self.my_dict['gdpintcmkaac']}` a
						WHERE
						  load_date=CAST(current_date AS date)
						  AND ndc NOT IN(
						  SELECT
							a.ndc
						  FROM
						`{self.my_dict['gdpintcmkaac']}` a
						LEFT JOIN
						`{self.my_dict['gdpintmac1026']}` b b
						ON
						  a.gpi=b.gpi
						  AND a.ndc=b.ndc
						WHERE
						  a.load_date=CAST(current_date AS date)
						  AND b.load_date=CAST(current_date AS date)
						  AND b.ndc NOT LIKE '%***%'
						  union all 
						  SELECT
							a.ndc
						  FROM
						`{self.my_dict['gdpintcmkaac']}` a
						LEFT JOIN
						`{self.my_dict['gdpintmac1026']}` b b
						ON
						  a.gpi=b.gpi
						WHERE
						  a.load_date=CAST(current_date AS date)
						  AND b.load_date=CAST(current_date AS date)
						  AND b.ndc LIKE '%***%'
						  )); 
                            
                            
                            insert into `{self.my_dict['gdpinopwac']}`
                        (

                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          b.macprc AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                          `{self.my_dict['gdpintwac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b
                        ON
                          a.gpi=b.gpi
                          AND a.ndc=b.ndc
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc NOT LIKE '%***%'
                        UNION ALL
                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          b.macprc AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                        `{self.my_dict['gdpintwac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc LIKE '%***%'
                        UNION ALL
                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          NULL AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                        `{self.my_dict['gdpintwac']}` a
                        WHERE
                          load_date=CAST(current_date AS date)
                          AND ndc NOT IN(
                          SELECT
                            a.ndc
                          FROM
                        `{self.my_dict['gdpintwac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                          AND a.ndc=b.ndc
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc NOT LIKE '%***%'
                          union all 
                          SELECT
                            a.ndc
                          FROM
                        `{self.my_dict['gdpintwac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc LIKE '%***%'
                          )); 

                        insert into `{self.my_dict['gdpinoppac']}`
                        (

                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          b.macprc AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                          `{self.my_dict['gdpintpac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b
                        ON
                          a.gpi=b.gpi
                          AND a.ndc=b.ndc
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc NOT LIKE '%***%'
                        UNION ALL
                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          b.macprc AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                        `{self.my_dict['gdpintpac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc LIKE '%***%'
                        UNION ALL
                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          NULL AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                        `{self.my_dict['gdpintpac']}` a
                        WHERE
                          load_date=CAST(current_date AS date)
                          AND ndc NOT IN(
                          SELECT
                            a.ndc
                          FROM
                        `{self.my_dict['gdpintpac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                          AND a.ndc=b.ndc
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc NOT LIKE '%***%'
                          union all 
                          SELECT
                            a.ndc
                          FROM
                        `{self.my_dict['gdpintpac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc LIKE '%***%'
                          ));

                        insert into `{self.my_dict['gdpinopnadac']}`
                        (

                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          b.macprc AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                          `{self.my_dict['gdpintnadac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b
                        ON
                          a.gpi=b.gpi
                          AND a.ndc=b.ndc
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc NOT LIKE '%***%'
                        UNION ALL
                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          b.macprc AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                        `{self.my_dict['gdpintnadac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc LIKE '%***%'
                        UNION ALL
                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          NULL AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                        `{self.my_dict['gdpintnadac']}` a
                        WHERE
                          load_date=CAST(current_date AS date)
                          AND ndc NOT IN(
                          SELECT
                            a.ndc
                          FROM
                        `{self.my_dict['gdpintnadac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                          AND a.ndc=b.ndc
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc NOT LIKE '%***%'
                          union all 
                          SELECT
                            a.ndc
                          FROM
                        `{self.my_dict['gdpintnadac']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc LIKE '%***%'
                          ));

                        insert into `{self.my_dict['gdpinopcardinal']}`
                        (

                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          b.macprc AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                          `{self.my_dict['gdpintcardinal']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b
                        ON
                          a.gpi=b.gpi
                          AND a.ndc=b.ndc
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc NOT LIKE '%***%'
                        UNION ALL
                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          b.macprc AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                        `{self.my_dict['gdpintcardinal']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc LIKE '%***%'
                        UNION ALL
                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          NULL AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                        `{self.my_dict['gdpintcardinal']}` a
                        WHERE
                          load_date=CAST(current_date AS date)
                          AND ndc NOT IN(
                          SELECT
                            a.ndc
                          FROM
                        `{self.my_dict['gdpintcardinal']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                          AND a.ndc=b.ndc
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc NOT LIKE '%***%'
                          union all 
                          SELECT
                            a.ndc
                          FROM
                        `{self.my_dict['gdpintcardinal']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc LIKE '%***%'
                          ));                          
                        
                        
                        insert into `{self.my_dict['gdpinopelevate']}`
                        (

                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          b.macprc AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                          `{self.my_dict['gdpintelevate']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b
                        ON
                          a.gpi=b.gpi
                          AND a.ndc=b.ndc
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc NOT LIKE '%***%'
                        UNION ALL
                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          b.macprc AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                        `{self.my_dict['gdpintelevate']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc LIKE '%***%'
                        UNION ALL
                        SELECT
                          a.GPI,
                          a.NDC,
                          a.DRUG_NAME,
                          a.PCKG_SZ,
                          a.TMAC_PCKG_SZ,
                          a.UNDISCOUNTED_UNIT_PRICE,
                          a.DISCOUNTED_UNIT_PRICE,
                          NULL AS floor_cost,
                          a.WAC_CRNT_QTY,
                          a.EXP_RES,
                          a.SOURCE,
                          a.load_date,
                          a.DISCOUNTED_UNIT_PRICE_CHAIN
                        FROM
                        `{self.my_dict['gdpintelevate']}` a
                        WHERE
                          load_date=CAST(current_date AS date)
                          AND ndc NOT IN(
                          SELECT
                            a.ndc
                          FROM
                        `{self.my_dict['gdpintelevate']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                          AND a.ndc=b.ndc
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc NOT LIKE '%***%'
                          union all 
                          SELECT
                            a.ndc
                          FROM
                        `{self.my_dict['gdpintelevate']}` a
                        LEFT JOIN
                        `{self.my_dict['gdpintmac1026']}` b b
                        ON
                          a.gpi=b.gpi
                        WHERE
                          a.load_date=CAST(current_date AS date)
                          AND b.load_date=CAST(current_date AS date)
                          AND b.ndc LIKE '%***%'
                          ));
                          
                          
                    """
            print(query)
            query_job = client.query(query)
            
            job_id = query_job.job_id
            print(job_id)
            query_result = query_job.result()      

            print(f" test reference table `{self.my_dict['gdpintouthistincremntl']}` insert record completed successfully")                 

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
# print('gs://fdm-data-pss-dev/gms_de/'.split(':')[1].split('/')[2]+"/")
# s1='husodjfydaoaDjabaoas,'
# print(s1[:-1])
#import os
#print(os.env(python --version))
# import os
# print(os.system("python --version"))
# os.system("pip install gcsfs")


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


def processing(sysConfName='fdl_gdp_ae_env', projConfName='template.projConf_sampleDemo',tenantName='fdl-gdp-ae',env='dev'):
    myProcessor=integration_sample_demo(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env)
    myProcessor.processing()


# ### Step 9 - Test run on local within Jupyter notebook - To make sure the function works

# ### Run on local (Need to disable if doing spark-submit)
# - projConfName => should not have template prefix => projConfName='projConf_gdp_integration'
# - Need to be disabled when running as spark-submit

# In[ ]:


# import sys
# print(len(sys.argv))
# for i in range(len(sys.argv)):
#     print(sys.argv[i])
# del sys.argv[2]
# sys.argv.append('gdp_integration.gdp_int_output_text_fl_hist')
# print(sys.argv[0])
# print(sys.argv[1])
# print(sys.argv[2])
# processing(sysConfName='fdl-gdp-ae_env',projConfName='projConf_gdp_integration',tenantName='fdl-gdp-ae',env='dev')


# ### Step 10 - Disable Step 9 and enable Step 10 to run spark-submit 

# ## Run as Spark-submit - Troubleshooting (Need to be disabled when run on jupter notebook or run with Driver)
# - Also need to disable when running through driver => otherwise it will run twice

# In[ ]:


# To run as cluster = even run this file through spark-submit directly

# processing(sysConfName='fdl-gdp-ae_env',projConfName='projConf_gdp_integration',tenantName='fdl-gdp-ae',env='dev')
