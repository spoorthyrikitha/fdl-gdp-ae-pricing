# ---
# jupyter:
#   jupytext:
#     text_representation:
#       extension: .py
#       format_name: light
#       format_version: '1.5'
#       jupytext_version: 1.16.2
#   kernelspec:
#     display_name: PySpark
#     language: python
#     name: pyspark
# ---

# +
### ==================================================
###
### Script Name: gms_mac_appeal_price_incr
###
### Description: This job populates the gms_mac_appeal_pricing table with price increases
###
###
### Version: 1.0
###
### Date: 09-Jul-2024
###
### Author: Hari Nagisetty
###
### ==============================================

# +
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
# -

# ## Step 1 - System package
# - These packages will be provided by the environment
# - These packages cannot be overwriten by customized packaging or dependency
# - The system will give error when we include these packages in libs.zip or dataprocessing.zip

# +
import os
import sys
from pyspark import SparkContext

sc = SparkContext.getOrCreate()

# import pandas as pd
# import numpy as np

# print(os.environ['HADOOP_HOME'])
# print(os.environ['SPARK_HOME'])
# print(os.environ['PYSPARK_SUBMIT_ARGS'])
# os.environ['PYTHONPATH']='/home/c109510/workStation/PyFrameWork/customModules:/usr/hdp/current/spark2-client/python/lib/py4j-0.10.4-src.zip:/usr/hdp/current/spark2-client/python/:'


import pyspark
import pandas as pd

pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth', 5000)
pd.options.display.float_format = '{:.2f}'.format

# -

# ## Step 2 - Activate Data Processing package
# - These packages are CVS developed reuseable coding modules
# - When developing with jupyter notebook, we need to make sure the package was included in ../dataprocessing
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit

# +
if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
    # print("**** Use zip dataprocessing.zip ****")
    # print(os.environ['PYTHONPATH'])
    # print("**** Use zip dependency ****")
else:
    os.chdir("/home/hari_nagisetty/workStation/PyFrameWork/development/src/works/mac_appeal")
    sys.path.insert(0, '../../dataprocessing')
    os.environ[
        'PYSPARK_SUBMIT_ARGS'] = "--master   yarn   --deploy-mode   client   --conf   spark.driver.memory=8g   --conf   spark.executor.extraClassPath=./   --conf   spark.port.maxRetries=100   --conf   spark.shuffle.service.enabled=true   --conf   spark.dynamicAllocation.minExecutors=10   --conf   spark.dynamicAllocation.initialExecutors=10   --conf   spark.dynamicAllocation.maxExecutors=100   --conf   spark.dynamicAllocation.executorIdleTimeout=400s   --conf   spark.dynamicAllocation.enabled=true   --name   PySpark-ETL-Template-Test   --executor-memory   8g   --executor-cores   8   --files   /home/c109510/workStation/Spark_Home/conf/hive-site.xml   --jars /home/user_uat/workStation/PyFrameWork/development/src/jars/snowflake-jdbc-3.13.2.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-snowflake_2.11-2.8.5-spark_2.3.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/terajdbc4.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-bigquery-latest.jar   pyspark-shell "

from analyticProcUtil import AnalyticProcessor, FDPAnalyzer
from fdpPySparkUtil import fdpPySparkConfig, fdpPySparkOps
from pandasUtil import pandasOps
from pysparkUtil import pysparkOps
from xlsxUtil import xlsxOps
from teradataUtil import teradataOps
from helperUtil import helperOps
from rdbmsUtil import rdbmsOps

conf = fdpPySparkConfig()
ops = fdpPySparkOps()
ops.startOps(conf)
pdOps = pandasOps()
pyOps = pysparkOps()
xOps = xlsxOps()
teraOps = teradataOps()
hpOps = helperOps()
dbOps = rdbmsOps()

hiveContext = ops.getHiveContext()
sc = ops.getSparkContext()
# spark.conf.set("spark.sql.crossJoin.enabled", "true")
# pd.reset_option('^display.', silent=True)
# -

# ## Step 3 - activate Conda environment package
# - These packages are third party packages we installed with pip install or conda install
# - To import third party packages, please make sure you include them into the libs directory with:
#     - pip install -r requirements_pip.txt -t /home/user_id/workStation/PyFrameWork/development/src/libs
# - When developing with jupyter notebook, we need to make sure the package was included in ../libs
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit

# +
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

# -

# ## Step 4 - Activate global Configuration file
# - Development/Makefile will pick up the correct global configration file into conf.zip to deploy
# - Build & deploy => will use conf/sndbx => development environment
# - Release => will use the conf/prod => production environment

# +
if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
# print("**** Use zip conf.zip ****")
# print(os.environ['PYTHONPATH'])
# print("**** Use zip dependency ****")

else:
    sys.path.insert(0, '../../conf/sndbx')


#     print("**** Use local dependency - ../../conf/sndbx ****")
# -

# ## Step 5 - Local Function
# - This section holds the highly customized function for this specific project
# - If the function could be reused, please migrate the function into dataprocessing package

def DataFrameToHiveTBWithPartition(myWriteDB, myWriteTB, needToDrop, partition, tempViewDB, tempDumpDB):
    if (needToDrop == "Yes"):
        HiveDDL = pyOps.DataFrameToHiveDDL(myWriteDB, partition, tempViewDB, tempDumpDB, myWriteTB)
        # Do not need to recreate the table
        print(HiveDDL)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").partitionBy(partition).format("HIVE").saveAsTable(myWriteTB)


def DataFrameToHiveTB(myWriteDB, myWriteTB, needToDrop, tempViewDB, tempDumpDB):
    if (needToDrop == "Yes"):
        HiveDDL = pyOps.DataFrameToHiveDDL(myWriteDB, "NoPartition", tempViewDB, tempDumpDB, myWriteTB)
        # Do not need to recreate the table
        print(HiveDDL)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").format("HIVE").saveAsTable(myWriteTB)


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

class populate_ger_opt_base_mac_lists(FDPAnalyzer):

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
            #       from google.cloud import bigquery
            #       if self.my_dict:
            # return_from_main=self.integration_process()
            print(self.my_dict)
            # print(self.my_dict["SFS SRC RD"])
            # print(self.my_dict["SFS CNF WR"])

            client = bigquery.Client()

            ## TODO: !! ADD IN INTEGRATION CODE PER TENANT REQUIREMENTS HERE !!
            ## Below is a templae query as a placeholder, not real code
            ## Please fill in with your integration process requirements

            query = f"""
            
            truncate table {self.my_dict["ENR GMS MAC APPEAL PRICE INCR WR"]} ;
Insert into {self.my_dict["ENR GMS MAC APPEAL PRICE INCR WR"]}
WITH mac_appeals  AS(
SELECT DISTINCT mac_appeal_id,mac_list_id,gpi,DATE_INQUIRY,INGRCost_Per_Unit,New_Mac_Price FROM 
(SELECT A.mac_appeal_id,
    A.Fill_Date AS DATE_INQUIRY,
    CASE WHEN B.CARRIER IN ('46AA','46AF','56AA','56AB','56AF','56AG','56AK','56AM','56AV','66AG','66AM','76AA','76AB','76AC','76AD','76AE','76AP','86AA') THEN 'BCBSTN' ELSE 'OTHER' END AS CARRIER_NM,
    B.carrier,
    B.pharmacy_name,
    B.GPI,
    B.Mac_List_Id,
    B.ingrcost_per_unit,
    B.New_Mac_Price,
    B.Dispensed_Qty,
    B.AWP_Unit_Cost,
    B.Cost_Approved,
    A.Chain_Code,
    B.Claim_Number,
    B.Pharmacy_Cost_Type,
    B.Response_Applied,
    A.Appeal_status,
    B.Chain_Affil,
    B.Chain_Affil_Name,
	Row_Number() Over (PARTITION BY gpi,mac_list_id,INGRCost_Per_Unit,New_Mac_Price ORDER BY fill_date DESC) AS r
    
FROM {self.my_dict["CNFV GMS SB FIN MACAPPEAL RO"]} AS A
    LEFT JOIN {self.my_dict["CNFV GMS SB FIN MACAPPEAL DTL RO"]} AS B     ON A.mac_appeal_id = B.mac_appeal_id
WHERE A.FILL_DATE >= '2024-01-01' 
AND Upper(B.RESPONSE_APPLIED) LIKE '%INCREASE%'
AND B.Mac_List_Id LIKE '%MAC%'
AND B.New_Mac_Price <> 0) a
WHERE r=1 )
,  MAC_APPEAL_DISP_DATA AS (
    SELECT CLNT.LVL1_ACCT_ID AS CARRIER_ID,
		CLNT.LVL2_ACCT_ID as Account_ID,
	CLNT.LVL3_ACCT_ID as group_id,
    CLNT.LVL0_ACCT_NM AS CARRIER_NM,
    CLNT.LVL3_ACCT_NM as Group_nm,
    P2.DOF AS DOF,
    P2.CLAIMNBR AS CLAIMNBR,
    A.GPI AS GPI, 
    A.Mac_List_Id ,
    A.INGRCost_Per_Unit AS PRE_IC_PER_UNIT, 
    A.New_Mac_Price AS NEW_MAC_PRC,
	drg.drug_brnd_nm,
  drg.drug_id as ndc11,
    phmcy.phmcy_nm,
    phmcy.ncpdp_prvdr_id AS ncpdp,
    CASE
        WHEN clm.PHMCY_CHRG_BASIS_QLFR_CD LIKE 'MAC%' AND clm.ORIG_PHMCY_PRC_SRC_CD='M' THEN 'MAC'
        ELSE 'NONMAC'
    END
      AS MAC_APPEAL,
      case when clm.CLNT_CHRG_BASIS_QLFR_CD like 'MAC%' then 'MAC' else clm.CLNT_CHRG_BASIS_QLFR_CD end as clm_adj_ind,
    Sum(P2.DECQTY) AS FY_DISP_QTY
    FROM mac_appeals AS A
        LEFT JOIN ( select claimnbr,dof,decqty,gpi,appcosttype,claim_gid,medd_clm_ind,carrier from  {self.my_dict["CNFV PGM PASS2 2024 RO"]}
	union all select claimnbr,dof,decqty,gpi,appcosttype,claim_gid,medd_clm_ind,carrier from {self.my_dict["CNFV PGM PASS2 2025 RO"]}
	)
	AS P2 
            ON A.GPI = P2.GPI AND A.MAC_LIST_ID = P2.APPCOSTTYPE AND P2.DOF BETWEEN A.DATE_INQUIRY AND A.DATE_INQUIRY + 90
        LEFT JOIN {self.my_dict["CNFV PHMCY CLM RO"]} AS CLM ON P2.CLAIM_GID = CLM.CLM_EVNT_GID AND P2.CLAIMNBR = CLM.CLM_NBR
        LEFT JOIN {self.my_dict["CNFV CLNT ACCT DENORM RO"]} AS CLNT ON CLM.LVL3_ACCT_GID = CLNT.LVL3_ACCT_GID
		    INNER JOIN
      {self.my_dict["CNFV PHMCY DENORM RO"]} phmcy
    ON
      clm.phmcy_pty_gid =phmcy.phmcy_pty_gid
    INNER JOIN
       {self.my_dict["CNFV DRG DENORM RO"]} drg
    ON
      clm.drug_prod_gid =drg.drug_prod_gid
       
    WHERE P2.MEDD_CLM_IND = 'N' /* REMOVING MEDD AS IT ACCOUNTS FOR <1% CLAIM VOLUME */
	AND clm.fill_Dt>='2024-01-01' and clm.adjd_brnd_gnrc_cd='GNRC'
    GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17 )
	
, MAC_APPEAL_COST_CALC AS (
    SELECT CARRIER_ID,account_id,group_id,
    CARRIER_NM,
    group_nm,
   ndc11,
    DOF,
    CLAIMNBR,
    GPI, 
   drug_brnd_nm,
   phmcy_nm,
    ncpdp,
    MAC_LIST_ID,
    PRE_IC_PER_UNIT, 
    NEW_MAC_PRC,clm_adj_ind,mac_appeal,
    Sum(FY_DISP_QTY) AS DISP_QTY,
    (Sum(FY_DISP_QTY)*(NEW_MAC_PRC-PRE_IC_PER_UNIT)) AS TOTAL_MAC_APPEAL_COST
    
    FROM MAC_APPEAL_DISP_DATA
    GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17 )
   
     SELECT 
	 CARRIER_ID,
    CARRIER_NM as CARRIER_NAME,
    group_nm as group_name,
    DOF as DATE_OF_FILL,
    CLAIMNBR  as CLAIM_NUMBER,
    GPI, 
    MAC_LIST_ID,
	   drug_brnd_nm as DRUG_NAME,
   phmcy_nm as PHARMACY_NAME,
    ncpdp,
    ndc11 as DRUG_ID,
    PRE_IC_PER_UNIT as PRE_APPEAL_PRICE, 
    NEW_MAC_PRC as POST_APPEAL_PRICE,
DISP_QTY as DISPENSE_QTY,clm_adj_ind,mac_appeal,
 TOTAL_MAC_APPEAL_COST,'GNRC' as GNRC_BRND_IND,account_id,group_id FROM 
(SELECT a.*, Row_Number() Over (PARTITION BY DOF,
    CLAIMNBR,
    GPI, 
    MAC_LIST_ID ORDER BY TOTAL_MAC_APPEAL_COST DESC ) AS r FROM MAC_APPEAL_COST_CALC a WHERE NEW_MAC_PRC<1000) a
	where r=1;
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


# +
# file_path_dtl='gs://fdm-data-pss-dev/gms_de/'.split(':')[1].split('/')[2]+"/"
# print(file_path_dtl)
# inpath='fdm-data-pss-dev/gms_de'
# outpath='fdm-data-pss-dev/gms_de_out'

# from google.cloud import storage

# storage_client = storage.Client()

# b1=inpath.split('/')[0]
# prefix='gms_de/test/'
# delimitor='/'
# destpath='gms_de_out/'

# source_bucket = storage_client.bucket(b1)
# blobs = storage_client.list_blobs(b1,prefix=prefix,delimiter=delimitor)
# blob_name='gms_de/test/2022_ABB SFS.xlsm'
# source_blob = source_bucket.blob(blob_name)

# destpath='gms_de_out/'+blob.name[::-1].split('/')[0][::-1]
# blob_copy = source_bucket.copy_blob(source_blob, source_bucket, destpath)
# source_blob.delete()
# from datetime import datetime
# import re
# print(re.sub('[- :.]','',str(datetime.now())))
#print('gs://fdm-data-pss-dev/gms_de/'.split(':')[1].split('/')[2] + "/")
#s1 = 'husodjfydaoaDjabaoas,'
#print(s1[:-1])
# import os
# print(os.env(python --version))
#import os

#print(os.system("python --version"))
#os.system("pip install gcsfs")


# -

# ### Step 8 - Edit the Function name to match Step 7

# ### Runnable Function
# - Action 1: Enable the following processing() function => when using build
#     - Disable processing calling => when using driver => otherwise it will run twice
# - Action 2: change class name
# - Action 3: be aware the projConfName will be different:
#         - when running on jupyter notebook: do not need package name = projConf_tempalte_deleteme
#         - when running with Driver: use package name = template.projConf_tempalte_deleteme
#         - When running through spark-submit = template.projConf_tempalte_deleteme

def processing(sysConfName='fdl_gdp_ae_env', projConfName='template.projConf_sampleDemo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'):
    myProcessor=populate_ger_opt_base_mac_lists(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
    myProcessor.processing()


# ### Step 9 - Test run on local within Jupyter notebook - To make sure the function works

# ### Run on local (Need to disable if doing spark-submit)
# - projConfName => should not have template prefix => projConfName='projConf_template_deleteme'
# - Need to be disabled when running as spark-submit


# ### Step 10 - Disable Step 9 and enable Step 10 to run spark-submit on integration_process_name.py

# ## Run as Spark-submit - Troubleshooting (Need to be disabled when run on jupter notebook or run with Driver)
# - Also need to disable when running through driver => otherwise it will run twice

# +
# To run as cluster = even run this file through spark-submit directly

# processing(sysConfName='fdp_env',projConfName='projConf_integration_process_name',tenantName='fdm',env='dev')
