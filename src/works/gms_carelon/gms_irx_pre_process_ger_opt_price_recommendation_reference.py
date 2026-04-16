#!/usr/bin/env python
# coding: utf-8

# In[ ]:


### =============================================
###
### Script Name: pre_process_price_recommendation_reference
###
### Description: This job populates the GER_OPT_PRICE_RECOMMENDATION_REFERENCE table with latest pricing 
### data from the EDP tables
###
### Version: 1.0
###
### Date: 16-Aug-2024
###
### Author: Ajay N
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
    os.chdir("/home/ajay_nawale/workStation/PyFrameWork/development/de-gms-pricing/src/works/gms_carelon")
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
    
if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
   # print("**** Use zip conf.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")

else:
    sys.path.insert(0, '../../conf/sndbx')
#     print("**** Use local dependency - ../../conf/sndbx ****")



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

class populate_ger_opt_price_recommendation_reference_current(FDPAnalyzer):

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
BEGIN

DECLARE INFOWORKS_LOAD_LOG STRING;
DECLARE PROCESS_ID STRING;
DECLARE LOAD_LOG STRING;

DECLARE PRICE_RECOMMENDATION_REFERENCE_CURR STRING;
DECLARE GMS_IRX_STG_GER_OPT_MAC_1026 STRING;
DECLARE GMS_IRX_CNFV_GER_OPT_VCML_To_Pharmacy_Grp_Map STRING;
DECLARE GMS_IRX_CNFV_GER_OPT_VCML_Reference STRING;
DECLARE GMS_IRX_CNFV_DRG_DENORM STRING;

DECLARE Infoworks_Load_Check INT64 DEFAULT 1;
DECLARE Active_Floors_Count INT64;
DECLARE prcs_id STRING;
DECLARE failed_reason STRING;
DECLARE switch STRING DEFAULT '0';

BEGIN

#Source Tables
SET GMS_IRX_STG_GER_OPT_MAC_1026="{self.my_dict["STG MAC 1026 RO"]}";
SET GMS_IRX_CNFV_GER_OPT_VCML_To_Pharmacy_Grp_Map="{self.my_dict["SRC CNFV GER OPT PHMCY GRP MPG RO"]}";
SET GMS_IRX_CNFV_GER_OPT_VCML_Reference="{self.my_dict["SRC CNFV GER OPT VCML REF RO"]}";
SET GMS_IRX_CNFV_DRG_DENORM = "{self.my_dict["SRC CNFV DRUG DENORM RO"]}";


#Target Tables
SET PRICE_RECOMMENDATION_REFERENCE_CURR="{self.my_dict["STG PRC RECMNDATN REF CURR WR"]}";


#Intermediary Tables
SET INFOWORKS_LOAD_LOG="{self.my_dict["ENR INFOWORKS LOAD LOG RO"]}";
SET PROCESS_ID="{self.my_dict["STG PROCESS ID RO"]}";
SET LOAD_LOG="{self.my_dict["ENR LOAD LOG RO"]}";


EXECUTE IMMEDIATE("insert into " || PROCESS_ID || " select ( CAST(unix_seconds(current_timestamp()) AS STRING))");
EXECUTE IMMEDIATE("select concat(cast(process_id as string))  as size from " || PROCESS_ID  || " order by process_id desc limit 1 ") INTO prcs_id;

## insert_load_log
EXECUTE IMMEDIATE("insert into "  || LOAD_LOG  ||  "  values(cast(" || prcs_id || " as string),'IRX', 'PRE PROCESSING',current_timestamp(),NULL,'STARTED','','',current_timestamp())") ;

## Infoworks_Load_Check
EXECUTE IMMEDIATE ("SELECT count(*) as size FROM  "  || INFOWORKS_LOAD_LOG  ||  "   where status ='SUCCESS' and process_nm='LP' and workflowName='LP_INGEST_SOURCE_TABLES'  and extract(date from load_timestamp) =current_Date()") into Infoworks_Load_Check;


IF Infoworks_Load_Check = 1
THEN
EXECUTE IMMEDIATE( "UPDATE "  || LOAD_LOG  ||  "  set process_end_time=current_timestamp(),failed_reason='Process ABORTED as Infoworks Ingestion Workflow Not Completed',logfile_path='/home/C592988/',status='ABORTED' where process_id ='" || prcs_id || "' and process_nm ='IRX' and sub_process='PRE PROCESSING' ");
EXECUTE IMMEDIATE("SELECT '1' ") INTO switch;
SELECT 1/0;
END IF;


/** PROCESSING STARTED - 1 **/
#Truncate table STG_PRICE_RECOMMENDATION_REFERENCE_CURR
EXECUTE IMMEDIATE "DELETE "|| PRICE_RECOMMENDATION_REFERENCE_CURR || " WHERE 1=1;" ;

# Insert into STG_PRICE_RECOMMENDATION_REFERENCE_CURR
EXECUTE IMMEDIATE(
"INSERT INTO " 
|| PRICE_RECOMMENDATION_REFERENCE_CURR || 
" SELECT pgm.VCML_ID,floors.MAC_GPI_CD,floors.MAC_GPPC_CD,floors.MAC_NDC_LBLR_ID||floors.MAC_NDC_PROD_CD||floors.MAC_NDC_PKG_CD as DRUG_ID,cast('100000000.00000' AS DECIMAL) AS CAP_PRICE,cast(floors.MAC_COST_AMT AS DECIMAL) AS FLOOR_PRICE,CASE WHEN pgm.rec_effective_date > floors.mac_eff_dt THEN pgm.rec_effective_date ELSE floors.mac_eff_dt-1 END AS REC_EFFECTIVE_DATE,CASE  WHEN floors.mac_exprn_dt = '2039-12-31' THEN floors.mac_exprn_dt ELSE floors.mac_exprn_dt-1 END AS REC_EXPIRATION_DATE,floors.curr_ind AS REC_CURR_IND,'INFORMATICA ETL' AS REC_ADD_USER,Current_Timestamp AS REC_ADD_TS,'INFORMATICA ETL' AS REC_CHG_USER,Current_Timestamp AS REC_CHG_TS ,mx.ID + Row_Number() Over (ORDER BY pgm.VCML_ID, MAC_GPI_CD, MAC_GPPC_CD, DRUG_ID) AS Unique_Row_ID,"
|| prcs_id ||
" FROM (SELECT * FROM "
|| GMS_IRX_STG_GER_OPT_MAC_1026 ||
" WHERE  TRIM(CURR_IND) = 'Y' and MAC_STUS_CD='A' ) floors JOIN (SELECT * FROM  "
|| GMS_IRX_CNFV_GER_OPT_VCML_To_Pharmacy_Grp_Map ||
" WHERE rec_expiration_date = '2039-12-31' AND rec_curr_ind = 'Y') pgm ON 1=1 INNER JOIN "
|| GMS_IRX_CNFV_GER_OPT_VCML_Reference ||
" vcml_ref ON pgm.vcml_id=vcml_ref.vcml_id AND vcml_ref.rec_curr_ind = 'Y' AND vcml_ref.rec_expiration_date='2039-12-31' LEFT JOIN "
|| GMS_IRX_CNFV_DRG_DENORM  ||
" ddenorm ON Trim(floors.MAC_NDC_LBLR_ID)||Trim(floors.MAC_NDC_PROD_CD)||Trim(floors.MAC_NDC_PKG_CD) = Trim(ddenorm.DRUG_ID) JOIN  (SELECT Max(Unique_Row_ID) AS ID FROM "
|| PRICE_RECOMMENDATION_REFERENCE_CURR ||
" ) mx ON 1=1 WHERE CASE WHEN Trim(floors.MAC_GPPC_CD) = '********' THEN 'Y' WHEN Trim(floors.MAC_GPPC_CD) = Trim(ddenorm.GNRC_DRUG_PKG_CD) THEN 'Y' ELSE 'N' END = 'Y';");



# Load into Active_Floor_Count
EXECUTE IMMEDIATE("select count(*) as size  from  "  || PRICE_RECOMMENDATION_REFERENCE_CURR) INTO Active_Floors_Count;

IF Active_Floors_Count = 0
THEN
EXECUTE IMMEDIATE( "UPDATE "  || LOAD_LOG  ||  "  set process_end_time=current_timestamp() ,failed_reason='IRX FLOORS PRE PROCESS COMPLETED WITH ERRORS',logfile_path='/home/C592988/',status='ABORTED' where process_id ='" || prcs_id || "' and process_nm ='IRX' and sub_process='PRE PROCESSING' ");
EXECUTE IMMEDIATE("SELECT '2' ") INTO switch;
SELECT 1/0;
END IF;

## update_load_log_success
EXECUTE IMMEDIATE("UPDATE "  || LOAD_LOG  ||  "  set process_end_time=current_timestamp() ,failed_reason='',logfile_path='/home/C592988/',status='SUCCESS' where process_id ='" || prcs_id || "' and process_nm ='IRX' and sub_process='PRE PROCESSING' ");

#Exception Handling
EXCEPTION WHEN ERROR THEN  
IF switch = '0' THEN
EXECUTE IMMEDIATE("SELECT '''"  ||  @@error.message || @@error.statement_text  ||  "'''") INTO failed_reason;
## update_load_log_failed
EXECUTE IMMEDIATE("update  "  || LOAD_LOG  ||  "  set process_end_time=current_timestamp() ,failed_reason='''"  || failed_reason  ||  "''' ,logfile_path='/home/C592988/',status='FAILED' where process_id ='" || prcs_id || "'  and process_nm ='IRX' and sub_process='PRE PROCESSING' ");
RAISE USING message = failed_reason;
ELSE
IF switch = '1' THEN
RAISE USING message = "ABORTED - LP Process ABORTED as Infoworks Ingestion Workflow Not Completed";
END IF;
IF switch = '2' THEN
RAISE USING message = "ABORTED - IRX FLOORS PRE PROCESS COMPLETED - WITH ERRORS";
END IF;
END IF;
END;
END;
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


def processing(sysConfName='fdp_env', projConfName='template.projConf_sampleDemo', tenantName='fdm', env='dev'):
    myProcessor=populate_ger_opt_price_recommendation_reference_current(sysConfName=sysConfName, projConfName=projConfName, tenantName=tenantName, env=env)
    myProcessor.processing()