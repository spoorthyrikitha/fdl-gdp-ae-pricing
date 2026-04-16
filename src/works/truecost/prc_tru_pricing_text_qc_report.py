#!/usr/bin/env python
# coding: utf-8

# In[ ]:



### =============================================
###
### Script Name: prc_tru_pricing_text_qc_report
###
### Description: This python file has the python file fot truecost TEXT QC Report
###
### Version: 1.1
###
### Date: June 08,2025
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


class trucost_qc(FDPAnalyzer):
   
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
            query = f"""

            --TEXT QC
            --inserting into VCML QC HIST table
            insert into `{self.my_dict["GMS ENR TRU TEXT QC HIST WR"]}`
            SELECT  a11.created_text_file_name AS text_file_name,
                a11.mismatch_description AS mismatch_description,
                a11.customer_id,
                a11.customer_name ,
                a11.base_mac_list_id,
                a11.vcml_mac_list_id,
                a11.chnl_ind,
                a11.GPI,
                a11.GPPC,
                a11.NDC_LABEL,
                a11.NDC_PROD,
                a11.NDC_PKG,
                a11.DRUG_ID,
                a12.DRUG_BRND_NM,
                a12.DRUG_LBL_NM,
                a11.base_src_chg_pgm_nm,
                a11.base_src_chg_user_nm,
                a11.base_curr_ind,
                a11.base_ucl_stus_cd,
                a11.vcml_src_chg_pgm_nm,
                a11.vcml_src_chg_user_nm,
                a11.vcml_curr_ind,
                a11.vcml_mac_stus_cd,
                a11.text_rec_eff_dt AS VCML_Ref_Eff_Date,
                a11.text_rec_exprn_dt AS VCML_Ref_Expn_Date,
                a11.text_eff_dt AS TEXT_FILE_EFF_DT,
                a11.text_exprn_dt AS TEXT_FILE_EXPRN_DT,
                a11.vcml_eff_dt AS VCML_Effective_Date,
                a11.vcml_exprn_dt AS VCML_Expiration_Date,
                a11.base_eff_dt AS Base_Eff_Date,
                a11.base_exprn_dt AS Base_Expn_Date,
                a13.GPI_DESC,
                a11.calc_vcml_brnd_desc,
            a11.calc_vcml_gnrc_desc,
            Max(a11.vucl_brnd_calc_price) AS vucl_brnd_calc_price,
            Max(a11.vucl_brnd_calc_price) AS vucl_brnd_calc_price,
                Max(a11.base_brnd_mac_price) AS base_brnd_mac_price,
            Max(a11.base_gnrc_mac_price) AS base_gnrc_mac_price,
                Max(a11.calc_vcml_brnd_mac_price) AS BRND_CALCULATED_VCML_PRICE,
            Max(a11.calc_vcml_gnrc_mac_price) AS BRND_CALCULATED_VCML_PRICE,
                Max(a11.cap_price) AS CAP_PRICE,
                Max(a11.floor_price) AS FLOOR_PRICE,
                max(a11.brnd_price_ovrd_amt) as BRND_OVERRIDE_PRICE,
            max(a11.gnrc_price_ovrd_amt) as GNRC_OVERRIDE_PRICE,
                Max(a11.scale_factor) AS SCALE_FACTOR,
            current_datetime() as insert_datetime,
            B.PROCESS_ID as process_id
            FROM `{self.my_dict["GMS ENRV TRU TEXT QC ENTRY LOGIC RO"]}` a11
            INNER JOIN 
				(
				select distinct PROCESS_ID , LOAD_DT
				from
				`{self.my_dict["GMS ENR TRU QC LOAD LOG WR"]}`  
				qualify max(cast (PROCESS_START_TIME as datetime )) over(partition by PROCESS_NM) = cast (PROCESS_START_TIME as datetime )
				and upper(trim(STATUS))='IN-PROGRESS'
				 ) B ON 1=1
                LEFT JOIN `{self.my_dict["GMS ENRV TRU DRUG DENORM RO"]}` a12
                ON    (a11.DRUG_ID = a12.Drug_ID)
                LEFT JOIN `{self.my_dict["GMS ENRV TRU GPI DESC RO"]}` a13
                ON    (a11.GPI = a13.GPI_CD)
            GROUP BY all;
            --inserting into TEXT QC table
            insert into `{self.my_dict["GMS ENR TRU TEXT QC WR"]}`
            SELECT 
                text_file_name,
                mismatch_description AS mismatch_description,
                customer_id,
                customer_name ,
                base_mac_list_id,
                vcml_mac_list_id,
                chnl_ind,
                GPI,
                GPPC,
                NDC_LABEL,
                NDC_PROD,
                NDC_PKG,
                DRUG_ID,
                DRUG_BRND_NM,
                DRUG_LBL_NM,
                base_src_chg_pgm_nm,
                base_src_chg_user_nm,
                base_curr_ind,
                base_ucl_stus_cd,
                vcml_src_chg_pgm_nm,
                vcml_src_chg_user_nm,
                vcml_curr_ind,
                vcml_mac_stus_cd,
                VCML_Ref_Eff_Date,
                VCML_Ref_Expn_Date,
                TEXT_FILE_EFF_DT,
                TEXT_FILE_EXPRN_DT,
                VCML_Effective_Date,
                  VCML_Expiration_Date,
                Base_Eff_Date,
             Base_Expn_Date,
                GPI_DESC,
                calc_vcml_brnd_desc,
                calc_vcml_gnrc_desc,
                vucl_brnd_calc_price,
                vucl_brnd_calc_price,
                base_brnd_mac_price,
                base_gnrc_mac_price,
                BRND_CALCULATED_VCML_PRICE,
                BRND_CALCULATED_VCML_PRICE,
                CAP_PRICE,
                FLOOR_PRICE,
                BRND_OVERRIDE_PRICE,
                GNRC_OVERRIDE_PRICE,
                SCALE_FACTOR,
                insert_datetime,
                process_id
            FROM `{self.my_dict["GMS ENR TRU TEXT QC HIST RO"]}`
            WHERE DATE(INSERT_DATETIME) = CURRENT_DATE();    
            
           --deleting records older than 15 days
            DELETE FROM `{self.my_dict["GMS ENR TRU TEXT QC WR"]}`
            WHERE date(insert_datetime) < CURRENT_DATE - 14; 
            
            """
            
           
            print(query)
            query_job = client.query(query).result()
            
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


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    #fdp_env.fdp_conf(tenantName=tenantName)
    myProcessor=trucost_qc(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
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



