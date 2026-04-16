#!/usr/bin/env python
# coding: utf-8



### =============================================
###
### Script Name: frw_001_mcdh_driver_vx
###
### Description: This is the driver job to invoke other work items
###
### Version: 1.1
###
### Date: 08-01-2020
###
### Author: c109510 - Yuntao Liu
###
### ==============================================


# ## Step 1 - System package
# - These packages will be provided by the environment
# - These packages cannot be overwriten by customized packaging or dependency
# - The system will give error when we include these packages in libs.zip or cvsPySpark.zip




import os
import sys
from pyspark import SparkContext
import pyspark
import pandas as pd

sc = SparkContext.getOrCreate()

#import pandas as pd
#import numpy as np

#print(os.environ['HADOOP_HOME'])
#print(os.environ['SPARK_HOME'])
#print(os.environ['PYSPARK_SUBMIT_ARGS'])
#os.environ['PYTHONPATH']='/home/c109510/workStation/PyFrameWork/customModules:/usr/hdp/current/spark2-client/python/lib/py4j-0.10.4-src.zip:/usr/hdp/current/spark2-client/python/:'

# print(python --version)
# print(gcloud auth list)  not working



# import pyspark
# import pandas as pd
pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth',5000)
pd.options.display.float_format = '{:.2f}'.format


# ## Step 2 - activate CVS PySpark package
# - These packages are CVS developed reuseable coding modules
# - When developing with jupyter notebook, we need to make sure the package was included in ../cvsPySpark
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build 
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit



if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
#     print("**** Use zip cvsPySpark.zip ****")
#     print(os.environ['PYTHONPATH'])
#     print("**** Use zip dependency ****")
else:
    sys.path.insert(0, './dataprocessing')
    os.environ['PYSPARK_SUBMIT_ARGS']="--master   yarn   --deploy-mode   client   --conf   spark.driver.memory=12g   --conf   spark.executor.extraClassPath=./   --conf   spark.port.maxRetries=100   --conf   spark.shuffle.service.enabled=true   --conf   spark.dynamicAllocation.minExecutors=10   --conf   spark.dynamicAllocation.initialExecutors=10   --conf   spark.dynamicAllocation.maxExecutors=100   --conf   spark.dynamicAllocation.executorIdleTimeout=400s   --conf   spark.dynamicAllocation.enabled=true   --name   PySpark-ETL-Template-Test   --executor-memory   24g   --executor-cores   8   --files   /home/c109510/workStation/Spark_Home/conf/hive-site.xml   --jars   /hdpapps/common/scripts/mcdh/jar/terajdbc4.jar,/hdpapps/common/scripts/mcdh/jar/tdgssconfig.jar,/hdpapps/common/scripts/mcdh/jar/teradata-connector-1.5.4.jar   --queue   mcdh_ds   pyspark-shell "
#     print("**** Use local dependency - cvsPySpark ****")

    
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




if os.path.exists('libs.zip'):
    sc.addPyFile("libs.zip")
    sys.path.insert(0, 'libs.zip')
#     print("**** Use zip libs.zip ****")
#     print(os.environ['PYTHONPATH'])
#     print("**** Use zip dependency ****")

else:
    sys.path.insert(0, './libs')
#     print("**** Use local dependency - libs ****")



if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
#     print("**** Use zip conf.zip ****")
#     print(os.environ['PYTHONPATH'])
#     print("**** Use zip dependency ****")

else:
    sys.path.insert(0, './conf/sndbx')
#     print("**** Use local dependency - ./conf/sndbx ****")


# ## Step 4 - Local Function
# - This section hold the highly customized function for this specific project
# - If the function cold be re-used, please migrate the function into cvsPySpark package


def DataFrameToHiveTBWithPartition(myWriteDB,myWriteTB,needToDrop, partition,tempViewDB,tempDumpDB):
    if (needToDrop == "Yes"):
        HiveDDL=pyOps.DataFrameToHiveDDL(myWriteDB,partition,tempViewDB,tempDumpDB,myWriteTB )
        # Do not need to recreate the table
        print(HiveDDL)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
#     print ("=============================Start to write to the table ==================================")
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
#     print ("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").format("HIVE").saveAsTable(myWriteTB)

if os.path.exists('works.zip'):
    sc.addPyFile("works.zip")
    sys.path.insert(0, 'works.zip')
#     print("**** Use zip works.zip ****")
#     print(os.environ['PYTHONPATH'])
#     print("**** Use zip dependency ****")

else:
    sys.path.insert(0, './works')
#     print("**** Use local dependency - works ****")

import importlib
import argparse


parser = argparse.ArgumentParser()
parser.add_argument('--work', type=str, required=True)
parser.add_argument('--sysConf', type=str, required=True)
parser.add_argument('--projConf', type=str, required=True)
parser.add_argument('--env', type=str, required=True)
parser.add_argument('--tenant', type=str, required=True)
parser.add_argument('--compute_mtdt_identifier', type=str, required=True)

# Additional unified_pricing args from DAG
parser.add_argument('--process_type', type=str, default='imp_model')
parser.add_argument('--sub_process', type=str, default='type1')
parser.add_argument('--cloning', type=str, default='False')
parser.add_argument('--client_segment', type=str, default='all')
parser.add_argument('--product', type=str, default='all')
parser.add_argument('--use_overrides', type=str, default='True')
parser.add_argument('--use_floors', type=str, default='True')
parser.add_argument('--use_bounds', type=str, default='False')
parser.add_argument('--task_name', type=str, default='UNIFIED_TASK')

args = parser.parse_args()



# conf=fdpPySparkConfig()
# log = conf.getLogger()
# log.info("************* Job Module: {} ******************************".format(args.work))
# systemconfig=importlib.import_module(args.sysConf)
# systemconfig.fdp_conf(env_name=args.env,tenant_name=args.tenant)

# Create unified_args dict with additional parameters for unified_pricing modules
unified_args = {
    'process_type': args.process_type,
    'sub_process': args.sub_process, 
    'cloning': args.cloning.lower() == 'true',  # Convert to boolean
    'client_segment': args.client_segment,
    'product': args.product,
    'use_overrides': args.use_overrides.lower() == 'true',  # Convert to boolean
    'use_floors': args.use_floors.lower() == 'true',  # Convert to boolean
    'use_bounds': args.use_bounds.lower() == 'true',  # Convert to boolean
    'task_name': args.task_name,
}

job_module = importlib.import_module( args.work)
job_module.processing(sysConfName=args.sysConf, projConfName=args.projConf, tenantName=args.tenant, env=args.env, compute_mtdt_identifier=args.compute_mtdt_identifier, unified_args=unified_args)





# ## Option 2 (Default = disabled) - Only be used for manual trouble shooting
# - Need to be disabled by default
# - Create a copy of this file and do trouble shooting
# - DO NOT Modify this file

'''
print(('works.%s' % 'template.frw_000_job_template_v2'))
job_module = importlib.import_module( "template.frw_000_job_template_v2")
job_module.processing()
'''

'''
http://paz1hmnpl01p.corp.cvscaremark.com:8088/cluster 
'''
