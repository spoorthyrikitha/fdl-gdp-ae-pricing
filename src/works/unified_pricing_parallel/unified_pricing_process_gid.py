#!/usr/bin/env python
# coding: utf-8
"""
### =============================================
###
### Script Name: unified_pricing_process_gid.py
###
### Description: Generate and load process GID for unified pricing workflow
###
### Version: 1.0
###
### Date: 04-Mar-2026
###
### Author: Nagaraj Pethe
###
### ==============================================
"""

import os
import sys
import pyspark
from pyspark import SparkContext
sc = SparkContext.getOrCreate()
from gms_unified_pricing_executor import PricingExecutor

import pandas as pd
pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth', 5000)
pd.options.display.float_format = '{:.2f}'.format

if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
else:
    os.chdir("/home/nagaraj_pethe/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/unified_pricing")
    sys.path.insert(0, '../../dataprocessing')
    os.environ['PYSPARK_SUBMIT_ARGS'] = "--master   yarn   --deploy-mode   client   --conf   spark.driver.memory=8g   --conf   spark.executor.extraClassPath=./   --conf   spark.port.maxRetries=100   --conf   spark.shuffle.service.enabled=true   --conf   spark.dynamicAllocation.minExecutors=10   --conf   spark.dynamicAllocation.initialExecutors=10   --conf   spark.dynamicAllocation.maxExecutors=100   --conf   spark.dynamicAllocation.executorIdleTimeout=400s   --conf   spark.dynamicAllocation.enabled=true   --name   PySpark-ETL-Template-Test   --executor-memory   8g   --executor-cores   8   --files   /home/c109510/workStation/Spark_Home/conf/hive-site.xml   --jars /home/user_uat/workStation/PyFrameWork/development/src/jars/snowflake-jdbc-3.13.2.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-snowflake_2.11-2.8.5-spark_2.3.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/terajdbc4.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-bigquery-latest.jar   pyspark-shell "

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

if os.path.exists('libs.zip'):
    sc.addPyFile("libs.zip")
    sys.path.insert(0, 'libs.zip')
else:
    sys.path.insert(0, '../../libs')

if os.path.exists('works.zip'):
    sc.addPyFile("works.zip")
    sys.path.insert(0, 'works.zip')

if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
else:
    sys.path.insert(0, '../../conf/sndbx')


def DataFrameToHiveTBWithPartition(myWriteDB, myWriteTB, needToDrop, partition, tempViewDB, tempDumpDB):
    if needToDrop == "Yes":
        HiveDDL = pyOps.DataFrameToHiveDDL(myWriteDB, partition, tempViewDB, tempDumpDB, myWriteTB)
        print(HiveDDL)
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").partitionBy(partition).format("HIVE").saveAsTable(myWriteTB)


def DataFrameToHiveTB(myWriteDB, myWriteTB, needToDrop, tempViewDB, tempDumpDB):
    if needToDrop == "Yes":
        HiveDDL = pyOps.DataFrameToHiveDDL(myWriteDB, "NoPartition", tempViewDB, tempDumpDB, myWriteTB)
        print(HiveDDL)
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").format("HIVE").saveAsTable(myWriteTB)


class unified_pricing_process_gid(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("unified_pricing_process_gid processData ....")
        print("Target DB info:{} ".format(self.sysConf.targetDB))
        print("Project Sql info:{} ".format(self.projConf.sql))
        print("Project Sql info:{} ".format(self.projConf.projString))
        print("classname info:{} ".format(self.__class__.__name__))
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
            mydict = self.my_dict

            print(self.env)
            env = self.env if hasattr(self, 'env') else 'dev'
            
            # Get unified_args (DAG parameters) with fallback to metadata (my_dict)
            unified_args = getattr(self, 'unified_args', {}) or {}
            
            if unified_args:
                print(f"[processData] Using DAG parameters from unified_args: {unified_args}")
            else:
                print("[processData] No unified_args found, using metadata defaults")
            
            # Extract parameters: DAG args take precedence, fallback to metadata defaults
            client_segment = unified_args.get('client_segment') or mydict.get('client_segment', 'all')
            product = unified_args.get('product') or mydict.get('product', 'all')
            process_type = unified_args.get('process_type') or mydict.get('process_type', 'imp_model')
            sub_process = unified_args.get('sub_process') or mydict.get('sub_process', None)
            cloning = unified_args.get('cloning', mydict.get('cloning', False))
            use_overrides = unified_args.get('use_overrides', mydict.get('use_overrides', True))
            use_floors = unified_args.get('use_floors', mydict.get('use_floors', True))
            use_bounds = unified_args.get('use_bounds', mydict.get('use_bounds', False))
            task_name = unified_args.get('task_name') or mydict.get('task_name', 'UNIFIED_PRICING')
            
            print(f"Using args from framework my_dict: client_segment={client_segment}, product={product}, "
                  f"process_type={process_type}, sub_process={sub_process}, cloning={cloning}, "
                  f"use_overrides={use_overrides}, use_floors={use_floors}, use_bounds={use_bounds}")
            
            # Create executor instance
            executor = PricingExecutor(
                client_segment=client_segment,
                product=product,
                process_type=process_type,
                sub_process=sub_process,
                cloning=cloning,
                use_overrides=use_overrides,
                use_floors=use_floors,
                use_bounds=use_bounds
            )
            
            # Load audit process
            # executor.load_audit_prcs(f"{task_name}_PROCESS_GID", mydict)
            
            # Execute process GID generation
            executor.execute_process_step(
                step_name=task_name,
                process_type='generate_process_gid',
                table_dict=mydict,
                env=env
            )
            
            # Update audit process for success
            # executor.update_audit_prcs(f"{task_name}_PROCESS_GID", mydict)
            
        except Exception as e:
            # Update audit process for failure
            try:
                executor.update_audit_prcs(f"{task_name}_PROCESS_GID", mydict, e)
            except:
                pass
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='unified_pricing.projConf_unified_pricing', tenantName='fdl-gdp-ae', env='dev', compute_mtdt_identifier='fdl-gdp-ae-ent', unified_args=None):
    myProcessor = unified_pricing_process_gid(sysConfName=sysConfName, projConfName=projConfName, tenantName=tenantName, env=env, compute_mtdt_identifier=compute_mtdt_identifier)
    
    # Store unified_args on processor to survive metadata validation
    if unified_args:
        myProcessor.unified_args = unified_args
        print(f"Stored unified_args on processor: {unified_args}")
    
    # Use parallel-safe processing: ABC audit row is keyed as prcs_nm + '_' + sub_process
    # so concurrent types (e.g. type1 and type3) do not race on the same audit row
    parallel_run_key = (unified_args or {}).get('sub_process', None)
    myProcessor.processing_with_parallel_support(parallel_run_key=parallel_run_key)