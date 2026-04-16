#!/usr/bin/env python
# coding: utf-8
"""
### =============================================
###
### Script Name: prc_all_crosswalk_update_process_gid.py
###
### Description: Updates the Process GID for all crosswalk jobs by executing the
###              update_process_gid process step via PricingExecutor and updating
###              the audit process tracking upon completion or failure.
###
### Version: 1.0
###
### Date: 01-Apr-2026
###
### Author: Rahul Rajaram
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

# Environment setup
if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
else:
    os.chdir("/home/nagaraj_pethe/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/unified_pricing")
    sys.path.insert(0, '../../dataprocessing')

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


class unified_vcml_reference_insert_query(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("unified_vcml_reference_insert_query processData ....")
        print("***************************************************")

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** Start time: {} ******************************".format(current_time))
        return_from_main = 'success'
        import traceback
        import re
        
        try:
            print(self.my_dict)
            mydict = self.my_dict

            print(self.env)
            env = self.env if hasattr(self, 'env') else 'dev'
            

            task_name = 'crosswalk_process_gid_insert'

            
            # Create executor instance
            executor = PricingExecutor(
                client_segment='all',
                product='all',
                process_type='core_data',
                sub_process='crosswalk',
            )
            
            # Load audit process

            
            # Execute VCML reference insert query
            executor.execute_process_step(
                step_name=task_name,
                process_type='update_process_gid',
                table_dict=mydict,
                env=env
            )
            
            # Update audit process for success
            executor.update_audit_prcs(f"{task_name}_UPDATE_PROCESS_GID", mydict)
            
        except Exception as e:
            # Update audit process for failure
            try:
                executor.update_audit_prcs(f"{task_name}_UPDATE_PROCESS_GID", mydict, e)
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
    myProcessor = unified_vcml_reference_insert_query(sysConfName=sysConfName, projConfName=projConfName, tenantName=tenantName, env=env, compute_mtdt_identifier=compute_mtdt_identifier)
    
    # Store unified_args on processor to survive metadata validation
    if unified_args:
        myProcessor.unified_args = unified_args
        print(f"Stored unified_args on processor: {unified_args}")
    
    myProcessor.processing()