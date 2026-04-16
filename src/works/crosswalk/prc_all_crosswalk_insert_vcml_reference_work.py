#!/usr/bin/env python
# coding: utf-8
"""
### =============================================
###
### Script Name: prc_all_crosswalk_insert_vcml_reference_work.py
###
### Description: Populates the VCML reference work staging table from the VCML
###              change template staging table (excluding rejected rows), applies
###              process date adjustments for weekends, performs a MERGE to back-fill
###              old base MAC list IDs for reactivations, and inserts final records
###              into the all-crosswalk VCML reference work table.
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
            

            task_name = 'crosswalk'
           
            
            # Create executor instance
            executor = PricingExecutor(
                client_segment='all',
                product='all',
                process_type='core_data',
                sub_process='crosswalk',
            )
            from google.cloud import bigquery
            # Load audit process
            client = bigquery.Client()
            executor.load_audit_prcs(f"{task_name}_REFERENCE_WORK_INSERT", mydict)
            query=f"""
TRUNCATE TABLE `{self.my_dict['PRC STG VCML REF WRK']}`;

INSERT INTO `{self.my_dict['PRC STG VCML REF WRK']}`
( 
  vcml_reference_work_gid, customer_id, customer_name, chnl_ind, vcml_id, base_mac_list_id_old, base_mac_list_id_new, 
  scale_factor_old, scale_factor_new, product_id_new, process_date, floor_ind, lp_client, clone_vcml, 
  brand_generic_cd, comments, transaction_type_cd, transaction_type_desc, vcml_prefix, product_type, client_segment, 
  status_flag, rec_curr_ind, rec_add_user, rec_add_ts, rec_chg_user, rec_chg_ts, 
  file_name, process_gid
)

SELECT 
  ROW_NUMBER() OVER() + (
    SELECT COALESCE(MAX(vcml_reference_work_gid), 0) from  `{self.my_dict['PRC ALL VCML REF WRK']}`
  )
, customer_id, customer_name, chnl_ind, vcml_id, base_mac_list_id_old, base_mac_list_id_new, 
  scale_factor_old, scale_factor_new, product_id_new, 
  CAST(process_date AS TIMESTAMP), 
  floor_ind, lp_client, clone_vcml, 
  brand_generic_cd, comments,
  change_type_cd AS transaction_type_cd,
  change_type AS transaction_type_desc,
  SUBSTR(vcml_id,1,3) AS vcml_prefix,
  CASE 
    WHEN vcml_id LIKE 'TRU%' THEN 'TRUECOST'
    WHEN vcml_id LIKE 'UCL%' THEN 'UCL'
    WHEN vcml_id LIKE 'MAC%' AND base_mac_list_id_new LIKE 'MACTRU%' THEN 'TRUECOST'
    WHEN vcml_id LIKE 'MAC%' AND base_mac_list_id_new LIKE 'MACUCL%' THEN 'UCL'
    WHEN vcml_id LIKE 'MAC%' THEN 'GER'
  END AS product_type,
  chg_temp.client_segment,
  'Approved' AS status_flag,
  'Y' as rec_curr_ind,
  'ALL_PRC_CROSSWALK_INTGRN' AS rec_add_user,
  CURRENT_TIMESTAMP() AS rec_add_ts,
  'ALL_PRC_CROSSWALK_INTGRN' AS rec_chg_user,
  CURRENT_TIMESTAMP() AS rec_chg_ts,
  fle_nme AS file_name,
  prcs.process_gid AS process_gid


FROM `{self.my_dict['PRC VCML CHANGE TEMPLATE STG']}` chg_temp
{executor.process_gid_join}
WHERE 
chg_temp.row_id NOT IN (
  SELECT 
    DISTINCT row_id 
  FROM 
    `{self.my_dict['PRC VCML CHANGE TEMP REJ WR']}`
);


UPDATE `{self.my_dict['PRC STG VCML REF WRK']}`
SET process_date = CAST( DATE_ADD(CURRENT_DATE(), INTERVAL 1 DAY) AS TIMESTAMP)
WHERE process_date IS NULL OR CAST(process_date AS DATE) <= CURRENT_DATE();

UPDATE `{self.my_dict['PRC STG VCML REF WRK']}`
SET process_date = CAST(
  CASE
    WHEN EXTRACT(DAYOFWEEK FROM process_date) IN (6, 7, 1)
         AND transaction_type_cd NOT IN ('3', '4', '6')
    THEN
      DATE_ADD(
        process_date,
        INTERVAL MOD(9 - EXTRACT(DAYOFWEEK FROM process_date), 7) DAY
      )
    ELSE process_date
  END
AS TIMESTAMP
)
WHERE 1=1;


-- Trigger equivalent: GER_OPT_VCML_Reference_Work_Trigger_Update_Prior_Records_to_Reversed_New_VCML
-- Reverses existing VCML_Ref_Work records where the VCML_ID already exists in VCML_Reference (VR),
-- matching newly inserted staging rows (NewRow equivalent = PRC STG VCML REF WRK) with transaction_type_cd = '3'
UPDATE `{self.my_dict['PRC ALL VCML REF WRK']}` AS VCML_Ref_Work
SET Rec_Curr_Ind = 'N',
    Rec_Chg_User = 'SQL_Trigger_VCML_ID_Already_Exists_in_VCML_Ref',
    Rec_Chg_TS = CURRENT_TIMESTAMP(),
    Status_Flag = 'Reversed',
    Comments = 'SQL_Trigger_VCML_ID_Already_Exists_in_VCML_Ref'
FROM `{self.my_dict['PRC STG VCML REF WRK']}` AS NewRow
JOIN `{self.my_dict['PRC ALL VCML REF']}` AS VR
  ON COALESCE(NewRow.vcml_id, '') = COALESCE(VR.vcml_id, '')
  AND COALESCE(VR.rec_curr_ind, '') = 'Y'
WHERE COALESCE(NewRow.vcml_id, '') = COALESCE(VCML_Ref_Work.vcml_id, '')
  AND COALESCE(VCML_Ref_Work.rec_curr_ind, '') = 'Y'
  AND COALESCE(CAST(VCML_Ref_Work.vcml_reference_work_gid AS STRING), '') = COALESCE(CAST(NewRow.vcml_reference_work_gid AS STRING), '')
  AND COALESCE(NewRow.transaction_type_cd, '') = '3';

-- Trigger equivalent: GER_OPT_VCML_Reference_Work_Trigger_Update_Prior_Records_to_Reversed
-- Reverses previously approved, unprocessed VCML_Ref_Work records for the same VCML_ID and process_date
-- matching newly inserted staging rows (NewRow equivalent = PRC STG VCML REF WRK)
UPDATE `{self.my_dict['PRC ALL VCML REF WRK']}` AS VCML_Ref_Work
SET Rec_Curr_Ind = 'N',
    Rec_Chg_User = 'SQL_Trigger_Prev_NotProcessed_VCML_Updated',
    Rec_Chg_TS = CURRENT_TIMESTAMP(),
    Status_Flag = 'Reversed',
    Comments = CONCAT(COALESCE(VCML_Ref_Work.comments, ''), 'SQL_Trigger_Prev_Record_Not_Processed')
FROM `{self.my_dict['PRC STG VCML REF WRK']}` AS NewRow
WHERE COALESCE(NewRow.vcml_id, '') = COALESCE(VCML_Ref_Work.vcml_id, '')
  AND COALESCE(VCML_Ref_Work.rec_curr_ind, '') = 'Y'
  AND VCML_Ref_Work.vcml_reference_work_gid <> NewRow.vcml_reference_work_gid
  AND VCML_Ref_Work.process_date = NewRow.process_date
  AND COALESCE(NewRow.status_flag, '') = 'Approved'
  AND COALESCE(VCML_Ref_Work.status_flag, '') = 'Approved'
  AND VCML_Ref_Work.etl_processed_timestamp IS NULL;



INSERT INTO `{self.my_dict['PRC ALL VCML REF WRK']}`
SELECT * FROM `{self.my_dict['PRC STG VCML REF WRK']}`;


""".format(**self.my_dict)
            print(query)
            query_job = client.query(query).result()
            print(query_job)
            executor.update_audit_prcs(f"{task_name}_REFERENCE_WORK_INSERT", mydict)
            
 
        except Exception as e:
            # Update audit process for failure
            try:
                executor.update_audit_prcs(f"{task_name}_QC_ROW_LEVEL", mydict, e)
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