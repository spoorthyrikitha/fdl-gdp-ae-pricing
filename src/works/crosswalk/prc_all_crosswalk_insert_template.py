#!/usr/bin/env python
# coding: utf-8
"""
### =============================================
###
### Script Name: prc_all_crosswalk_insert_template.py
###
### Description: Inserts VCML change template records from Caremark and Carelon
###              ingestion confirmation tables into the pricing VCML change template
###              staging table, applying read-control watermarking and updating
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
            executor.load_audit_prcs(f"{task_name}_INSERT_TEMPLATE", mydict)
            # ==================================================================
            # OVERALL PIPELINE: INSERT VCML CHANGE TEMPLATE INTO STAGING
            #
            # Execution order:
            #   1. TRUNCATE_STAGE_TABLE          – clear the staging table
            #   2. CMK_TEMPLATE_INSERT           – load Caremark records + watermark
            #   3. IRX_TEMPLATE_INSERT           – load Carelon records + watermark
            #      └─ VCML Reactivation MERGE    – backfill base_mac_list_id_old
            # ==================================================================


            executor.load_audit_prcs(f"{task_name}_TRUNCATE_STAGE_TABLE", mydict)
            # ------------------------------------------------------------------
            # TRUNCATE STAGE TABLE
            # Clears the VCML change template staging table before each run so
            # that only the records ingested since the last watermark read are
            # processed.  This prevents duplicate processing across pipeline runs.
            # ------------------------------------------------------------------
            query=f"TRUNCATE TABLE `{self.my_dict['PRC VCML CHANGE TEMPLATE STG']}`"
            print(query)
            query_job = client.query(query).result()
            print(query_job)
            executor.update_audit_prcs(f"{task_name}_TRUNCATE_STAGE_TABLE", mydict)



            executor.load_audit_prcs(f"{task_name}_CMK_TEMPLATE_INSERT", mydict)
            # ------------------------------------------------------------------
            # CAREMARK (CMK) — INSERT INTO STAGING + WATERMARK UPDATE
            #
            # Part 1 – Staging insert:
            #   Reads new VCML change template records from the Caremark ingestion
            #   confirmation view (ING CNFV CMK VCML CHANGE TEMPLATE) that arrived
            #   after the last recorded watermark for 'CAREMARK' in the read-control
            #   table (PRC VCML CHANGE READ CNTRL).  Normalises field formatting
            #   (TRIM / NULLIF / SAFE_CAST) and stamps each row with a UUID,
            #   the current process_gid, and the literal client_segment 'CAREMARK'.
            #
            # Part 2 – Watermark update:
            #   Inserts a new row into the read-control table recording the
            #   process_gid and the current timestamp as 'last_read' for 'CAREMARK',
            #   so subsequent runs only pick up records ingested after this point.
            # ------------------------------------------------------------------
            query=f"""
INSERT INTO `{self.my_dict['PRC VCML CHANGE TEMPLATE STG']}`
(
  row_id,change_type_cd, change_type, customer_id, chnl_ind, customer_name,
  vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new,
  scale_factor_new, process_date, floor_ind, lp_client, clone_vcml,
  process_gid, client_segment, comments, fle_nme
)
SELECT
  GENERATE_UUID() AS row_id
  ,  TRIM(NULLIF(stg.change_type_cd, '')) AS change_type_cd
  , TRIM(NULLIF(stg.change_type, '')) AS change_type
  , TRIM(NULLIF(stg.customer_id, '')) AS customer_id
  , TRIM(NULLIF(stg.chnl_ind, '')) AS chnl_ind
  , TRIM(NULLIF(stg.customer_name, '')) AS customer_name
  , TRIM(NULLIF(UPPER(stg.vcml_id), '')) AS vcml_id
  , TRIM(NULLIF(stg.base_mac_list_id_old, '')) AS base_mac_list_id_old
  , SAFE_CAST(REPLACE(scale_factor_old, '%', '') AS NUMERIC) AS scale_factor_old
  , TRIM(NULLIF(stg.base_mac_list_id_new, '')) AS base_mac_list_id_new
  , SAFE_CAST(REPLACE(scale_factor_new, '%', '') AS NUMERIC) AS scale_factor_new
  , CAST(CAST(process_date AS TIMESTAMP) AS DATE) AS process_date
  , TRIM(NULLIF(stg.floor_ind, '')) AS floor_ind
  , TRIM(NULLIF(stg.lp_client, '')) AS lp_client
  , TRIM(NULLIF(stg.clone_vcml, '')) AS clone_vcml
  , prcs.process_gid AS process_gid
  , 'CAREMARK' AS client_segment
  , NULLIF(stg.notes, '') AS notes
  , NULLIF(stg.fle_nme, '') AS file_name
FROM
  `{self.my_dict['ING CNFV CMK VCML CHANGE TEMPLATE']}` stg
{executor.process_gid_join}
WHERE
  cnf_rec_insrt_ts > (
        SELECT COALESCE( MAX(last_read),CAST('2025-01-01' AS TIMESTAMP))
        FROM `{self.my_dict['PRC VCML CHANGE READ CNTRL']}`
        WHERE UPPER(client_segment) = 'CAREMARK'
      )
;
INSERT INTO `{self.my_dict['PRC VCML CHANGE READ CNTRL']}`
(process_gid, client_segment, last_read)
SELECT
  prcs.process_gid,
  'CAREMARK' AS client_segment,
  CURRENT_TIMESTAMP() AS last_read
FROM (select 1) dummy
  {executor.process_gid_join};

"""            
            print(query)
            query_job = client.query(query).result()
            print(query_job)
            executor.update_audit_prcs(f"{task_name}_CMK_TEMPLATE_INSERT", mydict)
            
            
            
            
            executor.load_audit_prcs(f"{task_name}_IRX_TEMPLATE_INSERT", mydict)
            # ------------------------------------------------------------------
            # CARELON (IRX) — INSERT INTO STAGING + WATERMARK UPDATE
            #
            # Part 1 – Staging insert:
            #   Reads new VCML change template records from the Carelon ingestion
            #   confirmation view (ING CNFV IRX VCML CHANGE TEMPLATE) that arrived
            #   after the last recorded watermark for 'CARELON' in the read-control
            #   table (PRC VCML CHANGE READ CNTRL).
            #
            #   Key differences from the Caremark insert:
            #     • change_type_cd and change_type are derived via CASE expressions
            #       because Carelon uses different source labels (e.g. 'NEW VCML
            #       CROSSWALK' → '3' / 'CREATE A NEW VCML', 'VCML DE-ACTIVATION'
            #       → '4' / 'VCML DEACTIVATION').
            #     • brand_generic_cd is hard-coded to 'G' (generic-only product).
            #     • floor_ind is sourced from the 'transparent' column.
            #     • chnl_ind is sourced from product_id_old; product_id_new is also
            #       captured as a separate column.
            #
            # Part 2 – Watermark update:
            #   Inserts a new row into the read-control table recording the
            #   process_gid and the current timestamp as 'last_read' for 'CARELON'.
            # ------------------------------------------------------------------
            query=f"""
INSERT INTO `{self.my_dict['PRC VCML CHANGE TEMPLATE STG']}`
(
  row_id,change_type_cd, change_type, customer_id, customer_name,
  vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new,
  scale_factor_new, process_date, lp_client, clone_vcml, brand_generic_cd,
  floor_ind, chnl_ind, product_id_new, process_gid, client_segment, comments, fle_nme
)
SELECT
  GENERATE_UUID() AS row_id,
  CASE 
    WHEN UPPER(TRIM(stg.change_type)) = 'BASE MAC CHANGE' THEN '1' 
    WHEN UPPER(TRIM(stg.change_type)) = 'SCALE FACTOR CHANGE' THEN '2'
    WHEN UPPER(TRIM(stg.change_type)) = 'NEW VCML CROSSWALK' THEN '3'
    WHEN UPPER(TRIM(stg.change_type)) = 'VCML DE-ACTIVATION' THEN '4'
    WHEN UPPER(TRIM(stg.change_type)) = 'PRODUCT ID CHANGE' THEN '5'
	WHEN UPPER(TRIM(stg.change_type)) = 'VCML RE-ACTIVATION' THEN '6'
    ELSE '' 
  END AS change_type_cd,
  CASE 
    WHEN UPPER(TRIM(stg.change_type)) = 'BASE MAC CHANGE' THEN 'BASE MAC CHANGE' 
    WHEN UPPER(TRIM(stg.change_type)) = 'SCALE FACTOR CHANGE' THEN 'SCALE FACTOR CHANGE'
    WHEN UPPER(TRIM(stg.change_type)) = 'NEW VCML CROSSWALK' THEN 'CREATE A NEW VCML'
    WHEN UPPER(TRIM(stg.change_type)) = 'VCML DE-ACTIVATION' THEN 'VCML DEACTIVATION'
    WHEN UPPER(TRIM(stg.change_type)) = 'PRODUCT ID CHANGE' THEN 'PRODUCT ID CHANGE'
	WHEN UPPER(TRIM(stg.change_type)) = 'VCML RE-ACTIVATION' THEN 'VCML REACTIVATION'
    ELSE ''
  END AS change_type,
  TRIM(NULLIF(stg.customer_id, '')) AS customer_id,
  NULLIF(stg.customer_name, '') AS customer_name,
  TRIM(NULLIF(UPPER(stg.vcml_id), '')) AS vcml_id,
  TRIM(NULLIF(stg.base_mac_list_id_old, '')) AS base_mac_list_id_old,
  SAFE_CAST(REPLACE(scale_factor_old, '%', '') AS NUMERIC) AS scale_factor_old,
  TRIM(NULLIF(stg.base_mac_list_id_new, '')) AS base_mac_list_id_new,
  SAFE_CAST(REPLACE(scale_factor_new, '%', '') AS NUMERIC) AS scale_factor_new,
  CAST(CAST(process_date AS TIMESTAMP) AS DATE) AS process_date,
  TRIM(NULLIF(stg.lp_client, '')) AS lp_client,
  TRIM(NULLIF(stg.clone_vcml, '')) AS clone_vcml,
  'G' AS brand_generic_cd,
  TRIM(NULLIF(TRIM(stg.transparent), '')) AS floor_ind,
  TRIM(NULLIF(stg.product_id_old, '')) AS chnl_ind,
  TRIM(NULLIF(stg.product_id_new, '')) AS product_id_new,
  prcs.process_gid AS process_gid,
  'CARELON' AS client_segment,
  NULLIF(stg.notes, '') AS notes,
  NULLIF(stg.fle_nme, '') AS file_name
FROM
  `{self.my_dict['ING CNFV IRX VCML CHANGE TEMPLATE']}` stg
{executor.process_gid_join}
WHERE
  cnf_rec_insrt_ts > (
        SELECT COALESCE( MAX(last_read),CAST('2025-01-01' AS TIMESTAMP))
        FROM `{self.my_dict['PRC VCML CHANGE READ CNTRL']}`
        WHERE UPPER(client_segment) = 'CARELON'
      )
;


INSERT INTO `{self.my_dict['PRC VCML CHANGE READ CNTRL']}`
(process_gid, client_segment, last_read)
SELECT
  prcs.process_gid,
  'CARELON' AS client_segment,
  CURRENT_TIMESTAMP() AS last_read
FROM (select 1) dummy
  {executor.process_gid_join}

""" .format(**my_dict)           
            print(query)
            query_job = client.query(query).result()
            print(query_job)
            
            # ------------------------------------------------------------------
            # VCML REACTIVATION — BACKFILL base_mac_list_id_old FROM REFERENCE
            #
            # For VCML Reactivation records (transaction_type_cd = '6'), the
            # source template does not supply base_mac_list_id_old because the
            # business only provides the VCML to be reactivated.  This MERGE
            # looks up the active base MAC list ID from the central VCML reference
            # table (PRC ALL VCML REF) and stamps it back onto the staging row,
            # ensuring downstream QC and pricing steps have a complete record.
            # ------------------------------------------------------------------
            query=f"""
MERGE `{self.my_dict['PRC VCML CHANGE TEMPLATE STG']}` AS tmp
USING `{self.my_dict['PRC ALL VCML REF']}` AS ref
ON tmp.vcml_id=ref.vcml_id AND ref.rec_curr_ind='Y'
AND tmp.transaction_type_cd ='6'
WHEN MATCHED THEN
UPDATE SET tmp.base_mac_list_id_old=ref.base_mac_list_id;
"""
            print(query)
            query_job = client.query(query).result()
            print(query_job)

            # Update audit process for success
            executor.update_audit_prcs(f"{task_name}_IRX_TEMPLATE_INSERT", mydict)
            
            
            
            executor.update_audit_prcs(f"{task_name}_INSERT_TEMPLATE", mydict)
        except Exception as e:
            # Update audit process for failure
            try:
                executor.update_audit_prcs(f"{task_name}_INSERT_TEMPLATE", mydict, e)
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