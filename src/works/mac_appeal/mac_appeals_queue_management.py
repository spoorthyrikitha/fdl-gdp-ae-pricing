# +
### ==================================================
###
### Script Name: MAC APPEALS QUEUE MANAGEMENT
###
### Description: assign appeals to users based on defined rules
###
### Version: 1.0
###
### Date: 04-Feb-2026
###
### Author: Hrishikesh Pawar
###
### ==============================================


import os
import sys
import pyspark
from google.cloud import bigquery, storage
from pyspark import SparkContext
sc = SparkContext.getOrCreate()
from datetime import datetime 


import pandas as pd
pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth',5000)
pd.options.display.float_format = '{:.2f}'.format



if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')

else:
    os.chdir("/home/aboorva_sathishkumar/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/algo")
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
import logging
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
from openpyxl.styles import Font, Alignment, Border, Side, PatternFill
from openpyxl import load_workbook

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


def get_environment_from_service_account():
    """
    Auto-detect environment from service account when running on cluster
    Queries GCP metadata server to get service account, then extracts env from domain
    
    Expected SA format: xxx@anbc-{env}-fdl-gdp-ae.iam.gserviceaccount.com
    - gcent-fdl-gdp-ae-onppp@anbc-prod-fdl-gdp-ae.iam.gserviceaccount.com → prod
    - gcent-fdl-gdp-ae-onppq@anbc-test-fdl-gdp-ae.iam.gserviceaccount.com → test
    - gcent-fdl-gdp-ae-onppd@anbc-dev-fdl-gdp-ae.iam.gserviceaccount.com → dev
    
    Returns:
        str: Environment name (dev/test/prod)
    """
    import re
    import requests
    
    try:
        # Query GCP metadata server for service account
        metadata_url = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email"
        headers = {"Metadata-Flavor": "Google"}
        
        response = requests.get(metadata_url, headers=headers, timeout=2)
        
        if response.status_code == 200:
            service_account = response.text.strip()
            print(f"✓ Service Account: {service_account}")
            
            # Extract environment from domain: @anbc-{env}-fdl-gdp-ae
            match = re.search(r'@anbc-(dev|test|prod)-', service_account.lower())
            if match:
                env = match.group(1)
                print(f"✓ Auto-detected environment: {env}")
                return env
            else:
                print(f"⚠ Could not extract environment from service account: {service_account}")
        else:
            print(f"⚠ Failed to get service account from metadata server (status: {response.status_code})")
    
    except Exception as e:
        print(f"⚠ Error querying metadata server: {e}")
        print(f"  This is normal if running locally (not on cluster)")
    
    # Default fallback
    print(f"⚠ Defaulting to environment: dev")
    return 'dev'


class mac_appeals_queue_management(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("***************************************************")
        print("MAC Appeals BQ to Staging - processData ....")
        print("Target DB info:{} ".format(self.sysConf.targetDB))
        print("Classname info:{} ".format(self.__class__.__name__))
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
            
            print("\n" + "=" * 80)
            print("METADATA CONFIGURATION")
            print("=" * 80)
            print(f"my_dict keys: {list(self.my_dict.keys())}")
            
            print("\n" + "=" * 80)
            print("INITIALIZING BIGQUERY CLIENT")
            print("=" * 80)
            client = bigquery.Client()
            print("✓ BigQuery client initialized successfully")

            print("\n" + "=" * 80)
            print("LOADING TABLE REFERENCES FROM METADATA")
            print("=" * 80)

            # Get table references from metadata
            appeal_rules = self.my_dict["APPEAL RULES"]
            appeal_rule_scope = self.my_dict["APPEAL RULES SCOPE"]
            appeal_assignment_rules = self.my_dict["APPEAL ASSIGN RULES"]
            appeal_assignment = self.my_dict["APPEAL ASSIGNMENT"]
            appeal_assignment_hist = self.my_dict["APPEAL ASSIGNMENT HIST"]
            appeal_stg_wr = self.my_dict["MAC APPEALS STAGING WR"]
            appeal_hist_wr = self.my_dict["MAC APPEALS HISTORY WR"]
            appeal_state = self.my_dict["APPEALS STATE"]
            appeal_type = self.my_dict["APPEALS TYPE"]
            
            print("\n" + "=" * 80)
            print("ENVIRONMENT DETECTION")
            print("=" * 80)
            
            # Auto-detect environment from service account
            env = get_environment_from_service_account()
            print(f"Environment (auto-detected): {env}")
            print("=" * 80)

            print(f"Processing appeal assignments")

            query = f"""create or replace table `{appeal_assignment}` as
                        with active_rules as (
                        select rs.rule_id,
                            rs.appeal_type_id,
                            st.abbreviation as state_name,
                            ar.priority
                        from `{appeal_rule_scope}` rs
                        join `{appeal_state}` st
                        on st.id = rs.state_id
                        join `{appeal_rules}` ar
                        on ar.rule_id = rs.rule_id
                        where rs.is_active = TRUE
                        and st.is_active = TRUE
                        and ar.is_active = True
                        and rs.sync_date = current_date
                        and ar.sync_date = current_date
                        and st.sync_date = current_date
                        ),
                        eligible as (
                        select app.appeal_id,
                            app.pharmacy_state as appeal_state,
                            app.appeal_type,
                            r.rule_id,
                            r.priority
                        from `{appeal_stg_wr}` app
                        join `{appeal_type}` app_type
                        on TRIM(app.appeal_type) = TRIM(app_type.name)
                        left join active_rules r
                        on r.state_name = app.pharmacy_state
                        and r.appeal_type_id = app_type.id
                        where app_type.sync_date = current_date
                        and app_type.is_active = TRUE
                        -- where  app.appeal_owner_id is null and
                        -- app.pharmacy_ncpdp is not null
                        -- and app.pharmacy_state is not null
                        -- and app.pharmacy_state != ''
                        -- and app.appeal_type is not null
                        ),
                        --select * from eligible;
                        best_rule as (
                        select e.*,
                            row_number() over (
                                partition by e.appeal_id
                                order by e.priority asc, e.rule_id
                            ) as rule_rank
                        from eligible e
                        ),
                        -- select * from best_rule;
                        appeals_by_rule as (
                        select appeal_id,
                            rule_id
                        from best_rule
                        where rule_rank = 1
                        ),
                        rule_users as (
                        select ar.rule_id,
                            asr.user_id,
                            row_number() over (
                                partition by ar.rule_id
                                order by asr.user_id
                            ) as user_rn,
                            count(*) over (partition by ar.rule_id) as user_cnt
                        from `{appeal_rules}` ar
                        join `{appeal_assignment_rules}` asr
                        on asr.rule_id = ar.rule_id
                        where ar.is_active = TRUE
                        and asr.is_active = TRUE
                        and ar.sync_date = current_date
                        and asr.sync_date = current_date
                        ),
                        user_counts as (
                        select rule_id,
                            count(*) as user_cnt
                        from `{appeal_assignment_rules}`
                        where sync_date = current_date
                        and is_active = TRUE
                        group by rule_id
                        ),
                        bucketed_appeals as (
                        select abr.rule_id,
                            abr.appeal_id,
                            1 + FLOOR(  (ROW_NUMBER() OVER (PARTITION BY abr.rule_id ORDER BY abr.appeal_id) - 1)  * uc.user_cnt  / NULLIF(COUNT(*) OVER (PARTITION BY abr.rule_id), 0)
                        )  as bucket_rn
                        from appeals_by_rule abr
                        left join user_counts uc
                        on uc.rule_id = abr.rule_id
                        ),
                        --select * from bucketed_appeals;
                        assignments as (
                        select ba.appeal_id,
                            ru.user_id
                        from bucketed_appeals ba
                        left join rule_users ru
                        on ru.rule_id = ba.rule_id
                        and ru.user_rn = ba.bucket_rn
                        )
                        select appeal_id, ifnull(user_id,0) user_id, 'undefined' AS ownership_type, CURRENT_TIMESTAMP() AS assigned_at, cast(NULL as timestamp) as unassigned_at
                        from assignments;"""
            
            print("Executing query")
            results = client.query(query).result()
            print("✓ Appeal assignments loaded to staging table")

            # Get staging count
            staging_count_query = f"SELECT COUNT(*) as count FROM `{appeal_assignment}`"
            staging_count_result = client.query(staging_count_query).result()
            staging_count = list(staging_count_result)[0].count

            print(f"  - Staging records: {staging_count}")
            
            
            # Load staging data to history table
            print("\n" + "=" * 80)
            print("LOADING STAGING TO HISTORY TABLE")
            print("=" * 80)
            try:
                # Get staging count before insert
                staging_count_query = f"SELECT COUNT(*) as count FROM `{appeal_assignment}`"
                staging_count_result = client.query(staging_count_query).result()
                staging_count = list(staging_count_result)[0].count
                
                # Get history count before insert
                hist_before_query = f"SELECT COUNT(*) as count FROM `{appeal_assignment_hist}`"
                hist_before_result = client.query(hist_before_query).result()
                hist_before_count = list(hist_before_result)[0].count
                
                # Simple insert query - only insert appeals not already in history
                history_insert_query = f"""
                    INSERT INTO `{appeal_assignment_hist}` (
                        appeal_id, 
                        user_id, 
                        ownership_type, 
                        assigned_at,
                        unassigned_at
                    )
                    SELECT 
                        appeal_id, 
                        user_id, 
                        ownership_type, 
                        assigned_at,
                        unassigned_at
                    FROM `{appeal_assignment}` 
                    WHERE appeal_id NOT IN (
                        SELECT DISTINCT appeal_id  
                        FROM `{appeal_assignment_hist}`
                    )
                """
                
                print(f"Inserting appeal assignments from staging to history...")
                history_result = client.query(history_insert_query).result()
                
                # Get history count after insert
                hist_after_query = f"SELECT COUNT(*) as count FROM `{appeal_assignment_hist}`"
                hist_after_result = client.query(hist_after_query).result()
                hist_after_count = list(hist_after_result)[0].count
                
                inserted_count = hist_after_count - hist_before_count
                
                print(f"✓ History table load completed")
                print(f"  - Staging records: {staging_count}")
                print(f"  - History before: {hist_before_count}")
                print(f"  - New records inserted: {inserted_count}")
                print(f"  - History after: {hist_after_count}")
                print(f"  - Duplicates skipped: {staging_count - inserted_count}")
                
            except Exception as hist_err:
                print(f"❌ ERROR: Could not load to history table: {hist_err}")
                print(traceback.format_exc())
                print("\n⚠️  CRITICAL: History table load failed - this is required for data integrity!")
                print("⚠️  The staging table was created but history table was not updated.")
                print("⚠️  Re-running the DAG will attempt to load the same records again.")
                raise Exception(f"History table load failed: {hist_err}")
            

            # Update appeal_owner_id in appeal_stg and appeal_hist table based on assigned user_id
            print("\n" + "=" * 80)
            print("UPDATE appeal_owner_id ON APPEAL STG AND HISTORY TABLES")
            print("=" * 80)
            try:               
                # Update appeal_owner_id in appeals staging table based on assignments
                stg_update_query = f"""
                    update `{appeal_stg_wr}` stg
                    set appeal_owner_id = assign.user_id
                    from `{appeal_assignment}` assign
                    where assign.appeal_id = stg.appeal_id;
                """

                print(f"Updating owner_id in staging table...")
                stg_update_job = client.query(stg_update_query)
                stg_update_job.result() # Wait for job to complete
                stg_updated_count = stg_update_job.num_dml_affected_rows
                
                print(f"✓ Appeal Stg table update completed")
                print(f"Source (Assignment Table) Count: {staging_count}")
                print(f"Target (Appeal Staging Table) Updated:  {stg_updated_count}")

                # Update appeal_owner_id in appeals history table based on assignments
                hist_update_query = f"""
                    update `{appeal_hist_wr}` stg
                    set appeal_owner_id = assign.user_id
                    from `{appeal_assignment}` assign
                    where assign.appeal_id = stg.appeal_id
                    and cast(load_timestamp as date) = current_date();
                """
                
                print(f"Updating owner_id in hist table...")
                hist_update_job = client.query(hist_update_query)
                hist_update_job.result() # Wait for job to complete
                hist_updated_count = hist_update_job.num_dml_affected_rows
                
                print(f"✓ Appeal Hist table update completed")
                print(f"Source (Assignment Table) Count: {staging_count}")
                print(f"Target (Appeal History Table) Updated:  {hist_updated_count}")
                
            except Exception as update_err:
                print(f"❌ ERROR: Could not update appeal_owner_id in Staging/History tables: {update_err}")
                print(traceback.format_exc())
                print("\n⚠️  CRITICAL: Appeal Owner ID assignment failed - data integrity risk!")
                print("⚠️  The Assignment Staging table was populated, but Owner IDs were not propagated to the main tables.")
                print("⚠️  Re-running may require checking the contents of the assignment staging table.")
                raise Exception(f"Appeal Owner ID update failed in Staging/History tables: {update_err}")

        except Exception as e:
            print("\n" + "="*80)
            print("❌ CRITICAL ERROR: Appeal assignment process failed")
            print("="*80)
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)
            
            from datetime import datetime
            now = datetime.now()
            current_time = now.strftime("%Y-%m-%d %H:%M:%S")
            print(" **************************** End time: {} ******************************".format(current_time))
            print("="*80)
            
            # Re-raise the exception to fail the DAG
            raise

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return 'success'


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env=None,compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    # Auto-detect environment from service account if not provided
    if env is None:
        env = get_environment_from_service_account()
    else:
        print(f"✓ Using provided environment: {env}")
    
    myProcessor=mac_appeals_queue_management(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
