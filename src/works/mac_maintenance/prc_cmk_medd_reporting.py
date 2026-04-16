
# +
### ==================================================
###
### Script Name: PRC CMK MEDD REPORTING
###
### Description: This job populates the data for MEDD REPORTING
###
### Version: 1.0
###
### Date: 22-May-2025
###
### Author: Abhishek Teli
###
### ==============================================


import os
import sys
import pyspark
from pyspark import SparkContext
sc = SparkContext.getOrCreate()

#import pandas as pd
#import numpy as np


import pandas as pd
pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth',5000)
pd.options.display.float_format = '{:.2f}'.format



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


class prc_cmk_medd_reporting(FDPAnalyzer):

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

    

            query = f"""

            insert into {my_dict["PREVIOUS DAY TABLE"]}
            with medd as
            (
                select distinct vcml.vcml_id as mac_list, vcml.customer_id as customer_id, medd.Client_Name as customer_name from 
                {my_dict["VCML REF"]} vcml
                join {my_dict["MEDD EGWP TBL"]} medd
                on vcml.customer_id = medd.Customer_ID
                and MPF ='Y'
                and vcml.rec_curr_ind ='Y' 
            ), 
            medd_price_updates as (
                select 
                medd.customer_id, medd.customer_name, lp.MACLIST,lp.GPI,lp.GPPC,lp.NDC_LABEL,lp.NDCPROD,lp.NDCPKG,
                FORMAT_DATE('%Y-%m-%d', PARSE_DATE('%Y%m%d', CONCAT('20',SUBSTR(lp.FROMDT, 2, 6) ))) as FROMDT,
                FORMAT_DATE('%Y-%m-%d', PARSE_DATE('%Y%m%d', CONCAT('20',SUBSTR(lp.THRUDT, 2, 6) ))) as THRUDT,
                CAST(CAST(lp.MACPRC AS FLOAT64) / 100000 as numeric) AS MACPRC,lp.create_datetime,'LP_Algorithm' as Type
                from {my_dict["LP RECOM HIST"]} lp 
                join medd
                on lp.MACLIST = medd.mac_list
                where lp.run_id IN(
                SELECT
                    DISTINCT run_id
                FROM
                    {my_dict["LP AUDIT LOG"]}
                WHERE
                    load_success='SUCCESS') 
                    AND date(lp.create_datetime) = current_date() -1 
                UNION all
                    select 
                medd.customer_id,medd.customer_name, cp.MACLIST,cp.GPI,cp.GPPC,cp.NDC_LABEL,cp.NDCPROD,cp.NDCPKG,
                FORMAT_DATE('%Y-%m-%d', PARSE_DATE('%Y%m%d', CONCAT('20',SUBSTR(cp.FROMDT, 2, 6) ))) as FROMDT,
                FORMAT_DATE('%Y-%m-%d', PARSE_DATE('%Y%m%d', CONCAT('20',SUBSTR(cp.THRUDT, 2, 6) ))) as THRUDT,
                CAST(CAST(cp.MACPRC AS FLOAT64) / 100000 as numeric) AS MACPRC,
                cp.create_datetime,'CP_Algorithm' as Type
                from {my_dict["CP RECOM HIST"]} cp 
                join medd
                on cp.MACLIST = medd.mac_list
                where cp.run_id IN(
                SELECT
                    DISTINCT run_id
                FROM
                    {my_dict["CP AUDIT LOG"]}
                WHERE
                    load_success='SUCCESS') 
                    AND date(cp.create_datetime) = current_date() -1
                UNION ALL
                select 
                medd.customer_id,medd.customer_name, mac.MACLIST,mac.GPI,mac.GPPC,mac.NDCLABEL as NDC_LABEL,mac.NDCPROD,mac.NDCPKG,
                FORMAT_DATE('%Y-%m-%d', PARSE_DATE('%Y%m%d', CONCAT('20',SUBSTR(mac.FROMDT, 2, 6) ))) as FROMDT,
                FORMAT_DATE('%Y-%m-%d', PARSE_DATE('%Y%m%d', CONCAT('20',SUBSTR(mac.THRUDT, 2, 6) ))) as THRUDT,
                CAST(CAST(mac.MACPRC AS FLOAT64) / 100000 as numeric) AS MACPRC,
                mac.create_datetime,mac.created_text_file_name as Type
                from {my_dict["OUTPUT TEXT HIST"]} mac
                join medd 
                on mac.maclist = medd.mac_list
                where  date(mac.create_datetime) = current_date() -1
            )

            , staging_prev as (
                select
                distinct  
                mpu.customer_id, mpu.customer_name, bmac.mac_list_id, bmac.mac_gpi_cd, bmac.mac_gppc_cd,
                bmac.drug_id,
                bmac.mac_cost_amt,
                lag(bmac.mac_cost_amt) over (partition by bmac.mac_list_id, bmac.mac_gpi_cd, bmac.mac_gppc_cd,bmac.drug_id order by bmac.load_date) as prev_mac_cost_amt,
                bmac.mac_cost_amt - lag(bmac.mac_cost_amt) over (partition by bmac.mac_list_id, bmac.mac_gpi_cd, bmac.mac_gppc_cd,bmac.drug_id order by bmac.load_date) as diff_mac_cost_amt_as_of_dt,
                case 
                when Type not in ('LP_Algorithm','CP_Algorithm') then mpu.Type
                    when  bmac.mac_cost_amt - lag(bmac.mac_cost_amt) over (partition by bmac.mac_list_id, bmac.mac_gpi_cd, bmac.mac_gppc_cd,bmac.drug_id order by bmac.load_date) > 0 then 'Increase'
                    when  bmac.mac_cost_amt - lag(bmac.mac_cost_amt) over (partition by bmac.mac_list_id, bmac.mac_gpi_cd, bmac.mac_gppc_cd,bmac.drug_id order by bmac.load_date) < 0 then 'Decrease'
                    when  bmac.mac_cost_amt - lag(bmac.mac_cost_amt) over (partition by bmac.mac_list_id, bmac.mac_gpi_cd, bmac.mac_gppc_cd,bmac.drug_id order by bmac.load_date) = 0 then 'No Change'
                    else 'need more research'
                end as price_change_status,
                mpu.Type,mpu.macprc, bmac.mac_eff_dt ,bmac.mac_exprn_dt , mpu.fromdt as new_eff_dt,bmac.load_date, mpu.create_datetime,
                row_number() over (partition by bmac.mac_list_id, bmac.mac_gpi_cd, bmac.mac_gppc_cd,bmac.drug_id order by bmac.load_date desc) as rownumber
                from {my_dict["BASE MAC SNAPSHOT"]} bmac
                right join medd_price_updates mpu
                on bmac.mac_list_id = mpu.maclist
                and bmac.mac_gpi_cd = mpu.gpi
                and bmac.mac_gppc_cd = mpu.gppc
                and bmac.drug_id = mpu.ndc_label||mpu.ndcprod||mpu.ndcpkg
                where (bmac.load_date = current_date() or bmac.load_date = current_date()-1) and bmac.rec_add_ts > (select max(last_read_bmac) from {my_dict["READ CNTRL TAB"]})
            ),
            unpivoted_prev as (
            select
            customer_id, customer_name, mac_list_id, mac_gpi_cd,  mac_gppc_cd, drug_id, mac_cost_amt,prev_mac_cost_amt,diff_mac_cost_amt_as_of_dt,Type, new_eff_dt as go_live_dt, price_change_status,load_date,
            count(*) as rna
            from staging_prev 
            where rownumber=1
            group by customer_id, customer_name,mac_list_id, mac_gpi_cd,  mac_gppc_cd,drug_id,mac_cost_amt, prev_mac_cost_amt,diff_mac_cost_amt_as_of_dt,Type, new_eff_dt,price_change_status, load_date
            )
            select *  from unpivoted_prev;

            """

            query_job = client.query(query).result()

            query = f"""
            insert into anbc-dev.fdl_gdp_ae_ent_enr_dev.medd_report_read_cntrl
            with bmac as(select max(bmac.rec_add_ts) as last_read_bmac from  {my_dict["BASE MAC SNAPSHOT"]} bmac)

            select last_read_bmac
            from bmac
            """
            query_job = client.query(query).result()
            
        except:
            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    #fdp_env.fdp_conf(tenantName=tenantName)
    myProcessor=prc_cmk_medd_reporting(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()