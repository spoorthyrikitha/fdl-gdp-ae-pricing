#!/usr/bin/env python
# coding: utf-8

# In[ ]:



### =============================================
###
### Script Name: truecost_type_3_mactru_price_insertion
###
### Version: 1.1
###
### Date: June 08,2025
###
### Author: Rahul Rajaram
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


import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())

# upe = UnifiedPricingEngine('caremark','truecost','imp_model','type3',cloning=False)

class price_insertion(FDPAnalyzer):   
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
            # upe.validate_object_parameters()
            # upe.set_query_parameters()
            client = bigquery.Client()
            print("**************************************************************************")
            pricing_table = self.my_dict["GMS ENR PRICING TABLE WR"]
            print(f"*****Emptying table {pricing_table} to insert new pricing records******** ")
            query = f"TRUNCATE TABLE {pricing_table};"
            print(query)
            query_job = client.query(query).result()
            # query = upe.generate_pricing_insert_query().format(**my_dict)
            query="""
 INSERT INTO
{GMS ENR PRICING TABLE WR}
(customer_id, chnl_ind, base_mac_list_id, brnd_scale_factor, gnrc_scale_factor, mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id,
mac_ndc_prod_cd, mac_ndc_pkg_cd, drug_id, base_brnd_unt_cost_amt, base_gnrc_unt_cost_amt, base_mac_eff_dt, base_mac_exprn_dt, vcml_brnd_unt_cost_amt,
vcml_gnrc_unt_cost_amt, vcml_mac_eff_dt, vcml_mac_exprn_dt, floor_amt, cap_amt, floor_eff_dt, floor_exprn_dt, brnd_price_ovrd_amt, gnrc_price_ovrd_amt,
price_ovrd_eff_dt, price_ovrd_exprn_dt, brnd_calc_amt, gnrc_calc_amt, mac_apeal_cd, brnd_unt_cost_amt, gnrc_unt_cost_amt, brnd_price_category,
gnrc_price_category, brnd_change_percent, gnrc_change_percent, final_mac_eff_dt, final_mac_exprn_dt, run_id, process_gid, medd_client_indicator,
create_datetime, created_text_file_name)

SELECT
temp.customer_id
, temp.chnl_ind
, temp.base_mac_list_id
, temp.brnd_scale_factor
, temp.gnrc_scale_factor
, temp.mac_list_id
, temp.mac_gpi_cd
, temp.mac_gppc_cd
, temp.mac_ndc_lblr_id
, temp.mac_ndc_prod_cd
, temp.mac_ndc_pkg_cd
, temp.drug_id
, temp.base_brnd_unt_cost_amt
, temp.base_gnrc_unt_cost_amt
, temp.base_mac_eff_dt
, temp.base_mac_exprn_dt
, temp.vcml_brnd_unt_cost_amt
, temp.vcml_gnrc_unt_cost_amt
, temp.vcml_mac_eff_dt
, temp.vcml_mac_exprn_dt
, temp.floor_amt
, temp.cap_amt
, temp.floor_eff_dt
, temp.floor_exprn_dt
, temp.brnd_price_ovrd_amt
, temp.gnrc_price_ovrd_amt
, temp.price_ovrd_eff_dt
, temp.price_ovrd_exprn_dt
, temp.brnd_calc_amt
, temp.gnrc_calc_amt
, cast( temp.mac_apeal_cd as string)
, temp.brnd_unt_cost_amt
, temp.gnrc_unt_cost_amt
, temp.brnd_price_category
, temp.gnrc_price_category
,NULL AS brnd_change_percent
, CASE
WHEN COALESCE(temp.vcml_gnrc_unt_cost_amt, 0) = 0 THEN 0
ELSE ((temp.gnrc_unt_cost_amt - temp.vcml_gnrc_unt_cost_amt) / temp.vcml_gnrc_unt_cost_amt) * 100
END AS gnrc_change_percent
, CASE
WHEN medd.CUSTOMER_ID IS NOT NULL
AND ((coalesce(temp.brnd_unt_cost_amt,0) > coalesce(temp.vcml_brnd_unt_cost_amt,0)) or (coalesce(temp.gnrc_unt_cost_amt,0) > coalesce(temp.vcml_gnrc_unt_cost_amt,0)))
AND mpf.medicare_gov_display_start >= Current_Date("America/Chicago") + 1
AND mpf.medicare_gov_display_start <> '2039-12-31'
THEN COALESCE(custom_date.inc_eff_dt, mpf.medicare_gov_display_start)
WHEN medd.CUSTOMER_ID IS NULL
      AND ((coalesce(temp.brnd_unt_cost_amt,0) > coalesce(temp.vcml_brnd_unt_cost_amt,0)) or (coalesce(temp.gnrc_unt_cost_amt,0) > coalesce(temp.vcml_gnrc_unt_cost_amt,0)))
    THEN COALESCE(custom_date.inc_eff_dt, Current_Date("America/Chicago") + 2)
    ELSE COALESCE(custom_date.dec_eff_dt, Current_Date("America/Chicago") + 2)
END AS final_mac_eff_dt
, COALESCE(temp.vcml_mac_exprn_dt, temp.base_mac_exprn_dt) AS final_mac_exprn_dt
, temp.run_id
, temp.process_gid
, CASE
WHEN medd.CUSTOMER_ID IS NOT NULL THEN 'Y'
ELSE 'N'
END AS medd_client_indicator
, CURRENT_TIMESTAMP() AS create_datetime
, 'TRUECOST_Work_Table_Option_3_New_VCML_04-10-2025.txt' AS created_text_file_name
FROM 

(
SELECT
src.Customer_ID AS customer_id
, src.CHNL_IND AS chnl_ind
, src.Base_MAC_List_ID_New AS base_mac_list_id
, NULL as brnd_scale_factor
, src.Scale_Factor_New as gnrc_scale_factor
, src.VCML_ID AS mac_list_id
, mac.MAC_GPI_CD AS mac_gpi_cd
, mac.MAC_GPPC_CD AS mac_gppc_cd
, mac.MAC_NDC_LBLR_ID AS mac_ndc_lblr_id
, mac.MAC_NDC_PROD_CD AS mac_ndc_prod_cd
, mac.MAC_NDC_PKG_CD AS mac_ndc_pkg_cd
, mac.DRUG_ID AS drug_id
, NULL as base_brnd_unt_cost_amt
, mac.mac_cost_amt AS base_gnrc_unt_cost_amt
, mac.MAC_EFF_DT AS base_mac_eff_dt
, mac.MAC_EXPRN_DT AS base_mac_exprn_dt
, NULL AS vcml_brnd_unt_cost_amt
, vcml_price.mac_cost_amt AS vcml_gnrc_unt_cost_amt
, vcml_price.MAC_EFF_DT AS vcml_mac_eff_dt
, vcml_price.MAC_EXPRN_DT AS vcml_mac_exprn_dt
, pr.floor_amt AS floor_amt
, pr.cap_amt AS cap_amt
, pr.rec_effective_date AS floor_eff_dt
, pr.rec_expiration_date AS floor_exprn_dt
, ovd.brnd_price_ovrd_amt as brnd_price_ovrd_amt
, ovd.gnrc_price_ovrd_amt AS gnrc_price_ovrd_amt
, ovd.Price_Ovrd_Eff_DT AS price_ovrd_eff_dt
, ovd.Price_Ovrd_exprn_DT AS price_ovrd_exprn_dt
, NULL as brnd_calc_amt
, coalesce(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.mac_cost_amt * src.Scale_Factor_New) as gnrc_calc_amt
, NULL as mac_apeal_cd
, NULL as brnd_unt_cost_amt
, CASE
WHEN coalesce(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.mac_cost_amt * src.Scale_Factor_New) = 0.00000 THEN 0.00000
WHEN pr.floor_amt > coalesce(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.mac_cost_amt * src.Scale_Factor_New) THEN pr.floor_amt
WHEN pr.cap_amt < coalesce(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.mac_cost_amt * src.Scale_Factor_New) THEN pr.cap_amt
ELSE coalesce(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.mac_cost_amt * src.Scale_Factor_New)
END as gnrc_unt_cost_amt
, NULL as brnd_price_category
, CASE
WHEN coalesce(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.mac_cost_amt * src.Scale_Factor_New) = 0.00000 THEN 'Base'
WHEN pr.floor_amt > coalesce(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.mac_cost_amt * src.Scale_Factor_New) THEN 'Floor'
WHEN pr.cap_amt < coalesce(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.mac_cost_amt * src.Scale_Factor_New) THEN 'Cap'
ELSE coalesce(pcd.pcd_gnrc_category, dp.gnrc_nwa_price_type, 'Base')
END as gnrc_price_category
, '' as run_id
, '' as process_gid
, src.Transaction_Type_CD 

FROM
{GMS ENR GER OPT VCML REFERENCE WRK} src

INNER JOIN
{FDM CNFV GER OPT BASE MAC LIST} mac
ON
mac.MAC_LIST_ID = src.Base_MAC_List_ID_New
AND mac.MAC_EXPRN_DT > Current_Date("America/Chicago")
AND mac.VALID_GPPC = 'Y'
AND mac.MAC_STUS_CD = 'A'
AND mac.curr_ind = 'Y'

LEFT JOIN
{FDM CNFV GER OPT BASE MAC LIST} vcml_price
ON
vcml_price.MAC_LIST_ID = src.VCML_ID
AND vcml_price.MAC_GPI_CD = mac.MAC_GPI_CD
AND vcml_price.MAC_GPPC_CD = mac.MAC_GPPC_CD
AND vcml_price.DRUG_ID = mac.DRUG_ID
AND vcml_price.MAC_EXPRN_DT > Current_Date("America/Chicago")
AND vcml_price.VALID_GPPC = 'Y'
AND vcml_price.MAC_STUS_CD = 'A'
AND vcml_price.curr_ind = 'Y'

LEFT JOIN
{FDM CNFV VW PRICE OVERRIDE MERGE} ovd
ON
ovd.VCML_ID = src.VCML_ID
AND ovd.MAC_GPI_CD = mac.MAC_GPI_CD
AND ovd.MAC_GPPC_CD = mac.MAC_GPPC_CD
AND ovd.DRUG_ID = mac.DRUG_ID
AND Current_Date("America/Chicago") BETWEEN ovd.Price_Ovrd_Eff_DT AND ovd.Price_Ovrd_exprn_DT

LEFT JOIN
{GMS ENR DRG FLOOR PRC} pr
ON
pr.vcml_id = src.VCML_ID
AND pr.mac_gpi_cd = mac.MAC_GPI_CD
AND pr.mac_gppc_cd = mac.MAC_GPPC_CD
AND pr.drug_id = mac.DRUG_ID
AND pr.rec_curr_ind = 'Y'
AND pr.rec_expiration_date = '2039-12-31'
AND pr.floor_amt <> 0.00000
AND Current_Date("America/Chicago") BETWEEN pr.rec_effective_date AND pr.rec_expiration_date

LEFT JOIN
{GMS ENRV PCD DRG PRC} pcd
ON
pcd.customer_id = src.customer_id
AND pcd.gpi = mac.mac_gpi_cd

LEFT JOIN
{GMS ENRV NWA DRG PRC} dp
ON
dp.gpi_cd = mac.mac_gpi_cd
and dp.drug_id = mac.drug_id -- al
WHERE
extract(date from src.Process_Date) = Current_Date("America/Chicago")
AND src.Rec_Curr_Ind = 'T'
AND src.Transaction_Type_CD = '1'
AND src.ETL_Processed_TimeStamp IS NULL
AND src.Clone_VCML IS NULL
AND src.VCML_ID like 'MAC%'
) temp

LEFT JOIN
{FDM CNRV GER OPT MEDD EGWP CLNT LIST} medd
ON
medd.Customer_ID = temp.Customer_ID
AND medd.MPF = 'Y'
AND medd.Rec_Curr_Ind = 'Y'
AND medd.Year = EXTRACT(YEAR FROM CURRENT_DATE("America/Chicago"))

LEFT JOIN (
SELECT
CAST(medicare_gov_display_start AS DATE) AS medicare_gov_display_start,
CAST(CODING_DEADLINE AS DATE) AS CODING_DEADLINE
FROM
{FDM CNRV PLAN FINDER CALENDAR}
WHERE
coding_deadline >= CURRENT_DATE("America/Chicago")
AND calendar_year = CAST(EXTRACT(YEAR FROM CURRENT_DATE("America/Chicago")) AS NUMERIC)
QUALIFY
ROW_NUMBER() OVER (PARTITION BY calendar_year ORDER BY coding_deadline) = 1
) mpf
ON
1 = 1
AND medicare_gov_display_start IS NOT NULL

LEFT JOIN
{GMS ENR PRC CUST EFF DATE} custom_date
ON
custom_date.customer_id = temp.customer_id
AND custom_date.transaction_type_cd = temp.transaction_type_cd
;

"""
            query=query.format(**my_dict)
            print(query)
            query_job = client.query(query)
            print("***************************************************************************")
            while query_job.state != 'DONE':
                query_job.reload()
            if query_job.num_dml_affected_rows == 0:
                print(f"No Active pricing records inserted into table {pricing_table}.So halting the process")
                return_from_main = f"No Active pricing records inserted into table {pricing_table}.So halting the process"
            else: 
                print("**********************************************************************")
                # query = upe.generate_pricing_deactivate_query().format(**my_dict)
                query="""
INSERT INTO {GMS ENR PRICING TABLE WR}
(customer_id, chnl_ind, base_mac_list_id, brnd_scale_factor, gnrc_scale_factor, mac_list_id, mac_gpi_cd, mac_gppc_cd,
mac_ndc_lblr_id, mac_ndc_prod_cd, mac_ndc_pkg_cd, drug_id, base_brnd_unt_cost_amt, base_gnrc_unt_cost_amt,
base_mac_eff_dt, base_mac_exprn_dt, vcml_brnd_unt_cost_amt, vcml_gnrc_unt_cost_amt, vcml_mac_eff_dt, vcml_mac_exprn_dt,
floor_amt, cap_amt, floor_eff_dt, floor_exprn_dt, brnd_price_ovrd_amt, gnrc_price_ovrd_amt, price_ovrd_eff_dt, price_ovrd_exprn_dt,
brnd_calc_amt, gnrc_calc_amt, mac_apeal_cd, final_mac_eff_dt, final_mac_exprn_dt,run_id, process_gid, medd_client_indicator, create_datetime, created_text_file_name, brnd_unt_cost_amt, gnrc_unt_cost_amt, brnd_price_category, gnrc_price_category,brnd_change_percent, gnrc_change_percent)
 
SELECT
src.Customer_ID AS customer_id,
src.CHNL_IND AS chnl_ind,
src.Base_MAC_List_ID_New AS base_mac_list_id,
NULL AS brnd_scale_factor,
src.Scale_Factor_New AS gnrc_scale_factor,
src.VCML_ID AS mac_list_id,
vcml_price.MAC_GPI_CD AS mac_gpi_cd,
vcml_price.MAC_GPPC_CD AS mac_gppc_cd,
vcml_price.MAC_NDC_LBLR_ID AS mac_ndc_lblr_id,
vcml_price.MAC_NDC_PROD_CD AS mac_ndc_prod_cd,
vcml_price.MAC_NDC_PKG_CD AS mac_ndc_pkg_cd,
vcml_price.DRUG_ID AS drug_id,
NULL AS base_brnd_unt_cost_amt,
mac.mac_cost_amt AS base_gnrc_unt_cost_amt,
mac.MAC_EFF_DT AS base_mac_eff_dt,
mac.MAC_EXPRN_DT AS base_mac_exprn_dt,
null AS vcml_brnd_unt_cost_amt,
vcml_price.mac_cost_amt AS vcml_gnrc_unt_cost_amt,
vcml_price.MAC_EFF_DT AS vcml_mac_eff_dt,
vcml_price.mac_exprn_dt AS vcml_mac_exprn_dt,
null as floor_amt,
null as cap_amt,
safe_cast(null as date) as floor_eff_dt,
safe_cast(null as date) as floor_exprn_dt,
null as brnd_price_ovrd_amt,
null as gnrc_price_ovrd_amt,
safe_cast(null as date) as price_ovrd_eff_dt,
safe_cast(null as date) as price_ovrd_exprn_dt,
null as brnd_calc_amt,
null as gnrc_calc_amt,
NULL AS mac_apeal_cd,
 
vcml_price.MAC_EFF_DT AS final_mac_eff_dt,
CASE WHEN vcml_price.MAC_EFF_DT > Current_Date("America/Chicago") + 2 THEN vcml_price.MAC_EFF_DT - 1
                        ELSE Current_Date("America/Chicago") + 1 END AS final_mac_exprn_dt,
'' as run_id,
'' as process_gid,
CASE WHEN medd.CUSTOMER_ID IS NOT NULL THEN 'Y' ELSE 'N' END AS medd_client_indicator,
CURRENT_TIMESTAMP() as create_datetime,
'TRUECOST_Work_Table_Option_1_Base_MAC_Change_04-15-2025.txt' AS created_text_file_name,
NULL AS brnd_unt_cost_amt,
vcml_price.mac_cost_amt AS gnrc_unt_cost_amt,
'Deactivate' AS brnd_price_category,
'Deactivate' AS gnrc_price_category,
null as brnd_change_percent,
null as gnrc_change_percent
 
 
FROM {GMS ENR GER OPT VCML REFERENCE WRK} src
 
INNER JOIN {FDM CNFV GER OPT BASE MAC LIST} vcml_price
ON  vcml_price.MAC_LIST_ID = src.VCML_ID
AND vcml_price.MAC_EXPRN_DT > Current_Date("America/Chicago")
AND vcml_price.VALID_GPPC = 'Y'
AND vcml_price.MAC_STUS_CD = 'A'
AND vcml_price.curr_ind = 'Y'
 
LEFT JOIN {FDM CNFV GER OPT BASE MAC LIST} mac
ON mac.MAC_LIST_ID = src.Base_MAC_List_ID_New
and mac.mac_gpi_cd = vcml_price.mac_gpi_cd
and mac.mac_gppc_cd = vcml_price.mac_gppc_cd
and mac.drug_id = vcml_price.drug_id
AND mac.MAC_EXPRN_DT > Current_Date("America/Chicago")
AND mac.VALID_GPPC = 'Y'
AND mac.MAC_STUS_CD = 'A'
AND mac.curr_ind = 'Y'
 
LEFT JOIN {FDM CNRV GER OPT MEDD EGWP CLNT LIST} medd
ON medd.Customer_ID = src.Customer_ID
AND medd.MPF = 'Y'
AND medd.Rec_Curr_Ind = 'Y'
AND medd.Year = CAST(EXTRACT(YEAR FROM CURRENT_DATE()) AS INTEGER)
 
LEFT JOIN {GMS ENR PRICING TABLE WR} pricing_table
ON  pricing_table.mac_list_id = src.VCML_ID
AND pricing_table.mac_gpi_cd  = vcml_price.MAC_GPI_CD
AND pricing_table.mac_gppc_cd = vcml_price.MAC_GPPC_CD
AND pricing_table.mac_ndc_lblr_id  = vcml_price.MAC_NDC_LBLR_ID
AND pricing_table.mac_ndc_prod_cd  = vcml_price.MAC_NDC_PROD_CD
AND pricing_table.mac_ndc_pkg_cd   = vcml_price.MAC_NDC_PKG_CD
 
 
WHERE extract(date from src.Process_Date) = Current_Date("America/Chicago")
AND src.Rec_Curr_Ind = 'T'
AND src.Transaction_Type_CD = '1'
AND src.ETL_Processed_TimeStamp IS NULL
AND src.Clone_VCML IS NULL
AND src.VCML_ID like 'MAC%' -- al
AND pricing_table.mac_list_id IS NULL -- al
 
 
;
"""
                query=query.format(**my_dict)
                print(query)
                query_job = client.query(query).result()
                print(query_job)
                print("***************************************************************************")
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
    myProcessor=price_insertion(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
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



