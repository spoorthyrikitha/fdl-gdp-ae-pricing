# ---
# jupyter:
#   jupytext:
#     text_representation:
#       extension: .py
#       format_name: light
#       format_version: '1.5'
#       jupytext_version: 1.16.2
#   kernelspec:
#     display_name: PySpark
#     language: python
#     name: pyspark
# ---

# +
### ==================================================
###
### Script Name: gms_mac_appeal_price_incr
###
### Description: This job populates the gms_mac_appeal_pricing table with price increases
###
###
### Version: 1.0
###
### Date: 09-Jul-2024
###
### Author: Hari Nagisetty
###
### ==============================================

# +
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
# -

# ## Step 1 - System package
# - These packages will be provided by the environment
# - These packages cannot be overwriten by customized packaging or dependency
# - The system will give error when we include these packages in libs.zip or dataprocessing.zip

# +
import os
import sys
from pyspark import SparkContext

sc = SparkContext.getOrCreate()

# import pandas as pd
# import numpy as np

# print(os.environ['HADOOP_HOME'])
# print(os.environ['SPARK_HOME'])
# print(os.environ['PYSPARK_SUBMIT_ARGS'])
# os.environ['PYTHONPATH']='/home/c109510/workStation/PyFrameWork/customModules:/usr/hdp/current/spark2-client/python/lib/py4j-0.10.4-src.zip:/usr/hdp/current/spark2-client/python/:'


import pyspark
import pandas as pd

pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth', 5000)
pd.options.display.float_format = '{:.2f}'.format

# -

# ## Step 2 - Activate Data Processing package
# - These packages are CVS developed reuseable coding modules
# - When developing with jupyter notebook, we need to make sure the package was included in ../dataprocessing
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit

# +
if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
    # print("**** Use zip dataprocessing.zip ****")
    # print(os.environ['PYTHONPATH'])
    # print("**** Use zip dependency ****")
else:
    os.chdir("/home/hari_nagisetty/workStation/PyFrameWork/development/src/works/mac_appeal")
    sys.path.insert(0, '../../dataprocessing')
    os.environ[
        'PYSPARK_SUBMIT_ARGS'] = "--master   yarn   --deploy-mode   client   --conf   spark.driver.memory=8g   --conf   spark.executor.extraClassPath=./   --conf   spark.port.maxRetries=100   --conf   spark.shuffle.service.enabled=true   --conf   spark.dynamicAllocation.minExecutors=10   --conf   spark.dynamicAllocation.initialExecutors=10   --conf   spark.dynamicAllocation.maxExecutors=100   --conf   spark.dynamicAllocation.executorIdleTimeout=400s   --conf   spark.dynamicAllocation.enabled=true   --name   PySpark-ETL-Template-Test   --executor-memory   8g   --executor-cores   8   --files   /home/c109510/workStation/Spark_Home/conf/hive-site.xml   --jars /home/user_uat/workStation/PyFrameWork/development/src/jars/snowflake-jdbc-3.13.2.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-snowflake_2.11-2.8.5-spark_2.3.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/terajdbc4.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-bigquery-latest.jar   pyspark-shell "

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
# spark.conf.set("spark.sql.crossJoin.enabled", "true")
# pd.reset_option('^display.', silent=True)
# -

# ## Step 3 - activate Conda environment package
# - These packages are third party packages we installed with pip install or conda install
# - To import third party packages, please make sure you include them into the libs directory with:
#     - pip install -r requirements_pip.txt -t /home/user_id/workStation/PyFrameWork/development/src/libs
# - When developing with jupyter notebook, we need to make sure the package was included in ../libs
# - When trying to run as spark-submit, please make sure to run:
#     - ../../make build
#     - This command will build the zip file and put into ../../dist
#     - Please refer to the deployment instruction in this documentation for spark-submit

# +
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

# -

# ## Step 4 - Activate global Configuration file
# - Development/Makefile will pick up the correct global configration file into conf.zip to deploy
# - Build & deploy => will use conf/sndbx => development environment
# - Release => will use the conf/prod => production environment

# +
if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
# print("**** Use zip conf.zip ****")
# print(os.environ['PYTHONPATH'])
# print("**** Use zip dependency ****")

else:
    sys.path.insert(0, '../../conf/sndbx')


#     print("**** Use local dependency - ../../conf/sndbx ****")
# -

# ## Step 5 - Local Function
# - This section holds the highly customized function for this specific project
# - If the function could be reused, please migrate the function into dataprocessing package

def DataFrameToHiveTBWithPartition(myWriteDB, myWriteTB, needToDrop, partition, tempViewDB, tempDumpDB):
    if (needToDrop == "Yes"):
        HiveDDL = pyOps.DataFrameToHiveDDL(myWriteDB, partition, tempViewDB, tempDumpDB, myWriteTB)
        # Do not need to recreate the table
        print(HiveDDL)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print("=============================Start to write to the table ==================================")
    myWriteDB.write.mode("Append").partitionBy(partition).format("HIVE").saveAsTable(myWriteTB)


def DataFrameToHiveTB(myWriteDB, myWriteTB, needToDrop, tempViewDB, tempDumpDB):
    if (needToDrop == "Yes"):
        HiveDDL = pyOps.DataFrameToHiveDDL(myWriteDB, "NoPartition", tempViewDB, tempDumpDB, myWriteTB)
        # Do not need to recreate the table
        print(HiveDDL)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + myWriteTB)
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)
    print("=============================Start to write to the table ==================================")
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

class populate_ger_opt_base_mac_lists(FDPAnalyzer):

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
            #       from google.cloud import bigquery
            #       if self.my_dict:
            # return_from_main=self.integration_process()
            print(self.my_dict)
            # print(self.my_dict["SFS SRC RD"])
            # print(self.my_dict["SFS CNF WR"])

            client = bigquery.Client()

            ## TODO: !! ADD IN INTEGRATION CODE PER TENANT REQUIREMENTS HERE !!
            ## Below is a templae query as a placeholder, not real code
            ## Please fill in with your integration process requirements

            query = f"""
truncate table {self.my_dict["ENR MAC APPEAL WR"]} ;
insert into {self.my_dict["ENR MAC APPEAL WR"]}
select a.* except (rnk,r) from 
(SELECT
  a.*,
  round(delta* post_qty,5) AS reimbursement_incr,
  current_Date AS load_date,
  rank() over(partition by clm_nbr order by rnk asc) as r
FROM (
  WITH
    xref_yearly AS (
    SELECT
      *
    FROM
      {self.my_dict["CNFV GMS GER OPT CLIENT G2 XREF YEARLY RO"]}
    WHERE
      (UPPER(clname) NOT LIKE '%SPECIALTY%'
        AND UPPER(clname) NOT LIKE '%LDD%') ),
    phmcy_clm AS (
    SELECT
      clm_nbr,
      clm_seq_nbr,
      dspns_unt_qty,
      clnt_bill_ingrd_Cost_Amt,
      phmcy_reim_ingrd_cost_amt,
      PHMCY_CHRG_BASIS_QLFR_CD,
      ORIG_PHMCY_PRC_SRC_CD,
      CLNT_CHRG_BASIS_QLFR_CD,
      day_sply_qty,
      fill_Dt,
      evnt_Dt,
      VNDR_AWP_UNT_PRICE_AMT,
      lvl3_acct_gid,
      phmcy_pty_gid,
      drug_prod_gid,
      adjd_brnd_gnrc_cd,
      clm_stus_Cd,
      last_paid_clm_Seq_nbr
    FROM
    {self.my_dict["CNFV V PHMCY CLM RO"]}
    WHERE
     fill_Dt >= '2024-01-01' 
     --and evnt_Dt > '2024-01-01'
      AND clm_seq_nbr= LAST_PAID_CLM_SEQ_NBR
      AND adjd_brnd_gnrc_cd = 'BRND'
  )
,

    MAC AS (
    SELECT
      *
    FROM (
      SELECT
        clm_nbr,
        clm_seq_nbr,
        dspns_unt_qty,
        clnt_bill_ingrd_Cost_Amt,
        phmcy_reim_ingrd_cost_amt,
        PHMCY_CHRG_BASIS_QLFR_CD,
        ORIG_PHMCY_PRC_SRC_CD,
        day_sply_qty,
        fill_Dt,
        evnt_Dt,
        VNDR_AWP_UNT_PRICE_AMT,
        lvl3_acct_gid,
        phmcy_pty_gid,
        drug_prod_gid,
        adjd_brnd_gnrc_cd,
        clm_stus_Cd,
        last_paid_clm_Seq_nbr,
        RANK() OVER(PARTITION BY clm_nbr ORDER BY clm_seq_nbr ASC) AS r
      FROM
        phmcy_clm
      WHERE
      PHMCY_CHRG_BASIS_QLFR_CD='MAC' 
      )
    WHERE
      r=1 )

      ,
    AWP AS (
    SELECT
      *
    FROM (
      SELECT
        a.*,
        RANK() OVER(PARTITION BY clm_nbr ORDER BY derived_cd ASC,r asc) AS rnk
      FROM (
        SELECT
          *
        FROM (
          SELECT
            clm_nbr,
            clm_seq_nbr,
            dspns_unt_qty,
            clnt_bill_ingrd_Cost_Amt,
            phmcy_reim_ingrd_cost_amt,
            case when PHMCY_CHRG_BASIS_QLFR_CD='AWP' then 1 
            when PHMCY_CHRG_BASIS_QLFR_CD='NADAC' then 2
            when PHMCY_CHRG_BASIS_QLFR_CD='MAC' then 3 else 4 end as derived_cd,
            PHMCY_CHRG_BASIS_QLFR_CD,
            ORIG_PHMCY_PRC_SRC_CD,
            day_sply_qty,
            fill_Dt,
            evnt_Dt,
            VNDR_AWP_UNT_PRICE_AMT,
            lvl3_acct_gid,
            phmcy_pty_gid,
            drug_prod_gid,
            adjd_brnd_gnrc_cd,
            clm_stus_Cd,
            last_paid_clm_Seq_nbr,
            RANK() OVER(PARTITION BY clm_nbr order by clm_seq_nbr asc
            ) AS r
          FROM
            phmcy_clm   ) ) a  where r>1)
  WHERE
     rnk=1 
      )

  SELECT
    a.*,
    COALESCE(((post_mac/post_qty)-(pre_mac/pre_qty)),0) AS delta
  FROM (
    SELECT
      DISTINCT customer_id,
      clname,
      cust.rnk,
      clnt.lvl1_acct_id AS carrier,
      clnt.lvl2_acct_id AS account,
      clnt.lvl3_acct_id AS grp,
      drg.drug_brnd_nm,
      drg.drug_ID,
      phmcy.ncpdp_prvdr_id AS ncpdp,
      clm.clm_nbr,
      drg.drug_id AS ndc11,
      CLM.day_sply_qty AS days_supply,
      clm.fill_Dt,
      clm.evnt_dt,
      clm.clm_stus_cd,
      clm.VNDR_AWP_UNT_PRICE_AMT*clm.DSPNS_UNT_QTY AS awp,
      gpi_cd,
      mac.phmcy_reim_ingrd_cost_amt AS post_mac,
      awp.phmcy_reim_ingrd_cost_amt AS pre_mac,
      mac.dspns_unt_qty AS post_qty,
      awp.dspns_unt_qty AS pre_qty,
      clm.PHMCY_CHRG_BASIS_QLFR_CD,
      clm.ORIG_PHMCY_PRC_SRC_CD,
      CASE
        WHEN clm.PHMCY_CHRG_BASIS_QLFR_CD LIKE 'MAC%' AND clm.ORIG_PHMCY_PRC_SRC_CD='M' THEN 'MAC'
        ELSE 'NONMAC'
    END
      AS MAC_APPEAL,
      case when clm.CLNT_CHRG_BASIS_QLFR_CD like 'MAC%' then 'MAC' else clm.CLNT_CHRG_BASIS_QLFR_CD end as clm_adj_ind,
            	CLNT.LVL0_ACCT_NM AS CARRIER_NM,
    CLNT.LVL3_ACCT_NM as Group_nm,
	phmcy.phmcy_nm
    FROM
{self.my_dict["CNFV V GOD PHMCY COST RO"]} a 
    INNER JOIN
      phmcy_clm clm
    ON
      CAST(a.RXS_RXC_NBR AS STRING) =clm.CLM_NBR
    INNER JOIN
      {self.my_dict["CNFV V CLNT ACCT DENORM RO"]}  clnt
    ON
      clm.lvl3_acct_gid=clnt.lvl3_acct_gid
    INNER JOIN
      {self.my_dict["CNFV V PHMCY DENORM RO"]} phmcy
    ON
      clm.phmcy_pty_gid =phmcy.phmcy_pty_gid
    INNER JOIN
     {self.my_dict["CNFV V DRUG DENORM RO"]} drg
    ON
      clm.drug_prod_gid =drg.drug_prod_gid
    LEFT JOIN
      mac mac
    ON
      mac.clm_nbr =clm.CLM_NBR
    LEFT JOIN
     awp awp
    ON
      awp.clm_nbr =clm.CLM_NBR
    LEFT JOIN ( (
        SELECT
          customer_id,
          clname,
          carrier_id,
          account_id,
          group_id,
          contract_eff_Dt,
          contract_exprn_dt,
          lob,rnk
        FROM (
          SELECT
            DISTINCT customer_id,
            clname,
            carrier_id,
            account_id,
            group_id,
            contract_eff_Dt,
            contract_exprn_dt,
            lob,rnk,
            RANK() OVER (PARTITION BY customer_id, carrier_id, account_id, group_id, contract_eff_Dt, contract_exprn_dt ORDER BY clname) AS r
          FROM (
            SELECT
              DISTINCT customer_id,
              clname,
              carrier AS carrier_id,
              account_ AS account_id,
              group_ AS group_id,
              unique_Row_id,
              contract_eff_Dt,
              contract_exprn_dt,
              'CAREMARK' AS lob,
              1 as rnk
            FROM
              xref_yearly
            WHERE
              carrier IS NOT NULL
              AND account_ IS NOT NULL
              AND group_ IS NOT NULL
            UNION DISTINCT
            SELECT
              DISTINCT customer_id,
              clname,
              carrier AS carrier_id,
              account_ AS account_id,
              group_ AS group_id,
              unique_Row_id,
              contract_eff_Dt,
              contract_exprn_dt,
              'CAREMARK' AS lob,
              2 as rnk
            FROM
              xref_yearly
            WHERE
              carrier IS NOT NULL
              AND account_ IS NOT NULL
              AND group_ IS NULL
            UNION DISTINCT
            SELECT
              DISTINCT customer_id,
              clname,
              carrier,
              account_,
              group_,
              unique_Row_id,
              contract_eff_Dt,
              contract_exprn_dt,
              'CAREMARK' AS lob,
              3 as rnk
            FROM
              xref_yearly
            WHERE
              carrier IS NOT NULL
              AND account_ IS NULL
              AND group_ IS NULL ))a
        WHERE
          r=1 )
      UNION DISTINCT (
           select customer_id,client,carrier_id,account_id,group_id,contract_eff_Dt,contract_exprn_dt,lob,rnk from(
        SELECT
          customer_id,
          client,
          carrier_id,
          account_id,
          group_id,
          cast('2024-01-01' as date) AS contract_eff_Dt,
          cast('2039-12-31' as date) AS contract_exprn_dt,
          'AETNA'AS lob,
          1 as rnk,
          rank() over(partition by carrier_id,account_id,group_id order by customer_id) as r
        FROM
          {self.my_dict["CNFV GMS AETNA CAG RO"]} )
          where r=1)
      UNION DISTINCT (
      select customer_id ,client,carrier_id,account_id,group_id,contract_eff_Dt,contract_exprn_dt,lob,rnk from (
        SELECT
          customer_id,
          customer_id_name AS client,
          carrier_id,
          account_id,
          group_id,
          cast('2024-01-01' as date) AS contract_eff_Dt,
          cast('2039-12-31'  as date) AS contract_exprn_dt,
          'ELEVANCE'AS lob,
          1 as rnk,
          rank() over(partition by carrier_id,account_id,group_id order by customer_id) as r
        FROM
          {self.my_dict["CNFV GMS GER OPT CAG RO"]} ) 
          where r=1)
          union Distinct (
          select customer_id ,client,carrier,account,grp,contract_eff_Dt,contract_exprn_dt,lob,rnk
  from
          (
               SELECT
          customer_id,
          customer_id_name AS client,
          trim(carrier_id) as carrier,
          trim(account_id) as account,
          trim(group_id) as grp,
          cast('2024-01-01' as date) AS contract_eff_Dt,
          cast('2039-12-31' as date) AS contract_exprn_dt,
          'ELEVANCE'AS lob,
          1 as rnk,
          rank() over(partition by trim(carrier_id),
          trim(account_id),
          trim(group_id)  order by customer_id) as r
        FROM
          {self.my_dict["CNFV V CAG FL RO"]} 


          )
          where r=1)
          )
          cust
    ON
      (CASE
          WHEN cust.carrier_id IS NOT NULL AND cust.account_id IS NOT NULL AND cust.group_id IS NOT NULL THEN CONCAT(cust.carrier_id,cust.account_id,cust.group_id)
          WHEN cust.carrier_id IS NOT NULL
        AND cust.account_id IS NOT NULL
        AND cust.group_id IS NULL THEN CONCAT(cust.carrier_id,cust.account_id)
          WHEN cust.carrier_id IS NOT NULL AND cust.account_id IS NULL AND cust.group_id IS NULL THEN cust.carrier_id
      END
        )= (CASE
          WHEN cust.carrier_id IS NOT NULL AND cust.account_id IS NOT NULL AND cust.group_id IS NOT NULL THEN CONCAT(clnt.lvl1_acct_id,clnt.lvl2_acct_id,clnt.lvl3_acct_id)
          WHEN cust.carrier_id IS NOT NULL
        AND cust.account_id IS NOT NULL
        AND cust.group_id IS NULL THEN CONCAT(clnt.lvl1_acct_id,clnt.lvl2_acct_id)
          WHEN cust.carrier_id IS NOT NULL AND cust.account_id IS NULL AND cust.group_id IS NULL THEN clnt.lvl1_acct_id
      END
        )
      AND clm.fill_dt BETWEEN cust.contract_eff_dt
      AND cust.contract_exprn_dt )a
     )a
WHERE
  clm_stus_Cd='P'
  AND PHMCY_CHRG_BASIS_QLFR_CD NOT IN ('AWP')
  AND carrier NOT IN ('1412','6500')
  AND customer_id NOT IN (
  SELECT
    DISTINCT customer_id_2024
  FROM
    {self.my_dict["CNFV GMS GER OPT MEDD LST RO"]}))a
    where r=1;
    
truncate table {self.my_dict["ENR MAC APPEAL REPORT WR"]} ;
insert into {self.my_dict["ENR MAC APPEAL REPORT WR"]}
select * except(r) from 
(select  
a.customer_id,
a.clname,
a.carrier,
a.account,
a.grp,
a.drug_brnd_nm,
a.drug_id,
a.ncpdp,
b.clm_nbr,
a.ndc11,
b.days_supply,
b.fill_dt,
a.fill_dt as src_clm_fill_dt,
b.evnt_dt,
b.clm_stus_cd,
a.gpi_cd,
a.post_mac,
a.pre_mac,
a.post_qty,
a.pre_qty,
a.mac_appeal,
a.delta,
a.reimbursement_incr,
a.clm_adj_ind,
a.clm_nbr as src_clm,
b.carrier_nm,
b.group_nm,
b.phmcy_nm,
rank() over(partition by b.clm_nbr order by a.fill_dt asc,clname) as r
 from   {self.my_dict["ENR MAC APPEAL RO"]} a
inner join
(
  select clm.clm_nbr,clm.clm_seq_nbr,
CLM.day_sply_qty AS days_supply,
  clnt.lvl1_acct_id AS carrier,
      clnt.lvl2_acct_id AS account,
      clnt.lvl3_acct_id AS grp,
      drg.drug_brnd_nm,
      drg.drug_ID,
      drg.drug_id AS ndc11,
      phmcy.ncpdp_prvdr_id AS ncpdp,clm.fill_Dt,
     evnt_dt,
clm_stus_cd,
	CLNT.LVL0_ACCT_NM AS CARRIER_NM,
    CLNT.LVL3_ACCT_NM as Group_nm,
	phmcy.phmcy_nm
   FROM
      {self.my_dict["CNFV V PHMCY CLM RO"]} clm
    INNER JOIN
      {self.my_dict["CNFV V CLNT ACCT DENORM RO"]}  clnt
    ON
      clm.lvl3_acct_gid=clnt.lvl3_acct_gid
    INNER JOIN
      {self.my_dict["CNFV V PHMCY DENORM RO"]} phmcy
    ON
      clm.phmcy_pty_gid =phmcy.phmcy_pty_gid
    INNER JOIN
        {self.my_dict["CNFV V DRUG DENORM RO"]} drg
    ON
      clm.drug_prod_gid =drg.drug_prod_gid

          WHERE
      fill_Dt > '2024-01-01'
      AND evnt_Dt > '2024-01-01'
      AND clm_seq_nbr= LAST_PAID_CLM_SEQ_NBR
      AND adjd_brnd_gnrc_cd = 'BRND'
      and clm_stus_cd='P'

) b
on a.carrier=b.carrier
and a.account=b.account
and a.grp=b.grp
and a.drug_id=b.drug_id
and a.ncpdp=b.ncpdp
where 
 delta>0
and b.fill_Dt between a.fill_dt and a.fill_Dt+90
and customer_id is not null
order by customer_id )
where r=1;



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


# +
# file_path_dtl='gs://fdm-data-pss-dev/gms_de/'.split(':')[1].split('/')[2]+"/"
# print(file_path_dtl)
# inpath='fdm-data-pss-dev/gms_de'
# outpath='fdm-data-pss-dev/gms_de_out'

# from google.cloud import storage

# storage_client = storage.Client()

# b1=inpath.split('/')[0]
# prefix='gms_de/test/'
# delimitor='/'
# destpath='gms_de_out/'

# source_bucket = storage_client.bucket(b1)
# blobs = storage_client.list_blobs(b1,prefix=prefix,delimiter=delimitor)
# blob_name='gms_de/test/2022_ABB SFS.xlsm'
# source_blob = source_bucket.blob(blob_name)

# destpath='gms_de_out/'+blob.name[::-1].split('/')[0][::-1]
# blob_copy = source_bucket.copy_blob(source_blob, source_bucket, destpath)
# source_blob.delete()
# from datetime import datetime
# import re
# print(re.sub('[- :.]','',str(datetime.now())))
#print('gs://fdm-data-pss-dev/gms_de/'.split(':')[1].split('/')[2] + "/")
#s1 = 'husodjfydaoaDjabaoas,'
#print(s1[:-1])
# import os
# print(os.env(python --version))
#import os

#print(os.system("python --version"))
#os.system("pip install gcsfs")


# -

# ### Step 8 - Edit the Function name to match Step 7

# ### Runnable Function
# - Action 1: Enable the following processing() function => when using build
#     - Disable processing calling => when using driver => otherwise it will run twice
# - Action 2: change class name
# - Action 3: be aware the projConfName will be different:
#         - when running on jupyter notebook: do not need package name = projConf_tempalte_deleteme
#         - when running with Driver: use package name = template.projConf_tempalte_deleteme
#         - When running through spark-submit = template.projConf_tempalte_deleteme


def processing(sysConfName='fdl_gdp_ae_env', projConfName='template.projConf_sampleDemo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'):
    myProcessor=populate_ger_opt_base_mac_lists(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier)
    myProcessor.processing()


# ### Step 9 - Test run on local within Jupyter notebook - To make sure the function works

# ### Run on local (Need to disable if doing spark-submit)
# - projConfName => should not have template prefix => projConfName='projConf_template_deleteme'
# - Need to be disabled when running as spark-submit


# ### Step 10 - Disable Step 9 and enable Step 10 to run spark-submit on integration_process_name.py

# ## Run as Spark-submit - Troubleshooting (Need to be disabled when run on jupter notebook or run with Driver)
# - Also need to disable when running through driver => otherwise it will run twice

# +
# To run as cluster = even run this file through spark-submit directly

# processing(sysConfName='fdp_env',projConfName='projConf_integration_process_name',tenantName='fdm',env='dev')
