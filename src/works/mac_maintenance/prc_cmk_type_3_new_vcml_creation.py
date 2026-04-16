
# +
### ==================================================
###
### Script Name: PRC CMK MEDD REPORTING
###
### Description: This job splits rxclaim files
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
from google.cloud import bigquery
sc = SparkContext.getOrCreate()

from gms_prc_process_runs import GMSProcessRuns 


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



import pyspark.sql.functions as F  
from pyspark.sql.types import *  
spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())


lob = 'caremark'
product = 'ger'
process_name = 'imp_model'
sub_process = 'type3'

sub_process_name = "Type_3"
prc_runs = GMSProcessRuns(lob, product, process_name, sub_process)
client = bigquery.Client()

def generate_pricing_insert_query(mydict):
    query = f"""
    DELETE FROM {mydict["GMS ENR PRICING TABLE WR"]} WHERE TRUE;
    INSERT INTO {mydict["GMS ENR PRICING TABLE WR"]}
    (customer_id, chnl_ind, base_mac_list_id, brnd_scale_factor, gnrc_scale_factor, mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id,
    mac_ndc_prod_cd, mac_ndc_pkg_cd, drug_id, base_brnd_unt_cost_amt, base_gnrc_unt_cost_amt, base_mac_eff_dt, base_mac_exprn_dt, vcml_brnd_unt_cost_amt,
    vcml_gnrc_unt_cost_amt, vcml_mac_eff_dt, vcml_mac_exprn_dt, floor_amt, cap_amt, floor_eff_dt, floor_exprn_dt, brnd_price_ovrd_amt, gnrc_price_ovrd_amt,
    price_ovrd_eff_dt, price_ovrd_exprn_dt, brnd_calc_amt, gnrc_calc_amt, mac_apeal_cd, brnd_unt_cost_amt, gnrc_unt_cost_amt, brnd_price_category,
    gnrc_price_category, brnd_change_percent, gnrc_change_percent, final_mac_eff_dt, final_mac_exprn_dt, medd_client_indicator, pricing_sent_flag, run_id,
    lob, product_name, process_gid, process_name, process_ts, created_text_file_name)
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
      , temp.mac_apeal_cd
      , temp.brnd_unt_cost_amt
      , temp.gnrc_unt_cost_amt
      , temp.brnd_price_category
      , temp.gnrc_price_category
      , NULL AS brnd_change_percent
      , CASE
          WHEN COALESCE(temp.vcml_gnrc_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
          ELSE ((temp.gnrc_unt_cost_amt - temp.vcml_gnrc_unt_cost_amt) / temp.vcml_gnrc_unt_cost_amt) * 100
        END AS gnrc_change_percent
      , CASE
          WHEN ((brnd_unt_cost_amt > vcml_brnd_unt_cost_amt) or (gnrc_unt_cost_amt > vcml_gnrc_unt_cost_amt)) 
            THEN COALESCE(custom_date.inc_eff_dt, temp.calc_eff_dt)
          ELSE COALESCE(custom_date.dec_eff_dt, temp.calc_eff_dt)
        END AS final_mac_eff_dt
      , COALESCE(temp.base_mac_exprn_dt, temp.vcml_mac_exprn_dt) AS final_mac_exprn_dt
      , CASE
          WHEN medd.CUSTOMER_ID IS NOT NULL THEN 'Y'
          ELSE 'N'
        END AS medd_client_indicator
      , temp.pricing_sent_flag
      , temp.run_id
      , temp.lob
      , temp.product_name
      , temp.process_gid
      , temp.process_name
      , CURRENT_TIMESTAMP() AS process_ts
      , 'GER_Work_Table_Option_3_New_VCML_Creation' || '_08-25-2025.txt' AS created_text_file_name
    FROM (
      SELECT *
        , calc.brnd_calc_amt as brnd_unt_cost_amt
        , CASE
            WHEN calc.gnrc_calc_amt = 0.00000 THEN 0.00000
            --WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN calc.gnrc_price_ovrd_amt
            WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt
            WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt
            ELSE calc.gnrc_calc_amt
          END as gnrc_unt_cost_amt
        , calc.brnd_calc_category as brnd_price_category
        , CASE
            WHEN calc.gnrc_calc_amt = 0.00000 THEN 'Base'
            --WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN 'Override'
            WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt_category
            WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt_category
            ELSE calc.gnrc_calc_category
          END as gnrc_price_category
      FROM (
        SELECT
          src.customer_id AS customer_id
          , src.chnl_ind AS chnl_ind
          , src.base_mac_list_id_new AS base_mac_list_id
          , NULL as brnd_scale_factor
          , cast(src.scale_factor_new as numeric) as gnrc_scale_factor
          , src.vcml_id AS mac_list_id
          , mac.mac_gpi_cd AS mac_gpi_cd
          , mac.mac_gppc_cd AS mac_gppc_cd
          , mac.mac_ndc_lblr_id AS mac_ndc_lblr_id
          , mac.mac_ndc_prod_cd AS mac_ndc_prod_cd
          , mac.mac_ndc_pkg_cd AS mac_ndc_pkg_cd
          , mac.drug_id AS drug_id
          , NULL as base_brnd_unt_cost_amt
          , mac.mac_cost_amt AS base_gnrc_unt_cost_amt
          , mac.mac_eff_dt AS base_mac_eff_dt
          , mac.mac_exprn_dt AS base_mac_exprn_dt
          , NULL AS vcml_brnd_unt_cost_amt
          , vcml_price.mac_cost_amt AS vcml_gnrc_unt_cost_amt
          , vcml_price.mac_eff_dt AS vcml_mac_eff_dt
          , vcml_price.mac_exprn_dt AS vcml_mac_exprn_dt
          , pr.floor_amt AS floor_amt
          , 'Floor' AS floor_amt_category
          , pr.cap_amt AS cap_amt
          , 'Cap' AS cap_amt_category
          , pr.rec_effective_date AS floor_eff_dt
          , pr.rec_expiration_date AS floor_exprn_dt
          , NULL as brnd_price_ovrd_amt
          , ovd.price_ovrd_amt AS gnrc_price_ovrd_amt
          , sfs.sfs_pricing as gnrc_sfs_pricing_amt
          , ovd.price_ovrd_eff_dt AS price_ovrd_eff_dt
          , ovd.price_ovrd_exprn_dt AS price_ovrd_exprn_dt
          , NULL as brnd_calc_amt
          , CAST(ROUND(COALESCE(sfs.sfs_pricing, (mac.mac_cost_amt * src.scale_factor_new)), 4) as numeric) as gnrc_calc_amt
          , CAST(NULL AS STRING) as brnd_calc_category
          , case when sfs.sfs_pricing is not null then 'SFS' else 'Base' end as gnrc_calc_category
          , 'Y' as mac_apeal_cd
          , mac.mac_eff_dt AS calc_eff_dt
          , mac.mac_exprn_dt AS calc_exprn_dt
          , 'IM-T3-20250825220333914559' AS run_id
          , 'Caremark' AS lob
          , 'GER' AS product_name
          , prcs.process_gid AS process_gid
          , 'New VCML Creation' AS process_name
          , '3' AS transaction_type_cd
          , 'Y' AS pricing_sent_flag

        FROM
          {mydict["GMS ENRV VCML REF WORK RO"]} src
        LEFT JOIN
          {mydict["GMS ENRV VCML REF RO"]} ref
        ON
          ref.vcml_id = src.vcml_id
          AND ref.rec_curr_ind = 'Y'
        INNER JOIN
          {mydict["GMS ENRV CURRENT PRICING RO"]} mac
        ON
          mac.mac_list_id = src.base_mac_list_id_new

          AND mac.mac_exprn_dt > Current_Date
          AND mac.valid_gppc = 'Y'
          AND mac.mac_stus_cd = 'A'
          AND mac.curr_ind = 'Y'
        LEFT JOIN
          {mydict["GMS ENRV CURRENT PRICING RO"]} vcml_price
        ON
          vcml_price.mac_list_id = src.vcml_id
          AND vcml_price.mac_gpi_cd = mac.mac_gpi_cd
          AND vcml_price.mac_gppc_cd = mac.mac_gppc_cd
          AND vcml_price.drug_id = mac.drug_id
          AND vcml_price.mac_exprn_dt > Current_Date
          AND vcml_price.valid_gppc = 'Y'
          AND vcml_price.mac_stus_cd = 'A'
          AND vcml_price.curr_ind = 'Y'

        LEFT JOIN
          {mydict["GMS ENRV OVERRIDE PRICING RO"]} ovd
        ON
          ovd.vcml_id = src.vcml_id
          AND ovd.mac_gpi_cd = mac.mac_gpi_cd
          AND ovd.mac_gppc_cd = mac.mac_gppc_cd
          AND ovd.drug_id = mac.drug_id
          -- AND ovd.rec_curr_ind = 'Y'
          AND Current_Date BETWEEN ovd.price_ovrd_eff_dt AND ovd.price_ovrd_exprn_dt
        LEFT JOIN
          {mydict["GMS ENRV FLOOR PRICING RO"]} pr
        ON
          pr.vcml_id = src.vcml_id
          AND pr.mac_gpi_cd = mac.mac_gpi_cd
          AND pr.mac_gppc_cd = mac.mac_gppc_cd
          AND pr.drug_id = mac.drug_id
          AND pr.rec_curr_ind = 'Y'
          AND pr.rec_expiration_date = '2039-12-31'
          AND pr.floor_amt <> 0.00000
          AND Current_Date BETWEEN pr.rec_effective_date AND pr.rec_expiration_date
        LEFT JOIN 
            {mydict["GMS ENR SFS PRICING RO"]} sfs
        ON 
            sfs.vcml_id = src.vcml_id
            AND sfs.mac_gpi_cd = mac.mac_gpi_cd
            AND sfs.mac_gppc_cd = mac.mac_gppc_cd
            AND sfs.mac_ndc_lblr_id = mac.mac_ndc_lblr_id
            AND sfs.mac_ndc_prod_cd = mac.mac_ndc_prod_cd
            AND sfs.mac_ndc_pkg_cd = mac.mac_ndc_pkg_cd
        
        INNER JOIN
      {mydict["GMS ENR PROCESS ID RO"]} prcs
    ON
      prcs.client_segment = 'Caremark'
      AND prcs.product = 'GER'
      AND prcs.process_name = 'IMP_MODEL'
      AND prcs.process_status = 'active'
      AND DATE(prcs.process_ts) = Current_Date
        WHERE extract(date from src.process_date) = current_date
          AND src.rec_curr_ind = 'Y'
          AND src.transaction_type_cd = '3'
          AND src.etl_processed_timestamp IS NULL
          AND src.clone_vcml IS NULL

        ) calc
      ) temp

    LEFT JOIN
      {mydict["GMS ENRV MEDD EGWP CLIENT LIST"]}  medd
    ON
      medd.customer_id = temp.customer_id
      AND medd.mpf = 'Y'
      AND medd.rec_curr_ind = 'Y'
      AND medd.calendar_year = EXTRACT(YEAR FROM DATE(DATETIME(CURRENT_TIMESTAMP(), "America/Chicago")))
    LEFT JOIN
      {mydict["GMS ENRV PRICING CUSTOM EFF DATE"]} custom_date
    ON
      custom_date.customer_id = temp.customer_id
      AND custom_date.transaction_type_cd = temp.transaction_type_cd
    ;
    
    """
    return query

def generate_sfs_pricing(mydict):
    query = f"""
    DELETE FROM {mydict["GMS ENR SFS PRICING WR"]} WHERE TRUE;
    INSERT INTO {mydict["GMS ENR SFS PRICING WR"]}
    -- as
    -----------GET DISTICT CAG DETAILS-----------------------------------------------------
    with xref_dlts as 
    (
    select distinct customer_id, carrier, account_, group_, contract_eff_dt, contract_exprn_dt 
    from {mydict["GMS ENRV CAG XREF RO"]}
    where current_date between Contract_Eff_Dt and Contract_Exprn_Dt
    ),

    ------------GET ALL THE DRUGS ON BASE MAC NEW AND ALSO GET THE AWP PRICE AND ATTACH TO NEW VCML--------------------------
    specialty_vcmls as (
    select 
      customer_id, 
      wrk.scale_factor_new, 
      vcml_id,
      mac_gpi_cd, 
      mac_gppc_cd, 
      mac_ndc_lblr_id, 
      mac_ndc_prod_cd, 
      mac_ndc_pkg_cd, 
      mac.drug_id, 
      gms_drug_price as AWP_Price,
      cast((mac_cost_amt * scale_factor_new) as numeric) as scaled_price
    FROM {mydict["GMS ENRV VCML REF WORK RO"]} wrk
    JOIN {mydict["GMS ENRV CURRENT PRICING RO"]} mac
    ON wrk.Base_MAC_List_ID_New = mac.MAC_LIST_ID
    left join {mydict["GMS ENRV NWA DRUG PRCS RO"]} awp_prices
    on mac.drug_id = awp_prices.drug_id and mac.mac_gpi_cd = awp_prices.gpi_cd and gms_drug_price_type = 'AWP'
    where wrk.Rec_Curr_Ind = 'Y'
    AND wrk.Transaction_Type_CD = '3'
    AND wrk.ETL_Processed_TimeStamp IS NULL
    AND wrk.Clone_VCML IS NULL
    AND mac.MAC_STUS_CD = 'A'
    AND mac.CURR_IND = 'Y'
    AND mac.VALID_GPPC = 'Y'
    AND mac.MAC_EXPRN_DT > Current_Date
    AND date(wrk.process_date) = current_date
    AND lower(chnl_ind) = 'specialty'


    --AND sfs_ovrd_ind = 'Y' 
    ),


    -------------------GET DISC RATE FOR ALL THE DRUGS CURRENTLY ( WILL BE CHANGED TO PULL ONLY ON FAF PROVIDED BY AMI) -----------------------

    spclty_disc_rates as (
    select distinct spclty_fee.drug_brnd_nm, customer_id, disc_rate, spclty_hist.spclt_ndc_cd, spclty_hist.spclt_gpi_cd, FAF_ID_SPCLT, MAC
    from {mydict["'GMS ENRV SPCLT FEE SCH RO'"]} spclty_fee
    join xref_dlts xref 
    on spclty_fee.LVL1_ACCT_ID = xref.Carrier
    join {mydict["GMS ENRV SPCLT HIST RO"]} spclty_hist
    on spclty_fee.DRUG_BRND_NM = spclty_hist.UNDERWRITING_DRUG_NM 
    join {mydict["GMS ENRV SPCLT EOS RO"]} b
    on b.faf_id = FAF_ID_SPCLT and b.carrier = LVL1_ACCT_ID
    join {mydict["GMS ENRV SPCLT FAF RO"]} c
    on c.faf_id = FAF_ID_SPCLT and TRIM(UPPER(FAF_STATUS)) ='IMPLEMENTED'	
    where current_date between spclty_fee.eff_dt and spclty_fee.exprn_dt 
    and spclty_fee.drug_prod_gid is not null 
    and mac = 'TRUE' and spclty_hist.curr_ind = 'Y' and disc_rate not like '0.0' 

    ),

    --------------------------------GET GPI LEVEL Disc Rate---------------------------------------------------------

    gpi_disc_rate as (
    select customer_id, faf_id_spclt, spclt_gpi_cd, max(disc_rate) as disc_rate
    from spclty_disc_rates
    group by customer_id, faf_id_spclt, spclt_gpi_cd
    )

    -------------------------------CALCULATE THE SFS PRICING FOR THE DRUGS ----------------------------------------------------------------------------
    Select *
     from (
    select distinct a.customer_id, a.vcml_id, a.mac_gpi_cd, a.mac_gppc_cd, a.mac_ndc_lblr_id, a.mac_ndc_prod_cd, a.mac_ndc_pkg_cd, disc_rate, awp_price, 
    case 
      when awp_price is not null then awp_price * (1 - cast(coalesce(c.ovrd_disc_rate, disc_rate) as numeric)) 
      else null
    end as sfs_pricing, a.scaled_price, coalesce(awp_price * (1 - cast(disc_rate as numeric)), a.scaled_price) as final_price
    from specialty_vcmls a
    left join spclty_disc_rates b
    on a.drug_id = b.spclt_ndc_cd and a.mac_gpi_cd = b.spclt_gpi_cd and a.customer_id = b.customer_id
    left join `anbc-dev.fdl_ent_cnfv_dev.prc_cmk_drug_sfs_ovrd_rates` c
    on a.vcml_id = c.vcml_id and a.mac_gpi_cd =c.mac_gpi_cd and a.mac_gppc_cd = c.mac_gppc_cd and a.drug_id = c.drug_id
    where a.drug_id not like '%*%' 

    union distinct 

    select distinct a.customer_id, a.vcml_id, a.mac_gpi_cd, a.mac_gppc_cd, a.mac_ndc_lblr_id, a.mac_ndc_prod_cd, a.mac_ndc_pkg_cd, disc_rate, awp_price, 
    case 
      when awp_price is not null  then awp_price * (1 - cast(coalesce(c.ovrd_disc_rate, disc_rate) as numeric)) 
      else null 
    end as sfs_pricing, a.scaled_price, coalesce(awp_price * (1 - cast(disc_rate as numeric)), a.scaled_price) as final_price
    from specialty_vcmls a
    left join gpi_disc_rate b
    on a.mac_gpi_cd = b.spclt_gpi_cd and a.customer_id = b.customer_id
    left join `anbc-dev.fdl_ent_cnfv_dev.prc_cmk_drug_sfs_ovrd_rates` c
    on a.vcml_id = c.vcml_id and a.mac_gpi_cd =c.mac_gpi_cd and a.mac_gppc_cd = c.mac_gppc_cd and a.drug_id = c.drug_id
    where a.drug_id like '%*%'
    )
    """
    
    return query

class prc_cmk_type_3_new_vcml_creation(FDPAnalyzer):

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

            mydict = self.my_dict

            prc_runs.load_audit_prcs(f"{sub_process_name}_SFS_PRICING_INSERT", mydict)
            query = generate_sfs_pricing(mydict)
            print(query)
            results = client.query(query).result()
            prc_runs.update_audit_prcs(f"{sub_process_name}_SFS_PRICING_INSERT", mydict)

            prc_runs.load_audit_prcs(f"{sub_process_name}_PRICING_INSERT", mydict)
            query = generate_pricing_insert_query(mydict)
            print(query)
            results = client.query(query).result()
            prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_INSERT", mydict)

            prc_runs.load_audit_prcs(f"{sub_process_name}_PRICING_HIST", mydict)
            prc_runs.algo_trigger_process(f"{sub_process_name}_PRICING_HIST", "pricing_history", mydict)
            prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_HIST", mydict)


        except Exception as e:

            prc_runs.update_audit_prcs(f"{sub_process_name}_PRICING_INSERT", mydict, e)

            print(traceback.format_exc())
            return_from_main = re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(" **************************** End time: {} ******************************".format(current_time))
        return return_from_main


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo',tenantName='fdl-gdp-ae',env='dev',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    myProcessor=prc_cmk_type_3_new_vcml_creation(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()
