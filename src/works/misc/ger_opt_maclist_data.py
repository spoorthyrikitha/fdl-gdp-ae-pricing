#!/usr/bin/env python
# coding: utf-8



### =============================================
###
### Script Name: ger_opt_maclist_data
###
### Description:
###
### Version: 1.0
###
### Date: May 19,2025
###
### Author: Hrishikesh Sanjay Pawar
###
### ==============================================


# ## Step 1 - System package
# - These packages will be provided by the environment
# - These packages cannot be overwriten by customized packaging or dependency
# - The system will give error when we include these packages in libs.zip or cvsPySpark.zip



import os
import sys
import pyspark
import logging
from datetime import datetime, timedelta, timezone
import math
import zipfile
from pyspark import SparkContext
sc = SparkContext.getOrCreate()

#import pandas as pd
#import numpy as np

#print(os.environ['HADOOP_HOME'])
#print(os.environ['SPARK_HOME'])
#print(os.environ['PYSPARK_SUBMIT_ARGS'])
#os.environ['PYTHONPATH']='/home/c109510/workStation/PyFrameWork/customModules:/usr/hdp/current/spark2-client/python/lib/py4j-0.10.4-src.zip:/usr/hdp/current/spark2-client/python/:'


from openpyxl import load_workbook
from openpyxl.worksheet.worksheet import Worksheet
from openpyxl.utils import get_column_letter
from openpyxl.styles import Alignment
from openpyxl.styles import Font
from openpyxl.drawing.image import Image
from io import BytesIO
import pandas as pd
import argparse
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
    #print("**** Use zip dataprocessing.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")
else:
    os.chdir("/home/hrishikesh_pawar/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/algo")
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
import pyspark.sql.functions as F  
from pyspark.sql.types import *  
from google.api_core.exceptions import BadRequest
#spaceDeleteUDF = F.udf(lambda s: s.replace(" ", ""), StringType())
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
    sys.path.insert(0, '../../libs')
#     print("**** Use local dependency - ../../libs ****")

if os.path.exists('works.zip'):
    sc.addPyFile("works.zip")
    sys.path.insert(0, 'works.zip')
#     print("**** Use zip works.zip ****")
#     print(os.environ['PYTHONPATH'])
#     print("**** Use zip dependency ****")
    


# ## Step 4 - Activate global Configuration file
# - development/Makefile will pick up the correct global configration file into conf.zip to deploy
# - build & deploy => will use conf/sndbx => development environment
# - release => will use the conf/prod => production environment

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

class ger_opt_maclist_data(FDPAnalyzer):
   
    def processData(self,my_dict):     
        self.jobTracker.insert( "processData", "initiated" , "Customized ProcessData()"  )
        print ("***************************************************")
        print ("***************************************************")
        print ("***************************************************")
        print ("***************************************************")
        print ("frw_000_job_template_v5 processData ....")        
        print ( "Target DB info:{} ".format(self.sysConf.targetDB))
        print ( "Project Sql info:{} ".format(self.projConf.sql))
        print ( "Project Sql info:{} ".format(self.projConf.projString))
        print ( "classname info:{} ".format(self.__class__.__name__))
        print ("***************************************************")
        print ("***************************************************")
        print ("***************************************************")
        print ("***************************************************")

        print("job_linage_run_id",self.job_linage_run_id)
        
        report_id = ''
        
        report_id = self.job_linage_run_id

        # # Create the argument parser
        # parser = argparse.ArgumentParser(description="Process MACLIST data.")

        # # Add arguments
        # parser.add_argument("--job_linage_run_id", type=str, help="Report ID")

        # # Parse the arguments
        # args = parser.parse_args()

        # # Extract the report_id
        # report_id = args.report_id
        # print(f"Report ID: {report_id}")


        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")  
        print( " **************************** Start time: {} ******************************".format(current_time))
        return_from_main='success'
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

            try:
                logging.info("**********************************************************************************************")
                logging.info(f"""Getting report_id""")
                #report_id_query = f"""select report_id from `{self.my_dict['MACLIST PARAMS WR']}` where report_id is not null order by report_id desc limit 1;""" 
                #report_id = client.query(report_id_query).result().to_dataframe().iloc[0]['report_id']
                
                print("Latest Report ID:", report_id)
            
            except BadRequest as e:
                print(f"""Query to get report_ID, Error: {str(e)}!!!\n""")                

            try:
                logging.info("**********************************************************************************************")
                logging.info(f"""Inserting record in table maclist_report_audit_log""")
                
                # maclist_report_audit_log
                query = f"""
                        INSERT INTO `{self.my_dict['MAC RPT AUDIT LOG WR']}`
                        VALUES ('{report_id}','In Progress', current_timestamp());
                        """
                
                results = client.query(query).result()
                
            except BadRequest as e:
                logging.error(f"""INSERT QUERY FAILED FOR maclist_report_audit_log RECORDS. HALTING PROCESS DUE TO {str(e)}!!!""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "INSERT QUERY FAILED FOR maclist_report_audit_log RECORDS!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise

            


            try:
                logging.info("**********************************************************************************************")
                logging.info(f"""Truncating intermediate tables""")

                query = f"""truncate table `{self.my_dict['MAC RPT RXC HIST WR']}`;"""
                results = client.query(query).result()

                query = f"""truncate table `{self.my_dict['MAC RPT TAB CURR1 WR']}`;"""
                results = client.query(query).result()

                query = f"""truncate table `{self.my_dict['MAC RPT TAB CURR2 WR']}`;"""
                results = client.query(query).result()

                query = f"""truncate table `{self.my_dict['MAC RPT TAB CURR WR']}`;"""
                results = client.query(query).result()

                query = f"""truncate table `{self.my_dict['MAC RPT MACLIST WR']}`;"""
                results = client.query(query).result()


            except BadRequest as e:
                logging.error(f"""TRUNCATE QUERY FAILED FOR ONE OF THE TABLES. HALTING PROCESS DUE TO {str(e)}!!!""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "TRUNCATE QUERY FAILED FOR ONE OF THE TABLES!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise
            
            try:
                logging.info("**********************************************************************************************")
                logging.info(f"""Inserting records in table rxclaim_history_maclist2_prep1""")
                
                
                # rxclaim_history_maclist2_prep1
                query = f"""
                        insert into `{self.my_dict['MAC RPT RXC HIST WR']}`
                        select
                                p.report_id as report_id,
                                a.MAC_LIST_ID as MACLIST,
                                a.MAC_GPI_CD AS GPI,
                                a.MAC_GPPC_CD as GPPC, 
                                a.MAC_NDC_LBLR_ID as NDCLABEL,
                                a.MAC_NDC_PROD_CD as NDCPROD,
                                a.MAC_NDC_PKG_CD as NDCPKG, 
                                a.MAC_STUS_CD as STATUS,
                            a.MAC_EFF_DT as FROMDATE,
                                a.MAC_EXPRN_DT as THRUDATE,
                                a.MAC_COST_AMT as MACPRC,
                                (trim(a.MAC_NDC_LBLR_ID)||trim(a.MAC_NDC_PROD_CD)||a.MAC_NDC_PKG_CD) as NDC11,
                                case when a.MAC_EFF_DT < p.start_date then p.start_date else a.MAC_EFF_DT end as EFFDATE,
                                case when a.MAC_EXPRN_DT > p.end_date then p.end_date else a.MAC_EXPRN_DT end as TERMDATE,
                                a.SRC_ADD_DT,
                                b.GPI_NAME
                        FROM	`{self.my_dict['DRUG MAC HIST RO']}` a
                            left join (select GPI_CD, max(GPI_NM) as GPI_NAME
                                        from `{self.my_dict['DRUG HIST RO']}` b
                                        group by GPI_CD) as b
                            on a.MAC_GPI_CD = b.GPI_CD
                            inner join (select * from `{self.my_dict['MACLIST PARAMS WR']}` 
                            where report_id = '{report_id}') p
                            on a.mac_list_id in UNNEST(SPLIT(p.maclist_id, ','))
                        WHERE a.MAC_STUS_CD = 'A'	
                        and  MAC_EFF_DT <= p.end_date and MAC_EXPRN_DT >= p.start_date
                        -- and  MAC_EFF_DT >= p.start_date and MAC_EXPRN_DT <= p.end_date
                        ;
                        """
                
                print(query)
                results = client.query(query).result()
                print(results)
                
            except BadRequest as e:
                logging.error(f"""INSERT QUERY FAILED FOR rxclaim_history_maclist2_prep1 RECORDS. HALTING PROCESS DUE TO {str(e)}!!!""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "INSERT QUERY FAILED FOR rxclaim_history_maclist2_prep1 RECORDS!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise

            # try:
            #     logging.info("**********************************************************************************************")
            #     logging.info(f"""Inserting records in table rxclaim_currmac_maclist2""")
                
                
            #     # rxclaim_currmac_maclist2
            #     query = f"""
            #             INSERT INTO `anbc-dev.fdl_gdp_ae_ent_stg_dev.rxclaim_currmac_maclist2`
            #             (select 
            #                     p.report_id as report_id,
            #                     MACLIST,
            #                     GPI,
            #                     GPPC, 
            #                     NDCLABEL,
            #                     NDCPROD,
            #                     NDCPKG,
            #                     STATUS,
            #                     FROMDATE as FROMDATE,
            #                     THRUDATE as THRUDATE,
            #                     MACPRC,
            #                     NDC11,
            #                     EFFDATE,
            #                 TERMDATE,
            #                     GPI_NAME
            #             FROM	`{self.my_dict['MAC RPT RXC HIST WR']}` m
            #             inner join 
            #             (select * from `{self.my_dict['MACLIST PARAMS WR']}`
            #             order by report_id desc limit 1) p
            #             on 1=1
            #             WHERE maclist in UNNEST(SPLIT(p.maclist_id, ','))
            #             and  EFFDATE <= p.end_date and TERMDATE >= p.start_date
            #             ORDER BY MACLIST, GPI
            #             );
            #             """
                
            #     print(query)
            #     results = client.query(query).result()
            #     print(results)
                
            # except BadRequest as e:
            #     logging.error(f"""INSERT QUERY FAILED FOR rxclaim_currmac_maclist2 RECORDS. HALTING PROCESS DUE TO {str(e)}!!!""")
            #     error_msg =  re.sub('[\W_]+', ' ', str(e))
            #     query = f"""
            #         INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
            #         VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "INSERT QUERY FAILED FOR rxclaim_currmac_maclist2 RECORDS!!", '{error_msg}', current_timestamp())
            #     """
            #     try: 
            #         query_job = client.query(query).result()
            #     except Exception as e:
            #         logging.error(f"""Failed to log error due to {str(e)}""")
            #     raise
            

            try:
                logging.info("**********************************************************************************************")
                logging.info(f"""Inserting records in table both_tables_curr1""")

                # both_tables_curr1
                query = f"""
                        INSERT INTO `{self.my_dict['MAC RPT TAB CURR1 WR']}`
                        select
                                a.* except(SRC_ADD_DT),
                                cast(b.DRUG_ID as string) as PROD_ID
                            from 
                                `{self.my_dict['MAC RPT RXC HIST RO']}` a 
                            LEFT join
                                {self.my_dict['DRUG DENORM RO']} b
                            on a.GPI = b.GPI_CD and a.NDC11 = b.DRUG_ID
                            WHERE a.GPPC = b.GNRC_DRUG_PKG_CD;
                        """
                
                print(query)
                results = client.query(query).result()
                print(results)
                
            except BadRequest as e:
                logging.error(f"""INSERT QUERY FAILED FOR both_tables_curr1 RECORDS. HALTING PROCESS DUE TO {str(e)}!!!""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "INSERT QUERY FAILED FOR both_tables_curr1 RECORDS!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise


            try:
                logging.info("**********************************************************************************************")
                logging.info(f"""Inserting records in table both_tables_curr2""")

                # both_tables_curr2
                query = f"""
                        INSERT INTO `{self.my_dict['MAC RPT TAB CURR2 WR']}`
                        select
                            a.* except(SRC_ADD_DT),
                            cast(b.DRUG_ID as string) as PROD_ID
                        from 
                            `{self.my_dict['MAC RPT RXC HIST RO']}` a LEFT join
                            {self.my_dict['DRUG DENORM RO']} b
                        on a.GPI = b.GPI_CD and a.NDC11 = b.DRUG_ID
                        WHERE a.NDC11 = '***********';  
                        """
                
                print(query)
                results = client.query(query).result()
                print(results)
                
            except BadRequest as e:
                logging.error(f"""INSERT QUERY FAILED FOR both_tables_curr2 RECORDS. HALTING PROCESS DUE TO {str(e)}!!!""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "INSERT QUERY FAILED FOR both_tables_curr2 RECORDS!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise

            
            try:
                logging.info("**********************************************************************************************")
                logging.info(f"""Inserting records in table both_tables_curr""")

                # both_tables_curr
                query = f"""
                         INSERT INTO `{self.my_dict['MAC RPT TAB CURR WR']}`
                        select *
                        from `{self.my_dict['MAC RPT TAB CURR1 RO']}`
                        union all
                        select *
                        from `{self.my_dict['MAC RPT TAB CURR2 RO']}`
                        ;
                                                """
                
                print(query)
                results = client.query(query).result()
                print(results)
                
            except BadRequest as e:
                logging.error(f"""INSERT QUERY FAILED FOR both_tables_curr RECORDS. HALTING PROCESS DUE TO {str(e)}!!!""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "INSERT QUERY FAILED FOR both_tables_curr RECORDS!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise


            try:
                logging.info("**********************************************************************************************")
                logging.info(f"""Inserting records in table MAClist1""")

                # MAClist1
                query = f"""
                        INSERT INTO `{self.my_dict['MAC RPT MACLIST WR']}`
                        select 
                            report_id,
                            MACLIST, 
                            gpi as MACGPI,
                            (CASE WHEN substr(gpi_name,1,1) = "*"  THEN substr(gpi_name,2,59) ELSE gpi_name END) as gpi_name,
                            MACPrc as mac,
                            (trim(NDCLabel)||trim(NDCProd)||NDCPkg) as NDC11,
                            effdate, 
                            termdate
                        from
                            `{self.my_dict['MAC RPT TAB CURR RO']}` 
                        /*To pull everything including zero priced NDCs, uncomment entire section below*/
                        where 						 
                            /*MACPrc = 0 and 			/*<-----comment out to exclude zero price NDCs*/
                            /*MACList=&MACname.			/*<-----comment out to exclude zero price NDCs*/
                            /*or        				/*<-----comment out to exclude zero price NDCs*/
                            MACPrc <> 0 		
                            /*UPPER(MACLIST) = ''*/
                        order by NDC11;"""
                
                print(query)
                results = client.query(query).result()
                print(results)
                
            except BadRequest as e:
                logging.error(f"""INSERT QUERY FAILED FOR MAClist1 RECORDS. HALTING PROCESS DUE TO {str(e)}!!!""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "INSERT QUERY FAILED FOR MAClist1 RECORDS!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise


            
            try:
                logging.info("**********************************************************************************************")
                logging.info(f"""Inserting records in table MAClist_Final""")

                # MAClist_Final
                query = f"""
                        INSERT INTO `{self.my_dict['MAC RPT MACLIST FINAL WR']}`
                        select 
                            report_id,
                            MACLIST, 
                                MACGPI, 
                                GPI_NAME, 
                                MAC,
                                case when NDC11 = '***********' then 'All'
                            else ndc11 end as NDC,
                                EFFDATE,
                                TERMDATE,
                            round(mac * 1,5) as macprc,
                            case when ndc11 = '***********' then 'N' else 'Y' end as NDC_Exception
                        from
                            `{self.my_dict['MAC RPT MACLIST RO']}` ;
                                                """
                
                print(query)
                results = client.query(query).result()
                print(results)
                
            except BadRequest as e:
                logging.error(f"""INSERT QUERY FAILED FOR MAClist_Final RECORDS. HALTING PROCESS DUE TO {str(e)}!!!""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "INSERT QUERY FAILED FOR MAClist_Final RECORDS!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise


            # Starting excel report generation

            main_query = f"""SELECT
                            maclist,
                            chnl_ind,
                            macgpi AS GPI,
                            gpi_name AS Drug_Name,
                            cast(mac as string) AS MAC,
                            NDC_Exception,
                            NDC,
                            replace(cast(EFFDATE as string),'-','') as Drug_Eff_Date,
                            replace(cast(TERMDATE as string),'-','') AS Drug_Term_Date
                            FROM
                            `{self.my_dict['MAC RPT MACLIST FINAL RO']}` m
                            left join
                            `{self.my_dict['GER OPT VCML REFERENCE RO']}` v
                            on v.vcml_id = m.maclist
                            where report_id = '{report_id}'
                            and v.rec_curr_ind = 'Y';"""
            
            try:
                    df = client.query(main_query).to_dataframe()
                    print("main_query executed.")
            
            except BadRequest as e:
                print(f"""Query to get maclist data, Error: {str(e)}!!!\n""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "ERROR IN Query to get maclist data!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise
                
            print("main_query executed successfully.")

            reference_query = f"""select DISTINCT m.maclist,
                                chnl_ind,
                                start_date as rec_effective_date,
                                end_date as rec_expiration_date,
                                network as network_id, 
                                network_desc,
                                carriers
                                FROM
                                `{self.my_dict['MAC RPT MACLIST FINAL RO']}` m
                                left join (
                                SELECT
                                    *
                                FROM
                                    `{self.my_dict['MACLIST PARAMS WR']}`
                                WHERE
                                    report_id = '{report_id}') r
                                ON m.report_id = r.report_id
                                left join

                                (select maclist,
                                network,
                                network_desc,
                                eff_dt,
                                exprn_dt
                                from  `{self.my_dict['RXCLAIM NTWRK RO']}`) n

                                on n.maclist = m.maclist
                                and n.eff_dt <= r.end_date and n.exprn_dt >= r.start_date
                                left join
                                (select vcml_id as maclist, chnl_ind, STRING_AGG(distinct CARRIER, ', ') AS carriers
                                FROM `{self.my_dict['GER OPT VCML REFERENCE RO']}` v
                                join `{self.my_dict['GMS AUTO30 ARCH DETAIL RO']}` a
                                on v.customer_id = a.clcode
                                where v.rec_curr_ind = 'Y'
                                group by 1,2) c
                                on c.maclist = m.maclist
                                where m.report_id = '{report_id}';
                                """
            
            # old
            # reference_query = f"""SELECT
            #                     DISTINCT maclist,
            #                     start_date as rec_effective_date,
            #                     end_date as rec_expiration_date
            #                     FROM
            #                     `{self.my_dict['MAC RPT MACLIST FINAL RO']}` m
            #                     LEFT JOIN (
            #                     SELECT
            #                         *
            #                     FROM
            #                         `{self.my_dict['MACLIST PARAMS WR']}`
            #                     WHERE
            #                         report_id = '{report_id}') r
            #                     ON
            #                     m.report_id = r.report_id
            #                     where m.report_id = '{report_id}';"""
            
            try:
                    reference_df = client.query(reference_query).to_dataframe()
            
            except BadRequest as e:
                print(f"""Query to get reference data, Error: {str(e)}!!!\n""")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "ERROR IN Query to get reference data!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise
            
            print("Reference query executed.")

            print("Temporary directory for excel report creation")
            tmp_dir = f"/tmp/maclist_report_new"
            if not os.path.exists(tmp_dir):
                os.makedirs(tmp_dir)
            
            
            image_file_path = os.path.join(tmp_dir, "cvs_logo.png")

            # Download the image from GCS
            def download_image_from_gcs(image_file_path):
                    storage_client = storage.Client(credentials=client._credentials, project=client.project)
                    bucket = storage_client.bucket("fdl-gdp-ae-ent-data-dev")
                    blob = bucket.blob("maclist_reports/image/cvs_logo.png")
                    blob.download_to_filename(image_file_path)
                    print(f"Downloaded cvs_logo.png from bucket fdl-gdp-ae-ent-data-dev to image_data.")
                    return image_file_path

            disclaimer_text = "This list represents your MAC drug list.  Your MAC list is updated as necessary based on marketplace dynamics and client utilization, including drug availability and pricing fluctuation. Accordingly, the pricing and drugs are applicable only as to the date of the list. The list contains information that is confidential and proprietary to CVS Health and may not be shared with third parties without the express written consent of CVS Health.  This list is also protected under the applicable confidentiality provisions of any pharmacy benefit contract or nondisclosure agreement currently in place with CVS Health."
            cvs_logo_image = download_image_from_gcs(image_file_path)
                
            # Define CST (UTC-6) without daylight saving time
            CST = timezone(timedelta(hours=-6))

            # Get the current date and time in CST
            cst_time = datetime.now(CST)

            # Maclist Count
            maclist_count = len(reference_df)

            print("Excel file generation started...")

            try:

                excel_file_path = ""

                for i in range(math.ceil(maclist_count/50)):

                    print(f"Processing part {i+1} of {math.ceil(maclist_count/50)}...")
                    
                    part_reference_df = reference_df[i*50:(i+1)*50]

                    # Get the unique maclists from part_reference_df
                    maclist_values = part_reference_df['maclist'].unique()

                    # Filter df to only include rows with maclists in maclist_values
                    part_df = df[df['maclist'].isin(maclist_values)]

                    if maclist_count <= 50:
                        excel_file_path = os.path.join(tmp_dir, f"Maclist_Report_{report_id}.xlsx")
                    else:
                        excel_file_path = os.path.join(tmp_dir, f"Maclist_Report_{report_id}_0{i+1}.xlsx")

                    #Write data excel output file
                    with pd.ExcelWriter(excel_file_path, engine='openpyxl') as writer:
                        print("Writing main data to Excel...")
                        if not part_df.empty:
                            print("DataFrame is not empty. Writing to Excel...")
                            part_reference_df.to_excel(writer, sheet_name='reference', index=False)

                            for chnl_ind, mac_df in part_df.groupby('chnl_ind'):
                                mac_df = mac_df.iloc[:, 2:]
                                mac_df.to_excel(writer, sheet_name=str(chnl_ind), index=False, startrow=14)
                                print(f"Sheet for chnl_ind '{chnl_ind}' created successfully.")
                        else:
                            # Add a default sheet if part_df is empty
                            print("No data available for maclist. Creating a default sheet.")
                            pd.DataFrame({"Message": ["No data available"]}).to_excel(writer, sheet_name="Default", index=False)

                    print("Excelwriter completed successfully for part ", i+1," of ", math.ceil(maclist_count/50))
                    
                    def formatting_excel(ws: Worksheet, content: str, sheet_name: str, cvs_logo_image, cst_time):
                        if sheet_name == "reference":
                            ws.column_dimensions[get_column_letter(1)].width = 12.5
                            ws.column_dimensions[get_column_letter(2)].width = 16
                            ws.column_dimensions[get_column_letter(3)].width = 17.5
                            ws.column_dimensions[get_column_letter(4)].width = 17.5
                            ws.column_dimensions[get_column_letter(5)].width = 15
                            ws.column_dimensions[get_column_letter(6)].width = 17.5
                            ws.column_dimensions[get_column_letter(7)].width = 15

                        else:
                            ws.merge_cells('B7:E10')
                            ws.row_dimensions[7].height = 75

                            ws.column_dimensions[get_column_letter(1)].width = 15
                            ws.column_dimensions[get_column_letter(2)].width = 75
                            ws.column_dimensions[get_column_letter(3)].width = 11
                            ws.column_dimensions[get_column_letter(4)].width = 14
                            ws.column_dimensions[get_column_letter(5)].width = 13
                            ws.column_dimensions[get_column_letter(6)].width = 14.25
                            ws.column_dimensions[get_column_letter(7)].width = 14.25

                            ws['B7'] = content
                            ws['B7'].alignment = Alignment(horizontal='center', vertical='center', wrapText=True)

                            date_today = cst_time.strftime("%B %#d, %Y")
                            ws['B12'] = date_today
                            ws['B12'].font = Font(bold=True, size=12)
                            ws['B12'].alignment = Alignment(horizontal='center', vertical='center')

                            img = Image(cvs_logo_image)
                            ws.add_image(img, "B1")

                    

                    def is_file_locked(file_path):
                        try:
                            # Try opening the file in write mode
                            with open(file_path, "wb"):
                                return False  # File is not locked
                        except IOError:
                            return True  # File is locked
                    
                    # Load the workbook
                    wb = load_workbook(excel_file_path)

                    print("Formatting Excel sheets...")
                    for ws in wb.worksheets:
                        print("Formatting sheet: ", ws.title)
                        formatting_excel(ws, disclaimer_text, ws.title, cvs_logo_image, cst_time)
                    
                    print("Excel sheets formatted successfully for part ", i+1, " of ", math.ceil(maclist_count/50))
                    
                    # Check if the file is locked
                    if is_file_locked(excel_file_path):
                        print(f"The file {excel_file_path} is locked or open by another process.")
                    else:
                        print(f"The file {excel_file_path} is not locked and can be written to.")
                    
                    print(f"File path: {excel_file_path}")
                    print(f"File writable: {os.access(excel_file_path, os.W_OK)}")
                    print(f"Workbook object: {wb}")
                                
                    print("Saving workbook...")
                    wb.save(excel_file_path)

                # The Excel file is now stored in `updated_buffer`
                print("Excel file(s) generated.")        

            except Exception as e:
                print(f"Error generating Excel file: {str(e)}")
                return_from_main = f"Error generating Excel file: {str(e)}"
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "Error generating Excel file!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise e
                
            try:
                print("Uploading Excel file(s) to Google Cloud Storage...")
                print("BQ Client project:", client.project)
                # Upload the Excel file to Google Cloud Storage

                def upload_to_gcs(upload_file_path,file_extension):
                    storage_client = storage.Client(credentials=client._credentials, project=client.project)
                    bucket = storage_client.bucket("fdl-gdp-ae-ent-data-dev")
                    blob = bucket.blob(f"maclist_reports/{cst_time.strftime('%Y-%m-%d')}/maclist_report_{report_id}{file_extension}")
                    blob.upload_from_filename(upload_file_path)
                    print(f"Excel file uploaded to gs://fdl-gdp-ae-ent-data-dev/maclist_reports/{cst_time.strftime('%Y-%m-%d')}/maclist_report_{report_id}{file_extension}")        

                if maclist_count <= 50:
                    # Uploading a single excel file to GCS
                    upload_to_gcs(excel_file_path,".xlsx")
                else:
                    # Create a zip file
                    zip_file_path = os.path.join(tmp_dir, f"Maclist_Report_{report_id}.zip")

                    with zipfile.ZipFile(zip_file_path, 'w') as zipf:
                        excel_dir = tmp_dir
                        for filename in os.listdir(excel_dir):
                            if filename.startswith(f"Maclist_Report_{report_id}") and filename.endswith(".xlsx"):
                                file_path = os.path.join(excel_dir, filename)
                                zipf.write(file_path, arcname=filename)

                    print(f"Created zip file: {zip_file_path}")

                    # Upload the zip file to GCS
                    upload_to_gcs(zip_file_path,".zip")
                
                # Deleting the excel files on local
                for filename in os.listdir(tmp_dir):
                    if filename.startswith(f"Maclist_Report_{report_id}") and (filename.endswith(".xlsx") or filename.endswith(".zip")):
                        file_path = os.path.join(tmp_dir, filename)
                        if os.path.exists(file_path):
                            os.remove(file_path)
                            print(f"Deleted local file: {file_path}")

            
            except BadRequest as e:
                print(f"Error uploading Excel file to GCS: {str(e)}")
                error_msg =  re.sub('[\W_]+', ' ', str(e))
                query = f"""
                    INSERT INTO `{self.my_dict['MAC RPT ERROR LOG WR']}`
                    VALUES ('{report_id}','MACLIST REPORT', 'ger_opt_maclist_data', "Error uploading Excel file to GCS!!", '{error_msg}', current_timestamp())
                """
                try: 
                    query_job = client.query(query).result()
                except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                raise e
                                       
        except:
            print(traceback.format_exc())
            
            # maclist_report_audit_log
            query = f"""
                    UPDATE `{self.my_dict['MAC RPT AUDIT LOG WR']}`
                    SET status = 'Failed', insert_ts = current_timestamp()
                    WHERE report_id = '{report_id}';
                    """
            try:
                results = client.query(query).result()
            except Exception as e:
                    logging.error(f"""Failed to log error due to {str(e)}""")
                    raise e

            
            return_from_main=re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)
        
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")  
        print( " **************************** End time: {} ******************************".format(current_time))
        return return_from_main   
        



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

def processing(sysConfName='fdl_gdp_ae_env', projConfName='misc.projConf_maclist_data',tenantName='fdl-gdp-ae',env='dev',job_linage_run_id='0',compute_mtdt_identifier='fdl-gdp-ae-ent'): # added for compute project:
    #fdp_env.fdp_conf(tenantName=tenantName)
    myProcessor=ger_opt_maclist_data(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,job_linage_run_id=job_linage_run_id,compute_mtdt_identifier=compute_mtdt_identifier) # added for compute project
    myProcessor.processing()


# ### Step 9 - Test run on local within Jupyter notebook - To make sure the function works

# ### Run on local (Need to disable if do spark-submit)
# - projConfName => should not have template prefix => projConfName='projConf_template_deleteme'
# - Need to be disabled when running as spark-submit

# ### Step 10 - Disable Step 9 and enable Step 10 to run spark-submit on sampleDemo.py

# ## Run as Spark-submit - Troubleshooting (Need to be disabled when run on jupter notebook or run with Driver)
# - projConfName => should not have template prefix => projConfName='template.projConf_template_deleteme'
# - Also need to disable when running through driver => otherwise it will run twice


# To run as cluster = even run this file through spark-submit directly

#processing(sysConfName='mcdh_env',projConfName='sampleBigQuerySparkDemo.projConf_dev_sampleBigQuerySparkDemo')



