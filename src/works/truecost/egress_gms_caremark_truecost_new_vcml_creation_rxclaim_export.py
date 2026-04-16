
#!/usr/bin/env python
# coding: utf-8
import os
import sys
import pyspark
from pyspark import SparkContext
import pandas as pd

pd.set_option('display.max_rows', 5000)
pd.set_option('display.max_columns', 500)
pd.set_option('display.width', 10000)
pd.set_option('max_colwidth',5000)
pd.options.display.float_format = '{:.2f}'.format
sc = SparkContext.getOrCreate()
if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
else:
    os.chdir("/home/sayantan_bhaumik/workStation/PyFrameWork/de-gms-pricing/src/works/true_cost")
    sys.path.insert(0, '../../dataprocessing')
    os.environ['PYSPARK_SUBMIT_ARGS']="--master   yarn   --deploy-mode   client   --conf   spark.driver.memory=8g   --conf   spark.executor.extraClassPath=./   --conf   spark.port.maxRetries=100   --conf   spark.shuffle.service.enabled=true   --conf   spark.dynamicAllocation.minExecutors=10   --conf   spark.dynamicAllocation.initialExecutors=10   --conf   spark.dynamicAllocation.maxExecutors=100   --conf   spark.dynamicAllocation.executorIdleTimeout=400s   --conf   spark.dynamicAllocation.enabled=true   --name   PySpark-ETL-Template-Test   --executor-memory   8g   --executor-cores   8   --files   /home/c109510/workStation/Spark_Home/conf/hive-site.xml   --jars /home/user_uat/workStation/PyFrameWork/development/src/jars/snowflake-jdbc-3.13.2.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-snowflake_2.11-2.8.5-spark_2.3.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/terajdbc4.jar,/home/user_uat/workStation/PyFrameWork/development/src/jars/spark-bigquery-latest.jar   pyspark-shell "



# +
from analyticProcUtil import AnalyticProcessor,FDPAnalyzer    
if os.path.exists('libs.zip'):
    sc.addPyFile("libs.zip")
    sys.path.insert(0, 'libs.zip')
#     print("**** Use zip libs.zip ****")
#     print(os.environ['PYTHONPATH'])
#     print("**** Use zip dependency ****")
else:
    sys.path.insert(0, '../../libs')
#     print("**** Use local dependency - ../../libs ****")
import flask 
if os.path.exists('works.zip'):
    sc.addPyFile("works.zip")
    sys.path.insert(0, 'works.zip')
#     print("**** Use zip works.zip ****")
#     print(os.environ['PYTHONPATH'])
#     print("**** Use zip dependency ****")
# -





if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
   # print("**** Use zip conf.zip ****")
    #print(os.environ['PYTHONPATH'])
    #print("**** Use zip dependency ****")
else:
    sys.path.insert(0, '../../conf/sndbx')
#     print("**** Use local dependency - ../../conf/sndbx ****")






class egress_sample_demo(FDPAnalyzer):
   
    def processData(self,my_dict):     
        self.jobTracker.insert( "processData", "initiated" , "Customized ProcessData()"  )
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
            from pyspark.sql.functions import concat, col
            self.prepare_dtl_mtdt_in_dict(self.grp_prcs_nm,self.prcs_nm)
            print(f"Metadata details: {self.ingstn_dict[0]}")
            #POPULATE METADATA ENTRIES
            print("get details")
            prjct_nm=self.ingstn_dict[0]["prjct_nm"]
            dtst_nm=self.ingstn_dict[0]["dtst_nm"]
            tbl_nm=self.ingstn_dict[0]["tbl_nm"]
            egress_gcs_bckt=self.ingstn_dict[0]["egress_gcs_bckt"]
            file_extn=self.ingstn_dict[0]["file_extn"]#N
            egress_load_typ=self.ingstn_dict[0]["egress_load_typ"]
            file_delimiter=self.ingstn_dict[0]["file_delimiter"]#fwf
            num_of_columns=self.ingstn_dict[0]["num_of_columns"]
            #split_by_field='process_gid' #New column needed
            client=bigquery.Client()
            #res_df=client.query(f"select max({split_by_field}) as split_by_field_val from {prjct_nm}.{dtst_nm}.{tbl_nm}").to_dataframe()
            #split_by_field_val=res_df['split_by_field_val'][0]
            
            yyyy=str(now.year)
            mon=str(now.strftime("%m"))
            dd=str(now.strftime("%d"))
            hh=str(now.strftime("%H"))
            mm=str(now.strftime("%M"))
            ss=str(now.strftime("%S"))
            nnnnnn=str(int(now.strftime("%f")))
            current_date=now.strftime("%Y-%m-%d")
            job_strt_tm=now.strftime("%Y-%m-%d %H:%M:%S")
            
            file_pattrn=self.ingstn_dict[0]["file_pattrn"] #GMS_AETNA_{file_cstm_audt_suffx}_{split_by_field}_SF_PROCESS
            file_cstm_audt_suffx=self.ingstn_dict[0]["file_cstm_audt_suffx"]#yyyymmdd_hhmmss
            file_cstm_audt_suffx=file_cstm_audt_suffx.replace('yyyy',yyyy).replace('yy',yyyy[2:4]).replace('mm',mon).replace('dd',dd).replace('hh',hh).replace('mm',mm).replace('ss',ss).replace('nnnnnn',nnnnnn).replace('nnnnn',nnnnnn[0:5]).replace('nnnn',nnnnnn[0:4]).replace('nnn',nnnnnn[0:3]).replace('nn',nnnnnn[0:2]).replace('n',nnnnnn[0:1])
            bucket_nm=egress_gcs_bckt.split("/")[2]
            bucket_path=re.sub('/$', '', egress_gcs_bckt[len(bucket_nm) + 6:])
            file_ts=re.sub('[- :.]','',str(now))
            file_extn = "" if file_extn =="N" else file_extn
            file_pattrn=file_pattrn.format(file_cstm_audt_suffx=file_cstm_audt_suffx,ignored_key="test")
            bucket_path=bucket_path.format(tbl_nm=tbl_nm,current_date=current_date)
#             egress_df = self.hiveContext.read.format('bigquery').option('query',egress_query).option("viewsEnabled","true").load()
            #print(f"---->>>LOAD BQ2DF: select * except({split_by_field}) from {prjct_nm}.{dtst_nm}.{tbl_nm} with split_by_field: {split_by_field} value as {split_by_field_val}")
            egress_df = self.bq2df(f"select DEFAULT_COLUMN, FILLER, MACLIST, GPI, GPPC, NDCLABEL, NDCPROD, NDCPKG, STATUS, FROMDT, THRUDT, GENERICPRC, BRANDPRC, LAST from {prjct_nm}.{dtst_nm}.{tbl_nm}",'')
            col_cnt=len(egress_df.columns)
            assert col_cnt == num_of_columns,f"Column count does not match with metadata entry. Entry value:{num_of_columns}, Actual value:{col_cnt}"
            assert egress_df.count() != 0,f"0 records in the source table  {prjct_nm}.{dtst_nm}.{tbl_nm}"
            print(f"---->>>Record count of {prjct_nm}.{dtst_nm}.{tbl_nm} is:{egress_df.count()}, Column count is: {col_cnt}")
            
            for c in egress_df.columns:
                egress_df = egress_df.withColumn(c, col(c).cast('string'))
            egress_df=egress_df.fillna(value='')
            df_concat = egress_df.select(concat(*[col(c) for c in egress_df.columns]).alias("all_columns"))
            print(f"----->>Record count post concatenation of all columns: {df_concat.count()}, Column count is: {len(df_concat.columns)} ")
            df_concat.coalesce(1).write.format("text").mode("overwrite").option("header", "false").option("delimiter", "").save(f"gs://{bucket_nm}/{bucket_path}/{file_ts}/")
            print(f"----->>EXTRACT COMPLETE!!! Moving files from temp location gs://{bucket_nm}/{bucket_path}/{file_ts}/ to gs://{bucket_nm}/{bucket_path}/{file_pattrn}")
            
            storage_client = storage.Client()
            bucket = storage_client.bucket(bucket_nm)
            blobs=storage_client.list_blobs(bucket, prefix=f"{bucket_path}/{file_ts}/")
            for b in blobs:
                blob_name=b.name
                print(f"Blob_name: {blob_name}")
                if blob_name[-3:] =='txt':
                    print(f"Blob_name with txt: {blob_name}")
                    source_blob = bucket.blob(blob_name)
                    bucket.copy_blob(source_blob,bucket,f"{bucket_path}/{file_pattrn}")
                b.delete()
            print(f" **************************** {file_extn} FILE CREATED IN TARGET PATH gs://{bucket_path}/{file_pattrn} **************************** ") 
            connct_key=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
            now = datetime.now()
            job_end_time = now.strftime("%Y-%m-%d %H:%M:%S")
            
            sql_insert1=f"""insert into {self.ingst_abc_tbl_full_path}  values('{self.grp_prcs_nm}','{self.prcs_nm}','gs://{bucket_nm}/{bucket_path}/{file_pattrn}','{prjct_nm}.{dtst_nm}.{tbl_nm}',null,{egress_df.count()},{df_concat.count()},'{self.yarn_app_id}','{connct_key}','Completed','NA','{job_strt_tm}','{job_end_time}',null,null);"""
#             sql_insert2="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[0]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[0]['col_refrn_nm']]+"',null,"+str(123)+","+str(123)+",'"+self.yarn_app_id+"','"+self.yarn_app_id+"','Completed','NA',cast('"+str(current_time)+"' as datetime),cast('"+str(current_time)+"' as datetime),null,null)"
            print(f"----->>Insert into Ingestion ABC: {self.ingst_abc_tbl_full_path} -->{sql_insert1}")
            rs=client.query(sql_insert1).result()
        
        except:
            print(traceback.format_exc())
#            return_from_main=re.sub('[\W_]+', ' ', str(traceback.format_exc()))
            return_from_main=re.sub("\n"," ",re.sub('\'',' ',re.sub('"', ' ', str(traceback.format_exc()))))
            print(return_from_main)
        
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")  
        print( " **************************** End time: {} ******************************".format(current_time))
        return return_from_main   


def processing(sysConfName='fdp_env', projConfName='template.projConf_sampleDemo',tenantName='fdm',env='dev'):
    myProcessor=egress_sample_demo(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env)
    myProcessor.processing()

# import sys
# sys.argv[2]="gms_aetna.egress_gms_caremark_lp_price_recommendation_rxclaim_export"
# print(len(sys.argv))
# print(sys.argv[2])
# processing(sysConfName='fdp_env',projConfName='projConf_gms-aetna',tenantName='fdm',env='dev')



# import sys
# sys.argv[2]="gms_aetna.egress_gms_caremark_lp_price_recommendation_rxclaim_export"
# print(len(sys.argv))
# print(sys.argv[2])
# processing(sysConfName='fdp_env',projConfName='projConf_gms-aetna',tenantName='fdm',env='dev')

