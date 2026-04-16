#!/usr/bin/env python
# coding: utf-8


"""
=============================================
#
# Script Name: AnalyticProcessor
#
# Syntax: import {path_to_lib}/AnalyticProcessor as AnalyticProcessor
#         AnalyticProcessor.{function}
#
# Description: This package has the CVS Data Analytic Automation and ETL Process
#
# Version: 1.1
#
# Date: 03-01-2020
#
# Author: c109510 - Yuntao Liu
#
==============================================
"""
        
from bq_connect import bq_connect
sql_instance = bq_connect()
from commonUtil import commonUtil

class FDPSessionManager:

    def __init__(self, sysConfName,projConfName,tenantName,env,subProcess='BASE',executionEngine='SPARK',sparkPropertyList={}):
        """
        Initializes the FDPSessionManager.

        Args:
            sysConfName (str): System configuration name.
            projConfName (str): Project configuration name.
            tenantName (str): Tenant name.
            env (str): Environment (e.g., dev, prod).
            subProcess (str): Subprocess name (default is 'BASE').
            executionEngine (str): Execution engine type (default is 'SPARK').
            sparkPropertyList (dict): Spark properties (default is empty dict).
        """

        self.step=subProcess
#        self.gap=FDPAnalyzer(sysConfName,projConfName,tenantName,env)
        self.executionEngine=executionEngine
        self.sparkPropertyList=sparkPropertyList
        self.projConfName=projConfName
        self.sysConfName=sysConfName

    def __enter__(self):
        """
        Initiates the session object.

        Returns:
            sessionObject: The session object for the execution engine.
        """

        print("Initiating the {} Session Object ".format(self.executionEngine))       
        
        ## Check with YT ---?jobTracker.insert( "preProcessing", "start" , "preProcessing() start"  )
        self.failed_reason=''
#        print("inside enter",self.sparkPropertyList)
        if self.executionEngine=='SPARK':
            self.sessionObject=self.setupSparkSession()
        
#        self.sendEmailPlainFormat('EMAIL_START')
#        self.loadLogUpdate('STARTED')    
        
        #self.load_log_update('STARTED')

        return self.sessionObject


    def __exit__(self,exc_type,exc_value,exc_traceback):
        """
        Handles the exit of the session manager.

        Args:
            exc_type: Exception type.
            exc_value: Exception value.
            exc_traceback: Exception traceback.
        """
        import sys

        if exc_type==None:
            
#            self.loadLogUpdate('SUCCESS') 
#            self.sendEmail('SUCCESS')
            print("{} Session ended Successfully".format(self.executionEngine))
        else:

            print("{} Session Failed with Below Error".format(self.executionEngine))
            print(exc_type)
            print(exc_value)
            self.failed_reason=str(exc_value).partition('\n')[0]
            print(exc_traceback)
            if self.executionEngine=='SPARK':
                self.sessionObject.stop()
                print("Spark Session Stopped")
#            self.loadLogUpdate('FAILED')   
#            self.sendEmail('FAILED')

#            sys.exit(1)
            
        return True
    def setupSparkSession(self):
        """
        Sets up the Spark session.

        Returns:
            spark: The initialized Spark session.
        """
        from pyspark import SparkConf, SparkContext
        from pyspark.sql import SparkSession
        print("Initialising Spark Session ...")
        print("Read Job Specific Spark COnfiguration Properties..")
#        self.propertyList=sparkPropertyList
#        print("propertylist:::::",self.propertyList)
        sc_context=SparkConf()
#        configList=sc_context.setAppName('v_tag_clm load').setAll(self.propertyList)
        configList=sc_context.setAppName('v_tag_clm load')
        spark=SparkSession.builder.appName('v_tag_clm load').enableHiveSupport().config(conf=configList).getOrCreate()

#        configList=sc_context.setAppName(self.job_name).setAll(self.propertyList)
#
#        spark=SparkSession.builder.appName(self.job_name).enableHiveSupport().config(conf=configList).getOrCreate()


        print("Spark Session Initialised")
        print("YARN Application ID for Job Specific Spark Logs :: " + spark._jsc.sc().applicationId())

        return spark

    
class itgtJobTracker:

    import os
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext    
    from pyspark.sql import HiveContext
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    
    conf=None
    ops=None
    hiveContext=None
    sc=None
    ssc=None
    log=None
    
    event_sequence=0
    project_name=None
    worker_class_name=None
    event_type=None
    Event_datetime=None
    application_id=None
    token_id=None
    status=None
    message=None
    event_date=None
    appName=None
    appUser=None
    bqbucket=None
    



    
    def __init__(self , tablename="", token_id=0, project_name="",                worker_class_name="",                   application_id="", appName="", appUser="", mybqbucket=""):
        
        """
    Initializes the itgtJobTracker.

    Args:
        tablename (str): Name of the table.
        token_id (int): Token ID.
            project_name (str): Project name.
            worker_class_name (str): Worker class name.
            application_id (str): Application ID.
            appName (str): Application name.
            appUser (str): Application user.
            mybqbucket (str): BigQuery bucket name.
    """
        self.tablename=tablename
        self.token_id=token_id
        self.project_name=project_name
        self.worker_class_name=worker_class_name
        self.application_id=application_id
        self.appName=appName
        self.appUser=appUser
        import os
        import importlib
        from pyspark import SparkContext
        from pyspark.streaming import StreamingContext   
        from pyspark.sql import HiveContext
        from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
        from emailUtil import emailutil
        from fdpMaskingHelper import fdpMaskingHelper
        import ingestionUtil as iu
        
      
        conf=fdpPySparkConfig()
        self.ops=fdpPySparkOps()
        self.ops.startOps(conf)
        self.hiveContext = self.ops.getHiveContext()
        self.sc = self.ops.getSparkContext()
      
        self.log = conf.getLogger()
        self.log.warn("itgtJobTracker initiated ....")   
        self.event_sequence=0
        self.bqbucket=mybqbucket
        self.log.info("Current Directory: {}".format(os.getcwd()))
        self.send_email_var='N'
        self.email=emailutil()
        self.fdpMaskingHelper=fdpMaskingHelper()
        
    def insert ( self, event_type="",  status="", message=""):
        """
        Inserts a new event record.

        Args:
            event_type (str): Type of the event.
            status (str): Status of the event.
            message (str): Message associated with the event.
        """
        
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")  
        current_day = now.strftime("%Y-%m-%d") 
        
        self.rawInsert (tablename= self.tablename, token_id=self.token_id, project_name=self.project_name,                appName=self.appName, appUser=self.appUser,                        worker_class_name=self.worker_class_name,  event_type=event_type,                Event_datetime=current_time, application_id=self.application_id, status=status, message=message, event_date=current_day   )
    
    def rawInsert(self, tablename="", token_id=0, project_name="",                   appName="", appUser="",               worker_class_name="",  event_type="",                Event_datetime=None, application_id="", status="", message="", event_date=None   ):
        """
        Performs a raw insert into the specified table.

        Args:
            tablename (str): Name of the table.
            token_id (int): Token ID.
            project_name (str): Project name.
            appName (str): Application name.
            appUser (str): Application user.
            worker_class_name (str): Worker class name.
            event_type (str): Type of the event.
            Event_datetime (str): Event datetime.
            application_id (str): Application ID.
            status (str): Status of the event.
            message (str): Message associated with the event.
            event_date (str): Event date.
        """
        self.event_sequence=self.event_sequence+1
        myRecord = " insert " + tablename +         " values ( '" + str(token_id) +"' , " +         " '" + project_name + "' , " +         " '" + appName + "' , " +         " '" + appUser + "' , " +         " '" + worker_class_name + "' , " +         " " + str(self.event_sequence) + " , " +         " '" + event_type + "' , " +         " '" + str(Event_datetime) + "' , " +         " '" + application_id + "' , " +         " '" + status + "' , " +         " '" + message + "' , " +         " '" + str(event_date) + "' ) " 
        
        
        from google.cloud import bigquery
        client = bigquery.Client()
        # Construct a BigQuery client object.
        client = bigquery.Client()
        job_config = bigquery.QueryJobConfig(use_query_cache=False)
        self.hiveContext.conf.set('temporaryGcsBucket', self.bqbucket)

        query_job=client.query (myRecord,job_config=job_config)
        self.log.info(query_job.result() )



class AnalyticProcessor(object):
    import os
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext    
    from pyspark.sql import HiveContext
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    
    conf=None
    ops=None
    hiveContext=None
    sc=None
    ssc=None
    log=None
    sysConf=None
    projConf=None
    jobTracker=None

    
    
    def __init__(self, sysConfName='fdp_env', projConfName='template.projConf_template',tenantName='fdm',env='dev',compute_mtdt_identifier='',job_linage_run_id=''):
        
        """
        Initializes the AnalyticProcessor.

        Args:
            sysConfName (str): System configuration name.
            projConfName (str): Project configuration name.
            tenantName (str): Tenant name.
            env (str): Environment (e.g., dev, prod).
            job_linage_run_id (str): Job lineage run ID (default is empty).
        """
        import os
        import importlib
        from pyspark import SparkContext
        from pyspark.streaming import StreamingContext   
        from pyspark.sql import HiveContext
        from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
        from emailUtil import emailutil
        from fdpMaskingHelper import fdpMaskingHelper
        import ingestionUtil as iu
        from pyspark.sql import SparkSession
        
        conf=fdpPySparkConfig()
        self.ops=fdpPySparkOps()
        self.ops.startOps(conf)
        self.hiveContext = self.ops.getHiveContext()
        self.sc = self.ops.getSparkContext()
        self.log = conf.getLogger()
        self.log.warn("AnalyticProcessor initiated ....")   
        self.log.info("Current Directory: {}".format(os.getcwd()))
        self.loadSysConf(sysConfName=sysConfName, projConfName=projConfName,tenantName=tenantName,env=env,job_linage_run_id='')
        self.email=emailutil()
        self.fdpMaskingHelper=fdpMaskingHelper()
        self.send_email_var='N'
        self.email_type=''
        
        import importlib 
        tablename = self.sysConf.integratedJobTracker["jobTrackerLogDB"]
        bqbucket = self.sysConf.bigQueryBucket
        project_name=self.projConf.projString["projectName"]
        from helperUtil import helperOps
        hpOps=helperOps()
        import random

        rnd=(random.randint(0, 1000))   
        token_id=hpOps.getLoadLogKey()*1000+rnd    

        self.jobTracker=itgtJobTracker(tablename=tablename, token_id=token_id, project_name=project_name,                    worker_class_name=self.__class__.__name__,                       application_id=self.hiveContext.sparkContext.applicationId,                    appName=self.hiveContext.sparkContext.appName,                      appUser=self.hiveContext.sparkContext.sparkUser(),mybqbucket=bqbucket)
        self.jobTracker.insert( "JobInit", "initiated" , "Analyzer init completed"  )
         
        
        
    def bq2df(self,QUERY, dataset):
        """
        Executes a BigQuery SQL query and returns the result as a DataFrame.

        Args:
            QUERY (str): The SQL query to execute.
            dataset (str): The dataset to use.

        Returns:
            DataFrame: The result of the query as a DataFrame.
        """
        import pyspark
        bqbucket = self.sysConf.bigQueryBucket
        #SID: ADDED TO REMOVE TEMP TABLES BEING CREATED IN ABC DATASET
        stgDataset = self.staging_dataset_nm
        self.hiveContext.conf.set('temporaryGcsBucket',bqbucket)
#        df = self.hiveContext.read.format('bigquery') \
 #           .option('viewsEnabled', 'true') \
  #          .option('materializationDataset', dataset) \
   #         .load(QUERY) \
    #        .persist(pyspark.StorageLevel.MEMORY_AND_DISK) 
        df = self.hiveContext.read.format('bigquery')             .option("parentProject", self.cmput_prjct_nm)           .option('viewsEnabled', 'true') .option('materializationProject',self.sub_tenant_nm).option('materializationDataset', stgDataset)  .load(QUERY)
        #df = self.hiveContext.read.format('bigquery').format("com.google.cloud.spark.bigquery.v2.Spark34BigQueryTableProvider")   .option("parentProject", self.cmput_prjct_nm)           .option('viewsEnabled', 'true') .option('materializationProject',self.sub_tenant_nm).option('materializationDataset', stgDataset)  .load(QUERY)
        return df        
        
    def loadSysConf(self,sysConfName='fdp_env', projConfName="template.projConf_template",tenantName="fdm",env="dev",compute_mtdt_identifier='',job_linage_run_id=''):
        """
        Loads system and project configurations.

        Args:
            sysConfName (str): System configuration name.
            projConfName (str): Project configuration name.
            tenantName (str): Tenant name.
            env (str): Environment (e.g., dev, prod).
            job_linage_run_id (str): Job lineage run ID (default is empty).
        """
        import importlib
        self.log.info ('systemConfName={}'.format(sysConfName))
        self.log.info ('projConfName={}'.format(projConfName))
        self.sysConf = importlib.import_module( sysConfName ).fdp_conf(tenantName,env,compute_mtdt_identifier)
        self.projConf = importlib.import_module( projConfName ).project_conf(tenantName,env)
        
    def preProcessing(self):
        """
        Prepares for processing by logging the start of the pre-processing step.
        """
        self.log.info("AnalyticProcessor preProcessing ....") 
        self.jobTracker.insert( "preProcessing", "execution" , "preProcessing() has no execution"  )
        
        
    
    def processData(self):
        """
        Processes data and logs the execution of the processData step.
        """
        self.log.info("AnalyticProcessor ProcessData ....")
        self.jobTracker.insert( "processData", "execution" , "processData() has no execution"  )
        
    
    def loadData(self):
        """
        Loads data and logs the execution of the loadData step.
        """
        self.log.info("AnalyticProcessor loadData ....")
        self.jobTracker.insert( "loadData", "execution" , "loadData() has no execution"  )
        
    
    def writeData(self):
        """
        Writes data and logs the execution of the writeData step.
        """
        self.log.info("AnalyticProcessor writeData ....")
        self.jobTracker.insert( "writeData", "execution" , "writeData() has no execution"  )
        
    
    def processing(self):
        """
        Executes the full processing workflow, including pre-processing, loading, processing, and writing data.
        """

        self.jobTracker.insert( "preProcessing", "start" , "preProcessing() start"  )
        self.preProcessing()
        self.jobTracker.insert( "preProcessing", "complete" , "preProcessing() completed"  )
        self.loadData()
        self.jobTracker.insert( "loadData", "complete" , "loadData() completed"  )
        self.processData()
        self.jobTracker.insert( "processData", "complete" , "processData() completed"  )
        self.writeData()
        self.jobTracker.insert( "writeData", "complete" , "writeData() completed"  )
        self.jobTracker.insert( "JobStatus", "success" , "Job completed Successfully"  )
    
    


class FDPAnalyzer(AnalyticProcessor):
    my_dict={}
    prg_nm=None
    prjct_nm=None
    sub_tenant_nm=None
    cmput_prjct_nm=None
    audt_dtst_nm=None
    prcs_mstr=None
    prcs_chld=None
    prcs_abc=None
    lnd_dtst_nm=None
    dgb_mstr_tbl=None
    dgb_chld_tbl=None
    ingst_abc_tbl=None
    fdl_src_cnf_enr_lnk=None
    fdp_dqa_rule_dtl=None
    fdp_dqa_rule_ref=None
    fdl_cnf_enr_dqa_abc=None
    fdl_src_cnf_abc=None
    err_tbl_lvl=None
    err_row_lvl=None
    fdl_email_notify_temp=None
    fdp_mask_col_dtl=None
    fdl_src_trgt_mapping=None
    fdp_mask_col_func_ref=None
    dgb_func_ref=None
    src_lnd_dtst_nm=None
    fdl_src_incrmnt_col_val=None
    prcs_mstr_full_path=None
    prcs_chld_full_path=None
    prcs_abc_full_path=None
    err_cd_tbl_full_path=None
    dgb_mstr_tbl_full_path=None
    dgb_chld_tbl_full_path=None
    ingst_abc_tbl_full_path=None
    dgb_func_ref_tbl_full_path=None
    egress_custom_tbl_full_path=None
    fdl_src_cnf_enr_lnk_tbl_full_path=None
    fdp_dqa_rule_dtl_full_path=None
    fdp_dqa_rule_ref_full_path=None
    err_tbl_lvl_full_path=None
    err_row_lvl_full_path=None
    fdl_cnf_enr_dqa_abc_full_path=None
    fdl_src_cnf_abc_full_path=None
    fdl_email_notify_temp_full_path=None
    fdp_mask_col_dtl_full_path=None
    fdl_src_trgt_mapping_full_path=None
    fdp_mask_col_func_ref_full_path=None
    fdl_src_incrmnt_col_val_full_path=None
    grp_prcs_nm=None
    prcs_nm=None
    seq_num=None
    col_refrn_nm=None
    tbl_typ=None
    mndtry_flg=None
    prjct_nm=None
    dtst_nm=None
    tbl_nm=None
    dtl_actv_flg=None
    sys_conf_dataset_list=[]
    final_update='N'
    error_message=None
    error_message_temp=' '
    error_message_scan_temp=''
    job_status=None
    vald_rec_ind=None
    return_from_main=None
    error_code=None
    tbl_list=[]
    mtdt_prjct_nm=None
    mtdt_dtst_nm=None
    mtdt_tbl_nm=None
    mtdt_prjct_list=[]
    mtdt_dtst_list=[]
    mtdt_tbl_list=[]
    mtdt_prjct_err_list=''
    mtdt_dtst_err_list=''
    mtdt_tbl_err_list=''
    fdp_ingstn_typ=''
    fdp_prcs_typ=''
    fdp_ingstn_lnd_gcs=''
    fdp_ingstn_arch_gcs=''
    fdp_ingstn_extnl_storage_proj=''
    ingstn_dict={}
    dqa_dtl_dict={}
    yarn_app_id=None
    dgb_dict={}
    gcs_file_lst=[]
    gcs_bucket=None
    dgb_mstr_tbl_lst=[]
    dgb_chld_tbl_lst=[]
    file_process_dict={}
    file_num_of_col={}
    file_skip_cnt={}
    file_ingst_prcs_st_ts=None
    md5_string=None
    file_extn_err_tbl_list=None
    file_extn_err_msg=None
    file_col_valdtn_err_tbl_list=None
    file_col_valdtn_err_msg=None
    ingstn_tbl_info_schm_err_tbl_list=None
    ingstn_tbl_info_schm_err_msg=None
    ingstn_typ_err_msg=None
    send_email_var=None
    email_type=None
    staging_dataset_nm=None
    enrich_dataset_nm=None
    delimiter_file_vldt_err_msg=None
    dgb_col_lvl_lst=[]
    encrypt_col_dict={}
    encrypt_func_dict={}
    egress_file_err_dtl={}
    ingstn_file_err_dtl={}
    dqa_err_dtl_dict={}
    remote_file_dict={}
    fdp_ingstn_jdbc_srvr_nm=None
    fdp_ingstn_jdbc_usr_id=None
    fdp_extrnl_srvr_connct_flg=None
    fdp_extrnl_srvr_typ=None
    fdp_tenant_id=None
    fdp_temp_pub_key_path=None
    fdm_egress_custm_trggr_rul=None
    fdp_file_mvmnt_typ=None
    fdp_api_return_typ=None
    email_to_lst=''
    email_subject=''
    email_body_header=''
    email_body=''
    i_dqa=0
    file_pattern_non_exist_list=[]
    file_pattern_non_exist_include_list=[]
    fdp_secret_id=None
    fdp_secret_version=None
    fdp_jdbc_driver=None
    non_private_entry_key=''
    private_entry_key=''
    table_html=''
    html_dqa_hdr_dict={}
    html_dqa_tdl_dist={}
    html_sno=0
    intgratn_grp_prcs_list=[]
    jdbc_src_sql=''
    jdbc_src_rec_cnt_sql=''
    jdbc_trgt_sql={}
    jdbc_where_clause=''
    fdp_mndrty_file_no_partial_prcs_flg=None
    egress_from_gcs_file_err_dtl={}
    egress_tpt_col_valdtn_err_dtl={}
    egress_file_list_dict={}
    egress_collect_file_in_ord={}
    gcs_egress_mndatry_fle_bndle_flg='N'
    gcs_egress_fle_non_mndatry_missing_cnt=0
    gcs_egress_fle_non_mndatry_missing_lst=[]
    gcs_egress_mndatry_missing_fle_lst=[]
    gcs_egress_mndatry_exist_fle_lst=[]
    job_linage_run_id=None
    jdbc_incrmnt_col_nm=None
    jdbc_src_incrmnt_col_nm=None
    tpt_tmplte_fle_path=''
    bteq_tmplte_fle_path=''
    tpt_script_log_path=''
    tpt_bucket_name=''
    tpt_param_dict={}
    tpt_tmplt_content=''
    bteq_tmplt_content=''
    extrnl_prjct=[]
    extrnl_dtst=[]
    extrnl_prjct_ind=''
    delta_incrmnt_col_last_prcsd_val=None
    delta_incrmnt_new_min_val=None
    delta_incrmnt_new_max_val=None
    delta_prnt_req_id_str=''
    delta_req_id_str=''
    delta_task_id_str=''
    delta_lake_filter_cnd=''
    
    
    
    
    def __init__(self, sysConfName, projConfName,tenantName,env,compute_mtdt_identifier,job_linage_run_id=''):
        """
        Initializes the FDPAnalyzer class with configuration parameters.

        Args:
            sysConfName (str): System configuration name.
            projConfName (str): Project configuration name.
            tenantName (str): Tenant name.
            env (str): Environment (e.g., dev, prod).
        """
        import sys
        from google.cloud import bigquery
        super(FDPAnalyzer, self).__init__(sysConfName, projConfName,tenantName,env,job_linage_run_id='')
        self.projConfName=projConfName
        self.bqClient=bigquery.Client(self.projConf.projString_sc["fdpProjectName"])
        self.sysConfName=sysConfName
        self.tenantName=tenantName
        self.env=env.lower()
        self.prg_nm=sys.argv[2].split(".")[1]
        if job_linage_run_id is None or job_linage_run_id.strip() == '':
            self.job_linage_run_id='NA'
        else:
            self.job_linage_run_id=job_linage_run_id
            
        for item in self.sysConf.compute_dtls_dict:
            print("identifier 2", item["identifier"])
            self.secret_project=item["secret_project"]
            self.prjct_nm=item["metadata_storage"]
            self.sub_tenant_nm=item["metadata_storage"]
            self.cmput_prjct_nm=item["compute_project"]
            self.audt_dtst_nm=item["audit_dataset"]
            self.staging_dataset_nm=item["stg_dataset"]
            self.compute_project_gcs_stg=item["compute_project_gcs_stg"]
            self.enrich_dataset_nm=self.sysConf.sourceDB["sourceBigQueryEnrichSchema"]

        if hasattr(self.sysConf, 'tpt_gcs_dtl'):
            self.tpt_tmplte_fle_path=self.sysConf.tpt_gcs_dtl.get('tpt_tmplte_fle_path','')
            self.tpt_ingstn_tmplte_fle_path = self.sysConf.tpt_gcs_dtl.get('tpt_ingstn_tmplte_fle_path', '')
            self.bteq_tmplte_fle_path=self.sysConf.tpt_gcs_dtl.get('bteq_tmplte_fle_path','')
            self.tpt_script_log_path=self.sysConf.tpt_gcs_dtl.get('tpt_script_log_path','')
            self.tpt_bucket_name=self.sysConf.tpt_gcs_dtl.get('tpt_bucket_name','')
        if hasattr(self.sysConf,'external_objects'):
            self.extrnl_prjct=self.sysConf.external_objects.get('extrnl_prjct','[]')
            self.extrnl_dtst=self.sysConf.external_objects.get('extrnl_dtst','[]')
        #self.lnd_dtst_nm=self.sysConf.sourceDB["sourceBigQueryStageSchema"]
        #self.src_lnd_dtst_nm=self.sysConf.sourceDB["sourceBigQueryLandingSchema"]
        self.ingst_abc_tbl=self.sysConf.mtdtcntrltbl["ingst_abc_tbl"]
        self.prcs_mstr=self.sysConf.mtdtcntrltbl["prcs_mstr"]
        self.prcs_chld=self.sysConf.mtdtcntrltbl["prcs_chld"]
        self.prcs_abc=self.sysConf.mtdtcntrltbl["prcs_abc"]
        self.err_cd_tbl=self.sysConf.mtdtcntrltbl["err_cd_tbl"]
        self.dgb_mstr_tbl=self.sysConf.mtdtcntrltbl["dgb_mstr_tbl"]
        self.dgb_chld_tbl=self.sysConf.mtdtcntrltbl["dgb_chld_tbl"]
        self.dgb_func_ref=self.sysConf.mtdtcntrltbl["dgb_func_ref"]
        self.dgb_func_ref_key_mapping=self.sysConf.mtdtcntrltbl["dgb_func_ref_key_mapping"]
        self.fdl_src_cnf_enr_lnk=self.sysConf.mtdtcntrltbl["fdl_src_cnf_enr_lnk"]
        self.fdm_egress_custm_trggr_rul=self.sysConf.mtdtcntrltbl["egress_custm_trggr_rul"]
        self.fdp_dqa_rule_dtl=self.sysConf.mtdtcntrltbl["fdp_dqa_rule_dtl"]
        self.fdp_dqa_rule_ref=self.sysConf.mtdtcntrltbl["fdp_dqa_rule_ref"]
        self.err_tbl_lvl=self.sysConf.errtbl["err_tbl_lvl"]
        self.err_row_lvl=self.sysConf.errtbl["err_row_lvl"]
        self.fdl_email_notify_temp=self.sysConf.mtdtcntrltbl["fdl_email_notify_temp"]
        self.fdl_cnf_enr_dqa_abc=self.sysConf.mtdtcntrltbl["fdl_cnf_enr_dqa_abc"]
        self.fdl_src_cnf_abc=self.sysConf.mtdtcntrltbl["fdl_src_cnf_abc"]
        self.fdp_mask_col_dtl=self.sysConf.mtdtcntrltbl["fdp_mask_col_dtl"]
        self.fdl_src_trgt_mapping=self.sysConf.mtdtcntrltbl["fdl_src_trgt_mapping"]
        self.fdl_src_incrmnt_col_val=self.sysConf.mtdtcntrltbl["fdl_src_incrmnt_col_val"]
        self.fdp_mask_col_func_ref=self.sysConf.mtdtcntrltbl["fdp_mask_col_func_ref"]
        self.prcs_mstr_full_path=self.prjct_nm+'.'+self.audt_dtst_nm+'.'+self.prcs_mstr
        self.prcs_chld_full_path=self.prjct_nm+'.'+self.audt_dtst_nm+'.'+self.prcs_chld
        self.prcs_abc_full_path=self.prjct_nm+'.'+self.audt_dtst_nm+'.'+self.prcs_abc
        self.err_cd_tbl_full_path=self.prjct_nm+'.'+self.audt_dtst_nm+'.'+self.err_cd_tbl
        self.dgb_mstr_tbl_full_path=self.prjct_nm+'.'+self.audt_dtst_nm+'.'+self.dgb_mstr_tbl
        self.dgb_chld_tbl_full_path=self.prjct_nm+'.'+self.audt_dtst_nm+'.'+self.dgb_chld_tbl
        self.ingst_abc_tbl_full_path=self.prjct_nm+'.'+self.audt_dtst_nm+'.'+self.ingst_abc_tbl
        self.dgb_func_ref_tbl_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.dgb_func_ref
        self.dgb_func_ref_key_mapping_tbl_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.dgb_func_ref_key_mapping
        self.egress_custom_tbl_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdm_egress_custm_trggr_rul
        self.fdl_src_cnf_enr_lnk_tbl_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdl_src_cnf_enr_lnk
        self.fdp_dqa_rule_dtl_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdp_dqa_rule_dtl
        self.fdp_dqa_rule_ref_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdp_dqa_rule_ref
        self.fdl_cnf_enr_dqa_abc_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdl_cnf_enr_dqa_abc
        self.fdl_src_cnf_abc_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdl_src_cnf_abc
        self.fdl_email_notify_temp_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdl_email_notify_temp
        self.fdp_mask_col_dtl_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdp_mask_col_dtl
        self.fdl_src_trgt_mapping_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdl_src_trgt_mapping
        self.fdl_src_incrmnt_col_val_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdl_src_incrmnt_col_val
        self.fdp_mask_col_func_ref_full_path=self.prjct_nm+"."+self.audt_dtst_nm+"."+self.fdp_mask_col_func_ref
        self.err_tbl_lvl_full_path=self.prjct_nm+"."+self.enrich_dataset_nm+"."+self.err_tbl_lvl
        self.err_row_lvl_full_path=self.prjct_nm+"."+self.enrich_dataset_nm+"."+self.err_row_lvl
        self.sys_conf_dataset_list=list(self.sysConf.sourceDB.values())
        self.yarn_app_id=self.hiveContext.sparkContext.applicationId.replace('-','_')
        self.runTimeParameters=self.projConf.runTimeParameters
        self.processId=self.getProcessId()
        ## below code need to be moved to Email template designed table later##
        print('self.sys_conf_dataset_list', self.sys_conf_dataset_list)
    
    from security import securityUtil
    securityUtil_instance = securityUtil
    def abc_entry(self):
        """
        Inserts or updates job status in the processing ABC table.

        This method checks the current job status and either inserts a new record
        or updates an existing one based on the job's progress and error codes.

        Returns:
            int: Return code indicating the result of the operation.
        """
        from google.cloud import bigquery
        import re
        client=bigquery.Client()
        return_code_2=0
        if self.error_code == 1:
            try:
                sql_3_1="insert into "+self.prcs_abc_full_path+"(grp_prcs_nm,prcs_nm,seq_num,                job_stus,job_strt_ts,vald_rec_ind,job_end_ts,err_msg,yarn_app_id,process_id,job_linage_run_id) values('"+self.prg_nm+"','"+self.prg_nm+"',                1,'"                +self.job_status+"',current_datetime,'"+self.vald_rec_ind+"',current_datetime,'"                +self.error_message+"','"+self.yarn_app_id+"','"+str(self.processId)+"','"+str(self.job_linage_run_id)+"')"
                row_4_1=client.query(sql_3_1).result()
            except AssertionError as error:
                return_code_2=5
                print(error)
        else:
            sql_3="select max(job_strt_ts) mx from "+self.prcs_abc_full_path+" where grp_prcs_nm='"+self.grp_prcs_nm+"' and             prcs_nm='"+self.prcs_nm+"' and seq_num="+str(self.seq_num)+" and job_stus='inprgrs' and             job_strt_ts=(select max(job_strt_ts) from "+self.prcs_abc_full_path+"             where grp_prcs_nm='"+self.grp_prcs_nm+"' and             prcs_nm='"+self.prcs_nm+"' and seq_num="+str(self.seq_num)+" and vald_rec_ind='A')"
            print(sql_3)
            df_3=self.bq2df(sql_3, self.audt_dtst_nm)
            row_3_1=client.query(sql_3).result()
            for row_3 in row_3_1:
                if row_3.mx is None:
                    try:
                        sql_4="insert into "+self.prcs_abc_full_path+"(grp_prcs_nm,prcs_nm,seq_num,                        job_stus,job_strt_ts,vald_rec_ind,yarn_app_id,process_id,job_linage_run_id) values('"+self.grp_prcs_nm+"','"+self.prcs_nm+"',"                        +str(self.seq_num)+",'"+self.job_status+"',current_datetime,'"+self.vald_rec_ind+"','                        "+self.yarn_app_id+"','"+str(self.processId)+"','"+str(self.job_linage_run_id)+"')"
                        row_4=client.query(sql_4).result()
                #if row_4.errors:
                #    print('insert statement failed')
                #    return_code_2=3
                #else:
                #    print('insert statement into ABC is success')
                    except AssertionError as error:
                        return_code_2=3
                        print(error)
                elif self.final_update=='Y' and self.error_code != 4:
                    try:
                        self.error_message=re.sub("\n"," ",re.sub('\'',' ',re.sub('"', ' ', str(self.error_message))))
                        sql_5="update "+self.prcs_abc_full_path+" set job_end_ts=current_datetime,                         job_stus='"+self.job_status+"',err_msg='"+self.error_message+"',vald_rec_ind='"                        +self.vald_rec_ind+"' where grp_prcs_nm='"+self.grp_prcs_nm+"' and                         prcs_nm='"+self.prcs_nm+"' and seq_num="+str(self.seq_num)+" and job_stus='inprgrs' and                         job_strt_ts='"+str(row_3.mx)+"'"
                        row_5=client.query(sql_5).result()
                    except AssertionError as error:
                        return_code_2=5
                        print(error)
                elif self.final_update=='Y' and self.error_code == 4:
                    try:
                        sql_7="insert into "+self.prcs_abc_full_path+"(grp_prcs_nm,prcs_nm,seq_num,                        job_stus,job_strt_ts,vald_rec_ind,job_end_ts,err_msg,yarn_app_id,process_id,job_linage_run_id) values('"+self.grp_prcs_nm+"','"+self.prcs_nm+"',"                        +str(self.seq_num)+",'"+self.job_status+"',current_datetime,'"+self.vald_rec_ind+"'                        ,current_datetime,'"+self.error_message+"','"+self.yarn_app_id+"','"+str(self.processId)+"','"+str(self.job_linage_run_id)+"')"
                        row_7=client.query(sql_7).result()
                #if row_4.errors:
                #    print('insert statement failed')
                #    return_code_2=3
                #else:
                #    print('insert statement into ABC is success')
                    except AssertionError as error:
                        return_code_2=3
                        print(error)
                else:
                    print('already job is in running status')
                    return_code_2=4
        return return_code_2

    
    def mtdt_validation(self):
        """
        Validates metadata related to the processing tasks.

        This method queries the master and child tables to ensure that the necessary
        configurations are present and valid. It checks for errors in project, dataset,
        and table names, and performs additional validation based on the environment.

        Returns:
            int: Return code indicating the result of the validation process.
        """
        from google.cloud import bigquery
        import os
        client=bigquery.Client()
        return_code=0
        sql_1="select grp_prcs_nm,prcs_nm,prcs_typ,prcs_strt_dt,seq_num,ingstn_typ,ingstn_lnd_gcs,        ingstn_stg_gcs        ,ingstn_arch_gcs,ingstn_jdbc_srvr_nm,ingstn_jdbc_srvr_port,ingstn_jdbc_usr_id,actv_flg,         ingstn_extnl_storage_proj,extrnl_srvr_connct_flg,temp_pub_key_path,extrnl_srvr_typ,tenant_id,secret_id,secret_version,file_mvmnt_typ,jdbc_driver,mndrty_file_no_partial_prcs_flg,extrnl_prjct_ind,api_return_typ from "+self.prcs_mstr_full_path+        " where prcs_nm='"+self.prg_nm+"' and actv_flg='Y' and case when coalesce(prcs_strt_dt,'9999-12-31')         <= current_date then 'N' else 'Y' end = 'Y'"
        print(sql_1)
        df=self.bq2df(sql_1, self.audt_dtst_nm)
        row=client.query(sql_1).result()
        if row.total_rows == 0:
            return_code=1
            print('no results')
        else:
            if row.total_rows == 1:
                for r1 in row:
                    print(r1)
                    print(f'grp_prcs_nm : {r1.grp_prcs_nm}')
                    print(f'grp_prcs_nm : {r1[0]}')
                    print(f'prcs_nm : {r1.prcs_nm}')
                    self.seq_num=r1.seq_num
                    self.grp_prcs_nm=r1.grp_prcs_nm
                    self.prcs_nm=r1.prcs_nm
                    self.job_status='inprgrs'
                    self.vald_rec_ind='A'
                    self.fdp_ingstn_typ=r1.ingstn_typ
                    self.fdp_prcs_typ=r1.prcs_typ
                    self.fdp_ingstn_lnd_gcs=r1.ingstn_lnd_gcs
                    self.fdp_ingstn_arch_gcs=r1.ingstn_arch_gcs
                    self.fdp_ingstn_extnl_storage_proj=r1.ingstn_extnl_storage_proj
                    self.fdp_ingstn_jdbc_srvr_nm=r1.ingstn_jdbc_srvr_nm
                    self.fdp_ingstn_jdbc_usr_id=r1.ingstn_jdbc_usr_id
                    self.fdp_extrnl_srvr_connct_flg=r1.extrnl_srvr_connct_flg
                    self.fdp_extrnl_srvr_typ=r1.extrnl_srvr_typ
                    self.fdp_tenant_id=r1.tenant_id
                    self.fdp_file_mvmnt_typ=r1.file_mvmnt_typ
                    self.fdp_api_return_typ=r1.api_return_typ.lower() if r1.api_return_typ is not None else None
                    self.fdp_temp_pub_key_path=r1.temp_pub_key_path
                    self.fdp_secret_id=r1.secret_id
                    self.fdp_secret_version=r1.secret_version
                    self.fdp_jdbc_driver=r1.jdbc_driver
                    self.fdp_mndrty_file_no_partial_prcs_flg=r1.mndrty_file_no_partial_prcs_flg
                    self.extrnl_prjct_ind=r1.extrnl_prjct_ind
                    if self.extrnl_prjct_ind not in ('Y','y'):
                        self.extrnl_prjct=[]
                        self.extrnl_dtst=[]
                    return_code=self.abc_entry()
                    if return_code == 0:
                        sql_2="select grp_prcs_nm,prcs_nm,col_refrn_nm,tbl_typ,mndtry_flg,prjct_nm,dtst_nm,tbl_nm                        ,actv_flg from "+self.prcs_chld_full_path+" where grp_prcs_nm='"+r1.grp_prcs_nm+"' and   actv_flg='Y' and      prcs_nm='"+r1.prcs_nm+"'"
                        df_1=self.bq2df(sql_2, self.audt_dtst_nm)
                        row_1=client.query(sql_2).result()
                        local_return_code=0
                        col_refrn_nm_list=[]
                        if row_1.total_rows == 0:
                            return_code=2
                            print('child table is not having process name entry')
                        else:
                            self.mtdt_prjct_list.clear()
                            self.mtdt_dtst_list.clear()
                            self.mtdt_tbl_list.clear()
                            self.my_dict.clear()
                            for r2 in row_1:
                                print(r2.actv_flg)
                                print(r2.dtst_nm)
                                if r2.actv_flg is None or r2.col_refrn_nm is None or r2.dtst_nm is None or r2.prjct_nm is None or r2.tbl_nm is None:
                                    print('inside loop')
                                    local_return_code=6
                                else:
                                    if r2.actv_flg=='Y' and local_return_code in (0,2):
                                        print(f'grp_prcs_nm from child table {r2.grp_prcs_nm}')
                                        print(f'prcs_nm from child table {r2.prcs_nm}')      
                                        self.col_refrn_nm=r2.col_refrn_nm
                                        self.tbl_typ=r2.tbl_typ
                                        print(self.tbl_typ)
                                        self.mndtry_flg=r2.mndtry_flg
                                        print(self.mndtry_flg)
                                        self.mtdt_prjct_nm=r2.prjct_nm
                                        print(self.mtdt_prjct_nm)
                                        self.mtdt_dtst_nm=r2.dtst_nm
                                        print(self.mtdt_dtst_nm)                                        
                                        self.mtdt_tbl_nm=r2.tbl_nm
                                        print(self.mtdt_tbl_nm)                                                                         
                                        self.mtdt_prjct_list.append(self.mtdt_prjct_nm)
                                        self.mtdt_dtst_list.append(self.mtdt_dtst_nm)
                                        self.mtdt_tbl_list.append(self.mtdt_tbl_nm)
                                        dict_val=self.mtdt_prjct_nm+"."+self.mtdt_dtst_nm+"."+self.mtdt_tbl_nm
                                        self.my_dict[self.col_refrn_nm]=dict_val
                                        print("end of if")
                                        if r2.col_refrn_nm in col_refrn_nm_list or r2.col_refrn_nm.find("_") > 0 or r2.col_refrn_nm.find("-") > 0:
                                            local_return_code=7
                                        else:
                                            col_refrn_nm_list.append(r2.col_refrn_nm)
                                            local_return_code=2
                            if local_return_code==2:
                                self.object_list()
#                                 print("======Inside mtdt_validation print mtdt_prjct_list========="+str(self.mtdt_prjct_list))
#                                 print("======Inside mtdt_validation print prjct_nm========="+str(self.prjct_nm))
#                                 print("======Inside mtdt_validation print mtdt_dtst_list========="+str(self.mtdt_dtst_list))
#                                 print("======Inside mtdt_validation print mtdt_tbl_list========="+str(self.mtdt_tbl_list))
#                                 print("======Inside mtdt_validation print mtdt_prjct_list========="+str(self.mtdt_prjct_list))
#                                 print("======Inside mtdt_validation print sys_conf_dataset_list========="+str(self.sys_conf_dataset_list))
#                                 print("======Inside mtdt_validation print tbl_list========="+str(self.tbl_list))
                                for prjct_lt in self.mtdt_prjct_list:
                                    if prjct_lt!=self.prjct_nm and prjct_lt not in self.extrnl_prjct:
                                        self.mtdt_prjct_err_list=prjct_lt+","+self.mtdt_prjct_err_list
                                        self.mtdt_prjct_err_list=self.mtdt_prjct_err_list[:-1]
                                        return_code=10
                                for dtst_lt in self.mtdt_dtst_list:
                                    if dtst_lt not in self.sys_conf_dataset_list and dtst_lt!=self.prjct_nm and dtst_lt not in self.extrnl_dtst:
                                        self.mtdt_dtst_err_list=dtst_lt+","+self.mtdt_dtst_err_list
                                        self.mtdt_dtst_err_list=self.mtdt_dtst_err_list[:-1]
                                        return_code=10
                                for tbl_lt in self.mtdt_tbl_list:
                                    if tbl_lt not in self.tbl_list and self.extrnl_prjct_ind not in ('Y','y'):
                                        self.mtdt_tbl_err_list=tbl_lt+","+self.mtdt_tbl_err_list
                                        self.mtdt_tbl_err_list=self.mtdt_tbl_err_list[:-1]
                                        return_code=10
                                if return_code==10:
                                    if self.mtdt_prjct_err_list != '':
                                        self.error_message_temp="Invalid Project :"+self.mtdt_prjct_err_list+" "
                                    if self.mtdt_dtst_err_list != '':
                                        self.error_message_temp=self.error_message_temp+"Invalid Dataset : "+self.mtdt_dtst_err_list+" "
                                    if self.mtdt_tbl_err_list != '':
                                        self.error_message_temp=self.error_message_temp+"Invalid Tables : "+self.mtdt_tbl_err_list+" "
                                else:
                                    if self.env in ('dev','Dev') and self.tenantName not in ('fdm','fdl'):
                                        return_code=self.code_scan()
                                    else:
                                        print("you are not in dev, so scanning ignore")
                            elif local_return_code==0:
                                return_code=9
                            else:
                                return_code=local_return_code
            else:
                return_code=8
                print(f'Master table has multiple entries for the process {self.prg_nm}')
        print(return_code)
        return return_code

    def err_message(self,err_code):
        """
    Handles error messages based on the provided error code.

    This method queries the error code table to retrieve the error description and definition name.
    It updates the validation record indicator and job status based on the error code.
    Finally, it attempts to log the error in the ABC table.

    Args:
        err_code (int): The error code to process.

    Returns:
        None
        """
        from google.cloud import bigquery
        client=bigquery.Client()
        sql_8="select err_cd,err_desc,def_nm from "+self.err_cd_tbl_full_path+" where err_cd="+str(err_code)
        r3=client.query(sql_8).result()
        self.error_code=err_code
        for r in r3:
            print(r.err_desc)
            self.error_message=r.err_desc
            print(r.def_nm)
        if err_code==4:
            self.vald_rec_ind='I'
        elif err_code==99:
            self.vald_rec_ind='A'
            self.error_message=self.return_from_main
        elif err_code==10:
            self.vald_rec_ind='A'
            self.error_message=self.error_message_temp
        elif err_code==11:
            self.vald_rec_ind='A'
            self.error_message=self.error_message_scan_temp
        else:
            self.vald_rec_ind='A'
        self.final_update='Y'
        self.job_status='Abend'
        print(self.job_status)
        print(self.error_message)
        print(self.vald_rec_ind)
        print(self.grp_prcs_nm)
        print(self.prcs_nm)
        print(self.seq_num)
        return_code=self.abc_entry()
        if return_code==5:
            print('update ABC table process failed')
        else:
            self.jobTracker.insert( "ABC Update", "start" , "abc_entry() process failed"  )
        self.jobTracker.insert( r.def_nm, "complete" , r.err_desc  )

    
    def object_list(self):
        """
    Retrieves a list of tables from the datasets in the system configuration.

    This method queries the INFORMATION_SCHEMA.TABLES for each dataset and appends
    the table names to the `tbl_list` attribute.

    Returns:
        None
        """
        for dtst_lt in self.sys_conf_dataset_list:
            from google.cloud import bigquery
            client1=bigquery.Client()
            if dtst_lt != self.prjct_nm:
                sql_11="select table_name from "+self.prjct_nm+"."+dtst_lt+".INFORMATION_SCHEMA.TABLES"
                result_obj=client1.query(sql_11).result()
                for r_obj in result_obj:
                    self.tbl_list.append(r_obj.table_name)
        
    def code_scan(self):
        """
    Scans the code for hardcoded project, dataset, and table names.

    This method checks if any project, dataset, or table names are hardcoded in the
    specified Python script. It creates a temporary file to read the code and searches
    for hardcoded values.

    Returns:
        int: Return code indicating the presence of hardcoded values (11 if found).
        """
        import os
        import subprocess
        import tempfile
        import zipfile
        import codecs
        import shutil
        temp_prgm_nm=self.prg_nm+'.py'
        print(temp_prgm_nm)
        if os.path.exists('works.zip'):
            zip_path=os.path.abspath("works.zip")
            with zipfile.ZipFile(zip_path) as zip_file:
                for member in zip_file.namelist():
                    filenamevin=os.path.basename(member)
                    print(filenamevin)
                    if filenamevin==temp_prgm_nm:
                        source1 = zip_file.open(member)
                        for line in source1:
                            print(line.decode())
                            temp=tempfile.NamedTemporaryFile(suffix='hardcode',
                                 prefix='scan')
                            print(temp.name)
                            start_flg='N'
                            if line.decode().lstrip().startswith('class'):
                                start_flg='Y'
                            if line.decode().lstrip().startswith('def processing(sysConfName'):
                                start_flg='N'
                            if start_flg=='Y':
                                if line.decode().lstrip().startswith('#') or line.decode().lstrip().startswith('class'):
                                    pass
                                else:
                                    temp.write(line)
        else:
            prgm_path=os.path.abspath(temp_prgm_nm)
            print(f'program location {temp_prgm_nm}')
            temp=tempfile.NamedTemporaryFile(suffix='hardcode',
                                 prefix='scan')
            print(temp.name)
            start_flg='N'
            with open(prgm_path,'r') as codefile:
                codeline=codefile.readlines()
                for line in codeline:
                    if line.lstrip().startswith('class'):
                        start_flg='Y'
                    if line.lstrip().startswith('def processing(sysConfName'):
                        start_flg='N'
                    if start_flg=='Y':
                        if line.lstrip().startswith('#') or line.lstrip().startswith('class'):
                            pass
                        else:
                            temp.write(line.encode())
        dataset_hardcoded=''
        table_hardcoded=''
        project_hardcoded=''
        local_scan_return_code=0
        temp.seek(0)
        file1 = temp.read().decode()
        if self.prjct_nm in file1:
            print(f' project name {self.prjct_nm} is hardcoded')
            project_hardcoded=self.prjct_nm
            local_scan_return_code=11
        for srch_dataset in self.sys_conf_dataset_list:
            if srch_dataset in file1 and srch_dataset != self.prjct_nm:
                dataset_hardcoded=srch_dataset+","+dataset_hardcoded
                local_scan_return_code=11
        dataset_hardcoded=dataset_hardcoded[:-1]
        for srch_table in self.tbl_list:
            if srch_table in file1:
                table_hardcoded=srch_table+","+table_hardcoded
                local_scan_return_code=11
        table_hardcoded=table_hardcoded[:-1]
        temp.close()
        if local_scan_return_code==11:
            if project_hardcoded!='':
                self.error_message_scan_temp="Project hardcoded :"+project_hardcoded+" "
            if dataset_hardcoded!='':
                self.error_message_scan_temp=self.error_message_scan_temp+"Dataset Hardcoded :"+dataset_hardcoded+" "
            if table_hardcoded!='':
                self.error_message_scan_temp=self.error_message_scan_temp+"Table Hardcoded :"+table_hardcoded+" "
        print(f'dataset hardcoded {dataset_hardcoded}')
        print(f'table hardcoded {table_hardcoded}')
        return local_scan_return_code

    
    def ddl_extr_from_sys_tbl(self,tbl_full_path):
        """
    Extracts the Data Definition Language (DDL) information from a specified table.

    This method queries the INFORMATION_SCHEMA.COLUMNS to retrieve the column names,
    data types, and ordinal positions for the specified table.

    Args:
        tbl_full_path (str): The full path of the table in the format 'project.dataset.table'.

    Returns:
        dict: A dictionary containing column information indexed by ordinal position.
        """
        from google.cloud import bigquery
        client=bigquery.Client()
        tbl_dict={}
        prj_nm=tbl_full_path.split(".")[0]
        dt_nme=tbl_full_path.split(".")[1]
        tbl_nme=tbl_full_path.split(".")[2]
        sql_88="select column_name,data_type,ordinal_position from "+prj_nm+"."            +dt_nme+".INFORMATION_SCHEMA.COLUMNS where table_name='"+tbl_nme+"'             order by ordinal_position asc"
#         print(sql_88)
        rs_sql_88=client.query(sql_88).result()
        for rs in rs_sql_88:
            tbl_dict[rs.ordinal_position]=dict(rs.items())
        return tbl_dict


    
    def tbl_existence_chk(self,tbl_full_path):
        """
    Checks the existence of a specified table.

    This method queries the INFORMATION_SCHEMA.TABLES to determine if the specified table exists.

    Args:
        tbl_full_path (str): The full path of the table in the format 'project.dataset.table'.

    Returns:
        str: A message indicating whether the table was found or not.
        """
        from google.cloud import bigquery
        client=bigquery.Client()
        if tbl_full_path==None:
            tbl_full_path=''
        return_message='success'
        prjct_dtst=tbl_full_path.split(".")[0]+"."+tbl_full_path.split(".")[1]
        tbl_nm=tbl_full_path.split(".")[2]
        sql_1="select table_name from "+prjct_dtst+".INFORMATION_SCHEMA.TABLES WHERE table_name='"+tbl_nm+"'"
        rs_sql_1=client.query(sql_1).result()
        if rs_sql_1.total_rows == 0:
            return_message="Table not found"
        return return_message
    
    def tbl_comparison_chk(self,src_tbl_full_path,trgt_tbl_full_path,num_of_cols):
        """
    Compares the columns and data types of two tables.

    This method checks if the source and target tables have matching columns and data types.

    Args:
        src_tbl_full_path (str): The full path of the source table.
        trgt_tbl_full_path (str): The full path of the target table.
        num_of_cols (int): The expected number of matching columns.

    Returns:
        str: A message indicating whether the columns and data types match.
        """
        from google.cloud import bigquery
        client=bigquery.Client()
        return_message='success'
        src_prjct_dtst=src_tbl_full_path.split(".")[0]+"."+src_tbl_full_path.split(".")[1]
        src_tbl_nm=src_tbl_full_path.split(".")[2]
        trgt_prjct_dtst=trgt_tbl_full_path.split(".")[0]+"."+trgt_tbl_full_path.split(".")[1]
        trgt_tbl_nm=trgt_tbl_full_path.split(".")[2]
        sql_2="select count(*) col_cnt from "+src_prjct_dtst+".INFORMATION_SCHEMA.COLUMNS a inner join "        +trgt_prjct_dtst+".INFORMATION_SCHEMA.COLUMNS b on a.column_name=b.column_name         and a.data_type=b.data_type where a.table_name='"+src_tbl_nm+"'        and b.table_name='"+trgt_tbl_nm+"'"
        rs_sql_2=client.query(sql_2).result()
        if rs_sql_2.total_rows==0:
            return_message="Source and Target table columns/datatype are not matching"
        else:
            for rs in rs_sql_2:
                if rs.col_cnt != num_of_cols:
                    return_message="Source and Target table columns/datatype are not matching"
        return return_message
    
    
    def table_metadata_extract(self,tbl_full_path):
        """
    Extracts metadata for a specified table.

    This method retrieves metadata information from the __TABLES__ pseudo-table for the specified table.

    Args:
        tbl_full_path (str): The full path of the table in the format 'project.dataset.table'.

    Returns:
        dict: A dictionary containing metadata information for the specified table.
        """
        from google.cloud import bigquery
        client=bigquery.Client()
        mtdt_dict={}
        tbl_prjct_dtst=tbl_full_path.split(".")[0]+"."+tbl_full_path.split(".")[1]
        tbl_nm=tbl_full_path.split(".")[2]
        sql_1="select * from "+tbl_prjct_dtst+".__TABLES__ where table_id='"+tbl_nm+"'"
        rs_sql_1=client.query(sql_1).result()
        for rs in rs_sql_1:
            mtdt_dict=dict(rs.items())
        return mtdt_dict
    
    def col_validation_in_metadata(self,tbl_full_path,column_name):
        """
    Validates if a specified column exists in the table's metadata.

    This method checks if the specified column name exists in the table's DDL extracted from the system table.

    Args:
        tbl_full_path (str): The full path of the table in the format 'project.dataset.table'.
        column_name (str): The name of the column to validate.

    Returns:
        str: The data type of the column if it exists, otherwise 'Failed'.
        """
        from google.cloud import bigquery
        client=bigquery.Client()
        return_message='Failed'
        tbl_dict=self.ddl_extr_from_sys_tbl(tbl_full_path)
        i=1
        j=len(tbl_dict)
        select_sql=''
        while i<=j:
            if tbl_dict[i]['column_name']==column_name:
                return_message=tbl_dict[i]['data_type']
            i=i+1
        return return_message   
    
    def delete_table_function(self,tbl_full_path):
        """
    Deletes all records from a specified table.

    This method executes a DELETE statement to remove all records from the specified table.

    Args:
        tbl_full_path (str): The full path of the table in the format 'project.dataset.table'.

    Returns:
        None
        """
        from google.cloud import bigquery
        client=bigquery.Client()
        sql_1="delete from "+tbl_full_path+" where 1=1"
        rs_sql=client.query(sql_1).result()
        
    def agg_amount(self,table,col):
        """
    Calculates the aggregated sum of a specified column in a table.

    This method executes a query to sum the values in the specified column and rounds the result.

    Args:
        table (str): The full path of the table in the format 'project.dataset.table'.
        col (str): The name of the column to aggregate.

    Returns:
        float: The aggregated sum of the specified column, rounded to two decimal places.
        """
        from google.cloud import bigquery
        agg_c=bigquery.Client()
        agg_amt=None
        agg_col_qry="select round(sum("+col+"),2) as agg_col from "+table+""
        agg_col_rs=agg_c.query(agg_col_qry).result()
        for rs in agg_col_rs:
            agg_amt=rs.agg_col
        return agg_amt

    def egress_from_gcs_process(self):
        """
    Processes egress from Google Cloud Storage (GCS).

    This method handles the egress process when the ingestion type is GCS and the process type is egress.
    It validates the details, checks for errors, and performs the necessary actions to transfer files
    from GCS to an external server or storage.

    Returns:
        str: A message indicating the success or failure of the egress process.
        """
        from google.cloud import bigquery
        from datetime import datetime
        import traceback
        import re
        import os
        from google.cloud import storage
        import csv
        import gzip
        from urllib.parse import urlparse
        return_message='success'
        return_message_temp=''
        try:
            if self.fdp_ingstn_typ.lower() == 'gcs' and self.fdp_prcs_typ.lower()=='egress':
                #return_message=cu.prepare_dtl_mtdt_in_dict(self,self.grp_prcs_nm,self.prcs_nm)
                commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
                if return_message=='success':
                    print("i am in egress_from_gcs_file_based_vldtn")
                    return_message=eu.egress_from_gcs_file_based_vldtn(self)
                    if return_message=='success':
                        print("i am in egress_from_gcs_file_based_vldtn")
                        if len(self.egress_from_gcs_file_err_dtl)>0:
                            if self.egress_from_gcs_file_err_dtl.get('land_gcs','')!='':
                                return_message_temp=return_message_temp+self.egress_from_gcs_file_err_dtl['land_gcs']
                            if self.egress_from_gcs_file_err_dtl.get('arch_gcs','')!='':
                                return_message_temp=return_message_temp+self.egress_from_gcs_file_err_dtl['arch_gcs']
                            if self.egress_from_gcs_file_err_dtl.get('extrnl_srvr_nm','')!='':
                                return_message_temp=return_message_temp+self.egress_from_gcs_file_err_dtl['extrnl_srvr_nm']
                            if self.egress_from_gcs_file_err_dtl.get('extrnl_srvr_usr_id','')!='':
                                return_message_temp=return_message_temp+self.egress_from_gcs_file_err_dtl['extrnl_srvr_usr_id']
                            if self.egress_from_gcs_file_err_dtl.get('extrnl_srvr_type','')!='':
                                return_message_temp=return_message_temp+self.egress_from_gcs_file_err_dtl['extrnl_srvr_type']
                            if self.egress_from_gcs_file_err_dtl.get('azure_tenant_id','')!='':
                                return_message_temp=return_message_temp+self.egress_from_gcs_file_err_dtl['azure_tenant_id']
                            if self.egress_from_gcs_file_err_dtl.get('secret_id','')!='':
                                return_message_temp=return_message_temp+self.egress_from_gcs_file_err_dtl['secret_id']
                            if self.egress_from_gcs_file_err_dtl.get('secret_ver','')!='':
                                return_message_temp=return_message_temp+self.egress_from_gcs_file_err_dtl['secret_ver']
                            if self.egress_from_gcs_file_err_dtl.get('no_partial','')!='':
                                return_message_temp=return_message_temp+self.egress_from_gcs_file_err_dtl['no_partial']
                            if return_message_temp!='':
                                return_message="(Control Master Table "+return_message_temp[:-1]+" when external server type is (Y)) "
                                return_message_temp=''
                            if self.egress_from_gcs_file_err_dtl.get('dtl_egress_src_bckt','')!='':
                                return_message_temp=return_message_temp+"(egress src bucket must be None  -->"+self.egress_from_gcs_file_err_dtl['dtl_egress_src_bckt'][:-1]+"),"
                            if self.egress_from_gcs_file_err_dtl.get('dtl_egress_arch_bckt','')!='':
                                return_message_temp=return_message_temp+"(egress arch bucket must be None  -->"+self.egress_from_gcs_file_err_dtl['dtl_egress_arch_bckt'][:-1]+"),"
                            if self.egress_from_gcs_file_err_dtl.get('dtl_extrnl_srvr_nm','')!='':
                                return_message_temp=return_message_temp+"(external server name must be None  -->"+self.egress_from_gcs_file_err_dtl['dtl_extrnl_srvr_nm'][:-1]+"),"
                            if self.egress_from_gcs_file_err_dtl.get('dtl_extrnl_srvr_usr_id','')!='':
                                return_message_temp=return_message_temp+"(external server user ID must be None  -->"+self.egress_from_gcs_file_err_dtl['dtl_extrnl_srvr_usr_id'][:-1]+"),"
                            if self.egress_from_gcs_file_err_dtl.get('dtl_extrnl_srvr_typ','')!='':
                                return_message_temp=return_message_temp+"(external server type must be None  -->"+self.egress_from_gcs_file_err_dtl['dtl_extrnl_srvr_typ'][:-1]+"),"
                            if self.egress_from_gcs_file_err_dtl.get('dtl_extrnl_srvr_secret_id','')!='':
                                return_message_temp=return_message_temp+"(external server secret ID must be None  -->"+self.egress_from_gcs_file_err_dtl['dtl_extrnl_srvr_secret_id'][:-1]+"),"
                            if self.egress_from_gcs_file_err_dtl.get('dtl_extrnl_srvr_secret_ver','')!='':
                                return_message_temp=return_message_temp+"(external server secret version must be None  -->"+self.egress_from_gcs_file_err_dtl['dtl_extrnl_srvr_secret_ver'][:-1]+"),"
                            if return_message_temp!='':
                                if return_message=='success':
                                    return_message="(when external server flag is set to (Y) in header control then following must be set to None in Detail control table) --> ("+return_message_temp[:-1]+")"
                                else:
                                    return_message=return_message+" --> (when external server flag is set to (Y) in header control then following must be set to None in Detail control table) --> ("+return_message_temp[:-1]+")"
                                return_message_temp=''
                            
                            if self.egress_from_gcs_file_err_dtl.get('gcs_file_sort_ord_ind_dtl','')!='':
                                return_message_temp=return_message_temp+"(gcs file sort indicator must be either (a) nor (d) -->"+self.egress_from_gcs_file_err_dtl['gcs_file_sort_ord_ind_dtl'][:-1]+"),"
                            if self.egress_from_gcs_file_err_dtl.get('num_of_file_to_prcs_dtl','')!='':
                                return_message_temp=return_message_temp+"(number of file to process must be zero or greater than Zero  -->"+self.egress_from_gcs_file_err_dtl['num_of_file_to_prcs_dtl'][:-1]+"),"    
                            if self.egress_from_gcs_file_err_dtl.get('egress_gcs_extrnl_srvr_connct_flg_dtl','')!='':
                                return_message_temp=return_message_temp+"external server connect flag must be set to (Y)  -->"+self.egress_from_gcs_file_err_dtl['egress_gcs_extrnl_srvr_connct_flg_dtl'][:-1]+"),"    
                            if self.egress_from_gcs_file_err_dtl.get('egress_src_bckt_dtl','')!='':    
                                return_message_temp=return_message_temp+"(Egress Source GCS bucket cannot be empty/null, must starts with GS:// and end with /  -->"+self.egress_from_gcs_file_err_dtl['egress_src_bckt_dtl'][:-1]+"),"    
                            if self.egress_from_gcs_file_err_dtl.get('egress_arch_bckt_dtl','')!='':   
                                return_message_temp=return_message_temp+"(Egress Arch GCS bucket cannot be empty/null, must starts with GS:// and end with /  -->"+self.egress_from_gcs_file_err_dtl['egress_arch_bckt_dtl'][:-1]+"),"    
                            if self.egress_from_gcs_file_err_dtl.get('extrnl_srvr_nm_dtl','')!='':    
                                return_message_temp=return_message_temp+"(External Server Name cannot be NULL/Empty  -->"+self.egress_from_gcs_file_err_dtl['extrnl_srvr_nm_dtl'][:-1]+"),"    
                            if self.egress_from_gcs_file_err_dtl.get('extrnl_srvr_usr_id_dtl','')!='':    
                                return_message_temp=return_message_temp+"(External Server User ID cannot be Null/Empty  -->"+self.egress_from_gcs_file_err_dtl['extrnl_srvr_usr_id_dtl'][:-1]+"),"    
                            if self.egress_from_gcs_file_err_dtl.get('extrnl_srvr_typ_dtl','')!='':    
                                return_message_temp=return_message_temp+"(External Server Type must be either Azure or Unix  -->"+self.egress_from_gcs_file_err_dtl['extrnl_srvr_typ_dtl'][:-1]+"),"    
                            if self.egress_from_gcs_file_err_dtl.get('azure_tnt_id_dtl','')!='':    
                                return_message_temp=return_message_temp+"(When external server type is Azure then Tenant ID cannot be Null  -->"+self.egress_from_gcs_file_err_dtl['azure_tnt_id_dtl'][:-1]+"),"    
                            if self.egress_from_gcs_file_err_dtl.get('extrnl_srvr_secret_id_dtl','')!='':    
                                return_message_temp=return_message_temp+"(External Server Secret ID cannot be null  -->"+self.egress_from_gcs_file_err_dtl['extrnl_srvr_secret_id_dtl'][:-1]+"),"    
                            if self.egress_from_gcs_file_err_dtl.get('extrnl_srvr_secret_ver_dtl','')!='':    
                                return_message_temp=return_message_temp+"(External Server Secret Version cannot be less than or equal to Zero  -->"+self.egress_from_gcs_file_err_dtl['extrnl_srvr_secret_ver_dtl'][:-1]+"),"
                            if self.egress_from_gcs_file_err_dtl.get('file_pattrn_dtl','')!='':
                                return_message_temp=return_message_temp+"(File pattern cannot be null/Empty  -->"+self.egress_from_gcs_file_err_dtl['file_pattrn_dtl'][:-1]+"),"
                            if self.egress_from_gcs_file_err_dtl.get('extrnl_srvr_file_path_dtl','')!='':
                                return_message_temp=return_message_temp+"(External server path to push file cannot be null  -->"+self.egress_from_gcs_file_err_dtl['extrnl_srvr_file_path_dtl'][:-1]+"),"
                            if self.egress_from_gcs_file_err_dtl.get('file_exist_err_msg_exclude_flg_dtl','')!='':    
                                return_message_temp=return_message_temp+"(File not exist exclustion flag must be either (N) nor (Y)  -->"+self.egress_from_gcs_file_err_dtl['file_exist_err_msg_exclude_flg_dtl'][:-1]+"),"
                        if return_message_temp!='':
                            if return_message=='success':
                                return_message="(when master control table external server connect flag is set (N) then --> "+return_message_temp[:-1]+" when external server type is (Y) in Detail Control table) "
                            else:
                                return_message=return_message+"(when master control table external server connect flag is set then_ --> "+return_message_temp[:-1]+" when external server type is (Y)) "
                        if return_message=='success':
                            i=0
                            j=len(self.ingstn_dict)
                            print('print J')
                            print(j)
                            while i<j:
                                if self.fdp_extrnl_srvr_connct_flg == 'Y' or self.fdp_extrnl_srvr_connct_flg == 'y':
                                    return_message=iu.gcs_path_vldtn_file_list_prep(self,self.fdp_ingstn_lnd_gcs,i)
                                else:
                                    return_message=iu.gcs_path_vldtn_file_list_prep(self,self.ingstn_dict[i]['egress_gcs_bckt'],i)
                                i=i+1
#                             print('bundle flag')
#                             print(self.gcs_egress_mndatry_fle_bndle_flg)
#                             print('non mandatory missing file cnt')
#                             print(self.gcs_egress_fle_non_mndatry_missing_cnt)
#                             print('non mandatory missing file list')
#                             print(self.gcs_egress_fle_non_mndatry_missing_lst)
#                             print('mandatory missing file')
#                             print(self.gcs_egress_mndatry_missing_fle_lst)
#                             print('mandatory exist file')
#                             print(self.gcs_egress_mndatry_exist_fle_lst)
                            file_ingstn_prcs_ts=None
                            token_id=None
                            status='completed'
                            err_msg='NA'
                            client = bigquery.Client()
                            if return_message=='success':
                                for key,val_dict in self.egress_collect_file_in_ord.items():
                                    file_ingstn_prcs_ts=datetime.now()
                                    token_id=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
#                                     print(key)
#                                     print(val_dict)
                                    local_secret_id=''
                                    local_secret_ver=''
                                    local_server_nm=''
                                    local_server_usr_id=''
                                    local_src_gcs_bucket_path=''
                                    local_gcs_src_file_name=''
                                    local_gcs_arch_file_name=''
                                    local_src_srvr_path=''
                                    local_azure_tenant_id=''
                                    local_server_type=''
                                    local_file_pattern=''
                                    local_arch_gcs_bucket_path=''
                                    local_gcs_src_bucket=''
                                    local_gcs_src_path=''
                                    local_gcs_arch_bucket=''
                                    local_gcs_arch_path=''
                                    for key1,val in val_dict.items():
#                                         print(f'{key1}:{val}')
                                        if key1=='gcs_arch_file_name':
                                            local_gcs_arch_file_name=val
                                        if key1=='gcs_src_bucket':
                                            local_gcs_src_bucket=val
                                        if key1=='gcs_src_path':
                                            local_gcs_src_path=val
                                        if key1=='gcs_arch_bucket':
                                            local_gcs_arch_bucket=val
                                        if key1=='gcs_arch_path':
                                            local_gcs_arch_path=val
                                        if key1=='secret_id':
                                            local_secret_id=val
                                        if key1=='secret_ver':
                                            local_secret_ver=val
                                        if key1=='server_nm':
                                            local_server_nm=val
                                        if key1=='server_usr_id':
                                            local_server_usr_id=val
                                        if key1=='src_gcs_bucket_path':
                                            local_src_gcs_bucket_path=val
                                        if key1=='gcs_src_file_name':
                                            local_gcs_src_file_name=val
                                        if key1=='src_srvr_path':
                                            local_src_srvr_path=val
                                        if key1=='azure_tenant_id':
                                            local_azure_tenant_id=val
                                        if key1=='server_type':
                                            local_server_type=val
                                        if key1=='file_pattern':
                                            local_file_pattern=val
                                        if key1=='arch_gcs_bucket_path':
                                            local_arch_gcs_bucket_path=val
                                    if local_server_type.lower()=='unix':
                                        if self.gcs_egress_mndatry_fle_bndle_flg=='Y' and local_file_pattern in self.gcs_egress_mndatry_exist_fle_lst: 
                                            pass
                                        else:
                                            print("i am in egress_sftp_unix_path_process")
                                            return_message=eu.egress_sftp_unix_path_process(self,local_server_nm,local_server_usr_id,local_src_gcs_bucket_path+local_gcs_src_file_name,local_src_srvr_path)   
                                            if return_message!='success':
                                                break
                                            else:
                                                sql_100="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+local_src_srvr_path+local_gcs_src_file_name+"','"+local_src_gcs_bucket_path+local_gcs_src_file_name+"','"+local_file_pattern+"',"+str(0)+","+str(0)+",'"+self.yarn_app_id+"','"+token_id+"','"+status+"','"+err_msg+"',cast('"+str(file_ingstn_prcs_ts)+"' as datetime),current_datetime,current_datetime,current_datetime)"
                                                r_101=client.query(sql_100).result()
#                                                 print('arch vinoth unix')
#                                                 print(local_gcs_src_bucket)
#                                                 print(local_gcs_src_path+local_gcs_src_file_name)
#                                                 print(local_gcs_arch_bucket)
#                                                 print(local_gcs_arch_path+local_gcs_arch_file_name)
#                                                 return_message=self.move_blob(local_gcs_src_bucket,local_gcs_src_path+local_gcs_src_file_name,local_gcs_arch_bucket,local_gcs_arch_path+local_gcs_arch_file_name)
                                    elif local_server_type.lower()=='azure':
                                        if self.gcs_egress_mndatry_fle_bndle_flg=='Y' and local_file_pattern in self.gcs_egress_mndatry_exist_fle_lst:
                                            pass
                                        else:
                                            return_message=eu.egress_file_to_aure_storage(self,local_azure_tenant_id,local_server_usr_id,local_server_nm,local_src_srvr_path,local_src_gcs_bucket_path+local_gcs_src_file_name)
                                            if return_message!='success':
                                                break
                                            else:
                                                sql_100="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+local_src_srvr_path+local_gcs_src_file_name+"','"+local_src_gcs_bucket_path+local_gcs_src_file_name+"','"+local_file_pattern+"',"+str(0)+","+str(0)+",'"+self.yarn_app_id+"','"+token_id+"','"+status+"','"+err_msg+"',cast('"+str(file_ingstn_prcs_ts)+"' as datetime),current_datetime,current_datetime,current_datetime)"
                                                r_101=client.query(sql_100).result()
                                                #print('arch vinoth azure')
                                                print(local_gcs_src_bucket)
                                                print(local_gcs_src_path+local_gcs_src_file_name)
                                                print(local_gcs_arch_bucket)
                                                print(local_gcs_arch_path+local_gcs_arch_file_name)
                                    return_message=self.move_blob(local_gcs_src_bucket,local_gcs_src_path+local_gcs_src_file_name,local_gcs_arch_bucket,local_gcs_arch_path+local_gcs_arch_file_name)
                                if return_message=='success':
                                    return_message=iu.final_ingstn_job_status_update(self)
            else:
                return_message="Process Type must be (Egress) and ingsth_typ must be (gcs)"
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
        
    
          
    
    def tpt_egress_src_to_trgt_entry_valdtn(self,col_refrn_nm,src_tbl,trgt_tbl):
        """
    Validates the source to target mapping for a specified column.

    This method checks if the source column exists in the target table mapping and validates
    the target table alias column name for any discrepancies.

    Args:
        col_refrn_nm (str): The reference name of the column being validated.
        src_tbl (str): The full name of the source table in the format 'project.dataset.table'.
        trgt_tbl (str): The name of the target table.

    Returns:
        str: A message indicating the result of the validation process.
        """
        from google.cloud import bigquery
        import traceback
        import re
        
        return_message='success'
        
        c=bigquery.Client()
        project_nm=src_tbl.split('.')[0]
        dataset_nm=src_tbl.split('.')[1]
        table_nm=src_tbl.split('.')[2]
        try:
        
            sql_1="select a.src_obj_col_nm,b.column_name,a.trgt_tbl_alias_col_nm from (select src_obj_col_nm,trgt_tbl_alias_col_nm from "+self.fdl_src_trgt_mapping_full_path+" where src_obj_nm_1='"+src_tbl+            "' and trgt_tbl_nm='"+trgt_tbl+"' and actv_flg='Y') a left join (SELECT column_name from "+project_nm+"."+dataset_nm+            ".INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME='"+table_nm+"') b on a.src_obj_col_nm=b.column_name"
            
        
            r_sql_1=c.query(sql_1).result()
        
            if r_sql_1.total_rows == 0:
                return_message='No Entry'
            else:
                for r in r_sql_1:
                    if r.column_name is None:
                        return_message='Column mismatch'
                    if r.trgt_tbl_alias_col_nm is not None:
                        if r.trgt_tbl_alias_col_nm.strip()!='' and (re.match(r"^\d", r.trgt_tbl_alias_col_nm) or re.match(r"^\d+$", r.trgt_tbl_alias_col_nm)):
                            self.egress_tpt_col_valdtn_err_dtl['src_trgt_mapping_trgt_tbl_alias_col_nm_err']=self.egress_tpt_col_valdtn_err_dtl.get('src_trgt_mapping_trgt_tbl_alias_col_nm_err','')+col_refrn_nm+","
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
    
    def tpt_egress_col_lvl_valdtn(self):
        """
    Validates the column-level settings for the egress process.

    This method checks various parameters related to the egress process, ensuring that they are
    correctly set and not null or empty.

    Returns:
        str: A message indicating the result of the validation process.
        """
        import traceback
        import re
        return_message='success'
        self.egress_tpt_col_valdtn_err_dtl={}
        try:
            if self.fdp_ingstn_typ==None:
                self.egress_tpt_col_valdtn_err_dtl['ingstn_typ_err']="(ingestion type must be TPT),"
            elif self.fdp_ingstn_typ.strip()=='' or self.fdp_ingstn_typ not in ('tpt','Tpt','TPT'):
                self.egress_tpt_col_valdtn_err_dtl['ingstn_typ_err']="(ingestion type must be TPT),"
            if self.fdp_ingstn_jdbc_srvr_nm==None:
                self.egress_tpt_col_valdtn_err_dtl['jdbc_srvr_nm_err']="(Server Name cannot be None/null),"
            elif self.fdp_ingstn_jdbc_srvr_nm.strip()=='':
                self.egress_tpt_col_valdtn_err_dtl['jdbc_srvr_nm_err']="(Server Name cannot be space/empty),"
            if self.fdp_ingstn_jdbc_usr_id==None:
                self.egress_tpt_col_valdtn_err_dtl['jdbc_usr_id_err']="(Server User ID cannot be None/null),"
            elif self.fdp_ingstn_jdbc_usr_id.strip()=='':
                self.egress_tpt_col_valdtn_err_dtl['jdbc_usr_id_err']="(Server User ID cannot be space/empty),"
            if self.fdp_secret_id == None:
                self.egress_tpt_col_valdtn_err_dtl['secret_id_err']="(Secret ID column cannot be None/Null),"
            elif self.fdp_secret_id.strip() == '':
                self.egress_tpt_col_valdtn_err_dtl['secret_id_err']="(Secret ID column cannot be space/empty),"
            if self.fdp_secret_version == None:
                self.egress_tpt_col_valdtn_err_dtl['secret_version_err']="(Secret version column cannot be space/empty),"
            elif self.fdp_secret_version <=0:
                self.egress_tpt_col_valdtn_err_dtl['secret_version_err']="(Secret version column cannot be Zero/Negative number),"
            if self.tpt_tmplte_fle_path == '':
                self.egress_tpt_col_valdtn_err_dtl['tpt_tmplt_fle_path_err']="(Use latest sys Configuration file from FDM Framework folder. Tpt Template path is missing),"
            if self.tpt_bucket_name == '':
                self.egress_tpt_col_valdtn_err_dtl['tpt_bucket_name_err']="(TPT template gcs Bucket name missing, use latest sys configuration from FDM Framework branch),"
            i=0
            j=len(self.ingstn_dict)
            while i<j:
                if self.ingstn_dict[i]['td_stg_tbl_suffx']==None:
                    self.egress_tpt_col_valdtn_err_dtl['td_stg_tbl_suffx_err']=self.egress_tpt_col_valdtn_err_dtl.get('td_stg_tbl_suffx_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                elif self.ingstn_dict[i]['td_stg_tbl_suffx'].strip()=='':
                    self.egress_tpt_col_valdtn_err_dtl['td_stg_tbl_suffx_err']=self.egress_tpt_col_valdtn_err_dtl.get('td_stg_tbl_suffx_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['td_stg_tbl_drp_ind']==None:
                    self.egress_tpt_col_valdtn_err_dtl['td_stg_tbl_drp_ind_err']=self.egress_tpt_col_valdtn_err_dtl.get('td_stg_tbl_drp_ind_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                elif self.ingstn_dict[i]['td_stg_tbl_drp_ind'].strip()=='':
                    self.egress_tpt_col_valdtn_err_dtl['td_stg_tbl_drp_ind_err']=self.egress_tpt_col_valdtn_err_dtl.get('td_stg_tbl_drp_ind_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['tpt_td_tbl_trnc_ld']==None:
                    self.egress_tpt_col_valdtn_err_dtl['tpt_td_tbl_trnc_ld_err']=self.egress_tpt_col_valdtn_err_dtl.get('tpt_td_tbl_trnc_ld_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['src_tbl_full_path']==None:
                    self.egress_tpt_col_valdtn_err_dtl['src_tbl_full_path_err']=self.egress_tpt_col_valdtn_err_dtl.get('src_tbl_full_path_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                elif self.ingstn_dict[i]['src_tbl_full_path'].strip()=='':
                    self.egress_tpt_col_valdtn_err_dtl['src_tbl_full_path_err']=self.egress_tpt_col_valdtn_err_dtl.get('src_tbl_full_path_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                elif len(self.ingstn_dict[i]['src_tbl_full_path'].split('.'))!=2:
                    self.egress_tpt_col_valdtn_err_dtl['src_tbl_full_path_err']=self.egress_tpt_col_valdtn_err_dtl.get('src_tbl_full_path_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    
                return_message=self.tpt_egress_src_to_trgt_entry_valdtn(self.ingstn_dict[i]['col_refrn_nm'],self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],self.ingstn_dict[i]['src_tbl_full_path'])
                if return_message not in ('success','No Entry','Column mismatch'):
                    break
                elif return_message == 'Failed':
                    self.egress_tpt_col_valdtn_err_dtl['src_to_trgt_mapping_err']=self.egress_tpt_col_valdtn_err_dtl.get('src_to_trgt_mapping_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                elif return_message == 'Column mismatch':
                    self.egress_tpt_col_valdtn_err_dtl['src_to_trgt_mapping_err']=self.egress_tpt_col_valdtn_err_dtl.get('src_to_trgt_mapping_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                
                i=i+1
            
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
    
    def tpt_egress_prevaldtn(self):
        """
    Performs pre-validation checks for the egress process.

    This method calls the column-level validation and aggregates any errors found during the process.

    Returns:
        str: A message indicating the result of the pre-validation process.
        """
        import traceback
        import re
        return_message='success'
        return_message_temp=''
        try:
            return_message=self.tpt_egress_col_lvl_valdtn()
            if len(self.egress_tpt_col_valdtn_err_dtl)!=0:
                if self.egress_tpt_col_valdtn_err_dtl.get('tpt_tmplt_fle_path_err','')!='':
                    return_message_temp=return_message_temp+self.egress_tpt_col_valdtn_err_dtl['tpt_tmplt_fle_path_err'][:-1]
                if self.egress_tpt_col_valdtn_err_dtl.get('tpt_bucket_name_err','')!='':
                    return_message_temp=return_message_temp+self.egress_tpt_col_valdtn_err_dtl['tpt_bucket_name_err'][:-1]
                if self.egress_tpt_col_valdtn_err_dtl.get('ingstn_typ_err','')!='':
                    return_message_temp=return_message_temp+self.egress_tpt_col_valdtn_err_dtl['ingstn_typ_err'][:-1]
                if self.egress_tpt_col_valdtn_err_dtl.get('jdbc_srvr_nm_err','')!='':
                    return_message_temp=return_message_temp+self.egress_tpt_col_valdtn_err_dtl['jdbc_srvr_nm_err'][:-1]
                if self.egress_tpt_col_valdtn_err_dtl.get('jdbc_usr_id_err','')!='':
                    return_message_temp=return_message_temp+self.egress_tpt_col_valdtn_err_dtl['jdbc_usr_id_err'][:-1]
                if self.egress_tpt_col_valdtn_err_dtl.get('secret_id_err','')!='':
                    return_message_temp=return_message_temp+self.egress_tpt_col_valdtn_err_dtl['secret_id_err'][:-1]
                if self.egress_tpt_col_valdtn_err_dtl.get('secret_version_err','')!='':
                    return_message_temp=return_message_temp+self.egress_tpt_col_valdtn_err_dtl['secret_version_err'][:-1]
                if self.egress_tpt_col_valdtn_err_dtl.get('td_stg_tbl_drp_ind_err','')!='':
                    return_message_temp=return_message_temp+"(Teradata stage table drop indicator cannot be numm or Empty Y/N, impacted col_refrn_nm -->"+self.egress_tpt_col_valdtn_err_dtl['td_stg_tbl_drp_ind_err'][:-1]+") " 
                if self.egress_tpt_col_valdtn_err_dtl.get('td_stg_tbl_suffx_err','')!='':
                    return_message_temp=return_message_temp+"(Teradata stage table suffix value cannot by null or empty, impacted col_refrn_nm -->"+self.egress_tpt_col_valdtn_err_dtl['td_stg_tbl_suffx_err'][:-1]+") "
                if self.egress_tpt_col_valdtn_err_dtl.get('tpt_td_tbl_trnc_ld_err','')!='':
                    return_message_temp=return_message_temp+"(You have to mention Y/N in the column tpt_td_tbl_trnc_ld Y means truncate and load N means do not truncate, impacted col_refrn_nm -->"+self.egress_tpt_col_valdtn_err_dtl['tpt_td_tbl_trnc_ld_err'][:-1]+") "
                if self.egress_tpt_col_valdtn_err_dtl.get('src_tbl_full_path_err','')!='':
                    return_message_temp=return_message_temp+"(Target TD table column cannot be None/Space/Empty and it must have database.tablename format, impacted col_refrn_nm -->"+self.egress_tpt_col_valdtn_err_dtl['src_tbl_full_path_err'][:-1]+") "
                if self.egress_tpt_col_valdtn_err_dtl.get('src_to_trgt_mapping_err','')!='':
                    return_message_temp=return_message_temp+"(Source to Target Mapping entry is missing or column mismatch between source table, impacted col_refrn_nm -->"+self.egress_tpt_col_valdtn_err_dtl['src_to_trgt_mapping_err'][:-1]+") "
                if self.egress_tpt_col_valdtn_err_dtl.get('src_trgt_mapping_trgt_tbl_alias_col_nm_err','')!='':
                    return_message_temp=return_message_temp+"(Source to Target Mapping Target table Alias column cannot start with numeric or cannot be empty/space, impacted col_refrn_nm -->"+self.egress_tpt_col_valdtn_err_dtl['src_trgt_mapping_trgt_tbl_alias_col_nm_err'][:-1]+") "
         
        
            if return_message_temp!='':
                return_message=return_message_temp
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message

    def tpt_param_value_prep(self,dict_index):
        """
    Prepares parameters for the Teradata Parallel Transporter (TPT) process.

    This method constructs various SQL queries and parameters needed for the TPT process
    based on the provided index in the ingestion dictionary.

    Args:
        dict_index (int): The index of the entry in the ingestion dictionary.

    Returns:
        str: A message indicating the result of the preparation process.
        """
        import traceback
        import re
        from google.cloud import bigquery
        self.tpt_param_dict={}
        data_extract_sql=''
        file_struct=''
        tbl_struct=''
        trgt_tbl_insrt_sql=''
        trgt_tbl_sel_sql=''
        teradata_final_sql=''
        return_message='success'
        c=bigquery.Client()
        try:
            self.tpt_param_dict['UserPassword']=self.non_private_entry_key.strip()
            self.tpt_param_dict['UserName']=self.fdp_ingstn_jdbc_usr_id
            self.tpt_param_dict['TdpId']=self.fdp_ingstn_jdbc_srvr_nm
            self.tpt_param_dict['PrivateLogName']=self.ingstn_dict[dict_index]['tbl_nm']+"_"+self.ingstn_dict[dict_index]['td_stg_tbl_suffx']+"_tptload_log"
            self.tpt_param_dict['TargetTable']=self.ingstn_dict[dict_index]['src_tbl_full_path']+"_"+self.ingstn_dict[dict_index]['td_stg_tbl_suffx']
            self.tpt_param_dict['LogTable']=self.ingstn_dict[dict_index]['src_tbl_full_path']+"_"+self.ingstn_dict[dict_index]['td_stg_tbl_suffx']+"_log"
            self.tpt_param_dict['ErrorTable1']=self.ingstn_dict[dict_index]['src_tbl_full_path']+"_"+self.ingstn_dict[dict_index]['td_stg_tbl_suffx']+"_err1"
            self.tpt_param_dict['ErrorTable2']=self.ingstn_dict[dict_index]['src_tbl_full_path']+"_"+self.ingstn_dict[dict_index]['td_stg_tbl_suffx']+"_err2"
            self.tpt_param_dict['yarn_id']=self.yarn_app_id
            
            sql_2=" select src_obj_nm_1,trgt_tbl_nm,src_obj_col_nm,src_obj_col_datatyp,trgt_tbl_col_nm,trgt_tbl_datatyp,trgt_tbl_alias_col_nm from "+            self.fdl_src_trgt_mapping_full_path+" where src_obj_nm_1='"+self.my_dict[self.ingstn_dict[dict_index]['col_refrn_nm']]+            "' and trgt_tbl_nm='"+self.ingstn_dict[dict_index]['src_tbl_full_path']+"' and actv_flg='Y'"
            
            r_sql_2=c.query(sql_2).result()
            
            for r in r_sql_2:
                trgt_tbl_col_nm_temp=None
                #below code is to prepare Data extract query from Bigquery egress view
                # data_extract_sql=data_extract_sql+"coalesce(cast("+r.src_obj_col_nm+" as string),''),'||~||',"
                data_extract_sql=data_extract_sql+"coalesce(case when cast("+str(r.src_obj_col_nm)+" as string)='' then 'NON_EXISTING_VALUE' else cast("+str(r.src_obj_col_nm)+" as string) end,''),'||~||',"
                if r.trgt_tbl_alias_col_nm is not None:
                    trgt_tbl_col_nm_temp=r.trgt_tbl_alias_col_nm
                else:
                    trgt_tbl_col_nm_temp=r.trgt_tbl_col_nm
                file_struct=file_struct+":"+trgt_tbl_col_nm_temp+","
                if r.trgt_tbl_datatyp.lower().startswith('varchar'):
                    tbl_struct=tbl_struct+trgt_tbl_col_nm_temp+" "+r.trgt_tbl_datatyp+","
                elif r.trgt_tbl_datatyp.lower().startswith('character'):
                    tbl_struct=tbl_struct+trgt_tbl_col_nm_temp+" "+r.trgt_tbl_datatyp.replace('character','varchar')+","
                elif r.trgt_tbl_datatyp.lower().startswith('char'):
                    tbl_struct=tbl_struct+trgt_tbl_col_nm_temp+" "+r.trgt_tbl_datatyp.replace('char','varchar')+","
                else:
                    tbl_struct=tbl_struct+trgt_tbl_col_nm_temp+" varchar(50),"
                trgt_tbl_insrt_sql=trgt_tbl_insrt_sql+r.trgt_tbl_col_nm+","
                if r.trgt_tbl_datatyp.lower().startswith('varchar') or r.trgt_tbl_datatyp.lower().startswith('char'):
                    # trgt_tbl_sel_sql=trgt_tbl_sel_sql+trgt_tbl_col_nm_temp+","
                    trgt_tbl_sel_sql=trgt_tbl_sel_sql+"case when "+trgt_tbl_col_nm_temp+"='NON_EXISTING_VALUE' then '' else "+trgt_tbl_col_nm_temp+" end as "+trgt_tbl_col_nm_temp+","
                elif r.trgt_tbl_datatyp.lower().startswith('timestamp'):
                    trgt_tbl_sel_sql=trgt_tbl_sel_sql+"cast(substr("+trgt_tbl_col_nm_temp+",1,26) as "+r.trgt_tbl_datatyp+") as "+r.trgt_tbl_col_nm+","
                else:
                    trgt_tbl_sel_sql=trgt_tbl_sel_sql+"cast("+trgt_tbl_col_nm_temp+" as "+r.trgt_tbl_datatyp+") as "+r.trgt_tbl_col_nm+","
            if self.ingstn_dict[dict_index]['tpt_td_tbl_trnc_ld'].lower() == 'y':     
                teradata_final_sql="delete from "+self.ingstn_dict[dict_index]['src_tbl_full_path']+";\n.IF ERRORLEVEL = 0 THEN insert into "+self.ingstn_dict[dict_index]['src_tbl_full_path']+" ("+trgt_tbl_insrt_sql[:-1]+") select "+trgt_tbl_sel_sql[:-1]+" from "                +self.tpt_param_dict['TargetTable']+";"
            else:
                teradata_final_sql="insert into "+self.ingstn_dict[dict_index]['src_tbl_full_path']+"("+trgt_tbl_insrt_sql[:-1]+") select "+trgt_tbl_sel_sql[:-1]+" from "                +self.tpt_param_dict['TargetTable']+";"
            if self.ingstn_dict[dict_index]['td_stg_tbl_drp_ind'].lower() == 'y':
                teradata_final_sql=teradata_final_sql+"\n"+".IF ERRORLEVEL = 0 THEN drop table "+self.tpt_param_dict['TargetTable']+";"
            self.tpt_param_dict['teradata_final_sql']=teradata_final_sql
            print(teradata_final_sql)
            file_struct=file_struct[:-1]
            tbl_struct=tbl_struct[:-1]
            self.tpt_param_dict['file_struct']=file_struct
            self.tpt_param_dict['tbl_struct']=tbl_struct
            if self.ingstn_dict[dict_index]['egress_custm_where_clause']==None:
                data_extract_sql="select CONCAT("+data_extract_sql[:-9]+") cols from "+self.my_dict[self.ingstn_dict[dict_index]['col_refrn_nm']]
            elif self.ingstn_dict[dict_index]['egress_custm_where_clause'].strip()!='':
                data_extract_sql="select CONCAT("+data_extract_sql[:-9]+") cols from "+self.my_dict[self.ingstn_dict[dict_index]['col_refrn_nm']]+" "+self.ingstn_dict[dict_index]['egress_custm_where_clause']
            print(data_extract_sql)
            self.tpt_param_dict['data_extract_sql']=data_extract_sql
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        
        return return_message
    
    def tpt_bigquery_data_extract(self,dict_index):
        """
    Extracts data from BigQuery based on the prepared SQL.

    This method executes the data extraction SQL and saves the results to a local file.

    Args:
        dict_index (int): The index of the entry in the ingestion dictionary.

    Returns:
        str: A message indicating the result of the data extraction process.
        """
        import traceback
        import re
        import pandas as pd
        import csv
        import os
        from google.cloud import bigquery
        return_message='success'
        c=bigquery.Client()
        data_local_path='/tmp/data_'+self.ingstn_dict[dict_index]['tbl_nm']+".txt"
        self.tpt_param_dict['data_local_path']=data_local_path
        self.tpt_param_dict['directorypath']="/tmp/"
        self.tpt_param_dict['FileName']="data_"+self.ingstn_dict[dict_index]['tbl_nm']+".txt"
        try:
            data_sql=self.tpt_param_dict['data_extract_sql']
            r_data_sql=c.query(data_sql).to_dataframe()
            if r_data_sql.empty:
                data_extract_status='empty'
                self.tpt_param_dict['data_extract_status']=data_extract_status
            else:
                self.tpt_param_dict['src_total_record']=len(r_data_sql)
                r_data_sql.to_csv(data_local_path, quoting=csv.QUOTE_NONE, quotechar='', escapechar='\\', sep='}', index=False)
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        
        return return_message
    
    def tpt_tmplt_read_from_gcs(self,bucket_name, file_name):
        """
    Reads a template file from Google Cloud Storage (GCS).

    This method downloads the specified file from GCS and stores its content in the instance variable.

    Args:
        bucket_name (str): The name of the GCS bucket.
        file_name (str): The name of the file to download.

    Returns:
        str: A message indicating the result of the read operation.
        """
        import traceback
        import re
        from google.cloud import storage
        client = storage.Client()
        return_message='success'
        self.tpt_tmplt_content=''
        try:
            bucket = client.get_bucket(bucket_name)
            blob = bucket.blob(file_name)
            self.tpt_tmplt_content = blob.download_as_text()
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
    
    def bteq_tmplt_read_from_gcs(self,bucket_name, file_name):
        """
    Reads a BTEQ template file from Google Cloud Storage (GCS).

    This method downloads the specified BTEQ file from GCS and stores its content in the instance variable.

    Args:
        bucket_name (str): The name of the GCS bucket.
        file_name (str): The name of the BTEQ file to download.

    Returns:
        str: A message indicating the result of the read operation.
        """
        import traceback
        import re
        from google.cloud import storage
        client = storage.Client()
        return_message='success'
        self.bteq_tmplt_content=''
        try:
            bucket = client.get_bucket(bucket_name)
            blob = bucket.blob(file_name)
            self.bteq_tmplt_content = blob.download_as_text()
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
    
    def replace_string(self,content, search_string, replace_value):
        """
    Replaces occurrences of a search string in the content with a specified value.

    Args:
        content (str): The original content.
        search_string (str): The string to search for.
        replace_value (str): The value to replace the search string with.

    Returns:
        str: The updated content with replacements made.
        """
        import re
        updated_content = re.sub(r'<{}>'.format(search_string), replace_value, content)
        return updated_content
    
    def write_file(self,content, output_path):
        """
    Writes content to a specified file.

    Args:
        content (str): The content to write to the file.
        output_path (str): The path where the file will be created.

    Returns:
        str: A message indicating the result of the write operation.
        """
        import traceback
        import re
        return_message='success'
        try:
            with open(output_path, 'w') as file:
                file.write(content)
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
    
    
    def tpt_tmplt_prep(self,dict_index):
        """
    Prepares the TPT template by reading from GCS and replacing placeholders.

    Args:
        dict_index (int): The index of the entry in the ingestion dictionary.

    Returns:
        str: A message indicating the result of the preparation process.
        """
        import traceback
        import re
        return_message='success'
        tpt_script_local_path="/tmp/tpt_"+self.ingstn_dict[dict_index]['tbl_nm']+"_"+self.ingstn_dict[dict_index]['td_stg_tbl_suffx']+".txt"
        self.tpt_param_dict['tpt_script_local_path']=tpt_script_local_path
        try:
            return_message=self.tpt_tmplt_read_from_gcs(self.tpt_bucket_name,self.tpt_tmplte_fle_path)
            if return_message=='success':
                for key1,val in self.tpt_param_dict.items():
                    self.tpt_tmplt_content=self.replace_string(self.tpt_tmplt_content,key1,str(val))
                return_message=self.write_file(self.tpt_tmplt_content,tpt_script_local_path)
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
    
    def bteq_tmplt_prep(self,dict_index):
        """
    Prepares the BTEQ template by reading from GCS and replacing placeholders.

    Args:
        dict_index (int): The index of the entry in the ingestion dictionary.

    Returns:
        str: A message indicating the result of the preparation process.
        """
        import traceback
        import re
        return_message='success'
        bteq_script_local_path="/tmp/bteq_"+self.ingstn_dict[dict_index]['tbl_nm']+"_"+self.ingstn_dict[dict_index]['td_stg_tbl_suffx']+".txt"
        self.tpt_param_dict['bteq_script_local_path']=bteq_script_local_path
        self.tpt_param_dict['Teradata_base_database']=self.ingstn_dict[dict_index]['src_tbl_full_path'].split('.')[0]
        try:
            return_message=self.bteq_tmplt_read_from_gcs(self.tpt_bucket_name,self.bteq_tmplte_fle_path)
            if return_message=='success':
                for key1,val in self.tpt_param_dict.items():
                    self.bteq_tmplt_content=self.replace_string(self.bteq_tmplt_content,key1,str(val))
                return_message=self.write_file(self.bteq_tmplt_content,bteq_script_local_path)
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
    
    def upload_file_to_gcs(self,local_file_path, gcs_bucket_name, gcs_object_name):
        """
    Uploads a local file to Google Cloud Storage (GCS).

    Args:
        local_file_path (str): The path of the local file to upload.
        gcs_bucket_name (str): The name of the GCS bucket.
        gcs_object_name (str): The name of the object in GCS.

    Returns:
        None
        """
        import re
        from google.cloud import storage
        client = storage.Client()
        bucket = client.get_bucket(gcs_bucket_name)
        blob = bucket.blob(gcs_object_name)
        blob.upload_from_filename(local_file_path)

    def tpt_clean_up_local_path(self,local_path_with_file_name):
        """
    Cleans up the local file by removing it.

    Args:
        local_path_with_file_name (str): The path of the file to remove.

    Returns:
        None
        """
        import os
        os.remove(local_path_with_file_name)
    
    def tpt_exec_process(self,dict_index,connct_key):
        """
    Executes the Teradata Parallel Transporter (TPT) process.

    This method creates a directory for the TPT job, runs the TPT command, and logs the output.

    Args:
        dict_index (int): The index of the entry in the ingestion dictionary.
        connct_key (str): A unique key for the connection.

    Returns:
        str: A message indicating the result of the execution process.
        """
        import traceback
        import re
        import os
        import codecs
        return_message='success'
        try:
            create_main_folder="/tmp/"+self.ingstn_dict[dict_index]['tbl_nm']+"_"+connct_key
            tpt_job_level_log_file="/tmp/tpt_log_"+self.ingstn_dict[dict_index]['tbl_nm']+"_"+self.ingstn_dict[dict_index]['td_stg_tbl_suffx']+"_"+connct_key+".txt"
            self.tpt_param_dict['tpt_job_level_log_file']=tpt_job_level_log_file.split('/')[2]
            os.makedirs(create_main_folder)
            script_path=self.tpt_param_dict['tpt_script_local_path']
            tpt_command = f'tbuild -f {script_path} -r {create_main_folder} -L {create_main_folder} > {tpt_job_level_log_file} 2>&1'
            status_code=os.system(tpt_command)
            with codecs.open(tpt_job_level_log_file,"r",encoding='utf-8', errors='ignore') as file:
                print(file.readlines())
            if status_code!=0:
                return_message='TPT script failed with status code of '+str(status_code)
            self.tpt_clean_up_local_path(self.tpt_param_dict['data_local_path'])
            self.upload_file_to_gcs(tpt_job_level_log_file,self.tpt_bucket_name,self.tpt_script_log_path+tpt_job_level_log_file.split('/')[2])
            
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message

    def bteq_rec_cnt_logic(self,bteq_job_level_log_file):
        """
    Processes the BTEQ job log to extract record counts.

    This method reads the BTEQ log file and updates the total record count in the parameter dictionary.

    Args:
        bteq_job_level_log_file (str): The path to the BTEQ job log file.

    Returns:
        str: A message indicating the result of the record count logic.
        """
        import re
        return_message='success'
        with open(bteq_job_level_log_file, "r") as file:
            log_lines = file.readlines()
            print(log_lines)
            
        delete_completed_line = None
        insert_completed_line = None
        
        for line in log_lines:
            delete_match = re.search(r"Delete completed\.\s*(\d+) rows removed", line)
            if re.search(r"Insert completed. No rows added.", line):
                self.tpt_param_dict['total_record']=0
            else:
                insert_match = re.search(r"Insert completed\.\s*(\d+) rows added", line)
            
            if delete_match:
                delete_completed_line = line.strip()
            elif insert_match:
                insert_completed_line = line.strip()
        if insert_completed_line:
            match = re.search(r"\b(\d+)\b", insert_completed_line)
            if match:
                total_record = int(match.group(1))
                self.tpt_param_dict['total_record']=total_record  
            else:
                self.tpt_param_dict['total_record']=0
        else:
            self.tpt_param_dict['total_record']=0
                
                
    
    def bteq_exec_process(self,dict_index,connct_key):
        """
    Executes the BTEQ process.

    This method runs the BTEQ command and logs the output.

    Args:
        dict_index (int): The index of the entry in the ingestion dictionary.
        connct_key (str): A unique key for the connection.

    Returns:
        str: A message indicating the result of the execution process.
        """
        import traceback
        import re
        import os
        return_message='success'
        try:
            bteq_job_level_log_file="/tmp/bteq_log_"+self.ingstn_dict[dict_index]['tbl_nm']+"_"+self.ingstn_dict[dict_index]['td_stg_tbl_suffx']+"_"+connct_key+".txt"
            self.tpt_param_dict['bteq_job_level_log_file']=bteq_job_level_log_file.split('/')[2]
            script_path=self.tpt_param_dict['bteq_script_local_path']
            bteq_command = f'bteq < {script_path} > {bteq_job_level_log_file} 2>&1'
            status_code=os.system(bteq_command)
            if status_code!=0:
                return_message='BTEQ script failed with status code of '+str(status_code)
            self.bteq_rec_cnt_logic(bteq_job_level_log_file)
            self.upload_file_to_gcs(bteq_job_level_log_file,self.tpt_bucket_name,self.tpt_script_log_path+bteq_job_level_log_file.split('/')[2])
            
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
    
    def egress_process_tpt(self):
        """
    Orchestrates the egress process using TPT.

    This method performs various steps including validation, data extraction, and execution of TPT and BTEQ processes.

    Returns:
        str: A message indicating the result of the egress process.
        """
        import traceback
        import re
        from datetime import datetime
        from google.cloud import bigquery
        return_message='success'
        client=bigquery.Client()
        try:
            if self.fdp_prcs_typ.lower()=='Egress'.lower():
                commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
                commonUtil_class.clean_up_email_temp_tbl()
                if return_message=='success':
                    return_message,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
                    if return_message=='success':
                        return_message=self.tpt_egress_prevaldtn()
                        if return_message=='success':
                            i=0
                            j=len(self.ingstn_dict)
                            while i<j:
                                try:
                                    connct_key=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
                                    job_strt_tm=datetime.now()
                                    return_message=self.tpt_param_value_prep(i)
                                    if return_message=='success':
                                        return_message=self.tpt_bigquery_data_extract(i)
                                        if return_message=='success' and self.tpt_param_dict.get('data_extract_status','')=='':
                                            return_message=self.tpt_tmplt_prep(i)
                                            if return_message=='success':
                                                return_message=self.bteq_tmplt_prep(i)
                                                if return_message=='success':
                                                    return_message=self.tpt_exec_process(i,connct_key)
                                                    if return_message=='success':
                                                        return_message=self.bteq_exec_process(i,connct_key)
                                                        if return_message=='success':
                                                            if self.tpt_param_dict['src_total_record']!=self.tpt_param_dict['total_record']:
                                                                status='Abend'
                                                                err_msg="Record Count between GCP bigquery and Teradata target table insert count are not matching. --> check : gs://"+self.tpt_bucket_name+self.tpt_script_log_path+self.tpt_param_dict['tpt_job_level_log_file']+" and gs://"+self.tpt_bucket_name+self.tpt_script_log_path+self.tpt_param_dict['bteq_job_level_log_file']
                                                                print(err_msg)
                                                            else:
                                                                status='Completed'
                                                                err_msg="gs://"+self.tpt_bucket_name+self.tpt_script_log_path+self.tpt_param_dict['tpt_job_level_log_file']+" : gs://"+self.tpt_bucket_name+self.tpt_script_log_path+self.tpt_param_dict['bteq_job_level_log_file']
                                                                print(err_msg)
                                                            sql_insert="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[i]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str(self.tpt_param_dict['src_total_record'])+","+str(self.tpt_param_dict['total_record'])+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                                                            rs_sql_insert=client.query(sql_insert).result()
                                                        else:
                                                            break
                                                    else:
                                                        break
                                                else:
                                                    break
                                            else:
                                                break
                                        else:
                                            status="Completed"
                                            err_msg="No records to Extract from Bigquery Table"
                                            sql_insert="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[i]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str(0)+","+str(0)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                                            rs_sql_insert=client.query(sql_insert).result()
                                    else:
                                        break
                                    i=i+1
                                except:
                                    return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                                    break
                            if return_message=='success':
                                return_message=iu.final_ingstn_job_status_update(self)
                    
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        
        return return_message
                                
    def egress_process(self):
        """
    Orchestrates the egress process for data extraction and loading.

    This method handles different types of egress processes (BigQuery to BigQuery or file-based) and performs
    various validations, data extraction, and loading operations.

    Returns:
        str: A message indicating the result of the egress process.
        """

        from google.cloud import bigquery
        from datetime import datetime
        import traceback
        import re
        import os
        from google.cloud import storage
        import pyarrow.parquet as pq
        import pyarrow
        import csv
        import gzip
        from urllib.parse import urlparse
        import ingestionUtil as iu
        client=bigquery.Client()
        egress_process_typ_err=''
        egress_number_of_col_err=''
        egress_tbl_valdt_err=''
        egress_src_dtst_err=''
        mandatory_col_none_chk=''
        src_trgt_tbl_comp_err=''
        incrmnt_col_err=''
        return_message='success'
        return_message_temp=''
        try:
            print("egress process",self)
            if self.fdp_ingstn_typ.lower() == 'bq2bq'.lower() and self.fdp_prcs_typ.lower()=='Egress'.lower():
                #self.clean_up_email_temp_tbl(self.grp_prcs_nm,self.prcs_nm)
                commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
                commonUtil_class.clean_up_email_temp_tbl()
                if return_message=='success':
                    i=0
                    j=len(self.ingstn_dict)
                    while i<j:
                        mtdt_dict={}
                        col_chk=''
                        incrmnt_len=0
                        if self.ingstn_dict[i]['egress_incrmnt_col'] !=None and self.ingstn_dict[i]['egress_incrmnt_col'] !='':
                            incrmnt_len=len(self.ingstn_dict[i]['egress_incrmnt_col'].split(","))
                        col_chk=self.col_validation_in_metadata(self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],self.ingstn_dict[i]['egress_incrmnt_col'])
#                         print(col_chk)
                        if self.ingstn_dict[i]['num_of_columns'] == None or self.ingstn_dict[i]['egress_load_typ'] == None or self.ingstn_dict[i]['dtst_nm']==None:
                            mandatory_col_none_chk=mandatory_col_none_chk+self.ingstn_dict[i]['col_refrn_nm']+","
                        #ADDED ON 12/21/2022 to include tenant specific ENRV datasets. Removed Hardcoded dataset names
                        elif self.ingstn_dict[i]['egress_load_typ'].lower() not in ('t','ia','it') or self.ingstn_dict[i]['num_of_columns'] <= 0 or self.ingstn_dict[i]['dtst_nm'] not in (self.sys_conf_dataset_list):
                            if self.ingstn_dict[i]['egress_load_typ'].lower() not in ('t','ia','it'):
                                egress_process_typ_err=egress_process_typ_err+self.ingstn_dict[i]['col_refrn_nm']+","
                            if self.ingstn_dict[i]['num_of_columns'] <= 0:
                                egress_number_of_col_err=egress_number_of_col_err+self.ingstn_dict[i]['col_refrn_nm']+","
                            #ADDED ON 12/21/2022 to include tenant specific ENRV datasets. Removed Hardcoded dataset names
                            if self.ingstn_dict[i]['dtst_nm'] not in (self.sys_conf_dataset_list):
                                egress_src_dtst_err=egress_src_dtst_err+self.ingstn_dict[i]['col_refrn_nm']+","
                        elif (col_chk=='Failed' or self.ingstn_dict[i]['egress_incrmnt_col'] == None or                                incrmnt_len != 1) and                                self.ingstn_dict[i]['egress_load_typ'].lower() in ('ia','it') and                                col_chk.upper() in ('date','timestamp','datetime'):
                            incrmnt_col_err=incrmnt_col_err+self.ingstn_dict[i]['col_refrn_nm']+","
                        else:
                            return_message=self.tbl_existence_chk(self.ingstn_dict[i]['src_tbl_full_path'])
                            if return_message != 'success':
                                egress_tbl_valdt_err=egress_tbl_valdt_err+self.ingstn_dict[i]['col_refrn_nm']+","
                            else:
                                if self.ingstn_dict[i]['num_of_cols_mask'] is None and self.ingstn_dict[i]['envs_needed_mask'] is None: #Added to by pass the table check validation for masking
                                    return_message=self.tbl_comparison_chk(self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],                                    self.ingstn_dict[i]['src_tbl_full_path'],self.ingstn_dict[i]['num_of_columns'])
                                if return_message!='success':
                                    src_trgt_tbl_comp_err=src_trgt_tbl_comp_err+self.ingstn_dict[i]['col_refrn_nm']+","
                                else:
                                    if self.ingstn_dict[i]['envs_needed_mask'] is not None:
                                        if self.ingstn_dict[i]['envs_needed_mask'].strip()=='':
                                            self.ingstn_dict[i]['envs_needed_mask']=None
                                        else:
                                            env_list=self.ingstn_dict[i]['envs_needed_mask'].lower().split(",")
                                            print(env_list)
                                            if self.env not in env_list:
                                                self.ingstn_dict[i]['envs_needed_mask']=None
                                                self.ingstn_dict[i]['num_of_cols_mask']=None
                                    if self.ingstn_dict[i]['num_of_cols_mask'] is not None or self.ingstn_dict[i]['num_of_cols_mask']!=0  or self.ingstn_dict[i]['envs_needed_mask']!='' or self.ingstn_dict[i]['envs_needed_mask'] is not None:
                                        return_message=self.fdpMaskingHelper.masking_validation(i,self.ingstn_dict,self.env,self.fdp_mask_col_dtl_full_path,self.fdp_mask_col_func_ref_full_path  )
                                    if return_message=='success':
                                        connct_key=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
                                        job_strt_tm=str(datetime.now())
                                        total_src_rec_read=0
                                        before_load_trgt_cnt=0
                                        after_load_trgt_cnt=0
                                        status=''
                                        err_msg=''
                                        if self.ingstn_dict[i]['egress_load_typ'].lower() =='t':
                                            self.delete_table_function(self.ingstn_dict[i]['src_tbl_full_path'])
                                            if self.ingstn_dict[i]['num_of_cols_mask'] is not None and self.ingstn_dict[i]['envs_needed_mask'] is not None: 
                                                sel_stmt=self.fdpMaskingHelper.masking_helper(i,self.ingstn_dict,self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],self.fdp_mask_col_dtl_full_path,self.fdp_mask_col_func_ref_full_path)
                                            else:
                                                sel_stmt=eu.egress_sel_sql_formation(self,self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],'select')
                                            insrt_stmt=eu.egress_sel_sql_formation(self,self.ingstn_dict[i]['src_tbl_full_path'],'insert')
                                            sql_inrt=insrt_stmt+" "+sel_stmt
                                            rs_sql=client.query(sql_inrt).result()
                                            sql_rec_cnt="select count(*) cnt from "+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]
                                            rs_s=client.query(sql_rec_cnt).result()
                                            for r in rs_s:
                                                if rs_s.total_rows == 1:
                                                    total_src_rec_read=r.cnt
                                                else:
                                                    total_src_rec_read=0
                                            mtdt_dict=self.table_metadata_extract(self.ingstn_dict[i]['src_tbl_full_path'])
                                            after_load_trgt_cnt=mtdt_dict['row_count']
                                            if total_src_rec_read!=after_load_trgt_cnt:
                                                status="Abend"
                                                err_msg="Source and Target counts are not matching"
                                            elif total_src_rec_read==after_load_trgt_cnt and total_src_rec_read==0:
                                                status="Completed"
                                                err_msg="Zero records in source"
                                            elif total_src_rec_read==after_load_trgt_cnt and total_src_rec_read>0:
                                                status='Completed'
                                                err_msg='NA'
                                            sql_insert="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[i]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str(total_src_rec_read)+","+str(after_load_trgt_cnt)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,current_datetime,current_datetime)"
                                            rs_sql_insert=client.query(sql_insert).result()
                                        elif self.ingstn_dict[i]['egress_load_typ'].lower() =='it':
                                            min_range=''
                                            max_range=''
                                            sql_max="select coalesce(cast(max(src_tbl_max_rec_ts) as "+col_chk+"),'1900-01-01') as max_val from "                                        +self.ingst_abc_tbl_full_path+" where grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"                                        +self.prcs_nm+"' and trgt_lnd_tbl='"+self.ingstn_dict[i]['src_tbl_full_path']+"' and                                         fle_full_path='"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"' and                                         src_tbl_max_rec_ts is not null"
                                            print(sql_max)
                                            rs_sql_max=client.query(sql_max).result()
                                            for rs in rs_sql_max:
                                                max_val=rs.max_val
                                            if self.ingstn_dict[i]['num_of_cols_mask'] is not None and self.ingstn_dict[i]['envs_needed_mask'] is not None: 
                                                sel_stmt=self.fdpMaskingHelper.masking_helper(i,self.ingstn_dict,self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],self.fdp_mask_col_dtl_full_path,self.fdp_mask_col_func_ref_full_path)
                                            else:
                                                sel_stmt=eu.egress_sel_sql_formation(self,self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],'select')
                                            insrt_stmt=eu.egress_sel_sql_formation(self,self.ingstn_dict[i]['src_tbl_full_path'],'insert')
                                            total_src_rec_read_sql="select min_value,max_value,total_record from (select min("+self.ingstn_dict[i]['egress_incrmnt_col']+") as                                         min_value, max("                                        +self.ingstn_dict[i]['egress_incrmnt_col']+") as max_value,count(*) total_record from "                                        +self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+" where "+self.ingstn_dict[i]['egress_incrmnt_col']+                                        " > cast('"+str(max_val)+"' as "+col_chk+")) a where min_value is not null and max_value is not null"
                                            rs_total_src_rec_read_sql=client.query(total_src_rec_read_sql).result()
                                            if rs_total_src_rec_read_sql.total_rows == 1:
                                                for rs in rs_total_src_rec_read_sql:
                                                    total_src_rec_read=rs.total_record
                                                    min_range=str(rs.min_value)
                                                    max_range=str(rs.max_value)
                                                self.delete_table_function(self.ingstn_dict[i]['src_tbl_full_path'])
                                                sql_inrt=insrt_stmt+" "+sel_stmt+" where "+self.ingstn_dict[i]['egress_incrmnt_col']+                                        " > cast('"+str(max_val)+"' as "+col_chk+")"
                                            
                                                rs_sql=client.query(sql_inrt).result()
                                                mtdt_dict=self.table_metadata_extract(self.ingstn_dict[i]['src_tbl_full_path'])
                                                after_load_trgt_cnt=mtdt_dict['row_count']
                                            else:
                                                total_src_rec_read=0
                                                after_load_trgt_cnt=0
                                            if total_src_rec_read!=after_load_trgt_cnt:
                                                status="Abend"
                                                err_msg="Source and Target counts are not matching"
                                            elif total_src_rec_read==after_load_trgt_cnt and total_src_rec_read==0:
                                                status="Completed"
                                                err_msg="Zero records in source"
                                            elif total_src_rec_read==after_load_trgt_cnt and total_src_rec_read>0:
                                                status='Completed'
                                                err_msg='NA'
                                            if total_src_rec_read==0:
                                                sql_insert="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[i]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str(total_src_rec_read)+","+str(after_load_trgt_cnt)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                                                rs_sql_insert=client.query(sql_insert).result()
                                            else:
                                                sql_insert="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[i]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str(total_src_rec_read)+","+str(after_load_trgt_cnt)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,cast('"+min_range[0:26]+"' as datetime),cast('"+max_range[0:26]+"' as datetime))"
                                                rs_sql_insert=client.query(sql_insert).result()
                                        elif self.ingstn_dict[i]['egress_load_typ'].lower() =='ia':
                                            min_range=''
                                            max_range=''
                                            total_trgt_rec_cnt=0
                                            sql_max="select coalesce(cast(max(src_tbl_max_rec_ts) as "+col_chk+"),'1900-01-01') as max_val from "                                        +self.ingst_abc_tbl_full_path+" where grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"                                        +self.prcs_nm+"' and trgt_lnd_tbl='"+self.ingstn_dict[i]['src_tbl_full_path']+"' and                                         fle_full_path='"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"' and                                         src_tbl_max_rec_ts is not null"
    #                                         print(sql_max)
                                            rs_sql_max=client.query(sql_max).result()
                                            for rs in rs_sql_max:
                                                max_val=rs.max_val
                                            if self.ingstn_dict[i]['num_of_cols_mask'] is not None and self.ingstn_dict[i]['envs_needed_mask'] is not None: 
                                                sel_stmt=self.fdpMaskingHelper.masking_helper(i,self.ingstn_dict,self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],self.fdp_mask_col_dtl_full_path,self.fdp_mask_col_func_ref_full_path)
                                            else: 
                                                sel_stmt=eu.egress_sel_sql_formation(self,self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],'select')
                                            insrt_stmt=eu.egress_sel_sql_formation(self,self.ingstn_dict[i]['src_tbl_full_path'],'insert')
                                            total_src_rec_read_sql="select min("+self.ingstn_dict[i]['egress_incrmnt_col']+") as min_value, max("                                        +self.ingstn_dict[i]['egress_incrmnt_col']+") as max_value,count(*) total_record from "                                        +self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+" where "+self.ingstn_dict[i]['egress_incrmnt_col']+                                        " > cast('"+str(max_val)+"' as "+col_chk+")"
                                            rs_total_src_rec_read_sql=client.query(total_src_rec_read_sql).result()
                                            if rs_total_src_rec_read_sql.total_rows == 1:
                                                for rs in rs_total_src_rec_read_sql:
                                                    total_src_rec_read=rs.total_record
                                                    min_range=str(rs.min_value)
                                                    max_range=str(rs.max_value)
                                                #self.delete_table_function(self.ingstn_dict[i]['src_tbl_full_path'])
                                                mtdt_dict=self.table_metadata_extract(self.ingstn_dict[i]['src_tbl_full_path'])
                                                before_load_trgt_cnt=mtdt_dict['row_count']
                                                sql_inrt=insrt_stmt+" "+sel_stmt+" where "+self.ingstn_dict[i]['egress_incrmnt_col']+                                        " > cast('"+str(max_val)+"' as "+col_chk+")"
                                                rs_sql=client.query(sql_inrt).result()
                                                mtdt_dict=self.table_metadata_extract(self.ingstn_dict[i]['src_tbl_full_path'])
                                                after_load_trgt_cnt=mtdt_dict['row_count']
                                                total_trgt_rec_cnt=after_load_trgt_cnt-before_load_trgt_cnt
                                            else:
                                                total_src_rec_read=0
                                                total_trgt_rec_cnt=0
                                            if total_src_rec_read!=total_trgt_rec_cnt:
                                                status="Abend"
                                                err_msg="Source and Target counts are not matching"
                                            elif total_src_rec_read==total_trgt_rec_cnt and total_src_rec_read==0:
                                                status="Completed"
                                                err_msg="Zero records in source"
                                            elif total_src_rec_read==total_trgt_rec_cnt and total_src_rec_read>0:
                                                status='Completed'
                                                err_msg='NA'
                                            if total_src_rec_read==0:
                                                sql_insert="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[i]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str(total_src_rec_read)+","+str(total_trgt_rec_cnt)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                                                rs_sql_insert=client.query(sql_insert).result()
                                            else:
                                                sql_insert="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[i]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str(total_src_rec_read)+","+str(total_trgt_rec_cnt)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,cast('"+min_range[0:26]+"' as datetime),cast('"+max_range[0:26]+"' as datetime))"
                                                rs_sql_insert=client.query(sql_insert).result()
                                                                        
                        i=i+1
                    if mandatory_col_none_chk!='':
                        return_message_temp="("+mandatory_col_none_chk[:-1]+") --> column reference name record cannot have None value in num_of_columns,egress_load_typ,dtst_nm; "
                    if egress_process_typ_err!='':
                        return_message_temp=return_message_temp+"("+egress_process_typ_err[:-1]+") column reference name record must have Egress Process type has anyone of T,IA,IT); "
                    if egress_number_of_col_err!='':
                        return_message_temp=return_message_temp+"("+egress_number_of_col_err[:-1]+") column reference name record must have num of columsn value greather than zero; "
                    if egress_src_dtst_err!='':
                        return_message_temp=return_message_temp+"("+egress_src_dtst_err[:-1]+") column reference name record must use FDL ENRV dataset to egress data; "
                    if egress_tbl_valdt_err!='':
                        return_message_temp=return_message_temp+"("+egress_tbl_valdt_err[:-1]+") column reference name record must have valid target table;"
                    if src_trgt_tbl_comp_err!='':
                        return_message_temp=return_message_temp+"("+src_trgt_tbl_comp_err[:-1]+") column reference name record source and target columns must match and total columns in tables must match with num_of_columns value;"
                    if incrmnt_col_err!='':
                        return_message_temp=return_message_temp+"("+incrmnt_col_err[:-1]+") column reference name record Egress Incremental column cannot be null or empty or multiple columns or other than date or timestamp/datetime data type;"
                    
                    if return_message_temp!='':
                        return_message=return_message_temp
            elif self.fdp_ingstn_typ.lower() == 'file'.lower() and self.fdp_prcs_typ.lower()=='Egress'.lower():
                return_message_temp=''
                #return_message=cu.prepare_dtl_mtdt_in_dict(self,self.grp_prcs_nm,self.prcs_nm)
                commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
                if return_message=='success':
                    i=0
                    j=len(self.ingstn_dict)
                    self.egress_file_err_dtl={}
                    while i<j:
                        eu.egress_file_based_vldtn(self,i)
                        i=i+1
                    if len(self.egress_file_err_dtl) != 0:
                        if self.egress_file_err_dtl.get('dtst_nm','')!='':
                            return_message_temp=return_message_temp+"(Always Egress Dataset must be fdm_enrv_pss_"+self.env+" or fdl_ent_enrv_"+self.env+" impacted col_refrn_nm -->"+self.egress_file_err_dtl['dtst_nm'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_pattrn','')!='':
                            return_message_temp=return_message_temp+"(file Pattern cannot be None or empty, impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_pattrn'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_extn','')!='':
                            return_message_temp=return_message_temp+"(file extension must be xlsx or csv or txt, impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_extn'][:-1]+") "
                        if self.egress_file_err_dtl.get('delimiter_quote_empty','')!='':
                            return_message_temp=return_message_temp+"(file delimiter and quote cannot be Null or Empty, impacted col_refrn_nm -->"+self.egress_file_err_dtl['delimiter_quote_empty'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_delimiter','')!='':
                            return_message_temp=return_message_temp+"(file delimter must be single/multi character, impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_delimiter'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_quote_char','')!='':
                            return_message_temp=return_message_temp+"(file quote character must be single character, impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_quote_char'][:-1]+") "
                        if self.egress_file_err_dtl.get('same_delimiter_quote','')!='':
                            return_message_temp=return_message_temp+"(file quote character and delimiter cannot be the same character, impacted col_refrn_nm -->"+self.egress_file_err_dtl['same_delimiter_quote'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_header_flag','')!='':
                            return_message_temp=return_message_temp+"(file header flag must be either Y or N, impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_header_flag'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_cstm_audt_suffx','')!='':
                            return_message_temp=return_message_temp+"(file audit suffix column must be within allowed character (YyMmDdHhMmSsNn/_.) , impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_cstm_audt_suffx'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_trggr_flg','')!='':
                            return_message_temp=return_message_temp+"(Trigger file indictor must be either Y or N , impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_trggr_flg'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_nme_in_trggr_flg','')!='':
                            return_message_temp=return_message_temp+"(when Trigger indicator is Y then file name in trigger flag must be either Y or N , impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_nme_in_trggr_flg'][:-1]+") "
                        if self.egress_file_err_dtl.get('trggr_file_rec_cnt_flg','')!='':
                            return_message_temp=return_message_temp+"(when Trigger indicator is Y then recounr count trigger flag must be either Y or N , impacted col_refrn_nm -->"+self.egress_file_err_dtl['trggr_file_rec_cnt_flg'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_chnk_flg','')!='':
                            return_message_temp=return_message_temp+"(file split indicator based on size must be either Y or N , impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_chnk_flg'][:-1]+") "
                        if self.egress_file_err_dtl.get('chnk_sz','')!='':    
                            return_message_temp=return_message_temp+"(when file split indicator is Y file chunk size must be greater than zero , impacted col_refrn_nm -->"+self.egress_file_err_dtl['chnk_sz'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_empty_err_msg_flg','')!='':
                            return_message_temp=return_message_temp+"(Empty file error message must be either Y or N , impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_empty_err_msg_flg'][:-1]+") "
                        if self.egress_file_err_dtl.get('egress_load_typ','')!='':
                            return_message_temp=return_message_temp+"(Egress Load type must be either IE or FE , impacted col_refrn_nm -->"+self.egress_file_err_dtl['egress_load_typ'][:-1]+") "
                        if self.egress_file_err_dtl.get('egress_incrmnt_col_invld','')!='':
                            return_message_temp=return_message_temp+"(Incremental column is not a valid column , impacted col_refrn_nm -->"+self.egress_file_err_dtl['egress_incrmnt_col_invld'][:-1]+") "
                        if self.egress_file_err_dtl.get('egress_incrmnt_col_invld_datatype','')!='':
                            return_message_temp=return_message_temp+"(Incremental column datatype must be date,timestamp or Datetime , impacted col_refrn_nm -->"+self.egress_file_err_dtl['egress_incrmnt_col_invld_datatype'][:-1]+") "
                        if self.egress_file_err_dtl.get('egress_incrmnt_col','')!='':
                            return_message_temp=return_message_temp+"(Incremental column cannot be None or Empty , impacted col_refrn_nm -->"+self.egress_file_err_dtl['egress_incrmnt_col'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_comprs_flg','')!='':
                            return_message=return_message_temp+"(File compression flag must be either Y or N , impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_comprs_flg'][:-1]+") "
                        if self.egress_file_err_dtl.get('file_comprs_type','')!='':
                            return_message=return_message_temp+"(File compression type must be either snappy (if file is Parquet) or gzip (for any file type) , impacted col_refrn_nm -->"+self.egress_file_err_dtl['file_comprs_type'][:-1]+") "
                        if self.egress_file_err_dtl.get('egress_gcs_bckt','')!='':
                            return_message=return_message_temp+"(Egress Bucket cannot be Null or Empty , impacted col_refrn_nm -->"+self.egress_file_err_dtl['egress_gcs_bckt'][:-1]+") "
                        if self.egress_file_err_dtl.get('egress_gcs_bckt_starts','')!='':
                            return_message=return_message_temp+"(Egress Bucket must starts with gs:// , impacted col_refrn_nm -->"+self.egress_file_err_dtl['egress_gcs_bckt_starts'][:-1]+") "
                        if self.egress_file_err_dtl.get('egress_gcs_bckt_ends','')!='':
                            return_message=return_message_temp+"(Egress Bucket must ends with / , impacted col_refrn_nm -->"+self.egress_file_err_dtl['egress_gcs_bckt_ends'][:-1]+") "
                        if self.egress_file_err_dtl.get('egress_gcs_bckt_not_valid','')!='':
                            return_message=return_message_temp+"(Egress Bucket is not a valid bucket , impacted col_refrn_nm -->"+self.egress_file_err_dtl['egress_gcs_bckt_not_valid'][:-1]+") "
                                                
                        if return_message_temp!='':
                            return_message=return_message_temp
                    else:
                        i=0
                        j=len(self.ingstn_dict)
                        last_sheet_name = None

# Iterate over the dictionary values directly to improve clarity
                        for entry in self.ingstn_dict.values():
                            sheet_name = entry.get("sheet_name")
                            job_strt_tm1=None
                            # Check if the sheet_name is valid and different from the last processed one
                            if sheet_name and isinstance(sheet_name, str) and sheet_name.strip() and sheet_name != last_sheet_name and last_sheet_name!=None :
                                job_strt_tm1 = datetime.now()  # Set the start time
                                print(f"Processing {sheet_name} at {job_strt_tm1}")
                                break

                            last_sheet_name = sheet_name
#                         
                        while i<j:
                            #initialize each time before use of local variable
                            print("return_message",return_message)
                            if self.ingstn_dict[i]['envs_needed_mask'] is not None:
                                        if self.ingstn_dict[i]['envs_needed_mask'].strip()=='':
                                            self.ingstn_dict[i]['envs_needed_mask']=None
                                        else:
                                            env_list=self.ingstn_dict[i]['envs_needed_mask'].lower().split(",")
                                            print(env_list)
                                            if self.env not in env_list:
                                                self.ingstn_dict[i]['envs_needed_mask']=None
                                                self.ingstn_dict[i]['num_of_cols_mask']=None
                                                
                            if self.ingstn_dict[i]['num_of_cols_mask'] is not None or self.ingstn_dict[i]['num_of_cols_mask']!=0  or self.ingstn_dict[i]['envs_needed_mask']!='' or self.ingstn_dict[i]['envs_needed_mask'] is not None:
                                return_message=self.fdpMaskingHelper.masking_validation(i,self.ingstn_dict,self.env,self.fdp_mask_col_dtl_full_path,self.fdp_mask_col_func_ref_full_path )
                            if return_message=='success':
                                yyyy=''
                                mon=''
                                dd=''
                                hh=''
                                mm=''
                                ss=''
                                nnnnnn=''
                                data_file_name=''
                                data_file_name_small_file_temp=''
                                data_file_name_small_file_short_nm=''
                                trigger_file_name=''
                                header_flag=None
                                connct_key=''
                                job_strt_tm=None
                                #tab_ref=''
                                bucket_name=''
                                folder_name=''
                                out_path=''
                                out_path_small_file_temp=''
                                out_path_temp=''
                                out_path_temp_to_azcopy=''
                                temp_folder=''
                                trigger_out_path=''
                                qry1=''
                                job_conf=''
                                query_job=''
                                extract_job=''
                                max_incremental_ts=''
                                qry2=''
                                temp_table_name=''
                                temp_tab=''
                                total_record=0
                                total_record_file=0
                                gcs_path=''
                                qry_temp=''
                                small_file_list=[]
                                qry100=''
                                next_max_ts=''
                                next_min_ts=''
                                data_file_flg=''
                                trigger_file_flg=''
                                file_sz_more_than_1_gb_flg='N'
                                source_bucket=''
                                source_prefix=''
                                source_prefix_temp=''
                                destination_bucket=''
                                destination_blob=''
                                #preparing the data to execute the data extract.
                                if not job_strt_tm1:
                                    job_strt_tm=datetime.now()
                                else:
                                    job_strt_tm=job_strt_tm1
                                yyyy=str(job_strt_tm.year)
                                mon=str(job_strt_tm.strftime("%m"))
                                dd=str(job_strt_tm.strftime("%d"))
                                hh=str(job_strt_tm.strftime("%H"))
                                mm=str(job_strt_tm.strftime("%M"))
                                ss=str(job_strt_tm.strftime("%S"))
                                nnnnnn=str(int(job_strt_tm.strftime("%f")))
                                custom_suffix=self.ingstn_dict[i]['file_cstm_audt_suffx'].replace('yyyy',yyyy).replace('yy',yyyy[2:4]).replace('mm',mon).replace('dd',dd).replace('hh',hh).replace('mm',mm).replace('ss',ss).replace('nnnnnn',nnnnnn).replace('nnnnn',nnnnnn[0:5]).replace('nnnn',nnnnnn[0:4]).replace('nnn',nnnnnn[0:3]).replace('nn',nnnnnn[0:2]).replace('n',nnnnnn[0:1])
                                #prepare file name and Trigger file name
                                c1=bigquery.Client()
                                if self.ingstn_dict[i]['file_comprs_flg'].lower()=='y' and self.ingstn_dict[i]['file_comprs_type'].lower() == 'gzip' and self.ingstn_dict[i]['file_extn'].lower() != 'parquet':
                                    data_file_name=self.ingstn_dict[i]['file_pattrn']+"."+custom_suffix+".gz"
                                    trigger_file_name=self.ingstn_dict[i]['file_pattrn']+".TRIGGER."+custom_suffix+".gz"
# 10-02-24 [RR] Updated Trigger file to .trigger. for CCT requirment.
                                else:
                                    if self.ingstn_dict[i]['file_extn'] == 'csv':
                                        data_file_name=self.ingstn_dict[i]['file_pattrn']+"_"+custom_suffix+".csv"
                                        trigger_file_name=self.ingstn_dict[i]['file_pattrn']+"_TRIGGER_"+custom_suffix+".txt"
                                    elif self.ingstn_dict[i]['file_extn'] == 'txt':
                                        data_file_name=self.ingstn_dict[i]['file_pattrn']+"_"+custom_suffix+".txt"
                                        trigger_file_name=self.ingstn_dict[i]['file_pattrn']+"_TRIGGER_"+custom_suffix+".txt"
                                    elif self.ingstn_dict[i]['file_extn'] in ('parquet','PARQUET'):
                                        data_file_name=self.ingstn_dict[i]['file_pattrn']+"_"+custom_suffix+".parquet"
                                        data_file_name_small_file_temp=self.ingstn_dict[i]['file_pattrn']+"_"+custom_suffix+"_*.parquet"
                                        data_file_name_small_file_short_nm=self.ingstn_dict[i]['file_pattrn']+"_"+custom_suffix
                                        trigger_file_name=self.ingstn_dict[i]['file_pattrn']+"_TRIGGER_"+custom_suffix+".txt"
                                    elif self.ingstn_dict[i]['file_extn'] == 'xlsx':
                                        data_file_name=self.ingstn_dict[i]['file_pattrn']+"_"+custom_suffix+".xlsx"
                                        trigger_file_name=self.ingstn_dict[i]['file_pattrn']+"_TRIGGER_"+custom_suffix+".txt"
                                if self.ingstn_dict[i]['file_header_flag'].lower()=='Y'.lower():
                                    header_flag=True
                                else:
                                    header_flag=False
                                connct_key=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
                                #tab_ref=c1.dataset(self.ingstn_dict[i]['dtst_nm']).table(self.ingstn_dict[i]['tbl_nm'])
                                #bucket_name='fdm-data-pss-dev'
                                #folder_name='/landing/in/enterprise/gms_specialty/v_tag_clm/'
                                gcs_path=self.ingstn_dict[i]['egress_gcs_bckt']
                                current_date = datetime.now().strftime("%Y-%m-%d")
                                gcs_path = gcs_path.format(current_date=current_date)
                                out_path=f'{gcs_path}{data_file_name}'
                                temp_folder=connct_key+"/"
                                out_path_temp=f'{gcs_path}{temp_folder}'
                                out_path_temp_to_azcopy=f'{gcs_path}{data_file_name_small_file_short_nm}'+"/"
                                out_path_small_file_temp=f'{out_path_temp}{data_file_name_small_file_temp}'
                                trigger_out_path=f'{gcs_path}{trigger_file_name}'
                                if self.ingstn_dict[i]['egress_load_typ'].lower() == 'fe':
                                    if self.ingstn_dict[i]['num_of_cols_mask'] is not None and self.ingstn_dict[i]['envs_needed_mask'] is not None:
                                        qry1=self.fdpMaskingHelper.masking_helper(i,self.ingstn_dict,self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],self.fdp_mask_col_dtl_full_path,self.fdp_mask_col_func_ref_full_path)
                                    else:
                                        qry1="select * from "+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]
                                if self.ingstn_dict[i]['egress_load_typ'].lower() == 'ie':
                                    qry2="select cast(coalesce(max(src_tbl_max_rec_ts),'1900-01-01') as datetime) max_processed_ts from "                                    +self.ingst_abc_tbl_full_path+" where grp_prcs_nm='"+self.ingstn_dict[i]['grp_prcs_nm']+"' and prcs_nm='"+                                    self.ingstn_dict[i]['prcs_nm']+"' and fle_full_path='"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+                                    "' and src_tbl_max_rec_ts is not null"
                                    c0=bigquery.Client()
                                    qry2_rs=c0.query(qry2).result()
                                    for rs in qry2_rs:
                                        max_incremental_ts=rs.max_processed_ts
                                    if self.ingstn_dict[i]['num_of_cols_mask'] is not None and self.ingstn_dict[i]['envs_needed_mask'] is not None:
                                        sel_qry=self.fdpMaskingHelper.masking_helper(i,self.ingstn_dict,self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],self.fdp_mask_col_dtl_full_path,self.fdp_mask_col_func_ref_full_path)
                                        qry1=sel_qry+" where cast("+                                self.ingstn_dict[i]['egress_incrmnt_col']+" as timestamp) > cast('"+str(max_incremental_ts)+"' as timestamp)"
                                    else:
                                        qry1="select * from "+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+" where cast("+                                self.ingstn_dict[i]['egress_incrmnt_col']+" as timestamp) > cast('"+str(max_incremental_ts)+"' as timestamp)"
                                if qry1!='':
                                    temp_table_name=self.ingstn_dict[i]['tbl_nm']+"_"+self.yarn_app_id
                                    #temp_tab=c1.dataset('fdm_stg_pss_dev').table(temp_table_name)
                                    temp_tab=self.prjct_nm+"."+self.staging_dataset_nm+"."+temp_table_name
                                    qry_temp=" create or replace table "+temp_tab+" options(labels=[('owner', 'fdl_batch_cvshealth')]) as                                    ("+qry1+")"
                                    #job_conf=bigquery.QueryJobConfig(destination=temp_tab,write_disposition='WRITE_TRUNCATE')
                                    query_job=c1.query(qry_temp)
                                    query_job.result()
                                    #Calculating num of cols in table
                                    qry_cols="select count(distinct column_name) as num_of_col from "+self.prjct_nm+"."+self.staging_dataset_nm+".INFORMATION_SCHEMA.COLUMNS                                              WHERE table_name ='"+temp_table_name+"'"
                                    cols_c=bigquery.Client()
                                    total_no_col=None
                                    total_no_col_rs=cols_c.query(qry_cols).result()
                                    for rs in total_no_col_rs:
                                        total_no_col=rs.num_of_col
                                    if self.ingstn_dict[i]['egress_load_typ'].lower() == 'ie':
                                        qry100="select count(*) cnt,cast(max("+self.ingstn_dict[i]['egress_incrmnt_col']+                                        ") as datetime) as next_max_ts,cast(min("+self.ingstn_dict[i]['egress_incrmnt_col']+") as datetime) as next_min_ts from "+temp_tab
                                    else:
                                        qry100="select count(*) cnt from "+temp_tab
                                    print(qry100)
                                    c90=bigquery.Client()
                                    qry100_rs=c90.query(qry100).result()
                                    print(qry100_rs.total_rows)
                                    for rs in qry100_rs:
                                        total_record=rs.cnt  
                                        if self.ingstn_dict[i]['egress_load_typ'].lower() == 'ie':
                                            next_max_ts=rs.next_max_ts
                                            next_min_ts=rs.next_min_ts
                                    if qry100_rs.total_rows == 1 and total_record!=0:
                                        file_sz_sql="select round(size_bytes/1024/1024,2) as file_size from "+self.prjct_nm+"."+self.staging_dataset_nm+".__TABLES__ where table_id='"+temp_table_name+"'"
                                        c_f_s=bigquery.Client()
                                        rs_file_sz_sql=c_f_s.query(file_sz_sql).result()
                                        for r in rs_file_sz_sql:
                                            if r.file_size > 800:
                                                file_sz_more_than_1_gb_flg='Y'
                                        if header_flag== True:
                                            if self.ingstn_dict[i]['hdr_cnt_incld_trggr_flg'] not in ('N','n'): #Y and empty consider YES
                                                total_record_file=total_record+1
                                            else:
                                                total_record_file=total_record                                            
                                        elif header_flag==False:
                                            total_record_file=total_record
                                        c1000=bigquery.Client()
                                        if self.ingstn_dict[i]['file_comprs_flg'].lower()=='y' and self.ingstn_dict[i]['file_extn'] not in ('parquet','PARQUET'):
                                            if file_sz_more_than_1_gb_flg=='N' and len(self.ingstn_dict[i]['file_delimiter']) == 1:
                                                extract_job=c1000.extract_table(temp_tab,out_path,location='US',
                                                job_config=bigquery.ExtractJobConfig(
                                                compression=self.ingstn_dict[i]['file_comprs_type'],
                                                destination_format=self.ingstn_dict[i]['file_extn'],
                                                field_delimiter=self.ingstn_dict[i]['file_delimiter'],
                                                print_header=header_flag,
                                                quote_character=self.ingstn_dict[i]['file_quote_char']))
                                                extract_job.result()
                                            else:
                                                c_del=storage.Client()
                                                source_bucket=urlparse(out_path_temp).netloc
                                                source_prefix=urlparse(out_path_temp).path
                                                destination_bucket=urlparse(out_path).netloc
                                                destination_blob=urlparse(out_path).path
                                                if len(source_prefix)>0:
                                                    source_prefix=source_prefix.split("/",1)[1]
                                                if len(destination_blob)>0:
                                                    destination_blob=destination_blob.split("/",1)[1]
                                                #buck=c_del.bucket(source_bucket)
                                                #fold=buck.blob(source_prefix)
                                                #fold.upload_from_string('')
                                                extract_sql="select * from "+temp_tab
                                                df_egress=self.bq2df(extract_sql, self.audt_dtst_nm)
                                                df_egress.coalesce(1).write.option("delimiter",self.ingstn_dict[i]['file_delimiter']).option("header",header_flag).option("compression",self.ingstn_dict[i]['file_comprs_type']).option("quote",self.ingstn_dict[i]['file_quote_char']).mode('overwrite').csv(out_path_temp)
                                                #print(source_bucket)
                                                #print(source_prefix)
                                                #print(destination_bucket)
                                                #print(destination_blob)
                                                blob_t1=c_del.bucket(source_bucket)
                                                blob=c_del.list_blobs(blob_t1,prefix=source_prefix)
                                                blob_del=blob_t1.blob(source_prefix)
                                                print(source_bucket)
                                                print(source_prefix)
                                                print(destination_bucket)
                                                print(destination_blob)
                                                #print(blob_t1[1].name)
                                                for b_v in blob:
                                                    print(b_v.name)
                                                    if b_v.name.split("/")[-1].startswith('part'):
                                                        return_message=self.move_blob(source_bucket,source_prefix+b_v.name.split("/")[-1],destination_bucket,destination_blob)
                                                    elif b_v.name.split("/")[-1] == '_SUCCESS':
                                                        b_v.delete()
                                                print()
                                                if blob_del.exists():
                                                    blob_del.delete()
                                        elif self.ingstn_dict[i]['file_comprs_flg'].lower()=='y' and self.ingstn_dict[i]['file_extn'] in ('parquet','PARQUET'):
                                            extract_job=c1000.extract_table(temp_tab,out_path,location='US',
                                            job_config=bigquery.ExtractJobConfig(
                                            destination_format=self.ingstn_dict[i]['file_extn'],
                                            compression=self.ingstn_dict[i]['file_comprs_type']
                                            ))
                                            extract_job.result()
                                        else: 
                                            if self.ingstn_dict[i]['file_extn'] in ('parquet','PARQUET'):
                                                if file_sz_more_than_1_gb_flg == 'Y' and self.ingstn_dict[i]['file_chnk_flg'] in ('N','n'):
                                                    c_del=storage.Client()
                                                    source_bucket=urlparse(out_path_temp).netloc
                                                    source_prefix=urlparse(out_path_temp).path
                                                    destination_bucket=urlparse(out_path).netloc
                                                    destination_blob=urlparse(out_path).path
                                                    if len(source_prefix)>0:
                                                        source_prefix=source_prefix.split("/",1)[1]
                                                    if len(destination_blob)>0:
                                                        destination_blob=destination_blob.split("/",1)[1]
                                                    sql_par="select * from "+temp_tab
                                                    df_par=self.bq2df(sql_par, self.audt_dtst_nm)
                                                    df_par=df_par.coalesce(1)
                                                    df_par.write.parquet(out_path_temp,mode="overwrite")
                                                    blob_t1=c_del.bucket(source_bucket)
                                                    blob=c_del.list_blobs(blob_t1,prefix=source_prefix)
                                                    blob_del=blob_t1.blob(source_prefix)
                                                    print(source_bucket)
                                                    print(source_prefix)
                                                    print(destination_bucket)
                                                    print(destination_blob)
                                                #print(blob_t1[1].name)
                                                    for b_v in blob:
                                                        print(b_v.name)
                                                        if b_v.name.split("/")[-1].startswith('part'):
                                                            return_message=self.move_blob(source_bucket,source_prefix+b_v.name.split("/")[-1],destination_bucket,destination_blob)
                                                        elif b_v.name.split("/")[-1] == '_SUCCESS':
                                                            b_v.delete()
                                                    print()
                                                    if blob_del.exists():
                                                        blob_del.delete()
                                                    ##extract_job=c1000.extract_table(temp_tab,out_path_small_file_temp,location='US',
                                                    ##job_config=bigquery.ExtractJobConfig(
                                                    ##destination_format=self.ingstn_dict[i]['file_extn']
                                                    ##))
                                                    ##extract_job.result()
                                                    ##c_con=storage.Client()
                                                    ##source_bucket=urlparse(out_path_temp).netloc
                                                    ##source_prefix=urlparse(out_path_temp).path
                                                    ##if len(source_prefix)>1 and source_prefix.startswith('/'):
                                                    ##    source_prefix_temp=source_prefix.split('/',1)[1]+data_file_name_small_file_short_nm
                                                    ##else:
                                                    ##    source_prefix_temp=source_prefix+data_file_name_small_file_short_nm
                                                    ##bckt_nm=c_con.get_bucket(source_bucket)
                                                    ##blobs_temp=bckt_nm.list_blobs(prefix=source_prefix_temp)
                                                    ##for bb in blobs_temp:
                                                    ##    small_file_list.append(bb.name)
                                                    ##    print(bb.name)
                                                    ##tb_nm_temp=[pq.read_table(f'gs://{source_bucket}/{file}') for file in small_file_list]
                                                    ##com_tb=pyarrow.concat_tables(tb_nm_temp)
                                                    ##pq.write_table(com_tb,out_path)
                                                    ##for fl in small_file_list:
                                                    ##    bckt_nm=c_con.get_bucket(source_bucket)
                                                    ##    blobs_temp=bckt_nm.blob(fl)
                                                    ##    blobs_temp.delete()
                                                    ##par=pq.ParquetFile(out_path)
                                                    ##sc_num=0
                                                    ##sc_num=par.metadata.num_rows
                                                    ##print(f'total number of records in chunk of files {total_record}')
                                                    ##print(f'total number of records in concatenated file {sc_num}')
                                                elif file_sz_more_than_1_gb_flg == 'Y' and self.ingstn_dict[i]['file_chnk_flg'] in ('Y','y'):
                                                    sql_par="select * from "+temp_tab
                                                    df_par=self.bq2df(sql_par, self.audt_dtst_nm)
                                                    df_par=df_par.coalesce(self.ingstn_dict[i]['chnk_sz'])
                                                    df_par.write.parquet(out_path_temp_to_azcopy,mode="overwrite")
                                                    out_path=out_path_temp_to_azcopy
                                                else:
                                                    extract_job=c1000.extract_table(temp_tab,out_path,location='US',
                                                    job_config=bigquery.ExtractJobConfig(
                                                    destination_format=self.ingstn_dict[i]['file_extn']
                                                #field_delimiter=self.ingstn_dict[i]['file_delimiter'],
                                                #print_header=header_flag,
                                                #quote_character=self.ingstn_dict[i]['file_quote_char']
                                                ##destination_format='PARQUET'
                                                    ))
                                                    extract_job.result()
                                            elif self.ingstn_dict[i]['file_extn'] in ('txt'):
                                                extract_job=c1000.extract_table(temp_tab,out_path,location='US',
                                                job_config=bigquery.ExtractJobConfig(
                                                destination_format=self.ingstn_dict[i]['file_extn'],
                                                field_delimiter=self.ingstn_dict[i]['file_delimiter'],
                                                print_header=header_flag,
                                                quote_character=self.ingstn_dict[i]['file_quote_char']
                                                ))
                                                extract_job.result()
                                            elif self.ingstn_dict[i]['file_extn'] in ('csv'):
                                                extract_job=c1000.extract_table(temp_tab,out_path,location='US',
                                                job_config=bigquery.ExtractJobConfig(
                                                destination_format=self.ingstn_dict[i]['file_extn'],
                                                field_delimiter=self.ingstn_dict[i]['file_delimiter'],
                                                print_header=header_flag
                                                ))
                                                extract_job.result()
                                            elif self.ingstn_dict[i]['file_extn'] in ('xlsx'):
                                                import pandas as pd
                                                extract_sql="select * from "+temp_tab
                                                egress_df = client.query(query=extract_sql).to_dataframe()
                                                egress_df_rec_cnt = egress_df.shape[0]
                                                if egress_df_rec_cnt > 0:
                                                    print(f"===>>Start egress to {out_path}")
#                                                     for col in egress_df.select_dtypes(include=['datetimetz']).columns:
#                                                         egress_df[col] = egress_df[col].dt.tz_localize(None)
                                                    if self.ingstn_dict[i].get('sheet_name'):
                                                        from io import BytesIO
                                                        import gcsfs
                                                        import pandas as pd
                                                        from openpyxl import load_workbook

                                                        fs = gcsfs.GCSFileSystem()

                                                        buffer = BytesIO()
                                                        sheet_name = self.ingstn_dict[i].get("sheet_name") or "Sheet1"

                                                        # Make datetimes timezone-naive
                                                        for col in egress_df.select_dtypes(include=['datetimetz']).columns:
                                                            egress_df[col] = egress_df[col].dt.strftime('%Y-%m-%d %H:%M:%S %Z%z')

                                                        if fs.exists(out_path):
                                                            # Download existing Excel file into buffer for append
                                                            with fs.open(out_path, 'rb') as f:
                                                                buffer.write(f.read())

                                                            buffer.seek(0)
                                                            with pd.ExcelWriter(buffer, engine='openpyxl', mode='a', if_sheet_exists='replace') as writer:
                                                                egress_df.to_excel(writer, index=False, sheet_name=sheet_name)

                                                        else:
                                                            # Fresh file
                                                            with pd.ExcelWriter(buffer, engine='openpyxl') as writer:
                                                                egress_df.to_excel(writer, index=False, sheet_name=sheet_name)

                                                        # Upload updated buffer to GCS
                                                        buffer.seek(0)
                                                        with fs.open(out_path, 'wb') as f:
                                                            f.write(buffer.read())

                                                        print(f" Excel file updated with sheet '{sheet_name}' at: {out_path}")
                                                        
                                                        
                                                    else:
                                                        for col in egress_df.select_dtypes(include=['datetimetz']).columns:
                                                            egress_df[col] = egress_df[col].dt.strftime('%Y-%m-%d %H:%M:%S %Z%z') 
                                                        with pd.ExcelWriter(out_path, engine='openpyxl') as writer:
                                                            egress_df.to_excel(writer, index=False)
                                                            print(f"===>>******* FILE CREATED IN TARGET PATH {out_path} **************** ")
                                        status="completed"
                                        err_msg="NA"
                                        data_file_flg='Y'
                                        sql_insert=''
                                        rs_sql_insert=''
                                        if self.ingstn_dict[i]['egress_load_typ'].lower() == 'ie':
                                            sql_insert="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+out_path+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str(total_record)+","+str(total_record_file)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,cast('"+str(next_min_ts)+"' as datetime),cast('"+str(next_max_ts)+"' as datetime))"
                                        else:                                
                                            sql_insert="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+out_path+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str(total_record)+","+str(total_record_file)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                                        rs_sql_insert=client.query(sql_insert).result()
                                        
                                        #prepare for trigger file creation
                                        trigger_content=''
                                        trigger_temp_table_name=''
                                        trigger_temp_tab=''
                                        trigger_qry_temp=''
                                        trigger_delimiter=''
                                        trigger_temp_table_name=self.ingstn_dict[i]['tbl_nm']+"_"+self.yarn_app_id+"_trigger"
                                        trigger_temp_tab=self.prjct_nm+"."+self.staging_dataset_nm+"."+trigger_temp_table_name
                                    #temp_tab=c1.dataset('fdm_stg_pss_dev').table(temp_table_name)
                                        if self.ingstn_dict[i]['file_trggr_flg'].lower()=='y':
                                            if self.ingstn_dict[i]['file_nme_in_trggr_flg'].lower()=='y' and self.ingstn_dict[i]['trggr_file_rec_cnt_flg'].lower()=='y':
                                                trigger_content="cast('"+data_file_name+"' as string) as c1,cast('"+str(total_record_file)+"' as string) as c2 "
                                            elif self.ingstn_dict[i]['file_nme_in_trggr_flg'].lower()=='y' and self.ingstn_dict[i]['trggr_file_rec_cnt_flg'].lower()=='n':
                                                trigger_content="cast('"+data_file_name+"' as tring) as c1 "
                                            elif self.ingstn_dict[i]['file_nme_in_trggr_flg'].lower()=='n' and self.ingstn_dict[i]['trggr_file_rec_cnt_flg'].lower()=='y':
                                                trigger_content="cast('"+str(total_record_file)+"' as string) as c1 "
                                            else:
                                                trigger_content=''
                                    #temp_tab=c1.dataset('fdm_stg_pss_dev').table(temp_table_name)
                                            trigger_qry_temp=" create or replace table "+trigger_temp_tab+" options(labels=[('owner', 'fdl_batch_cvshealth')]) as                                            (select "+trigger_content+")"
                                    #job_conf=bigquery.QueryJobConfig(destination=temp_tab,write_disposition='WRITE_TRUNCATE')
                                            trigger_query_job=c1.query(trigger_qry_temp)
                                            trigger_query_job.result()
                                            print(self.ingstn_dict[i])
                                            print(self.ingstn_dict[i].get('trigger_file_delimiter',''))
                                            if self.ingstn_dict[i].get('trigger_file_delimiter','')!='' and self.ingstn_dict[i].get('trigger_file_delimiter','')!=None:
                                                trigger_delimiter=self.ingstn_dict[i]['trigger_file_delimiter']
                                            else:
                                                trigger_delimiter=self.ingstn_dict[i]['file_delimiter']
                                            print(trigger_delimiter)
                                            if self.ingstn_dict[i]['file_comprs_flg'].lower()=='y':
                                                c2000=bigquery.Client()
                                                extract_job=c2000.extract_table(trigger_temp_tab,trigger_out_path,location='US',
                                                job_config=bigquery.ExtractJobConfig(
                                                compression='GZIP',
                                                #destination_format=self.ingstn_dict[i]['file_extn'],
                                                destination_format='txt',
                                                field_delimiter=trigger_delimiter,
                                                #field_delimiter='|~|',
                                                print_header=False
                                            #quote_character=self.ingstn_dict[i]['file_quote_char']
                                                ))
                                            else:
                                                c2000=bigquery.Client()
                                                extract_job=c2000.extract_table(trigger_temp_tab,trigger_out_path,location='US',
                                                job_config=bigquery.ExtractJobConfig(
                                                #compression='GZIP',
                                                #destination_format=self.ingstn_dict[i]['file_extn'],
                                                destination_format='txt',
                                                field_delimiter=trigger_delimiter,
                                                #field_delimiter='|~|',
                                                print_header=False))
                                            extract_job.result()
                                            trigger_file_flg='Y'
                                        elif self.ingstn_dict[i]['file_trggr_flg'].lower()=='c':
                                            select_stmt=''
                                            trigger_sql="select * from "+self.egress_custom_tbl_full_path+"                                              where grp_prcs_nm='"+self.ingstn_dict[i]['grp_prcs_nm']+"' and prcs_nm='"+                                            self.ingstn_dict[i]['prcs_nm']+"' and col_refrn_nm='"+self.ingstn_dict[i]['col_refrn_nm']+"' order by seq_num"
                                            c3000=bigquery.Client()
                                            c3000_rs=c3000.query(trigger_sql).result()
                                            if c3000_rs.total_rows > 0:
                                                z=0
                                                for rs in c3000_rs:
                                                    if rs.col_dsply_cd.lower() == 'c':
                                                        select_stmt=select_stmt+"cast('"+rs.col_val+"' as string) as c"+str(z)+","
                                                    if rs.col_dsply_cd.lower() == 'd':
                                                        select_stmt=select_stmt+"cast('"+rs.col_val.replace('yyyy',yyyy).replace('yy',yyyy[2:4]).replace('mm',mon).replace('dd',dd).replace('hh',hh).replace('mm',mm).replace('ss',ss).replace('nnnnnn',nnnnnn).replace('nnnnn',nnnnnn[0:5]).replace('nnnn',nnnnnn[0:4]).replace('nnn',nnnnnn[0:3]).replace('nn',nnnnnn[0:2]).replace('n',nnnnnn[0:1])+"' as string) as c"+str(z)+","
                                                    if rs.col_dsply_cd.lower() == 'rc':
                                                        select_stmt=select_stmt+"cast('"+str(total_record_file).zfill(rs.fixed_col_length)+"' as string) as c"+str(z)+","
                                                    if rs.col_dsply_cd.lower() == 'av':
                                                        select_stmt=select_stmt+"cast('"+str(self.agg_amount(temp_tab,rs.col_val)).zfill(rs.fixed_col_length)+"' as string) as c"+str(z)+","
                                                    if rs.col_dsply_cd.lower() == 'ac':
                                                        select_stmt=select_stmt+"cast('"+str(total_no_col).zfill(rs.fixed_col_length)+"' as string) as c"+str(z)+","
                                                    z=z+1  
                                                select_stmt=select_stmt[:-1]
                                                print(select_stmt)
                                                

                                                trigger_qry_temp=" create or replace table "+trigger_temp_tab+" options(labels=[('owner', 'fdl_batch_cvshealth')]) as                                                (select "+select_stmt+")"
                                    #job_conf=bigquery.QueryJobConfig(destination=temp_tab,write_disposition='WRITE_TRUNCATE')
                                                trigger_query_job=c1.query(trigger_qry_temp)
                                                trigger_query_job.result()
                                                print(self.ingstn_dict[i])
                                                print('delimiter')
                                                print(self.ingstn_dict[i]['trigger_file_delimiter'])
                                                trigger_delimiter1=''
                                                if self.ingstn_dict[i].get('trigger_file_delimiter','')!='' and self.ingstn_dict[i].get('trigger_file_delimiter','')!=None:
                                                    trigger_delimiter1=self.ingstn_dict[i]['trigger_file_delimiter']
                                                else:
                                                    trigger_delimiter1=self.ingstn_dict[i]['file_delimiter']
                                                if self.ingstn_dict[i]['file_comprs_flg'].lower()=='y':
                                                    c5000=bigquery.Client()
                                                    extract_job=c5000.extract_table(trigger_temp_tab,trigger_out_path,location='US',
                                                    job_config=bigquery.ExtractJobConfig(
                                                    compression='GZIP',
                                                    #destination_format=self.ingstn_dict[i]['file_extn'],
                                                    destination_format='txt',
                                                    field_delimiter=trigger_delimiter1,
                                                    print_header=False
                                            #quote_character=self.ingstn_dict[i]['file_quote_char']
                                                    ))
                                                else:
                                                    c5000=bigquery.Client()
                                                    extract_job=c5000.extract_table(trigger_temp_tab,trigger_out_path,location='US',
                                                    job_config=bigquery.ExtractJobConfig(
                                                    #compression='GZIP',
                                                    #destination_format=self.ingstn_dict[i]['file_extn'],
                                                    destination_format='txt',
                                                    field_delimiter=trigger_delimiter1,
                                                    print_header=False))
                                                extract_job.result()
                                                trigger_file_flg='Y'
                                                clean_sql1="drop table if exists "+trigger_temp_tab
                                                rs_clean_sql1=client.query(clean_sql1).result()
                                        clean_sql="drop table if exists "+temp_tab
                                        rs_clean_sql=client.query(clean_sql).result()
                                    else:
                                        if self.ingstn_dict[i]['file_empty_err_msg_flg'] in ('Y','y'):
                                            status="Abend"
                                            err_msg="No records to Egress"
                                        elif self.ingstn_dict[i]['file_empty_err_msg_flg'] in ('N','n'):
                                            status="completed"
                                            err_msg="No records to Egress"
                                        sql_insert=''
                                        rs_sql_insert=''
                                        sql_insert="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[i]['egress_gcs_bckt']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str(total_record)+","+str(total_record)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                                        rs_sql_insert=client.query(sql_insert).result()
                                #if self.ingstn_dict[i]['egress_load_typ'].lower() == 'fe':
                                #    b1=storage.Client()
                                #    
                                #    job_conf=bigquery.QueryJobConfig(destination=temp_tab,write_disposition='WRITE_TRUNCATE')
                                #    query_job=c1.query(qry1,job_config=job_conf)
                                #    query_job.result()
                                #    extract_job=c1.extract_table(temp_tab,out_path,location='US',
                                #                                job_config=bigquery.ExtractJobConfig(
                                #                                compression='GZIP',
                                #                                destination_format='CSV',
                                #                                field_delimiter='|',
                                #                                print_header=False,
                                #                                quote_character='"',
                                #                                job_statistics=bigquery.job.ExtractJobStatistics(include_statistics=True)))
                                #    extract_job.result()
                                    #stats=extract_job.job_statistics
                                    #print(stats.output_rows)
                                if data_file_flg=='Y' and self.ingstn_dict[i].get('remote_srvr_file_mvmnt_flg','')=='Y' and self.fdp_extrnl_srvr_connct_flg in ('Y','y'):
                                    #print(out_path)
                                    if self.fdp_extrnl_srvr_typ.lower()=='unix':
                                        return_message=eu.egress_sftp_unix_path_process(self,self.fdp_ingstn_jdbc_srvr_nm,self.fdp_ingstn_jdbc_usr_id,out_path,self.ingstn_dict[i]['extrnl_srvr_file_arch_path'])
                                    elif self.fdp_extrnl_srvr_typ.lower()=='azure' and self.fdp_file_mvmnt_typ not in ('Azcopy','azcopy'):
                                        return_message=eu.egress_file_to_aure_storage(self,self.fdp_tenant_id,self.fdp_ingstn_jdbc_usr_id,self.fdp_ingstn_jdbc_srvr_nm,self.ingstn_dict[i]['extrnl_srvr_file_path'],out_path)
                                    elif self.fdp_extrnl_srvr_typ.lower() == 'sharepoint':
                                        return_message = eu.egress_file_to_sharepoint(self, self.ingstn_dict[i]['extrnl_srvr_file_path'], out_path)
                                    elif self.fdp_extrnl_srvr_typ.lower() == 'azure' and self.fdp_file_mvmnt_typ in ('Azcopy','azcopy') and self.ingstn_dict[i]['file_chnk_flg'] in ('N','n'):
                                        azure_full_path=''
                                        azure_full_path=self.fdp_ingstn_jdbc_srvr_nm+'/'+self.ingstn_dict[i]['extrnl_srvr_file_path']
                                        return_message=iu.execute_azcopy(self,out_path,azure_full_path)
                                    elif self.fdp_extrnl_srvr_typ.lower()=='azure' and self.fdp_file_mvmnt_typ in ('Azcopy','azcopy') and self.ingstn_dict[i]['file_chnk_flg'] in ('Y','y'):
                                        azure_bulk_load_local_path=''
                                        azure_bulk_load_gcs_path=''
                                        azure_bulk_load_azure_storage_path=''
                                        azure_bulk_load_azure_storage_path_temp=''
                                        azure_bulk_load_local_path="/tmp/"+out_path_temp_to_azcopy.split('/')[len(out_path_temp_to_azcopy.split('/'))-2]+"/"
                                        azure_bulk_load_gcs_path=out_path_temp_to_azcopy
                                        if self.ingstn_dict[i]['extrnl_srvr_file_path'].endswith('/'):
                                            azure_bulk_load_azure_storage_path_temp=self.fdp_ingstn_jdbc_srvr_nm+'/'+self.ingstn_dict[i]['extrnl_srvr_file_path']
                                        else:
                                            azure_bulk_load_azure_storage_path_temp=self.fdp_ingstn_jdbc_srvr_nm+'/'+self.ingstn_dict[i]['extrnl_srvr_file_path']+"/"
                                        azure_bulk_load_azure_storage_path=azure_bulk_load_azure_storage_path_temp+out_path_temp_to_azcopy.split('/')[len(out_path_temp_to_azcopy.split('/'))-2]+"/"
                                        self.create_local_path(azure_bulk_load_local_path)
                                        return_message=iu.execute_azcopy_bulk_load(self,azure_bulk_load_local_path,azure_bulk_load_azure_storage_path,azure_bulk_load_gcs_path)
                                        os.system(f"rm -r {azure_bulk_load_local_path}")
                                        self.clean_gcs_folder(azure_bulk_load_gcs_path)
                                if trigger_file_flg=='Y' and self.ingstn_dict[i].get('remote_srvr_file_mvmnt_flg','')=='Y' and self.fdp_extrnl_srvr_connct_flg in ('Y','y'):
                                    if self.fdp_extrnl_srvr_typ.lower()=='unix':
                                        return_message=eu.egress_sftp_unix_path_process(self,self.fdp_ingstn_jdbc_srvr_nm,self.fdp_ingstn_jdbc_usr_id,trigger_out_path,self.ingstn_dict[i]['extrnl_srvr_file_arch_path'])
                                    elif self.fdp_extrnl_srvr_typ.lower()=='azure' and self.fdp_file_mvmnt_typ not in ('Azcopy','azcopy'):
                                        return_message=eu.egress_file_to_aure_storage(self,self.fdp_tenant_id,self.fdp_ingstn_jdbc_usr_id,self.fdp_ingstn_jdbc_srvr_nm,self.ingstn_dict[i]['extrnl_srvr_file_path'],trigger_out_path)
                                    elif self.fdp_extrnl_srvr_typ.lower()=='azure' and self.fdp_file_mvmnt_typ in ('Azcopy','azcopy'):
                                        azure_full_path=''
                                        azure_full_path=self.fdp_ingstn_jdbc_srvr_nm+'/'+self.ingstn_dict[i]['extrnl_srvr_file_path']
                                        return_message=iu.execute_azcopy(self,trigger_out_path,azure_full_path)

                            i=i+1
                        if return_message=='success':
                            return_message=iu.final_ingstn_job_status_update(self)
            else:
                return_message="Ingestion Type or Process Type for Egress is not valid. Check Master Job Metadata table"
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
  
               
    def create_local_path(self,local_path_with_file_name):
        """
    Creates a local directory specified by the given path.

    Args:
        local_path_with_file_name (str): The path of the directory to create.
        """
        import os
        directory_path = os.path.dirname(local_path_with_file_name)
    
        # Create the directory structure if it does not exist
        if not os.path.exists(directory_path):
            os.makedirs(directory_path)
            print(f"Created directory {directory_path}")
           
        
    def clean_gcs_folder(self,gcs_full_folder_path):
        """
    Cleans up a Google Cloud Storage (GCS) folder by deleting all blobs within it.

    Args:
        gcs_full_folder_path (str): The full path of the GCS folder (e.g., 'gs://bucket_name/folder_name').
        """
        from google.cloud import storage
        bucket_name=''
        folder_name=''
        bucket_name,folder_name=gcs_full_folder_path.replace('gs://','').split('/',1)
        if folder_name.startswith('/'):
            folder_name=folder_name[1:]
        if not folder_name.endswith('/'):
            folder_name=folder_name+"/"
        storage_client = storage.Client()
        bucket = storage_client.get_bucket(bucket_name)
    
    # Retrieve a list of blobs in the specified folder
        folder_blobs = bucket.list_blobs(prefix=folder_name)
    
    # Delete each blob in the folder
        for blob in folder_blobs:
            print(blob.name)
            blob.delete()
        

    def move_blob(self,bucket_name, blob_name, destination_bucket_name, destination_blob_name):
        """
    Moves a blob from one GCS bucket to another.

    Args:
        bucket_name (str): The name of the source bucket.
        blob_name (str): The name of the blob to move.
        destination_bucket_name (str): The name of the destination bucket.
        destination_blob_name (str): The name of the blob in the destination bucket.

    Returns:
        str: A message indicating the result of the move operation.
        """
        from google.cloud import storage
        import traceback
        import re
        return_message='success'
        try:
            storage_client = storage.Client()
            source_bucket = storage_client.bucket(bucket_name)
            source_blob = source_bucket.blob(blob_name)
            destination_bucket = storage_client.bucket(destination_bucket_name)
            destination_blob_name=destination_bucket.blob(destination_blob_name)
            blob_copy = source_bucket.copy_blob(source_blob, destination_bucket, destination_blob_name.name)
            source_bucket.delete_blob(blob_name)
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
            print(return_message)
        return return_message
    

    def gcs_bucket_validation(self,bucket_name):
        """
    Validates if a GCS bucket exists.

    Args:
        bucket_name (str): The name of the GCS bucket to validate.

    Returns:
        bool: True if the bucket exists, False otherwise.
        """
        from google.cloud import storage
        try:
            s1=storage.Client()
            print(f'Storage Project is {s1.project}')
            bucket=s1.get_bucket(bucket_name)
            return True
        except:
            return False
        
    
    def html_eml_hdr_prep(self,html_hdr_dict):
        """
    Prepares the HTML header for an email based on the provided dictionary.

    Args:
        html_hdr_dict (dict): A dictionary containing header information.

    Returns:
        str: The HTML string for the email header.
        """
        import datetime
        print(html_hdr_dict)
        table_html_temp=''
        table_html_temp="<style> caption{font-weight:bold;}</style>"
        table_html_temp += "<table style='broder-collapse:collapse; font-size: 10px;'>"
        if self.fdp_prcs_typ.lower()=='dqa':
            table_html_temp += f"<caption> List of artifacts that failed during file ingestion process as of {datetime.date.today()}</caption>"
        elif self.fdp_prcs_typ.lower()=='integration':
            table_html_temp += f"<caption> List of artifacts that failed during Integration process as of {datetime.date.today()}</caption>"
        elif self.fdp_prcs_typ.lower()=='Ingestion' or self.fdp_prcs_typ.lower()=='ingestion':
            table_html_temp += f"<caption> List of artifacts that failed during Ingestion process as of {datetime.date.today()}</caption>"
        elif self.fdp_prcs_typ.lower()=='Egress' or self.fdp_prcs_typ.lower()=='egress':
            table_html_temp += f"<caption> List of artifacts that failed/blocked during Egress process as of {datetime.date.today()}</caption>"
        table_html_temp += "<tr>"
        sorted_dict={}
        sorted_dict=dict(sorted(html_hdr_dict.items(), key=lambda x:x[0]))
        
        for key_t,val_t in sorted_dict.items():
            table_html_temp += "<th style='border: 1px solid black;padding: 8px; background-color:#8B0000; color:white;'>"+val_t+"</th>"
        return table_html_temp

    
        
    def dqa_query_prep_exec(self,col_refrn_nm,index_num=0):
        """
    Prepares and executes data quality assurance (DQA) queries.

    This method checks the DQA rules for a specified column and executes the necessary queries to validate the data.

    Args:
        col_refrn_nm (str): The name of the column to validate.
        index_num (int): The index of the entry in the ingestion dictionary (default is 0).

    Returns:
        str: A message indicating the result of the DQA process.
        """
        from google.cloud import bigquery
        from datetime import datetime
        import traceback
        import re
        client_dqa_1=bigquery.Client()
        connct_key=''
        connct_key=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
        import EgressUtil as eu
        import dqaUtil as dqu
        
        job_strt_tm=datetime.now()
        return_message='success'
        dqa_sql=''
        dqa_sum_sql=''
        sel_sql=''
        dqa_cnt_chk=''
        outer_sql=''
        final_col_dqa_sql=''
        temp_table=''
        tot_rec_cnt=0
        thrshld_rec_cnt=0
        sel_unq_col_sql_farm=''
        local_prjct_nm=''
        local_dtst_nm=''
        local_tbl_nm=''
        html_int_hdr_dict={}
        if self.fdp_prcs_typ.lower()=='integration':
            tbl_lvl_err_flg='success'
            html_tbl_hdr=''
            html_int_hdr_dict={1:'Sno',2:'Artifact Table Name',3:'Field',4:'Error Description'}
            pivot_sql_v1=''
            tbl_lvl_err_pass='N'
            tbl_lvl_err_tbl_sql=''
            dqa_eml_notifctn_flg=''
            project_name=''
            dataset_name=''
            table_name=''
            #print('integration')
            sql_chk="select col_refrn_nm,prjct_nm,dtst_nm,tbl_nm,dqa_thrshld_typ,dqa_thrshld_val,dqa_rec_unq_id,dqa_stg_dtst,dqa_to_eml_id,coalesce(dqa_eml_notifctn_flg,'N') dqa_eml_notifctn_flg from "+self.prcs_chld_full_path +" where grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"' and col_refrn_nm='"+col_refrn_nm+"' and actv_flg in ('Y','y')"
            rs_sql_chk=client_dqa_1.query(sql_chk).result()
            #print(sql_chk)
            try:
                if rs_sql_chk.total_rows>0:
                    for rs in rs_sql_chk:
                        local_prjct_nm=rs.prjct_nm
                        local_dtst_nm=rs.dtst_nm
                        local_tbl_nm=rs.tbl_nm
                        dqa_eml_notifctn_flg=rs.dqa_eml_notifctn_flg
                        dqa_to_eml_id=rs.dqa_to_eml_id
                        exe_final_dqa_sql=''
                        src_tbl_empty_chk_sql=''
                        src_tbl_empty_chk_sql="select count(*) cnt from "+rs.prjct_nm+"."+rs.dtst_nm+"."+rs.tbl_nm
                        rs_src_tbl_empty_chk_sql=client_dqa_1.query(src_tbl_empty_chk_sql).result()
                        #print(rs_src_tbl_empty_chk_sql.total_rows)
                        #print(src_tbl_empty_chk_sql)
                        for r in rs_src_tbl_empty_chk_sql:
                            tot_rec_cnt=r.cnt
                        if tot_rec_cnt > 0:
                            project_name=rs.prjct_nm
                            dataset_name=rs.dtst_nm
                            table_name=rs.tbl_nm
                            temp_table=''
                            rs_exec_final_dqa_sql=''
                            err_trck_sql=''
                            temp_table=self.prjct_nm+"."+self.staging_dataset_nm+".dqa_"+rs.tbl_nm
                            if rs.dqa_thrshld_typ=='1':
                                thrshld_rec_cnt=rs.dqa_thrshld_val
                            elif rs.dqa_thrshld_typ=='2' and rs.dqa_thrshld_val == 0:
                                thrshld_rec_cnt=0
                            elif rs.dqa_thrshld_typ=='2' and rs.dqa_thrshld_val > 0:
                                thrshld_rec_cnt=(tot_rec_cnt*rs.dqa_thrshld_val)/100
                            #print('thrshld')
                            #print(thrshld_rec_cnt)
                            #print('table count')
                            sel_unq_col_farm=''
                            sel_unq_col_temp=''
                            sel_sql=''
                            if rs.dqa_rec_unq_id!=None and rs.dqa_rec_unq_id!='':
                                sel_unq_col_temp=rs.dqa_rec_unq_id
                                sel_unq_col_sql_farm="select farm_fingerprint(concat("+sel_unq_col_temp+")) as sel_unq_col_farm from "+rs.prjct_nm+"."+rs.dtst_nm+"."+rs.tbl_nm
                                rs_sel_unq_col_sql_farm=client_dqa_1.query(sel_unq_col_sql_farm).result()
                                for r in rs_sel_unq_col_sql_farm:
                                    sel_unq_col=r.sel_unq_col_farm
                                #sel_unq_col_sql="select STRING_AGG(column_name,',' order by ordinal_position ) as sel_unq_col from anbc-pss-dev.fdm_cnf_pss_dev.INFORMATION_SCHEMA.COLUMNS  WHERE TABLE_NAME='"+rs.tbl_nm+"'"
                                #rs_sel_unq_col_sql=client_dqa_1.query(sel_unq_col_sql).result()
                                #for r in sel_unq_col_temp.split(','):
                                sel_unq_col_farm="farm_fingerprint(concat("+sel_unq_col_temp+"))"
                                for rt in sel_unq_col_temp.split(','):
                                    sel_sql=sel_sql+rt+","
                            else:
                                sel_unq_col_sql_farm="select farm_fingerprint(concat(STRING_AGG(column_name,',' order by ordinal_position ))) as sel_unq_col_farm from "+rs.prjct_nm+"."+rs.dtst_nm+".INFORMATION_SCHEMA.COLUMNS  WHERE TABLE_NAME='"+rs.tbl_nm+"'"
                                rs_sel_unq_col_sql_farm=client_dqa_1.query(sel_unq_col_sql_farm).result()
                                for r in rs_sel_unq_col_sql_farm:
                                    sel_unq_col=r.sel_unq_col_farm
                                sel_unq_col_sql="select STRING_AGG(column_name,',' order by ordinal_position ) as sel_unq_col from "+rs.prjct_nm+"."+rs.dtst_nm+".INFORMATION_SCHEMA.COLUMNS  WHERE TABLE_NAME='"+rs.tbl_nm+"'"
                                rs_sel_unq_col_sql=client_dqa_1.query(sel_unq_col_sql).result()
                                for r in rs_sel_unq_col_sql:
                                    sel_unq_col_farm="farm_fingerprint(concat("+r.sel_unq_col+"))"
                                    for rt in r.sel_unq_col.split(','):
                                        sel_sql=sel_sql+rt+","
                            #print(sel_unq_col_farm)
                            init_pivot_sql_v1="select '"+connct_key+"' as enr_connct_key,cast('"+str(job_strt_tm)+"' as timestamp) enr_rec_insrt_ts,'"+sel_unq_col_farm+"' rec_unq_key_frmatn,"+str(sel_unq_col_farm)+" as rec_unq_key,"
                            tbl_lvl_pivot_sql_v1=''
                            tbl_lvl_dqa_sql_frm="select a.*,b.* from "+self.fdp_dqa_rule_dtl_full_path+" a inner join "+self.fdp_dqa_rule_ref_full_path+" b on a.dqa_refrn_key=b.dqa_refrn_key and a.actv_flg=b.actv_flg where a.grp_prcs_nm='"+self.grp_prcs_nm+"' and a.prcs_nm='"+self.prcs_nm+"' and a.col_refrn_nm='"+col_refrn_nm+"' and a.actv_flg in ('Y','y') and a.dqa_ctgry_cd in ('T','t') order by a.rule_num"
                            rs_tbl_lvl_dqa_sql_frm=client_dqa_1.query(tbl_lvl_dqa_sql_frm).result()
                            if rs_tbl_lvl_dqa_sql_frm.total_rows>0:
                                for tbl_lvl_rs in rs_tbl_lvl_dqa_sql_frm:
                                    tbl_lvl_sub_query=client_dqa_1.query(tbl_lvl_rs.dqa_custm_rule).result()
                                    if tbl_lvl_sub_query.total_rows>0: #tbl_lvl_err_flg
                                        tbl_lvl_err_pass='Y'
                                        tbl_lvl_pivot_sql_v1=tbl_lvl_pivot_sql_v1+" select '"+connct_key+"' as  enr_connct_key,cast('"+str(job_strt_tm)+"' as timestamp) enr_rec_insrt_ts,'"+local_prjct_nm+"."+local_dtst_nm+"."+local_tbl_nm+"' as dqa_tbl_nm,'"+tbl_lvl_rs.dqa_custm_rule+"' as dqa_sql,'"+tbl_lvl_rs.dqa_actn_cd+"' as err_typ,'"+tbl_lvl_rs.custom_dq_desc+"' as err_custm_desc union all "
                                        if tbl_lvl_rs.dqa_soft_chk_flg not in ('Y','y') and tbl_lvl_err_flg=='success':
                                            tbl_lvl_err_flg='fail'
                                if tbl_lvl_err_pass=='Y':
                                    tbl_lvl_err_tbl_sql=" insert into "+self.err_tbl_lvl_full_path+" (enr_connct_key,dqa_tbl_nm,enr_rec_insrt_ts,err_dtl) select enr_connct_key,dqa_tbl_nm,enr_rec_insrt_ts,array_agg(struct(dqa_sql,err_typ,err_custm_desc)) as err_dtl from ("+tbl_lvl_pivot_sql_v1[:-10]+") a group by 1,2,3"
                                    rs_tbl_lvl_err_tbl_sql=client_dqa_1.query(tbl_lvl_err_tbl_sql).result()
                            #print(tbl_lvl_err_tbl_sql)
                            dqa_sql_frm="select a.*,b.* from "+self.fdp_dqa_rule_dtl_full_path+" a inner join "+self.fdp_dqa_rule_ref_full_path+" b on a.dqa_refrn_key=b.dqa_refrn_key and a.actv_flg=b.actv_flg where a.grp_prcs_nm='"+self.grp_prcs_nm+"' and a.prcs_nm='"+self.prcs_nm+"' and a.col_refrn_nm='"+col_refrn_nm+"' and a.actv_flg in ('Y','y') and a.dqa_ctgry_cd in ('C','c') order by a.rule_num"
                            rs_dqa_sql_frm=client_dqa_1.query(dqa_sql_frm).result()
                            if rs_dqa_sql_frm.total_rows>0:
                                for rs_dqa in rs_dqa_sql_frm:
                                    if rs_dqa.col_nm not in sel_sql.split(','):
                                        sel_sql=sel_sql+rs_dqa.col_nm+","
                                    if rs_dqa.dqa_refrn_key==2:
                                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                                    if rs_dqa.dqa_refrn_key==16:
                                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                                    if rs_dqa.dqa_refrn_key==17:
                                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                                    if rs_dqa.dqa_refrn_key==18:
                                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                                    if rs_dqa.dqa_refrn_key==19:
                                        dqa_sql=dqa_sql+"case when safe_cast(concat("+rs_dqa.col_nm+",'-01-01') as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                                    if rs_dqa.dqa_refrn_key==3:
                                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') between safe_cast('"+rs_dqa.dqa_custm_rule.split(',')[0]+"' as date format '"+rs_dqa.dqa_dtl+"') and safe_cast('"+rs_dqa.dqa_custm_rule.split(',')[1]+"' as date format '"+rs_dqa.dqa_dtl+"') then 0 else 1 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "                    
                                    if rs_dqa.dqa_refrn_key==5:
                                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as numeric) between safe_cast('"+rs_dqa.dqa_custm_rule.split(',')[0]+"' as numeric) and safe_cast('"+rs_dqa.dqa_custm_rule.split(',')[1]+"' as numeric) then 0 else 1 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "                        
                                    if rs_dqa.dqa_refrn_key==1:
                                        dqa_sql=dqa_sql+" case when "+rs_dqa.col_nm+" is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                                    if rs_dqa.dqa_refrn_key==11:
                                        dqa_sql=dqa_sql+" case when safe_cast("+rs_dqa.col_nm+" as numeric) is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                                    if rs_dqa.dqa_refrn_key==6:
                                        lst_val=''
                                        if rs_dqa.dqa_custm_rule!=None and rs_dqa.dqa_custm_rule!='':
                                            val=rs_dqa.dqa_custm_rule.split(',')
                                            for v in val:
                                                if not(v.startswith("'") and v.endswith("'")):
                                                    lst_val=lst_val+"'"+v+"',"
                                                else:
                                                    lst_val=lst_val+v+","
                                            dqa_sql=dqa_sql+"case when cast("+rs_dqa.col_nm+" as string) in ("+lst_val[:-1]+") then 0 else 1 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                            pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,"+rs_dqa.col_nm+" as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                                    dqa_sum_sql=dqa_sum_sql+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                                    if rs_dqa.dqa_soft_chk_flg not in ('Y','y'):
                                        dqa_cnt_chk=dqa_cnt_chk+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"+"
                                    main_inner_sql="select "+sel_sql+dqa_sql[:-1]+" from "+rs.prjct_nm+"."+rs.dtst_nm+"."+rs.tbl_nm
                                    outter_sql=init_pivot_sql_v1+sel_sql+dqa_sum_sql+"case when ("+dqa_cnt_chk[:-1]+") = 0 then 0 else 1 end rec_stus_ind,sum(case when ("+dqa_cnt_chk[:-1]+") = 0 then 0 else 1 end) over(partition by 1) tot_fail_cnt,count(*) over(partition by 1) total_rec_cnt from ("+main_inner_sql+") a"
                                    final_dqa_sql="select a.*,case when a.tot_fail_cnt>"+str(thrshld_rec_cnt)+" then 'fail' else 'success' end final_dqa_status from ("+outter_sql+") a"
                                    exe_final_dqa_sql="create or replace table "+temp_table+" options(labels=[('owner', 'dfm_batch_cvshealth')]) as ("+final_dqa_sql+");"
                                    err_trck_sql="insert into "+self.err_row_lvl_full_path+" (enr_connct_key,enr_rec_insrt_ts,rec_unq_key_frmatn,rec_unq_key,err_dtl) select enr_connct_key,enr_rec_insrt_ts,rec_unq_key_frmatn,cast(rec_unq_key as string) rec_unq_key,array_agg(struct(err_col_nm,err_col_val,err_typ,err_custm_desc)) as err_dtl from ("+pivot_sql_v1[:-10]+") a group by 1,2,3,4"
                                #print(final_dqa_sql)
                                rs_exec_final_dqa_sql=client_dqa_1.query(exe_final_dqa_sql).result()
                                #print(err_trck_sql)
                                rs_err_trck_sql=client_dqa_1.query(err_trck_sql).result()
                                col_lvl_result="select case when '"+tbl_lvl_err_flg+"'='fail' then 'fail' when '"+tbl_lvl_err_flg+"'='success' and final_dqa_status='fail' then 'fail' else 'success' end final_dqa_status from (select distinct final_dqa_status from "+temp_table+") a"
                                #print(col_lvl_result)
                                rs_col_lvl_result=client_dqa_1.query(col_lvl_result).result()
                                for rn in rs_col_lvl_result:
                                    return_message=rn.final_dqa_status
                                clean_up_sql="drop table "+self.prjct_nm+"."+self.staging_dataset_nm+".dqa_"+local_tbl_nm
                                rs_clean_up_sql=client_dqa_1.query(clean_up_sql).result()
                            else:
                                return_message=tbl_lvl_err_flg
                            #print(outter_sql)
                            #print(sel_sql)
                            #print(dqa_sql)
                            #print(err_trck_sql)
                            status='completed'
                            err_msg="DQA process "+return_message
                            ingstn_abc_sql="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"',null,'"+local_prjct_nm+"."+local_dtst_nm+"."+local_tbl_nm+"',null,"+str(tot_rec_cnt)+","+str(0)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                            rs_ingstn_abc_sql=client_dqa_1.query(ingstn_abc_sql).result()
                            #print('dqa_eml_notifctn_flg')
                            #print(dqa_eml_notifctn_flg)
                            if return_message=='fail' and dqa_eml_notifctn_flg=='Y':
                                self.html_sno=0
                                self.table_html=''
                                self.email_to_lst=''
                                self.email_subject=" (SECUREMAIL)  "+self.grp_prcs_nm.upper()+" Data Quality Failure (Integration) in "+self.env+" for Group process : "+self.grp_prcs_nm+" --> process : "+self.prcs_nm
                                html_tbl_hdr=self.html_eml_hdr_prep(html_int_hdr_dict)
                                rs_sql_temp="SELECT '"+project_name+"."+dataset_name+"."+table_name+"' as tbl_nm,a.col_nm,a.err_desc from (SELECT distinct err_dtl.err_col_nm col_nm,err_dtl.err_custm_desc err_desc FROM "+self.err_row_lvl_full_path+",unnest(err_dtl) err_dtl where enr_connct_key='"+connct_key+"' and enr_rec_insrt_ts='"+str(job_strt_tm)+"' union all SELECT distinct 'Table Level Error' col_nm,err_dtl.err_custm_desc err_desc FROM "+self.err_tbl_lvl_full_path+",unnest(err_dtl) err_dtl where enr_connct_key='"+connct_key+"' and enr_rec_insrt_ts='"+str(job_strt_tm)+"') a" 
                                print(rs_sql_temp)
                                rs_rs_sql_temp=client_dqa_1.query(rs_sql_temp).result()
                                eml_insrt_sql=''
                                for r in rs_rs_sql_temp:
                                    self.html_sno=self.html_sno+1
                                    self.table_html +="<tr>"
                                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{self.html_sno}</td>"
                                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.tbl_nm}</td>"
                                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.col_nm}</td>"
                                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.err_desc}</td>"
                                    self.table_html += "</tr>"
                                if self.table_html!='':
                                    if len(self.intgratn_grp_prcs_list)==0:
                                        eml_del_sql="delete from "+self.fdl_email_notify_temp_full_path+" where grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"'"
                                        rs_eml_del_sql=client_dqa_1.query(eml_del_sql).result()
                                        self.intgratn_grp_prcs_list.append(self.grp_prcs_nm+":"+self.prcs_nm)
                                    elif len(self.intgratn_grp_prcs_list)>0 and self.grp_prcs_nm+":"+self.prcs_nm not in self.intgratn_grp_prcs_list:
                                        eml_del_sql="delete from "+self.fdl_email_notify_temp_full_path+" where grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"'"
                                        rs_eml_del_sql=client_dqa_1.query(eml_del_sql).result()
                                        self.intgratn_grp_prcs_list.append(self.grp_prcs_nm+":"+self.prcs_nm)
                                    for eml in dqa_to_eml_id.split(','):
                                        if eml not in self.email_to_lst:
                                            self.email_to_lst=self.email_to_lst+eml+","
                                    self.table_html=html_tbl_hdr+self.table_html
                                    self.table_html += "</table>"
                                    eml_insrt_sql="insert into "+self.fdl_email_notify_temp_full_path+" values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.email_to_lst+"','"+self.email_subject+"',\""+self.table_html+"\",'N')"
                                    rs_eml_insrt_sql=client_dqa_1.query(eml_insrt_sql).result()
                                    print(eml_insrt_sql)
                        else:
                            return_message='Source DQA table is empty'
                            status='Abend'
                            err_msg=return_message
                            ingstn_abc_sql="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"',null,'"+local_prjct_nm+"."+local_dtst_nm+"."+local_tbl_nm+"',null,"+str(tot_rec_cnt)+","+str(0)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                            rs_ingstn_abc_sql=client_dqa_1.query(ingstn_abc_sql).result()
                else:
                    return_message='Not a valid table entry for DQA in Detailed Metadata table'
                    status='Abend'
                    err_msg=return_message
                    ingstn_abc_sql="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"',null,'"+local_prjct_nm+"."+local_dtst_nm+"."+local_tbl_nm+"',null,"+str(tot_rec_cnt)+","+str(0)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                    rs_ingstn_abc_sql=client_dqa_1.query(ingstn_abc_sql).result()
            except:
                return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        elif self.fdp_prcs_typ.lower()=='dqa':
            #print('delete inside dqa')
            temp_string="count(*) over(partition by lnd_rec_insrt_ts)"
            max_src_ts=''
            src_min=''
            src_max=''
            where_clause=''
            dqa_prcs_tot_rec=''
            init_pivot_sql_v1="select enr_connct_key,cast(lnd_rec_insrt_ts as timestamp) lnd_rec_insrt_ts,md5_val,enr_rec_insrt_ts,"
            pivot_sql_v1=''
            final_sql_v1=''
            temp_table_hdr_dtl=self.prjct_nm+"."+self.staging_dataset_nm+".dqa_intrm_"+self.ingstn_dict[index_num]['tbl_nm']
            sql_max="select coalesce(cast(max(src_tbl_max_rec_ts) as timestamp),'1900-01-01') as max_val from "+self.ingst_abc_tbl_full_path+" where grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"' and trgt_lnd_tbl='"+self.my_dict[self.ingstn_dict[index_num]['col_refrn_nm']]+"' and src_tbl_max_rec_ts is not null"
            #print(sql_max)
            rs_sql_max=client_dqa_1.query(sql_max).result()
            if rs_sql_max.total_rows==0:
                max_src_ts='1900-01-01'
            for rs in rs_sql_max:
                max_src_ts=rs.max_val
            #print(max_src_ts)
            src_min_max_sql="select distinct cast(lnd_rec_insrt_ts as timestamp) lnd_rec_insrt_ts,CONNCT_KEY as cnf_connct_key,count(*) over(partition by cast(lnd_rec_insrt_ts as timestamp)) tot_file_lvl_rec, min(cnf_rec_insrt_ts) over(partition by 1) src_min,max(cnf_rec_insrt_ts) over(partition by 1) src_max,count(*) over(partition by 1) tot_rec,case when '"+str(self.ingstn_dict[index_num]['dqa_thrshld_typ'])+"'='1' then "+str(self.ingstn_dict[index_num]['dqa_thrshld_val'])+" when '"+str(self.ingstn_dict[index_num]['dqa_thrshld_typ'])+"'='2' and "+str(self.ingstn_dict[index_num]['dqa_thrshld_val'])+" > 0 then ("+temp_string+"*"+str(self.ingstn_dict[index_num]['dqa_thrshld_val'])+")/100 else 0 end thrshld_rec_cnt,'N' as tbl_lvl_failure_ind  from "+self.ingstn_dict[index_num]['src_tbl_full_path']+" where cast(cnf_rec_insrt_ts as timestamp) > cast('"+str(max_src_ts)+"' as timestamp)"
            #print(src_min_max_sql)
            crt_temp_tbl_sql="create or replace table "+temp_table_hdr_dtl+" options(labels=[('owner', 'fdl_batch_cvshealth')]) as ("+src_min_max_sql+")"
            rs_src_min_max_sql=client_dqa_1.query(crt_temp_tbl_sql).result()
            sel_sql_temp_v1="select * from "+temp_table_hdr_dtl
            rs_sel_sql_temp_v1=client_dqa_1.query(sel_sql_temp_v1).result()
            if rs_sel_sql_temp_v1.total_rows > 0:
                for rs in rs_sel_sql_temp_v1:
                    src_min=rs.src_min
                    src_max=rs.src_max
                    dqa_prcs_tot_rec=rs.tot_rec
                where_clause=" cnf_rec_insrt_ts between cast('"+str(src_min)[0:26]+"' as timestamp) and cast('"+str(src_max)[0:26]+"' as timestamp) "
                #print(where_clause)
                temp_table=self.prjct_nm+"."+self.staging_dataset_nm+".dqa_"+self.ingstn_dict[index_num]['tbl_nm']
                temp_table_pivot_tbl_nm=self.prjct_nm+"."+self.staging_dataset_nm+".dqa_pivot_"+self.ingstn_dict[index_num]['tbl_nm']
                sel_unq_col=''
                sel_unq_col=self.ingstn_dict[index_num]['dqa_rec_unq_id']
                dfm_rec_ovrall_dsply_flg=''
                tbl_lvl_err_tbl_sql=''
                tbl_lvl_pivot_sql_v1=''
                tbl_lvl_err_pass='N'
                tbl_lvl_err_flg=''
                ## newly added code
                tbl_lvl_dqa_sql_frm="select a.*,b.* from "+self.fdp_dqa_rule_dtl_full_path+" a inner join "+self.fdp_dqa_rule_ref_full_path+" b on a.dqa_refrn_key=b.dqa_refrn_key and a.actv_flg=b.actv_flg where a.grp_prcs_nm='"+self.grp_prcs_nm+"' and a.prcs_nm='"+self.prcs_nm+"' and a.col_refrn_nm='"+col_refrn_nm+"' and a.actv_flg in ('Y','y') and a.dqa_ctgry_cd in ('T','t') order by a.rule_num"
                rs_tbl_lvl_dqa_sql_frm=client_dqa_1.query(tbl_lvl_dqa_sql_frm).result()
                if rs_tbl_lvl_dqa_sql_frm.total_rows>0:
                    print(f'logging the rows {rs_tbl_lvl_dqa_sql_frm.total_rows}')
                    for tbl_lvl_rs in rs_tbl_lvl_dqa_sql_frm:
                        query_temp_sql=''
                        if tbl_lvl_rs.dqa_refrn_key == 15:
                            print(f'logging the query {tbl_lvl_rs.dqa_refrn_key}')
                            file_dup_sql="select cast(b.lnd_job_strt_ts as timestamp) lnd_rec_insrt_ts,b.lnd_src_obj_nm                                FROM "+temp_table_hdr_dtl+" a inner join "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" b                                on cast(a.lnd_rec_insrt_ts as datetime)=b.lnd_job_strt_ts and a.cnf_connct_key=b.cnf_connct_key                                where b.cnf_src_tot_rec_read<>b.cnf_tot_rec_wrtn"
                            rs_file_dup_sql=client_dqa_1.query(file_dup_sql).result()
                            if rs_file_dup_sql.total_rows>0:
                                tbl_lvl_err_pass='Y'
                                for res1 in rs_file_dup_sql:
                                    tbl_lvl_pivot_sql_v1=tbl_lvl_pivot_sql_v1+" select '"+connct_key+"' as  enr_connct_key,cast('"+str(res1.lnd_rec_insrt_ts)+"' as timestamp) lnd_rec_insrt_ts,cast('"+str(job_strt_tm)+"' as timestamp) enr_rec_insrt_ts,'"+self.ingstn_dict[index_num]['src_tbl_full_path']+"' as dqa_tbl_nm,'NA' as dqa_sql,'"+tbl_lvl_rs.dqa_actn_cd+"' as err_typ,'"+res1.lnd_src_obj_nm+" "+tbl_lvl_rs.custom_dq_desc+"' as err_custm_desc union all "
                                    if tbl_lvl_rs.dqa_soft_chk_flg not in ('Y','y'):
                                        tbl_lvl_err_flg_fl="update "+temp_table_hdr_dtl+" set tbl_lvl_failure_ind='Y' where lnd_rec_insrt_ts=cast('"+str(res1.lnd_rec_insrt_ts)+"' as timestamp)"
                                        rs_tbl_lvl_err_flg_fl=client_dqa_1.query(tbl_lvl_err_flg_fl).result()
                        else:
                            query_temp_sql=tbl_lvl_rs.dqa_custm_rule.replace('<incremental>',where_clause)
                            print(query_temp_sql)
                            tbl_lvl_sub_query=client_dqa_1.query(query_temp_sql).result()
                            print('in else- query_temp_sql')
                            if tbl_lvl_sub_query.total_rows>0: #tbl_lvl_err_flg
                                print(f'tbl_lvl_sub_query {tbl_lvl_sub_query}')
                                tbl_lvl_err_pass='Y'
                                for res in tbl_lvl_sub_query:
                                    print(f'logging the query res {res}')
                                    print(f'logging the query res lnd_rec_insrt_ts {res.lnd_rec_insrt_ts}')
                                    tbl_lvl_pivot_sql_v1=tbl_lvl_pivot_sql_v1+" select '"+connct_key+"' as  enr_connct_key,cast('"+str(res.lnd_rec_insrt_ts)+"' as timestamp) lnd_rec_insrt_ts,cast('"+str(job_strt_tm)+"' as timestamp) enr_rec_insrt_ts,'"+self.ingstn_dict[index_num]['src_tbl_full_path']+"' as dqa_tbl_nm,'"+tbl_lvl_rs.dqa_custm_rule+"' as dqa_sql,'"+tbl_lvl_rs.dqa_actn_cd+"' as err_typ,'"+tbl_lvl_rs.custom_dq_desc+"' as err_custm_desc union all "
                                    print(f'logging the query {tbl_lvl_pivot_sql_v1}')
                                    if tbl_lvl_rs.dqa_soft_chk_flg not in ('Y','y'):
                                        tbl_lvl_err_flg="update "+temp_table_hdr_dtl+" set tbl_lvl_failure_ind='Y' where lnd_rec_insrt_ts=cast('"+str(res.lnd_rec_insrt_ts)+"' as timestamp)"
                                        rs_tbl_lvl_err_flg=client_dqa_1.query(tbl_lvl_err_flg).result()
                    if tbl_lvl_err_pass=='Y':
                        tbl_lvl_err_tbl_sql=" insert into "+self.err_tbl_lvl_full_path+" (enr_connct_key,lnd_rec_insrt_ts,dqa_tbl_nm,enr_rec_insrt_ts,err_dtl) select enr_connct_key,lnd_rec_insrt_ts,dqa_tbl_nm,enr_rec_insrt_ts,array_agg(struct(dqa_sql,err_typ,err_custm_desc)) as err_dtl from ("+tbl_lvl_pivot_sql_v1[:-10]+") a group by 1,2,3,4"
                        rs_tbl_lvl_err_tbl_sql=client_dqa_1.query(tbl_lvl_err_tbl_sql).result()
                #print(tbl_lvl_err_tbl_sql)
                dqa_sql_frm="select a.*,b.* from "+self.fdp_dqa_rule_dtl_full_path+" a inner join "+self.fdp_dqa_rule_ref_full_path+" b on a.dqa_refrn_key=b.dqa_refrn_key and a.actv_flg=b.actv_flg where a.grp_prcs_nm='"+self.grp_prcs_nm+"' and a.prcs_nm='"+self.prcs_nm+"' and a.col_refrn_nm='"+col_refrn_nm+"' and a.actv_flg in ('Y','y') and a.dqa_ctgry_cd in ('C','c') order by a.rule_num"
                print(dqa_sql_frm)
                rs_dqa_sql_frm=client_dqa_1.query(dqa_sql_frm).result()
                for rs_dqa in rs_dqa_sql_frm:
                    if rs_dqa.col_nm not in sel_sql.split(','):
                        sel_sql=sel_sql+rs_dqa.col_nm+","
                    if rs_dqa.dqa_refrn_key==2:
                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                    if rs_dqa.dqa_refrn_key==16:
                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                    if rs_dqa.dqa_refrn_key==17:
                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                    if rs_dqa.dqa_refrn_key==18:
                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                    if rs_dqa.dqa_refrn_key==20:
                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                    if rs_dqa.dqa_refrn_key==19:
                        dqa_sql=dqa_sql+"case when safe_cast(concat("+rs_dqa.col_nm+",'-01-01') as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                    if rs_dqa.dqa_refrn_key==5:
                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as numeric) between safe_cast('"+rs_dqa.dqa_custm_rule.split(',')[0]+"' as numeric) and safe_cast('"+rs_dqa.dqa_custm_rule.split(',')[1]+"' as numeric) then 0 else 1 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "                        
                    if rs_dqa.dqa_refrn_key==3:
                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') between safe_cast('"+rs_dqa.dqa_custm_rule.split(',')[0]+"' as date format '"+rs_dqa.dqa_dtl+"') and safe_cast('"+rs_dqa.dqa_custm_rule.split(',')[1]+"' as date format '"+rs_dqa.dqa_dtl+"') then 0 else 1 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "                    
                    if rs_dqa.dqa_refrn_key==1:
                        dqa_sql=dqa_sql+" case when "+rs_dqa.col_nm+" is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                    if rs_dqa.dqa_refrn_key==11:
                        dqa_sql=dqa_sql+" case when safe_cast("+rs_dqa.col_nm+" as numeric) is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                    if rs_dqa.dqa_refrn_key==21: # New DQA reference key for timestamp format check
                        dqa_sql=dqa_sql+"case when safe_cast("+rs_dqa.col_nm+" as date format '"+rs_dqa.dqa_dtl+"') is null then 1 else 0 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                        pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,cast("+rs_dqa.col_nm+" as string) as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                    if rs_dqa.dqa_refrn_key==6:
                        lst_val=''
                        if rs_dqa.dqa_custm_rule!=None and rs_dqa.dqa_custm_rule!='':
                            val=rs_dqa.dqa_custm_rule.split(',')
                            for v in val:
                                if not(v.startswith("'") and v.endswith("'")):
                                    lst_val=lst_val+"'"+v+"',"
                                else:
                                    lst_val=lst_val+v+","
                            dqa_sql=dqa_sql+"case when cast("+rs_dqa.col_nm+" as string) in ("+lst_val[:-1]+") then 0 else 1 end as "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                            pivot_sql_v1=pivot_sql_v1+init_pivot_sql_v1+"'"+rs_dqa.col_nm+"' as err_col_nm,"+rs_dqa.col_nm+" as err_col_val,'"+rs_dqa.dqa_actn_cd+"' as err_typ,'"+rs_dqa.custom_dq_desc+"' as err_custm_desc from "+temp_table+" where "+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"=1 union all "
                    dqa_sum_sql=dqa_sum_sql+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+","
                    if rs_dqa.dqa_soft_chk_flg not in ('Y','y'):
                        dqa_cnt_chk=dqa_cnt_chk+rs_dqa.col_refrn_nm.replace(' ','_')+"__"+rs_dqa.col_nm+"__"+str(rs_dqa.rule_num)+"+"
                #print('important')
                #print(pivot_sql_v1)
                final_sql_v1=init_pivot_sql_v1+" array_agg(struct(err_col_nm,err_col_val,err_typ,err_custm_desc)) as err_dtl from ("+pivot_sql_v1[:-10]+") a group by 1,2,3,4"                
                final_col_dqa_sql="select a.*,case when b.tbl_lvl_failure_ind='Y' then 'F' when a.tot_fail_rec>b.thrshld_rec_cnt then 'F' else a.dqa_rec_lvl_chk_flg end dqa_ingstn_lvl_stus_cd,'"+connct_key+"' enr_connct_key,cast('"+str(job_strt_tm)+"' as timestamp) enr_rec_insrt_ts from (select "+sel_unq_col+","+sel_sql+dqa_sum_sql+"case when ("+dqa_cnt_chk[:-1]+") = 0 then 'N' else 'Y' end as dqa_rec_lvl_chk_flg,count(*) over(partition by cast(lnd_rec_insrt_ts as timestamp)) tot_rec,sum(case when ("+dqa_cnt_chk[:-1]+") = 0 then 0 else 1 end ) over(partition by cast(lnd_rec_insrt_ts as timestamp)) tot_fail_rec from (select "+sel_unq_col+","+sel_sql+dqa_sql[:-1]+" from "+self.ingstn_dict[index_num]['src_tbl_full_path']+" where cast(cnf_rec_insrt_ts as timestamp) between cast('"+str(src_min)+"' as timestamp) and cast('"+str(src_max)+"' as timestamp)) a) a inner join "+temp_table_hdr_dtl+" b on cast(a.lnd_rec_insrt_ts as timestamp)=cast(b.lnd_rec_insrt_ts as timestamp)"
                final_err_insrt="insert into "+self.err_row_lvl_full_path+" (enr_connct_key,lnd_rec_insrt_ts,rec_unq_key,enr_rec_insrt_ts,err_dtl) "+final_sql_v1+";"
                temp_insert_sql="create or replace table "+temp_table+" options(labels=[('owner', 'fdl_batch_cvshealth')]) as ("+final_col_dqa_sql+");"
                enr_tbl_insrt="insert into "+self.my_dict[self.ingstn_dict[index_num]['col_refrn_nm']]+" select connct_key cnf_connct_key,cast(lnd_REC_INSRT_TS as timestamp) lnd_rec_insrt_ts,md5_val,enr_connct_key,enr_rec_insrt_ts,dqa_rec_lvl_chk_flg,dqa_ingstn_lvl_stus_cd from "+temp_table
                cnf_enr_dqa_sql="insert into "+self.fdl_cnf_enr_dqa_abc_full_path+" SELECT distinct connct_key cnf_connct_key,cast(lnd_REC_INSRT_TS as datetime),enr_connct_key,cast(enr_rec_insrt_ts as datetime) enr_job_strt_ts,current_datetime as enr_job_end_ts,tot_rec tot_rec_ingstn_lvl,tot_fail_rec tot_rec_fail_col_lvl,'N' tbl_lvl_dqa_fail_ind,case when dqa_ingstn_lvl_stus_cd = 'F' then 'Abend' else 'completed' end job_stus_ingstn_lvl,case when dqa_ingstn_lvl_stus_cd = 'F' then 'DQA failed' else 'NA' end err_msg,'"+self.yarn_app_id+"' yarn_app_id,current_datetime rec_insrt_ts FROM "+temp_table
                #ingst_abc_insrt="insert into anbc-pss-dev.fdm_abc_pss_dev.fdp_ingst_abc select distinct '"+self.grp_prcs_nm+"' as grp_prcs_nm,'"+self.prcs_nm+"' as prcs_nm,'"+self.my_dict[self.ingstn_dict[index_num]['col_refrn_nm']]+"' as trgt_lnd_tbl,'"+self.ingstn_dict[index_num]['src_tbl_full_path']+"' as fle_full_path,'' as sheet_name,sum(tot_rec_ingstn_lvl) over(partition by enr_connct_key) as src_row_cnt,sum(tot_rec_fail_col_lvl) over(partition by enr_connct_key) trgt_tbl_row_cnt,'"+self.yarn_app_id+"' as yarn_app_id,enr_connct_key connct_key,case when sum(case when dqa_ingstn_lvl_stus_cd='F' then 1 else 0 end) over(partition by enr_connct_key)>0 then 'Abend' else 'completed' end job_stus,case when sum(case when dqa_ingstn_lvl_stus_cd='F' then 1 else 0 end) over(partition by enr_connct_key)>0 then 'DQA failed' else 'NA' end err_msg,cast('"+str(job_strt_tm)+"' as datetime) as ingst_strt_ts,current_datetime as ingst_end_ts,cast('"+str(src_min)[0:26]+"' as datetime) as src_tbl_min_rec_ts,cast('"+str(src_max)[0:26]+"' as datetime) src_tbl_max_rec_ts from anbc-pss-dev.fdm_abc_pss_dev.fdl_cnf_enr_dqa_abc"
                ingst_abc_insrt="insert into "+self.ingst_abc_tbl_full_path+" select '"+self.grp_prcs_nm+"' as grp_prcs_nm,'"+self.prcs_nm+"' as prcs_nm,'"+self.my_dict[self.ingstn_dict[index_num]['col_refrn_nm']]+"' as trgt_lnd_tbl,'"+self.ingstn_dict[index_num]['src_tbl_full_path']+"' as fle_full_path,'' as sheet_name,sum(tot_rec_ingstn_lvl) as src_row_cnt,sum(tot_rec_fail_col_lvl) as trgt_tbl_row_cnt,'"+self.yarn_app_id+"' as yarn_app_id,enr_connct_key connct_key,min(job_stus_ingstn_lvl) job_stus,min(err_msg),cast('"+str(job_strt_tm)+"' as datetime) as ingst_strt_ts,current_datetime as ingst_end_ts,cast('"+str(src_min)[0:26]+"' as datetime) as src_tbl_min_rec_ts,cast('"+str(src_max)[0:26]+"' as datetime) src_tbl_max_rec_ts from "+self.fdl_cnf_enr_dqa_abc_full_path+" where enr_connct_key='"+connct_key+"' group by 1,2,3,4,5,8,9,12,13,14,15"
                #print(ingst_abc_insrt)
                upd_src_cnf_enr_lnk_sql="update "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" a set a.enr_grp_prcs_nm='"+self.grp_prcs_nm+"'                ,a.enr_prcs_nm='"+self.prcs_nm+"',a.enr_col_refrn_nm='"+self.ingstn_dict[index_num]['col_refrn_nm']+"',                a.enr_job_strt_ts=cast(b.enr_job_strt_ts as datetime),a.enr_connct_key=b.enr_connct_key,a.enr_dqa_stus=b.job_stus_ingstn_lvl,                 a.dqa_fle_mvmnt_stus='N' from "+self.fdl_cnf_enr_dqa_abc_full_path+" b                 where a.lnd_job_strt_ts=cast(b.lnd_rec_insrt_ts as datetime) and a.cnf_connct_key=b.cnf_connct_key and b.enr_connct_key='"+connct_key+"'"
                #print(upd_src_cnf_enr_lnk_sql)
                #print(temp_insert_sql)
                #print(ingst_abc_insrt)
                #print('2')
                #print(enr_tbl_insrt)
                print('3')
                print(final_err_insrt)
                #print('4')
                #print(cnf_enr_dqa_sql)
                rs_temp_insert_sql=client_dqa_1.query(temp_insert_sql).result()

                rs_enr_tbl_insrt=client_dqa_1.query(enr_tbl_insrt).result()
                rs_final_err_insrt=client_dqa_1.query(final_err_insrt).result()
                rs_cnf_enr_dqa_sql=client_dqa_1.query(cnf_enr_dqa_sql).result()
                rs_ingst_abc_insrt=client_dqa_1.query(ingst_abc_insrt).result()
                rs_upd_src_cnf_enr_lnk_sql=client_dqa_1.query(upd_src_cnf_enr_lnk_sql).result()
                clean_up_sql_1="drop table "+temp_table
                rs_clean_up_sql_1=client_dqa_1.query(clean_up_sql_1).result()
                clean_up_sql_2="drop table "+temp_table_hdr_dtl
                rs_clean_up_sql_2=client_dqa_1.query(clean_up_sql_2).result()
                rs_sql="select distinct lnd_src_obj_nm from "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" where                     enr_grp_prcs_nm='"+self.grp_prcs_nm+"' and enr_prcs_nm='"+self.prcs_nm+"' and enr_col_refrn_nm='"+                    self.ingstn_dict[index_num]['col_refrn_nm']+"' and enr_dqa_stus='Abend' and dqa_fle_mvmnt_stus ='N'"
                r_rs_sql=client_dqa_1.query(rs_sql).result()
                
                rs_sql_temp="SELECT  DISTINCT a.lnd_src_obj_nm file_name,coalesce(b.extrnl_srvr_file_path,'NA') file_path,                c.err_col_nm err_col, c.err_custm_desc err_desc FROM ( SELECT lnd_connct_key,    lnd_col_refrn_nm,                 lnd_src_obj_nm,lnd_grp_prcs_nm,lnd_prcs_nm,                enr_connct_key FROM "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" WHERE enr_connct_key='"+connct_key+"' and                 enr_dqa_stus='Abend'                 and enr_col_refrn_nm='"+self.ingstn_dict[index_num]['col_refrn_nm']+"' and enr_prcs_nm='"+self.prcs_nm+"' and                  enr_grp_prcs_nm='"+self.grp_prcs_nm+"')                 a INNER JOIN "+self.prcs_chld_full_path+" b ON a.lnd_grp_prcs_nm=b.grp_prcs_nm                    AND a.lnd_prcs_nm=b.prcs_nm  AND                 a.lnd_col_refrn_nm=b.col_refrn_nm LEFT JOIN ( SELECT DISTINCT err_dtl.err_col_nm err_col_nm,                err_dtl.err_custm_desc err_custm_desc,enr_connct_key                  FROM "+self.err_row_lvl_full_path+", UNNEST(err_dtl) err_dtl WHERE enr_connct_key='"+connct_key+"' AND                 enr_rec_insrt_ts IN (SELECT CAST(enr_job_strt_ts AS timestamp) FROM "+self.fdl_src_cnf_enr_lnk_tbl_full_path+"                 WHERE enr_connct_key='"+connct_key+"' and enr_dqa_stus='Abend' and                 enr_col_refrn_nm='"+self.ingstn_dict[index_num]['col_refrn_nm']+"'                 and enr_prcs_nm='"+self.prcs_nm+"' and enr_grp_prcs_nm='"+self.grp_prcs_nm+"') UNION ALL                 SELECT DISTINCT 'Table level error' err_col_nm,                err_dtl.err_custm_desc err_custm_desc,enr_connct_key FROM "+self.err_tbl_lvl_full_path+",                UNNEST(err_dtl) err_dtl                 WHERE enr_connct_key='"+connct_key+"' AND enr_rec_insrt_ts IN (SELECT cast(enr_job_strt_ts as timestamp)                 FROM "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" WHERE enr_connct_key='"+connct_key+"' and enr_dqa_stus='Abend'                 and enr_col_refrn_nm='"+self.ingstn_dict[index_num]['col_refrn_nm']+"' and enr_prcs_nm='"+self.prcs_nm+"'                 and enr_grp_prcs_nm='"+self.grp_prcs_nm+"')) c                 ON a.enr_connct_key=c.enr_connct_key"
                print(rs_sql_temp)
                r_rs_sql_temp=client_dqa_1.query(rs_sql_temp).result()
                if r_rs_sql.total_rows > 0 and self.ingstn_dict[index_num]['dqa_eml_notifctn_flg'] in ('Y','y'):
                
                    if self.fdp_extrnl_srvr_connct_flg in ('Y','y') and self.ingstn_dict[index_num]['remote_srvr_file_mvmnt_flg'] in ('Y','y'):
                    #print(rs_sql)
                        file_name_move=[]
                        for r in r_rs_sql_temp:
                            self.html_sno=self.html_sno+1
                            self.table_html +="<tr>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{self.html_sno}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.file_name}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.file_path}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.err_col}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.err_desc}</td>"
                            self.table_html += "</tr>"
                            if r.file_name!='NA':
                                file_name_move.append(r.file_name)
                        file_name_move=list(set(file_name_move))
                        for fle_nm in file_name_move:
                            if self.fdp_extrnl_srvr_typ in ('sharepoint','Sharepoint'):
                                print('Moving the file to Sharepoint Bad_File: ')
                                import dqaUtil as dqu
                                
                                if return_message=='success':
                                    return_message_1= dqu.sharepoint_file_move(self,self.ingstn_dict[index_num]['extrnl_srvr_file_arch_path'],self.ingstn_dict[index_num]['extrnl_srvr_bad_file_path'],fle_nm)
                            else:
                                return_message_1=eu.egress_sftp_remote_file_mvmnt(self,self.fdp_temp_pub_key_path,self.fdp_ingstn_jdbc_srvr_nm,self.fdp_ingstn_jdbc_usr_id,self.ingstn_dict[index_num]['extrnl_srvr_file_arch_path']+fle_nm,self.ingstn_dict[index_num]['extrnl_srvr_bad_file_path']+fle_nm)
                            if return_message_1=='success' or return_message_1=='Not Found':
                                upd_sql="update "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" set dqa_fle_mvmnt_stus='Y'                                 where enr_grp_prcs_nm='"+self.grp_prcs_nm+"' and enr_prcs_nm='"+self.prcs_nm+"' and enr_col_refrn_nm='"+                                self.ingstn_dict[index_num]['col_refrn_nm']+"' and enr_dqa_stus='Abend' and lnd_src_obj_nm='"+fle_nm+"'"
                                #print(upd_sql)
                                rs_upd_sql=client_dqa_1.query(upd_sql).result()
                                ##make the below code common and reconstruct it. 
                                #self.email_body=self.email_body+'<tr><td>'+r.lnd_src_obj_nm+'</td></tr>'
                    elif self.ingstn_dict[index_num]['remote_srvr_file_mvmnt_flg'] in ('Y','y'):
                        file_name_move=[]
                        for r in r_rs_sql_temp:
                            self.html_sno=self.html_sno+1
                            self.table_html +="<tr>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{self.html_sno}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.file_name}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.file_path}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.err_col}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.err_desc}</td>"
                            self.table_html += "</tr>"
                            if r.file_name!='NA':
                                file_name_move.append(r.file_name)
                        file_name_move=list(set(file_name_move))
                        for fle_nm in file_name_move: 
                            import ingestionUtil as iu
                            src_prefix = "/".join(self.ingstn_dict[index_num]['extrnl_srvr_file_arch_path'].split("/")[3:])
                            file_path = f"{src_prefix}/{fle_nm}"
                            print('Moving the file to Bad_File: ',fle_nm)
                            return_message_1 = iu.move_file_from_lnd_to_arch(self,self.ingstn_dict[index_num]['extrnl_srvr_file_arch_path'],self.ingstn_dict[index_num]['extrnl_srvr_bad_file_path'],file_path)
                            if return_message_1=='success' or return_message_1=='Not Found':
                                upd_sql="update "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" set dqa_fle_mvmnt_stus='Y'                                 where enr_grp_prcs_nm='"+self.grp_prcs_nm+"' and enr_prcs_nm='"+self.prcs_nm+"' and enr_col_refrn_nm='"+                                self.ingstn_dict[index_num]['col_refrn_nm']+"' and enr_dqa_stus='Abend' and lnd_src_obj_nm='"+fle_nm+"'"
                                #print(upd_sql)
                                rs_upd_sql=client_dqa_1.query(upd_sql).result()
                    else:
                        file_name_move=[]
                        for r in r_rs_sql_temp:
                            self.html_sno=self.html_sno+1
                            self.table_html +="<tr>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{self.html_sno}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.file_name}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.file_path}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.err_col}</td>"
                            self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.err_desc}</td>"
                            self.table_html += "</tr>"
            else:
                status='completed'
                err_msg='No record to perform DQA'
                ingstn_abc_sql="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.my_dict[self.ingstn_dict[index_num]['col_refrn_nm']]+"',null,null,0,0,'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                rs_ingstn_abc_sql=client_dqa_1.query(ingstn_abc_sql).result()
        return return_message

    
    def dqa_process(self):
        """
    Executes the Data Quality Assurance (DQA) process.

    This method validates data quality rules for specified columns and sends email notifications if errors are found.

    Returns:
        str: A message indicating the result of the DQA process.
        """
        from io import BytesIO, StringIO
        import pandas as pd
        from pyspark.sql.functions import col, lit
        import json
        from datetime import datetime, tzinfo
        import string
        from datetime import date
        from google.cloud import storage
        from google.cloud import bigquery
        import pysftp
        import os
        import traceback
        import re
        import dqaUtil as dqu
        import ingestionUtil as iu
        storage_client1 = storage.Client()
        clnt=bigquery.Client()
        table_html_temp=''
        return_message='success'
        if self.fdp_prcs_typ.lower()=='dqa':
            #return_message=cu.prepare_dtl_mtdt_in_dict(self,self.grp_prcs_nm,self.prcs_nm)
            commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
            return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
            commonUtil_class.clean_up_email_temp_tbl()
            #self.clean_up_email_temp_tbl(self.grp_prcs_nm,self.prcs_nm)
            if return_message == 'success':
                dqu.dqa_entry_validation(self)
                return_message_temp_dqa=''
                if len(self.dqa_err_dtl_dict) != 0:
                    if self.dqa_err_dtl_dict.get('dqa_flg_err','')!='':
                        return_message_temp_dqa=return_message_temp_dqa+"( If process type is Integration then dqa flag in detailed Metadata must be 'Y', impacted Col_refrn_nm --> "+self.dqa_err_dtl_dict['dqa_flg_err'][:-1]+") "
                    if self.dqa_err_dtl_dict.get('dqa_entry_missing','')!='':
                        return_message_temp_dqa=return_message_temp_dqa+" ( DQA entry missing in DQA rule detail table, impacted col_refrn_nm --> "+self.dqa_err_dtl_dict['dqa_entry_missing'][:-1]+") "
                    if self.dqa_err_dtl_dict.get('dqa_ref_key_err','')!='':
                        return_message_temp_dqa=return_message_temp_dqa+" ( DQA rul table refer incorrect DQA rule reference key , impacted col_refrn_nm --> "+self.dqa_err_dtl_dict['dqa_ref_key_err'][:-1]+") "
                    if self.dqa_err_dtl_dict.get('dqa_col_err','')!='':
                        return_message_temp_dqa=return_message_temp_dqa+" (Column referenced in DQA rule table is not matching with actual table column , Impacted col_refrn_nm --> "+self.dqa_err_dtl_dict['dqa_col_err'][:-1]+")"
                    if return_message_temp_dqa!='':
                        return_message=return_message_temp_dqa
                else:
                    print('delete else loop')
                    i_dqa=0
                    j_dqa=len(self.ingstn_dict)
                    self.email_subject=" (SECUREMAIL)  "+self.grp_prcs_nm.upper()+" File Data Quality Failure (Ingestion) in "+self.env+" for Group process : "+self.grp_prcs_nm+" --> process : "+self.prcs_nm
                    if self.fdp_prcs_typ.lower()=='integration':
                        self.html_hdr_dict={1:'Sno',2:'Artifact Table Name',3:'Field',4:'Error Description'}
                    elif self.fdp_prcs_typ.lower()=='dqa':
                        self.html_hdr_dict={1:'Sno',2:'File Name',3:'File Path',4:'Field',5:'Error Description'}
                    table_html_temp=self.html_eml_hdr_prep(self.html_hdr_dict)
                    print(table_html_temp)
                    while i_dqa < j_dqa: 
                        for eml in self.ingstn_dict[i_dqa]['dqa_to_eml_id'].split(','):
                            if eml not in self.email_to_lst:
                                self.email_to_lst=self.email_to_lst+eml+","
                        print(self.ingstn_dict[i_dqa])
                        print('delete return')
                        print(return_message)
                        if return_message=='success':
                            return_message=self.dqa_query_prep_exec(self.ingstn_dict[i_dqa]['col_refrn_nm'],i_dqa)
                        else:
                            i_dqa=j_dqa
                        i_dqa=i_dqa+1
                    if self.table_html!='':
                        self.table_html=table_html_temp+self.table_html
                        #self.table_html+="<tr><td colspan='2' style='padding: 8px;'>Regards,</td></tr><tr><td colspan='2' style='padding: 8px;'>FDL Team</td></tr>"
                        self.table_html += "</table>"
                        eml_del_sql="delete from "+self.fdl_email_notify_temp_full_path+" where grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"'"
                        rs_eml_del_sql=clnt.query(eml_del_sql).result()
                        eml_insrt_sql="insert into "+self.fdl_email_notify_temp_full_path+" values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.email_to_lst+"','"+self.email_subject+"',\""+self.table_html+"\",'N')"
                        print(eml_insrt_sql)
                        rs_eml_insrt_sql=clnt.query(eml_insrt_sql).result()
                    return_message=iu.final_ingstn_job_status_update(self)
        else:
            return_message='either Ingestion Type nor Process Type was not setup properly in Master Metadata.'
        return return_message
    

    def getDataTypes(self,prjct_id,dtst_nm,table_nm,col_nm):
        """
    Retrieves the data type of a specified column in a BigQuery table.

    Args:
        prjct_id (str): The project ID.
        dtst_nm (str): The dataset name.
        table_nm (str): The table name.
        col_nm (str): The column name.

    Returns:
        str: The data type of the specified column.
        """
        from google.cloud import bigquery
        client=bigquery.Client()
        colDataTyp=''
        colNm=col_nm.upper()
        query = f"""
        select upper(column_name) as column_name ,upper(data_type) data_type from `{prjct_id}.{dtst_nm}.INFORMATION_SCHEMA.COLUMNS` where table_name='{table_nm}';
        """

        rslt=client.query(query).result()
        # print(rslt.total_rows)
        if rslt.total_rows > 0:
            for rs in rslt:
                # print(rs.column_name,rs.data_type)
                if rs.column_name ==colNm:
                    colDataTyp=rs.data_type
        return colDataTyp

    
    def ingestion_process(self):
        """
    Executes the ingestion process for data from various sources.

    This method handles different types of ingestion (File, JDBC, Delta, TPT) and performs necessary validations,
    data extraction, and loading operations.

    Returns:
        str: A message indicating the result of the ingestion process.
        """
        from io import BytesIO, StringIO
        import pandas as pd
        from pyspark.sql.functions import col, lit
        import json
        from datetime import datetime, tzinfo
        import string
        from datetime import date
        from google.cloud import storage
        import pysftp
        import os,glob
        import traceback
        import re
        import ingestionUtil as iu
        from tptProcess import tptIngestion
        from security import securityUtil
        securityUtil_instance = securityUtil
        storage_client1 = storage.Client()
        return_message='success'
        if self.fdp_ingstn_typ in ('File','file') and self.fdp_prcs_typ=='Ingestion':
            if (self.fdp_ingstn_lnd_gcs != '' or self.fdp_ingstn_lnd_gcs != None) and (self.fdp_ingstn_arch_gcs != '' or self.fdp_ingstn_arch_gcs != None):
                self.encrypt_func_dict= securityUtil.encrypt_func_prep(self.dgb_func_ref_tbl_full_path)
        
                commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
                commonUtil_class.clean_up_email_temp_tbl()
                if return_message == 'success':
                    return_message=commonUtil_class.ingestion_process_pre_err_msg(self.fdp_ingstn_jdbc_srvr_nm,self.fdp_ingstn_jdbc_usr_id,self.fdp_extrnl_srvr_typ,self.fdp_secret_id,self.fdp_secret_version,self.fdp_jdbc_driver)
                if return_message=='success':
                    print('inside ingestion second if')
#                     print(self.ingstn_dict)
                    i=0
                    j=len(self.ingstn_dict)
                    self.dgb_chld_tbl_lst=[]
                    self.dgb_mstr_tbl_lst=[]
                    while i < j:
                        #print(self.ingstn_dict[i].keys())
                        #print(self.ingstn_dict[i]['prjct_nm'])
                        #print(self.ingstn_dict[i]['dtst_nm'])
                        #print(self.ingstn_dict[i]['tbl_nm'])
                        #print(self.ingstn_dict[i]['file_pattrn'])
                        #print(self.ingstn_dict[i]['file_extn'])
                        #print(self.ingstn_dict[i]['sheet_name'])
                        #print(self.ingstn_dict[i]['num_of_columns'])
                        #print(self.ingstn_dict[i]['rows_to_skip'])
                        #print(self.ingstn_dict[i]['md5_col_exclusion'])
                        #print(self.ingstn_dict[i]['md5_col_inclusive'])
                        trgt_file_path=self.ingstn_dict[i]['prjct_nm']+'.'+self.ingstn_dict[i]['dtst_nm']+'.'+self.ingstn_dict[i]['tbl_nm']
                        #print(trgt_file_path)
                        if self.ingstn_dict[i]['file_extn'] in ('xlsm','xlsx','xlsb','csv','txt'):
                            #print('if inside xlsm')
                            self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.encrypt_col_dict,self.dgb_col_lvl_lst=commonUtil_class.dgb_mtdt_validation(trgt_file_path,self.ingstn_dict[i]['file_pattrn'],self.ingstn_dict[i]['sheet_name'],self.dgb_mstr_tbl_full_path,self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.dgb_chld_tbl_full_path,self.encrypt_col_dict,self.encrypt_func_dict,self.dgb_col_lvl_lst)                  
                        if len(self.dgb_chld_tbl_lst) == 0 and len(self.dgb_mstr_tbl_lst) == 0:
                            if self.ingstn_dict[i]['file_pattrn'] in self.file_process_dict and self.ingstn_dict[i]['file_extn'] in ('xlsm','xlsx','xlsb'):
                                self.file_process_dict[self.ingstn_dict[i]['file_pattrn']]=self.file_process_dict[self.ingstn_dict[i]['file_pattrn']]+';'+self.ingstn_dict[i]['sheet_name']
                            #else:
                            #    self.file_process_dict[self.ingstn_dict[i]['file_pattrn']]=self.ingstn_dict[i]['sheet_name']
                            if self.ingstn_dict[i]['file_pattrn'] not in self.file_num_of_col:
                                self.file_num_of_col[self.ingstn_dict[i]['file_pattrn']]=self.ingstn_dict[i]['num_of_columns']
                            if self.ingstn_dict[i]['file_pattrn'] not in self.file_skip_cnt:
                                self.file_skip_cnt[self.ingstn_dict[i]['file_pattrn']]=self.ingstn_dict[i]['rows_to_skip']
                        else:
                            if len(self.dgb_chld_tbl_lst) > 0:
                                return_message=str(self.dgb_chld_tbl_lst)+' --> Master and Child DGB tables are not in sync with DGB information for the table.  '
                            if len(self.dgb_mstr_tbl_lst) > 0:
                                return_message=return_message+str(self.dgb_mstr_tbl_lst)+' --> Master DGB table is not have entry for the table. '
                        i = i + 1
                    if len(self.dgb_chld_tbl_lst) > 0 and len(self.dgb_mstr_tbl_lst) > 0:
                        chld_str=''
                        mstr_str=''
                        col_str=''
                        for chld in [*set(self.dgb_chld_tbl_lst)]:
                            chld_str=chld+','+chld_str
                        chld_str=chld_str[:-1]
                        for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                            mstr_str=mstr+','+mstr_str
                        mstr_str=mstr_str[:-1]
                        return_message=chld_str+' --> Master and Child DGB tables are not in sync with DGB information for the table. '+mstr_str+ ' --> Master DGB table is not have entry for the table.'
                    elif len(self.dgb_chld_tbl_lst) > 0:
                        chld_str=''
                        for chld in [*set(self.dgb_chld_tbl_lst)]:
                            chld_str=chld+','+chld_str
                        chld_str=chld_str[:-1]
                        return_message=chld_str+' --> Master and Child DGB tables are not in sync with DGB information for the table.'
                    elif len(self.dgb_mstr_tbl_lst) > 0:
                        mstr_str=''
                        for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                            mstr_str=mstr+','+mstr_str
                        mstr_str=mstr_str[:-1]
                        return_message=mstr_str+ ' --> Master DGB table is not have entry for the table.'
                    elif len(self.dgb_col_lvl_lst) > 0:
                        col_str=''
                        for col_s in [*set(self.dgb_col_lvl_lst)]:
                            col_str=col_str+col_s
                        col_str=col_str[:-1]
                        return_message='List of Columns are not valid columns or func_ref_key is not valid --> '+col_str
                    if return_message=='success':
                        fdp_extrnl_srvr_typ=''
                        fdp_extrnl_srvr_typ=self.fdp_extrnl_srvr_typ.lower() if self.fdp_extrnl_srvr_typ is not None else None
                        fdp_file_mvmnt_typ=''
                        fdp_file_mvmnt_typ=self.fdp_file_mvmnt_typ.lower() if self.fdp_file_mvmnt_typ is not None else None
                        if self.fdp_extrnl_srvr_connct_flg in ('Y','y') and fdp_extrnl_srvr_typ not in ('http','azure','sharepoint'):
                            return_message, self.private_entry_key,self.non_private_entry_key= securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
                            if return_message=='success':
                                if self.non_private_entry_key=='' and self.private_entry_key!='':
                                    #gcs_key_path=self.fdp_temp_pub_key_path
                                    #client=storage.Client()
                                    #bucket_name,blob_name=gcs_key_path.replace('gs://','').split('/',1)
                                    #bucket=client.bucket(bucket_name)
                                    #blob=bucket.blob(blob_name)
                                    cnOpts = pysftp.CnOpts()
                                    cnOpts.hostkeys = None
                                    temp_file='/tmp/dfmkey_'+str(datetime.now()).split('.')[1]
                                    #print(temp_file)
                                    #blob.download_to_filename(temp_file)
                                    with open(temp_file,'w') as file_name:
                                        file_name.write(self.private_entry_key)
                                    with pysftp.Connection(host=self.fdp_ingstn_jdbc_srvr_nm,username=self.fdp_ingstn_jdbc_usr_id,private_key=temp_file,cnopts=cnOpts) as sftp1:
                                        try:
                                            i=0
                                            j=len(self.ingstn_dict)
                                            print('Files are loading from unix box!!')
                                            while i < j:
                                                if self.ingstn_dict[i].get('extrnl_srvr_file_path','')!='':
                                                    sftp1.chdir(self.ingstn_dict[i]['extrnl_srvr_file_path'])
                                                    for attr in sftp1.listdir_attr(self.ingstn_dict[i]['extrnl_srvr_file_path']):
                                                        name=attr.filename
                                                        if name.startswith(self.ingstn_dict[i]['file_pattrn']): #and name.endswith(self.ingstn_dict[i]['file_extn']):                                                            
                                                            create_dt=str(datetime.fromtimestamp(sftp1.stat(self.ingstn_dict[i]['extrnl_srvr_file_path']+attr.filename).st_mtime))
                                                            local_path='/tmp/'+self.ingstn_dict[i]['tbl_nm']+'/'+self.yarn_app_id+'/'
                                                            server_path=self.ingstn_dict[i]['extrnl_srvr_file_path']+name
                                                            self.create_local_path(local_path)                                                            
                                                            sftp1.get(server_path, local_path+name)
                                                            '''if self.ingstn_dict[i]['file_extn'] in ('xlsx','xlsm','xlsb'):
                                                                with sftp1.open(self.ingstn_dict[i]['extrnl_srvr_file_path']+"/"+name,'rb') as f:
                                                                    contents=f.read()
                                                                    
                                                            else:
                                                                with sftp1.open(self.ingstn_dict[i]['extrnl_srvr_file_path']+"/"+name,'r') as f:
                                                                    # try decoding via utf-8 by default, if there is a UnicodeDecodeError
                                                                    # read the file in binary mode instead without decoding
                                                                    try:
                                                                        contents=f.read().decode('utf-8')
                                                                    except UnicodeDecodeError as e:
                                                                        f.close()
                                                                        with sftp1.open(self.ingstn_dict[i]['extrnl_srvr_file_path']+"/"+name,'rb') as f1:
                                                                            contents=f1.read()'''
                                                        #print(contents)
                                                            client99=storage.Client()
                                                            bucket_name99,blob_name99=self.fdp_ingstn_lnd_gcs.replace('gs://','').split('/',1)
                                                            bucket99=client99.bucket(bucket_name99)
                                                            print(blob_name99+name+'_createdt_'+create_dt)
                                                            blob99=bucket99.blob(blob_name99+name+'_createdt_'+create_dt)
                                                            if self.fdp_ingstn_lnd_gcs[len(self.fdp_ingstn_lnd_gcs)-1] != '/':
                                                                self.fdp_ingstn_lnd_gcs=self.fdp_ingstn_lnd_gcs+'/'
                                                            gcs_path='/'.join(self.fdp_ingstn_lnd_gcs.split('/')[3:-1])+'/'
                                                            assert os.path.isdir(local_path)
                                                            for local_file in glob.glob(local_path + '/**'):
                                                                if not os.path.isfile(local_file):
                                                                    continue
                                                                remote_path = os.path.join(gcs_path, local_file[len(local_path) :])
                                                                blob_name99 = bucket99.blob(remote_path)
                                                                blob99.upload_from_filename(local_file)
                                                                os.remove(local_file)
                                                                print('local_file',local_file)
                                                                print('blob99',blob99)
                                                                print('name',name)
                                                                if blob99.exists():
                                                                    print('file successfully loaded')
                                                                    if self.ingstn_dict[i]['remote_srvr_file_mvmnt_flg'] in ('D','d'):
                                                                        if sftp1.exists(self.ingstn_dict[i]['extrnl_srvr_file_path']+name):
                                                                            sftp1.remove(self.ingstn_dict[i]['extrnl_srvr_file_path']+name)
                                                                            print('file successfully deleted from remote location!!')
                                                                    else:
                                                                        if sftp1.exists(self.ingstn_dict[i]['extrnl_srvr_file_path']+name):
                                                                            if sftp1.exists(self.ingstn_dict[i].get('extrnl_srvr_file_arch_path','')+name):
                                                                                sftp1.remove(self.ingstn_dict[i]['extrnl_srvr_file_arch_path']+name)
                                                                            sftp1.rename(self.ingstn_dict[i]['extrnl_srvr_file_path']+name,self.ingstn_dict[i]['extrnl_srvr_file_arch_path']+name)
                                                                    self.remote_file_dict[name] = True
                                                                else:
                                                                    print('file did not load')
                                            
                                                i=i+1
                                        except:
                                            print(traceback.format_exc())
                                            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                                    sftp1.close()
                                    os.remove(temp_file)
                                elif self.non_private_entry_key!='' and self.private_entry_key=='':
                                    cnOpts = pysftp.CnOpts()
                                    cnOpts.hostkeys = None
                                    with pysftp.Connection(host=self.fdp_ingstn_jdbc_srvr_nm,username=self.fdp_ingstn_jdbc_usr_id,password=self.non_private_entry_key,cnopts=cnOpts) as sftp1:
                                        try:
                                            i=0
                                            j=len(self.ingstn_dict)
                                            print('Files are loading from EDI path!!')
                                            while i < j:
                                                if self.ingstn_dict[i].get('extrnl_srvr_file_path','')!='':
                                                    #sftp1.chdir(self.ingstn_dict[i]['extrnl_srvr_file_path'])
                                                    for attr in sftp1.listdir_attr(self.ingstn_dict[i]['extrnl_srvr_file_path']):
                                                        name=attr.filename
                                                        if name.startswith(self.ingstn_dict[i]['file_pattrn']): #and name.endswith(self.ingstn_dict[i]['file_extn']):                                                            
                                                            create_dt=str(datetime.fromtimestamp(sftp1.stat(self.ingstn_dict[i]['extrnl_srvr_file_path']+attr.filename).st_mtime))
                                                            if self.ingstn_dict[i]['file_extn'] in ('xlsx','xlsm','xlsb'):
                                                                with sftp1.open(self.ingstn_dict[i]['extrnl_srvr_file_path']+"/"+name,'rb') as f:
                                                                    contents=f.read()
                                                            else:
                                                                with sftp1.open(self.ingstn_dict[i]['extrnl_srvr_file_path']+"/"+name,'r') as f:
                                                                    # try decoding via utf-8 by default, if there is a UnicodeDecodeError
                                                                    # read the file in binary mode instead without decoding
                                                                    try:
                                                                        contents=f.read().decode('utf-8')
                                                                    except UnicodeDecodeError as e:
                                                                        f.close()
                                                                        with sftp1.open(self.ingstn_dict[i]['extrnl_srvr_file_path']+"/"+name,'rb') as f1:
                                                                            contents=f1.read()
                                                        #print(contents)
                                                            client99=storage.Client()
                                                            bucket_name99,blob_name99=self.fdp_ingstn_lnd_gcs.replace('gs://','').split('/',1)
                                                            bucket99=client99.bucket(bucket_name99)
                                                            print(blob_name99+name+'_createdt_'+create_dt)
                                                            blob99=bucket99.blob(blob_name99+name+'_createdt_'+create_dt)
                                                    #upload_folder=self.fdp_ingstn_lnd_gcs.replace('gs://','')+name
                                                    #print(upload_folder)
                                                    #blob1=bucket.blob(upload_folder)
                                                    #print(blob1)
                                                            blob99.content_type='text/plain'
                                                            try:
                                                                blob99.upload_from_string(contents)
                                                            except Exception as e:
                                                                print(f" file load :{e}")
                                                                return_message='failed while loading the remote file into GCS bucket'
                                                            if blob99.exists():
                                                                print('file successfully loaded')
                                                                if self.ingstn_dict[i]['remote_srvr_file_mvmnt_flg'] in ('D','d'):
                                                                    if sftp1.exists(self.ingstn_dict[i]['extrnl_srvr_file_path']+name):
                                                                        sftp1.remove(self.ingstn_dict[i]['extrnl_srvr_file_path']+name)
                                                                        print('file successfully deleted from remote location!!')
                                                                else:
                                                                    if sftp1.exists(self.ingstn_dict[i]['extrnl_srvr_file_path']+name):
                                                                        if sftp1.exists(self.ingstn_dict[i]['extrnl_srvr_file_arch_path']+name):
                                                                            sftp1.remove(self.ingstn_dict[i]['extrnl_srvr_file_arch_path']+name)
                                                                    sftp1.rename(self.ingstn_dict[i]['extrnl_srvr_file_path']+name,self.ingstn_dict[i]['extrnl_srvr_file_arch_path']+name)
                                                                self.remote_file_dict[name] = True
                                                            else:
                                                                print('file did not load')
                                            
                                                i=i+1
                                        except:
                                            print(traceback.format_exc())
                                            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                                    sftp1.close()
                                else:
                                    return_message="None of the Secret Key found (either Private key nor Password)"
                        if self.fdp_extrnl_srvr_connct_flg in ('Y', 'y') and fdp_extrnl_srvr_typ =='sharepoint':
                            return_message,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
                            if return_message == 'success':
                                if self.private_entry_key != '':
                                    from office365.sharepoint.client_context import ClientContext
                                    from office365.sharepoint.files.move_operations import MoveOperations
                                    import json
                                    import tempfile
                                    import ast
                                    from google.cloud import storage
                                    secret_dict_data = ast.literal_eval(self.private_entry_key)
                                    temp_file = '/tmp/pkey_' + str(datetime.now()).split('.')[1]
                                    with open(temp_file, 'w') as file_name:
                                        file_name.write(secret_dict_data['cert_private_key'])
                                    json_obj = {
                                        "tenant": self.fdp_tenant_id,
                                        "client_id": self.fdp_ingstn_jdbc_usr_id,
                                        "thumbprint": secret_dict_data['cert_thumbprint'],
                                        "cert_path": temp_file
                                    }
                                    credentials = json.dumps(json_obj)
                                    site_url = self.fdp_ingstn_jdbc_srvr_nm
                                    try:
                                        i = 0
                                        j = len(self.ingstn_dict)
                                        while i < j:
                                            site_relative_url = self.ingstn_dict[i]['extrnl_srvr_file_path']
                                            ctx = ClientContext(site_url).with_client_certificate(**json_obj)
                                            library_root = ctx.web.get_folder_by_server_relative_url(site_relative_url)
                                            ctx.load(library_root)
                                            ctx.execute_query()
                                            files = library_root.files
                                            ctx.load(files)
                                            ctx.execute_query()
                                            local_tmp_path = tempfile.mkdtemp()

                                            client99 = storage.Client()
                                            bucket_name99, blob_name99 = self.fdp_ingstn_lnd_gcs.replace('gs://', '').split('/',1)
                                            bucket99 = client99.bucket(bucket_name99)
                                            for file in files:
                                                if self.ingstn_dict[i]['file_pattrn'] in file.properties["Name"] and (file.properties["Name"].endswith(self.ingstn_dict[i]['file_extn'])):
                                                    name = file.properties["Name"]
                                                    print(f"===>>File pattern: {self.ingstn_dict[i]['file_pattrn']} and extension: {self.ingstn_dict[i]['file_extn']} found {name}")
                                                    remote_server_relative_url = file.properties["ServerRelativeUrl"]
                                                    local_tmp_file_path = local_tmp_path+'/'+name
                                                    remote_file_path = site_relative_url + '/' + name
                                                    with open(local_tmp_file_path, "wb") as local_file:
                                                        file = (ctx.web.get_file_by_server_relative_path(remote_file_path).download(local_file).execute_query())
                                                    try:
                                                        blob99 = bucket99.blob(blob_name99 + name)
                                                        blob99.upload_from_filename(local_tmp_file_path)
                                                        print(f"==>> File {name} moved from sharepoint to GCS temp storage for processing: gs://{blob_name99}")
                                                    except Exception as e:
                                                        print(f" file load :{e}")
                                                        return_message = 'failed while loading the remote file into GCS bucket'

                                                    if blob99.exists():
                                                        file_from = ctx.web.get_file_by_server_relative_url(f"{site_relative_url}/{name}")
                                                        folder_to_url = self.ingstn_dict[i]['extrnl_srvr_file_arch_path']
                                                        file_to = file_from.move_to_using_path(folder_to_url,MoveOperations.overwrite).execute_query()
                                                        self.remote_file_dict[name] = True
                                            i = i + 1
                                    except:
                                        print(traceback.format_exc())
                                        return_message = re.sub('\n', ' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                                else:
                                    return_message="None of the Secret Key found (either Private key nor Password)"
                        if self.fdp_extrnl_srvr_connct_flg in ('Y','y') and fdp_extrnl_srvr_typ =='azure' and fdp_file_mvmnt_typ=='azcopy':
                            try:
                                i=0
                                j=len(self.ingstn_dict)
                                while i < j:
                                    azure_full_path=''
                                    azure_full_path=self.fdp_ingstn_jdbc_srvr_nm+'/'+self.ingstn_dict[i]['extrnl_srvr_file_path']
                                    return_message=iu.execute_azcopy(self,None,azure_full_path)
                                                                        
                                    i=i+1
                            except:
                                    print(traceback.format_exc())
                                    return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                        elif self.fdp_extrnl_srvr_connct_flg in ('Y','y') and fdp_extrnl_srvr_typ =='http':
                            gs_path=''
                            cmd=''
                            try:
                                i=0
                                j=len(self.ingstn_dict)
                                while i < j:
                                    gs_path=self.fdp_ingstn_lnd_gcs+self.ingstn_dict[i]['file_pattrn']+'.'+self.ingstn_dict[i]['file_extn']
                                    return_message=iu.execute_http(self,gs_path)
                                    
                                                                        
                                    i=i+1
                            except:
                                    print(traceback.format_exc())
                                    return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                    if return_message=='success':
                        print(self.file_process_dict)
                        print(self.file_num_of_col)
                        print(self.file_skip_cnt)
                        return_message=iu.get_file_from_gcs(self)
            else:
                return_message='File Based ingstion must have valid GCD BUCKET details in Metadata'
        elif self.fdp_ingstn_typ in ('jdbc','JDBC','Jdbc') and self.fdp_prcs_typ.lower()=='ingestion':
            try:
                commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
                if return_message=='success':
                    commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                    return_message  = commonUtil_class.ingestion_process_pre_err_msg(self.fdp_ingstn_jdbc_srvr_nm,self.fdp_ingstn_jdbc_usr_id,self.fdp_extrnl_srvr_typ,self.fdp_secret_id,self.fdp_secret_version,self.fdp_jdbc_driver)
                    commonUtil_class.clean_up_email_temp_tbl()
                    if return_message=='success':
                        print('inside ingestion second if')
#                 print(self.ingstn_dict)       
                        i=0
                        j=len(self.ingstn_dict)
                        self.dgb_chld_tbl_lst=[]
                        self.dgb_mstr_tbl_lst=[]
                        while i < j:

                            trgt_file_path=self.ingstn_dict[i]['prjct_nm']+'.'+self.ingstn_dict[i]['dtst_nm']+'.'+self.ingstn_dict[i]['tbl_nm']
                            print(trgt_file_path)
                            self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.encrypt_col_dict,self.dgb_col_lvl_lst=commonUtil_class.dgb_mtdt_validation(trgt_file_path,self.ingstn_dict[i]['src_tbl_full_path'],self.ingstn_dict[i]['sheet_name'],self.dgb_mstr_tbl_full_path,self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.dgb_chld_tbl_full_path,self.encrypt_col_dict,self.encrypt_func_dict,self.dgb_col_lvl_lst)
                            i = i + 1
                        if len(self.dgb_chld_tbl_lst) > 0 and len(self.dgb_mstr_tbl_lst) > 0:
                            chld_str=''
                            mstr_str=''
                            for chld in [*set(self.dgb_chld_tbl_lst)]:
                                chld_str=chld+','+chld_str
                            chld_str=chld_str[:-1]
                            for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                                mstr_str=mstr+','+mstr_str
                            mstr_str=mstr_str[:-1]
                            return_message=chld_str+' --> Master and Child DGB tables are not in sync with DGB information for the table. '+mstr_str+ ' --> Master DGB table is not have entry for the table.'
                        elif len(self.dgb_chld_tbl_lst) > 0:
                            chld_str=''
                            for chld in [*set(self.dgb_chld_tbl_lst)]:
                                chld_str=chld+','+chld_str
                            chld_str=chld_str[:-1]
                            return_message=chld_str+' --> Master and Child DGB tables are not in sync with DGB information for the table.'
                        elif len(self.dgb_mstr_tbl_lst) > 0:
                            mstr_str=''
                            for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                                mstr_str=mstr+','+mstr_str
                            mstr_str=mstr_str[:-1]
                            return_message=mstr_str+ ' --> Master DGB table is not have entry for the table.'
                        elif len(self.dgb_col_lvl_lst) > 0:
                            col_str=''
                            for col_s in [*set(self.dgb_col_lvl_lst)]:
                                col_str=col_str+col_s
                            col_str=col_str[:-1]
                            return_message='List of Columns are not valid columns or func_ref_key is not valid --> '+col_str
                        if return_message=='success':
                            #print("hello")
                            #print(self.file_process_dict)
                            #print(self.file_num_of_col)
                            #print(self.file_skip_cnt)
                            return_message=iu.jdbc_tbl_ingestion_process(self)                    
            except:
                print(traceback.format_exc())
                return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        elif self.fdp_ingstn_typ in ('Table','table') and self.fdp_prcs_typ=='Ingestion':
            invalid_entry_data=None
            src_tbl_validation=None
            #self.encrypt_func_prep()
            self.encrypt_func_dict = securityUtil.encrypt_func_prep(self.dgb_func_ref_tbl_full_path)
            commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
            return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
            #return_message=self.prepare_dtl_mtdt_in_dict(self.grp_prcs_nm,self.prcs_nm)
            print(' i am inside table ingestion process')
            print(return_message)
            if return_message=='success':
                print('inside ingestion second if')
#                 print(self.ingstn_dict)       
                i=0
                j=len(self.ingstn_dict)
                self.dgb_chld_tbl_lst=[]
                self.dgb_mstr_tbl_lst=[]
                while i < j:
                    trgt_file_path=self.ingstn_dict[i]['prjct_nm']+'.'+self.ingstn_dict[i]['dtst_nm']+'.'+self.ingstn_dict[i]['tbl_nm']
                    print(trgt_file_path)
                    if self.ingstn_dict[i]['src_tbl_full_path'] != None and self.ingstn_dict[i]['src_tbl_full_path'] != '':
                        num_of_src_cols=0
                        num_of_src_cols=commonUtil_class.tbl_vldatn_in_sys_tbl(self.ingstn_dict[i]['src_tbl_full_path'])
                        if num_of_src_cols == 0 or num_of_src_cols != self.ingstn_dict[i]['num_of_columns']:
                            if src_tbl_validation == None:
                                src_tbl_validation=self.ingstn_dict[i]['src_tbl_full_path']+","
                            else:
                                if self.ingstn_dict[i]['src_tbl_full_path'] not in src_tbl_validation:
                                    src_tbl_validation=src_tbl_validation+self.ingstn_dict[i]['src_tbl_full_path']+","
                    if self.ingstn_dict[i]['num_of_columns'] == 0 or self.ingstn_dict[i]['num_of_columns'] == None or                        self.ingstn_dict[i]['src_lnd_col_sel_cd'] not in ('C','c','P','p') or                         self.ingstn_dict[i]['src_tbl_full_path'] ==None or self.ingstn_dict[i]['src_tbl_full_path'] == '':
                        if invalid_entry_data == None:
                            invalid_entry_data="("+self.ingstn_dict[i]['grp_prcs_nm']+","+self.ingstn_dict[i]['prcs_nm']+","+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+")"
                        else:
                            invalid_entry_data=invalid_entry_data+" ("+self.ingstn_dict[i]['grp_prcs_nm']+","+self.ingstn_dict[i]['prcs_nm']+","+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+")"
                    self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.encrypt_col_dict,self.dgb_col_lvl_lst=commonUtil_class.dgb_mtdt_validation(trgt_file_path,self.ingstn_dict[i]['src_tbl_full_path'],self.ingstn_dict[i]['sheet_name'],self.dgb_mstr_tbl_full_path,self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.dgb_chld_tbl_full_path,self.encrypt_col_dict,self.encrypt_func_dict,self.dgb_col_lvl_lst)
                    i = i + 1
                if len(self.dgb_chld_tbl_lst) > 0 and len(self.dgb_mstr_tbl_lst) > 0:
                    chld_str=''
                    mstr_str=''
                    for chld in [*set(self.dgb_chld_tbl_lst)]:
                        chld_str=chld+','+chld_str
                    chld_str=chld_str[:-1]
                    for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                        mstr_str=mstr+','+mstr_str
                    mstr_str=mstr_str[:-1]
                    return_message=chld_str+' --> Master and Child DGB tables are not in sync with DGB information for the table. '+mstr_str+ ' --> Master DGB table is not have entry for the table.'
                elif len(self.dgb_chld_tbl_lst) > 0:
                    chld_str=''
                    for chld in [*set(self.dgb_chld_tbl_lst)]:
                        chld_str=chld+','+chld_str
                    chld_str=chld_str[:-1]
                    return_message=chld_str+' --> Master and Child DGB tables are not in sync with DGB information for the table.'
                elif len(self.dgb_mstr_tbl_lst) > 0:
                    mstr_str=''
                    for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                        mstr_str=mstr+','+mstr_str
                    mstr_str=mstr_str[:-1]
                    return_message=mstr_str+ ' --> Master DGB table is not have entry for the table.'
                elif len(self.dgb_col_lvl_lst) > 0:
                        col_str=''
                        for col_s in [*set(self.dgb_col_lvl_lst)]:
                            col_str=col_str+col_s
                        col_str=col_str[:-1]
                        return_message='List of Columns are not valid columns or func_ref_key is not valid --> '+col_str
                if invalid_entry_data != None:
                    if return_message != 'success':
                        return_message=return_message+" "+invalid_entry_data+" check the num_of_column,src_lnd_col_sel_cd and src_tbl_full_path value in metadata"
                    else:
                        return_message=invalid_entry_data+" check the num_of_column,src_lnd_col_sel_cd and src_tbl_full_path value in metadata"
                if src_tbl_validation != None:
                    if return_message != 'success':
                        return_message=return_message+" ("+src_tbl_validation[:-1]+") --> either Source table does not exist or source table columns and num of columns in Child Metadata entry is not matching"
                    else:
                        return_message="("+src_tbl_validation[:-1]+") --> either Source table does not exist or source table columns and num of columns in Child Metadata entry is not matching"
                if return_message=='success':
                    #print("hello")
                    #print(self.file_process_dict)
                    #print(self.file_num_of_col)
                    #print(self.file_skip_cnt)
                    return_message=iu.tbl_to_tbl_ingstn_process(self)
        elif self.fdp_ingstn_typ in ('Api','api') and self.fdp_prcs_typ=='Ingestion':
            invalid_entry_data=None
            src_tbl_validation=None
            self.encrypt_func_dict = securityUtil.encrypt_func_prep(self.dgb_func_ref_tbl_full_path)
            #return_message=self.prepare_dtl_mtdt_in_dict(self.grp_prcs_nm,self.prcs_nm)
            commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
            return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
            print(' i am inside table ingestion process')
            print(return_message)
            if return_message=='success':
                print('inside ingestion second if')
#                 print(self.ingstn_dict)       
                i=0
                j=len(self.ingstn_dict)
                self.dgb_chld_tbl_lst=[]
                self.dgb_mstr_tbl_lst=[]
                while i < j:
                    trgt_file_path=self.ingstn_dict[i]['prjct_nm']+'.'+self.ingstn_dict[i]['dtst_nm']+'.'+self.ingstn_dict[i]['tbl_nm']
                    print(trgt_file_path)
                    self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.encrypt_col_dict,self.dgb_col_lvl_lst=commonUtil_class.dgb_mtdt_validation(trgt_file_path,self.ingstn_dict[i]['file_pattrn'],self.ingstn_dict[i]['sheet_name'],self.dgb_mstr_tbl_full_path,self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.dgb_chld_tbl_full_path,self.encrypt_col_dict,self.encrypt_func_dict,self.dgb_col_lvl_lst)
                    i = i + 1
                if len(self.dgb_chld_tbl_lst) > 0 and len(self.dgb_mstr_tbl_lst) > 0:
                    chld_str=''
                    mstr_str=''
                    for chld in [*set(self.dgb_chld_tbl_lst)]:
                        chld_str=chld+','+chld_str
                    chld_str=chld_str[:-1]
                    for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                        mstr_str=mstr+','+mstr_str
                    mstr_str=mstr_str[:-1]
                    return_message=chld_str+' --> Master and Child DGB tables are not in sync with DGB information for the table. '+mstr_str+ ' --> Master DGB table is not have entry for the table.'
                elif len(self.dgb_chld_tbl_lst) > 0:
                    chld_str=''
                    for chld in [*set(self.dgb_chld_tbl_lst)]:
                        chld_str=chld+','+chld_str
                    chld_str=chld_str[:-1]
                    return_message=chld_str+' --> Master and Child DGB tables are not in sync with DGB information for the table.'
                elif len(self.dgb_mstr_tbl_lst) > 0:
                    mstr_str=''
                    for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                        mstr_str=mstr+','+mstr_str
                    mstr_str=mstr_str[:-1]
                    return_message=mstr_str+ ' --> Master DGB table is not have entry for the table.'
                elif len(self.dgb_col_lvl_lst) > 0:
                        col_str=''
                        for col_s in [*set(self.dgb_col_lvl_lst)]:
                            col_str=col_str+col_s
                        col_str=col_str[:-1]
                        return_message='List of Columns are not valid columns or func_ref_key is not valid --> '+col_str
                if invalid_entry_data != None:
                    if return_message != 'success':
                        return_message=return_message+" "+invalid_entry_data+" check the num_of_column,src_lnd_col_sel_cd and src_tbl_full_path value in metadata"
                    else:
                        return_message=invalid_entry_data+" check the num_of_column,src_lnd_col_sel_cd and src_tbl_full_path value in metadata"
                if src_tbl_validation != None:
                    if return_message != 'success':
                        return_message=return_message+" ("+src_tbl_validation[:-1]+") --> either Source table does not exist or source table columns and num of columns in Child Metadata entry is not matching"
                    else:
                        return_message="("+src_tbl_validation[:-1]+") --> either Source table does not exist or source table columns and num of columns in Child Metadata entry is not matching"
                if return_message=='success':
                    #print("hello")
                    #print(self.file_process_dict)
                    #print(self.file_num_of_col)
                    #print(self.file_skip_cnt)
                    return_message=iu.api_ingestion(self)
        elif self.fdp_ingstn_typ in ('tpt','TPT','Tpt') and self.fdp_prcs_typ.lower() == 'ingestion':
            try:
                #return_message=self.prepare_dtl_mtdt_in_dict(self.grp_prcs_nm,self.prcs_nm)
                commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
                if return_message == 'success':
                    self.encrypt_func_dict = securityUtil.encrypt_func_prep(self.dgb_func_ref_tbl_full_path)
#                     return_message = self.ingestion_process_pre_err_msg()
                    commonUtil_class.clean_up_email_temp_tbl()
                    if return_message == 'success':
                        print('inside ingestion second if')
                        #                 print(self.ingstn_dict)       
                        i = 0
                        j = len(self.ingstn_dict)
                        self.dgb_chld_tbl_lst = []
                        self.dgb_mstr_tbl_lst = []
                        while i < j:
                            #                     print(self.ingstn_dict[i].keys())
                            #                     print(self.ingstn_dict[i]['prjct_nm'])
                            #                     print(self.ingstn_dict[i]['dtst_nm'])
                            #                     print(self.ingstn_dict[i]['tbl_nm'])
                            #                     print(self.ingstn_dict[i]['file_pattrn'])
                            #                     print(self.ingstn_dict[i]['file_extn'])
                            #                     print(self.ingstn_dict[i]['sheet_name'])
                            #                     print(self.ingstn_dict[i]['num_of_columns'])
                            #                     print(self.ingstn_dict[i]['rows_to_skip'])
                            #                     print(self.ingstn_dict[i]['md5_col_exclusion'])
                            #                     print(self.ingstn_dict[i]['md5_col_inclusive'])
                            trgt_file_path = self.ingstn_dict[i]['prjct_nm'] + '.' + self.ingstn_dict[i][
                                'dtst_nm'] + '.' + self.ingstn_dict[i]['tbl_nm']
                            print(trgt_file_path)
                            self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.encrypt_col_dict,self.dgb_col_lvl_lst=commonUtil_class.dgb_mtdt_validation(trgt_file_path, self.ingstn_dict[i]['src_tbl_full_path'],
                                                     self.ingstn_dict[i]['sheet_name'],self.dgb_mstr_tbl_full_path,self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.dgb_chld_tbl_full_path,self.encrypt_col_dict,self.encrypt_func_dict,self.dgb_col_lvl_lst)
                            # if  len(self.dgb_chld_tbl_lst) == 0 and len(self.dgb_mstr_tbl_lst) == 0:
                            #    if self.ingstn_dict[i]['file_pattrn'] in self.file_process_dict:
                            #        self.file_process_dict[self.ingstn_dict[i]['file_pattrn']]=self.file_process_dict[self.ingstn_dict[i]['file_pattrn']]+';'+self.ingstn_dict[i]['sheet_name']
                            #    else:
                            #        self.file_process_dict[self.ingstn_dict[i]['file_pattrn']]=self.ingstn_dict[i]['sheet_name']
                            #    if self.ingstn_dict[i]['file_pattrn'] not in self.file_num_of_col:
                            #        self.file_num_of_col[self.ingstn_dict[i]['file_pattrn']]=self.ingstn_dict[i]['num_of_columns']
                            #    if self.ingstn_dict[i]['file_pattrn'] not in self.file_skip_cnt:
                            #        self.file_skip_cnt[self.ingstn_dict[i]['file_pattrn']]=self.ingstn_dict[i]['rows_to_skip']
                            # else:
                            #    if len(self.dgb_chld_tbl_lst) > 0:
                            #        return_message=str(self.dgb_chld_tbl_lst)+' --> Master and Child DGB tables are not in sync with DGB information for the table.  '
                            #    if len(self.dgb_mstr_tbl_lst) > 0:
                            #        return_message=return_message+str(self.dgb_mstr_tbl_lst)+' --> Master DGB table is not have entry for the table. '
                            
                            if len(self.dgb_chld_tbl_lst) > 0 and len(self.dgb_mstr_tbl_lst) > 0:
                                chld_str = ''
                                mstr_str = ''
                                for chld in [*set(self.dgb_chld_tbl_lst)]:
                                    chld_str = chld + ',' + chld_str
                                chld_str = chld_str[:-1]
                                for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                                    mstr_str = mstr + ',' + mstr_str
                                mstr_str = mstr_str[:-1]
                                return_message = chld_str + ' --> Master and Child DGB tables are not in sync with DGB information for the table. ' + mstr_str + ' --> Master DGB table is not have entry for the table.'
                            elif len(self.dgb_chld_tbl_lst) > 0:
                                chld_str = ''
                                for chld in [*set(self.dgb_chld_tbl_lst)]:
                                    chld_str = chld + ',' + chld_str
                                chld_str = chld_str[:-1]
                                return_message = chld_str + ' --> Master and Child DGB tables are not in sync with DGB information for the table.'
                            elif len(self.dgb_mstr_tbl_lst) > 0:
                                mstr_str = ''
                                for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                                    mstr_str = mstr + ',' + mstr_str
                                mstr_str = mstr_str[:-1]
                                return_message = mstr_str + ' --> Master DGB table is not have entry for the table.'
                            elif len(self.dgb_col_lvl_lst) > 0:
                                col_str = ''
                                for col_s in [*set(self.dgb_col_lvl_lst)]:
                                    col_str = col_str + col_s
                                col_str = col_str[:-1]
                                return_message = 'List of Columns are not valid columns or func_ref_key is not valid --> ' + col_str
                            if return_message == 'success':
                                tptProcess= tptIngestion(self, **self.ingstn_dict[i])
                                return_message = tptProcess.tpt_ingestion_process()
                            i = i + 1
                        
            except:
                return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))


        elif self.fdp_ingstn_typ in ('Delta', 'delta') and self.fdp_prcs_typ == 'Ingestion':
            invalid_entry_data = None
            src_tbl_validation = None
            self.encrypt_func_dict = securityUtil.encrypt_func_prep(self.dgb_func_ref_tbl_full_path)
            #return_message = self.prepare_dtl_mtdt_in_dict(self.grp_prcs_nm, self.prcs_nm)
            commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
            return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
            print('===>>Inside DELTA table ingestion process')
            print(return_message)
            if return_message == 'success':
                print('===>>Metadata Dictionary preparation success')
                i = 0
                j = len(self.ingstn_dict)
                self.dgb_chld_tbl_lst = []
                self.dgb_mstr_tbl_lst = []
                while i < j:
                    print(f"===>>Start dgb_mtdt_validation and target/src table validations")
                    trgt_file_path = self.ingstn_dict[i]['prjct_nm'] + '.' + self.ingstn_dict[i]['dtst_nm'] + '.' + self.ingstn_dict[i]['tbl_nm']
                    print(f"===>>Target table to load to: {trgt_file_path}")

                    if self.ingstn_dict[i]['src_tbl_full_path'] != None and self.ingstn_dict[i]['src_tbl_full_path'] != '':
                        num_of_src_cols = 0
                        num_of_src_cols = self.ingstn_dict[i]['num_of_columns']
                        if num_of_src_cols == 0 or num_of_src_cols != self.ingstn_dict[i]['num_of_columns']:
                            if src_tbl_validation == None:
                                src_tbl_validation = self.ingstn_dict[i]['src_tbl_full_path'] + ","
                            else:
                                if self.ingstn_dict[i]['src_tbl_full_path'] not in src_tbl_validation:
                                    src_tbl_validation = src_tbl_validation + self.ingstn_dict[i][
                                        'src_tbl_full_path'] + ","
                    if self.ingstn_dict[i]['num_of_columns'] == 0 or self.ingstn_dict[i]['num_of_columns'] == None or self.ingstn_dict[i]['src_lnd_col_sel_cd'] not in ('C', 'c', 'P', 'p') or self.ingstn_dict[i]['src_tbl_full_path'] == None or self.ingstn_dict[i][
                        'src_tbl_full_path'] == '':
                        if invalid_entry_data == None:
                            invalid_entry_data = "(" + self.ingstn_dict[i]['grp_prcs_nm'] + "," + self.ingstn_dict[i][
                                'prcs_nm'] + "," + self.my_dict[self.ingstn_dict[i]['col_refrn_nm']] + ")"
                        else:
                            invalid_entry_data = invalid_entry_data + " (" + self.ingstn_dict[i]['grp_prcs_nm'] + "," +                                                  self.ingstn_dict[i]['prcs_nm'] + "," + self.my_dict[
                                                     self.ingstn_dict[i]['col_refrn_nm']] + ")"

                    self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.encrypt_col_dict,self.dgb_col_lvl_lst=commonUtil_class.dgb_mtdt_validation(trgt_file_path, self.ingstn_dict[i]['src_tbl_full_path'],
                                             self.ingstn_dict[i]['sheet_name'],self.dgb_mstr_tbl_full_path,self.dgb_chld_tbl_lst,self.dgb_mstr_tbl_lst,self.dgb_chld_tbl_full_path,self.encrypt_col_dict,self.encrypt_func_dict,self.dgb_col_lvl_lst)

                    i = i + 1
                if len(self.dgb_chld_tbl_lst) > 0 and len(self.dgb_mstr_tbl_lst) > 0:
                    chld_str = ''
                    mstr_str = ''
                    for chld in [*set(self.dgb_chld_tbl_lst)]:
                        chld_str = chld + ',' + chld_str
                    chld_str = chld_str[:-1]
                    for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                        mstr_str = mstr + ',' + mstr_str
                    mstr_str = mstr_str[:-1]
                    return_message = chld_str + ' --> Master and Child DGB tables are not in sync with DGB information for the table. ' + mstr_str + ' --> Master DGB table is not have entry for the table.'
                elif len(self.dgb_chld_tbl_lst) > 0:
                    chld_str = ''
                    for chld in [*set(self.dgb_chld_tbl_lst)]:
                        chld_str = chld + ',' + chld_str
                    chld_str = chld_str[:-1]
                    return_message = chld_str + ' --> Master and Child DGB tables are not in sync with DGB information for the table.'
                elif len(self.dgb_mstr_tbl_lst) > 0:
                    mstr_str = ''
                    for mstr in [*set(self.dgb_mstr_tbl_lst)]:
                        mstr_str = mstr + ',' + mstr_str
                    mstr_str = mstr_str[:-1]
                    return_message = mstr_str + ' --> Master DGB table is not have entry for the table.'
                elif len(self.dgb_col_lvl_lst) > 0:
                    col_str = ''
                    for col_s in [*set(self.dgb_col_lvl_lst)]:
                        col_str = col_str + col_s
                    col_str = col_str[:-1]
                    return_message = 'List of Columns are not valid columns or func_ref_key is not valid --> ' + col_str
                if invalid_entry_data != None:
                    if return_message != 'success':
                        return_message = return_message + " " + invalid_entry_data + " check the num_of_column,src_lnd_col_sel_cd and src_tbl_full_path value in metadata"
                    else:
                        return_message = invalid_entry_data + " check the num_of_column,src_lnd_col_sel_cd and src_tbl_full_path value in metadata"
                if src_tbl_validation != None:
                    if return_message != 'success':
                        return_message = return_message + " (" + src_tbl_validation[:-1] + ") --> either Source table does not exist or source table columns and num of columns in Child Metadata entry is not matching"
                    else:
                        return_message = "(" + src_tbl_validation[:-1] + ") --> either Source table does not exist or source table columns and num of columns in Child Metadata entry is not matching"
                if return_message == 'success':
                    return_message = iu.delta_to_bigquery_ingstn_process(self)
        else:
            return_message='either Ingestion Type nor Process Type was not setup properly in Master Metadata.'
        return return_message
    
    
    def dedup_process_btwn_src_cnf(self):
        """
    Executes the deduplication process between source and target tables.

    This method checks for the existence of source tables, validates column counts,
    and performs deduplication based on specified criteria.

    Returns:
        str: A message indicating the result of the deduplication process.
        """
        from google.cloud import bigquery
        import traceback
        import re
        import os
        import DedupUtil as du
        from datetime import datetime
        client=bigquery.Client()
        try:
            if self.fdp_prcs_typ.lower()=='dedup':
                src_trgt_col_cnt_err=''
                src_tbl_existence_chk_err=''
                src_trgt_obj_err=''
                return_msg_src_tbl_existence_chk_err=''
                return_msg_src_trgt_obj_err=''
                #return_message=cu.prepare_dtl_mtdt_in_dict(self,self.grp_prcs_nm,self.prcs_nm)
                commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                return_message=commonUtil_class.prepare_dtl_mtdt_in_dict()
                if return_message=='success':
#                     print(self.ingstn_dict)
                    i=0
                    j=len(self.ingstn_dict)
                    while i < j:
                        token_id=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
                        rec_insrt_ts=datetime.now()
                        src_col_cnt=0
                        trgt_col_cnt=0
                        return_msg_src_tbl_existence_chk_err=self.tbl_existence_chk(self.ingstn_dict[i]['src_tbl_full_path'])
                        src_col_cnt=commonUtil_class.tbl_vldatn_in_sys_tbl(self.ingstn_dict[i]['src_tbl_full_path'])
                        trgt_col_cnt=commonUtil_class.tbl_vldatn_in_sys_tbl(self.my_dict[self.ingstn_dict[i]['col_refrn_nm']])
                        return_msg_src_trgt_obj_err=du.dedup_tbl_comparison_chk(self,self.ingstn_dict[i]['src_tbl_full_path'],self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],src_col_cnt)
                        if return_msg_src_tbl_existence_chk_err!='success' or (src_col_cnt+1)!=trgt_col_cnt or return_msg_src_trgt_obj_err!='success':
                            if return_msg_src_tbl_existence_chk_err!='success':
                                src_tbl_existence_chk_err=src_tbl_existence_chk_err+self.ingstn_dict[i]['col_refrn_nm']+","
                            if (src_col_cnt+1)!=trgt_col_cnt:
                                src_trgt_col_cnt_err=src_trgt_col_cnt_err+self.ingstn_dict[i]['col_refrn_nm']+","
                            if return_msg_src_trgt_obj_err!='success':
                                src_trgt_obj_err=src_trgt_obj_err+self.ingstn_dict[i]['col_refrn_nm']+","
                        else:
                            lnd_min_rec_ts=''
                            lnd_max_rec_ts=''
                            lnd_tot_rec_cnt=0
                            trgt_tot_rec_cnt=0
                            job_strt_ts=rec_insrt_ts
#                             print(self.ingstn_dict[i]['prjct_nm'])
#                             print(self.ingstn_dict[i]['dtst_nm'])
#                             print(self.ingstn_dict[i]['tbl_nm'])
#                             print(self.ingstn_dict[i]['src_tbl_full_path'])
                            sql_src_tbl_max_ts="select distinct src_tbl_max_rec_ts from "+self.ingst_abc_tbl_full_path+"                             where ingst_strt_ts in (select max(ingst_strt_ts) recent_job from "+self.ingst_abc_tbl_full_path+" where                             grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"' and trgt_lnd_tbl='"+                            self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"' and src_tbl_max_rec_ts is not null) and grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"'"
                            sql_rslt_1=client.query(sql_src_tbl_max_ts).result()
                            if sql_rslt_1.total_rows == 0:
                                src_tbl_max_ts='2000-01-01T01:01:01.000001'
                            elif sql_rslt_1.total_rows == 1:
                                for rs_exrct in sql_rslt_1:
                                    src_tbl_max_ts=rs_exrct.src_tbl_max_rec_ts
                            src_tbl_ext_sql="select lnd_min_rec_ts,lnd_max_rec_ts,lnd_tot_rec_cnt from (select min(cast(lnd_rec_insrt_ts as timestamp)) lnd_min_rec_ts,                             max(cast(lnd_rec_insrt_ts as timestamp)) lnd_max_rec_ts,                             count(*) lnd_tot_rec_cnt from "+self.ingstn_dict[i]['src_tbl_full_path']+" where cast(lnd_REC_INSRT_TS as timestamp) > cast('"                             +str(src_tbl_max_ts)+"' as timestamp)) a where lnd_min_rec_ts is not null and lnd_max_rec_ts is not null"
#                             print(src_tbl_ext_sql)
                            src_tbl_ext_rslt=client.query(src_tbl_ext_sql).result()
                            print(src_tbl_ext_rslt.total_rows)
                            if src_tbl_ext_rslt.total_rows > 0:
                                for rs in src_tbl_ext_rslt:
                                    #print(rs.lnd_min_rec_ts)
                                    lnd_min_rec_ts=str(rs.lnd_min_rec_ts)[0:26]
                                    #print(rs.lnd_max_rec_ts)
                                    lnd_max_rec_ts=str(rs.lnd_max_rec_ts)[0:26]
                                    #print(rs.lnd_tot_rec_cnt)
                                    lnd_tot_rec_cnt=rs.lnd_tot_rec_cnt
                                sql_formation_sql="select a.column_name as src_col,b.column_name as cnf_col,a.data_type as src_data_type,                                b.data_type as cnf_data_type from "+self.ingstn_dict[i]['src_tbl_full_path'].split('.')[0]+"."                                +self.ingstn_dict[i]['src_tbl_full_path'].split('.')[1]+".INFORMATION_SCHEMA.COLUMNS a inner join "                                +self.ingstn_dict[i]['prjct_nm']+"."+self.ingstn_dict[i]['dtst_nm']+".INFORMATION_SCHEMA.COLUMNS b                                 on a.column_name=b.column_name and a.table_name=b.table_name where a.table_name='"                                +self.ingstn_dict[i]['src_tbl_full_path'].split(".")[2]+"' and b.table_name='"                                +self.ingstn_dict[i]['tbl_nm']+"'"
#                                 print(sql_formation_sql)
                                rs_1000=client.query(sql_formation_sql).result()
                                value_sql=''
                                select_sql=''
                                for rs_1 in rs_1000:
                                    if rs_1.src_col.lower() != 'connct_key':
                                        value_sql=value_sql+rs_1.cnf_col+','
                                        if rs_1.src_data_type==rs_1.cnf_data_type:
                                            select_sql=select_sql+"a."+rs_1.src_col+','
                                        else:
                                            select_sql=select_sql+"cast(a."+rs_1.src_col+" as "+rs_1.cnf_data_type+") as "+rs_1.src_col+","
                                self_dedup_temp_table=self.ingstn_dict[i]['src_tbl_full_path']+"_"+self.yarn_app_id+"_dedup"
                                # self_dedup_sql="create or replace table "+self_dedup_temp_table+" options(labels=[('owner','fdl_batch_cvshealth')]) as (select * from "+self.ingstn_dict[i]['src_tbl_full_path']+" where cast(lnd_REC_INSRT_TS as timestamp) >= cast('"+str(lnd_min_rec_ts)+"' as timestamp) and cast(lnd_REC_INSRT_TS as timestamp) <= cast('"+str(lnd_max_rec_ts)+"' as timestamp) qualify row_number() over(partition by md5_val order by cast(lnd_rec_insrt_ts as timestamp) desc) = 1)"
                                rows_to_skip = self.ingstn_dict[i]['rows_to_skip']
                                if rows_to_skip == 1:
                                    print("Skip deduplication based on row_number")
                                    self_dedup_sql =  f"""
                                                        CREATE OR REPLACE TABLE {self_dedup_temp_table} 
                                                        OPTIONS(labels=[('owner','fdl_batch_cvshealth')]) AS 
                                                        SELECT * 
                                                        FROM {self.ingstn_dict[i]['src_tbl_full_path']} 
                                                        WHERE CAST(lnd_REC_INSRT_TS AS TIMESTAMP) >= CAST('{lnd_min_rec_ts}' AS TIMESTAMP) 
                                                        AND CAST(lnd_REC_INSRT_TS AS TIMESTAMP) <= CAST('{lnd_max_rec_ts}' AS TIMESTAMP)
                                                    """
                                else:
                                    print("dedup_sql")
                                    self_dedup_sql="create or replace table "+self_dedup_temp_table+" options(labels=[('owner','fdl_batch_cvshealth')]) as (select * from "+self.ingstn_dict[i]['src_tbl_full_path']+" where cast(lnd_REC_INSRT_TS as timestamp) >= cast('"+str(lnd_min_rec_ts)+"' as timestamp) and cast(lnd_REC_INSRT_TS as timestamp) <= cast('"+str(lnd_max_rec_ts)+"' as timestamp) qualify row_number() over(partition by md5_val order by cast(lnd_rec_insrt_ts as timestamp) desc) = 1)"
                                rs_self_dedup_sql=client.query(self_dedup_sql).result()
                                dedup_temp_final=self.ingstn_dict[i]['src_tbl_full_path']+"_"+self.yarn_app_id+"_final"
                                trgt_insrt_cnt_sql="create or replace table "+dedup_temp_final+" options(labels=[('owner','fdl_batch_cvshealth')]) as (select "+select_sql+"'"+token_id+"' as connct_key,cast('"+str(rec_insrt_ts)+"' as timestamp) as cnf_rec_insrt_ts from "+self_dedup_temp_table+" a  left join "+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+ " b on a.md5_val=b.md5_val where b.md5_val is null)"
                    
                                print(trgt_insrt_cnt_sql)
                    
                                rs_cnt_1=client.query(trgt_insrt_cnt_sql).result()
                                #print(rs_cnt.total_rows)
                                cnt_sql="select count(*) cnt from "+dedup_temp_final
                                rs_cnt_sql=client.query(cnt_sql).result()
                                if rs_cnt_sql.total_rows > 0:
                                    for r in rs_cnt_sql:
                                        trgt_tot_rec_cnt=r.cnt
                                if trgt_tot_rec_cnt > 0:
                                    select_sql="insert into "+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+                                    "("+value_sql+"connct_key,cnf_rec_insrt_ts) select * from "+dedup_temp_final
#                                     print(select_sql)
                                    rs_2000=client.query(select_sql).result()
                                    sql_100="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"                                    +self.prcs_nm+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"','"                                    +self.ingstn_dict[i]['src_tbl_full_path']+"','NA',"+str(lnd_tot_rec_cnt)+","                                    +str(trgt_tot_rec_cnt)+",'"+self.yarn_app_id+"','"+token_id+"','completed','NA',                                    cast('"+str(job_strt_ts)+"' as datetime),current_datetime,cast('"+str(lnd_min_rec_ts)+"' as datetime),                                    cast('"+str(lnd_max_rec_ts)+"' as datetime))"
                                    r_101=client.query(sql_100).result()
                                else:
                                    status='completed'
                                    err_msg='No Records to ingest from SRC to CNF, all Source records already available in CNF table,'
                                    sql_100="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"                                    +self.prcs_nm+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"','"                                    +self.ingstn_dict[i]['src_tbl_full_path']+"','NA',"+str(lnd_tot_rec_cnt)+","                                    +str(0)+",'"+self.yarn_app_id+"','"+token_id+"','"+status+"','"+err_msg+"',                                    cast('"+str(job_strt_ts)+"' as datetime),current_datetime,cast('"+str(lnd_min_rec_ts)+"' as datetime),                                    cast('"+str(lnd_max_rec_ts)+"' as datetime))"
                                    r_101=client.query(sql_100).result()
                                temp_1_tbl_nm=self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"_dqa_1"
                                temp_2_tbl_nm=self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"_dqa_2"
                                temp_1_tbl_nm_sql="select lnd_connct_key,lnd_rec_insrt_ts,lnd_tot_rec_cnt from (select connct_key lnd_connct_key,cast(lnd_rec_insrt_ts as datetime) lnd_rec_insrt_ts,count(*) lnd_tot_rec_cnt from "+self.ingstn_dict[i]['src_tbl_full_path']+" where cast(lnd_REC_INSRT_TS as timestamp) > cast('"+str(src_tbl_max_ts)+"' as timestamp) group by 1,2) a"
                                temp_1_tbl_nm_crt="create or replace table "+temp_1_tbl_nm+" options(labels=[('owner', 'fdl_batch_cvshealth')]) as ("+temp_1_tbl_nm_sql+");"
                                temp_2_tbl_nm_sql="select cast(lnd_rec_insrt_ts as datetime) lnd_rec_insrt_ts,connct_key cnf_connct_key,cast(cnf_rec_insrt_ts as datetime) cnf_rec_insrt_ts,count(*) cnf_tot_rec from "+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+" where cast(cnf_rec_insrt_ts as datetime)=cast('"+str(rec_insrt_ts)+"' as datetime) group by 1,2,3"
                                temp_2_tbl_nm_crt="create or replace table "+temp_2_tbl_nm+" options(labels=[('owner', 'fdl_batch_cvshealth')]) as ("+temp_2_tbl_nm_sql+");"
                                temp_tbl_join_sql="select a.lnd_connct_key,a.lnd_tot_rec_cnt,a.lnd_rec_insrt_ts,b.cnf_connct_key,coalesce(b.cnf_tot_rec,0) cnf_tot_rec,cnf_rec_insrt_ts from "+temp_1_tbl_nm+" a left join "+temp_2_tbl_nm+" b on a.lnd_rec_insrt_ts=b.lnd_rec_insrt_ts"
                                temp_tbl_insrt_sql="insert into "+self.fdl_src_cnf_abc_full_path+" (lnd_connct_key,lnd_tot_rec,lnd_rec_insrt_ts,cnf_connct_key,cnf_tot_rec,cnf_rec_insrt_ts) "+temp_tbl_join_sql+";"
                                temp_tbl_src_cnf_enr_sql="update "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" c set c.cnf_grp_prcs_nm='"+self.grp_prcs_nm+"',c.cnf_prcs_nm='"+self.prcs_nm+"',c.cnf_col_refrn_nm='"+self.ingstn_dict[i]['col_refrn_nm']+"',c.cnf_job_strt_ts=a.cnf_rec_insrt_ts,c.cnf_connct_key=a.cnf_connct_key,c.cnf_src_tot_rec_read=a.lnd_tot_rec_cnt,c.cnf_tot_rec_wrtn=a.cnf_tot_rec,c.cnf_dedup_extn_flg=case when a.lnd_tot_rec_cnt<>a.cnf_tot_rec then 'Y' else 'N' end from ("+temp_tbl_join_sql+") a where a.lnd_rec_insrt_ts=c.lnd_job_strt_ts and a.lnd_connct_key=c.lnd_connct_key;"
                                #print("update self.fdl_src_cnf_enr_lnk_tbl_full_path c set c.cnf_grp_prcs_nm='"+self.grp_prcs_nm+"',c.cnf_prcs_nm='"+self.prcs_nm+"',c.cnf_col_refrn_nm='"+self.ingstn_dict[i]['col_refrn_nm']+"',c.cnf_job_strt_ts=a.cnf_rec_insrt_ts,c.cnf_connct_key=a.cnf_connct_key,c.cnf_src_tot_rec_read=a.lnd_tot_rec,c.cnf_tot_rec_wrtn=a.cnf_tot_rec,c.cnf_dedup_extn_flg=case when a.lnd_tot_rec<>a.cnf_tot_rec then 'Y' else 'N' end from ("+temp_tbl_join_sql+") a where a.lnd_rec_insrt_ts=c.lnd_job_strt_ts and a.lnd_connct_key=c.lnd_connct_key")
                                temp_1_del_sql="drop table "+temp_1_tbl_nm+";"
                                temp_2_del_sql="drop table "+temp_2_tbl_nm+";"
                                temp_3_del_sql="drop table "+self_dedup_temp_table+";"
                                temp_4_del_sql="drop table "+dedup_temp_final+";"
                                run_fin_sql=temp_1_tbl_nm_crt+temp_2_tbl_nm_crt+temp_tbl_insrt_sql+temp_tbl_src_cnf_enr_sql+temp_1_del_sql+temp_2_del_sql+temp_3_del_sql+temp_4_del_sql
                                rs_run_fin_sql=client.query(run_fin_sql).result()
                            else:
                                status='completed'
                                err_msg='No Records to ingest from SRC to CNF'
                                sql_100="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"                                +self.prcs_nm+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"','"                                +self.ingstn_dict[i]['src_tbl_full_path']+"','NA',"+str(lnd_tot_rec_cnt)+","                                +str(0)+",'"+self.yarn_app_id+"','"+token_id+"','"+status+"','"+err_msg+"',                                cast('"+str(job_strt_ts)+"' as datetime),current_datetime,null,                                null)"
                                r_101=client.query(sql_100).result()
                        i=i+1
                    return_message_temp=''
                    if src_tbl_existence_chk_err!='':
                        return_message_temp=return_message_temp+"("+src_tbl_existence_chk_err[:-1]+") --> This column reference name record source table does not exist, "
                    if src_trgt_col_cnt_err!='':
                        return_message_temp=return_message_temp+"("+src_trgt_col_cnt_err[:-1]+") --> This column reference name record Target table must have same number of column as Source + one Audit column (cnf_rec_insrt_ts), "
                    if src_trgt_obj_err!='':
                        return_message_temp=return_message_temp+"("+src_trgt_obj_err[:-1]+") --> This column reference name record Soruce and Target columns are not with same name or Source and Target do not have same tabe name, "
                    if return_message_temp!='':
                        return_message=return_message_temp
            else:
                return_message="Process Type in Master Metadata Entry supposed to be Dedup/dedup"
        except:
            print(traceback.format_exc())
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                    #print(return_from_main)
        return return_message
    
    def getProcessId(self,prg_nm=''):
        """
    Generates a unique process ID based on the current time.

    Args:
        prg_nm (str): Optional; the name of the program initiating the process.

    Returns:
        str: The generated process ID.
        """
        import time
        # The if True logic needs to be changed with the process name which initiates the SF
      
        if True: 
            self.processID= str(time.time()).split('.')[0]
            print("processId=",self.processID)
        
        return self.processID
    
    def sendEmail(self, email_type):
        """
    Sends an email notification based on the job status.

    Args:
        email_type (str): The type of email to send (e.g., job status).
        """
        sql_email="select * from "+self.prcs_abc_full_path+ " where grp_prcs_nm='"+self.grp_prcs_nm+"' and             prcs_nm='"+self.prcs_nm+"' and process_id='"+self.processId+"' and job_strt_ts=(select max(job_strt_ts) from "+self.prcs_abc_full_path+" where grp_prcs_nm='"+self.grp_prcs_nm+"' and             prcs_nm='"+self.prcs_nm+"' and process_id='"+self.processId+"')"
        print(sql_email)
        df_email=self.bq2df(sql_email, self.staging_dataset_nm)
        process_id=df_email.first()['process_id']
        job_status=df_email.first()['job_stus']
        program_name=df_email.first()['prcs_nm']
        err_msg=df_email.first()['err_msg']
        job_start=df_email.first()['job_strt_ts']
        job_end=df_email.first()['job_end_ts']
        yarn_app_id=df_email.first()['yarn_app_id']
        self.log.info("job_status:%s"%job_status)
        self.log.info("program_name:%s"%program_name)
        self.log.info("err_msg:%s"%err_msg)
        self.log.info("job_start:%s"%job_start)
        self.log.info("job_end:%s"%job_end)
        self.log.info("process_id:%s"%process_id)
        #self.email.email_send(row_list,col_list,df)
        self.email.email_send(self.projConf, yarn_app_id,job_status,program_name,err_msg,job_start,job_end,email_type)  
            
    def processing(self):
        """
    Main processing function that manages the workflow of the analytic processor.

    This function validates metadata, processes data, and handles job tracking and notifications.
        """
        with FDPSessionManager(self.sysConfName,self.projConfName,self.tenantName,self.env,self.projConf.projString_sc["fdpProjectName"]) as bqClient:
            #self.jobTracker.insert( "Metadatavalidation", "start" , "mtdt_validation() start"  )
            result_1=self.mtdt_validation()
            #self.jobTracker.insert( "Metadatavalidation", "complete" , "mtdt_validation() completed"  )
            self.log.info('return_1')
            self.log.info(result_1)
            if result_1 == 0:
                #self.log.info("scan_starts")
                #self.code_scan()
                #self.jobTracker.insert( "ABC Upate", "start" , "abc_entry() start"  )
                self.return_from_main=self.processData(self.my_dict)
                if self.return_from_main=='success':
                    self.final_update='Y'
                    self.job_status='Completed'
                    self.error_message='NA'
                    self.vald_rec_ind='A'
                    return_code=self.abc_entry()
                    if return_code==5:
                        self.log.error('update ABC table process failed')
                    else:
                        pass
                        #self.jobTracker.insert( "ABC Upate", "start" , "abc_entry() start"  )
                else:
                    self.err_message(99)
            else:
                self.err_message(result_1)
            #SEND EGRESS NOTIFICATIONS BASED ON CONFIGURATION
            #if self.send_email_var == 'Y':
                #self.sendEmail(self.email_type)
        #print("Return code for mtdt_validation------------>>>>>>>>"+str(result_1))
        #print("Return from main()------------>>>>>>>>"+str(self.return_from_main))
        if result_1 !=0 or self.return_from_main != 'success':
            print("Raise Exception to fail Airflow Task------->>>>>>"+self.error_message)
            raise Exception(self.error_message)
            #if "Total file expected to load is" in str(self.return_from_main):
                #print("No file found during ingestion. But mark Airflow task as success. DO NOTHING")
            #else:
                #SEND FAILURE NOTIFICATIONS FOR ALL JOBS
                #self.send_email_var = 'Y'
                #if self.prcs_nm.startswith('egress_file') and self.return_from_main is None:
                    #self.email_type ='egress'
                    #print("Sending FILE EGRESS FAILURE EMAIL")
                #else:
                    #self.email_type ='job_status'
                    #print("Sending JOB STATUS FAILURE EMAIL")
                #self.sendEmail(self.email_type)
                #print("Raise Exception to fail Airflow Task------->>>>>>"+self.error_message)
                #raise Exception(self.error_message)
                
        

                
            #self.sendEmail() 
#            sql_email="select * from "+self.prcs_abc_full_path+ " where grp_prcs_nm='"+self.grp_prcs_nm+"' and \
##            prcs_nm='"+self.prcs_nm+"' and process_id='"+self.processId+"' and job_strt_ts=(select max(job_strt_ts) from "+self.prcs_abc_full_path+" where grp_prcs_nm='"+self.grp_prcs_nm+"' and \
#            prcs_nm='"+self.prcs_nm+"' and process_id='"+self.processId+"')"

#            df_email=self.bq2df(sql_email, self.staging_dataset_nm)
#            process_id=df_email.first()['process_id']
#            job_status=df_email.first()['job_stus']
#            program_name=df_email.first()['prcs_nm']
#            err_msg=df_email.first()['err_msg']
#            job_start=df_email.first()['job_strt_ts']
#            job_end=df_email.first()['job_end_ts']
#            self.log.info("job_status:%s"%job_status)
#            self.log.info("program_name:%s"%program_name)
##            self.log.info("err_msg:%s"%err_msg)
#            self.log.info("job_start:%s"%job_start)
#            self.log.info("job_end:%s"%job_end)
#            self.log.info("process_id:%s"%process_id)
            #self.email.email_send(row_list,col_list,df)
#            self.email.email_send(self.projConf ,process_id,job_status,program_name,err_msg,job_start,job_end)

    def getInformationSchema(self):
        """
    Pulls the information schema for the ingestion table.

    This allows the encryption function to encrypt the column correctly.
    Pulls dataset and table directly from the configuration file.

    Returns:
        DataFrame: The schema information of the specified table.
        """
#         """Pulls information Schema for ingestion table. 
#         This allows the encryption function to encrypt the column correctly.
#         Pulls dataset and table directly from configuration file"""
        inputTBRaw = self.projConf.sql["inputTBRaw"]
        dataset = self.projConf.sql["inputDataSet"]
        schema = inputTBRaw.split('.')
        QUERY = "select column_name, data_type from "+ schema[0] +".INFORMATION_SCHEMA.COLUMNS where table_name = '" + schema[1] + "'"
        return self.bq2df(QUERY,dataset).collect()
    
    
    def processing_with_parallel_support(self, parallel_run_key=None):
        """
        Parallel-safe variant of processing() for use when multiple transaction types
        execute the same work script concurrently (e.g., type1, type2, type3 all using
        unified_pricing_insert_query in the same DAG run).

        Behaviour vs. standard processing():
        - Metadata is read identically from fdp_job_cntrl_mtdt (master) and
          fdp_job_dtl_cntrl_mtdt (child) using the same prcs_nm key — so there is
          NO need to duplicate metadata entries per transaction type.
        - ABC audit-tracking rows are written with a discriminated key:
              prcs_nm  →  prcs_nm + '_' + parallel_run_key
          e.g. 'unified_pricing_insert_query_type1'
          This gives each parallel run its own isolated tracking row and avoids
          race conditions on the shared (grp_prcs_nm, prcs_nm, seq_num) composite key.
        - All other framework behaviour (FDPSessionManager, error handling, exception
          propagation) is preserved unchanged.

        Args:
            parallel_run_key: String appended to prcs_nm for ABC tracking isolation.
                              Typically the sub_process value (e.g. 'type1', 'type2').
                              Defaults to the yarn_app_id suffix when None so that
                              even unkeyed parallel runs stay isolated.
        """
        with FDPSessionManager(self.sysConfName, self.projConfName, self.tenantName, self.env, self.projConf.projString_sc["fdpProjectName"]) as bqClient:
            # Apply parallel-specific prcs_nm before any ABC writes (including those
            # performed inside mtdt_validation()) so that tracking is consistent.
            if parallel_run_key:
                safe_key = str(parallel_run_key).replace("-", "_").lower()
                self.prcs_nm = f"{self.prcs_nm}_{safe_key}"
                self.log.info("Parallel run key applied — effective prcs_nm: %s", self.prcs_nm)
            else:
                # Fallback: use the last 8 chars of yarn_app_id for uniqueness
                self.prcs_nm = f"{self.prcs_nm}_{self.yarn_app_id[-8:]}"
                self.log.info("No parallel_run_key supplied — using yarn suffix: %s", self.prcs_nm)

            # --- metadata validation (identical to standard processing) ---
            result_1 = self.mtdt_validation()
            self.log.info('parallel_support mtdt_validation result: %s', result_1)

            if result_1 == 0:
                self.return_from_main = self.processData(self.my_dict)

                if self.return_from_main == 'success':
                    self.final_update = 'Y'
                    self.job_status = 'Completed'
                    self.error_message = 'NA'
                    self.vald_rec_ind = 'A'
                    return_code = self.abc_entry()
                    if return_code == 5:
                        self.log.error('update ABC table process failed (parallel run: %s)', self.prcs_nm)
                else:
                    self.err_message(99)
            else:
                self.err_message(result_1)

        if result_1 != 0 or self.return_from_main != 'success':
            print("Raise Exception to fail Airflow Task (parallel run) ------->>>>>>", self.error_message)
            raise Exception(self.error_message)

    def get_encrypt(self):
        """
    Imports the encryption functionality from a GCS bucket.

    This protects the key for the encryption method.
    
    Returns:
        encryption: The encryption object for use in the application.
        """
        from google.cloud import storage
        client = storage.Client()
        bucket = client.get_bucket('fdm-data-pss-dev')
        blobs = list(client.list_blobs(bucket,prefix='/notebooks/jupyter/workspace/home/encryption/'))
        # define the path to your python files at prefix
        for blob in blobs[1:]: # skip 1st element since this is the top directory
            name = blob.name.split('/')[-1] # get the filename only
            blob.download_to_filename(name) # download python files to the local dataproc cluster
        from Encryption import encryption
        return encryption()

    def decryption_process(self):
        """
    Calls the decryption process.

    This function accepts no parameters and returns the status of the decryption process.

    Returns:
        str: The final status of the decryption.
        """
        import decryptionHelper as dh
        
        return_message = dh.decryption_main(self)
        return return_message

# In[ ]:





# In[ ]:


class TestAnalyzer(AnalyticProcessor):
    def processData(self):
        """
        Processes data specific to the TestAnalyzer.

        This method logs the processing action.
        """
        self.log.info("processing test analyzer")


# In[ ]:





# In[ ]:



if __name__ == "__main__":
    from google.cloud import bigquery
    client = bigquery.Client()
    # Construct a BigQuery client object.
    client = bigquery.Client()
    job_config = bigquery.QueryJobConfig(use_query_cache=False)
    pyOps.hiveContext.conf.set('temporaryGcsBucket', 'pbm-mac-lp-dev-bq-temp')


    script = " insert  fdp_bq_sndbx.itgt_job_tracker           values ('20200812213493557' ,  'Framwork Template Demo' ,  'PySparkShell' ,  'c109510' ,  'AnalyticProcessor' ,         1 ,  'JobInit' ,  '2020-08-12 21:34:28' ,         'application_1597100668597_2968' ,  'initiated' ,  'Analyzer init completed' ,  '2020-08-12' )"

    query_job=client.query (script,job_config=job_config)
    self.log.info(query_job.result() )


# In[ ]:



if __name__ == "__main__":
    import os
    import sys
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext    
    from pyspark.sql import HiveContext
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    ops=fdpPySparkOps()
    sc = ops.getSparkContext()
    if os.path.exists('conf.zip'):
        sys.path.insert(0, 'conf.zip')
        sc.addPyFile("conf.zip")
        self.log.info("**** Use zip conf.zip ****")
        self.log.info(os.environ['PYTHONPATH'])
        self.log.info("**** Use zip dependency ****")

    else:
        sys.path.insert(0, '../conf/sndbx')
        self.log.info("**** Use local dependency - ../conf/sndbx ****")
        
        
    if os.path.exists('works.zip'):
        sc.addPyFile("works.zip")
        sys.path.insert(0, 'works.zip')
        self.log.info("**** Use zip works.zip ****")
        self.log.info(os.environ['PYTHONPATH'])
        self.log.info("**** Use zip dependency ****")

    else:
        sys.path.insert(0, '../works')
        self.log.info("**** Use local dependency - works ****")

        
    x = AnalyticProcessor(sysConfName='fdp_env', projConfName='template.projConf_template')
    self.log.info(x.sysConf.targetDB)
    self.log.info(x.projConf.projString)
    self.log.info(x.projConf.sql)
    x = AnalyticProcessor()
    self.log.info(x.sysConf.targetDB)
    self.log.info(x.projConf.sql)
    self.log.info(x.projConf.projString)
    x.processing()
        
    y=TestAnalyzer()
    y.processing()
    
        
    



# In[ ]:





# In[ ]:


if __name__ == "__main__":
    import os
    import sys
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext    
    from pyspark.sql import HiveContext
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    ops=fdpPySparkOps()
    sc = ops.getSparkContext()
    if os.path.exists('conf.zip'):
        sys.path.insert(0, 'conf.zip')
        sc.addPyFile("conf.zip")
        self.log.info("**** Use zip conf.zip ****")
        self.log.info(os.environ['PYTHONPATH'])
        self.log.info("**** Use zip dependency ****")

    else:
        sys.path.insert(0, '../conf/sndbx')
        self.log.info("**** Use local dependency - ../conf/sndbx ****")
        
        
    if os.path.exists('works.zip'):
        sc.addPyFile("works.zip")
        sys.path.insert(0, 'works.zip')
        self.log.info("**** Use zip works.zip ****")
        self.log.info(os.environ['PYTHONPATH'])
        self.log.info("**** Use zip dependency ****")

    else:
        sys.path.insert(0, '../works')
        self.log.info("**** Use local dependency - works ****")    
    
    
    
    import importlib
    sysConf = importlib.import_module( "fdp_env" ).fdp_conf()
    projConf = importlib.import_module( 'template.projConf_template' ).project_conf()   
    tablename = sysConf.integratedJobTracker["jobTrackerLogDB"]
    project_name=projConf.projString["projectName"]
    from helperUtil import helperOps
    hpOps=helperOps()
    import random
    
    rnd=(random.randint(0, 1000))   
    token_id=hpOps.getLoadLogKey()*1000+rnd    
    
    x=itgtJobTracker(tablename=tablename, token_id=token_id, project_name=project_name,                worker_class_name="---classname--",                   application_id="---applicationid---")
    
    
    
    
    

    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%Y-%m-%d %H:%M:%S")  
    current_day = now.strftime("%Y-%m-%d")  

    self.log.info(x.event_sequence)

    x.rawInsert(tablename,              token_id,             project_name,              "worker_class_name",              "event_type",              current_time,              "applicationid",              "status",              "message",              current_day             )
    x.rawInsert(tablename ,         token_id,         project_name,          "worker_class_name",          "event_type",          current_time,          "applicationid",          "status",          "message",          current_day         )
    x.insert("myType", "JobStart", "Test Message")



# In[ ]:





# In[ ]: