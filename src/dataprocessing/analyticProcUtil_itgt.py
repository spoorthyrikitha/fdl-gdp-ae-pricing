#!/usr/bin/env python
# coding: utf-8

"""
=============================================
#
# Script Name: analyticProcUtil_itgt.py
#
# Description: INTEGRATION-ONLY skinny version of analyticProcUtil.py
#
#              Retains:
#                - FDPSessionManager      (Spark session context manager)
#                - itgtJobTracker         (job event tracking → BigQuery)
#                - AnalyticProcessor      (base class: config, bq2df, lifecycle hooks)
#                - FDPAnalyzer            (integration methods only)
#                    • __init__
#                    • abc_entry / err_message
#                    • mtdt_validation / object_list / code_scan
#                    • ddl_extr_from_sys_tbl / tbl_existence_chk / tbl_comparison_chk
#                    • table_metadata_extract / col_validation_in_metadata
#                    • delete_table_function / agg_amount
#                    • getProcessId / sendEmail
#                    • processing / processing_with_parallel_support
#                    • getInformationSchema
#
#              Excluded (no ingestion / egress / TPT / file extract / Excel):
#                - ingestion_process, dedup_process_btwn_src_cnf
#                - egress_process, egress_from_gcs_process, egress_process_tpt
#                - tpt_* / bteq_* methods
#                - dqa_process, dqa_query_prep_exec, getDataTypes
#                - html_eml_hdr_prep
#                - create_local_path, clean_gcs_folder, move_blob
#                - gcs_bucket_validation, upload_file_to_gcs, write_file, replace_string
#                - get_encrypt, decryption_process
#                - TestAnalyzer
#
# Version: 1.0-itgt
#
# Date: 25-Mar-2026
#
# Author: Nagaraj Pethe (skinned from original by Yuntao Liu)
#
==============================================
"""

from bq_connect import bq_connect
sql_instance = bq_connect()
from commonUtil import commonUtil


# ---------------------------------------------------------------------------
# FDPSessionManager
# ---------------------------------------------------------------------------

class FDPSessionManager:

    def __init__(self, sysConfName, projConfName, tenantName, env,
                 subProcess='BASE', executionEngine='SPARK', sparkPropertyList={}):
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
        self.step = subProcess
        self.executionEngine = executionEngine
        self.sparkPropertyList = sparkPropertyList
        self.projConfName = projConfName
        self.sysConfName = sysConfName

    def __enter__(self):
        """
        Initiates the session object.

        Returns:
            sessionObject: The session object for the execution engine.
        """
        print("Initiating the {} Session Object ".format(self.executionEngine))
        self.failed_reason = ''
        if self.executionEngine == 'SPARK':
            self.sessionObject = self.setupSparkSession()
        return self.sessionObject

    def __exit__(self, exc_type, exc_value, exc_traceback):
        """
        Handles the exit of the session manager.

        Args:
            exc_type: Exception type.
            exc_value: Exception value.
            exc_traceback: Exception traceback.
        """
        import sys
        if exc_type is None:
            print("{} Session ended Successfully".format(self.executionEngine))
        else:
            print("{} Session Failed with Below Error".format(self.executionEngine))
            print(exc_type)
            print(exc_value)
            self.failed_reason = str(exc_value).partition('\n')[0]
            print(exc_traceback)
            if self.executionEngine == 'SPARK':
                self.sessionObject.stop()
                print("Spark Session Stopped")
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
        sc_context = SparkConf()
        configList = sc_context.setAppName('v_tag_clm load')
        spark = (SparkSession.builder
                 .appName('v_tag_clm load')
                 .enableHiveSupport()
                 .config(conf=configList)
                 .getOrCreate())
        print("Spark Session Initialised")
        print("YARN Application ID for Job Specific Spark Logs :: " +
              spark._jsc.sc().applicationId())
        return spark


# ---------------------------------------------------------------------------
# itgtJobTracker
# ---------------------------------------------------------------------------

class itgtJobTracker:

    import os
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext
    from pyspark.sql import HiveContext
    from fdpPySparkUtil import fdpPySparkConfig, fdpPySparkOps

    conf = None
    ops = None
    hiveContext = None
    sc = None
    ssc = None
    log = None

    event_sequence = 0
    project_name = None
    worker_class_name = None
    event_type = None
    Event_datetime = None
    application_id = None
    token_id = None
    status = None
    message = None
    event_date = None
    appName = None
    appUser = None
    bqbucket = None

    def __init__(self, tablename="", token_id=0, project_name="",
                 worker_class_name="", application_id="",
                 appName="", appUser="", mybqbucket=""):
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
        self.tablename = tablename
        self.token_id = token_id
        self.project_name = project_name
        self.worker_class_name = worker_class_name
        self.application_id = application_id
        self.appName = appName
        self.appUser = appUser
        import os
        import importlib
        from pyspark import SparkContext
        from pyspark.streaming import StreamingContext
        from pyspark.sql import HiveContext
        from fdpPySparkUtil import fdpPySparkConfig, fdpPySparkOps
        from emailUtil import emailutil
        from fdpMaskingHelper import fdpMaskingHelper
        import ingestionUtil as iu

        conf = fdpPySparkConfig()
        self.ops = fdpPySparkOps()
        self.ops.startOps(conf)
        self.hiveContext = self.ops.getHiveContext()
        self.sc = self.ops.getSparkContext()
        self.log = conf.getLogger()
        self.log.warn("itgtJobTracker initiated ....")
        self.event_sequence = 0
        self.bqbucket = mybqbucket
        self.log.info("Current Directory: {}".format(os.getcwd()))
        self.send_email_var = 'N'
        self.email = emailutil()
        self.fdpMaskingHelper = fdpMaskingHelper()

    def insert(self, event_type="", status="", message=""):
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
        self.rawInsert(
            tablename=self.tablename, token_id=self.token_id,
            project_name=self.project_name, appName=self.appName,
            appUser=self.appUser, worker_class_name=self.worker_class_name,
            event_type=event_type, Event_datetime=current_time,
            application_id=self.application_id, status=status,
            message=message, event_date=current_day,
        )

    def rawInsert(self, tablename="", token_id=0, project_name="",
                  appName="", appUser="", worker_class_name="", event_type="",
                  Event_datetime=None, application_id="", status="",
                  message="", event_date=None):
        """
        Performs a raw insert into the specified table.
        """
        self.event_sequence = self.event_sequence + 1
        # Use parameterized query to avoid issues with quotes and improve safety
        myRecord = (
            "INSERT `{}` VALUES ("
            " @token_id, "
            " @project_name, "
            " @appName, "
            " @appUser, "
            " @worker_class_name, "
            " @event_sequence, "
            " @event_type, "
            " @Event_datetime, "
            " @application_id, "
            " @status, "
            " @message, "
            " @event_date"
            " )"
        ).format(tablename)
        from google.cloud import bigquery
        client = bigquery.Client()
        job_config = bigquery.QueryJobConfig(
            use_query_cache=False,
            query_parameters=[
                bigquery.ScalarQueryParameter("token_id", "STRING", str(token_id)),
                bigquery.ScalarQueryParameter("project_name", "STRING", project_name),
                bigquery.ScalarQueryParameter("appName", "STRING", appName),
                bigquery.ScalarQueryParameter("appUser", "STRING", appUser),
                bigquery.ScalarQueryParameter("worker_class_name", "STRING", worker_class_name),
                bigquery.ScalarQueryParameter("event_sequence", "INT64", self.event_sequence),
                bigquery.ScalarQueryParameter("event_type", "STRING", event_type),
                bigquery.ScalarQueryParameter("Event_datetime", "STRING", str(Event_datetime)),
                bigquery.ScalarQueryParameter("application_id", "STRING", application_id),
                bigquery.ScalarQueryParameter("status", "STRING", status),
                bigquery.ScalarQueryParameter("message", "STRING", message),
                bigquery.ScalarQueryParameter("event_date", "STRING", str(event_date)),
            ],
        )
        self.hiveContext.conf.set('temporaryGcsBucket', self.bqbucket)
        query_job = client.query(myRecord, job_config=job_config)
        self.log.info(query_job.result())


# ---------------------------------------------------------------------------
# AnalyticProcessor  (base class)
# ---------------------------------------------------------------------------

class AnalyticProcessor(object):

    import os
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext
    from pyspark.sql import HiveContext
    from fdpPySparkUtil import fdpPySparkConfig, fdpPySparkOps

    conf = None
    ops = None
    hiveContext = None
    sc = None
    ssc = None
    log = None
    sysConf = None
    projConf = None
    jobTracker = None

    def __init__(self, sysConfName='fdp_env',
                 projConfName='template.projConf_template',
                 tenantName='fdm', env='dev',
                 compute_mtdt_identifier='', job_linage_run_id=''):
        """
        Initializes the AnalyticProcessor.

        Args:
            sysConfName (str): System configuration name.
            projConfName (str): Project configuration name.
            tenantName (str): Tenant name.
            env (str): Environment (e.g., dev, prod).
            compute_mtdt_identifier (str): Compute metadata identifier.
            job_linage_run_id (str): Job lineage run ID (default is empty).
        """
        import os
        import importlib
        from pyspark import SparkContext
        from pyspark.streaming import StreamingContext
        from pyspark.sql import HiveContext
        from fdpPySparkUtil import fdpPySparkConfig, fdpPySparkOps
        from emailUtil import emailutil
        from fdpMaskingHelper import fdpMaskingHelper
        import ingestionUtil as iu
        from pyspark.sql import SparkSession

        conf = fdpPySparkConfig()
        self.ops = fdpPySparkOps()
        self.ops.startOps(conf)
        self.hiveContext = self.ops.getHiveContext()
        self.sc = self.ops.getSparkContext()
        self.log = conf.getLogger()
        self.log.warn("AnalyticProcessor initiated ....")
        self.log.info("Current Directory: {}".format(os.getcwd()))
        self.loadSysConf(sysConfName=sysConfName, projConfName=projConfName,
                         tenantName=tenantName, env=env,
                         compute_mtdt_identifier=compute_mtdt_identifier,
                         job_linage_run_id='')
        self.email = emailutil()
        self.fdpMaskingHelper = fdpMaskingHelper()
        self.send_email_var = 'N'
        self.email_type = ''

        import importlib
        tablename = self.sysConf.integratedJobTracker["jobTrackerLogDB"]
        bqbucket = self.sysConf.bigQueryBucket
        project_name = self.projConf.projString["projectName"]
        from helperUtil import helperOps
        hpOps = helperOps()
        import random
        rnd = (random.randint(0, 1000))
        token_id = hpOps.getLoadLogKey() * 1000 + rnd

        self.jobTracker = itgtJobTracker(
            tablename=tablename, token_id=token_id,
            project_name=project_name,
            worker_class_name=self.__class__.__name__,
            application_id=self.hiveContext.sparkContext.applicationId,
            appName=self.hiveContext.sparkContext.appName,
            appUser=self.hiveContext.sparkContext.sparkUser(),
            mybqbucket=bqbucket,
        )
        self.jobTracker.insert("JobInit", "initiated", "Analyzer init completed")

    def bq2df(self, QUERY, dataset):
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
        stgDataset = self.staging_dataset_nm
        self.hiveContext.conf.set('temporaryGcsBucket', bqbucket)
        df = (self.hiveContext.read.format('bigquery')
              .option("parentProject", self.cmput_prjct_nm)
              .option('viewsEnabled', 'true')
              .option('materializationProject', self.sub_tenant_nm)
              .option('materializationDataset', stgDataset)
              .load(QUERY))
        return df

    def loadSysConf(self, sysConfName='fdp_env',
                    projConfName="template.projConf_template",
                    tenantName="fdm", env="dev",
                    compute_mtdt_identifier='', job_linage_run_id=''):
        """
        Loads system and project configurations.

        Args:
            sysConfName (str): System configuration name.
            projConfName (str): Project configuration name.
            tenantName (str): Tenant name.
            env (str): Environment (e.g., dev, prod).
            compute_mtdt_identifier (str): Compute metadata identifier.
            job_linage_run_id (str): Job lineage run ID (default is empty).
        """
        import importlib
        self.log.info('systemConfName={}'.format(sysConfName))
        self.log.info('projConfName={}'.format(projConfName))
        self.sysConf = importlib.import_module(sysConfName).fdp_conf(
            tenantName, env, compute_mtdt_identifier)
        self.projConf = importlib.import_module(projConfName).project_conf(
            tenantName, env)

    def preProcessing(self):
        """Prepares for processing by logging the start of the pre-processing step."""
        self.log.info("AnalyticProcessor preProcessing ....")
        self.jobTracker.insert("preProcessing", "execution",
                               "preProcessing() has no execution")

    def processData(self):
        """Processes data and logs the execution of the processData step."""
        self.log.info("AnalyticProcessor ProcessData ....")
        self.jobTracker.insert("processData", "execution",
                               "processData() has no execution")

    def loadData(self):
        """Loads data and logs the execution of the loadData step."""
        self.log.info("AnalyticProcessor loadData ....")
        self.jobTracker.insert("loadData", "execution",
                               "loadData() has no execution")

    def writeData(self):
        """Writes data and logs the execution of the writeData step."""
        self.log.info("AnalyticProcessor writeData ....")
        self.jobTracker.insert("writeData", "execution",
                               "writeData() has no execution")

    def processing(self):
        """Executes the full processing workflow."""
        self.jobTracker.insert("preProcessing", "start", "preProcessing() start")
        self.preProcessing()
        self.jobTracker.insert("preProcessing", "complete", "preProcessing() completed")
        self.loadData()
        self.jobTracker.insert("loadData", "complete", "loadData() completed")
        self.processData()
        self.jobTracker.insert("processData", "complete", "processData() completed")
        self.writeData()
        self.jobTracker.insert("writeData", "complete", "writeData() completed")
        self.jobTracker.insert("JobStatus", "success", "Job completed Successfully")


# ---------------------------------------------------------------------------
# FDPAnalyzer  (integration methods only)
# ---------------------------------------------------------------------------

class FDPAnalyzer(AnalyticProcessor):

    # ---- state attributes ----
    my_dict = {}
    prg_nm = None
    prjct_nm = None
    sub_tenant_nm = None
    cmput_prjct_nm = None
    audt_dtst_nm = None
    prcs_mstr = None
    prcs_chld = None
    prcs_abc = None
    lnd_dtst_nm = None
    dgb_mstr_tbl = None
    dgb_chld_tbl = None
    ingst_abc_tbl = None
    fdl_src_cnf_enr_lnk = None
    fdp_dqa_rule_dtl = None
    fdp_dqa_rule_ref = None
    fdl_cnf_enr_dqa_abc = None
    fdl_src_cnf_abc = None
    err_tbl_lvl = None
    err_row_lvl = None
    fdl_email_notify_temp = None
    fdp_mask_col_dtl = None
    fdl_src_trgt_mapping = None
    fdp_mask_col_func_ref = None
    dgb_func_ref = None
    src_lnd_dtst_nm = None
    fdl_src_incrmnt_col_val = None
    prcs_mstr_full_path = None
    prcs_chld_full_path = None
    prcs_abc_full_path = None
    err_cd_tbl_full_path = None
    dgb_mstr_tbl_full_path = None
    dgb_chld_tbl_full_path = None
    ingst_abc_tbl_full_path = None
    dgb_func_ref_tbl_full_path = None
    egress_custom_tbl_full_path = None
    fdl_src_cnf_enr_lnk_tbl_full_path = None
    fdp_dqa_rule_dtl_full_path = None
    fdp_dqa_rule_ref_full_path = None
    err_tbl_lvl_full_path = None
    err_row_lvl_full_path = None
    fdl_cnf_enr_dqa_abc_full_path = None
    fdl_src_cnf_abc_full_path = None
    fdl_email_notify_temp_full_path = None
    fdp_mask_col_dtl_full_path = None
    fdl_src_trgt_mapping_full_path = None
    fdp_mask_col_func_ref_full_path = None
    fdl_src_incrmnt_col_val_full_path = None
    grp_prcs_nm = None
    prcs_nm = None
    seq_num = None
    col_refrn_nm = None
    tbl_typ = None
    mndtry_flg = None
    dtst_nm = None
    tbl_nm = None
    dtl_actv_flg = None
    sys_conf_dataset_list = []
    final_update = 'N'
    error_message = None
    error_message_temp = ' '
    error_message_scan_temp = ''
    job_status = None
    vald_rec_ind = None
    return_from_main = None
    error_code = None
    tbl_list = []
    mtdt_prjct_nm = None
    mtdt_dtst_nm = None
    mtdt_tbl_nm = None
    mtdt_prjct_list = []
    mtdt_dtst_list = []
    mtdt_tbl_list = []
    mtdt_prjct_err_list = ''
    mtdt_dtst_err_list = ''
    mtdt_tbl_err_list = ''
    fdp_ingstn_typ = ''
    fdp_prcs_typ = ''
    fdp_ingstn_lnd_gcs = ''
    fdp_ingstn_arch_gcs = ''
    fdp_ingstn_extnl_storage_proj = ''
    ingstn_dict = {}
    yarn_app_id = None
    job_linage_run_id = None
    staging_dataset_nm = None
    enrich_dataset_nm = None
    extrnl_prjct = []
    extrnl_dtst = []
    extrnl_prjct_ind = ''
    fdm_egress_custm_trggr_rul = None
    send_email_var = None
    email_type = None

    def __init__(self, sysConfName, projConfName, tenantName, env,
                 compute_mtdt_identifier, job_linage_run_id=''):
        """
        Initializes the FDPAnalyzer class with configuration parameters.

        Args:
            sysConfName (str): System configuration name.
            projConfName (str): Project configuration name.
            tenantName (str): Tenant name.
            env (str): Environment (e.g., dev, prod).
            compute_mtdt_identifier (str): Compute metadata identifier.
            job_linage_run_id (str): Job lineage run ID.
        """
        import sys
        from google.cloud import bigquery
        super(FDPAnalyzer, self).__init__(sysConfName, projConfName,
                                         tenantName, env, compute_mtdt_identifier,
                                         job_linage_run_id='')
        self.projConfName = projConfName
        self.bqClient = bigquery.Client(self.projConf.projString_sc["fdpProjectName"])
        self.sysConfName = sysConfName
        self.tenantName = tenantName
        self.compute_mtdt_identifier = compute_mtdt_identifier
        self.env = env.lower()
        self.prg_nm = sys.argv[2].split(".")[1]
        if job_linage_run_id is None or job_linage_run_id.strip() == '':
            self.job_linage_run_id = 'NA'
        else:
            self.job_linage_run_id = job_linage_run_id

        for item in self.sysConf.compute_dtls_dict:
            print("identifier 2", item["identifier"])
            self.secret_project = item["secret_project"]
            self.prjct_nm = item["metadata_storage"]
            self.sub_tenant_nm = item["metadata_storage"]
            self.cmput_prjct_nm = item["compute_project"]
            self.audt_dtst_nm = item["audit_dataset"]
            self.staging_dataset_nm = item["stg_dataset"]
            self.compute_project_gcs_stg = item["compute_project_gcs_stg"]
            self.enrich_dataset_nm = self.sysConf.sourceDB["sourceBigQueryEnrichSchema"]

        if hasattr(self.sysConf, 'tpt_gcs_dtl'):
            self.tpt_tmplte_fle_path = self.sysConf.tpt_gcs_dtl.get('tpt_tmplte_fle_path', '')
            self.tpt_ingstn_tmplte_fle_path = self.sysConf.tpt_gcs_dtl.get('tpt_ingstn_tmplte_fle_path', '')
            self.bteq_tmplte_fle_path = self.sysConf.tpt_gcs_dtl.get('bteq_tmplte_fle_path', '')
            self.tpt_script_log_path = self.sysConf.tpt_gcs_dtl.get('tpt_script_log_path', '')
            self.tpt_bucket_name = self.sysConf.tpt_gcs_dtl.get('tpt_bucket_name', '')
        if hasattr(self.sysConf, 'external_objects'):
            self.extrnl_prjct = self.sysConf.external_objects.get('extrnl_prjct', '[]')
            self.extrnl_dtst = self.sysConf.external_objects.get('extrnl_dtst', '[]')

        self.ingst_abc_tbl = self.sysConf.mtdtcntrltbl["ingst_abc_tbl"]
        self.prcs_mstr = self.sysConf.mtdtcntrltbl["prcs_mstr"]
        self.prcs_chld = self.sysConf.mtdtcntrltbl["prcs_chld"]
        self.prcs_abc = self.sysConf.mtdtcntrltbl["prcs_abc"]
        self.err_cd_tbl = self.sysConf.mtdtcntrltbl["err_cd_tbl"]
        self.dgb_mstr_tbl = self.sysConf.mtdtcntrltbl["dgb_mstr_tbl"]
        self.dgb_chld_tbl = self.sysConf.mtdtcntrltbl["dgb_chld_tbl"]
        self.dgb_func_ref = self.sysConf.mtdtcntrltbl["dgb_func_ref"]
        self.dgb_func_ref_key_mapping = self.sysConf.mtdtcntrltbl["dgb_func_ref_key_mapping"]
        self.fdl_src_cnf_enr_lnk = self.sysConf.mtdtcntrltbl["fdl_src_cnf_enr_lnk"]
        self.fdm_egress_custm_trggr_rul = self.sysConf.mtdtcntrltbl["egress_custm_trggr_rul"]
        self.fdp_dqa_rule_dtl = self.sysConf.mtdtcntrltbl["fdp_dqa_rule_dtl"]
        self.fdp_dqa_rule_ref = self.sysConf.mtdtcntrltbl["fdp_dqa_rule_ref"]
        self.err_tbl_lvl = self.sysConf.errtbl["err_tbl_lvl"]
        self.err_row_lvl = self.sysConf.errtbl["err_row_lvl"]
        self.fdl_email_notify_temp = self.sysConf.mtdtcntrltbl["fdl_email_notify_temp"]
        self.fdl_cnf_enr_dqa_abc = self.sysConf.mtdtcntrltbl["fdl_cnf_enr_dqa_abc"]
        self.fdl_src_cnf_abc = self.sysConf.mtdtcntrltbl["fdl_src_cnf_abc"]
        self.fdp_mask_col_dtl = self.sysConf.mtdtcntrltbl["fdp_mask_col_dtl"]
        self.fdl_src_trgt_mapping = self.sysConf.mtdtcntrltbl["fdl_src_trgt_mapping"]
        self.fdl_src_incrmnt_col_val = self.sysConf.mtdtcntrltbl["fdl_src_incrmnt_col_val"]
        self.fdp_mask_col_func_ref = self.sysConf.mtdtcntrltbl["fdp_mask_col_func_ref"]
        self.prcs_mstr_full_path = self.prjct_nm + '.' + self.audt_dtst_nm + '.' + self.prcs_mstr
        self.prcs_chld_full_path = self.prjct_nm + '.' + self.audt_dtst_nm + '.' + self.prcs_chld
        self.prcs_abc_full_path = self.prjct_nm + '.' + self.audt_dtst_nm + '.' + self.prcs_abc
        self.err_cd_tbl_full_path = self.prjct_nm + '.' + self.audt_dtst_nm + '.' + self.err_cd_tbl
        self.dgb_mstr_tbl_full_path = self.prjct_nm + '.' + self.audt_dtst_nm + '.' + self.dgb_mstr_tbl
        self.dgb_chld_tbl_full_path = self.prjct_nm + '.' + self.audt_dtst_nm + '.' + self.dgb_chld_tbl
        self.ingst_abc_tbl_full_path = self.prjct_nm + '.' + self.audt_dtst_nm + '.' + self.ingst_abc_tbl
        self.dgb_func_ref_tbl_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.dgb_func_ref
        self.dgb_func_ref_key_mapping_tbl_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.dgb_func_ref_key_mapping
        self.egress_custom_tbl_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdm_egress_custm_trggr_rul
        self.fdl_src_cnf_enr_lnk_tbl_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdl_src_cnf_enr_lnk
        self.fdp_dqa_rule_dtl_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdp_dqa_rule_dtl
        self.fdp_dqa_rule_ref_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdp_dqa_rule_ref
        self.fdl_cnf_enr_dqa_abc_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdl_cnf_enr_dqa_abc
        self.fdl_src_cnf_abc_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdl_src_cnf_abc
        self.fdl_email_notify_temp_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdl_email_notify_temp
        self.fdp_mask_col_dtl_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdp_mask_col_dtl
        self.fdl_src_trgt_mapping_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdl_src_trgt_mapping
        self.fdl_src_incrmnt_col_val_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdl_src_incrmnt_col_val
        self.fdp_mask_col_func_ref_full_path = self.prjct_nm + "." + self.audt_dtst_nm + "." + self.fdp_mask_col_func_ref
        self.err_tbl_lvl_full_path = self.prjct_nm + "." + self.enrich_dataset_nm + "." + self.err_tbl_lvl
        self.err_row_lvl_full_path = self.prjct_nm + "." + self.enrich_dataset_nm + "." + self.err_row_lvl
        self.sys_conf_dataset_list = list(self.sysConf.sourceDB.values())
        self.yarn_app_id = self.hiveContext.sparkContext.applicationId.replace('-', '_')
        self.runTimeParameters = self.projConf.runTimeParameters
        self.processId = self.getProcessId()
        print('self.sys_conf_dataset_list', self.sys_conf_dataset_list)

    from security import securityUtil
    securityUtil_instance = securityUtil

    # ---- ABC audit -------------------------------------------------------

    def abc_entry(self):
        """
        Inserts or updates job status in the processing ABC table.

        Returns:
            int: Return code indicating the result of the operation.
        """
        from google.cloud import bigquery
        import re
        client = bigquery.Client()
        return_code_2 = 0
        if self.error_code == 1:
            try:
                sql_3_1 = (
                    "insert into " + self.prcs_abc_full_path +
                    "(grp_prcs_nm,prcs_nm,seq_num,"
                    "job_stus,job_strt_ts,vald_rec_ind,job_end_ts,err_msg,yarn_app_id,process_id,job_linage_run_id) "
                    "values('" + self.prg_nm + "','" + self.prg_nm + "',"
                    "1,'" + self.job_status + "',current_datetime,'" + self.vald_rec_ind +
                    "',current_datetime,'" + self.error_message + "','" + self.yarn_app_id +
                    "','" + str(self.processId) + "','" + str(self.job_linage_run_id) + "')"
                )
                row_4_1 = client.query(sql_3_1).result()
            except AssertionError as error:
                return_code_2 = 5
                print(error)
        else:
            sql_3 = (
                "select max(job_strt_ts) mx from " + self.prcs_abc_full_path +
                " where grp_prcs_nm='" + self.grp_prcs_nm + "' and"
                " prcs_nm='" + self.prcs_nm + "' and seq_num=" + str(self.seq_num) +
                " and job_stus='inprgrs' and"
                " job_strt_ts=(select max(job_strt_ts) from " + self.prcs_abc_full_path +
                " where grp_prcs_nm='" + self.grp_prcs_nm + "' and"
                " prcs_nm='" + self.prcs_nm + "' and seq_num=" + str(self.seq_num) +
                " and vald_rec_ind='A')"
            )
            print(sql_3)
            df_3 = self.bq2df(sql_3, self.audt_dtst_nm)
            row_3_1 = client.query(sql_3).result()
            for row_3 in row_3_1:
                if row_3.mx is None:
                    try:
                        sql_4 = (
                            "insert into " + self.prcs_abc_full_path +
                            "(grp_prcs_nm,prcs_nm,seq_num,"
                            "job_stus,job_strt_ts,vald_rec_ind,yarn_app_id,process_id,job_linage_run_id) "
                            "values('" + self.grp_prcs_nm + "','" + self.prcs_nm + "'," +
                            str(self.seq_num) + ",'" + self.job_status +
                            "',current_datetime,'" + self.vald_rec_ind + "','" +
                            self.yarn_app_id + "','" + str(self.processId) +
                            "','" + str(self.job_linage_run_id) + "')"
                        )
                        row_4 = client.query(sql_4).result()
                    except AssertionError as error:
                        return_code_2 = 3
                        print(error)
                elif self.final_update == 'Y' and self.error_code != 4:
                    try:
                        self.error_message = re.sub(
                            "\n", " ", re.sub("'", " ", re.sub('"', ' ', str(self.error_message))))
                        sql_5 = (
                            "update " + self.prcs_abc_full_path +
                            " set job_end_ts=current_datetime,"
                            " job_stus='" + self.job_status + "',err_msg='" + self.error_message +
                            "',vald_rec_ind='" + self.vald_rec_ind +
                            "' where grp_prcs_nm='" + self.grp_prcs_nm +
                            "' and prcs_nm='" + self.prcs_nm +
                            "' and seq_num=" + str(self.seq_num) +
                            " and job_stus='inprgrs' and job_strt_ts='" + str(row_3.mx) + "'"
                        )
                        row_5 = client.query(sql_5).result()
                    except AssertionError as error:
                        return_code_2 = 5
                        print(error)
                elif self.final_update == 'Y' and self.error_code == 4:
                    try:
                        sql_7 = (
                            "insert into " + self.prcs_abc_full_path +
                            "(grp_prcs_nm,prcs_nm,seq_num,"
                            "job_stus,job_strt_ts,vald_rec_ind,job_end_ts,err_msg,yarn_app_id,process_id,job_linage_run_id) "
                            "values('" + self.grp_prcs_nm + "','" + self.prcs_nm + "'," +
                            str(self.seq_num) + ",'" + self.job_status +
                            "',current_datetime,'" + self.vald_rec_ind +
                            "',current_datetime,'" + self.error_message +
                            "','" + self.yarn_app_id + "','" + str(self.processId) +
                            "','" + str(self.job_linage_run_id) + "')"
                        )
                        row_7 = client.query(sql_7).result()
                    except AssertionError as error:
                        return_code_2 = 3
                        print(error)
                else:
                    print('already job is in running status')
                    return_code_2 = 4
        return return_code_2

    # ---- metadata validation ---------------------------------------------

    def mtdt_validation(self):
        """
        Validates metadata related to the processing tasks.

        Returns:
            int: Return code indicating the result of the validation process.
        """
        from google.cloud import bigquery
        import os
        client = bigquery.Client()
        return_code = 0
        sql_1 = (
            "select grp_prcs_nm,prcs_nm,prcs_typ,prcs_strt_dt,seq_num,ingstn_typ,ingstn_lnd_gcs,"
            "ingstn_stg_gcs,ingstn_arch_gcs,ingstn_jdbc_srvr_nm,ingstn_jdbc_srvr_port,"
            "ingstn_jdbc_usr_id,actv_flg,ingstn_extnl_storage_proj,extrnl_srvr_connct_flg,"
            "temp_pub_key_path,extrnl_srvr_typ,tenant_id,secret_id,secret_version,"
            "file_mvmnt_typ,jdbc_driver,mndrty_file_no_partial_prcs_flg,extrnl_prjct_ind,"
            "api_return_typ from " + self.prcs_mstr_full_path +
            " where prcs_nm='" + self.prg_nm + "' and actv_flg='Y'"
            " and case when coalesce(prcs_strt_dt,'9999-12-31')"
            " <= current_date then 'N' else 'Y' end = 'Y'"
        )
        print(sql_1)
        df = self.bq2df(sql_1, self.audt_dtst_nm)
        row = client.query(sql_1).result()
        if row.total_rows == 0:
            return_code = 1
            print('no results')
        else:
            if row.total_rows == 1:
                for r1 in row:
                    print(r1)
                    self.seq_num = r1.seq_num
                    self.grp_prcs_nm = r1.grp_prcs_nm
                    self.prcs_nm = r1.prcs_nm
                    # Apply parallel run key immediately after prcs_nm is set from DB
                    # so every subsequent abc_entry() call (inprgrs INSERT, final UPDATE)
                    # uses the same discriminated key, e.g. 'unified_pricing_process_gid_type1'.
                    if getattr(self, '_prcs_nm_parallel_key', None):
                        self.prcs_nm = f"{self.prcs_nm}_{self._prcs_nm_parallel_key}"
                        self.log.info(f"Parallel prcs_nm applied: {self.prcs_nm}")
                    self.job_status = 'inprgrs'
                    self.vald_rec_ind = 'A'
                    self.fdp_ingstn_typ = r1.ingstn_typ
                    self.fdp_prcs_typ = r1.prcs_typ
                    self.fdp_ingstn_lnd_gcs = r1.ingstn_lnd_gcs
                    self.fdp_ingstn_arch_gcs = r1.ingstn_arch_gcs
                    self.fdp_ingstn_extnl_storage_proj = r1.ingstn_extnl_storage_proj
                    self.fdp_ingstn_jdbc_srvr_nm = r1.ingstn_jdbc_srvr_nm
                    self.fdp_ingstn_jdbc_usr_id = r1.ingstn_jdbc_usr_id
                    self.fdp_extrnl_srvr_connct_flg = r1.extrnl_srvr_connct_flg
                    self.fdp_extrnl_srvr_typ = r1.extrnl_srvr_typ
                    self.fdp_tenant_id = r1.tenant_id
                    self.fdp_file_mvmnt_typ = r1.file_mvmnt_typ
                    self.fdp_api_return_typ = r1.api_return_typ.lower() if r1.api_return_typ is not None else None
                    self.fdp_temp_pub_key_path = r1.temp_pub_key_path
                    self.fdp_secret_id = r1.secret_id
                    self.fdp_secret_version = r1.secret_version
                    self.fdp_jdbc_driver = r1.jdbc_driver
                    self.fdp_mndrty_file_no_partial_prcs_flg = r1.mndrty_file_no_partial_prcs_flg
                    self.extrnl_prjct_ind = r1.extrnl_prjct_ind
                    if self.extrnl_prjct_ind not in ('Y', 'y'):
                        self.extrnl_prjct = []
                        self.extrnl_dtst = []
                    return_code = self.abc_entry()
                    if return_code == 0:
                        sql_2 = (
                            "select grp_prcs_nm,prcs_nm,col_refrn_nm,tbl_typ,mndtry_flg,"
                            "prjct_nm,dtst_nm,tbl_nm,actv_flg from " + self.prcs_chld_full_path +
                            " where grp_prcs_nm='" + r1.grp_prcs_nm + "'"
                            " and actv_flg='Y' and prcs_nm='" + r1.prcs_nm + "'"
                        )
                        df_1 = self.bq2df(sql_2, self.audt_dtst_nm)
                        row_1 = client.query(sql_2).result()
                        local_return_code = 0
                        col_refrn_nm_list = []
                        if row_1.total_rows == 0:
                            return_code = 2
                            print('child table is not having process name entry')
                        else:
                            self.mtdt_prjct_list.clear()
                            self.mtdt_dtst_list.clear()
                            self.mtdt_tbl_list.clear()
                            self.my_dict.clear()
                            for r2 in row_1:
                                if (r2.actv_flg is None or r2.col_refrn_nm is None
                                        or r2.dtst_nm is None or r2.prjct_nm is None
                                        or r2.tbl_nm is None):
                                    local_return_code = 6
                                else:
                                    if r2.actv_flg == 'Y' and local_return_code in (0, 2):
                                        self.col_refrn_nm = r2.col_refrn_nm
                                        self.tbl_typ = r2.tbl_typ
                                        self.mndtry_flg = r2.mndtry_flg
                                        self.mtdt_prjct_nm = r2.prjct_nm
                                        self.mtdt_dtst_nm = r2.dtst_nm
                                        self.mtdt_tbl_nm = r2.tbl_nm
                                        self.mtdt_prjct_list.append(self.mtdt_prjct_nm)
                                        self.mtdt_dtst_list.append(self.mtdt_dtst_nm)
                                        self.mtdt_tbl_list.append(self.mtdt_tbl_nm)
                                        dict_val = (self.mtdt_prjct_nm + "." +
                                                    self.mtdt_dtst_nm + "." +
                                                    self.mtdt_tbl_nm)
                                        self.my_dict[self.col_refrn_nm] = dict_val
                                        if (r2.col_refrn_nm in col_refrn_nm_list
                                                or r2.col_refrn_nm.find("_") > 0
                                                or r2.col_refrn_nm.find("-") > 0):
                                            local_return_code = 7
                                        else:
                                            col_refrn_nm_list.append(r2.col_refrn_nm)
                                            local_return_code = 2
                            if local_return_code == 2:
                                self.object_list()
                                for prjct_lt in self.mtdt_prjct_list:
                                    if prjct_lt != self.prjct_nm and prjct_lt not in self.extrnl_prjct:
                                        self.mtdt_prjct_err_list = prjct_lt + "," + self.mtdt_prjct_err_list
                                        self.mtdt_prjct_err_list = self.mtdt_prjct_err_list[:-1]
                                        return_code = 10
                                for dtst_lt in self.mtdt_dtst_list:
                                    if (dtst_lt not in self.sys_conf_dataset_list
                                            and dtst_lt != self.prjct_nm
                                            and dtst_lt not in self.extrnl_dtst):
                                        self.mtdt_dtst_err_list = dtst_lt + "," + self.mtdt_dtst_err_list
                                        self.mtdt_dtst_err_list = self.mtdt_dtst_err_list[:-1]
                                        return_code = 10
                                for tbl_lt in self.mtdt_tbl_list:
                                    if tbl_lt not in self.tbl_list and self.extrnl_prjct_ind not in ('Y', 'y'):
                                        self.mtdt_tbl_err_list = tbl_lt + "," + self.mtdt_tbl_err_list
                                        self.mtdt_tbl_err_list = self.mtdt_tbl_err_list[:-1]
                                        return_code = 10
                                if return_code == 10:
                                    if self.mtdt_prjct_err_list != '':
                                        self.error_message_temp = "Invalid Project :" + self.mtdt_prjct_err_list + " "
                                    if self.mtdt_dtst_err_list != '':
                                        self.error_message_temp = self.error_message_temp + "Invalid Dataset : " + self.mtdt_dtst_err_list + " "
                                    if self.mtdt_tbl_err_list != '':
                                        self.error_message_temp = self.error_message_temp + "Invalid Tables : " + self.mtdt_tbl_err_list + " "
                                else:
                                    if self.env in ('dev', 'Dev') and self.tenantName not in ('fdm', 'fdl'):
                                        return_code = self.code_scan()
                                    else:
                                        print("you are not in dev, so scanning ignore")
                            elif local_return_code == 0:
                                return_code = 9
                            else:
                                return_code = local_return_code
            else:
                return_code = 8
                print(f'Master table has multiple entries for the process {self.prg_nm}')
        print(return_code)
        return return_code

    def err_message(self, err_code):
        """
        Handles error messages based on the provided error code.

        Args:
            err_code (int): The error code to process.
        """
        from google.cloud import bigquery
        client = bigquery.Client()
        sql_8 = ("select err_cd,err_desc,def_nm from " + self.err_cd_tbl_full_path +
                 " where err_cd=" + str(err_code))
        r3 = client.query(sql_8).result()
        self.error_code = err_code
        for r in r3:
            print(r.err_desc)
            self.error_message = r.err_desc
            print(r.def_nm)
        if err_code == 4:
            self.vald_rec_ind = 'I'
        elif err_code == 99:
            self.vald_rec_ind = 'A'
            self.error_message = self.return_from_main
        elif err_code == 10:
            self.vald_rec_ind = 'A'
            self.error_message = self.error_message_temp
        elif err_code == 11:
            self.vald_rec_ind = 'A'
            self.error_message = self.error_message_scan_temp
        else:
            self.vald_rec_ind = 'A'
        self.final_update = 'Y'
        self.job_status = 'Abend'
        print(self.job_status)
        print(self.error_message)
        print(self.vald_rec_ind)
        return_code = self.abc_entry()
        if return_code == 5:
            print('update ABC table process failed')
        else:
            self.jobTracker.insert("ABC Update", "start", "abc_entry() process failed")
        self.jobTracker.insert(r.def_nm, "complete", r.err_desc)

    def object_list(self):
        """
        Retrieves a list of tables from the datasets in the system configuration.
        """
        for dtst_lt in self.sys_conf_dataset_list:
            from google.cloud import bigquery
            client1 = bigquery.Client()
            if dtst_lt != self.prjct_nm:
                sql_11 = ("select table_name from " + self.prjct_nm + "." +
                          dtst_lt + ".INFORMATION_SCHEMA.TABLES")
                result_obj = client1.query(sql_11).result()
                for r_obj in result_obj:
                    self.tbl_list.append(r_obj.table_name)

    def code_scan(self):
        """
        Scans the work script for hardcoded project, dataset, and table names (dev only).

        Returns:
            int: 11 if hardcoded values are found, else 0.
        """
        import os
        import subprocess
        import tempfile
        import zipfile
        import codecs
        import shutil
        temp_prgm_nm = self.prg_nm + '.py'
        print(temp_prgm_nm)
        if os.path.exists('works.zip'):
            zip_path = os.path.abspath("works.zip")
            with zipfile.ZipFile(zip_path) as zip_file:
                for member in zip_file.namelist():
                    filenamevin = os.path.basename(member)
                    if filenamevin == temp_prgm_nm:
                        source1 = zip_file.open(member)
                        for line in source1:
                            print(line.decode())
                            temp = tempfile.NamedTemporaryFile(suffix='hardcode', prefix='scan')
                            start_flg = 'N'
                            if line.decode().lstrip().startswith('class'):
                                start_flg = 'Y'
                            if line.decode().lstrip().startswith('def processing(sysConfName'):
                                start_flg = 'N'
                            if start_flg == 'Y':
                                if line.decode().lstrip().startswith('#') or line.decode().lstrip().startswith('class'):
                                    pass
                                else:
                                    temp.write(line)
        else:
            prgm_path = os.path.abspath(temp_prgm_nm)
            temp = tempfile.NamedTemporaryFile(suffix='hardcode', prefix='scan')
            start_flg = 'N'
            with open(prgm_path, 'r') as codefile:
                for line in codefile.readlines():
                    if line.lstrip().startswith('class'):
                        start_flg = 'Y'
                    if line.lstrip().startswith('def processing(sysConfName'):
                        start_flg = 'N'
                    if start_flg == 'Y':
                        if line.lstrip().startswith('#') or line.lstrip().startswith('class'):
                            pass
                        else:
                            temp.write(line.encode())
        dataset_hardcoded = ''
        table_hardcoded = ''
        project_hardcoded = ''
        local_scan_return_code = 0
        temp.seek(0)
        file1 = temp.read().decode()
        if self.prjct_nm in file1:
            project_hardcoded = self.prjct_nm
            local_scan_return_code = 11
        for srch_dataset in self.sys_conf_dataset_list:
            if srch_dataset in file1 and srch_dataset != self.prjct_nm:
                dataset_hardcoded = srch_dataset + "," + dataset_hardcoded
                local_scan_return_code = 11
        dataset_hardcoded = dataset_hardcoded[:-1]
        for srch_table in self.tbl_list:
            if srch_table in file1:
                table_hardcoded = srch_table + "," + table_hardcoded
                local_scan_return_code = 11
        table_hardcoded = table_hardcoded[:-1]
        temp.close()
        if local_scan_return_code == 11:
            if project_hardcoded != '':
                self.error_message_scan_temp = "Project hardcoded :" + project_hardcoded + " "
            if dataset_hardcoded != '':
                self.error_message_scan_temp = self.error_message_scan_temp + "Dataset Hardcoded :" + dataset_hardcoded + " "
            if table_hardcoded != '':
                self.error_message_scan_temp = self.error_message_scan_temp + "Table Hardcoded :" + table_hardcoded + " "
        return local_scan_return_code

    # ---- BQ table utilities ----------------------------------------------

    def ddl_extr_from_sys_tbl(self, tbl_full_path):
        """
        Extracts DDL information from a specified table via INFORMATION_SCHEMA.

        Args:
            tbl_full_path (str): 'project.dataset.table'

        Returns:
            dict: Column info keyed by ordinal_position.
        """
        from google.cloud import bigquery
        client = bigquery.Client()
        tbl_dict = {}
        prj_nm = tbl_full_path.split(".")[0]
        dt_nme = tbl_full_path.split(".")[1]
        tbl_nme = tbl_full_path.split(".")[2]
        sql_88 = (
            "select column_name,data_type,ordinal_position from " +
            prj_nm + "." + dt_nme +
            ".INFORMATION_SCHEMA.COLUMNS where table_name='" + tbl_nme +
            "' order by ordinal_position asc"
        )
        rs_sql_88 = client.query(sql_88).result()
        for rs in rs_sql_88:
            tbl_dict[rs.ordinal_position] = dict(rs.items())
        return tbl_dict

    def tbl_existence_chk(self, tbl_full_path):
        """
        Checks whether a specified table exists.

        Args:
            tbl_full_path (str): 'project.dataset.table'

        Returns:
            str: 'success' if found, 'Table not found' otherwise.
        """
        from google.cloud import bigquery
        client = bigquery.Client()
        if tbl_full_path is None:
            tbl_full_path = ''
        return_message = 'success'
        prjct_dtst = tbl_full_path.split(".")[0] + "." + tbl_full_path.split(".")[1]
        tbl_nm = tbl_full_path.split(".")[2]
        sql_1 = ("select table_name from " + prjct_dtst +
                 ".INFORMATION_SCHEMA.TABLES WHERE table_name='" + tbl_nm + "'")
        rs_sql_1 = client.query(sql_1).result()
        if rs_sql_1.total_rows == 0:
            return_message = "Table not found"
        return return_message

    def tbl_comparison_chk(self, src_tbl_full_path, trgt_tbl_full_path, num_of_cols):
        """
        Compares column names and data types between two tables.

        Args:
            src_tbl_full_path (str): Full path of source table.
            trgt_tbl_full_path (str): Full path of target table.
            num_of_cols (int): Expected number of matching columns.

        Returns:
            str: 'success' or mismatch message.
        """
        from google.cloud import bigquery
        client = bigquery.Client()
        return_message = 'success'
        src_prjct_dtst = src_tbl_full_path.split(".")[0] + "." + src_tbl_full_path.split(".")[1]
        src_tbl_nm = src_tbl_full_path.split(".")[2]
        trgt_prjct_dtst = trgt_tbl_full_path.split(".")[0] + "." + trgt_tbl_full_path.split(".")[1]
        trgt_tbl_nm = trgt_tbl_full_path.split(".")[2]
        sql_2 = (
            "select count(*) col_cnt from " + src_prjct_dtst +
            ".INFORMATION_SCHEMA.COLUMNS a inner join " + trgt_prjct_dtst +
            ".INFORMATION_SCHEMA.COLUMNS b"
            " on a.column_name=b.column_name and a.data_type=b.data_type"
            " where a.table_name='" + src_tbl_nm + "' and b.table_name='" + trgt_tbl_nm + "'"
        )
        rs_sql_2 = client.query(sql_2).result()
        if rs_sql_2.total_rows == 0:
            return_message = "Source and Target table columns/datatype are not matching"
        else:
            for rs in rs_sql_2:
                if rs.col_cnt != num_of_cols:
                    return_message = "Source and Target table columns/datatype are not matching"
        return return_message

    def table_metadata_extract(self, tbl_full_path):
        """
        Extracts metadata for a specified table from __TABLES__.

        Args:
            tbl_full_path (str): 'project.dataset.table'

        Returns:
            dict: Metadata for the table.
        """
        from google.cloud import bigquery
        client = bigquery.Client()
        mtdt_dict = {}
        tbl_prjct_dtst = tbl_full_path.split(".")[0] + "." + tbl_full_path.split(".")[1]
        tbl_nm = tbl_full_path.split(".")[2]
        sql_1 = ("select * from " + tbl_prjct_dtst + ".__TABLES__ where table_id='" + tbl_nm + "'")
        rs_sql_1 = client.query(sql_1).result()
        for rs in rs_sql_1:
            mtdt_dict = dict(rs.items())
        return mtdt_dict

    def col_validation_in_metadata(self, tbl_full_path, column_name):
        """
        Validates if a column exists in the table metadata.

        Args:
            tbl_full_path (str): Full table path.
            column_name (str): Column to validate.

        Returns:
            str: Data type if column exists, 'Failed' otherwise.
        """
        tbl_dict = self.ddl_extr_from_sys_tbl(tbl_full_path)
        i = 1
        j = len(tbl_dict)
        return_message = 'Failed'
        while i <= j:
            if tbl_dict[i]['column_name'] == column_name:
                return_message = tbl_dict[i]['data_type']
            i += 1
        return return_message

    def delete_table_function(self, tbl_full_path):
        """
        Deletes all records from a specified table.

        Args:
            tbl_full_path (str): 'project.dataset.table'
        """
        from google.cloud import bigquery
        client = bigquery.Client()
        sql_1 = "delete from " + tbl_full_path + " where 1=1"
        client.query(sql_1).result()

    def agg_amount(self, table, col):
        """
        Calculates the aggregated SUM of a column.

        Args:
            table (str): Full table path.
            col (str): Column name.

        Returns:
            float: Rounded sum.
        """
        from google.cloud import bigquery
        agg_c = bigquery.Client()
        agg_amt = None
        agg_col_qry = "select round(sum(" + col + "),2) as agg_col from " + table
        agg_col_rs = agg_c.query(agg_col_qry).result()
        for rs in agg_col_rs:
            agg_amt = rs.agg_col
        return agg_amt

    # ---- process lifecycle -----------------------------------------------

    def getProcessId(self, prg_nm=''):
        """
        Generates a unique process ID based on the current epoch time.

        Returns:
            str: The generated process ID.
        """
        import time
        self.processID = str(time.time()).split('.')[0]
        print("processId=", self.processID)
        return self.processID

    def sendEmail(self, email_type):
        """
        Sends an email notification based on job status.

        Args:
            email_type (str): Email type identifier.
        """
        sql_email = (
            "select * from " + self.prcs_abc_full_path +
            " where grp_prcs_nm='" + self.grp_prcs_nm +
            "' and prcs_nm='" + self.prcs_nm +
            "' and process_id='" + self.processId +
            "' and job_strt_ts=(select max(job_strt_ts) from " + self.prcs_abc_full_path +
            " where grp_prcs_nm='" + self.grp_prcs_nm +
            "' and prcs_nm='" + self.prcs_nm +
            "' and process_id='" + self.processId + "')"
        )
        print(sql_email)
        df_email = self.bq2df(sql_email, self.staging_dataset_nm)
        process_id = df_email.first()['process_id']
        job_status = df_email.first()['job_stus']
        program_name = df_email.first()['prcs_nm']
        err_msg = df_email.first()['err_msg']
        job_start = df_email.first()['job_strt_ts']
        job_end = df_email.first()['job_end_ts']
        yarn_app_id = df_email.first()['yarn_app_id']
        self.log.info("job_status:%s" % job_status)
        self.log.info("program_name:%s" % program_name)
        self.log.info("err_msg:%s" % err_msg)
        self.log.info("job_start:%s" % job_start)
        self.log.info("job_end:%s" % job_end)
        self.log.info("process_id:%s" % process_id)
        self.email.email_send(self.projConf, yarn_app_id, job_status, program_name,
                              err_msg, job_start, job_end, email_type)

    def getInformationSchema(self):
        """
        Pulls the information schema for the ingestion table.

        Returns:
            list: Collected schema rows.
        """
        inputTBRaw = self.projConf.sql["inputTBRaw"]
        dataset = self.projConf.sql["inputDataSet"]
        schema = inputTBRaw.split('.')
        QUERY = ("select column_name, data_type from " + schema[0] +
                 ".INFORMATION_SCHEMA.COLUMNS where table_name = '" + schema[1] + "'")
        return self.bq2df(QUERY, dataset).collect()

    def processing(self):
        """
        Main processing workflow: metadata validation → processData → ABC update.
        Raises Exception on failure to fail the Airflow task.
        """
        result_1 = -1
        self.return_from_main = None
        with FDPSessionManager(self.sysConfName, self.projConfName, self.tenantName,
                               self.env, self.projConf.projString_sc["fdpProjectName"]) as bqClient:
            result_1 = self.mtdt_validation()
            self.log.info('return_1')
            self.log.info(result_1)
            if result_1 == 0:
                self.return_from_main = self.processData(self.my_dict)
                if self.return_from_main == 'success':
                    self.final_update = 'Y'
                    self.job_status = 'Completed'
                    self.error_message = 'NA'
                    self.vald_rec_ind = 'A'
                    return_code = self.abc_entry()
                    if return_code == 5:
                        self.log.error('update ABC table process failed')
                else:
                    self.err_message(99)
            else:
                self.err_message(result_1)
        if result_1 != 0 or self.return_from_main != 'success':
            print("Raise Exception to fail Airflow Task ------->>>>>>", self.error_message)
            raise Exception(self.error_message)

    def processing_with_parallel_support(self, parallel_run_key=None):
        """
        Parallel-safe variant of processing() for concurrent transaction types.

        Behaviour vs. standard processing():
        - Metadata lookup uses the same prcs_nm key (no metadata duplication needed).
        - ABC audit rows are written with a discriminated key:
              prcs_nm  →  prcs_nm + '_' + parallel_run_key
          e.g. 'unified_pricing_insert_query_type1'
          This isolates each parallel run's tracking row and avoids race conditions
          on the shared (grp_prcs_nm, prcs_nm, seq_num) composite key.

        Args:
            parallel_run_key: Appended to prcs_nm for ABC tracking isolation.
                              Typically the sub_process value (e.g. 'type1', 'type2').
                              Defaults to yarn_app_id suffix when None.
        """
        result_1 = -1
        self.return_from_main = None
        with FDPSessionManager(self.sysConfName, self.projConfName, self.tenantName,
                               self.env, self.projConf.projString_sc["fdpProjectName"]) as bqClient:
            # Store the parallel key as an instance attribute so mtdt_validation
            # can apply it right after self.prcs_nm is populated from the DB —
            # before any abc_entry() call, ensuring all audit rows use the same key.
            if parallel_run_key:
                self._prcs_nm_parallel_key = str(parallel_run_key).replace("-", "_").lower()
                self.log.info(f"Parallel run key stored: {self._prcs_nm_parallel_key}")
            else:
                self._prcs_nm_parallel_key = self.yarn_app_id[-8:]
                self.log.info(f"No parallel_run_key supplied — using yarn suffix: {self._prcs_nm_parallel_key}")

            result_1 = self.mtdt_validation()
            self.log.info(f"parallel_support mtdt_validation result: {result_1}")

            if result_1 == 0:
                self.return_from_main = self.processData(self.my_dict)
                if self.return_from_main == 'success':
                    self.final_update = 'Y'
                    self.job_status = 'Completed'
                    self.error_message = 'NA'
                    self.vald_rec_ind = 'A'
                    return_code = self.abc_entry()
                    if return_code == 5:
                        self.log.error(f'update ABC table process failed (parallel run: {self.prcs_nm})')
                else:
                    self.err_message(99)
            else:
                self.err_message(result_1)

        if result_1 != 0 or self.return_from_main != 'success':
            print("Raise Exception to fail Airflow Task (parallel run) ------->>>>>>",
                  self.error_message)
            raise Exception(self.error_message)
