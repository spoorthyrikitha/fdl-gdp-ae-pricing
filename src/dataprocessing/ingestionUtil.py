#!/usr/bin/env python
# coding: utf-8

# In[ ]:


#!/usr/bin/env python
# coding: utf-8

# In[ ]:


#!/usr/bin/env python
# coding: utf-8

# In[ ]:


import io
import os  # optional, if using .env file
# from dotenv import load_dotenv  # optional, if using .env file
import subprocess
import re
import traceback
from google.cloud import bigquery,storage


# cmd='curl "https://download.open.fda.gov/Comprehensive_NDC_SPL_Data_Elements_File.zip" | zcat | gsutil cp - gs://fdm-data-pss-dev/landing/in/business_artifacts/Comprehensive_NDC_SPL_Data_Elements_File.csv'
import os, glob
def copy_local_directory_to_gcs(local_path, bucket, gcs_path):

    """
    Recursively copy a directory of files to Google Cloud Storage (GCS).

    Args:
        local_path (str): Local directory path to copy.
        bucket (google.cloud.storage.Bucket): GCS bucket object.
        gcs_path (str): Target path in GCS where files will be copied.
    """
 
    assert os.path.isdir(local_path)
    for local_file in glob.glob(local_path + '/**'):
        if not os.path.isfile(local_file):
            continue        
        remote_path = os.path.join(gcs_path, local_file[1 + len(local_path) :])
        blob = bucket.blob(remote_path)
        blob.upload_from_filename(local_file)
    
        
        
        
def copy_from_gcs_to_local(src_gcs_file_path):
    """
    Download a file from GCS to a local temporary directory.

    Args:
        src_gcs_file_path (str): GCS path of the source file.
    """
    from datetime import datetime
    
#     destination_file_name='/tmp/tempfile_'+str(datetime.now()).split('.')[1]
    file_name=None
#     print(src_gcs_file_path)
    client=storage.Client()
    bucket_name_src_file,bold_name_src_file=src_gcs_file_path.replace('gs://','').split('/',1)
#     print(bold_name_src_file.split('/')[1])
    destination_file_name='/tmp/'+str(bold_name_src_file).split('/')[1]
    bucket_src_file=client.bucket(bucket_name_src_file)
    blob_src_file=bucket_src_file.blob(bold_name_src_file)
    local_filename=bold_name_src_file.split('/')[len(bold_name_src_file.split('/'))-1]
#     file_contents=blob_src_file.download_as_bytes()
    blob_src_file.download_to_filename(destination_file_name)
    


def bash_execution(cmd):
    """
    Execute a bash command and return the output.

    Args:
        cmd (str): The command to execute.

    Returns:
        str: Status message indicating success or failure.
    """
    return_message=''
    try:
        shell_output = subprocess.run(cmd, shell=True, check=True, universal_newlines=True,
                  capture_output=True)
    except subprocess.CalledProcessError as e:
        raise ValueError(f'shell commands failed \nError output {e.stderr}') from e
    if shell_output.returncode==0:
        return_message='success'
    else:
        return_message=shell_output.stdout
    return return_message # return code 0 is success

def copy_from_gcs_to_local_bulk_load(azure_bulk_load_gcs_path,azure_bulk_load_local_path):
    """
    Download all files from a specified GCS path to a local directory.

    Args:
        azure_bulk_load_gcs_path (str): GCS path to download files from.
        azure_bulk_load_local_path (str): Local path to save downloaded files.

    Returns:
        str: Status message indicating success or failure.
    """
    return_message='success'
    storage_client = storage.Client()
    try:
        bucket_name=''
        folder_path=''
        bucket_name,folder_path=azure_bulk_load_gcs_path.replace('gs://','').split('/',1)
        
        bucket = storage_client.bucket(bucket_name)
        blobs = bucket.list_blobs(prefix=folder_path[:-1]) # List all files under the specified folder
        
        for blob in blobs:
            print(blob.name)
            if not blob.name.endswith('/') and not blob.name.split('/')[len(blob.name.split('/'))-1]=='_SUCCESS': # Exclude folders
                file_path = azure_bulk_load_local_path+blob.name.split('/')[len(blob.name.split('/'))-1]
                blob.download_to_filename(file_path)
        
    except:
        return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        print(return_message)
    return return_message

def execute_azcopy_bulk_load(self,azure_bulk_load_local_path,azure_full_path,azure_bulk_load_gcs_path):
    """
    Execute the azcopy command to transfer files from a local path to Azure Blob Storage.

    Args:
        azure_bulk_load_local_path (str): Local path of files to upload.
        azure_full_path (str): Azure Blob Storage path to upload files to.
        azure_bulk_load_gcs_path (str): GCS path to download files from.

    Returns:
        str: Status message indicating success or failure.
    """
    cmd=''
    return_message='success'
    from security import securityUtil
    securityUtil_instance = securityUtil
    #return_message=bash_execution('cd /tmp/ && wget -O azcopy_v10.tar.gz https://aka.ms/downloadazcopy-v10-linux && tar -xf azcopy_v10.tar.gz --strip-components=1')
    if return_message=='success':
        return_message,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
        if return_message=='success':
            if self.non_private_entry_key!='' :
                try:
                    azcopy_path='/tmp/azcopy'
                    os.environ['PATH']=f"{azcopy_path}:{os.environ['PATH']}"
                    os.environ['AZCOPY_LOG_LOCATION']='/tmp'
                    os.environ['AZCOPY_JOB_PLAN_LOCATION']='/tmp'
                    os.environ['AZCOPY_CONCURRENCY_VALUE']='64'
                    os.environ['AZCOPY_CHUNK_SIZE']='10MB'
                    os.environ['AZCOPY_BUFFER_GB']='50'
                    print(os.environ['AZCOPY_JOB_PLAN_LOCATION'])               
                    print(os.environ['PATH'])
                    return_message=copy_from_gcs_to_local_bulk_load(azure_bulk_load_gcs_path,azure_bulk_load_local_path)
                    if return_message=='success':
                        cmd='''
                        export AZCOPY_AUTO_LOGIN_TYPE='SPN' 
                        export AZCOPY_SPA_APPLICATION_ID={0} 
                        export AZCOPY_SPA_CLIENT_SECRET={1} 
                        export AZCOPY_TENANT_ID={2}
                        /tmp/azcopy copy "{3}" {4}
                        '''.format(self.fdp_ingstn_jdbc_usr_id,self.non_private_entry_key,self.fdp_tenant_id,azure_bulk_load_local_path+'*',azure_full_path)
                        return_message=bash_execution(cmd)
                except:
                    return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                    print(return_message)
    return return_message


def execute_azcopy(self,src_gcs_file_path,dfs_end):
    """
    Executes the azcopy command to transfer files from Google Cloud Storage (GCS) to Azure Blob Storage.

    Args:
        src_gcs_file_path (str): GCS path of the source file.
        dfs_end (str): Destination path in Azure Blob Storage.

    Returns:
        str: Status message indicating success or failure.
    """
    from security import securityUtil
    securityUtil_instance = securityUtil
    cmd=''
    file_contents=None
    return_message='success'
    #return_message=bash_execution('cd /tmp/ && wget -O azcopy_v10.tar.gz https://aka.ms/downloadazcopy-v10-linux && tar -xf azcopy_v10.tar.gz --strip-components=1')
    if return_message=='success':
        return_message,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)

    if return_message=='success':
        if self.non_private_entry_key!='' :
            print(os.environ['PATH'])
            try:
                azcopy_path='/tmp/azcopy'
                os.environ['PATH']=f"{azcopy_path}:{os.environ['PATH']}"
                os.environ['AZCOPY_LOG_LOCATION']='/tmp'
                os.environ['AZCOPY_JOB_PLAN_LOCATION']='/tmp'
                os.environ['AZCOPY_CONCURRENCY_VALUE']='20'
                os.environ['AZCOPY_CHUNK_SIZE']='10MB'
                os.environ['AZCOPY_BUFFER_GB']='1'
                print(os.environ['AZCOPY_JOB_PLAN_LOCATION'])               
                print(os.environ['PATH'])
                if self.fdp_prcs_typ.lower()=='egress':
                    local_file_name=''
                    gcs_bucket_with_file=''
                    gcs_bucket_with_file=src_gcs_file_path
                    client=storage.Client()
                    bucket_name,blob_name=gcs_bucket_with_file.replace('gs://','').split('/',1)
                    bucket_src_file=client.bucket(bucket_name)
                    blob=bucket_src_file.blob(blob_name)
                    local_file_name=blob_name.split('/')[len(blob_name.split('/'))-1]
                    file_contents=copy_from_gcs_to_local(src_gcs_file_path) #/snap/bin/gsutil -m cp {3} /tmp/{4} #/tmp/azcopy copy {6} {5}
                    cmd='''
                        export AZCOPY_AUTO_LOGIN_TYPE='SPN' 
                        export AZCOPY_SPA_APPLICATION_ID={0} 
                        export AZCOPY_SPA_CLIENT_SECRET={1} 
                        export AZCOPY_TENANT_ID={2}
                        /tmp/azcopy copy "/tmp/{4}" {5}
                        '''.format(self.fdp_ingstn_jdbc_usr_id,self.non_private_entry_key,self.fdp_tenant_id,gcs_bucket_with_file,local_file_name,dfs_end,file_contents)
                    return_message=bash_execution(cmd)
                    print(return_message)
                if self.fdp_prcs_typ.lower()=='ingestion':
                    cmd='''
                        export AZCOPY_AUTO_LOGIN_TYPE='SPN' 
                        export AZCOPY_SPA_APPLICATION_ID={0}
                        export AZCOPY_SPA_CLIENT_SECRET={1}
                        export AZCOPY_TENANT_ID={2}
                        mkdir -p /tmp/{4}/ 
                        /tmp/azcopy cp {5}/* /tmp/{4}/'''.format(self.fdp_ingstn_jdbc_usr_id,self.non_private_entry_key,self.fdp_tenant_id,self.fdp_ingstn_lnd_gcs,self.prcs_nm,dfs_end)
                    # executing bash to do azcopy to local 
                    return_message=bash_execution(cmd)
                    # copying local to GCS
                    storage_client = storage.Client()
                    bucket = self.fdp_ingstn_lnd_gcs.split("/")[2]
                    gcs_bucket = storage_client.bucket(bucket)
                    local_path='''/tmp/{}'''.format(self.prcs_nm)
                    if self.fdp_ingstn_lnd_gcs[len(self.fdp_ingstn_lnd_gcs)-1] != '/':
                        self.fdp_ingstn_lnd_gcs=self.fdp_ingstn_lnd_gcs+'/'
                    gcs_path='/'.join(self.fdp_ingstn_lnd_gcs.split('/')[3:-1])+'/'
                    copy_local_directory_to_gcs(local_path, gcs_bucket, gcs_path)
                    
            except:
                return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                print(return_message)   


    return return_message


def execute_http(self,gs_path):
    """
    Executes an HTTP request to download a file from a specified GCS path.

    Args:
        gs_path (str): GCS path of the file to download.

    Returns:
        str: Status message indicating success or failure.
    """
    return_message='success'
    file_name=''
    file_name_withex=''
    file_name_withex=gs_path.split('/')[-1]
    file_name=gs_path.split('/')[-1].split('.')[-2]
    try:
        cmd='''mkdir /tmp/{1};
        curl {0} | zcat >> /tmp/{1}/{2}'''.format(self.fdp_ingstn_jdbc_srvr_nm,file_name,file_name_withex)

        return_message=bash_execution(cmd)
        if return_message=='success':
            storage_client = storage.Client()
            bucket = gs_path.split("/")[2]
            gcs_bucket = storage_client.bucket(bucket)
            local_path='''/tmp/{}'''.format(file_name)
            if self.fdp_ingstn_lnd_gcs[len(self.fdp_ingstn_lnd_gcs)-1] != '/':
                self.fdp_ingstn_lnd_gcs=self.fdp_ingstn_lnd_gcs+'/'
            gcs_path='/'.join(self.fdp_ingstn_lnd_gcs.split('/')[3:-1])+'/'
            copy_local_directory_to_gcs(local_path, gcs_bucket, gcs_path)
    except:
        return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        print(return_message) 
    return return_message


def tbl_ingstn_sql_preparation(self,src_tbl_full_path,trgt_tbl_path):
    """
    Prepares the SQL string for table ingestion based on source and target table paths.

    Args:
        src_tbl_full_path (str): Full path of the source table.
        trgt_tbl_path (str): Full path of the target table.

    Returns:
        str: SQL string for ingestion.
    """
    src_tbl_dict=self.ddl_extr_from_sys_tbl(src_tbl_full_path)
    sel_sql_string=''
    i=1
    j=len(src_tbl_dict)
    while i <= j:
        # encryption is required on any of the columns
        if (trgt_tbl_path in self.encrypt_col_dict): # trgt_tbl_path is the full path of target table
            # a given column needs encryption
            if src_tbl_dict[i]['column_name'] in self.encrypt_col_dict[trgt_tbl_path]:
                sel_sql_string = sel_sql_string + self.encrypt_col_dict[trgt_tbl_path][src_tbl_dict[i]['column_name']] + ","
            # a given column does not need encryption
            else:
                sel_sql_string = sel_sql_string + "cast(" + src_tbl_dict[i]['column_name'] + " as string),"
        # no encryption is required on any of the columns
        else:
            sel_sql_string=sel_sql_string+"cast("+src_tbl_dict[i]['column_name']+" as string),"
        i=i+1
    return sel_sql_string

def tbl_to_tbl_ingstn_process(self):
    """
    Processes the ingestion of data from one table to another.

    Returns:
        str: Status message indicating success or failure.
    """
    from datetime import datetime
    from google.cloud import bigquery
    client=bigquery.Client()
    from commonUtil import commonUtil
    return_message='success'
    i=0
    j=len(self.ingstn_dict)
    while i < j:
        total_src_rec_cnt=0
        total_trgt_rec_cnt=0
        job_strt_ts=datetime.now()
        status=''
        err_msg=''
        trgt_tbl_path = self.ingstn_dict[i]['prjct_nm'] + '.' + self.ingstn_dict[i]['dtst_nm'] + '.' + self.ingstn_dict[i]['tbl_nm']
        sel_sql_string=tbl_ingstn_sql_preparation(self,self.ingstn_dict[i]['src_tbl_full_path'],trgt_tbl_path)
#            print('tbl_to_tbl_ingstn_process')
#            print(self.ingstn_dict[i]['prjct_nm'],self.ingstn_dict[i]['dtst_nm'],self.ingstn_dict[i]['tbl_nm'])
        commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
        self.md5_string= commonUtil_class.Md5_string_formation(self.ingstn_dict[i]['prjct_nm'],self.ingstn_dict[i]['dtst_nm'],self.ingstn_dict[i]['tbl_nm'],self.ingstn_dict[i]['num_of_columns'],self.ingstn_dict[i]['md5_col_exclusion'],self.ingstn_dict[i]['md5_col_inclusive'])
        
        print("self.ingstn_dict[i]",self.ingstn_dict[i])
        print(self.md5_string)
#            self.Md5_string_formation(self.ingstn_dict[i]['src_tbl_full_path'].split(".")[0],self.ingstn_dict[i]['src_tbl_full_path'].split(".")[1],self.ingstn_dict[i]['src_tbl_full_path'].split(".")[2],self.ingstn_dict[i]['num_of_columns'],self.ingstn_dict[i]['md5_col_exclusion'],self.ingstn_dict[i]['md5_col_inclusive'])
#             print(self.md5_string)
#             df = self.hiveContext.read               .format('bigquery')               .option('table',self.ingstn_dict[i]['src_tbl_full_path']).option("viewsEnabled", "true").option('materializationDataset', self.sysConf.sourceDB["sourceBigQueryStageSchema"])               .load()
        df = self.hiveContext.read.format('bigquery').option('table',self.ingstn_dict[i]['src_tbl_full_path']).option("viewsEnabled", "true").option('materializationDataset',self.sysConf.sourceDB["sourceBigQueryStageSchema"]).option('materializationProject',f"anbc-pss-{self.sysConf.env['env']}").load()
#             df.show(20)
        df.printSchema()
        df2=df.registerTempTable("src_tbl")
        token_id=''
        connct_key=''
        lnd_rec_insrt_ts=''
        token_id=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
        connct_key=token_id
        lnd_rec_insrt_ts=str(job_strt_ts)
#             print(connct_key)
#             print(lnd_rec_insrt_ts)
        df2_sql=''
        df2_sql="select *,"+self.md5_string+" from (select "+sel_sql_string+"'"+connct_key+"' connct_key,'"+lnd_rec_insrt_ts+"' lnd_rec_insrt_ts from src_tbl) A"
#            print(df2_sql)
        df_final=self.hiveContext.sql(df2_sql)
#             df_final.show(20)
#             df_final.printSchema()
        total_src_rec_cnt=int(df_final.count())

        df_final.write.mode('append').format('bigquery').save(self.my_dict[self.ingstn_dict[i]['col_refrn_nm']])
        trgt_cnt_chk_sql="select count(*) rec_cnt from "+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+             " where connct_key='"+connct_key+"'"
        rs_trgt_cnt_chk_sql=client.query(trgt_cnt_chk_sql).result()
        if rs_trgt_cnt_chk_sql.total_rows == 1:
            for rs in rs_trgt_cnt_chk_sql:
                total_trgt_rec_cnt=rs.rec_cnt
        if total_trgt_rec_cnt==total_src_rec_cnt:
            status='completed'
            err_msg='NA'
        else:
            status='Abend'
            err_msg='Record count between source and Target tables are not matching'
        err_rec_sql="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"','"+self.ingstn_dict[i]['src_tbl_full_path']+"',null,"+str(total_src_rec_cnt)+","+str(total_trgt_rec_cnt)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_ts)+"' as datetime),current_datetime,current_datetime,current_datetime)"
        rs_err_rec_sql=client.query(err_rec_sql).result()
        i=i+1
    return_message=final_ingstn_job_status_update(self)
    return return_message



def get_file_from_gcs(self):
        """
    Retrieves files from Google Cloud Storage (GCS) based on specified patterns and processes them.

    Returns:
        str: Status message indicating success or failure.
        """
        from google.cloud import storage
        from datetime import datetime
        from io import BytesIO, StringIO
        import subprocess
        import pysftp
        import os
        from security import securityUtil
        securityUtil_instance = securityUtil
        storage_client = storage.Client()
        self.gcs_bucket=None
        return_message='success'
        sourceBucket=self.fdp_ingstn_lnd_gcs
        landingfilefullpath=None
        gsutil_stmt=None
        remote_src_path=''
        remote_trgt_path=''
        file_pattern_list=[]
        file_pattern_list_include=[]
        actual_loaded_file_list=[]
        bucket = sourceBucket.split("/")[2]
        self.gcs_bucket = storage_client.bucket(bucket)
        print(bucket)
        prefix="/".join(sourceBucket.split("/")[3:])
        blobs_specific = list(self.gcs_bucket.list_blobs(prefix=prefix))
        sorted_blobs = sorted(blobs_specific, key=lambda blob: blob.name.split("_createdt_")[-1])
        for b in sorted_blobs: 
            file_to_move=None
            i=0
            j=len(self.ingstn_dict)
            print('blob name',b.name)
            job_strt_ts = datetime.now()
            prev_file_pattrn=''
            curr_file_pattrn=''
            while i < j:
                curr_file_pattrn=self.ingstn_dict[i]['file_pattrn']
                if self.fdp_ingstn_typ in ('tpt','TPT','Tpt') and curr_file_pattrn==prev_file_pattrn:
                    print('TPT repetative ingestion, file number :',i,job_strt_ts,curr_file_pattrn,prev_file_pattrn)
                else:
                    job_strt_ts = datetime.now()
                    print('File Ingestion : ',i,job_strt_ts,curr_file_pattrn,prev_file_pattrn)
                lnd_ts_col_typ=self.getDataTypes(self.ingstn_dict[i]['prjct_nm'],
                                      self.ingstn_dict[i]['dtst_nm'],
                                      self.ingstn_dict[i]['tbl_nm'],'lnd_rec_insrt_ts')
                print('lnd_ts_col_typ',lnd_ts_col_typ)
                if lnd_ts_col_typ == 'STRING':
                    self.file_ingst_prcs_st_ts = str(job_strt_ts) 
                if lnd_ts_col_typ == 'TIMESTAMP':
                    self.file_ingst_prcs_st_ts = job_strt_ts 
                if self.ingstn_dict[i]['file_pattrn'] in b.name and self.ingstn_dict[i]['file_extn'] in ('xlsm','xlsx','xlsb'):
                    gscfs_file_process(self,b.name,self.ingstn_dict[i]['prjct_nm'],self.ingstn_dict[i]['dtst_nm'],self.ingstn_dict[i]['tbl_nm'],self.ingstn_dict[i]['sheet_name'],self.ingstn_dict[i]['num_of_columns'],self.ingstn_dict[i]['rows_to_skip'],self.ingstn_dict[i]['md5_col_exclusion'],self.ingstn_dict[i]['md5_col_inclusive'],self.ingstn_dict[i]['col_refrn_nm'],self.ingstn_dict[i]['file_empty_err_msg_flg'],self.ingstn_dict[i]['keep_non_default_na'],self.ingstn_dict[i]['file_header_flag'],self.ingstn_dict[i]['file_extn'])
                    file_to_move=b.name
                    if self.ingstn_dict[i].get('extrnl_srvr_file_arch_path','')!='' and self.ingstn_dict[i].get('extrnl_srvr_bad_file_path','')!='':
                        remote_src_path=self.ingstn_dict[i]['extrnl_srvr_file_arch_path']
                        remote_trgt_path=self.ingstn_dict[i]['extrnl_srvr_bad_file_path']
                if self.ingstn_dict[i]['file_pattrn'] in b.name and self.ingstn_dict[i]['file_extn'] in ('csv','txt'):
                    gscfs_file_process_csv(self,b.name,self.ingstn_dict[i]['prjct_nm'],self.ingstn_dict[i]['dtst_nm'],self.ingstn_dict[i]['tbl_nm'],self.ingstn_dict[i]['file_extn'],self.ingstn_dict[i]['file_delimiter'],self.ingstn_dict[i]['file_quote_char'],self.ingstn_dict[i]['file_header_flag'],self.ingstn_dict[i]['num_of_columns'],self.ingstn_dict[i]['rows_to_skip'],self.ingstn_dict[i]['md5_col_exclusion'],self.ingstn_dict[i]['md5_col_inclusive'],self.ingstn_dict[i]['col_refrn_nm'],self.ingstn_dict[i]['file_empty_err_msg_flg'])
                    file_to_move=b.name
                    if self.ingstn_dict[i].get('extrnl_srvr_file_arch_path','')!='' and self.ingstn_dict[i].get('extrnl_srvr_bad_file_path','')!='':
                        remote_src_path=self.ingstn_dict[i]['extrnl_srvr_file_arch_path']
                        remote_trgt_path=self.ingstn_dict[i]['extrnl_srvr_bad_file_path']
                if self.ingstn_dict[i]['file_exist_err_msg_exclude_flg'] in ('Y','y'): 
                    file_pattern_list.append(self.ingstn_dict[i]['file_pattrn'])
                else:
                    file_pattern_list_include.append(self.ingstn_dict[i]['file_pattrn'])
                prev_file_pattrn=self.ingstn_dict[i]['file_pattrn']
                i=i+1
            if file_to_move != None:
                actual_loaded_file_list.append(file_to_move)
                fdp_extrnl_srvr_typ = self.fdp_extrnl_srvr_typ.lower() if self.fdp_extrnl_srvr_typ is not None else None
                for key1 in self.remote_file_dict.keys():
                    if key1 in file_to_move and not self.remote_file_dict[key1]:
                        return_message,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
                        if self.private_entry_key != '' and fdp_extrnl_srvr_typ is not None and fdp_extrnl_srvr_typ == 'sharepoint':
                            print("==>>Add file to bad file folder if exists")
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
                            ctx = ClientContext(self.fdp_ingstn_jdbc_srvr_nm).with_client_certificate(**json_obj)
                            bad_folder = ctx.web.get_folder_by_server_relative_url(f"{remote_trgt_path}").select(["Exists"]).get().execute_query()
                            print(f"===>>Bad file current location:{remote_src_path}/{key1}, Bad file folder:{remote_trgt_path} exists?:{bad_folder.exists}")
                            if bad_folder.exists:
                                file_from = ctx.web.get_file_by_server_relative_url(f"{remote_src_path}/{key1}")
                                file_to = file_from.move_to_using_path(remote_trgt_path,MoveOperations.overwrite).execute_query()
                                print("===>>Moved files to bad file folder on sharepoint for further review")
                        else:
                            if self.non_private_entry_key=='' and self.private_entry_key!='':
                                #gcs_key_path1=self.fdp_temp_pub_key_path
                                #client=storage.Client()
                                #bucket_name,blob_name=gcs_key_path1.replace('gs://','').split('/',1)
                                #bucket=client.bucket(bucket_name)
                                #blob=bucket.blob(blob_name)
                                cnOpts = pysftp.CnOpts()
                                cnOpts.hostkeys = None
                                temp_file='/tmp/linuxvinoth_'+str(datetime.now()).split('.')[1]
                                with open(temp_file,'w') as file_name:
                                    file_name.write(self.private_entry_key)
                                print(temp_file)
                                #blob.download_to_filename(temp_file)
                                with pysftp.Connection(host=self.fdp_ingstn_jdbc_srvr_nm,username=self.fdp_ingstn_jdbc_usr_id,private_key=temp_file,cnopts=cnOpts) as sftp1:
                                    print(remote_src_path+key1)
                                    print(remote_trgt_path+key1)
                                    if sftp1.exists(remote_src_path+key1):
                                        if sftp1.exists(remote_trgt_path+key1):
                                            sftp1.remove(remote_trgt_path+key1)
                                    sftp1.rename(remote_src_path+key1,remote_trgt_path+key1)
                                sftp1.close()
                                os.remove(temp_file)
                            elif self.non_private_entry_key!='' and self.private_entry_key=='':
                                cnOpts = pysftp.CnOpts()
                                cnOpts.hostkeys = None
                                with pysftp.Connection(host=self.fdp_ingstn_jdbc_srvr_nm,username=self.fdp_ingstn_jdbc_usr_id,password=self.non_private_entry_key,cnopts=cnOpts) as sftp1:
                                    print(remote_src_path+key1)
                                    print(remote_trgt_path+key1)
                                    if sftp1.exists(remote_src_path+key1):
                                        if sftp1.exists(remote_trgt_path+key1):
                                            sftp1.remove(remote_trgt_path+key1)
                                    sftp1.rename(remote_src_path+key1,remote_trgt_path+key1)
                                sftp1.close()
                move_file_from_lnd_to_arch(self,self.fdp_ingstn_lnd_gcs,self.fdp_ingstn_arch_gcs,file_to_move)
        file_pattern_list=list(set(file_pattern_list))
        file_pattern_list_include=list(set(file_pattern_list_include))
        for f1 in file_pattern_list:
            if f1 not in ', '.join(actual_loaded_file_list):
                self.file_pattern_non_exist_list.append(f1)
        for f2 in file_pattern_list_include:
            if f2 not in ', '.join(actual_loaded_file_list):
                self.file_pattern_non_exist_include_list.append(f2)
        #print('self.file_pattern_non_exist_list')
        #print(self.file_pattern_non_exist_list)
        #print(file_pattern_list)
        if self.fdp_ingstn_typ not in ('tpt','TPT','Tpt') and self.fdp_prcs_typ.lower() == 'ingestion':
            return_message=final_ingstn_job_status_update(self)
        #print(self.gcs_file_lst)
        return return_message


def move_file_from_lnd_to_arch(self,lnd_gcs,arch_gcs,file_name):
    """
    Moves a file from a landing GCS bucket to an archive GCS bucket.

    Args:
        lnd_gcs (str): GCS path of the landing bucket.
        arch_gcs (str): GCS path of the archive bucket.
        file_name (str): Name of the file to move.

    Returns:
        None
    """
    import re
    from datetime import datetime
    from google.cloud import storage
    storage_client = storage.Client()
    src_bucket_name=lnd_gcs.replace('gs://','',1).split('/')[0]
    dist_bucket_name=arch_gcs.replace('gs://','',1).split('/')[0]
    delimiter='/'
    #dist_file_name=file_name[::-1].split('/')[0][::-1].split('.')[0]+'_'+re.sub('[- :.]','',str(datetime.now()))+'.'+file_name.split('.')[1]
    source_bucket = storage_client.bucket(src_bucket_name)
    src_prefix="/".join(lnd_gcs.split("/")[3:])
    dist_bucket = storage_client.bucket(dist_bucket_name)
    dist_prefix="/".join(arch_gcs.split("/")[3:])
    new_file_name=dist_prefix+file_name[::-1].split('/')[0][::-1]
    blobs = source_bucket.blob(file_name)
    blob_copy = source_bucket.copy_blob(blobs, dist_bucket, new_file_name)
    blob_delete = source_bucket.blob(file_name)
    blob_delete.delete()
    
def gscfs_file_process(self,file_name,prjct_nm,dtst_nme,tbl_name,sheet_name,num_of_cols,skip_row,md5_col_exclusion,md5_col_inclusive,col_refrn_nm,file_empty_err_flg,keep_non_default_na,file_header_flag,file_extn):
    """
    Processes a file from GCS, reading it into a DataFrame and preparing it for ingestion.

    Args:
        file_name (str): Name of the file to process.
        prjct_nm (str): Project name.
        dtst_nme (str): Dataset name.
        tbl_name (str): Table name.
        sheet_name (str): Name of the sheet (for Excel files).
        num_of_cols (int): Number of columns to read.
        skip_row (int): Number of rows to skip.
        md5_col_exclusion (list): Columns to exclude from MD5 calculation.
        md5_col_inclusive (list): Columns to include in MD5 calculation.
        col_refrn_nm (str): Column reference name.
        file_empty_err_flg (str): Flag for empty file error handling.
        keep_non_default_na (str): Flag for keeping non-default NA values.
        file_header_flag (str): Flag for file header presence.
        file_extn (str): File extension.

    Returns:
        None
    """
    import pandas as pd
    from google.cloud import bigquery
    import gcsfs
    import pyspark
    import os
    from datetime import datetime
    from pyspark.sql.types import StructType,StructField,StringType,TimestampType
    import pyspark.sql.functions as F
    from commonUtil import commonUtil
    col_lst=[]
    token_id=None
    status=None
    err_msg=None 
    file_empty_flg='N'
    file_empty_err_msg=''
    local_file_project_name=None
    client = bigquery.Client()
    sql_1="select column_name from "+prjct_nm+"."+dtst_nme+".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+tbl_name+"' and ordinal_position <= "+str(num_of_cols)
    sql_result_1=client.query(sql_1).result()
    for rs in sql_result_1:
        col_lst.append(rs.column_name)
#         print(col_lst)
#        fs = gcsfs.GCSFileSystem(project=self.prjct_nm)
#        os.environ['PROJECT'] = 'pbm-mac-lp-prod-de'

    print(f'GCS File Name: {file_name}')
    print(f'columns: {col_lst}')
    if self.fdp_ingstn_extnl_storage_proj != '' and self.fdp_ingstn_extnl_storage_proj != None:
        fs = gcsfs.GCSFileSystem(project=self.fdp_ingstn_extnl_storage_proj,token='cloud')
        print(f'External Storage Project: {self.fdp_ingstn_extnl_storage_proj}')
    else: 
        fs = gcsfs.GCSFileSystem(project=self.prjct_nm)
        print(f'Storage Project: {self.prjct_nm}')
    file_path_dtl=self.fdp_ingstn_lnd_gcs.split(':')[1].split('/')[2]+"/"+file_name
    print(file_path_dtl)
    with fs.open(file_path_dtl) as f:
        print('inside FS open')
        if file_extn.lower()=='xlsb':
            if file_header_flag == None or file_header_flag in ('N','n') or file_header_flag == '':
                if sheet_name == None or sheet_name == '':
                    if keep_non_default_na in ('y','Y'):
                        
                        df = pd.read_excel(f, header=None, engine='pyxlsb', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str,keep_default_na=False)
                    else:
                        df = pd.read_excel(f, header=None, engine='pyxlsb', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str)
                else:
                    if keep_non_default_na in ('y','Y'):
                        df = pd.read_excel(f, header=None, engine='pyxlsb', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str, sheet_name=sheet_name,keep_default_na=False)
                    else:    
                        df = pd.read_excel(f, header=None, engine='pyxlsb', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str, sheet_name=sheet_name)
            else:
                if sheet_name == None or sheet_name == '':
                    if keep_non_default_na in ('y','Y'):
                        df = pd.read_excel(f, header=0, engine='pyxlsb', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str,keep_default_na=False)
                    else:
                        df = pd.read_excel(f, header=0, engine='pyxlsb', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str)
                else:
                    if keep_non_default_na in ('y','Y'):
                        df = pd.read_excel(f, header=0, engine='pyxlsb', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str, sheet_name=sheet_name,keep_default_na=False)
                    else:    
                        df = pd.read_excel(f, header=0, engine='pyxlsb', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str, sheet_name=sheet_name)
        else:
            if file_header_flag == None or file_header_flag in ('N','n') or file_header_flag == '':
                print('inside fileheader None or N ')
                if sheet_name == None or sheet_name == '':
                    if keep_non_default_na in ('y','Y'):
                        print('inside fileheader None or N and sheet name None and keep_non_default_na Y')
                        df = pd.read_excel(f, header=None, engine='openpyxl', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str,keep_default_na=False)
                    else:
                        print('inside fileheader None or N and sheet name None and keep_non_default_na N')
                        df = pd.read_excel(f, header=None, engine='openpyxl', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str)
                else:
                    if keep_non_default_na in ('y','Y'):
                        print(f'inside fileheader None or N and sheet name {sheet_name} and keep_non_default_na Y')
                        df = pd.read_excel(f, header=None, engine='openpyxl', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str, sheet_name=sheet_name,keep_default_na=False)
                    else:
                        print(f'inside fileheader None or N and sheet name {sheet_name} and keep_non_default_na N')    
                        df = pd.read_excel(f, header=None, engine='openpyxl', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str, sheet_name=sheet_name)
            else:
                if sheet_name == None or sheet_name == '':
                    if keep_non_default_na in ('y','Y'):
                        print(f'inside fileheader {file_header_flag} and sheet name None and keep_non_default_na Y')
                        df = pd.read_excel(f, header=0, engine='openpyxl', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str,keep_default_na=False)
                    else:
                        print(f'inside fileheader {file_header_flag} and sheet name None and keep_non_default_na N')
                        df = pd.read_excel(f, header=0, engine='openpyxl', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str)
                else:
                    if keep_non_default_na in ('y','Y'):
                        print(f'inside fileheader {file_header_flag} and sheet name {sheet_name} and keep_non_default_na Y')
                        df = pd.read_excel(f, header=0, engine='openpyxl', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str, sheet_name=sheet_name,keep_default_na=False)
                    else:
                        print(f'inside fileheader {file_header_flag} and sheet name {sheet_name} and keep_non_default_na N')      
                        df = pd.read_excel(f, header=0, engine='openpyxl', usecols=range(0, int(num_of_cols)),skiprows=int(skip_row), dtype=str, sheet_name=sheet_name)
                
        #print(df.head())
    print('dataframe loaded')
    if file_empty_err_flg=='Y' or file_empty_err_flg=='y':
        file_empty_flg='Y' 
    if df.empty and file_empty_flg=='Y':
        file_empty_err_msg='File is Empty'
    df.columns=col_lst
    token_id=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
        ## remove below later just one line md5_val
        #print(df.dtypes)
    sql_2="select column_name from "+prjct_nm+"."+dtst_nme+".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+tbl_name+"' and ordinal_position > "+str(num_of_cols)
    sql_result_2=client.query(sql_2).result()
    for rs_2 in sql_result_2:
            #print(rs_2.column_name)
        if rs_2.column_name.lower() == 'fle_nme':
            print("inside file name if condition")
            #df['fle_nme']=file_name.split('.')[0][::-1].split('/')[0][::-1]
            df['fle_nme']=".".join(file_name[::-1].split('/')[0][::-1].split('.')[:-1])
            print("FLE_NME: ",df['fle_nme'])
    df['connct_key']=token_id
    df['lnd_rec_insrt_ts']=self.file_ingst_prcs_st_ts
    #df['lnd_rec_insrt_ts']=df['lnd_rec_insrt_ts'].astype(str)
    commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
    self.md5_string=commonUtil_class.Md5_string_formation(prjct_nm,dtst_nme,tbl_name,num_of_cols,md5_col_exclusion,md5_col_inclusive)
    print(self.md5_string)
    sql_2_1="select column_name from "+prjct_nm+"."+dtst_nme+".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+tbl_name+"' and column_name != 'md5_val' order by ordinal_position asc"
    sql_result_2_1=client.query(sql_2_1).result()
    df_schema_temp_1=[]
    df_schema_temp_2=[]
    df_schema_temp={}
    for rs_2_1 in sql_result_2_1:
        df_schema_temp_1.append(rs_2_1.column_name)
        #print(df_schema_temp_1)
        #df_schema_temp['fields']=df_schema_temp_1
        #df_schema_temp['type']='struct'
    df_schema_temp_2 = [StructField(field_name, StringType(), True) for field_name in df_schema_temp_1]
    df_schema = StructType(df_schema_temp_2)
        #print(df_schema)
    pysparkdf=self.hiveContext.createDataFrame(df,schema=df_schema)
    columns1 = pysparkdf.columns
    for column1 in columns1:
        pysparkdf = pysparkdf.withColumn(column1,F.when(F.isnan(F.col(column1)),None).otherwise(F.col(column1)))
    pysparkdf.registerTempTable("pydf")
    if prjct_nm+"."+dtst_nme+"."+tbl_name in self.encrypt_col_dict:
        select_sql_col=''
        for sel_col in pysparkdf.columns:
            if sel_col in self.encrypt_col_dict[prjct_nm+"."+dtst_nme+"."+tbl_name]:
                select_sql_col=select_sql_col+self.encrypt_col_dict[prjct_nm+"."+dtst_nme+"."+tbl_name][sel_col]+","
            else:
                select_sql_col=select_sql_col+sel_col+","
        pyspark_sql="select "+select_sql_col+self.md5_string+" from pydf"
    else:
        pyspark_sql="select *,"+self.md5_string+" from pydf"
        #print(pyspark_sql)
    df2=self.hiveContext.sql(pyspark_sql)
        #df2.printSchema()
        #df2.show(20)
        #pandadf=df2.toPandas()
    columns = df2.columns
    for column in columns:
        df2 = df2.withColumn(column,F.when(F.isnan(F.col(column)),None).otherwise(F.col(column)))
    pandadf=df2.toPandas()
        #print(pandadf.head())
        #print(pandadf.dtypes)
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND",)
    job = client.load_table_from_dataframe(pandadf, prjct_nm+'.'+dtst_nme+'.'+tbl_name,job_config=job_config)
    r10=job.result()
#         print('r10 {}'.format(r10.output_rows))
    if r10.output_rows >=0:
        if r10.output_rows==len(df) and file_empty_err_msg=='':
            status='completed'
            err_msg='NA'
        elif file_empty_err_msg!='':
            status='failed'
            err_msg=file_empty_err_msg
            for key1 in self.remote_file_dict.keys():
                if key1 in file_path_dtl:
                    self.file_path_dtl[key1]=False
        else:
            status='failed'
            err_msg='File record count is not matching with ingested into table record count'
            for key1 in self.remote_file_dict.keys():
                if key1 in file_path_dtl:
                    self.file_path_dtl[key1]=False
        tbl_path=prjct_nm+'.'+dtst_nme+'.'+tbl_name
        actual_file_name=''
        sql_100_lnk=''
        actual_file_name=file_name.split('/')[len(file_name.split('/'))-1]
        if sheet_name==None:
            sql_100="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+tbl_path+"','"+file_path_dtl+"',null,"+str(len(df))+","+str(r10.output_rows)+",'"+self.yarn_app_id+"','"+token_id+"','"+status+"','"+err_msg+"',cast('"+str(self.file_ingst_prcs_st_ts)+"' as datetime),current_datetime,current_datetime,current_datetime)"
        else:
            sql_100="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+tbl_path+"','"+file_path_dtl+"','"+sheet_name+"',"+str(len(df))+","+str(r10.output_rows)+",'"+self.yarn_app_id+"','"+token_id+"','"+status+"','"+err_msg+"',cast('"+str(self.file_ingst_prcs_st_ts)+"' as datetime),current_datetime,current_datetime,current_datetime)"
        r_101=client.query(sql_100).result()
        sql_100_lnk="insert into "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" (lnd_grp_prcs_nm,lnd_prcs_nm,lnd_col_refrn_nm,lnd_job_strt_ts,lnd_connct_key,lnd_src_obj_nm,lnd_tot_rec_cnt) values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+col_refrn_nm+"',cast('"+str(self.file_ingst_prcs_st_ts)+"' as datetime),'"+token_id+"','"+actual_file_name+"',"+str(r10.output_rows)+")"
        rs_sql_100_lnk=client.query(sql_100_lnk).result()
    print('inside gscfs')
    
    
def file_delimiter_validation(self,file_path_dtl,file_delimiter,file_quote_char,num_of_cols,df_schm_csv,file_empty_err_flg,file_header_flag): 
    """
    Validates the file delimiter and checks for correct record counts in a CSV file.

    Args:
        file_path_dtl (str): Path to the file.
        file_delimiter (str): Delimiter used in the file.
        file_quote_char (str): Quote character used in the file.
        num_of_cols (int): Expected number of columns.
        df_schm_csv (StructType): Schema of the DataFrame.
        file_empty_err_flg (str): Flag for empty file error handling.
        file_header_flag (str): Flag for file header presence.

    Returns:
        str: Status message indicating success or failure.
    """
    from pyspark.sql.functions import udf
    from pyspark.sql.types import StructType,StructField,StringType,TimestampType,IntegerType
    import traceback
    import re
        
    return_message=''
    try:
        
        df_csv=self.hiveContext.read.option("delimiter",file_delimiter).option("quote",file_quote_char).option("multiLine","true")            .option("columnNameOfCorruptRecord", "corrupted_col").csv(file_path_dtl,header=False,schema=df_schm_csv).cache()
        file_empty_flg=''
        if file_empty_err_flg==None:
            file_empty_err_flg='N'
        if file_header_flag==None:
            file_header_flag='N'
        print('df count')
            #print(df_csv.count())
            #print(df_csv.show())
            #print(file_empty_err_flg)
        df_count=0
        if file_header_flag=='Y' or file_header_flag=='y':
            df_count=df_csv.count()-1
        else:
            df_count=df_csv.count()
        if df_count==0 and (file_empty_err_flg=='Y' or file_empty_err_flg=='y'):
            file_empty_flg='empty'
        #df_csv.show()
#        schema=StructType([StructField("col1",StringType(),True)])
#        
#        delimiter_count_result=0
#        
#        temp_sep='|~|~|'
#        
#        df_csv=self.hiveContext.read.csv(file_path_dtl,header=False,schema=schema,sep=temp_sep)
#        df_csv.show()
#        
#        def count_delimiters(s):
#            within_quotes=False
#            count=0
#            delimiter_length=len(file_delimiter)
#            i=0
#            while i < len(s):
#                c=s[i]
#                if c==file_quote_char:
#                    within_quotes= not within_quotes
#                elif not within_quotes and s[i:i+delimiter_length]==file_delimiter:
#                    count+=1
#                    i+=delimiter_length-1
#                i+=1
#        count_delimiter_udf=udf(count_delimiters,IntegerType())
#        df_csv_count=df.withColumn("Count_delimiter",count_delimiter_udf(df_csv["col1"]))
        df_csv.registerTempTable("csv_cnt")
           # remove below code after testing
            #df_temp_dis=self.hiveContext.sql("select * from csv_cnt where corrupted_col is not null").show(100)
            # remove above code after testing
        sql_1="select sum(case when corrupted_col is null then 1 else 0 end) valid_record_count, sum(case when corrupted_col is not null then 1 else 0 end) invalid_record_count from csv_cnt"
        correct_rec=0
        incorrect_rec=0
        result=self.hiveContext.sql(sql_1).select("valid_record_count","invalid_record_count").collect()
        correct_rec=result[0][0]
        incorrect_rec=result[0][1]
#        from google.cloud import storage
#        import gcsfs
#        client=storage.Client()
#        path=file_name
#        bucket=client.bucket(file_bucket_name)
#        blob=bucket.blob(path)
#        content=blob.download_as_string()
#        lines=content.decode('utf-8').splitlines()
#        correct_record=0
#        incorrect_record=0
#        print(lines)
#        for ln in lines:
#            ln=ln.strip()
#            ln_de=0
#            quote_ch=0
#            for char in ln:
#                if file_quote_char != None and file_quote_char.strip() !='':
#                    if char==file_delimiter and quote_ch%2==0:
#                        ln_de+=1
#                    if char==file_quote_char:
#                        quote_ch+=1
#                else:
#                    if char==file_delimiter:
#                        ln_de+=1
#            if ln_de!=num_of_cols-1:
#                incorrect_record+=1
#            else:
#                correct_record+=1
#        if incorrect_record >0:
        if incorrect_rec != 0:
            return_message="file name : "+file_path_dtl+" has "+str(correct_rec)+" correct delimiter records and "+str(incorrect_rec)+" incorrect delimiter records"
        elif file_empty_flg!='':
            return_message="file name : "+file_path_dtl+" is Empty"
        else:
            return_message=''
    except:
        return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
    print(return_message)
    return return_message


def gscfs_file_process_csv(self,file_name,prjct_nm,dtst_nme,tbl_name,file_extn,file_delimiter,file_quote_char,file_header_flag,num_of_cols,skip_row,md5_col_exclusion,md5_col_inclusive,col_refrn_nm,file_empty_err_flg):
    """
    Processes a CSV file from GCS, reading it into a DataFrame and preparing it for ingestion.

    Args:
        file_name (str): Name of the file to process.
        prjct_nm (str): Project name.
        dtst_nme (str): Dataset name.
        tbl_name (str): Table name.
        file_extn (str): File extension.
        file_delimiter (str): Delimiter used in the file.
        file_quote_char (str): Quote character used in the file.
        file_header_flag (str): Flag for file header presence.
        num_of_cols (int): Number of columns to read.
        skip_row (int): Number of rows to skip.
        md5_col_exclusion (list): Columns to exclude from MD5 calculation.
        md5_col_inclusive (list): Columns to include in MD5 calculation.
        col_refrn_nm (str): Column reference name.
        file_empty_err_flg (str): Flag for empty file error handling.

    Returns:
        None
    """
    import pandas as pd
    from google.cloud import bigquery
    import gcsfs
    import pyspark
    import os
    from datetime import datetime
    from pyspark.sql.types import StructType,StructField,StringType,TimestampType
    import pyspark.sql.functions as F
    from commonUtil import commonUtil
    col_lst=[]
    col_lst_temp=[]
    token_id=None
    status=None
    err_msg=None 
    file_delimiter_check=None
    local_file_project_name=None
    client = bigquery.Client()
    sql_1="select column_name from "+prjct_nm+"."+dtst_nme+".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+tbl_name+"' and ordinal_position <= "+str(num_of_cols)
    sql_result_1=client.query(sql_1).result()
    for rs in sql_result_1:
        col_lst.append(rs.column_name)
        col_lst_temp.append(rs.column_name)
    col_lst_temp.append("corrupted_col")
    df_schm_temp = [StructField(field_name, StringType(), True) for field_name in col_lst]
    df_schm = StructType(df_schm_temp)
    df_schm_csv = [StructField(field_name, StringType(), True) for field_name in col_lst_temp]
    df_schm_csv = StructType(df_schm_csv)
#         print(col_lst)
#        fs = gcsfs.GCSFileSystem(project=self.prjct_nm)
#        os.environ['PROJECT'] = 'pbm-mac-lp-prod-d
    actual_file_name=file_name.split('/')[len(file_name.split('/'))-1]
    file_path_dtl='gs://'+self.fdp_ingstn_lnd_gcs.split(':')[1].split('/')[2]+"/"+file_name
        #print(file_path_dtl)
    file_delimiter_check=''
    file_bucket_name=''
    file_bucket_name=self.fdp_ingstn_lnd_gcs.split(':')[1].split('/')[2].split('/')[0]
    file_delimiter_check=file_delimiter_validation(self,file_path_dtl,file_delimiter,file_quote_char,num_of_cols,df_schm_csv,file_empty_err_flg,file_header_flag)
    if file_delimiter_check == '':
        if file_extn in ('csv','txt'):
            if file_header_flag == None or file_header_flag in ('N','n') or file_header_flag == '':
                if file_quote_char != None and file_quote_char != '':
                    df=self.hiveContext.read.csv(file_path_dtl,header=False,schema=df_schm,sep=file_delimiter,quote=file_quote_char,multiLine=True)
                else:
                    df=self.hiveContext.read.csv(file_path_dtl,header=False,schema=df_schm,sep=file_delimiter,multiLine=True)
            if file_header_flag in ('Y','y'):
                if file_quote_char != None and file_quote_char != '':
                    df=self.hiveContext.read.csv(file_path_dtl,header=True,schema=df_schm,sep=file_delimiter,quote=file_quote_char,multiLine=True)
                else:
                    df=self.hiveContext.read.csv(file_path_dtl,header=True,schema=df_schm,sep=file_delimiter,multiLine=True)
            #df.show()
#        df.columns=col_lst
            self.connct_token_id = self.yarn_app_id + '_' + str(datetime.now()).split('.')[1]
        ## remove below later just one line md5_val
        #print(df.dtypes)
        file_name_temp=''
        connct_key_temp=''
        lnd_rec_insrt_ts_temp=''
        sql_2="select column_name from "+prjct_nm+"."+dtst_nme+".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+tbl_name+"' and ordinal_position > "+str(num_of_cols)
        sql_result_2=client.query(sql_2).result()
        for rs_2 in sql_result_2:
            #print(rs_2.column_name)
            if rs_2.column_name.lower() == 'fle_nme':
                print("inside file name if condition")
                #file_name_temp=file_name.split('.')[0][::-1].split('/')[0][::-1]
                file_name_temp=".".join(file_name[::-1].split('/')[0][::-1].split('.')[:-1])
                print("FLE_NME: ",file_name_temp)
                df=df.withColumn("fle_nme",F.lit(file_name_temp))
        connct_key_temp = self.connct_token_id
        df=df.withColumn("connct_key",F.lit(connct_key_temp))
        lnd_rec_insrt_ts_temp=str(self.file_ingst_prcs_st_ts)
        df=df.withColumn("lnd_rec_insrt_ts",F.lit(self.file_ingst_prcs_st_ts))
        commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
        self.md5_string=commonUtil_class.Md5_string_formation(prjct_nm,dtst_nme,tbl_name,num_of_cols,md5_col_exclusion,md5_col_inclusive)
#        sql_2_1="select column_name from "+prjct_nm+"."+dtst_nme+".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+tbl_name+"' and column_name != 'md5_val' order by ordinal_position asc"
#        sql_result_2_1=client.query(sql_2_1).result()
#        df_schema_temp_1=[]
#        df_schema_temp_2=[]
#        df_schema_temp={}
#        for rs_2_1 in sql_result_2_1:
#            df_schema_temp_1.append(rs_2_1.column_name)
        #print(df_schema_temp_1)
        #df_schema_temp['fields']=df_schema_temp_1
        #df_schema_temp['type']='struct'
#        df_schema_temp_2 = [StructField(field_name, StringType(), True) for field_name in df_schema_temp_1]
#        df_schema = StructType(df_schema_temp_2)
        #print(df_schema)
#        pysparkdf=self.hiveContext.createDataFrame(df,schema=df_schema)
#            columns2 = df.columns
#            for column3 in columns2:
#                pysparkdf = pysparkdf.withColumn(column3,F.when(F.isnan(F.col(column3)),None).otherwise(F.col(column3)))
        df.registerTempTable("pydf")
#            print('csv and text ingestion')
#            print(self.encrypt_col_dict)
#            print(prjct_nm+"."+dtst_nme+"."+tbl_name)
        if prjct_nm+"."+dtst_nme+"."+tbl_name in self.encrypt_col_dict:
            select_sql_col=''
            for sel_col in df.columns:
                print(sel_col)
                if sel_col in self.encrypt_col_dict[prjct_nm+"."+dtst_nme+"."+tbl_name]:
                    select_sql_col=select_sql_col+self.encrypt_col_dict[prjct_nm+"."+dtst_nme+"."+tbl_name][sel_col]+","
                else:
                    select_sql_col=select_sql_col+sel_col+","
            pyspark_sql="select "+select_sql_col+self.md5_string+" from pydf"
        else:
            pyspark_sql="select *,"+self.md5_string+" from pydf"
        #print(pyspark_sql)
        df2=self.hiveContext.sql(pyspark_sql)
            #df2.printSchema()
            #df2.show(20)
        #pandadf=df2.toPandas()
#            columns = df2.columns
#            for column in columns:
#                df2 = df2.withColumn(column,F.when(F.isnan(F.col(column)),None).otherwise(F.col(column)))
#        pandadf=df2.toPandas()
        #print(pandadf.dtypes)
        df2.write.format("bigquery").option("table",prjct_nm+'.'+dtst_nme+'.'+tbl_name).mode("append").save()
        bq_record_check = "select count(*) cnt from " + prjct_nm + '.' + dtst_nme + '.' + tbl_name + " where connct_key='" + self.connct_token_id + "'"
        rec_check = bigquery.Client()
        job = rec_check.query(bq_record_check)
        r10=job.result()
#         print('r10 {}'.format(r10.output_rows))
        rec_count=0
        if r10.total_rows > 0:
            for r in r10:
                rec_count=r.cnt
            if rec_count==df.count():
                status='completed'
                err_msg='NA'
            else:
                status='failed'
                err_msg='File record count is not matching with ingested into table record count'
                for key1 in self.remote_file_dict.keys():
                    if key1 in file_path_dtl:
                        self.remote_file_dict[key1]=False
            tbl_path=prjct_nm+'.'+dtst_nme+'.'+tbl_name
            if self.fdp_ingstn_typ not in ('tpt','TPT','Tpt'):
                sql_100="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+tbl_path+"','"+file_path_dtl+"',null,"+str(df.count())+","+str(rec_count)+",'"+self.yarn_app_id+"','"+self.connct_token_id+"','"+status+"','"+err_msg+"',cast('"+str(self.file_ingst_prcs_st_ts)+"' as datetime),current_datetime,current_datetime,current_datetime)"
                r_101 = client.query(sql_100).result()
                sql_100_lnk="insert into "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" (lnd_grp_prcs_nm,lnd_prcs_nm,lnd_col_refrn_nm,lnd_job_strt_ts,lnd_connct_key,lnd_src_obj_nm,lnd_tot_rec_cnt) values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+col_refrn_nm+"',cast('"+str(self.file_ingst_prcs_st_ts)+"' as datetime),'"+self.connct_token_id+"','"+actual_file_name+"',"+str(rec_count)+")"
                rs_sql_100_lnk=client.query(sql_100_lnk).result()

    else:
        status='failed'
        err_msg=file_delimiter_check
        for key1 in self.remote_file_dict.keys():
            if key1 in file_path_dtl:
                self.remote_file_dict[key1]=False
        print(self.remote_file_dict)
        token_id=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
        tbl_path=prjct_nm+'.'+dtst_nme+'.'+tbl_name
        sql_100="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+tbl_path+"','"+file_path_dtl+"',null,"+str('0')+","+str('0')+",'"+self.yarn_app_id+"','"+token_id+"','"+status+"','"+err_msg+"',cast('"+str(self.file_ingst_prcs_st_ts)+"' as datetime),current_datetime,current_datetime,current_datetime)"
        r_101=client.query(sql_100).result()    
        

        
        
def gcs_path_vldtn_file_list_prep(self,lnd_gcs_full_path,ingstn_index):
    """
    Prepares a list of files from a GCS path based on specified patterns and conditions.

    Args:
        lnd_gcs_full_path (str): Full GCS path of the landing bucket.
        ingstn_index (int): Index of the ingestion dictionary to process.

    Returns:
        str: Status message indicating success or failure.
    """
    from google.cloud import storage
    from urllib.parse import urlparse
    from pathlib import Path
    from collections import OrderedDict
    try:
        return_message='success'
        file_order_flag=False
        file_found='N'
        file_count=0
        non_mndatry_flg='N'
        mndatry_flg='N'
        collect_file_in_ord=OrderedDict()
        num_of_file_to_prcs_flag='N'
        if self.ingstn_dict[ingstn_index]['num_of_file_to_prcs']>0:
            num_of_file_to_prcs_flag='Y'
            file_count=self.ingstn_dict[ingstn_index]['num_of_file_to_prcs']
        file_order=OrderedDict()
        client=storage.Client()
        if self.ingstn_dict[ingstn_index]['gcs_file_sort_ord_ind'].lower()=='a':
            file_order_flag=True
        elif self.ingstn_dict[ingstn_index]['gcs_file_sort_ord_ind'].lower()=='d':
            file_order_flag=False
        parsed_url=urlparse(lnd_gcs_full_path)
        bucket = client.get_bucket(parsed_url.netloc)
        blobs=bucket.list_blobs(prefix=parsed_url.path[1:])
        if len(list(blobs))>0:
            blobs=bucket.list_blobs(prefix=parsed_url.path[1:])
            blobs_srt=sorted(blobs,key=lambda blob: (blob.name,blob.time_created),reverse=file_order_flag)
            for blob in blobs_srt:
                if self.ingstn_dict[ingstn_index]['file_pattrn'] in Path(blob.name).name and file_count>0 and num_of_file_to_prcs_flag=='Y':
                    if self.fdp_extrnl_srvr_connct_flg == 'Y' or self.fdp_extrnl_srvr_connct_flg == 'y':
                        collect_file_in_ord[Path(blob.name).name]=OrderedDict()
                        collect_file_in_ord[Path(blob.name).name]['file_exist_exclude']=self.ingstn_dict[ingstn_index]['file_exist_err_msg_exclude_flg']
                        collect_file_in_ord[Path(blob.name).name]['src_gcs_bucket_path']=lnd_gcs_full_path
                        collect_file_in_ord[Path(blob.name).name]['file_pattern']=self.ingstn_dict[ingstn_index]['file_pattrn']
                        collect_file_in_ord[Path(blob.name).name]['arch_gcs_bucket_path']=self.fdp_ingstn_arch_gcs
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_bucket']=parsed_url.netloc 
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_path']=parsed_url.path[1:]
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_file_name']=Path(blob.name).name
                        arch_parsed_url=urlparse(self.fdp_ingstn_arch_gcs)
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_bucket']=arch_parsed_url.netloc 
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_path']=arch_parsed_url.path[1:]
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_file_name']=Path(blob.name).name
                        collect_file_in_ord[Path(blob.name).name]['src_srvr_path']=self.ingstn_dict[ingstn_index]['extrnl_srvr_file_path']
                        collect_file_in_ord[Path(blob.name).name]['secret_id']=self.fdp_secret_id
                        collect_file_in_ord[Path(blob.name).name]['secret_ver']=self.fdp_secret_version
                        collect_file_in_ord[Path(blob.name).name]['server_type']=self.fdp_extrnl_srvr_typ
                        collect_file_in_ord[Path(blob.name).name]['server_nm']=self.fdp_ingstn_jdbc_srvr_nm
                        collect_file_in_ord[Path(blob.name).name]['server_usr_id']=self.fdp_ingstn_jdbc_usr_id
                        if self.fdp_extrnl_srvr_typ.lower()=='azure':
                            collect_file_in_ord[Path(blob.name).name]['azure_tenant_id']=self.fdp_tenant_id
                        else:
                            collect_file_in_ord[Path(blob.name).name]['azure_tenant_id']=''
                        if self.ingstn_dict[ingstn_index]['file_exist_err_msg_exclude_flg']=='N':
                            mndatry_flg='Y'
                        else:
                            non_mndatry_flg='Y'
                    else:        
                        collect_file_in_ord[Path(blob.name).name]=OrderedDict()
                        collect_file_in_ord[Path(blob.name).name]['file_exist_exclude']=self.ingstn_dict[ingstn_index]['file_exist_err_msg_exclude_flg']
                        collect_file_in_ord[Path(blob.name).name]['src_gcs_bucket_path']=lnd_gcs_full_path
                        collect_file_in_ord[Path(blob.name).name]['file_pattern']=self.ingstn_dict[ingstn_index]['file_pattrn']
                        collect_file_in_ord[Path(blob.name).name]['arch_gcs_bucket_path']=self.ingstn_dict[ingstn_index]['egress_gcs_arch_bckt']
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_bucket']=parsed_url.netloc
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_path']=parsed_url.path[1:]
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_file_name']=Path(blob.name).name
                        arch_parsed_url=urlparse(self.ingstn_dict[ingstn_index]['egress_gcs_arch_bckt'] )
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_bucket']=arch_parsed_url.netloc 
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_path']=arch_parsed_url.path[1:]
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_file_name']=Path(blob.name).name
                        collect_file_in_ord[Path(blob.name).name]['src_srvr_path']=self.ingstn_dict[ingstn_index]['extrnl_srvr_file_path']
                        collect_file_in_ord[Path(blob.name).name]['secret_id']=self.ingstn_dict[ingstn_index]['extrnl_srvr_secret_id']
                        collect_file_in_ord[Path(blob.name).name]['secret_ver']=self.ingstn_dict[ingstn_index]['extrnl_srvr_secret_version']
                        collect_file_in_ord[Path(blob.name).name]['server_type']=self.ingstn_dict[ingstn_index]['extrnl_srvr_typ']
                        collect_file_in_ord[Path(blob.name).name]['server_nm']=self.ingstn_dict[ingstn_index]['extrnl_jdbc_srvr_nm']
                        collect_file_in_ord[Path(blob.name).name]['server_usr_id']=self.ingstn_dict[ingstn_index]['extrnl_srvr_usr_id'] 
                        if self.ingstn_dict[ingstn_index]['extrnl_srvr_typ'].lower()=='azure':
                            collect_file_in_ord[Path(blob.name).name]['azure_tenant_id']=self.ingstn_dict[ingstn_index]['azure_tenant_id']
                        else:
                            collect_file_in_ord[Path(blob.name).name]['azure_tenant_id']=''
                        if self.ingstn_dict[ingstn_index]['file_exist_err_msg_exclude_flg']=='N':
                            mndatry_flg='Y'
                        else:
                            non_mndatry_flg='Y'
                    file_count=file_count-1
                elif self.ingstn_dict[ingstn_index]['file_pattrn'] in Path(blob.name).name and num_of_file_to_prcs_flag=='N':
                    if self.fdp_extrnl_srvr_connct_flg == 'Y' or self.fdp_extrnl_srvr_connct_flg == 'y':
                        collect_file_in_ord[Path(blob.name).name]=OrderedDict()
                        collect_file_in_ord[Path(blob.name).name]['file_exist_exclude']=self.ingstn_dict[ingstn_index]['file_exist_err_msg_exclude_flg']
                        collect_file_in_ord[Path(blob.name).name]['src_gcs_bucket_path']=lnd_gcs_full_path
                        collect_file_in_ord[Path(blob.name).name]['file_pattern']=self.ingstn_dict[ingstn_index]['file_pattrn']
                        collect_file_in_ord[Path(blob.name).name]['arch_gcs_bucket_path']=self.fdp_ingstn_arch_gcs
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_bucket']=parsed_url.netloc 
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_path']=parsed_url.path[1:]
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_file_name']=Path(blob.name).name
                        arch_parsed_url=urlparse(self.fdp_ingstn_arch_gcs)
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_bucket']=arch_parsed_url.netloc 
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_path']=arch_parsed_url.path[1:]
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_file_name']=Path(blob.name).name
                        collect_file_in_ord[Path(blob.name).name]['src_srvr_path']=self.ingstn_dict[ingstn_index]['extrnl_srvr_file_path']
                        collect_file_in_ord[Path(blob.name).name]['secret_id']=self.fdp_secret_id
                        collect_file_in_ord[Path(blob.name).name]['secret_ver']=self.fdp_secret_version
                        collect_file_in_ord[Path(blob.name).name]['server_type']=self.fdp_extrnl_srvr_typ
                        collect_file_in_ord[Path(blob.name).name]['server_nm']=self.fdp_ingstn_jdbc_srvr_nm
                        collect_file_in_ord[Path(blob.name).name]['server_usr_id']=self.fdp_ingstn_jdbc_usr_id
                        if self.fdp_extrnl_srvr_typ.lower()=='azure':
                            collect_file_in_ord[Path(blob.name).name]['azure_tenant_id']=self.fdp_tenant_id
                        else:
                            collect_file_in_ord[Path(blob.name).name]['azure_tenant_id']=''
                        if self.ingstn_dict[ingstn_index]['file_exist_err_msg_exclude_flg']=='N':
                            mndatry_flg='Y'
                        else:
                            non_mndatry_flg='Y'
                    else:        
                        collect_file_in_ord[Path(blob.name).name]=OrderedDict()
                        collect_file_in_ord[Path(blob.name).name]['file_exist_exclude']=self.ingstn_dict[ingstn_index]['file_exist_err_msg_exclude_flg']
                        collect_file_in_ord[Path(blob.name).name]['src_gcs_bucket_path']=lnd_gcs_full_path
                        collect_file_in_ord[Path(blob.name).name]['file_pattern']=self.ingstn_dict[ingstn_index]['file_pattrn']
                        collect_file_in_ord[Path(blob.name).name]['arch_gcs_bucket_path']=self.ingstn_dict[ingstn_index]['egress_gcs_arch_bckt']
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_bucket']=parsed_url.netloc 
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_path']=parsed_url.path[1:]
                        collect_file_in_ord[Path(blob.name).name]['gcs_src_file_name']=Path(blob.name).name
                        arch_parsed_url=urlparse(self.ingstn_dict[ingstn_index]['egress_gcs_arch_bckt'] )
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_bucket']=arch_parsed_url.netloc 
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_path']=arch_parsed_url.path[1:]
                        collect_file_in_ord[Path(blob.name).name]['gcs_arch_file_name']=Path(blob.name).name
                        collect_file_in_ord[Path(blob.name).name]['src_srvr_path']=self.ingstn_dict[ingstn_index]['extrnl_srvr_file_path']
                        collect_file_in_ord[Path(blob.name).name]['secret_id']=self.ingstn_dict[ingstn_index]['extrnl_srvr_secret_id']
                        collect_file_in_ord[Path(blob.name).name]['secret_ver']=self.ingstn_dict[ingstn_index]['extrnl_srvr_secret_version']
                        collect_file_in_ord[Path(blob.name).name]['server_type']=self.ingstn_dict[ingstn_index]['extrnl_srvr_typ']
                        collect_file_in_ord[Path(blob.name).name]['server_nm']=self.ingstn_dict[ingstn_index]['extrnl_jdbc_srvr_nm']
                        collect_file_in_ord[Path(blob.name).name]['server_usr_id']=self.ingstn_dict[ingstn_index]['extrnl_srvr_usr_id'] 
                        if self.ingstn_dict[ingstn_index]['extrnl_srvr_typ'].lower()=='azure':
                            collect_file_in_ord[Path(blob.name).name]['azure_tenant_id']=self.ingstn_dict[ingstn_index]['azure_tenant_id']
                        else:
                            collect_file_in_ord[Path(blob.name).name]['azure_tenant_id']=''
                        if self.ingstn_dict[ingstn_index]['file_exist_err_msg_exclude_flg']=='N':
                            mndatry_flg='Y'
                        else:
                            non_mndatry_flg='Y'
                #print(collect_file_in_ord)
            if self.ingstn_dict[ingstn_index]['file_exist_err_msg_exclude_flg']=='N':
                if mndatry_flg=='Y':
                    self.gcs_egress_mndatry_exist_fle_lst.append(self.ingstn_dict[ingstn_index]['file_pattrn'])
                elif mndatry_flg=='N':
                     self.gcs_egress_mndatry_missing_fle_lst.append(self.ingstn_dict[ingstn_index]['file_pattrn'])
                     self.gcs_egress_mndatry_fle_bndle_flg='Y'
            if self.ingstn_dict[ingstn_index]['file_exist_err_msg_exclude_flg']=='Y':
                if non_mndatry_flg=='N':
                    self.gcs_egress_fle_non_mndatry_missing_cnt=self.gcs_egress_fle_non_mndatry_missing_cnt+1
                    self.gcs_egress_fle_non_mndatry_missing_lst.append(self.ingstn_dict[ingstn_index]['file_pattrn'])

            self.egress_collect_file_in_ord.update(collect_file_in_ord)
                #print(self.egress_collect_file_in_ord)
    except:
        return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))    
    return return_message


def jdbc_src_incremental_val(self,src_tbl,trgt_tbl,jdbc_src_incrmnt_col,src_obj_col_datatyp):
    
    """
    Prepares the incremental value for JDBC source ingestion.

    Args:
        src_tbl (str): Source table name.
        trgt_tbl (str): Target table name.
        jdbc_src_incrmnt_col (str): Incremental column name.
        src_obj_col_datatyp (str): Data type of the source object column.

    Returns:
        str: Status message indicating success or failure.
    """
    from google.cloud import bigquery
    import os
    import traceback
    import re
    return_message='success'
    try:
        c=bigquery.Client()
        qry="select src_obj_col_max_val from "+self.fdl_src_incrmnt_col_val_full_path+" where src_obj_nm_1='"+src_tbl+"' and trgt_tbl_nm='"+trgt_tbl+"' and src_obj_col_nm='"+jdbc_src_incrmnt_col+"'"
        rs_qry=c.query(qry).result()
            
        if rs_qry.total_rows > 0:
            for r in rs_qry:
                self.jdbc_where_clause=" where "+jdbc_src_incrmnt_col+" > cast('"+r.src_obj_col_max_val+"' as "+src_obj_col_datatyp+") "
        else:
            if src_obj_col_datatyp.lower()=='date':
                self.jdbc_where_clause=" where "+jdbc_src_incrmnt_col+" > cast('1900-01-01' as date) "
            elif src_obj_col_datatyp.lower()=='timestamp':
                self.jdbc_where_clause=" where "+jdbc_src_incrmnt_col+" > cast('1900-01-01 00:00:01' as timestamp) "
            elif src_obj_col_datatyp.lower()=='integer':
                self.jdbc_where_clause=" where "+jdbc_src_incrmnt_col+" > cast('0' as integer) "
    except:
        print(traceback.format_exc())
        return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
    return return_message


def jdbc_src_trgt_sel_stmt_prep(self,src_tbl,trgt_tbl,partition_col,incremental_flg,jdbc_src_incrmnt_col,num_of_partition,extrnl_srvr_typ):
        """
    Prepares the SQL statement for selecting data from the source table for ingestion.

    Args:
        src_tbl (str): Source table name.
        trgt_tbl (str): Target table name.
        partition_col (str): Column used for partitioning.
        incremental_flg (str): Flag indicating if the ingestion is incremental.
        jdbc_src_incrmnt_col (str): Incremental column name.
        num_of_partition (int): Number of partitions.
        extrnl_srvr_typ (str): External server type.

    Returns:
        str: Status message indicating success or failure.
        """
        from google.cloud import bigquery
        import os
        import traceback
        from pyspark.sql.types import StructType, StructField, StringType
        from collections import OrderedDict
        import re
        return_message='success'
        try:
            c=bigquery.Client()
            self.jdbc_src_sql=''
            self.jdbc_src_rec_cnt_sql=''
            self.jdbc_trgt_sql=OrderedDict()
            self.jdbc_where_clause=''
            self.jdbc_incrmnt_col_nm=''
            self.jdbc_src_incrmnt_col_nm=''
            qry="select src_obj_col_nm,trgt_tbl_col_nm,src_obj_col_datatyp,src_col_key_ind,src_tbl_alias_col_nm,src_tbl_col_custm_cnvrt from "+self.fdl_src_trgt_mapping_full_path+" where src_obj_nm_1='"+src_tbl+"' and trgt_tbl_nm='"+trgt_tbl+"' and actv_flg='Y' order by ordinal_position asc"
        
            rs_qry=c.query(qry).result()
            for r in rs_qry:
                if r.src_tbl_alias_col_nm==None or r.src_tbl_alias_col_nm=='':
                    #below code can be removed once sql server is extract is achieved thru jdbc
                    #if extrnl_srvr_typ.lower()=='sqlserver':
                    #    self.jdbc_src_sql=self.jdbc_src_sql+"cast("+r.src_obj_col_nm+" as varchar(max)) "+r.src_obj_col_nm+","
                    #    self.jdbc_trgt_sql[r.src_obj_col_nm]=r.trgt_tbl_col_nm
                    #else:
                    if r.src_tbl_col_custm_cnvrt==None or r.src_tbl_col_custm_cnvrt=='':
                        self.jdbc_src_sql=self.jdbc_src_sql+r.src_obj_col_nm+","
                        self.jdbc_trgt_sql[r.src_obj_col_nm]=r.trgt_tbl_col_nm
                    else:
                        self.jdbc_src_sql=self.jdbc_src_sql+r.src_tbl_col_custm_cnvrt+" as "+r.src_obj_col_nm+","
                        self.jdbc_trgt_sql[r.src_obj_col_nm]=r.trgt_tbl_col_nm
                else:
                    #if extrnl_srvr_typ.lower()=='sqlserver':
                    #    self.jdbc_src_sql=self.jdbc_src_sql+"cast("+r.src_obj_col_nm+" as varchar(max)) as "+r.src_tbl_alias_col_nm+","
                    #    self.jdbc_trgt_sql[r.src_tbl_alias_col_nm]=r.trgt_tbl_col_nm
                    #else:
                    if r.src_tbl_col_custm_cnvrt==None or r.src_tbl_col_custm_cnvrt=='':
                        self.jdbc_src_sql=self.jdbc_src_sql+r.src_obj_col_nm+" as "+r.src_tbl_alias_col_nm+","
                        self.jdbc_trgt_sql[r.src_tbl_alias_col_nm]=r.trgt_tbl_col_nm
                    else:
                        self.jdbc_src_sql=self.jdbc_src_sql+r.src_tbl_col_custm_cnvrt+" as "+r.src_tbl_alias_col_nm+","
                        self.jdbc_trgt_sql[r.src_tbl_alias_col_nm]=r.trgt_tbl_col_nm
                if incremental_flg == 'Y' and r.src_obj_col_nm==jdbc_src_incrmnt_col:
                    return_message=jdbc_src_incremental_val(self,src_tbl,trgt_tbl,jdbc_src_incrmnt_col,r.src_obj_col_datatyp)
                if incremental_flg in ('c','C','y','Y') and r.src_col_key_ind in ('i','I'):
                    self.jdbc_incrmnt_col_nm=r.trgt_tbl_col_nm
                    self.jdbc_src_incrmnt_col_nm=r.src_obj_col_nm
            if return_message=='success':    
                if partition_col != 'NA' and incremental_flg=='N':
                    if extrnl_srvr_typ.lower()=='teradata':
                        self.jdbc_src_sql="(select HASHAMP(HASHBUCKET(HASHROW("+partition_col+"))) MOD "+str(num_of_partition)+" as numpar,"+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+") q"
                        self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+") q"
                    elif extrnl_srvr_typ.lower()=='mysql':
                        self.jdbc_src_sql="(select (row_number() over(partition by "+partition_col+")) MOD "+str(num_of_partition)+" as numpar,"+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+") q"
                        self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+") q"
                    elif extrnl_srvr_typ.lower()=='sqlserver':
                        self.jdbc_src_sql="(select (row_number() over(partition by "+partition_col+")) MOD "+str(num_of_partition)+" as numpar,"+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+") q"
                        self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+") q"
                elif partition_col == 'NA' and incremental_flg=='N':
                    #below if condition for sqlserver is added since we are using SQLAlchemy it does not support
                    # derived table syntax. onec JDBC is enabled for SQL server then we can remove the below if condition
                    if extrnl_srvr_typ.lower()=='sqlserver':
                        self.jdbc_src_sql="select "+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+" " 
                        self.jdbc_src_rec_cnt_sql="select count(*) cnt from "+src_tbl+" "
                    elif extrnl_srvr_typ.lower()=='oracle':
                        self.jdbc_src_sql="(select "+self.jdbc_src_sql[:-1]+ \
                        " from "+src_tbl+" ) q" 
                        self.jdbc_src_rec_cnt_sql=src_tbl
                    else:
                        self.jdbc_src_sql="(select "+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+" ) q" 
                        self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+") q"
                elif partition_col != 'NA' and incremental_flg=='Y':
                    if extrnl_srvr_typ.lower()=='teradata':
                        self.jdbc_src_sql="(select HASHAMP(HASHBUCKET(HASHROW("+partition_col+"))) MOD "+str(num_of_partition)+" as numpar,"+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+self.jdbc_where_clause+") q"
                        self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+self.jdbc_where_clause+") q"
                    elif extrnl_srvr_typ.lower()=='mysql':
                        self.jdbc_src_sql="(select (row_number over(partition by "+partition_col+")) MOD "+str(num_of_partition)+" as numpar,"+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+self.jdbc_where_clause+") q"
                        self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+self.jdbc_where_clause+") q"
                    elif extrnl_srvr_typ.lower()=='sqlserver':
                        self.jdbc_src_sql="(select (row_number over(partition by "+partition_col+")) MOD "+str(num_of_partition)+" as numpar,"+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+self.jdbc_where_clause+") q"
                        self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+self.jdbc_where_clause+") q"
                elif partition_col == 'NA' and incremental_flg=='Y':
                    self.jdbc_src_sql="(select "+self.jdbc_src_sql[:-1]+                     " from "+src_tbl+self.jdbc_where_clause+") q"
                    self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+self.jdbc_where_clause+") q"
                elif partition_col != 'NA' and incremental_flg=='C':
                    if extrnl_srvr_typ.lower()=='teradata':
                        self.jdbc_src_sql="(select HASHAMP(HASHBUCKET(HASHROW("+partition_col+"))) MOD "+str(num_of_partition)+" as numpar,"+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+" where "+jdbc_src_incrmnt_col+") q"
                        self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+" where "+jdbc_src_incrmnt_col+") q"
                    elif extrnl_srvr_typ.lower()=='mysql':
                        self.jdbc_src_sql="(select (row_number over(partition by "+partition_col+")) MOD "+str(num_of_partition)+" as numpar,"+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+" where "+jdbc_src_incrmnt_col+") q"
                        self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+" where "+jdbc_src_incrmnt_col+") q"
                    elif extrnl_srvr_typ.lower()=='sqlserver':
                        self.jdbc_src_sql="(select (row_number over(partition by "+partition_col+")) MOD "+str(num_of_partition)+" as numpar,"+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+" where "+jdbc_src_incrmnt_col+") q"
                        self.jdbc_src_rec_cnt_sql="(select count(*) cnt from "+src_tbl+" where "+jdbc_src_incrmnt_col+") q"
    #belwo code is added for temporary purpose to use custom where cluae in sql alchemy. once JDBC is enabled we need to remove this logic
                elif partition_col == 'NA' and incremental_flg=='C':
                    if extrnl_srvr_typ.lower()=='sqlserver':
                        self.jdbc_src_sql="select "+self.jdbc_src_sql[:-1]+                         " from "+src_tbl+" where "+jdbc_src_incrmnt_col 
                        self.jdbc_src_rec_cnt_sql="select count(*) cnt from "+src_tbl+" where "+jdbc_src_incrmnt_col
        except:
            print(traceback.format_exc())
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
        
    
def jdbc_tbl_ingestion_process(self):
        """
    Processes the ingestion of data from a JDBC source to a target table in BigQuery.

    Returns:
        str: Status message indicating success or failure.
        """
        import os
        import traceback
        from datetime import datetime
        import re
        from google.cloud import bigquery
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import col,from_json
        from pyspark.sql.functions import expr
        from pyspark.sql.types import StructType, StructField, StringType
        import pyspark.sql.functions as F
        from commonDatabaseConnector import DatabaseConnector
        from security import securityUtil
        securityUtil_instance = securityUtil
        from commonUtil import commonUtil
        return_message='success'
        secret_val=''
        ## you can ingestion in one job only from one JDBC server type so Credential extract can happen one time and can be leveraged multiple times.
        return_message,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
        if return_message=='success':
            secret_val=self.non_private_entry_key.strip()
            print(self.jdbc_src_sql)
            print(self.jdbc_trgt_sql)
            i=0
            j=len(self.ingstn_dict)
            params = {
                                'server_database': self.fdp_ingstn_jdbc_srvr_nm,
                                'user': self.fdp_ingstn_jdbc_usr_id,
                                'password': secret_val
                                }
            while i < j:
                try:
                    connct_key_temp=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
                    job_strt_ts = datetime.now()
                    lnd_ts_col_typ=self.getDataTypes(self.ingstn_dict[i]['prjct_nm'],
                                      self.ingstn_dict[i]['dtst_nm'],
                                      self.ingstn_dict[i]['tbl_nm'],'lnd_rec_insrt_ts')
                    print('lnd_ts_col_typ',lnd_ts_col_typ)
                    if lnd_ts_col_typ == 'STRING':
                        lnd_rec_insrt_ts_temp = str(job_strt_ts) 
                    if lnd_ts_col_typ == 'TIMESTAMP':
                        lnd_rec_insrt_ts_temp = job_strt_ts 
                    partition_col=self.ingstn_dict[i]['jdbc_src_parttn_col']
                    fet_size=0
                    if self.ingstn_dict[i]['jdbc_fetch_size'] <=0:
                        fet_size=50000
                    else:
                        fet_size=self.ingstn_dict[i]['jdbc_fetch_size']
                    if partition_col == None or partition_col == '':
                        partition_col='NA'
                    if self.ingstn_dict[i]['jdbc_num_of_parttn'] == None:
                        num_of_partition=0
                    else:
                        num_of_partition=self.ingstn_dict[i]['jdbc_num_of_parttn']
                        
                    incremental_flg=self.ingstn_dict[i]['jdbc_src_incrmnt_flg']
                    if incremental_flg==None or incremental_flg== '':
                        incremental_flg='N'
                    else:
                        incremental_flg=incremental_flg.upper()
                    return_message=jdbc_src_trgt_sel_stmt_prep(self,self.ingstn_dict[i]['src_tbl_full_path'],self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],partition_col,incremental_flg,self.ingstn_dict[i]['jdbc_src_incrmnt_col'],num_of_partition,self.fdp_extrnl_srvr_typ)
                    if return_message == 'success':
                        print(self.jdbc_src_sql)
                        print("above is self.jdbc_src_sql")
                        print(self.jdbc_trgt_sql)
                        print("above is self.jdbc_trgt_sql")
                        print(self.jdbc_where_clause)
                        print("above is jdbc_where_clause")
                        rec_cnt=0
                        print('self.jdbc_trgt_sql.items()')
                        print(self.jdbc_trgt_sql.items())
                        for key1,val1 in self.jdbc_trgt_sql.items():
                            print(key1,' ',val1)
                        if self.fdp_extrnl_srvr_typ.lower()=='sqlserver':
                            connector = DatabaseConnector(self, **params)
                            df_rec_chk = connector.get_rec_cnt_dataframe(self.jdbc_src_rec_cnt_sql)
                        else:
                            df_rec_chk=self.hiveContext.read.format('jdbc')                                 .option("url",self.fdp_ingstn_jdbc_srvr_nm)                                 .option("dbtable", self.jdbc_src_rec_cnt_sql)                                 .option("user",self.fdp_ingstn_jdbc_usr_id)                                 .option("password",secret_val)                                 .option("driver",self.fdp_jdbc_driver)                                 .load()
                        #print(df_rec_chk.collect()[0])
                        print('rec_check')
                        rec_cnt=0
                        if self.fdp_extrnl_srvr_typ.lower()=='oracle':
                            rec_cnt = df_rec_chk.count()
                        else:
                            rec_cnt=int(df_rec_chk.collect()[0]['cnt'])
                        print(rec_cnt)
                        if rec_cnt > 0:
                            if partition_col=='NA':
                                if self.fdp_extrnl_srvr_typ.lower()=='sqlserver':
                                    connector = DatabaseConnector(self, **params)
                                    df_temp = connector.get_dataframe(self.jdbc_src_sql)
                                else:
                                    df =  self.hiveContext.read.format('jdbc')                                     .option("url",self.fdp_ingstn_jdbc_srvr_nm)                                     .option("dbtable", self.jdbc_src_sql)                                     .option("fetchsize", fet_size)                                     .option("inferSchema", "false")                                     .option("stringtype", "string")                                     .option("user",self.fdp_ingstn_jdbc_usr_id)                                     .option("password",secret_val)                                     .option("driver",self.fdp_jdbc_driver)                                     .load()
                                    
                                    df_temp=df.select([col(src_col).cast("string").alias(trgt_col) for src_col,trgt_col in self.jdbc_trgt_sql.items()])
                            else:
                                if self.fdp_extrnl_srvr_typ.lower()=='sqlserver':
                                    connector = DatabaseConnector(self, **params)
                                    df_temp = connector.get_dataframe(self.jdbc_src_sql)
                                else:
                                    df =  self.hiveContext.read.format('jdbc')                                     .option("url",self.fdp_ingstn_jdbc_srvr_nm)                                     .option("dbtable", self.jdbc_src_sql)                                     .option("fetchsize", fet_size)                                     .option("partitionColumn", 'numpar')                                     .option("lowerBound", 0)                                     .option("upperBound", num_of_partition-1)                                     .option("numPartitions", num_of_partition)                                     .option("inferSchema", "false")                                     .option("stringtype", "string")                                     .option("user",self.fdp_ingstn_jdbc_usr_id)                                     .option("password",secret_val)                                     .option("driver",self.fdp_jdbc_driver)                                     .load()
                                    
                                    df_temp=df.select([col(src_col).cast("string").alias(trgt_col) for src_col,trgt_col in self.jdbc_trgt_sql.items()])
                            #df.show()
                            #df.printSchema()
                            #df_temp=df.select([col(src_col).cast("string").alias(trgt_col) for src_col,trgt_col in self.jdbc_trgt_sql.items()])
                            #df_temp.show()
                            #df_temp.printSchema()
                            #df1=df.select([col(column_name).alias(new_column_name) for column_name, new_column_name in zip(df.columns,self.jdbc_trgt_sql.fieldNames())])
                            commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                            self.md5_string=commonUtil_class.Md5_string_formation(self.ingstn_dict[i]['prjct_nm'],self.ingstn_dict[i]['dtst_nm'],self.ingstn_dict[i]['tbl_nm'],self.ingstn_dict[i]['num_of_columns'],self.ingstn_dict[i]['md5_col_exclusion'],self.ingstn_dict[i]['md5_col_inclusive'])
                            print(self.md5_string)
                            df1=df_temp.withColumn("connct_key",F.lit(connct_key_temp)).withColumn("lnd_rec_insrt_ts",F.lit(lnd_rec_insrt_ts_temp))
                            #df1.show()
                            df1.printSchema()
                            df1.registerTempTable("pydf1")
                            pyspark_sql=''
                            if self.my_dict[self.ingstn_dict[i]['col_refrn_nm']] in self.encrypt_col_dict:
                                select_sql_col=''
                                for sel_col in df1.columns:
                                    if sel_col in self.encrypt_col_dict[self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]]:
                                        select_sql_col=select_sql_col+self.encrypt_col_dict[self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]][sel_col]+","
                                    else:
                                        select_sql_col=select_sql_col+sel_col+","
                                pyspark_sql="select "+select_sql_col+self.md5_string+" from pydf1"
                            else:
                                pyspark_sql="select *,"+self.md5_string+" from pydf1"
                            df2=self.hiveContext.sql(pyspark_sql)
                            df2.printSchema()
                            if self.extrnl_prjct_ind not in ('Y','y'):
                                df2.write                                 .format("bigquery")                                 .mode("append")                                 .option("project",self.ingstn_dict[i]['prjct_nm'])                                 .option("table",self.ingstn_dict[i]['tbl_nm'])                                 .option("dataset",self.ingstn_dict[i]['dtst_nm'])                                 .save()
                            else:
                                df2.write                                 .format("bigquery")                                 .mode("overwrite")                                 .option("project",self.ingstn_dict[i]['prjct_nm'])                                 .option("table",self.ingstn_dict[i]['tbl_nm'])                                 .option("dataset",self.ingstn_dict[i]['dtst_nm'])                                 .save()
                            trgt_rec_cnt=0
                            min_val=''
                            status=''
                            err_msg=''
                            c=bigquery.Client()
                            lnd_rec_insrt_ts_temp = str(lnd_rec_insrt_ts_temp)
                            if self.ingstn_dict[i]['jdbc_src_incrmnt_flg'].lower() in ('c','y'):
                                qry1="select min("+self.jdbc_incrmnt_col_nm+") min_val,max("+self.jdbc_incrmnt_col_nm+") max_val,count(*) trgt_rec_cnt from "+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+" where connct_key='"+connct_key_temp+"' and cast(lnd_rec_insrt_ts as timestamp)=cast('"+lnd_rec_insrt_ts_temp+"' as timestamp)"
                                rs_qry1=c.query(qry1).result()
                            else:
                                qry1="select count(*) trgt_rec_cnt from "+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+" where connct_key='"+connct_key_temp+"' and cast(lnd_rec_insrt_ts as timestamp)=cast('"+lnd_rec_insrt_ts_temp+"' as timestamp)"
                                rs_qry1=c.query(qry1).result()
                            for r in rs_qry1:
                                trgt_rec_cnt=r.trgt_rec_cnt
                                if self.ingstn_dict[i]['jdbc_src_incrmnt_flg'].lower() in ('c','y') and rec_cnt == trgt_rec_cnt:
                                    qry_del="delete from "+self.fdl_src_incrmnt_col_val_full_path+" where src_obj_nm_1='"+self.ingstn_dict[i]['src_tbl_full_path']+"' and trgt_tbl_nm='"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"' and src_obj_col_nm='"+self.jdbc_src_incrmnt_col_nm+"'"
                                    rs_qry_del=c.query(qry_del).result()
                                    qry_insrt="insert into "+self.fdl_src_incrmnt_col_val_full_path+" (src_obj_nm_1,trgt_tbl_nm,src_obj_col_nm,src_obj_col_min_val,src_obj_col_max_val,lnd_connct_key) values ('"+self.ingstn_dict[i]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"','"+self.jdbc_src_incrmnt_col_nm+"','"+str(r.min_val)+"','"+str(r.max_val)+"','"+connct_key_temp+"')"
                                    rs_qry_insrt=c.query(qry_insrt).result()
                            if rec_cnt != trgt_rec_cnt:
                                status='Abend'
                                err_msg='Source Record count and Target record count are not matching'
                            else:
                                status='completed'
                                err_msg='NA'
                            sql100="insert into "+self.ingst_abc_tbl_full_path+" values('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"                            +self.ingstn_dict[i]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,                            "+str(rec_cnt)+","+str(trgt_rec_cnt)+                            ",'"+self.yarn_app_id+"','"+connct_key_temp+"','"+status+"','"+err_msg+"',cast('"+lnd_rec_insrt_ts_temp+"' as datetime)                            ,current_datetime,null,null)"
                            rs_sql100=c.query(sql100).result()
                            if status=='completed':
                                sql1001="insert into "+self.fdl_src_cnf_enr_lnk_tbl_full_path+"                                 (lnd_grp_prcs_nm,lnd_prcs_nm,lnd_col_refrn_nm,lnd_job_strt_ts,lnd_connct_key,                                lnd_src_obj_nm,lnd_tot_rec_cnt) values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[i]['col_refrn_nm']+"',                                cast('"+lnd_rec_insrt_ts_temp+"' as datetime),'"+connct_key_temp+"','"+self.ingstn_dict[i]['src_tbl_full_path']+"',"+str(trgt_rec_cnt)+")"
                                rs_sql1001=c.query(sql1001).result()
                        else:
                            lnd_rec_insrt_ts_temp = str(lnd_rec_insrt_ts_temp)
                            c=bigquery.Client()
                            sql100="insert into "+self.ingst_abc_tbl_full_path+" values('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"                            +self.ingstn_dict[i]['src_tbl_full_path']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"',null,"+str('0')+","+str('0')+                            ",'"+self.yarn_app_id+"','"+connct_key_temp+"','completed','Source has zero records',cast('"+lnd_rec_insrt_ts_temp+"' as datetime)                            ,current_datetime,null,null)"
                            rs_sql100=c.query(sql100).result()
                except:
                    print(traceback.format_exc())
                    return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                    break
                i=i+1
            if return_message=='success':
                return_message=final_ingstn_job_status_update(self)
        return return_message

def process_endpoint(api_execute,url,file_pattrn,sheet_name,rows_to_skip):
        import time
        import commonParser as cp
        time.sleep(2)  # Add sleep interval
    
        cmd=url
        output_json=api_execute.curl_executor(cmd)
        df_delta = cp.nested_json_to_df(output_json,file_pattrn,sheet_name,rows_to_skip)        
 
        return df_delta

def api_ingestion(self):
        """
    Handles the ingestion of data from an API into a target table in BigQuery.

    Returns:
        str: Status message indicating success or failure.
        """
        from commonAPICall import APICall
        import xml.dom.minidom
        import ast
        import requests
        from pyspark.sql.window import Window
        import pyspark.sql.functions as fx
        from pyspark.sql.functions import when,col,lit,row_number
        from pyspark import SparkContext 
        from commonUtil import commonUtil
        from security import securityUtil
        securityUtil_instance = securityUtil
        from datetime import datetime
        from google.cloud import bigquery
        import subprocess
        import traceback
        import re
        import pandas as pd
        import json
        import concurrent.futures
        
        client=bigquery.Client()
        return_message='success'
        try:

            i=0
            j=len(self.ingstn_dict)
            
            while i < j:
                total_src_rec_cnt=0
                total_trgt_rec_cnt=0
                job_strt_ts=datetime.now()
                lnd_rec_insrt_ts=None
                lnd_ts_col_typ=self.getDataTypes(self.ingstn_dict[i]['prjct_nm'],
                                      self.ingstn_dict[i]['dtst_nm'],
                                      self.ingstn_dict[i]['tbl_nm'],'lnd_rec_insrt_ts')
                print('lnd_ts_col_typ',lnd_ts_col_typ)
                if lnd_ts_col_typ == 'STRING':
                    lnd_rec_insrt_ts = str(job_strt_ts) 
                if lnd_ts_col_typ == 'TIMESTAMP':
                    lnd_rec_insrt_ts = job_strt_ts 
                status=''
                err_msg=''
                token_id=''
                connct_key=''
                
                
                commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                self.md5_string=commonUtil_class.Md5_string_formation(self.ingstn_dict[i]['prjct_nm'],
                                      self.ingstn_dict[i]['dtst_nm'],
                                      self.ingstn_dict[i]['tbl_nm'],
                                      self.ingstn_dict[i]['num_of_columns'],
                                      self.ingstn_dict[i]['md5_col_exclusion'],
                                      self.ingstn_dict[i]['md5_col_inclusive'])

                prjct_nm=self.ingstn_dict[i]['prjct_nm']
                dtst_nme=self.ingstn_dict[i]['dtst_nm']
                tbl_name=self.ingstn_dict[i]['tbl_nm']
                num_of_cols=self.ingstn_dict[i]['num_of_columns']

                # Api call to pega
    #             response = requests.post(url, data=body, headers=dict_header, stream=True)
    #             response_XML = response.text
                # Minidom paser

                api_execute = APICall(self, **self.ingstn_dict[i])

                if self.fdp_api_return_typ=='json':
                    if self.ingstn_dict[i]['file_pattrn'] !='' and self.ingstn_dict[i]['file_pattrn'] !=None:
                        output_json=''
                        return_message='success'
                        azure_token=api_execute.api_auth(self.fdp_tenant_id,self.fdp_ingstn_jdbc_usr_id ,self.fdp_ingstn_jdbc_srvr_nm)
                        if return_message=='success':
                            import commonParser as cp
                            try:
                                index=0
                                total_pages=0
                                page_size=0
                                df=pd.DataFrame()
                                '''if self.ingstn_dict[i]['chnk_sz'] is not None and self.ingstn_dict[i]['chnk_sz']>0:
                                    while True:
                                        page_size=self.ingstn_dict[i]['chnk_sz']
                                        api_endpoint=f"""{self.ingstn_dict[i]['extrnl_srvr_file_path']}&page={index}&size={page_size}"""
                                        print("api_endpoint: ", api_endpoint)
                                        cmd=f"""curl '{api_endpoint}' -H "Authorization: Bearer {azure_token}" """
                                        output_json=api_execute.curl_executor(cmd)
                                        nested_json = json.loads(output_json)
                                        df_nest = pd.DataFrame(nested_json)
                                        total_pages=df_nest['totalPages'].iloc[0]                                        
    #                                     df_delta = cp.nested_json_to_df(output_json,self.ingstn_dict[i]['file_pattrn'])
                                        df_delta = cp.nested_json_to_df(output_json,self.ingstn_dict[i]['file_pattrn'],self.ingstn_dict[i]['sheet_name'],self.ingstn_dict[i]['rows_to_skip'])
                                        df = df.append(df_delta, ignore_index=True)
                                        index += 1
                                        print(f"Total pages: {total_pages}, Current Page: {index}")

                                        if index>=total_pages:
                                            print(f"Fetched all : {total_pages} pages")
                                            break'''
                                if self.ingstn_dict[i]['chnk_sz'] is not None and self.ingstn_dict[i]['chnk_sz']>0:

                                    page_size=self.ingstn_dict[i]['chnk_sz']
                                    cmd=f"""curl '{self.ingstn_dict[i]['extrnl_srvr_file_path']}&page=0&size={page_size}' -H "Authorization: Bearer {azure_token}" """
                                    output_json=api_execute.curl_executor(cmd)
                                    nested_json = json.loads(output_json)
                                    df_nest = pd.DataFrame(nested_json)
                                    total_pages=df_nest['totalPages'].iloc[0] 
                                    auth_bearer=f""" -H "Authorization: Bearer {azure_token}" """
                                    extrnl_srvr_file_path = self.ingstn_dict[i]['extrnl_srvr_file_path']
#                                     print(extrnl_srvr_file_path)
                                    base_api_endpoint = 'curl "{}&page={}&size={}" {}'.format(extrnl_srvr_file_path, "{}", page_size,auth_bearer)
#                                     print(base_api_endpoint)
                                    urls = [base_api_endpoint.format(page) for page in range(total_pages)]
#                                     base_cmd=f"""curl '{self.ingstn_dict[i]['extrnl_srvr_file_path']}&page={}&size={page_size}' -H "Authorization: Bearer {azure_token}" """
#                                     urls = [base_cmd.format(i) for i in range(total_pages)]
#                                     print(urls)
                                    
                                    with concurrent.futures.ThreadPoolExecutor() as executor:
                                        future_to_table = {executor.submit(process_endpoint,api_execute, url,self.ingstn_dict[i]['file_pattrn'],self.ingstn_dict[i]['sheet_name'],self.ingstn_dict[i]['rows_to_skip']): (url) for url in urls}
                                        for future in concurrent.futures.as_completed(future_to_table):
                                            url = future_to_table[future]
                                            try:
                                                df_delta = future.result()
                                                if not df_delta.empty:
                                                    df = df.append(df_delta, ignore_index=True)
                                            except Exception as exc:
                                                #print(f"{tbl_nm} generated an exception: {exc}")
                                                raise ValueError(f"Failed in executing the endpoint : {url} generated an exception: {exc}")
                                else:
                                    api_endpoint=f"""{self.ingstn_dict[i]['extrnl_srvr_file_path']}"""
                                    print("api_endpoint: ", api_endpoint)
                                    cmd=f"""curl '{api_endpoint}' -H "Authorization: Bearer {azure_token}" """
                                    output_json=api_execute.curl_executor(cmd)
                                    df = cp.nested_json_to_df(output_json,self.ingstn_dict[i]['file_pattrn'],self.ingstn_dict[i]['sheet_name'],self.ingstn_dict[i]['rows_to_skip'])
                                print('Total records nested to flat data:  ',len(df))
                            except:
                                return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
                    else:
                        df=api_execute.get_dataframe_json()
#                     return_message=api_src_target_in_valdtn(self,df,**self.ingstn_dict[i])
                    if return_message=='success':                        
                        df_cols = getTableCols(self,prjct_nm,dtst_nme,tbl_name,num_of_cols)
                        df= self.hiveContext.createDataFrame(df,df_cols)
                        columns = df.columns
                        for column in columns:
                            df = df.withColumn(column,fx.when(fx.isnan(fx.col(column)),None).otherwise(fx.col(column)))
                            df = df.withColumn(column, col(column).cast("string"))
                elif self.fdp_api_return_typ=='xml':
                    return_message,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
                    if return_message=='success':
#                         df_cols = self.projConf.df_cols["cols"] 
                        df_cols = getTableCols(self,prjct_nm,dtst_nme,tbl_name,num_of_cols)
                        dtrw=api_execute.get_datarow_xml(df_cols)
                        df = self.hiveContext.createDataFrame(dtrw, df_cols)                       
                if return_message=='success':
                    total_src_rec_cnt=df.count()
                    token_id=self.yarn_app_id+'_'+str(datetime.now()).split('.')[1]
                    connct_key=token_id
#                    lnd_rec_insrt_ts=str(job_strt_ts)
                    df = df.withColumn("CONNCT_KEY", lit(connct_key)) 
                    df = df.withColumn("lnd_REC_INSRT_TS",fx.lit(lnd_rec_insrt_ts))
#                    df = df.withColumn("lnd_REC_INSRT_TS", lit(lnd_rec_insrt_ts))
                    md5_col_exclusion=self.ingstn_dict[i]['md5_col_exclusion']
                    md5_col_inclusive=self.ingstn_dict[i]['md5_col_inclusive']
                    df.registerTempTable("pegaDf")                                
                    pyspark_sql="select *,"+self.md5_string+" from pegaDf"
                    df2=self.hiveContext.sql(pyspark_sql)
                    df2.write.format("bigquery").option("table",prjct_nm+'.'+dtst_nme+'.'+tbl_name).mode("append").save()
                    trgt_cnt_chk_sql="select count(*) rec_cnt from "+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+             " where connct_key='"+connct_key+"'"
                    rs_trgt_cnt_chk_sql=client.query(trgt_cnt_chk_sql).result()
                    if rs_trgt_cnt_chk_sql.total_rows == 1:
                        for rs in rs_trgt_cnt_chk_sql:
                            total_trgt_rec_cnt=rs.rec_cnt
                    if total_trgt_rec_cnt==total_src_rec_cnt:
                        status='completed'
                        err_msg='NA'
                    else:
                        status='Abend'
                        err_msg='Record count between source server and Target tables are not matching'
                    err_rec_sql="insert into "+self.ingst_abc_tbl_full_path+ " values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"','"+self.ingstn_dict[i]['src_tbl_full_path']+"',null,"+str(total_src_rec_cnt)+","+str(total_trgt_rec_cnt)+",'"+self.yarn_app_id+"','"+connct_key+"','"+status+"','"+err_msg+"',cast('"+str(job_strt_ts)+"' as datetime),current_datetime,current_datetime,current_datetime)"
                    rs_err_rec_sql=client.query(err_rec_sql).result()
                    sql_100_lnk="insert into "+self.fdl_src_cnf_enr_lnk_tbl_full_path+" (lnd_grp_prcs_nm,lnd_prcs_nm,lnd_col_refrn_nm,lnd_job_strt_ts,lnd_connct_key,lnd_tot_rec_cnt) values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.ingstn_dict[i]['col_refrn_nm']+"',cast('"+str(job_strt_ts)+"' as datetime),'"+token_id+"',"+str(total_src_rec_cnt)+")"
                    rs_sql_100_lnk=client.query(sql_100_lnk).result()

                i=i+1
            if return_message=='success':    
                return_message=final_ingstn_job_status_update(self)
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))        
        return return_message
    
def delta_to_bigquery_ingstn_process(self):
        """
    Processes the ingestion of data from a Delta Lake table to a target table in BigQuery.

    Returns:
        str: Status message indicating success or failure.
        """
        from datetime import datetime
        from google.cloud import bigquery
        from delta import configure_spark_with_delta_pip
        import pyspark
        from pyspark.sql.functions import col, lit
        from pyspark.sql.types import StringType
        import pyspark.sql.functions as F
        from commonUtil import commonUtil
        bqclient = bigquery.Client()
        from security import securityUtil
        securityUtil_instance = securityUtil
        return_message = 'success'
        i = 0
        j = len(self.ingstn_dict)
        while i < j:
            total_src_rec_cnt = 0
            total_trgt_rec_cnt = 0
            job_strt_ts = datetime.now()
            status = ''
            err_msg = ''
            trgt_tbl_path = self.ingstn_dict[i]['prjct_nm'] + '.' + self.ingstn_dict[i]['dtst_nm'] + '.' +                             self.ingstn_dict[i]['tbl_nm']
            token_id = ''
            connct_key = ''
            lnd_rec_insrt_ts = None
            token_id = self.yarn_app_id + '_' + str(datetime.now()).split('.')[1]
            connct_key = token_id
            lnd_ts_col_typ=self.getDataTypes(self.ingstn_dict[i]['prjct_nm'],
                                      self.ingstn_dict[i]['dtst_nm'],
                                      self.ingstn_dict[i]['tbl_nm'],'lnd_rec_insrt_ts')
            print('lnd_ts_col_typ',lnd_ts_col_typ)
            if lnd_ts_col_typ == 'STRING':
                lnd_rec_insrt_ts = str(job_strt_ts) 
            if lnd_ts_col_typ == 'TIMESTAMP':
                lnd_rec_insrt_ts = job_strt_ts                   

            if self.ingstn_dict[i]['azure_delta_incrmntal_ref_tbl'] !=None and self.ingstn_dict[i]['azure_delta_incrmntal_ref_tbl'] !='':
                return_message=self.delta_incrmntal_val_extract(self.my_dict[self.ingstn_dict[i]['col_refrn_nm']],self.ingstn_dict[i]['azure_delta_incrmntal_ref_tbl'],self.ingstn_dict[i]['jdbc_src_incrmnt_col'],self.ingstn_dict[i]['src_tbl_full_path'])
                if return_message == 'success':
                    if self.delta_prnt_req_id_str=='' and self.delta_req_id_str=='' and self.delta_task_id_str=='':
                        total_src_rec_cnt=0
                        total_trgt_rec_cnt=0
                        status = 'completed'
                        err_msg = 'No records to extract from source as per Water mark reference table '+self.ingstn_dict[i]['azure_delta_incrmntal_ref_tbl']
                        err_rec_sql = "insert into " + self.ingst_abc_tbl_full_path + " values ('" + self.grp_prcs_nm + "','" + self.prcs_nm + "','" +                           self.my_dict[self.ingstn_dict[i]['col_refrn_nm']] + "','" + self.ingstn_dict[i][
                                  'src_tbl_full_path'] + "',null," + str(total_src_rec_cnt) + "," + str(
                            total_trgt_rec_cnt) + ",'" + self.yarn_app_id + "','" + connct_key + "','" + status + "','" + err_msg + "',cast('" + str(
                            job_strt_ts) + "' as datetime),current_datetime,current_datetime,current_datetime)"
                        # print(f"====>> INSERT INTO INGESTION ABC:{err_rec_sql}")
                        rs_err_rec_sql = bqclient.query(err_rec_sql).result()
                    else:
                        commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                        self.md5_string=commonUtil_class.Md5_string_formation(self.ingstn_dict[i]['prjct_nm'],
                                      self.ingstn_dict[i]['dtst_nm'],
                                      self.ingstn_dict[i]['tbl_nm'],
                                      self.ingstn_dict[i]['num_of_columns'],
                                      self.ingstn_dict[i]['md5_col_exclusion'],
                                      self.ingstn_dict[i]['md5_col_inclusive'])
                        azure_path = self.fdp_ingstn_jdbc_srvr_nm
                        container_name = azure_path[8:].split("@")[0]
                        tenant = self.fdp_tenant_id
                        client = self.fdp_ingstn_jdbc_usr_id
                        storage_name = azure_path[8:].split("@")[1].split(".")[0]
                        secret_extraction_success,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
                        secret = self.non_private_entry_key
                        extrnl_srvr_file_path = self.ingstn_dict[i]['extrnl_srvr_file_path']
            
                        builder = pyspark.sql.SparkSession.builder.appName("load-puma-data-to-bigquery")                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")                 .config("spark.jars.packages", "io.delta:delta-core_2.12:2.3.0")
                        spark = configure_spark_with_delta_pip(builder).getOrCreate()
                        spark.conf.set("viewsEnabled", "true")
                        spark.conf.set("materializationDataset", self.staging_dataset_nm)
                        spark.conf.set("materializationProject", self.prjct_nm)
                        spark.conf.set('temporaryGcsBucket', self.sysConf.integratedJobTracker["bigQueryBucket"])
                        spark.conf.set(f"fs.azure.account.auth.type.{storage_name}.dfs.core.windows.net", "OAuth")
                        spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage_name}.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
                        spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_name}.dfs.core.windows.net", client)
                        spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_name}.dfs.core.windows.net", secret)
                        spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{storage_name}.dfs.core.windows.net", f"https://login.microsoftonline.com/{tenant}/oauth2/token")
            
                        print(f"====>>Load delta table from abfss://{container_name}@{storage_name}.dfs.core.windows.net/{self.ingstn_dict[i]['extrnl_srvr_file_path']}{self.ingstn_dict[i]['src_tbl_full_path']}/ to BigQuery:{trgt_tbl_path}")
                        delta_df = spark.read.format("delta").load(f"abfss://{container_name}@{storage_name}.dfs.core.windows.net/{extrnl_srvr_file_path}{self.ingstn_dict[i]['src_tbl_full_path']}/").filter(f"{self.delta_lake_filter_cnd}")
                        for col_name in delta_df.columns:
                            delta_df = delta_df.withColumn(col_name, col(col_name).cast('string'))
            
                        renamed_cols_list=[]
                        for col_name in delta_df.columns:
                            if col_name[0].isdigit() or col_name.lower()=='group':
                                print(f"====>>{col_name}, first character is:{col_name[0]}, rename column by appending with character c")
                                renamed_cols_list.append(f"c{col_name.lower()}")
                            else:
                                renamed_cols_list.append(f"{col_name.lower()}")
            
                        delta_df_renamed=  delta_df.toDF(*renamed_cols_list)
                        # print(f"====>Final colums list: {renamed_cols_list}")
                        rec_cnt = delta_df_renamed.count()
                        print(
                            f"===>>>Current record count in src_table:abfss://{container_name}@{storage_name}.dfs.core.windows.net/{extrnl_srvr_file_path}{self.ingstn_dict[i]['src_tbl_full_path']}/ --> {rec_cnt}")
                        #print(delta_df_renamed.printSchema())
                        delta_df_renamed.registerTempTable("src_tbl")
                        sel_sql_string = ''
                        sel_sql_string = external_tbl_ingstn_sql_preparation(self,trgt_tbl_path)
                        sel_sql_string_wth_audit_cols_nomd5 = "select " + sel_sql_string + "'" + connct_key + "' as connct_key  from src_tbl"
                        print(sel_sql_string_wth_audit_cols_nomd5)
                        df_temp = self.hiveContext.sql(sel_sql_string_wth_audit_cols_nomd5)
                        df_temp=df_temp.withColumn("lnd_rec_insrt_ts",F.lit(lnd_rec_insrt_ts))
                        df_temp.registerTempTable("src_tbl_wth_audit_cols_nomd5")
                        sel_sql_string_wth_audit_cols = "select " + sel_sql_string + "'" + connct_key + "' as connct_key, lnd_rec_insrt_ts,"+self.md5_string + " from src_tbl_wth_audit_cols_nomd5"
                        print(f"===>>Current select string for {trgt_tbl_path} :{sel_sql_string_wth_audit_cols}")
                        df_final = spark.sql(sel_sql_string_wth_audit_cols)
                        total_src_rec_cnt = int(df_final.count())
                        print(f"====>>Load dataframe with {total_src_rec_cnt} records to {trgt_tbl_path}")
                        df_final.write.format('bigquery').option('table', f'{trgt_tbl_path}').mode("append").save()
                        print(f"====>>Load Completed")
                        trgt_cnt_chk_sql = "select count(*) rec_cnt from " + trgt_tbl_path + " where connct_key='" + connct_key + "'"
                        print(f"====>>Load check query: {trgt_cnt_chk_sql}")
                        rs_trgt_cnt_chk_sql = bqclient.query(trgt_cnt_chk_sql).result()
                        status = ''
                        err_msg = ''
                        if rs_trgt_cnt_chk_sql.total_rows == 1:
                            for rs in rs_trgt_cnt_chk_sql:
                                total_trgt_rec_cnt = rs.rec_cnt
                        if total_trgt_rec_cnt == total_src_rec_cnt:
                            status = 'completed'
                            err_msg = 'NA'
                            qry_del="delete from "+self.fdl_src_incrmnt_col_val_full_path+" where src_obj_nm_1='"+self.ingstn_dict[i]['azure_delta_incrmntal_ref_tbl']+"' and trgt_tbl_nm='"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"' and src_obj_col_nm='"+self.ingstn_dict[i]['jdbc_src_incrmnt_col']+"'"
                            print(qry_del)
                            rs_qry_del=bqclient.query(qry_del).result()
                            qry_insrt="insert into "+self.fdl_src_incrmnt_col_val_full_path+" (src_obj_nm_1,trgt_tbl_nm,src_obj_col_nm,src_obj_col_min_val,src_obj_col_max_val,lnd_connct_key) values ('"+self.ingstn_dict[i]['azure_delta_incrmntal_ref_tbl']+"','"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"','"+self.ingstn_dict[i]['jdbc_src_incrmnt_col']+"','"+str(self.delta_incrmnt_new_min_val)+"','"+str(self.delta_incrmnt_new_max_val)+"','"+connct_key+"')"
                            print(qry_insrt)
                            rs_qry_insrt=bqclient.query(qry_insrt).result()
                        else:
                            status = 'Abend'
                            err_msg = 'Record count between source and Target tables are not matching'
                        err_rec_sql = "insert into " + self.ingst_abc_tbl_full_path + " values ('" + self.grp_prcs_nm + "','" + self.prcs_nm + "','" +                           self.my_dict[self.ingstn_dict[i]['col_refrn_nm']] + "','" + self.ingstn_dict[i][
                                  'src_tbl_full_path'] + "',null," + str(total_src_rec_cnt) + "," + str(
                            total_trgt_rec_cnt) + ",'" + self.yarn_app_id + "','" + connct_key + "','" + status + "','" + err_msg + "',cast('" + str(
                            job_strt_ts) + "' as datetime),current_datetime,current_datetime,current_datetime)"
                        # print(f"====>> INSERT INTO INGESTION ABC:{err_rec_sql}")
                        rs_err_rec_sql = bqclient.query(err_rec_sql).result()
            else:
                commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
                self.md5_string=commonUtil_class.Md5_string_formation(self.ingstn_dict[i]['prjct_nm'],
                                      self.ingstn_dict[i]['dtst_nm'],
                                      self.ingstn_dict[i]['tbl_nm'],
                                      self.ingstn_dict[i]['num_of_columns'],
                                      self.ingstn_dict[i]['md5_col_exclusion'],
                                      self.ingstn_dict[i]['md5_col_inclusive'])
                azure_path = self.fdp_ingstn_jdbc_srvr_nm
                container_name = azure_path[8:].split("@")[0]
                tenant = self.fdp_tenant_id
                client = self.fdp_ingstn_jdbc_usr_id
                storage_name = azure_path[8:].split("@")[1].split(".")[0]
                secret_extraction_success,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
                secret = self.non_private_entry_key
                extrnl_srvr_file_path = self.ingstn_dict[i]['extrnl_srvr_file_path']
            
                builder = pyspark.sql.SparkSession.builder.appName("load-puma-data-to-bigquery")                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")                 .config("spark.jars.packages", "io.delta:delta-core_2.12:2.3.0")
                spark = configure_spark_with_delta_pip(builder).getOrCreate()
                spark.conf.set("viewsEnabled", "true")
                spark.conf.set("materializationDataset", self.staging_dataset_nm)
                spark.conf.set("materializationProject", self.prjct_nm)
                spark.conf.set('temporaryGcsBucket', self.sysConf.integratedJobTracker["bigQueryBucket"])
                spark.conf.set(f"fs.azure.account.auth.type.{storage_name}.dfs.core.windows.net", "OAuth")
                spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage_name}.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
                spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_name}.dfs.core.windows.net", client)
                spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_name}.dfs.core.windows.net", secret)
                spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{storage_name}.dfs.core.windows.net", f"https://login.microsoftonline.com/{tenant}/oauth2/token")
            
                print(f"====>>Load delta table from abfss://{container_name}@{storage_name}.dfs.core.windows.net/{self.ingstn_dict[i]['extrnl_srvr_file_path']}{self.ingstn_dict[i]['src_tbl_full_path']}/ to BigQuery:{trgt_tbl_path}")
                delta_df = spark.read.format("delta").load(f"abfss://{container_name}@{storage_name}.dfs.core.windows.net/{extrnl_srvr_file_path}{self.ingstn_dict[i]['src_tbl_full_path']}/")
                for col_name in delta_df.columns:
                    delta_df = delta_df.withColumn(col_name, col(col_name).cast('string'))
            
                renamed_cols_list=[]
                for col_name in delta_df.columns:
                    if col_name[0].isdigit() or col_name.lower()=='group':
                        print(f"====>>{col_name}, first character is:{col_name[0]}, rename column by appending with character c")
                        renamed_cols_list.append(f"c{col_name.lower()}")
                    else:
                        renamed_cols_list.append(f"{col_name.lower()}")
            
                delta_df_renamed=  delta_df.toDF(*renamed_cols_list)
                # print(f"====>Final colums list: {renamed_cols_list}")
                rec_cnt = delta_df_renamed.count()
                print(
                    f"===>>>Current record count in src_table:abfss://{container_name}@{storage_name}.dfs.core.windows.net/{extrnl_srvr_file_path}{self.ingstn_dict[i]['src_tbl_full_path']}/ --> {rec_cnt}")
                #print(delta_df_renamed.printSchema())
                delta_df_renamed.registerTempTable("src_tbl")
                sel_sql_string = ''
                sel_sql_string = external_tbl_ingstn_sql_preparation(self,trgt_tbl_path)
                sel_sql_string_wth_audit_cols_nomd5 = "select " + sel_sql_string + "'" + connct_key + "' as connct_key  from src_tbl"
                print(sel_sql_string_wth_audit_cols_nomd5)
                df_temp = self.hiveContext.sql(sel_sql_string_wth_audit_cols_nomd5)
                df_temp=df_temp.withColumn("lnd_rec_insrt_ts",F.lit(lnd_rec_insrt_ts))
                df_temp.registerTempTable("src_tbl_wth_audit_cols_nomd5")
                sel_sql_string_wth_audit_cols = "select " + sel_sql_string + "'" + connct_key + "' as connct_key, lnd_rec_insrt_ts,"+self.md5_string + " from src_tbl_wth_audit_cols_nomd5"            
                print(f"===>>Current select string for {trgt_tbl_path} :{sel_sql_string_wth_audit_cols}")
                df_final = spark.sql(sel_sql_string_wth_audit_cols)
                total_src_rec_cnt = int(df_final.count())
                print(f"====>>Load dataframe with {total_src_rec_cnt} records to {trgt_tbl_path}")
                df_final.write.format('bigquery').option('table', f'{trgt_tbl_path}').mode("append").save()
                print(f"====>>Load Completed")
                trgt_cnt_chk_sql = "select count(*) rec_cnt from " + trgt_tbl_path + " where connct_key='" + connct_key + "'"
                print(f"====>>Load check query: {trgt_cnt_chk_sql}")
                rs_trgt_cnt_chk_sql = bqclient.query(trgt_cnt_chk_sql).result()
                status = ''
                err_msg = ''
                if rs_trgt_cnt_chk_sql.total_rows == 1:
                    for rs in rs_trgt_cnt_chk_sql:
                        total_trgt_rec_cnt = rs.rec_cnt
                if total_trgt_rec_cnt == total_src_rec_cnt:
                    status = 'completed'
                    err_msg = 'NA'
                else:
                    status = 'Abend'
                    err_msg = 'Record count between source and Target tables are not matching'
                err_rec_sql = "insert into " + self.ingst_abc_tbl_full_path + " values ('" + self.grp_prcs_nm + "','" + self.prcs_nm + "','" +                           self.my_dict[self.ingstn_dict[i]['col_refrn_nm']] + "','" + self.ingstn_dict[i][
                              'src_tbl_full_path'] + "',null," + str(total_src_rec_cnt) + "," + str(
                    total_trgt_rec_cnt) + ",'" + self.yarn_app_id + "','" + connct_key + "','" + status + "','" + err_msg + "',cast('" + str(
                    job_strt_ts) + "' as datetime),current_datetime,current_datetime,current_datetime)"
                # print(f"====>> INSERT INTO INGESTION ABC:{err_rec_sql}")
                rs_err_rec_sql = bqclient.query(err_rec_sql).result()
            i = i + 1
            if return_message=='success':
                return_message = final_ingstn_job_status_update(self)
        return return_message
    
def final_ingstn_job_status_update(self):
        """
    Updates the status of the ingestion job in BigQuery based on the results of the ingestion process.

    Returns:
        str: Status message indicating success or failure.
        """
        from google.cloud import bigquery
        client_100=bigquery.Client()
        return_message='success'
        rcd_cnt=0
        if self.fdp_ingstn_typ in ('File','file') and self.fdp_prcs_typ=='Ingestion':
            sql_100="select distinct trgt_lnd_tbl,sheet_name from "+self.ingst_abc_tbl_full_path+" where yarn_app_id='"+self.yarn_app_id+"' and job_stus in ('completed','Completed')"
            sql_200="select trgt_lnd_tbl,sheet_name from "+self.ingst_abc_tbl_full_path+" where yarn_app_id='"+self.yarn_app_id+"' and job_stus='failed'"
            rs_200=client_100.query(sql_200).result()
        elif self.fdp_ingstn_typ in ('jdbc','Jdbc','JDBC') and self.fdp_prcs_typ.lower() =='ingestion':
            sql_100 = "select trgt_lnd_tbl from " + self.ingst_abc_tbl_full_path + " where yarn_app_id='" + self.yarn_app_id + "' and job_stus in ('completed','Completed')"
        elif self.fdp_ingstn_typ in ('tpt','TPT','Tpt') and self.fdp_prcs_typ.lower() == 'ingestion':
            sql_100="select trgt_lnd_tbl from "+self.ingst_abc_tbl_full_path+" where yarn_app_id='"+self.yarn_app_id+"' and job_stus in ('completed','Completed')"
        elif self.fdp_ingstn_typ in ('Table','table') and self.fdp_prcs_typ=='Ingestion':
            sql_100="select trgt_lnd_tbl from "+self.ingst_abc_tbl_full_path+" where yarn_app_id='"+self.yarn_app_id+"' and job_stus in ('completed','Completed')" 
        elif self.fdp_ingstn_typ in ('Api','api') and self.fdp_prcs_typ=='Ingestion':
            sql_100="select trgt_lnd_tbl from "+self.ingst_abc_tbl_full_path+" where yarn_app_id='"+self.yarn_app_id+"' and job_stus in ('completed','Completed')"
        elif self.fdp_prcs_typ.lower()=='dqa':
            sql_100="select trgt_lnd_tbl from "+self.ingst_abc_tbl_full_path+" where yarn_app_id='"+self.yarn_app_id+"' and job_stus in ('completed','Completed')"            
        else:
            sql_100="select trgt_lnd_tbl from "+self.ingst_abc_tbl_full_path+" where yarn_app_id='"+self.yarn_app_id+"' and job_stus in ('completed','Completed')"            
        rs_100=client_100.query(sql_100).result()
        if self.fdp_ingstn_typ in ('File','file') and self.fdp_prcs_typ=='Ingestion':
            #if rs_100.total_rows != len(self.ingstn_dict)+len(self.file_pattern_non_exist_list) and len(self.file_pattern_non_exist_include_list) > 0:
            if rs_100.total_rows+len(self.file_pattern_non_exist_list) != len(self.ingstn_dict):
                #return_message='Total file expected to load is : '+str(len(self.ingstn_dict))+ ' but loaded only '+str(rs_100.total_rows)+' check the ingestion ABC table for details app_id : '+self.yarn_app_id+" (File Pattern missing in current load :("+','.join(self.file_pattern_non_exist_include_list)+"))"
                return_message='Total file expected to load is : '+str(len(self.ingstn_dict))+ ' but loaded only '+str(rs_100.total_rows)+' and file pattern missing marked to bypass count : '+str(len(self.file_pattern_non_exist_list))+' check the ingestion ABC table for details app_id : '+self.yarn_app_id+" (File Pattern missing in current load :("+', '.join(self.file_pattern_non_exist_include_list)+"))"
            #elif rs_100.total_rows == len(self.ingstn_dict) and rs_200.total_rows > 0:
            elif rs_100.total_rows+len(self.file_pattern_non_exist_list) == len(self.ingstn_dict) and rs_200.total_rows > 0:
                return_message='Total tables loaded successfully, however '+str(rs_200.total_rows)+' individual files failed in load. Check Yarn Application ID : '+self.yarn_app_id
        elif self.fdp_prcs_typ=='dqa':
            if rs_100.total_rows != len(self.ingstn_dict):
                return_message='Total table expected to do DQA is : '+str(len(self.ingstn_dict))+ ' but success DQA is '+str(rs_100.total_rows)+' check the dqa ABC table for details app_id : '+self.yarn_app_id
        elif self.fdp_ingstn_typ in ('Api','api') and self.fdp_prcs_typ=='Ingestion':
            if rs_100.total_rows != len(self.ingstn_dict):
                return_message='Total table expected to load is : '+str(len(self.ingstn_dict))+ ' but loaded only '+str(rs_100.total_rows)+' check the Ingestion ABC table for details app_id : '+self.yarn_app_id        
        else:
            if rs_100.total_rows != len(self.ingstn_dict):
                return_message='Total table expected to load is : '+str(len(self.ingstn_dict))+ ' but loaded only '+str(rs_100.total_rows)+' check the Ingestion ABC table for details app_id : '+self.yarn_app_id
        ##if return_message != 'success':
        if return_message != 'success':
            if self.fdp_prcs_typ.lower() in ('ingestion','egress'):
                eml_prep_ingstn_egress(self)
        return return_message
    
def ddl_extr_from_target_tbl(self,tbl_full_path):
    """
    Extracts the DDL (Data Definition Language) information from the target table.

    Args:
        tbl_full_path (str): Full path of the target table in the format 'project.dataset.table'.

    Returns:
        dict: A dictionary containing column information of the target table.
    """
    from google.cloud import bigquery
    client=bigquery.Client()
    tbl_dict={}
    prj_nm=tbl_full_path.split(".")[0]
    dt_nme=tbl_full_path.split(".")[1]
    tbl_nme=tbl_full_path.split(".")[2]
    sql_88=f"select column_name,data_type,ordinal_position from {prj_nm}.{dt_nme}.INFORMATION_SCHEMA.COLUMNS where table_name='{tbl_nme}' and ordinal_position <= {self.ingstn_dict[0]['num_of_columns']} order by ordinal_position asc"
    print(f"====>>SQL to get select clause: {sql_88}")
    rs_sql_88=client.query(sql_88).result()
    for rs in rs_sql_88:
        tbl_dict[rs.ordinal_position]=dict(rs.items())
    return tbl_dict

def eml_prep_ingstn_egress(self):
        """
    Prepares the email notification for ingestion or egress processes.

    Returns:
        None
        """
        from google.cloud import bigquery
        cl=bigquery.Client()
        table_html_temp=''
        if self.fdp_prcs_typ.lower() == 'ingestion':
            self.html_hdr_dict={1:'Sno',2:'File/Artifact Name',3:'Status',4:'Err_Message'}
            self.email_subject=" (SECUREMAIL) DFM File Ingestion Failure Notification in "+self.env+" for Group process : "+self.grp_prcs_nm+" --> process : "+self.prcs_nm
            prep_ingstn_egress_eml_body(self)
        elif self.fdp_prcs_typ.lower() == 'egress':
            self.html_hdr_dict={1:'Sno',2:'Artifact Name',3:'Status',4:'Err_Message'}
            self.email_subject=" (SECUREMAIL) DFM Egress Failure Notification in "+self.env+" for Group process : "+self.grp_prcs_nm+" --> process : "+self.prcs_nm
            prep_ingstn_egress_eml_body(self)
        if self.table_html !='':
            table_html_temp=self.html_eml_hdr_prep(self.html_hdr_dict)
            self.table_html=table_html_temp+self.table_html
            self.table_html += "</table>"
            eml_insrt_sql="insert into "+self.fdl_email_notify_temp_full_path+" values ('"+self.grp_prcs_nm+"','"+self.prcs_nm+"','"+self.email_to_lst+"','"+self.email_subject+"',\""+self.table_html+"\",'N')"
            print(eml_insrt_sql)
            rs_eml_insrt_sql=cl.query(eml_insrt_sql).result()
            print(self.table_html)

def prep_ingstn_egress_eml_body(self):
    """
    Prepares the body of the email notification for ingestion or egress processes.

    Returns:
        None
    """
    from google.cloud import bigquery
    from commonUtil import commonUtil
        
    cl=bigquery.Client()
        
        #self.clean_up_email_temp_tbl(self.grp_prcs_nm,self.prcs_nm)
    commonUtil_class = commonUtil(self.prcs_nm,self.grp_prcs_nm,self.prcs_chld_full_path,self.fdp_prcs_typ,self.ingstn_dict,self.fdp_ingstn_typ,self.my_dict,self.fdl_email_notify_temp_full_path,self.ingstn_file_err_dtl,self.fdl_src_trgt_mapping_full_path)
    commonUtil_class.clean_up_email_temp_tbl()
        
    if self.fdp_prcs_typ.lower() == 'egress':
        sql_prep="select * from (select distinct a.grp_prcs_nm,b.prcs_nm job_prcs_nm,a.prcs_nm,a.fle_full_path,b.fle_full_path abc_fle_full_path,          case when strpos(coalesce(b.trgt_lnd_tbl,''),a.file_pattrn) = 0 then 0 else b.trgt_tbl_row_cnt end trgt_tbl_row_cnt,         case when strpos(coalesce(b.trgt_lnd_tbl,''),a.file_pattrn) = 0 then 'Not Started' else b.job_stus end job_stus,         b.err_msg,b.trgt_lnd_tbl,a.ingstn_eml_notifctn_flg,         a.ingstn_to_eml_id,a.egress_eml_notifctn_flg,a.egress_to_eml_id,a.file_exist_err_msg_exclude_flg from         (select grp_prcs_nm,prcs_nm,concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) fle_full_path,ingstn_eml_notifctn_flg,ingstn_to_eml_id,         egress_eml_notifctn_flg,egress_to_eml_id,file_exist_err_msg_exclude_flg,file_pattrn from "+self.prcs_chld_full_path+"          where actv_flg='Y' and grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"') a         left join (select * from "+self.ingst_abc_tbl_full_path+" where trim(yarn_app_id)='"+self.yarn_app_id+"') b         on a.grp_prcs_nm=b.grp_prcs_nm and a.prcs_nm=b.prcs_nm and a.fle_full_path=b.fle_full_path  )         where job_stus not in ('Completed','completed') or trgt_tbl_row_cnt=0"
    elif self.fdp_prcs_typ.lower() == 'ingestion':
        sql_prep="select * from (select distinct a.grp_prcs_nm,b.prcs_nm job_prcs_nm,a.prcs_nm,a.fle_full_path,b.fle_full_path abc_fle_full_path,          case when strpos(coalesce(b.fle_full_path,''),a.file_pattrn) = 0 then 0 else b.trgt_tbl_row_cnt end trgt_tbl_row_cnt,         case when strpos(coalesce(b.fle_full_path,''),a.file_pattrn) = 0 then 'Not Started' else b.job_stus end job_stus,         b.err_msg,b.trgt_lnd_tbl,a.ingstn_eml_notifctn_flg,         a.ingstn_to_eml_id,a.egress_eml_notifctn_flg,a.egress_to_eml_id,a.file_exist_err_msg_exclude_flg from         (select grp_prcs_nm,prcs_nm,concat(prjct_nm,'.',dtst_nm,'.',tbl_nm) fle_full_path,ingstn_eml_notifctn_flg,ingstn_to_eml_id,         egress_eml_notifctn_flg,egress_to_eml_id,file_exist_err_msg_exclude_flg,file_pattrn from "+self.prcs_chld_full_path+"          where actv_flg='Y' and grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"') a         left join (select * from "+self.ingst_abc_tbl_full_path+" where trim(yarn_app_id)='"+self.yarn_app_id+"') b         on a.grp_prcs_nm=b.grp_prcs_nm and a.prcs_nm=b.prcs_nm and a.fle_full_path=b.trgt_lnd_tbl  )         where job_stus not in ('Completed','completed') or trgt_tbl_row_cnt=0"
    r_sql_prep=cl.query(sql_prep).result()
        
    for r in r_sql_prep:
        if r.ingstn_eml_notifctn_flg in ('Y','y') or r.egress_eml_notifctn_flg in ('Y','y'):
            if r.file_exist_err_msg_exclude_flg in ('Y','y') and r.job_prcs_nm is None:
                pass
            else:
                self.html_sno=self.html_sno+1
                self.table_html +="<tr>"
                self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{self.html_sno}</td>"
                if self.fdp_prcs_typ.lower() in ('ingestion','egress') and r.trgt_lnd_tbl is None:
                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.fle_full_path}</td>"
                elif self.fdp_prcs_typ.lower() in ('ingestion','egress') and r.trgt_lnd_tbl is not None and r.trgt_tbl_row_cnt==0:
                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.abc_fle_full_path}</td>"
                elif self.fdp_prcs_typ.lower() in ('ingestion','egress') and r.trgt_lnd_tbl is not None and r.trgt_tbl_row_cnt>0:
                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.trgt_lnd_tbl}</td>"
                if self.fdp_prcs_typ.lower() in ('ingestion','egress') and r.job_stus is None:
                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>'Not Started'</td>"
                elif self.fdp_prcs_typ.lower() in ('ingestion','egress') and r.job_stus is not None:
                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.job_stus}</td>"
                if self.fdp_prcs_typ.lower() in ('ingestion','egress') and r.job_prcs_nm is not None and (r.err_msg is None or r.err_msg == 'NA') and r.trgt_tbl_row_cnt==0:
                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>'Zero records processed'</td>"
                elif self.fdp_prcs_typ.lower() in ('ingestion','egress') and r.job_prcs_nm is None and r.job_stus == 'Not Started':
                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>'Process not started or File does not exist'</td>"
                elif self.fdp_prcs_typ.lower() in ('ingestion','egress') and r.err_msg is not None and r.job_stus is not None:
                    self.table_html += f"<td style='border: 1px solid black;padding: 8px;'>{r.err_msg}</td>"
                if self.fdp_prcs_typ.lower() in ('ingestion') and (r.ingstn_to_eml_id != '' or r.ingstn_to_eml_id is not None): 
                    for eml in r.ingstn_to_eml_id.split(','):
                        if eml not in self.email_to_lst:
                            self.email_to_lst=self.email_to_lst+eml+","
                self.table_html += "</tr>"
        
def external_tbl_ingstn_sql_preparation(self,trgt_tbl_path):
    """
    Prepares the SQL select statement for external table ingestion.

    Args:
        trgt_tbl_path (str): Full path of the target table.

    Returns:
        str: SQL select statement for ingestion.
    """
    src_tbl_dict=ddl_extr_from_target_tbl(self,trgt_tbl_path)
    sel_sql_string=''
    i=1
    j=len(src_tbl_dict)
    while i <= j:
        # encryption is required on any of the columns
        if (trgt_tbl_path in self.encrypt_col_dict):
            if src_tbl_dict[i]['column_name'] in self.encrypt_col_dict[trgt_tbl_path]:
                sel_sql_string = sel_sql_string + self.encrypt_col_dict[trgt_tbl_path][src_tbl_dict[i]['column_name']] + ","
            else:
                sel_sql_string = sel_sql_string + "cast(" + src_tbl_dict[i]['column_name'] + " as string),"
        else:
            sel_sql_string=sel_sql_string+"cast("+src_tbl_dict[i]['column_name']+" as string),"
        i=i+1
    return sel_sql_string


    
def api_src_target_in_valdtn(self,df,**kwargs):
    """
    Validates the API response against the target table schema in BigQuery.

    Args:
        df (DataFrame): The DataFrame containing the API response.
        **kwargs: Additional parameters including source table information.

    Returns:
        str: Status message indicating success or failure.
    """
    from google.cloud import bigquery
    import traceback
    import re
    print('Function name : ingestionUtil.api_src_target_in_valdtn')    
    return_message='success'
    response_columns = df.columns.tolist()
    tgt_col=[]
    c=bigquery.Client()
    project_nm=kwargs.get('src_tbl_full_path').split('.')[0]
    dataset_nm=kwargs.get('src_tbl_full_path').split('.')[1]
    table_nm=kwargs.get('src_tbl_full_path').split('.')[2]
    num_of_cols=kwargs.get('num_of_columns')
    try:
        
        sql_1=f"""select a.src_obj_col_nm,b.column_name from (select src_obj_col_nm,trgt_tbl_alias_col_nm from {self.fdl_src_trgt_mapping_full_path} where trgt_tbl_nm='{kwargs.get('src_tbl_full_path')}' and actv_flg='Y') a left join (SELECT column_name from {project_nm}.{dataset_nm}.INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME='{table_nm}' and ordinal_position<= {num_of_cols}) b on a.src_obj_col_nm=b.column_name"""
            
        print(sql_1)
        r_sql_1=c.query(sql_1).result()
            
        if r_sql_1.total_rows == 0:
            return_message='No Entry in source to target mapping'
        else:
            for r in r_sql_1:
                if r.column_name is None:
                    return_message='Column mismatch between src table and src_trgt mapping!!'
                else:
                    tgt_col.append(r.column_name)

        if sorted(response_columns)!= sorted(tgt_col):
            print('response_columns :',sorted(response_columns))
            print('tgt_col :',sorted(tgt_col))
            return_message='Column mismatch between api response and src_trgt mapping!!'
    except:
        return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
    return return_message
    
def getTableCols(self,prjct_nm,dtst_nme,tbl_name,num_of_cols): 
    """
    Retrieves the column names from a specified BigQuery table.

    Args:
        prjct_nm (str): Project name.
        dtst_nme (str): Dataset name.
        tbl_name (str): Table name.
        num_of_cols (int): Number of columns to retrieve.

    Returns:
        list: List of column names.
    """
    from google.cloud import bigquery
    client = bigquery.Client()
    df_cols=[]
    query = f"""
        select column_name from {prjct_nm}.{dtst_nme}.INFORMATION_SCHEMA.COLUMNS where table_name ='{tbl_name}' and ordinal_position<={num_of_cols}  order by ordinal_position
        """
    query_job = client.query(query) 
    df = query_job.to_dataframe()
    df_cols=list(df['column_name'])
    return df_cols

def delta_incrmntal_val_extract(self,lndng_tbl,delta_ref_tbl,ref_incrmnt_col,actual_src_tbl_nm):
    """
    Extracts incremental values from a Delta reference table.

    Args:
        lndng_tbl (str): Landing table name.
        delta_ref_tbl (str): Delta reference table name.
        ref_incrmnt_col (str): Reference incremental column name.
        actual_src_tbl_nm (str): Actual source table name.

    Returns:
        str: Status message indicating success or failure.
    """
    from google.cloud import bigquery
    import traceback
    import re
    bqclient = bigquery.Client()
    return_message = 'success'
    self.delta_incrmnt_col_last_prcsd_val=''
    self.delta_incrmnt_new_min_val=''
    self.delta_incrmnt_new_max_val=''
    self.delta_prnt_req_id_str=''
    self.delta_req_id_str=''
    self.delta_task_id_str=''
    self.delta_lake_filter_cnd=''
    external_tbl_col_dtl=''
    source_delta_incrmnt_col_1=''
    source_delta_incrmnt_col_2=''
    source_delta_incrmnt_col_3=''
        
    try:
            
            #below code will get SOurce cluster column name and equal External reference table column name 
        sql0="select src_obj_col_nm,extrnl_incrmnt_ref_tbl_col_nm,extrnl_incrmnt_ref_tbl_seq_num from "+self.fdl_src_trgt_mapping_full_path+" where src_obj_nm_1='"+actual_src_tbl_nm+"' and trgt_tbl_nm='"+lndng_tbl+"' and actv_flg='Y' order by extrnl_incrmnt_ref_tbl_seq_num asc"
            
        r_sql0=bqclient.query(sql0).result()
            
        if r_sql0.total_rows == 0:
            return_message='Source to Target Mapping must have incremental column details'
        else:
            for r0 in r_sql0:
                external_tbl_col_dtl=external_tbl_col_dtl+r0.extrnl_incrmnt_ref_tbl_col_nm+" as c"+str(r0.extrnl_incrmnt_ref_tbl_seq_num)+","
                if r0.extrnl_incrmnt_ref_tbl_seq_num == 1:
                    source_delta_incrmnt_col_1=r0.src_obj_col_nm
                elif r0.extrnl_incrmnt_ref_tbl_seq_num == 2:
                    source_delta_incrmnt_col_2=r0.src_obj_col_nm
                else:
                    source_delta_incrmnt_col_3=r0.src_obj_col_nm
        if return_message=='success':
                #below code will extract the last proceeded max water mark column value for the given soruce and target table combination from fdl_src_incrmnt_col_val_cntrl_tbl table
            sql1="select  src_obj_col_max_val from "+self.fdl_src_incrmnt_col_val_full_path+" where src_obj_nm_1='"+delta_ref_tbl+"' and trgt_tbl_nm='"+lndng_tbl+"' and src_obj_col_nm='"+ref_incrmnt_col+"'"
            print(sql1)
            r_sql1=bqclient.query(sql1).result()
            
            if r_sql1.total_rows == 0:
                self.delta_incrmnt_col_last_prcsd_val='1900-01-01'
            else:
                for r in r_sql1:
                    self.delta_incrmnt_col_last_prcsd_val=str(r.src_obj_col_max_val)
                    
                    #below code is to extract current min and max from the reference table
            sql2="select distinct "+external_tbl_col_dtl+"min(end_dttm) over(order by current_date) min_wtr_mrk,max(end_dttm) over(order by current_date) max_wtr_mrk from "+delta_ref_tbl+" where end_dttm > cast('"+self.delta_incrmnt_col_last_prcsd_val+"' as timestamp)"
            r_sql2=bqclient.query(sql2).result()
            print(sql2)
         
            if r_sql2.total_rows != 0:
                for r1 in r_sql2:
                    print(lndng_tbl)
                    print(delta_ref_tbl)
                    print(r1.min_wtr_mrk)
                    print(r1.max_wtr_mrk)
                    self.delta_incrmnt_new_min_val=r1.min_wtr_mrk
                    self.delta_incrmnt_new_max_val=r1.max_wtr_mrk
                    self.delta_prnt_req_id_str=self.delta_prnt_req_id_str+"'"+r1.c1+"',"
                    self.delta_req_id_str=self.delta_req_id_str+"'"+r1.c2+"',"
                    self.delta_task_id_str=self.delta_task_id_str+"'"+r1.c3+"',"
                self.delta_prnt_req_id_str="("+self.delta_prnt_req_id_str[:-1]+")"
                self.delta_req_id_str="("+self.delta_req_id_str[:-1]+")"
                self.delta_task_id_str="("+self.delta_task_id_str[:-1]+")"
                self.delta_lake_filter_cnd=source_delta_incrmnt_col_1+" IN "+self.delta_prnt_req_id_str+" AND "+source_delta_incrmnt_col_2+" IN "+self.delta_req_id_str+" AND "+source_delta_incrmnt_col_3+" IN "+self.delta_task_id_str
                    
            print(self.delta_lake_filter_cnd)
            print(self.delta_prnt_req_id_str)
            print(self.delta_req_id_str)
            print(self.delta_task_id_str)
            
    except:
        return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        
    return return_message
        


# In[ ]:




