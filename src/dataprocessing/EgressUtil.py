#!/usr/bin/env python
# coding: utf-8

# In[ ]:


def egress_sftp_unix_path_process(self,remote_srvr_host_name,remote_usr_id,src_gcs_file_path,remote_trgrt_path):
    """
    Processes files from Google Cloud Storage (GCS) and transfers them to a remote SFTP server.

    Args:
        remote_srvr_host_name (str): Hostname of the remote SFTP server.
        remote_usr_id (str): Username for the SFTP server.
        src_gcs_file_path (str): GCS path of the source file.
        remote_trgrt_path (str): Target path on the remote server.

    Returns:
        str: Status message indicating success or failure.
    """
    from google.cloud import storage
    from datetime import datetime
    from io import BytesIO, StringIO
    import pysftp
    import traceback
    import re
    import os
    from security import securityUtil
    securityUtil_instance = securityUtil
    return_message='success'
    try:
        return_message,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
        if return_message=='success':
            client=storage.Client()
            bucket_name_src_file,bold_name_src_file=src_gcs_file_path.replace('gs://','').split('/',1)
            bucket_src_file=client.bucket(bucket_name_src_file)
            blob_src_file=bucket_src_file.blob(bold_name_src_file)
            local_filename=bold_name_src_file.split('/')[len(bold_name_src_file.split('/'))-1]
            file_contents=blob_src_file.download_as_bytes()
            if self.non_private_entry_key=='' and self.private_entry_key!='':
                    #gcs_key_path_egress=remote_key_path
                    #client=storage.Client()
                    #bucket_name,blob_name=gcs_key_path_egress.replace('gs://','').split('/',1)
                    #bucket=client.bucket(bucket_name)
                    #blob=bucket.blob(blob_name)
                cnOpts = pysftp.CnOpts()
                cnOpts.hostkeys = None
                temp_file='/tmp/linuxvinoth_'+str(datetime.now()).split('.')[1]
                with open(temp_file,'w') as file_name:
                    file_name.write(self.private_entry_key)
                    #print(temp_file)
                    #blob.download_to_filename(temp_file)
                    #bucket_name_src_file,bold_name_src_file=src_gcs_file_path.replace('gs://','').split('/',1)
                    #bucket_src_file=client.bucket(bucket_name_src_file)
                    #blob_src_file=bucket_src_file.blob(bold_name_src_file)
                    #local_filename=bold_name_src_file.split('/')[len(bold_name_src_file.split('/'))-1]
                    #file_contents=blob_src_file.download_as_bytes()
                    #with pysftp.Connection(host=remote_srvr_host_name,username=remote_usr_id,private_key=temp_file,cnopts=cnOpts) as sftp1:
                    #    #sftp1.putfo(BytesIO(file_contents),remote_trgrt_path+'/'+local_filename)
                    #    with sftp1.open(remote_trgrt_path+'/'+local_filename,'w',32768) as rm_fl:
                    #        blob_src_file.download_to_file(rm_fl)
                    #sftp1.close()
                    #os.remove(temp_file)
                with pysftp.Connection(host=remote_srvr_host_name,username=remote_usr_id,private_key=temp_file,cnopts=cnOpts) as sftp1:
                    sftp1.putfo(BytesIO(file_contents),remote_trgrt_path+'/'+local_filename)
                sftp1.close()
                os.remove(temp_file)
            elif self.non_private_entry_key!='' and self.private_entry_key=='':
                print(local_filename)
                    #file_contents=blob_src_file.download_as_bytes()
                with pysftp.Connection(host=remote_srvr_host_name,username=remote_usr_id,password=self.non_private_entry_key) as sftp1:
                    sftp1.putfo(BytesIO(file_contents),remote_trgrt_path+'/'+local_filename)
                sftp1.close()
            else:
                return_message="None of the Secret Key found (either Private key nor Password)"
    except:
        return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
    return return_message
    
    
  
        
def egress_sel_sql_formation(self,src_tbl_full_path,sql_type):
    """
    Forms SQL statements for inserting or selecting data from a specified table.

    Args:
        src_tbl_full_path (str): Full path of the source table.
        sql_type (str): Type of SQL statement to form ('insert' or 'select').

    Returns:
        str: The formed SQL statement.
    """
    from google.cloud import bigquery
    client=bigquery.Client()
    tbl_dict=self.ddl_extr_from_sys_tbl(src_tbl_full_path)
    i=1
    j=len(tbl_dict)
    sql_cols=''
    while i<=j:
        sql_cols=sql_cols+tbl_dict[i]['column_name']+","
        i=i+1
    if sql_type=='insert':
        sql_stmt="insert into "+src_tbl_full_path+" ("+sql_cols[:-1]+") "
    if sql_type=='select':
        sql_stmt="select "+sql_cols[:-1]+" from "+src_tbl_full_path
    return sql_stmt   

def egress_file_to_aure_storage(self,tenant_id,client_id,azureurl,azure_path,gcs_bucket_with_file):
    """
    Transfers a file from Google Cloud Storage to Azure Blob Storage.

    Args:
        tenant_id (str): Azure tenant ID.
        client_id (str): Azure client ID.
        azureurl (str): Azure Blob Storage URL.
        azure_path (str): Path in Azure Blob Storage.
        gcs_bucket_with_file (str): GCS path of the source file.

    Returns:
        str: Status message indicating success or failure.
    """
    import io
    import logging
    import os
    import sys
    import traceback
    import re
    from datetime import datetime
    from azure.identity import ClientSecretCredential
    from azure.storage.blob import ContainerClient,BlobClient
        #from dotenv import load_dotenv
    from google.cloud import storage
    from google.cloud import storage
    from security import securityUtil
    securityUtil_instance = securityUtil
    return_message='success'
    return_message,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
    if return_message=='success':
        if self.non_private_entry_key!='':
            try:
                local_file_name=''
                client=storage.Client()
                bucket_name,blob_name=gcs_bucket_with_file.replace('gs://','').split('/',1)
                bucket_src_file=client.bucket(bucket_name)
                blob=bucket_src_file.blob(blob_name)
                local_file_name=blob_name.split('/')[len(blob_name.split('/'))-1]
            #blob_src_file=bucket_src_file.blob('landing/dfm/test.txt')
                file_contents=blob.download_as_bytes()
                cred=ClientSecretCredential(tenant_id,client_id,self.non_private_entry_key)
                    #cred=ClientSecretCredential(tenant_id,client_id,scrt_key)
                azure_url=azureurl
                container=ContainerClient.from_container_url(azure_url,credential=cred)
                azure_file_path=azure_path+local_file_name
                print(azure_file_path)
                az_blob=container.get_blob_client(azure_file_path)
                blob_client=container.get_blob_client(azure_file_path)
                    #print('file load start')
                    #print(str(datetime.now()))
                blob_client.upload_blob(file_contents)
                    #print(str(datetime.now()))
                    #print('file load end')
            except:
                return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        else:
            return_message="Not a valid Secret Key"
    print(return_message)
    return return_message
        
def egress_file_based_vldtn(self,record_ind):
    """
    Validates the egress file settings based on the ingestion dictionary.

    Args:
        record_ind (int): Index of the record in the ingestion dictionary.

    Updates:
        self.egress_file_err_dtl: Dictionary to store error details if validation fails.
    """
    from google.cloud import bigquery
    c1=bigquery.Client()
    allowed_char=set('YyMmDdHhMmSsNn/_.: ')
    if self.ingstn_dict[record_ind]['dtst_nm'] not in ('fdm_enrv_pss_'+self.env,'fdm_irf_enrv_pss_'+self.env,'fdl_ent_enrv_'+self.env):
        self.egress_file_err_dtl['dtst_nm']=self.egress_file_err_dtl.get('dtst_nm','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['file_pattrn']==None or self.ingstn_dict[record_ind]['file_pattrn']=='':
        self.egress_file_err_dtl['file_pattrn']=self.egress_file_err_dtl.get('file_pattrn','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['file_extn'] not in ('xlsx','csv','txt','parquet'):
        self.egress_file_err_dtl['file_extn']=self.egress_file_err_dtl.get('file_extn','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['file_extn'] in ('csv','txt'):
        if self.ingstn_dict[record_ind]['file_delimiter']!= None and self.ingstn_dict[record_ind]['file_quote_char']!=None:
            if len(self.ingstn_dict[record_ind]['file_delimiter'])==0:
                self.egress_file_err_dtl['file_delimiter']=self.egress_file_err_dtl.get('file_delimiter','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
            if len(self.ingstn_dict[record_ind]['file_quote_char'])!=1:
                self.egress_file_err_dtl['file_quote_char']=self.egress_file_err_dtl.get('file_quote_char','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
            if self.ingstn_dict[record_ind]['file_delimiter']==self.ingstn_dict[record_ind]['file_quote_char']:
                self.egress_file_err_dtl['same_delimiter_quote']=self.egress_file_err_dtl.get('same_delimiter_quote','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
        else:
            self.egress_file_err_dtl['delimiter_quote_empty']=self.egress_file_err_dtl.get('delimiter_quote_empty','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","        
    if self.ingstn_dict[record_ind]['file_header_flag'] not in ('Y','y','N','n'):
        self.egress_file_err_dtl['file_header_flag']=self.egress_file_err_dtl.get('file_header_flag','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['file_cstm_audt_suffx']==None or self.ingstn_dict[record_ind]['file_cstm_audt_suffx']=='' or not set(self.ingstn_dict[record_ind]['file_cstm_audt_suffx']).issubset(allowed_char):
        self.egress_file_err_dtl['file_cstm_audt_suffx']=self.egress_file_err_dtl.get('file_cstm_audt_suffx','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['file_trggr_flg'] not in ('Y','y','N','n','C','c'):
        self.egress_file_err_dtl['file_trggr_flg']=self.egress_file_err_dtl.get('file_trggr_flg','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['file_nme_in_trggr_flg'] not in ('Y','y','N','n') and self.ingstn_dict[record_ind]['file_trggr_flg'] in ('Y','y'):
        self.egress_file_err_dtl['file_nme_in_trggr_flg']=self.egress_file_err_dtl.get('file_nme_in_trggr_flg','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['trggr_file_rec_cnt_flg'] not in ('Y','y','N','n') and self.ingstn_dict[record_ind]['file_trggr_flg'] in ('Y','y'):
        self.egress_file_err_dtl['trggr_file_rec_cnt_flg']=self.egress_file_err_dtl.get('trggr_file_rec_cnt_flg','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['file_chnk_flg'] not in ('Y','y','N','n'):
        self.egress_file_err_dtl['file_chnk_flg']=self.egress_file_err_dtl.get('file_chnk_flg','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['file_chnk_flg'] in ('Y','y') and self.ingstn_dict[record_ind]['chnk_sz'] <= 0:
        self.egress_file_err_dtl['chnk_sz']=self.egress_file_err_dtl.get('chnk_sz','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['file_empty_err_msg_flg'] not in ('Y','y','N','n'):
        self.egress_file_err_dtl['file_empty_err_msg_flg']=self.egress_file_err_dtl.get('file_empty_err_msg_flg','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['egress_load_typ'] not in ('ie','Ie','iE','IE','fe','fE','Fe','FE'):
        self.egress_file_err_dtl['egress_load_typ']=self.egress_file_err_dtl.get('egress_load_typ','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['file_comprs_flg'] not in ('Y','y','N','n'):
        self.egress_file_err_dtl['file_comprs_flg']=self.egress_file_err_dtl.get('file_comprs_flg','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","        
    if self.ingstn_dict[record_ind]['file_comprs_flg'] in ('Y','y') and self.ingstn_dict[record_ind]['file_comprs_type'] not in ('snappy','SNAPPY','Snappy','gzip','Gzip','GZIP'):
        self.egress_file_err_dtl['file_comprs_type']=self.egress_file_err_dtl.get('file_comprs_type','')+self.ingstn_dict[record_ind]['col_refrn_nm']+"," 
    if self.ingstn_dict[record_ind]['egress_load_typ'] in ('ie','Ie','iE','IE') and self.ingstn_dict[record_ind]['egress_incrmnt_col']!=None:
        if len(self.ingstn_dict[record_ind]['egress_incrmnt_col']) > 0 and len(self.ingstn_dict[record_ind]['egress_incrmnt_col'].split(','))==1:
            sql_c1="select data_type from "+self.ingstn_dict[record_ind]['prjct_nm']+"."+self.ingstn_dict[record_ind]['dtst_nm']+".INFORMATION_SCHEMA.COLUMNS where table_name='"+self.ingstn_dict[record_ind]['tbl_nm']+"' and column_name='"+self.ingstn_dict[record_ind]['egress_incrmnt_col']+"'"
            rs=c1.query(sql_c1).result()
            if rs.total_rows == 0:
                self.egress_file_err_dtl['egress_incrmnt_col_invld']=self.egress_file_err_dtl.get('egress_incrmnt_col_invld','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
            else:
                for r in rs:
                    if r.data_type not in ('DATE','TIMESTAMP','DATETIME'):
                        self.egress_file_err_dtl['egress_incrmnt_col_invld_datatype']=self.egress_file_err_dtl.get('egress_incrmnt_col_invld_datatype','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
        else:
            self.egress_file_err_dtl['egress_incrmnt_col']=self.egress_file_err_dtl['egress_incrmnt_col']+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    elif self.ingstn_dict[record_ind]['egress_load_typ'] in ('ie','Ie','iE','IE') and self.ingstn_dict[record_ind]['egress_incrmnt_col'] == None:
        self.egress_file_err_dtl['egress_incrmnt_col']=self.egress_file_err_dtl.get('egress_incrmnt_col','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    if self.ingstn_dict[record_ind]['egress_gcs_bckt'] == None or self.ingstn_dict[record_ind]['egress_gcs_bckt'] == '':
        self.egress_file_err_dtl['egress_gcs_bckt']=self.egress_file_err_dtl.get('egress_gcs_bckt','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
    else:
        if not self.ingstn_dict[record_ind]['egress_gcs_bckt'].startswith("gs://"):
            self.egress_file_err_dtl['egress_gcs_bckt_starts']=self.egress_file_err_dtl.get('egress_gcs_bckt_starts','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
        if not self.ingstn_dict[record_ind]['egress_gcs_bckt'].endswith("/"):
            self.egress_file_err_dtl['egress_gcs_bckt_ends']=self.egress_file_err_dtl.get('egress_gcs_bckt_ends','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","
            
    if self.egress_file_err_dtl.get('egress_gcs_bckt','')=='' and self.egress_file_err_dtl.get('egress_gcs_bckt_starts','')=='' and self.egress_file_err_dtl.get('egress_gcs_bckt_ends','')=='':
        bucket_and_folder=self.ingstn_dict[record_ind]['egress_gcs_bckt'][5:].split('/',1)
        bucket_name=bucket_and_folder[0]
        folder_path=bucket_and_folder[1] if len(bucket_and_folder) > 1 else ""
        if not self.gcs_bucket_validation(bucket_name):
            self.egress_file_err_dtl['egress_gcs_bckt_not_valid']=self.egress_file_err_dtl.get('egress_gcs_bckt_not_valid','')+self.ingstn_dict[record_ind]['col_refrn_nm']+","

            
            
def egress_sftp_remote_file_mvmnt(self,remote_key_path,remote_srvr_host_name,remote_usr_id,src_path_with_file,remote_trgt_path_with_file):
    """
    Moves a file from a source path on a remote SFTP server to a target path on the same server.

    Args:
        remote_key_path (str): Path to the remote key for authentication.
        remote_srvr_host_name (str): Hostname of the remote SFTP server.
        remote_usr_id (str): Username for the SFTP server.
        src_path_with_file (str): Source path of the file on the remote server.
        remote_trgt_path_with_file (str): Target path where the file should be moved.

    Returns:
        str: Status message indicating success or failure.
    """
    from google.cloud import storage
    from datetime import datetime
    from io import BytesIO, StringIO
    import pysftp
    import traceback
    import re
    import os
    from security import securityUtil
    securityUtil_instance = securityUtil
    return_message='success'
    try:
        return_message,self.private_entry_key,self.non_private_entry_key=securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
        if return_message=='success':
            if self.non_private_entry_key=='' and self.private_entry_key!='':
                    #gcs_key_path_egress=remote_key_path
                    #client=storage.Client()
                    #bucket_name,blob_name=gcs_key_path_egress.replace('gs://','').split('/',1)
                    #bucket=client.bucket(bucket_name)
                    #blob=bucket.blob(blob_name)
                cnOpts = pysftp.CnOpts()
                cnOpts.hostkeys = None
                temp_file='/tmp/linuxfdl_'+str(datetime.now()).split('.')[1]
                with open(temp_file,'w') as file_name:
                    file_name.write(self.private_entry_key)
                    #print(temp_file)
                    #blob.download_to_filename(temp_file)
            #print(src_path_with_file)
            #print(remote_trgt_path_with_file)
                with pysftp.Connection(host=remote_srvr_host_name,username=remote_usr_id,private_key=temp_file,cnopts=cnOpts) as sftp1:
                    if sftp1.exists(src_path_with_file):
                        if sftp1.exists(remote_trgt_path_with_file):
                            sftp1.remove(remote_trgt_path_with_file)
                    #print('inside exist')
                    #print(src_path_with_file)
                    #print(remote_trgt_path_with_file)
                        sftp1.rename(src_path_with_file,remote_trgt_path_with_file)
                    else:
                    #print('file not found in remote source path')
                        return_message='Not Found'
                sftp1.close()
                os.remove(temp_file)
            elif self.non_private_entry_key!='' and self.private_entry_key=='':
                with pysftp.Connection(host=remote_srvr_host_name,username=remote_usr_id,password=self.non_private_entry_key) as sftp1:
                    if sftp1.exists(src_path_with_file):
                        if sftp1.exists(remote_trgt_path_with_file):
                            sftp1.remove(remote_trgt_path_with_file)
                    #print('inside exist')
                    #print(src_path_with_file)
                    #print(remote_trgt_path_with_file)
                        sftp1.rename(src_path_with_file,remote_trgt_path_with_file)
                    else:
                    #print('file not found in remote source path')
                        return_message='Not Found'
                sftp1.close()
            else:
                return_message="None of the Secret Key found (either Private key nor Password)"
    except:
        return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        print(return_message)
    return return_message
     
def egress_from_gcs_file_based_vldtn(self):
    """
    Validates the settings for egressing files from Google Cloud Storage (GCS).

    Returns:
        str: Status message indicating success or failure.
    """
    import traceback
    import re
    return_message='success'
    try:
        if self.fdp_extrnl_srvr_connct_flg == 'Y' or self.fdp_extrnl_srvr_connct_flg == 'y':
            if self.fdp_ingstn_lnd_gcs is not None:
                if self.fdp_ingstn_lnd_gcs.strip() !='':
                    if not self.fdp_ingstn_lnd_gcs.startswith("gs://") or not self.fdp_ingstn_lnd_gcs.endswith("/"):
                        self.egress_from_gcs_file_err_dtl['land_gcs']="(Landing GCS bucket must starts with gs:// and ends with /),"
                    else:
                        return_message=iu.gcs_path_vldtn_file_list_prep(self,self.fdp_ingstn_lnd_gcs,0)
                else:
                    self.egress_from_gcs_file_err_dtl['land_gcs']="(Landing Bucket cannot be Empty/space),"
            else:
                self.egress_from_gcs_file_err_dtl['land_gcs']="(Landing Bucket cannot be Null),"
            if self.fdp_ingstn_arch_gcs is not None:
                if self.fdp_ingstn_arch_gcs.strip() !='':
                    if not self.fdp_ingstn_arch_gcs.startswith("gs://") or not self.fdp_ingstn_arch_gcs.endswith("/"):
                        self.egress_from_gcs_file_err_dtl['arch_gcs']="(Arch GCS bucket must starts with gs:// and ends with /),"
                    else:
                        return_message=iu.gcs_path_vldtn_file_list_prep(self,self.fdp_ingstn_lnd_gcs,0)
                else:
                    self.egress_from_gcs_file_err_dtl['arch_gcs']="(Arch Bucket cannot be Empty/space),"
            else:
                self.egress_from_gcs_file_err_dtl['arch_gcs']="(Arch Bucket cannot be Null)," 
            if self.fdp_ingstn_jdbc_srvr_nm == None:
                self.egress_from_gcs_file_err_dtl['extrnl_srvr_nm']="(External Server Name must have proper value),"
            elif self.fdp_ingstn_jdbc_srvr_nm=='':
                self.egress_from_gcs_file_err_dtl['extrnl_srvr_nm']="(External Server Name cannot be empty value),"
            if self.fdp_ingstn_jdbc_usr_id == None:
                self.egress_from_gcs_file_err_dtl['extrnl_srvr_usr_id']="(External Server user ID have proper value),"
            elif self.fdp_ingstn_jdbc_usr_id=='':
                self.egress_from_gcs_file_err_dtl['extrnl_srvr_usr_id']="(External Server User ID cannot be empty value when external sever flag is (Y)"
            if self.fdp_extrnl_srvr_typ is not None:
                if self.fdp_extrnl_srvr_typ.strip()!='':
                    if self.fdp_extrnl_srvr_typ.lower() not in ('azure','unix'):
                        self.egress_from_gcs_file_err_dtl['extrnl_srvr_type']="(External Server Type must be either Azure nor Unix),"
                    elif self.fdp_extrnl_srvr_typ.lower() == 'azure':
                        if self.fdp_tenant_id == None:
                            self.egress_from_gcs_file_err_dtl['azure_tenant_id']="(azure Tenant ID cannot be Null),"
                        elif self.fdp_tenant_id.strip()=='':
                            self.egress_from_gcs_file_err_dtl['azure_tenant_id']="(azure Tenant ID cannot be Empty),"
                else:
                    self.egress_from_gcs_file_err_dtl['extrnl_srvr_type']="(External Server Type must be either Azure nor Unix),"
            else:
                self.egress_from_gcs_file_err_dtl['extrnl_srvr_type']="(External Server Type must be either Azure nor Unix),"
            if self.fdp_secret_id == None:
                self.egress_from_gcs_file_err_dtl['secret_id']="(Secret ID cannot be Null),"
            elif self.fdp_secret_id.strip()=='':
                self.egress_from_gcs_file_err_dtl['secret_id']="(Secret ID cannot be Null),"
            if self.fdp_secret_version == None:
                self.egress_from_gcs_file_err_dtl['secret_ver']="(Secret version cannot be Null),"
            elif self.fdp_secret_version<=0:
                self.egress_from_gcs_file_err_dtl['secret_ver']="(Secret version cannot be Zero or negative),"
        i=0
        j=len(self.ingstn_dict)
        while i<j:
            if self.fdp_extrnl_srvr_connct_flg == 'Y' or self.fdp_extrnl_srvr_connct_flg == 'y':
                if self.ingstn_dict[i]['egress_gcs_bckt']!=None and self.ingstn_dict[i]['egress_gcs_bckt']!='':
                    self.egress_from_gcs_file_err_dtl['dtl_egress_src_bckt']=self.egress_file_err_dtl.get('dtl_egress_src_bckt','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['egress_gcs_arch_bckt']!=None and self.ingstn_dict[i]['egress_gcs_arch_bckt']!='':
                    self.egress_from_gcs_file_err_dtl['dtl_egress_arch_bckt']=self.egress_file_err_dtl.get('dtl_egress_arch_bckt','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['extrnl_jdbc_srvr_nm']!=None and self.ingstn_dict[i]['extrnl_jdbc_srvr_nm']!='':
                    self.egress_from_gcs_file_err_dtl['dtl_extrnl_srvr_nm']=self.egress_file_err_dtl.get('dtl_extrnl_srvr_nm','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['extrnl_srvr_usr_id']!=None and self.ingstn_dict[i]['extrnl_srvr_usr_id']!='':
                    self.egress_from_gcs_file_err_dtl['dtl_extrnl_srvr_usr_id']=self.egress_file_err_dtl.get('dtl_extrnl_srvr_usr_id','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['extrnl_srvr_typ']!=None and self.ingstn_dict[i]['extrnl_srvr_typ']!='':
                    self.egress_from_gcs_file_err_dtl['dtl_extrnl_srvr_typ']=self.egress_file_err_dtl.get('dtl_extrnl_srvr_typ','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['extrnl_srvr_secret_id']!=None and self.ingstn_dict[i]['extrnl_srvr_secret_id']!='':
                    self.egress_from_gcs_file_err_dtl['dtl_extrnl_srvr_secret_id']=self.egress_file_err_dtl.get('dtl_extrnl_srvr_secret_id','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['extrnl_srvr_secret_version']!=None and self.ingstn_dict[i]['extrnl_srvr_secret_version']!='':
                    self.egress_from_gcs_file_err_dtl['dtl_extrnl_srvr_secret_ver']=self.egress_file_err_dtl.get('dtl_extrnl_srvr_secret_ver','')+self.ingstn_dict[i]['col_refrn_nm']+","    
            else:
                if self.ingstn_dict[i]['egress_gcs_extrnl_srvr_connct_flg'] not in ('Y','y'):
                    self.egress_from_gcs_file_err_dtl['egress_gcs_extrnl_srvr_connct_flg_dtl']=self.egress_file_err_dtl.get('egress_gcs_extrnl_srvr_connct_flg_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['egress_gcs_bckt']!=None:
                    if self.ingstn_dict[i]['egress_gcs_bckt'].strip()=='':
                        self.egress_from_gcs_file_err_dtl['egress_src_bckt_dtl']=self.egress_file_err_dtl.get('egress_src_bckt_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    elif not self.ingstn_dict[i]['egress_gcs_bckt'].startswith("gs://") and not self.ingstn_dict[i]['egress_gcs_bckt'].endswith("/"):
                        self.egress_from_gcs_file_err_dtl['egress_src_bckt_dtl']=self.egress_file_err_dtl.get('egress_src_bckt_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                else:
                    self.egress_from_gcs_file_err_dtl['egress_src_bckt_dtl']=self.egress_file_err_dtl.get('egress_src_bckt_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['egress_gcs_arch_bckt']!=None:
                    if self.ingstn_dict[i]['egress_gcs_arch_bckt'].strip()=='':
                        self.egress_from_gcs_file_err_dtl['egress_arch_bckt_dtl']=self.egress_file_err_dtl.get('egress_arch_bckt_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    elif not self.ingstn_dict[i]['egress_gcs_arch_bckt'].startswith("gs://") and not self.ingstn_dict[i]['egress_gcs_arch_bckt'].endswith("/"):
                        self.egress_from_gcs_file_err_dtl['egress_arch_bckt_dtl']=self.egress_file_err_dtl.get('egress_arch_bckt_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                else:
                    self.egress_from_gcs_file_err_dtl['egress_arch_bckt_dtl']=self.egress_file_err_dtl.get('egress_arch_bckt_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","    
                if self.ingstn_dict[i]['extrnl_jdbc_srvr_nm']!=None:
                    if self.ingstn_dict[i]['extrnl_jdbc_srvr_nm'].strip()=='':
                        self.egress_from_gcs_file_err_dtl['extrnl_srvr_nm_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_nm_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                else:
                    self.egress_from_gcs_file_err_dtl['extrnl_srvr_nm_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_nm_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    
                if self.ingstn_dict[i]['extrnl_srvr_usr_id']!=None:
                    if self.ingstn_dict[i]['extrnl_srvr_usr_id'].strip()=='':
                        self.egress_from_gcs_file_err_dtl['extrnl_srvr_usr_id_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_usr_id_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                else:
                    self.egress_from_gcs_file_err_dtl['extrnl_srvr_usr_id_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_usr_id_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['extrnl_srvr_typ']!=None:
                    if self.ingstn_dict[i]['extrnl_srvr_typ'].strip()=='':
                        self.egress_from_gcs_file_err_dtl['extrnl_srvr_typ_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_typ_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    elif self.ingstn_dict[i]['extrnl_srvr_typ'].lower() not in ('azure','unix'):
                        self.egress_from_gcs_file_err_dtl['extrnl_srvr_typ_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_typ_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    elif self.ingstn_dict[i]['extrnl_srvr_typ'].lower() == 'azure':  
                        if self.ingstn_dict[i]['azure_tenant_id']!=None:
                            if self.ingstn_dict[i]['azure_tenant_id'].strip()=='':
                                self.egress_from_gcs_file_err_dtl['azure_tnt_id_dtl']=self.egress_file_err_dtl.get('azure_tnt_id_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                        else:
                            self.egress_from_gcs_file_err_dtl['azure_tnt_id_dtl']=self.egress_file_err_dtl.get('azure_tnt_id_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    
                if self.ingstn_dict[i]['extrnl_srvr_secret_id']!=None:
                    if self.ingstn_dict[i]['extrnl_srvr_secret_id'].strip()=='':
                        self.egress_from_gcs_file_err_dtl['extrnl_srvr_secret_id_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_secret_id_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+"," 
                else:
                    self.egress_from_gcs_file_err_dtl['extrnl_srvr_secret_id_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_secret_id_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.ingstn_dict[i]['extrnl_srvr_secret_version']!=None:
                    if self.ingstn_dict[i]['extrnl_srvr_secret_version']<=0:
                        self.egress_from_gcs_file_err_dtl['extrnl_srvr_secret_ver_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_secret_ver_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                else:
                    self.egress_from_gcs_file_err_dtl['extrnl_srvr_secret_ver_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_secret_ver_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
            if self.ingstn_dict[i]['gcs_file_sort_ord_ind']!=None:
                if self.ingstn_dict[i]['gcs_file_sort_ord_ind'].strip()=='':
                    self.egress_from_gcs_file_err_dtl['gcs_file_sort_ord_ind_dtl']=self.egress_file_err_dtl.get('gcs_file_sort_ord_ind_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
                elif self.ingstn_dict[i]['gcs_file_sort_ord_ind'].lower() not in ('a','d'):
                    self.egress_from_gcs_file_err_dtl['gcs_file_sort_ord_ind_dtl']=self.egress_file_err_dtl.get('gcs_file_sort_ord_ind_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
            else:
                self.egress_from_gcs_file_err_dtl['gcs_file_sort_ord_ind_dtl']=self.egress_file_err_dtl.get('gcs_file_sort_ord_ind_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
            if self.ingstn_dict[i]['num_of_file_to_prcs']!=None:
                if self.ingstn_dict[i]['num_of_file_to_prcs']<0:
                    self.egress_from_gcs_file_err_dtl['num_of_file_to_prcs_dtl']=self.egress_file_err_dtl.get('num_of_file_to_prcs_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
            else:
                self.egress_from_gcs_file_err_dtl['num_of_file_to_prcs_dtl']=self.egress_file_err_dtl.get('num_of_file_to_prcs_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","    
            if self.ingstn_dict[i]['file_pattrn']!=None:
                if self.ingstn_dict[i]['file_pattrn'].strip()=='':
                    self.egress_from_gcs_file_err_dtl['file_pattrn_dtl']=self.egress_file_err_dtl.get('file_pattrn_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
            else:
                self.egress_from_gcs_file_err_dtl['file_pattrn_dtl']=self.egress_file_err_dtl.get('file_pattrn_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","        
            if self.ingstn_dict[i]['extrnl_srvr_file_path']!=None:
                if self.ingstn_dict[i]['extrnl_srvr_file_path'].strip()=='':
                    self.egress_from_gcs_file_err_dtl['extrnl_srvr_file_path_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_file_path_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
            else:
                self.egress_from_gcs_file_err_dtl['extrnl_srvr_file_path_dtl']=self.egress_file_err_dtl.get('extrnl_srvr_file_path_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","        
            if self.ingstn_dict[i]['file_exist_err_msg_exclude_flg']!=None:
                if self.ingstn_dict[i]['file_exist_err_msg_exclude_flg'].lower() not in ('n','y'):
                    self.egress_from_gcs_file_err_dtl['file_exist_err_msg_exclude_flg_dtl']=self.egress_file_err_dtl.get('file_exist_err_msg_exclude_flg_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","
            else:
                self.egress_from_gcs_file_err_dtl['file_exist_err_msg_exclude_flg_dtl']=self.egress_file_err_dtl.get('file_exist_err_msg_exclude_flg_dtl','')+self.ingstn_dict[i]['col_refrn_nm']+","        
            if self.fdp_mndrty_file_no_partial_prcs_flg == None:
                self.egress_from_gcs_file_err_dtl['no_partial']="(Mandatory file no Partial flag must be either (y) nor (n)),"
            elif self.fdp_mndrty_file_no_partial_prcs_flg.lower() not in ('y','n'):
                self.egress_from_gcs_file_err_dtl['no_partial']="(Mandatory file no Partial flag must be either (y) nor (n)),"
            i=i+1
    except:
        return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
    return return_message                    


# In[ ]:




def egress_file_to_sharepoint(self, sharepoint_path, gcs_bucket_with_file):
    """
    Transfers a file from Google Cloud Storage to SharePoint.

    Args:
        tenant_id (str): SharePoint tenant ID.
        client_id (str): SharePoint client ID.
        sharepoint_url (str): SharePoint site URL.
        sharepoint_path (str): Path in SharePoint where the file will be uploaded.
        gcs_bucket_with_file (str): GCS path of the source file.

    Returns:
        str: Status message indicating success or failure.
    """

    from security import securityUtil
    securityUtil_instance = securityUtil
    return_message = 'success'
    import ast
    from google.cloud import storage
    from datetime import datetime
    from office365.sharepoint.client_context import ClientContext
    from office365.sharepoint.files.move_operations import MoveOperations
    import re
    import traceback
    try:
        return_message, self.private_entry_key, self.non_private_entry_key = securityUtil_instance.secret_key_fetch_process(
            self, self.prjct_nm, self.fdp_secret_id, self.fdp_secret_version)

        if return_message == 'success' and self.private_entry_key != '':
            # Parse private key
            secret_dict_data = ast.literal_eval(self.private_entry_key)
            temp_file = '/tmp/pkey_' + str(datetime.now()).split('.')[1]
            with open(temp_file, 'w') as file_name:
                file_name.write(secret_dict_data['cert_private_key'])

            # Prepare SharePoint client context
            json_obj = {
                "tenant": self.fdp_tenant_id,
                "client_id": self.fdp_ingstn_jdbc_usr_id,
                "thumbprint": secret_dict_data['cert_thumbprint'],
                "cert_path": temp_file
            }
            ctx = ClientContext(self.fdp_ingstn_jdbc_srvr_nm).with_client_certificate(**json_obj)

            # Download file from GCS
            client = storage.Client()
            bucket_name, blob_name = gcs_bucket_with_file.replace('gs://', '').split('/', 1)
            bucket = client.bucket(bucket_name)
            blob = bucket.blob(blob_name)
            file_contents = blob.download_as_bytes()
            local_file_name = blob_name.split('/')[-1]

                # Upload file to SharePoint
            target_folder = ctx.web.get_folder_by_server_relative_url(sharepoint_path)
            target_folder.upload_file(local_file_name, file_contents).execute_query()
            print(f"File '{local_file_name}' uploaded to SharePoint path: {sharepoint_path}")

        else:
            return_message = "Invalid or missing private key"

    except Exception:
        return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))

    return return_message
