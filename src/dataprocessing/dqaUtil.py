import os
import traceback
import re
from bq_connect import bq_connect
sql_instance = bq_connect()


def dqa_col_vldtn(self,col_nm,index_num):
    """
    Validates if a specified column exists in the source table.

    Args:
        col_nm (str): The name of the column to validate.
        index_num (int): The index of the current record in the ingestion dictionary.

    Updates:
        self.dqa_err_dtl_dict: Dictionary to store error details if the column is not found.
    """
    prjct_nm=self.ingstn_dict[index_num]['src_tbl_full_path'].split('.')[0]
    dtst_nm=self.ingstn_dict[index_num]['src_tbl_full_path'].split('.')[1]
    tbl_nm=self.ingstn_dict[index_num]['src_tbl_full_path'].split('.')[2]
    dqa_col_sql="select 1 as col_fnd from "+prjct_nm+"."+dtst_nm+".INFORMATION_SCHEMA.COLUMNS         where column_name='"+col_nm+"' and table_name='"+tbl_nm+"'"
    rs_dqa_col_sql=sql_instance.bq_sql(dqa_col_sql)
    
    if rs_dqa_col_sql.total_rows==0:
        if self.ingstn_dict[index_num]['col_refrn_nm'] not in self.dqa_err_dtl_dict.get('dqa_col_err',''):
            self.dqa_err_dtl_dict['dqa_col_err']=self.dqa_err_dtl_dict.get('dqa_col_err','')+self.ingstn_dict[index_num]['col_refrn_nm']+","
    else:
        for rs in rs_dqa_col_sql:
            if rs.col_fnd!=1:
                if self.ingstn_dict[index_num]['col_refrn_nm'] not in self.dqa_err_dtl_dict.get('dqa_col_err',''):
                    self.dqa_err_dtl_dict['dqa_col_err']=self.dqa_err_dtl_dict.get('dqa_col_err','')+self.ingstn_dict[index_num]['col_refrn_nm']+","

def dqa_ref_key_vldtn(self,dqa_refrn_key,index_num):
    """
    Validates if a specified decryption reference key exists in the DQA rule reference table.

    Args:
        dqa_refrn_key (str): The decryption reference key to validate.
        index_num (int): The index of the current record in the ingestion dictionary.

    Updates:
        self.dqa_err_dtl_dict: Dictionary to store error details if the reference key is not found.
    """
    dqa_ref_key_sql="select 1 as col_fnd from "+self.fdp_dqa_rule_ref_full_path+" where dqa_refrn_key="+str(dqa_refrn_key)+" and actv_flg in ('Y','y')"
    rs_dqa_ref_key_sql=sql_instance.bq_sql(dqa_ref_key_sql)
    
    if rs_dqa_ref_key_sql.total_rows==0:
        if self.ingstn_dict[index_num]['col_refrn_nm'] not in self.dqa_err_dtl_dict.get('dqa_ref_key_err',''):
            self.dqa_err_dtl_dict['dqa_ref_key_err']=self.dqa_err_dtl_dict.get('dqa_ref_key_err','')+self.ingstn_dict[index_num]['col_refrn_nm']+","
    else:
        for rs in rs_dqa_ref_key_sql:
            if rs.col_fnd!=1:
                if self.ingstn_dict[index_num]['col_refrn_nm'] not in self.dqa_err_dtl_dict.get('dqa_col_err',''):
                    self.dqa_err_dtl_dict['dqa_ref_key_err']=self.dqa_err_dtl_dict.get('dqa_ref_key_err','')+self.ingstn_dict[index_num]['col_refrn_nm']+","

def dqa_dtl_tbl_mtdt_dict(self,grp_prcs_nm,prcs_nm,col_refrn_nm,index_num):
    """
    Validates the detail table metadata and performs column and reference key validation.

    Args:
        grp_prcs_nm (str): Group process name.
        prcs_nm (str): Process name.
        col_refrn_nm (str): Column reference name.
        index_num (int): The index of the current record in the ingestion dictionary.

    Returns:
        str: 'success' if validation passes, 'fail' otherwise.
    """
    return_message='success'
    sql_dqa_dtl="select * from "+self.fdp_dqa_rule_dtl_full_path+" where grp_prcs_nm='"+grp_prcs_nm+"' and prcs_nm='"+prcs_nm+"' and col_refrn_nm ='"+col_refrn_nm+"' and actv_flg in ('Y','y') and dqa_ctgry_cd in ('C','c')"
    
    rs_sql_dqa_dtl=sql_instance.bq_sql(sql_dqa_dtl)

    if rs_sql_dqa_dtl.total_rows == 0:
        return_message='fail'
    else:
        for rs_dqa in rs_sql_dqa_dtl:
            self.dqa_dtl_dict[self.i_dqa]=dict(rs_dqa.items())
            dqa_col_vldtn(self,rs_dqa.col_nm,index_num)
            dqa_ref_key_vldtn(self,rs_dqa.dqa_refrn_key,index_num)
            self.i_dqa=self.i_dqa+1
    return return_message

def dqa_entry_validation(self):
    """
    Validates DQA entries in the ingestion dictionary.

    Returns:
        str: 'success' if all validations pass, otherwise an error message.
    """
    return_message='success'
    i_dqa=0
    j_dqa=len(self.ingstn_dict)
    while i_dqa < j_dqa:
        print(self.ingstn_dict)
        if self.fdp_prcs_typ.lower()=='integration':
            if self.ingstn_dict[i_dqa]['dqa_flg'] not in ('Y','y','N','n'):
                self.dqa_err_dtl_dict['dqa_flg_err']=self.dqa_err_dtl_dict.get('dqa_flg_err','')+self.ingstn_dict[i_dqa]['col_refrn_nm']+","
                if self.ingstn_dict[i_dqa]['dqa_flg'] in ('Y','y'):
                    return_message=dqa_dtl_tbl_mtdt_dict(self,self.ingstn_dict[i_dqa]['grp_prcs_nm'],self.ingstn_dict[i_dqa]['prcs_nm'],self.ingstn_dict[i_dqa]['col_refrn_nm'],i_dqa)
                if return_message=='fail':
                    self.dqa_err_dtl_dict['dqa_entry_missing']=self.dqa_err_dtl_dict.get('dqa_entry_missing','')+self.ingstn_dict[i_dqa]['col_refrn_nm']+","                            
        elif self.fdp_prcs_typ.lower()=='dqa':
            return_message=dqa_dtl_tbl_mtdt_dict(self,self.ingstn_dict[i_dqa]['grp_prcs_nm'],self.ingstn_dict[i_dqa]['prcs_nm'],self.ingstn_dict[i_dqa]['col_refrn_nm'],i_dqa)
            if return_message=='fail':
                self.dqa_err_dtl_dict['dqa_entry_missing']=self.dqa_err_dtl_dict.get('dqa_entry_missing','')+self.ingstn_dict[i_dqa]['col_refrn_nm']+","
        i_dqa=i_dqa+1
        
def sharepoint_file_move(self,remote_src_path,remote_trgt_path,file_to_move):
    """
    This function is to move file within sharepoint.

    Returns:
        str: 'success' if all validations pass, otherwise an error message.
    """
    from datetime import datetime, tzinfo
    from security import securityUtil
    securityUtil_instance = securityUtil
    return_message='success'
    return_message, self.private_entry_key,self.non_private_entry_key= securityUtil_instance.secret_key_fetch_process(self,self.secret_project,self.fdp_secret_id,self.fdp_secret_version)
    
    if return_message=='success' and self.private_entry_key != '':
        print("==>>Add file to bad file folder if exists")
        print("tenant", self.fdp_tenant_id,            " client_id", self.fdp_ingstn_jdbc_usr_id)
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
        print(f"===>>Bad file current location:{remote_src_path}/{file_to_move}, Bad file folder:{remote_trgt_path} exists?:{bad_folder.exists}")
        if bad_folder.exists:
            file_from = ctx.web.get_file_by_server_relative_url(f"{remote_src_path}/{file_to_move}")
            file_to = file_from.move_to_using_path(remote_trgt_path,MoveOperations.overwrite).execute_query()
            print("===>>Moved files to bad file folder on sharepoint for further review")
            
    return return_message
