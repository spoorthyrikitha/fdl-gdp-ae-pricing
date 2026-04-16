import traceback
import re
import os
from datetime import datetime
from google.cloud import bigquery,storage
from collections import OrderedDict
import ingestionUtil as iu

class tptIngestion:
    def __init__(self, analytics_instance, **kwargs):
        self.tpt_param_dict={}
        self.ingress_tpt_col_valdtn_err_dtl = {}        
        self.ai = analytics_instance
        self.connct_key=''
        self.src_tbl_full_path = kwargs.get('src_tbl_full_path')
        self.col_refrn_nm = kwargs.get('col_refrn_nm')
        self.full_table=self.ai.my_dict[self.col_refrn_nm]
        self.tbl_nm = kwargs.get('tbl_nm')
        self.num_of_columns = kwargs.get('num_of_columns')
        self.jdbc_src_incrmnt_flg = kwargs.get('jdbc_src_incrmnt_flg')
        self.jdbc_src_incrmnt_col = kwargs.get('jdbc_src_incrmnt_col')
        self.ingstn_to_eml_id = kwargs.get('ingstn_to_eml_id')
        self.ingstn_eml_notifctn_flg = kwargs.get('ingstn_eml_notifctn_flg')
        
        
        print(self.src_tbl_full_path )        
        print(self.tbl_nm  )
        print(self.num_of_columns  )
        print(self.jdbc_src_incrmnt_flg  )
        print(self.jdbc_src_incrmnt_col  )
        print(self.ingstn_to_eml_id  )
        print(self.ingstn_eml_notifctn_flg  )


    
    def tpt_ingestion_process(self):
        return_message = 'success'
        client = bigquery.Client()
        from security import securityUtil
        securityUtil_instance = securityUtil
        import ingestionUtil as iu
        try:
            #return_message = self.ai.secret_key_fetch_process(self.ai.fdp_secret_id, self.ai.fdp_secret_version)
            return_message,self.private_entry_key,self.non_private_entry_key= securityUtil_instance.secret_key_fetch_process(self,self.ai.secret_project,self.ai.fdp_secret_id,self.ai.fdp_secret_version)
            if return_message == 'success':
                return_message = self.tpt_ingress_prevaldtn()
                if return_message == 'success':
                    try:
                        self.connct_key = self.ai.yarn_app_id + '_' + str(datetime.now()).split('.')[1]
                        return_message = self.tpt_param_value_prep()
                        if return_message == 'success':
                            return_message = self.tpt_tmplt_prep()
                            if return_message == 'success':
                                return_message = self.tpt_exec_process()
                                if return_message == 'success':
                                    if self.tpt_param_dict['record_completed_line'] ==0:
                                        return_message=self.update_abc_tables()
                                    else:
                                        storage_client = storage.Client()
                                        bucket = self.ai.fdp_ingstn_lnd_gcs.split("/")[2]
                                        gcs_bucket = storage_client.bucket(bucket)
                                        if self.ai.fdp_ingstn_lnd_gcs[len(self.ai.fdp_ingstn_lnd_gcs)-1] != '/':
                                            self.ai.fdp_ingstn_lnd_gcs=self.ai.fdp_ingstn_lnd_gcs+'/'
                                        gcs_path='/'.join(self.ai.fdp_ingstn_lnd_gcs.split('/')[3:-1])+'/'
                                        iu.copy_local_directory_to_gcs(self.tpt_param_dict['data_local_path'], gcs_bucket, gcs_path) # copying file to GCS
                                        print(self.tpt_param_dict['data_local_path'],gcs_bucket,gcs_path)
                                        return_message=self.ai.get_file_from_gcs()
                                        
                                        if return_message=='success':
                                            return_message=self.update_abc_tables()

                    except:
                        return_message = re.sub('\n', ' ',
                                                str(re.sub('\'', ' ', str(traceback.format_exc()))))
                if return_message == 'success':
                    return_message = iu.final_ingstn_job_status_update(self)

        except:
            return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))

        return return_message


    def tpt_ingress_prevaldtn(self):
        return_message = 'success'
        return_message_temp = ''
        try:
            return_message = self.tpt_ingress_col_lvl_valdtn()
            if len(self.ingress_tpt_col_valdtn_err_dtl) != 0:
                if self.ingress_tpt_col_valdtn_err_dtl.get('tpt_tmplt_fle_path_err', '') != '':
                    return_message_temp = return_message_temp + self.ingress_tpt_col_valdtn_err_dtl[
                                                                    'tpt_tmplt_fle_path_err'][:-1]
                if self.ingress_tpt_col_valdtn_err_dtl.get('tpt_bucket_name_err', '') != '':
                    return_message_temp = return_message_temp + self.ingress_tpt_col_valdtn_err_dtl[
                                                                    'tpt_bucket_name_err'][:-1]
                if self.ingress_tpt_col_valdtn_err_dtl.get('ingstn_typ_err', '') != '':
                    return_message_temp = return_message_temp + self.ingress_tpt_col_valdtn_err_dtl['ingstn_typ_err'][
                                                                :-1]
                if self.ingress_tpt_col_valdtn_err_dtl.get('jdbc_srvr_nm_err', '') != '':
                    return_message_temp = return_message_temp + self.ingress_tpt_col_valdtn_err_dtl['jdbc_srvr_nm_err'][
                                                                :-1]
                if self.ingress_tpt_col_valdtn_err_dtl.get('jdbc_usr_id_err', '') != '':
                    return_message_temp = return_message_temp + self.ingress_tpt_col_valdtn_err_dtl['jdbc_usr_id_err'][
                                                                :-1]
                if self.ingress_tpt_col_valdtn_err_dtl.get('secret_id_err', '') != '':
                    return_message_temp = return_message_temp + self.ingress_tpt_col_valdtn_err_dtl['secret_id_err'][:-1]
                if self.ingress_tpt_col_valdtn_err_dtl.get('secret_version_err', '') != '':
                    return_message_temp = return_message_temp + self.ingress_tpt_col_valdtn_err_dtl[
                                                                    'secret_version_err'][:-1]
                if self.ingress_tpt_col_valdtn_err_dtl.get('ingstn_to_eml_id', '') != '':
                    return_message = return_message + "(When Ingestion Email flag is set to Y then atleast one valid email address must present in ingstn_to_eml_id, Impacted col_refrn_nm -->" + \
                                     self.ingress_tpt_col_valdtn_err_dtl['ingstn_to_eml_id'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('td_stg_tbl_drp_ind_err', '') != '':
                    return_message_temp = return_message_temp + "(Teradata stage table drop indicator cannot be numm or Empty Y/N, impacted col_refrn_nm -->" + \
                                          self.ingress_tpt_col_valdtn_err_dtl['td_stg_tbl_drp_ind_err'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('td_stg_tbl_suffx_err', '') != '':
                    return_message_temp = return_message_temp + "(Teradata stage table suffix value cannot by null or empty, impacted col_refrn_nm -->" + \
                                          self.ingress_tpt_col_valdtn_err_dtl['td_stg_tbl_suffx_err'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('tpt_td_tbl_trnc_ld_err', '') != '':
                    return_message_temp = return_message_temp + "(You have to mention Y/N in the column tpt_td_tbl_trnc_ld Y means truncate and load N means do not truncate, impacted col_refrn_nm -->" + \
                                          self.ingress_tpt_col_valdtn_err_dtl['tpt_td_tbl_trnc_ld_err'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('src_trgt_mapping_eval', '') != '':
                    return_message = return_message + "(Number of columns in Source to Target mapping is not equal to number of columns in Detail Metadata, Impacted col_refrn_nm -->" + \
                                     self.ingress_tpt_col_valdtn_err_dtl['src_trgt_mapping_eval'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('trgt_data_type_err', '') != '':
                    return_message = return_message + "(Target GCP landing table must have all String data type, Impacted col_refrn_nm -->" + \
                                     self.ingress_tpt_col_valdtn_err_dtl['trgt_data_type_err'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('jdbc_src_incrmnt_flg_empty', '') != '':
                    return_message = return_message + "(JDBC source incremental flag cannot be Null (Y/N/C --> Custom), Impacted col_refrn_nm -->" + \
                                     self.ingress_tpt_col_valdtn_err_dtl['jdbc_src_incrmnt_flg_empty'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('src_tbl_full_path_err', '') != '':
                    return_message_temp = return_message_temp + "(Target TD table column cannot be None/Space/Empty and it must have database.tablename format, impacted col_refrn_nm -->" + \
                                          self.ingress_tpt_col_valdtn_err_dtl['src_tbl_full_path_err'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('src_to_trgt_mapping_err', '') != '':
                    return_message_temp = return_message_temp + "(Source to Target Mapping entry is missing or column mismatch between source table, impacted col_refrn_nm -->" + \
                                          self.ingress_tpt_col_valdtn_err_dtl['src_to_trgt_mapping_err'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('jdbc_src_incrmnt_flg_col_val', '') != '':
                    return_message = return_message + "(JDBC Source incremental column must be in Source to Target Mapping table and must be only one column, Impacted col_refrn_nm -->" + \
                                     self.ingress_tpt_col_valdtn_err_dtl['jdbc_src_incrmnt_flg_col_val'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('jdbc_src_incrmnt_flg_data_type', '') != '':
                    return_message = return_message + "(Source incremental column datatype must be Date,integer or Timestamp, Impacted col_refrn_nm -->" + \
                                     self.ingress_tpt_col_valdtn_err_dtl['jdbc_src_incrmnt_flg_data_type'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('jdbc_src_incrmnt_col_val', '') != '':
                    return_message = return_message + "(When Source incremental flag is Y then Incremental column must present in STT Mapping table, Impacted col_refrn_nm -->" + \
                                     self.ingress_tpt_col_valdtn_err_dtl['jdbc_src_incrmnt_col_val'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('jdbc_src_incrmnt_col_custom_val', '') != '':
                    return_message = return_message + "(When Incremental flsg is set to custom then incremental value must not contain double quotes, Impacted col_refrn_nm -->" + \
                                     self.ingress_tpt_col_valdtn_err_dtl['jdbc_src_incrmnt_col_custom_val'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('src_trgt_mapping_trgt_tbl_alias_col_nm_err', '') != '':
                    return_message_temp = return_message_temp + "(Source to Target Mapping Target table Alias column cannot start with numeric or cannot be empty/space, impacted col_refrn_nm -->" + \
                                          self.ingress_tpt_col_valdtn_err_dtl[
                                              'src_trgt_mapping_trgt_tbl_alias_col_nm_err'][:-1] + ") "
                if self.ingress_tpt_col_valdtn_err_dtl.get('src_trgt_mapping_trgt_tbl_alias_col_nm_err', '') != '':
                    return_message_temp = return_message_temp + "(Source to Target Mapping Target table Alias column name error, impacted col_refrn_nm -->" + \
                                          self.ingress_tpt_col_valdtn_err_dtl[
                                              'src_trgt_mapping_trgt_tbl_alias_col_nm_err'][:-1] + ") "

            if return_message_temp != '':
                return_message = return_message_temp
        except:
            return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message


    def tpt_ingress_col_lvl_valdtn(self):
        return_message = 'success'
        
        c = bigquery.Client()
        try:
            src_col = []
            trgt_data_type_err = 'N'
            if self.ai.fdp_ingstn_typ == None:
                self.ingress_tpt_col_valdtn_err_dtl['ingstn_typ_err'] = "(ingestion type must be tpt),"
            elif self.ai.fdp_ingstn_typ.strip() == '' or self.ai.fdp_ingstn_typ.lower() not in ('tpt'):
                self.ingress_tpt_col_valdtn_err_dtl['ingstn_typ_err'] = "(ingestion type must be tpt),"
            if self.ai.fdp_ingstn_jdbc_srvr_nm == None or self.ai.fdp_ingstn_jdbc_srvr_nm.strip() == '':
                self.ingress_tpt_col_valdtn_err_dtl['jdbc_srvr_nm_err'] = "(Server Name cannot be None/null/space/empty),"
            if self.ai.fdp_ingstn_jdbc_usr_id == None or self.ai.fdp_ingstn_jdbc_usr_id.strip() == '':
                self.ingress_tpt_col_valdtn_err_dtl['jdbc_usr_id_err'] = "(Server User ID cannot be None/null/space/empty),"
            if self.ai.fdp_extrnl_srvr_typ == None or self.ai.fdp_extrnl_srvr_typ == '':
                self.ingress_tpt_col_valdtn_err_dtl[
                    'fdp_extrnl_srvr_typ'] = "(External server type cannot be None/null/space/empty),"
            if self.ai.fdp_secret_id == None or self.ai.fdp_secret_id.strip() == '':
                self.ingress_tpt_col_valdtn_err_dtl['secret_id_err'] = "(Secret ID column cannot be None/null/space/empty),"
            if self.ai.fdp_secret_version == None or self.ai.fdp_secret_version <= 0:
                self.ingress_tpt_col_valdtn_err_dtl[
                    'secret_version_err'] = "(Secret version column cannot be space/empty/Zero/Negative number),"
            if self.ai.tpt_ingstn_tmplte_fle_path == '':
                self.ingress_tpt_col_valdtn_err_dtl[
                    'tpt_ingstn_tmplte_fle_path'] = "(Use latest sys Configuration file from FDM Framework folder. Tpt Template path is missing),"
            if self.ai.tpt_bucket_name == '':
                self.ingress_tpt_col_valdtn_err_dtl[
                    'tpt_bucket_name_err'] = "(TPT template gcs Bucket name missing, use latest sys configuration from FDM Framework branch),"

            qry = "select src_obj_col_nm,src_obj_col_datatyp,trgt_tbl_col_nm,trgt_tbl_datatyp from " + self.ai.fdl_src_trgt_mapping_full_path + " where trgt_tbl_nm='" + \
                  self.ai.my_dict[self.col_refrn_nm] + "' and src_obj_nm_1='" + \
                  self.src_tbl_full_path + "' and actv_flg='Y'"
            print(qry)
            rs_qry = c.query(qry).result()
            if rs_qry.total_rows == 0 or self.num_of_columns != rs_qry.total_rows:
                self.ingress_tpt_col_valdtn_err_dtl['src_trgt_mapping_eval'] = self.ingress_tpt_col_valdtn_err_dtl.get(
                    'src_trgt_mapping_eval', '') + self.col_refrn_nm + ","
            else:
                for r in rs_qry:
                    if r.trgt_tbl_datatyp.lower() != 'string':
                        trgt_data_type_err = 'Y'
                    src_col.append(r.src_obj_col_nm)
                if trgt_data_type_err == 'Y':
                    self.ingress_tpt_col_valdtn_err_dtl['trgt_data_type_err'] = self.ingress_tpt_col_valdtn_err_dtl.get(
                        'trgt_data_type_err', '') + self.col_refrn_nm + ","
            if self.jdbc_src_incrmnt_flg == None or self.jdbc_src_incrmnt_flg == '' or self.jdbc_src_incrmnt_flg not in (
                    'C', 'c', 'Y', 'y', 'N', 'n'):
                self.ingress_tpt_col_valdtn_err_dtl['jdbc_src_incrmnt_flg_empty'] = self.ingress_tpt_col_valdtn_err_dtl.get(
                    'jdbc_src_incrmnt_flg_empty', '') + self.col_refrn_nm + ","
            elif self.jdbc_src_incrmnt_flg not in ('N', 'n'):
                qry = "select src_obj_col_nm,src_obj_col_datatyp from " + self.ai.fdl_src_trgt_mapping_full_path + " where trgt_tbl_nm='" + \
                      self.ai.my_dict[self.col_refrn_nm] + "' and src_obj_nm_1='" + \
                      self.src_tbl_full_path + "' and actv_flg='Y' and lower(src_col_key_ind) in ('i')"
                print(qry)
                rs_qry = c.query(qry).result()
                # print('vinoth test')
                print(rs_qry.total_rows)
                if rs_qry.total_rows == 0 or rs_qry.total_rows > 1:
                    self.ingress_tpt_col_valdtn_err_dtl[
                        'jdbc_src_incrmnt_flg_col_val'] = self.ingress_tpt_col_valdtn_err_dtl.get(
                        'jdbc_src_incrmnt_flg_col_val', '') + self.col_refrn_nm + ","
                    for r in rs_qry:
                        if r.src_obj_col_datatyp == None or r.src_obj_col_datatyp == '' or r.src_obj_col_datatyp not in (
                                'Integer', 'integer', 'int64', 'INT64', 'Int64', 'date', 'Date', 'DATE', 'Timestamp',
                                'timestamp'):
                            self.ingress_tpt_col_valdtn_err_dtl[
                                'jdbc_src_incrmnt_flg_data_type'] = self.ingress_tpt_col_valdtn_err_dtl.get(
                                'jdbc_src_incrmnt_flg_data_type', '') + +self.col_refrn_nm + ","
                        if trim(self.jdbc_src_incrmnt_col) != trim(r.src_obj_col_nm) and \
                                self.jdbc_src_incrmnt_flg in ('Y', 'y'):
                            self.ingress_tpt_col_valdtn_err_dtl[
                                'jdbc_src_incrmnt_col_val'] = self.ingress_tpt_col_valdtn_err_dtl.get(
                                'jdbc_src_incrmnt_col_val', '') + self.col_refrn_nm + ","
                        if '"' in trim(self.jdbc_src_incrmnt_col) and self.jdbc_src_incrmnt_flg in ('C', 'c'):
                            self.ingress_tpt_col_valdtn_err_dtl[
                                'jdbc_src_incrmnt_col_custom_val'] = self.ingress_tpt_col_valdtn_err_dtl.get(
                                'jdbc_src_incrmnt_col_custom_val', '') + self.col_refrn_nm + ","
            if self.ai.fdp_prcs_typ.lower() == 'ingestion':
                if self.ingstn_eml_notifctn_flg in ('Y', 'y') and (
                        self.ingstn_to_eml_id == None or self.ingstn_to_eml_id == ''):
                    self.ingress_tpt_col_valdtn_err_dtl['ingstn_to_eml_id'] = self.ingress_tpt_col_valdtn_err_dtl.get(
                        'ingstn_to_eml_id',
                        '') + \
                                                                              self.col_refrn_nm + ","

            if self.src_tbl_full_path == None:
                self.ingress_tpt_col_valdtn_err_dtl[
                    'src_tbl_full_path_err'] = self.ingress_tpt_col_valdtn_err_dtl.get('src_tbl_full_path_err', '') + \
                                               self.col_refrn_nm + ","
            elif self.src_tbl_full_path.strip() == '':
                self.ingress_tpt_col_valdtn_err_dtl[
                    'src_tbl_full_path_err'] = self.ingress_tpt_col_valdtn_err_dtl.get('src_tbl_full_path_err', '') + \
                                               self.col_refrn_nm + ","
            elif len(self.src_tbl_full_path.split('.')) != 2:
                self.ingress_tpt_col_valdtn_err_dtl[
                    'src_tbl_full_path_err'] = self.ingress_tpt_col_valdtn_err_dtl.get('src_tbl_full_path_err', '') + \
                                               self.col_refrn_nm + ","

            return_message = self.tpt_ingress_src_to_trgt_entry_valdtn(self.col_refrn_nm,
                                                                      self.ai.my_dict[
                                                                          self.col_refrn_nm],
                                                                      self.src_tbl_full_path)
            if return_message not in ('success', 'No Entry', 'Column mismatch'):
                # break
                pass
            elif return_message == 'Failed':
                self.ingress_tpt_col_valdtn_err_dtl[
                    'src_to_trgt_mapping_err'] = self.ingress_tpt_col_valdtn_err_dtl.get('src_to_trgt_mapping_err',
                                                                                         '') + self.col_refrn_nm + ","
            elif return_message == 'Column mismatch':
                self.ingress_tpt_col_valdtn_err_dtl[
                    'src_to_trgt_mapping_err'] = self.ingress_tpt_col_valdtn_err_dtl.get('src_to_trgt_mapping_err',
                                                                                         '') + self.col_refrn_nm + ","
        except:
            return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message


    def tpt_param_value_prep(self):
        self.data_extract_sql = ''
        self.tpt_schema = ''
        self.tpt_src_rec_cnt_sql = ''
        self.tpt_trgt_sql = OrderedDict()
        self.tpt_where_clause = ''        
        tbl_struct = ''
        converted_qry=''
        return_message = 'success'
        c = bigquery.Client()
        try:
            self.tpt_param_dict['UserPassword'] = self.non_private_entry_key.strip()
            self.tpt_param_dict['UserName'] = self.ai.fdp_ingstn_jdbc_usr_id
            self.tpt_param_dict['TdpId'] = self.ai.fdp_ingstn_jdbc_srvr_nm
            self.tpt_param_dict['PrivateLogName'] = self.tbl_nm + "_" + \
                                                    'ingestion' + "_tptload_log"
            self.tpt_param_dict['TargetTable'] = self.src_tbl_full_path + "_" + \
                                                 'ingestion'
            self.tpt_param_dict['LogTable'] = self.src_tbl_full_path + "_" + \
                                              'ingestion' + "_log"
            self.tpt_param_dict['ErrorTable1'] = self.src_tbl_full_path + "_" + \
                                                 'ingestion' + "_err1"
            self.tpt_param_dict['ErrorTable2'] = self.src_tbl_full_path + "_" + \
                                                 'ingestion' + "_err2"
            self.tpt_param_dict['yarn_id'] = self.ai.yarn_app_id            
            self.tpt_param_dict['FileName'] = self.tbl_nm + "_data_ingress.txt.gz"
            data_local_path = "/tmp/" + self.tbl_nm + "_data_" + self.connct_key
            data_local_full_path = data_local_path + "/" + self.tbl_nm + "_data_ingress.txt.gz"
            self.tpt_param_dict['data_local_full_path'] = data_local_full_path
            create_main_folder = "/tmp/" + self.tbl_nm + "_" + self.connct_key            
            tpt_job_level_log_file_full_path = "/tmp/tpt_log_" + self.tbl_nm + "_" + \
                                     'ingress' + "_" + self.connct_key + ".txt"
            self.tpt_param_dict['tpt_job_level_log_file_name'] = tpt_job_level_log_file_full_path.split('/')[2]
            self.tpt_param_dict['tpt_job_level_log_file_full_path'] = tpt_job_level_log_file_full_path           
            self.tpt_param_dict['create_main_folder']=create_main_folder
            self.tpt_param_dict['data_local_path']=data_local_path
            self.tpt_param_dict['directorypath'] = data_local_path + "/"
            tpt_script_local_path = "/tmp/tpt_" + self.tbl_nm + "_script_" + self.connct_key+ "_" + 'ingestion' + ".txt"
            self.tpt_param_dict['tpt_script_local_path'] = tpt_script_local_path
            os.makedirs(create_main_folder)
            os.makedirs(data_local_path)
            

            qry = "select src_obj_col_nm,trgt_tbl_col_nm,src_obj_col_datatyp,src_col_key_ind,src_tbl_alias_col_nm,src_tbl_col_custm_cnvrt from " + self.ai.fdl_src_trgt_mapping_full_path + " where src_obj_nm_1='" + self.src_tbl_full_path + "' and trgt_tbl_nm='" + self.full_table + "' and actv_flg='Y' order by ordinal_position asc"
            print(qry)

            rs_qry = c.query(qry).result()
            for r in rs_qry:
                if r.src_tbl_alias_col_nm == None or r.src_tbl_alias_col_nm == '':
                    if r.src_tbl_col_custm_cnvrt == None or r.src_tbl_col_custm_cnvrt == '':
                        if r.src_obj_col_datatyp.lower()[:9]=='timestamp':
                            self.data_extract_sql = self.data_extract_sql+"CAST("+ r.src_obj_col_nm +" AS "+ r.src_obj_col_datatyp+"),"
                        else:
                            self.data_extract_sql = self.data_extract_sql+"TRIM(CAST("+ r.src_obj_col_nm +" AS "+ r.src_obj_col_datatyp+")),"
                        self.tpt_schema = self.tpt_schema + r.src_obj_col_nm + ' ' + r.src_obj_col_datatyp + ','
                        self.tpt_trgt_sql[r.src_obj_col_nm] = r.trgt_tbl_col_nm
                    else:
                        self.data_extract_sql = self.data_extract_sql + r.src_tbl_col_custm_cnvrt + " as " + r.src_obj_col_nm + ","
                        self.tpt_schema = self.tpt_schema + r.src_tbl_col_custm_cnvrt + " as " + r.src_obj_col_nm + ' ' + r.src_obj_col_datatyp + ','
                        self.tpt_trgt_sql[r.src_obj_col_nm] = r.trgt_tbl_col_nm
                else:
                    if r.src_tbl_col_custm_cnvrt == None or r.src_tbl_col_custm_cnvrt == '':
                        self.data_extract_sql = self.data_extract_sql + r.src_obj_col_nm + " as " + r.src_tbl_alias_col_nm + ","
                        self.tpt_schema = self.tpt_schema + r.src_obj_col_nm + " as " + r.src_tbl_alias_col_nm + ' ' + r.src_obj_col_datatyp + ','
                        self.tpt_trgt_sql[r.src_tbl_alias_col_nm] = r.trgt_tbl_col_nm
                    else:
                        self.data_extract_sql = self.data_extract_sql + r.src_tbl_col_custm_cnvrt + " as " + r.src_tbl_alias_col_nm + ","
                        self.tpt_schema = self.tpt_schema + r.src_tbl_col_custm_cnvrt + " as " + r.src_tbl_alias_col_nm + ' ' + r.src_obj_col_datatyp + ','
                        self.tpt_trgt_sql[r.src_tbl_alias_col_nm] = r.trgt_tbl_col_nm
                if self.jdbc_src_incrmnt_flg == 'Y' and r.src_obj_col_nm == self.jdbc_src_incrmnt_col:
                    return_message = self.ai.jdbc_src_incremental_val(self.src_tbl_full_path, self.full_table, self.jdbc_src_incrmnt_col,
                                                                   r.src_obj_col_datatyp)
                if self.jdbc_src_incrmnt_flg in ('c', 'C', 'y', 'Y') and r.src_col_key_ind in ('i', 'I'):
                    self.jdbc_incrmnt_col_nm = r.trgt_tbl_col_nm
                    self.jdbc_src_incrmnt_col_nm = r.src_obj_col_nm

            self.tpt_param_dict['tbl_struct'] = self.tpt_schema[:-1]

            if return_message == 'success':
                if self.jdbc_src_incrmnt_flg == 'N':
                    self.data_extract_sql = "select " + self.data_extract_sql[:-1] + \
                                            " from " + self.src_tbl_full_path + ";"
                    self.tpt_src_rec_cnt_sql = "select count(*) cnt from " + self.src_tbl_full_path + ";"
                elif self.jdbc_src_incrmnt_flg == 'Y':
                    converted_qry=self.ai.jdbc_where_clause.replace("'", "''")
                    self.data_extract_sql = "select " + self.data_extract_sql[:-1] + \
                                            " from " + self.src_tbl_full_path + converted_qry + ";"
                    self.tpt_src_rec_cnt_sql = "select count(*) cnt from " + self.src_tbl_full_path + converted_qry + ";"
                elif self.jdbc_src_incrmnt_flg == 'C':
                    converted_qry=self.jdbc_src_incrmnt_col.replace("'", "''")
                    self.data_extract_sql = "select " + self.data_extract_sql[:-1] + \
                                            " from " + self.src_tbl_full_path + " where " + converted_qry + ";"
                    self.tpt_src_rec_cnt_sql = "select count(*) cnt from " + self.src_tbl_full_path + " where " + self.jdbc_src_incrmnt_col + ";"
            print(self.data_extract_sql)
            self.tpt_param_dict['select_sql'] = self.data_extract_sql

        except:
            return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))

        return return_message
    
    def tpt_ingress_src_to_trgt_entry_valdtn(self, col_refrn_nm, src_tbl, trgt_tbl):
        from google.cloud import bigquery
        import traceback
        import re

        return_message = 'success'

        c = bigquery.Client()
        project_nm = src_tbl.split('.')[0]
        dataset_nm = src_tbl.split('.')[1]
        table_nm = src_tbl.split('.')[2]
        try:

            sql_1 = "select a.trgt_tbl_col_nm,b.column_name,a.trgt_tbl_alias_col_nm from (select trgt_tbl_col_nm,trgt_tbl_alias_col_nm from " + self.ai.fdl_src_trgt_mapping_full_path + " where src_obj_nm_1='" + trgt_tbl + \
                    "' and trgt_tbl_nm='" + src_tbl + "' and actv_flg='Y') a left join (SELECT column_name from " + project_nm + "." + dataset_nm + \
                    ".INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME='" + table_nm + "') b on a.trgt_tbl_col_nm=b.column_name"
            print(sql_1)

            r_sql_1 = c.query(sql_1).result()

            if r_sql_1.total_rows == 0:
                return_message = 'No Entry'
            else:
                for r in r_sql_1:
                    if r.column_name is None:
                        return_message = 'Column mismatch'
                    if r.trgt_tbl_alias_col_nm is not None:
                        if r.trgt_tbl_alias_col_nm.strip() != '' and (
                                re.match(r"^\d", r.trgt_tbl_alias_col_nm) or re.match(r"^\d+$",
                                                                                      r.trgt_tbl_alias_col_nm)):
                            self.ingress_tpt_col_valdtn_err_dtl[
                                'src_trgt_mapping_trgt_tbl_alias_col_nm_err'] = self.ingress_tpt_col_valdtn_err_dtl.get(
                                'src_trgt_mapping_trgt_tbl_alias_col_nm_err', '') + col_refrn_nm + ","
        except:
            return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
    
    def tpt_tmplt_prep(self):
        import traceback
        import re
        return_message = 'success'        
        try:
            return_message = self.ai.tpt_tmplt_read_from_gcs(self.ai.tpt_bucket_name, self.ai.tpt_ingstn_tmplte_fle_path)
            if return_message == 'success':
                for key1, val in self.tpt_param_dict.items():
                    self.ai.tpt_tmplt_content = self.ai.replace_string(self.ai.tpt_tmplt_content, key1, str(val))
                return_message = self.ai.write_file(self.ai.tpt_tmplt_content, self.tpt_param_dict['tpt_script_local_path'])
        except:
            return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
        
    
    def tpt_exec_process(self):
        import os
        import codecs
        return_message = 'success'
        try:
            tpt_job_level_log_file=self.tpt_param_dict['tpt_job_level_log_file_full_path']            
            script_path = self.tpt_param_dict['tpt_script_local_path']
            create_main_folder = self.tpt_param_dict['create_main_folder']
            tpt_command = f'tbuild -f {script_path} -r {create_main_folder} -L {create_main_folder} > {tpt_job_level_log_file} 2>&1'
            print(tpt_command)
            status_code = os.system(tpt_command)
            with codecs.open(tpt_job_level_log_file, "r", encoding='utf-8', errors='ignore') as file:
                print(file.readlines())
            if status_code != 0:
                return_message = 'TPT script failed with status code of ' + str(status_code)
#             self.ai.tpt_clean_up_local_path(self.tpt_param_dict['data_local_path'])
            return_message=self.tpt_ingress_rec_cnt_logic(tpt_job_level_log_file)
            if return_message=='success':
                self.ai.upload_file_to_gcs(tpt_job_level_log_file, self.ai.tpt_bucket_name,
                                        self.ai.tpt_script_log_path + self.tpt_param_dict['tpt_job_level_log_file_name'])

        except:
            return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
    
           
    def tpt_ingress_rec_cnt_logic(self,tpt_job_level_log_file):
        import re
        return_message = 'success'
        total_record=0
        self.tpt_param_dict['record_completed_line']=None
        self.tpt_param_dict['discard_match_line']=None
        self.tpt_param_dict['written_in_file_match_line']=None
        try:
            with open(tpt_job_level_log_file, "r") as file:
                log_lines = file.readlines()


            for line in log_lines:
                record_match = re.search(r"Total Rows Exported:\s+(\d+)", line)
                discard_match = re.search(r"Total Rows Discarded:\s+(\d+)", line)
                written_in_file_match = re.search(r"Number of records processed:\s+(\d+)", line)


                if record_match:
                    self.tpt_param_dict['record_completed_line'] = int(record_match.group(1).strip())
                if discard_match:
                    self.tpt_param_dict['discard_match_line'] = int(discard_match.group(1).strip())
                if written_in_file_match:
                    self.tpt_param_dict['written_in_file_match_line'] = int(written_in_file_match.group(1).strip())
       
            if self.tpt_param_dict['record_completed_line']==None or  self.tpt_param_dict['discard_match_line']==None \
            or self.tpt_param_dict['written_in_file_match_line']==None:
                return_message = "The tpt script failed to execute,  please check the script.--> check : gs://" + self.ai.tpt_bucket_name +"/"+ self.ai.tpt_script_log_path + \
                              self.tpt_param_dict['tpt_job_level_log_file_name'] + " and gs://" + self.ai.tpt_bucket_name +"/"+ self.ai.tpt_script_log_path + \
                              self.tpt_param_dict['tpt_job_level_log_file_name']
                self.ai.upload_file_to_gcs(self.tpt_param_dict['tpt_job_level_log_file_full_path'],self.ai.tpt_bucket_name,self.ai.tpt_script_log_path+tpt_job_level_log_file.split('/')[2])
            else:
                print('record process : ',self.tpt_param_dict['record_completed_line'])
                print('discard records : ',self.tpt_param_dict['discard_match_line'])
                print('written in file records : ',self.tpt_param_dict['written_in_file_match_line'])
                
        except:
            return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
        
    def update_abc_tables(self):
        return_message = 'success'
        try:        
            c = bigquery.Client()
            lnd_rec_insrt_ts_temp = str(self.ai.file_ingst_prcs_st_ts)
            connct_key_temp=self.ai.connct_token_id
            if self.tpt_param_dict['record_completed_line'] ==0:
                status = "Completed"
                err_msg = "No records to Extract from Teradata Table"          
                sql_insert = "insert into " + str(self.ai.ingst_abc_tbl_full_path) + " values ('" + str(self.ai.grp_prcs_nm) + "','" + str(self.ai.prcs_nm) + "','" + str(self.src_tbl_full_path) + "','" + str(self.full_table) + "',null," + str(0) + "," + str(0) + ",'" + str(self.ai.yarn_app_id) + "','" + str(connct_key_temp) + "','" + str(status) + "','" + str(err_msg) + "',cast('" + str(datetime.now()) + "' as datetime),current_datetime,null,null)"
                rs_sql_insert = c.query(sql_insert).result()
            else:     
                if self.jdbc_src_incrmnt_flg.lower() in ('c', 'y'):
                    qry1 = "select min(" + self.jdbc_incrmnt_col_nm + ") min_val,max(" + self.jdbc_incrmnt_col_nm + ") max_val,count(*) trgt_rec_cnt from " + \
                           self.full_table + " where cast(lnd_rec_insrt_ts as timestamp)=cast('" + lnd_rec_insrt_ts_temp + "' as timestamp)"
                    print(qry1)
                    rs_qry1 = c.query(qry1).result()
                else:
                    qry1 = "select count(*) trgt_rec_cnt from " + self.full_table + " where cast(lnd_rec_insrt_ts as timestamp)=cast('" + lnd_rec_insrt_ts_temp + "' as timestamp)"
                    print(qry1)
                    rs_qry1 = c.query(qry1).result()
                for r in rs_qry1:
                    self.tpt_param_dict['trgt_rec_cnt'] = r.trgt_rec_cnt
                    if self.jdbc_src_incrmnt_flg.lower() in (
                    'c', 'y') and self.tpt_param_dict['record_completed_line'] == self.tpt_param_dict['trgt_rec_cnt']:
                        qry_del = "DELETE FROM " + str(self.ai.fdl_src_incrmnt_col_val_full_path) + " WHERE src_obj_nm_1='" + str(self.src_tbl_full_path) + "' AND trgt_tbl_nm='" + str(self.full_table) + "' AND src_obj_col_nm='" + str(self.jdbc_src_incrmnt_col_nm) + "'"
                        rs_qry_del = c.query(qry_del).result()
                        qry_insrt = "INSERT INTO " + str(self.ai.fdl_src_incrmnt_col_val_full_path) + " (src_obj_nm_1, trgt_tbl_nm, src_obj_col_nm, src_obj_col_min_val, src_obj_col_max_val, lnd_connct_key) VALUES ('" + str(self.src_tbl_full_path) + "','" + str(self.full_table) + "','" + str(self.jdbc_src_incrmnt_col_nm) + "','" + str(r.min_val) + "','" + str(r.max_val) + "','" + str(connct_key_temp) + "')"
                        rs_qry_insrt = c.query(qry_insrt).result()
                if self.tpt_param_dict['record_completed_line'] != self.tpt_param_dict['trgt_rec_cnt']:
                    print('record count',self.tpt_param_dict['record_completed_line'],self.tpt_param_dict['trgt_rec_cnt'])
                    status = 'Abend'
                    err_msg = "Record Count between Teradata and target GCP bigquery table insert count are not matching. --> check : gs://" + self.ai.tpt_bucket_name + self.ai.tpt_script_log_path + \
                              self.tpt_param_dict['tpt_job_level_log_file_name'] + " and gs://" + self.ai.tpt_bucket_name + self.ai.tpt_script_log_path + \
                              self.tpt_param_dict['tpt_job_level_log_file_name']
                    print(err_msg)
                else:
                    status = 'completed'
                    err_msg = "gs://" + self.ai.tpt_bucket_name + "/" +self.ai.tpt_script_log_path + \
                              self.tpt_param_dict['tpt_job_level_log_file_name'] + " : gs://" + self.ai.tpt_bucket_name + "/" + self.ai.tpt_script_log_path + \
                              self.tpt_param_dict['tpt_job_level_log_file_name']
                    print(err_msg)
                
                sql100 = "INSERT INTO " + str(self.ai.ingst_abc_tbl_full_path) + " VALUES ('" + str(self.ai.grp_prcs_nm) + "','" + str(self.ai.prcs_nm) + "','" + str(self.full_table) + "','" + str(self.src_tbl_full_path) + "',null," + str(self.tpt_param_dict['record_completed_line']) + "," + str(self.tpt_param_dict['trgt_rec_cnt']) + ",'" + str(self.ai.yarn_app_id) + "','" + str(connct_key_temp) + "','" + str(status) + "','" + str(err_msg) + "',cast('" + str(lnd_rec_insrt_ts_temp) + "' as datetime),current_datetime,null,null)"
                rs_sql100 = c.query(sql100).result()
                if status == 'completed':
                    sql1001 = "INSERT INTO " + str(self.ai.fdl_src_cnf_enr_lnk_tbl_full_path) + " (lnd_grp_prcs_nm, lnd_prcs_nm, lnd_col_refrn_nm, lnd_job_strt_ts, lnd_connct_key, lnd_src_obj_nm, lnd_tot_rec_cnt) VALUES ('" + str(self.ai.grp_prcs_nm) + "','" + str(self.ai.prcs_nm) + "','" + str(self.col_refrn_nm) + "', cast('" + str(lnd_rec_insrt_ts_temp) + "' as datetime),'" + str(connct_key_temp) + "','" + str(self.src_tbl_full_path) + "'," + str(self.tpt_param_dict['trgt_rec_cnt']) + ")"

                    rs_sql1001 = c.query(sql1001).result()



        except:
            print(traceback.format_exc())
            return_message = re.sub('\n', ' ', str(re.sub('\'', ' ', str(traceback.format_exc()))))


        return return_message
    
