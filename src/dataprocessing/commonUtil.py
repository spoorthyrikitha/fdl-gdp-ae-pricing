
import os
import traceback
import re
from bq_connect import bq_connect
sql_instance = bq_connect()

class commonUtil:
    """
    A utility class for handling common operations related to data ingestion processes.
    """
    def __init__(self,prcs_nm,grp_prcs_nm,prcs_chld_full_path,fdp_prcs_typ,ingstn_dict,fdp_ingstn_typ,my_dict,fdl_email_notify_temp_full_path,ingstn_file_err_dtl,fdl_src_trgt_mapping_full_path):
        """
        Initializes the commonUtil instance with necessary parameters.

        Args:
            prcs_nm (str): Process name.
            grp_prcs_nm (str): Group process name.
            prcs_chld_full_path (str): Full path to the child process.
            fdp_prcs_typ (str): Type of the process.
            ingstn_dict (dict): Dictionary for ingestion details.
            fdp_ingstn_typ (str): Ingestion type.
            my_dict (dict): Dictionary for reference mapping.
            fdl_email_notify_temp_full_path (str): Path for email notification template.
            ingstn_file_err_dtl (dict): Dictionary for error details.
            fdl_src_trgt_mapping_full_path (str): Path for source-target mapping.
        """
        self.prcs_nm = prcs_nm
        self.grp_prcs_nm = grp_prcs_nm
        self.prcs_chld_full_path = prcs_chld_full_path
        self.fdp_prcs_typ = fdp_prcs_typ
        self.ingstn_dict = ingstn_dict
        self.fdp_ingstn_typ = fdp_ingstn_typ
        self.my_dict = my_dict
        self.fdl_email_notify_temp_full_path = fdl_email_notify_temp_full_path
        self.ingstn_file_err_dtl=ingstn_file_err_dtl
        self.fdl_src_trgt_mapping_full_path=fdl_src_trgt_mapping_full_path
    def prepare_dtl_mtdt_in_dict(self):
        """
        Prepares detail metadata in a dictionary from the child process metadata table.

        Returns:
            str: A message indicating success or any errors encountered.
        """
        return_message='success'
        i=0
        query="select * from "+self.prcs_chld_full_path+" where actv_flg='Y' and grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"'"
        rs_s1=sql_instance.bq_sql(query)
        if rs_s1.total_rows == 0:
            return_message='Child Job Detail Metadata table is not have entry for the group process '+self.grp_prcs_nm+' and process name '+self.prcs_nm
        else:
            self.file_extn_err_tbl_list=''
            self.file_extn_err_msg=''
            self.file_col_valdtn_err_tbl_list=''
            self.filecol_valdtn_err_msg=''
            self.ingstn_tbl_info_schm_err_tbl_list=''
            self.ingstn_tbl_info_schm_err_msg=''
            self.ingstn_typ_err_msg=''
            for row_s1 in rs_s1:
#                 print("row_s1_items")
#                 print(dict(row_s1.items()))
                if self.fdp_prcs_typ == 'Ingestion':
                    self.ingstn_landing_mtdt_mandatory_validation(dict(row_s1.items()))
                self.ingstn_dict[i]=dict(row_s1.items())
                i=i+1
            return_message_temp=''
            if self.file_col_valdtn_err_tbl_list != '':
                return_message_temp=return_message_temp+self.file_col_valdtn_err_tbl_list[:-1]+self.file_col_valdtn_err_msg
            if self.file_extn_err_tbl_list != '':
                return_message_temp=return_message_temp+self.file_extn_err_tbl_list[:-1]+self.file_extn_err_msg
            if self.ingstn_tbl_info_schm_err_tbl_list != '':
                return_message_temp=return_message_temp+self.ingstn_tbl_info_schm_err_tbl_list[:-1]+self.ingstn_tbl_info_schm_err_msg
            if return_message_temp != '':
                return_message=return_message_temp
            if self.ingstn_typ_err_msg != '':
                return_message=self.ingstn_typ_err_msg
        print('i am inside prepare detail metadata dictionary prep')
        print(self.ingstn_dict)
        return return_message 
    def ingstn_landing_mtdt_mandatory_validation(self,dtl_mtdt_dict):
        """
        Validates mandatory fields in the landing metadata.

        Args:
            dtl_mtdt_dict (dict): Dictionary containing detail metadata.
        """
        if self.fdp_ingstn_typ in ('File','file') and self.fdp_prcs_typ=='Ingestion':
            if dtl_mtdt_dict['file_extn'] != None and dtl_mtdt_dict['file_extn'].strip() != '':
                if dtl_mtdt_dict['file_extn'] in ('xlsm','xlsx','xlsb','csv','txt'):
                    if dtl_mtdt_dict['file_pattrn'] == None or dtl_mtdt_dict['file_pattrn'].strip() == ''  or                         dtl_mtdt_dict['num_of_columns'] == 0 or dtl_mtdt_dict['num_of_columns'] == None or dtl_mtdt_dict['tbl_typ'] != 'WO':
                        self.file_col_valdtn_err_tbl_list=self.file_col_valdtn_err_tbl_list+self.my_dict[dtl_mtdt_dict['col_refrn_nm']]+","
                        self.file_col_valdtn_err_msg=' --> Correct the value in the columns : file_pattrn,num_of_columns,tbl_typ : '
                    elif (dtl_mtdt_dict['file_extn'] in ('csv','txt') and dtl_mtdt_dict['file_quote_char'] != None and dtl_mtdt_dict['file_quote_char'] != '' and len(dtl_mtdt_dict['file_quote_char']) > 1) or (dtl_mtdt_dict['file_extn'] in ('csv','txt') and dtl_mtdt_dict['file_header_flag'] not in ('N','n','Y','y')):
                        self.file_col_valdtn_err_tbl_list=self.file_col_valdtn_err_tbl_list+self.my_dict[dtl_mtdt_dict['col_refrn_nm']]+","
                        self.file_col_valdtn_err_msg=' --> Correct the value in the columns : file_pattrn,num_of_columns,tbl_typ or incorrect quote or incorrect Header flag (Y/N) : '
                    else:
                        self.lndng_tbl_validation(dtl_mtdt_dict)
            else:
                
                self.file_extn_err_tbl_list=self.file_extn_err_tbl_list+self.my_dict[dtl_mtdt_dict['col_refrn_nm']]+","
                self.file_extn_err_msg=' --> File extension cannot be null or space : '
        elif self.fdp_ingstn_typ in ('Table','table') and self.fdp_prcs_typ=='Ingestion':
            self.lndng_tbl_validation(dtl_mtdt_dict)
        elif self.fdp_ingstn_typ in ('Api','api') and self.fdp_prcs_typ=='Ingestion':
            self.lndng_tbl_validation(dtl_mtdt_dict)
        elif self.fdp_ingstn_typ in ('Delta','delta') and self.fdp_prcs_typ=='Ingestion':
            self.lndng_tbl_validation(dtl_mtdt_dict)
        elif self.fdp_ingstn_typ in ('jdbc','JDBC','Jdbc') and self.fdp_prcs_typ.lower()=='ingestion':
            self.lndng_tbl_validation(dtl_mtdt_dict)
        elif self.fdp_ingstn_typ in ('tpt','TPT','Tpt') and self.fdp_prcs_typ.lower() == 'ingestion':
            self.lndng_tbl_validation(dtl_mtdt_dict)
        else:
            self.ingstn_typ_err_msg='Ingestion Type is not currently supported by FDP ETL framework contact BackBone coding team'
        print("ingstn_landing_mtdt_mandatory_validation")
        print(dtl_mtdt_dict)
        
        
    def lndng_tbl_validation(self,dtl_mtdt_dict):
        """
        Validates the landing table structure against the expected schema.

        Args:
            dtl_mtdt_dict (dict): Dictionary containing detail metadata.
        """
        query="select column_name,ordinal_position,data_type from "+dtl_mtdt_dict['prjct_nm']+                        "."+dtl_mtdt_dict['dtst_nm']+                        ".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+dtl_mtdt_dict['tbl_nm']+                        "' order by ordinal_position asc"
        rs_sql_1_1=sql_instance.bq_sql(query)
        ingstn_tbl_info_schm_err_msg_temp_1=''
        ingstn_tbl_info_schm_err_msg_temp_2=''
        ingstn_tbl_info_schm_err_msg_temp_3=''
        non_src_enrchd_col_temp=0
        if dtl_mtdt_dict['non_src_enrchd_col'] != None and dtl_mtdt_dict['non_src_enrchd_col'].strip() != '':
            non_src_enrchd_col_temp=len(dtl_mtdt_dict['non_src_enrchd_col'].split(","))
        if rs_sql_1_1.total_rows==dtl_mtdt_dict['num_of_columns']+3+non_src_enrchd_col_temp and rs_sql_1_1.total_rows > 0:
            for rs_v1 in rs_sql_1_1:
                if rs_v1.data_type!='STRING':
                    if rs_v1.column_name.lower()!='lnd_rec_insrt_ts':
                        ingstn_tbl_info_schm_err_msg_temp_1=' (All columns in the landing table must be string data type except lnd_rec_insrt_ts can be TIMESTAMP for bigger tables) '
                if (rs_v1.ordinal_position == dtl_mtdt_dict['num_of_columns']+non_src_enrchd_col_temp+1 and rs_v1.column_name.lower()!='connct_key') or                     (rs_v1.ordinal_position == dtl_mtdt_dict['num_of_columns']+non_src_enrchd_col_temp+2 and rs_v1.column_name.lower()!='lnd_rec_insrt_ts') or                     (rs_v1.ordinal_position == dtl_mtdt_dict['num_of_columns']+non_src_enrchd_col_temp+3 and rs_v1.column_name.lower()!='md5_val'):
                    ingstn_tbl_info_schm_err_msg_temp_2=' ( audit columns connct_key,lnd_rec_insrt_ts,md5_val must be last 3 columns in the table and in the specific order) '
        else:
            ingstn_tbl_info_schm_err_msg_temp_3=' ( num_of_cols + 3 audit column must be equal to total number of columns in the landing table ) '
        if ingstn_tbl_info_schm_err_msg_temp_1 !='' or ingstn_tbl_info_schm_err_msg_temp_2 !=''             or ingstn_tbl_info_schm_err_msg_temp_3 !='':
            self.ingstn_tbl_info_schm_err_tbl_list=self.ingstn_tbl_info_schm_err_tbl_list+self.my_dict[dtl_mtdt_dict['col_refrn_nm']]+","
            self.ingstn_tbl_info_schm_err_msg= ' --> check the follow errors '+ingstn_tbl_info_schm_err_msg_temp_1+ingstn_tbl_info_schm_err_msg_temp_2+ingstn_tbl_info_schm_err_msg_temp_3
            
    def clean_up_email_temp_tbl(self):
        """
        Cleans up the temporary email notification table by deleting entries related to the current process.
        """
        
        query="delete from "+self.fdl_email_notify_temp_full_path+" where grp_prcs_nm='"+self.grp_prcs_nm+"' and prcs_nm='"+self.prcs_nm+"'"
        rs_sql_del=sql_instance.bq_sql(query)
        
    def ingestion_process_pre_err_msg(self,fdp_ingstn_jdbc_srvr_nm,fdp_ingstn_jdbc_usr_id,fdp_extrnl_srvr_typ,fdp_secret_id,fdp_secret_version,fdp_jdbc_driver):
        """
        Validates the pre-ingestion process and generates error messages if any required fields are missing.

        Args:
            fdp_ingstn_jdbc_srvr_nm (str): JDBC server name.
            fdp_ingstn_jdbc_usr_id (str): JDBC user ID.
            fdp_extrnl_srvr_typ (str): External server type.
            fdp_secret_id (str): Secret ID for connection.
            fdp_secret_version (str): Secret version for connection.
            fdp_jdbc_driver (str): JDBC driver details.

        Returns:
            str: A message indicating success or any errors encountered.
        """
        return_message=self.ingestion_process_pre_validation(fdp_ingstn_jdbc_srvr_nm,fdp_ingstn_jdbc_usr_id,fdp_extrnl_srvr_typ,fdp_secret_id,fdp_secret_version,fdp_jdbc_driver)
        print(return_message)
        if return_message=='success':
            if len(self.ingstn_file_err_dtl) != 0:
                return_message=''
                if self.ingstn_file_err_dtl.get('fdp_ingstn_jdbc_srvr_nm','') !='':
                    return_message=return_message+"(Ingestion JDBC server name column cannot be Null or Empty )"
                if self.ingstn_file_err_dtl.get('fdp_ingstn_jdbc_usr_id','')!='':
                    return_message=return_message+"(JDBC connection User ID cannot be Null or Empty )"
                if self.ingstn_file_err_dtl.get('fdp_extrnl_srvr_typ','')!='':
                    return_message=return_message+"(JDBC conenction server type cannot be Null or Empty )"
                if self.ingstn_file_err_dtl.get('fdp_extrnl_srvr_typ_val','')!='':
                    return_message=return_message+"(JDBC server type must have value within 'azure','teradata','mysql','oracle','sqlserver','postgres' )"
                if self.ingstn_file_err_dtl.get('fdp_secret_id','')!='':
                    return_message=return_message+"(Any server connect Secret ID is must )"
                if self.ingstn_file_err_dtl.get('fdp_secret_version','')!='':
                    return_message=return_message+"(Any server connect Secret Version is must )"
                if self.ingstn_file_err_dtl.get('ingstn_to_eml_id','')!='':
                    return_message=return_message+"(When Ingestion Email flag is set to Y then atleast one valid email address must present in ingstn_to_eml_id, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['ingstn_to_eml_id'][:-1]+") "
                if self.ingstn_file_err_dtl.get('fdp_jdbc_driver','')!='':
                    return_message=return_message+"(JDBC connection must have driver detail )"
                if self.ingstn_file_err_dtl.get('jdbc_fetch_size_err','')!='':
                    return_message=return_message+"(JDBC fetch batch size cannot be Null, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['jdbc_fetch_size_err'][:-1]+") "
                if self.ingstn_file_err_dtl.get('jdbc_src_parttn_col_parttn_val','')!='':
                    return_message=return_message+"(When pattern column is valid number of partition must be greater than 10, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['jdbc_src_parttn_col_parttn_val'][:-1]+") "
                if self.ingstn_file_err_dtl.get('src_trgt_mapping_eval','')!='':
                    return_message=return_message+"(Number of columns in Source to Target mapping is not equal to number of columns in Detail Metadata, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['src_trgt_mapping_eval'][:-1]+") "
                if self.ingstn_file_err_dtl.get('trgt_data_type_err','')!='':
                    return_message=return_message+"(Target GCP landing table must have all String data type, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['trgt_data_type_err'][:-1]+") "
                if self.ingstn_file_err_dtl.get('src_col_pattrn_err','')!='':
                    return_message=return_message+"(Source Partition column is not valid as of Source to Target mapping table, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['src_col_pattrn_err'][:-1]+") "
                if self.ingstn_file_err_dtl.get('jdbc_src_incrmnt_flg_empty','')!='':
                    return_message=return_message+"(JDBC source incremental flag cannot be Null (Y/N/C --> Custom), Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['jdbc_src_incrmnt_flg_empty'][:-1]+") "
                if self.ingstn_file_err_dtl.get('jdbc_src_incrmnt_flg_col_val','')!='':
                    return_message=return_message+"(JDBC Source incremental column must be in Source to Target Mapping table and must be only one column, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['jdbc_src_incrmnt_flg_col_val'][:-1]+") "
                if self.ingstn_file_err_dtl.get('jdbc_src_incrmnt_flg_data_type','')!='':
                    return_message=return_message+"(Source incremental column datatype must be Date,integer or Timestamp, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['jdbc_src_incrmnt_flg_data_type'][:-1]+") "
                if self.ingstn_file_err_dtl.get('jdbc_src_incrmnt_col_val','')!='':
                    return_message=return_message+"(When Source incremental flag is Y then Incremental column must present in STT Mapping table, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['jdbc_src_incrmnt_col_val'][:-1]+") "
                if self.ingstn_file_err_dtl.get('egress_to_eml_id','')!='':
                    return_message=return_message+"(When Egress Email flag is set to Y then atleast one valid email address must present in egress_to_eml_id, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['egress_to_eml_id'][:-1]+") "
                if self.ingstn_file_err_dtl.get('jdbc_src_incrmnt_col_custom_val','')!='':
                    return_message=return_message+"(When Incremental flsg is set to custom then incremental value must not contain double quotes, Impacted col_refrn_nm -->"+ self.ingstn_file_err_dtl['jdbc_src_incrmnt_col_custom_val'][:-1]+") "
        return return_message
    
    def ingestion_process_pre_validation(self,fdp_ingstn_jdbc_srvr_nm,fdp_ingstn_jdbc_usr_id,fdp_extrnl_srvr_typ,fdp_secret_id,fdp_secret_version,fdp_jdbc_driver):
        """
        Validates the pre-ingestion process and generates error messages if any required fields are missing.

        Args:
            fdp_ingstn_jdbc_srvr_nm (str): JDBC server name.
            fdp_ingstn_jdbc_usr_id (str): JDBC user ID.
            fdp_extrnl_srvr_typ (str): External server type.
            fdp_secret_id (str): Secret ID for connection.
            fdp_secret_version (str): Secret version for connection.
            fdp_jdbc_driver (str): JDBC driver details.

        Returns:
            str: A message indicating success or any errors encountered.
        """
        return_message='success'
        try:
            if self.fdp_prcs_typ.lower()=='ingestion' and self.fdp_ingstn_typ in ('jdbc','JDBC','Jdbc'):
                if fdp_ingstn_jdbc_srvr_nm == None or fdp_ingstn_jdbc_srvr_nm == '':
                    self.ingstn_file_err_dtl['fdp_ingstn_jdbc_srvr_nm']='Y'
                if fdp_ingstn_jdbc_usr_id == None or fdp_ingstn_jdbc_usr_id == '':
                    self.ingstn_file_err_dtl['fdp_ingstn_jdbc_usr_id']='Y'
                if fdp_extrnl_srvr_typ == None or fdp_extrnl_srvr_typ == '':
                    self.ingstn_file_err_dtl['fdp_extrnl_srvr_typ']='Y'
                elif fdp_extrnl_srvr_typ.lower() not in ('azure','teradata','mysql','oracle','sqlserver','postgres'):
                    self.ingstn_file_err_dtl['fdp_extrnl_srvr_typ_val']='Y'
                if fdp_secret_id == None or fdp_secret_id == '':
                    self.ingstn_file_err_dtl['fdp_secret_id']='Y'
                if fdp_secret_version == None or  fdp_secret_version == '':
                    self.ingstn_file_err_dtl['fdp_secret_version']='Y'
                if fdp_jdbc_driver == None or  fdp_jdbc_driver == '':
                    self.ingstn_file_err_dtl['fdp_jdbc_driver']='Y'
                        
            i=0
            j=len(self.ingstn_dict)
            while i < j:
                src_col=[]
                trgt_data_type_err='N'
                src_col_pattrn_err='N'
                if self.fdp_prcs_typ.lower()=='ingestion' and self.fdp_ingstn_typ in ('jdbc','JDBC','Jdbc'):
                    if self.ingstn_dict[i]['jdbc_fetch_size']==None:
                        self.ingstn_file_err_dtl['jdbc_fetch_size_err']=self.ingstn_file_err_dtl.get('jdbc_fetch_size_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    if self.ingstn_dict[i]['jdbc_src_parttn_col'] != None and self.ingstn_dict[i]['jdbc_src_parttn_col'] != '' and self.ingstn_dict[i]['jdbc_num_of_parttn'] <=10:
                        self.ingstn_file_err_dtl['jdbc_src_parttn_col_parttn_val']=self.ingstn_file_err_dtl.get('jdbc_src_parttn_col_parttn_val','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    query="select src_obj_col_nm,src_obj_col_datatyp,trgt_tbl_col_nm,trgt_tbl_datatyp from "+self.fdl_src_trgt_mapping_full_path+" where trgt_tbl_nm='"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"' and src_obj_nm_1='"+self.ingstn_dict[i]['src_tbl_full_path']+"' and actv_flg='Y'"
                    rs_qry=sql_instance.bq_sql(query)
                    if rs_qry.total_rows == 0 or self.ingstn_dict[i]['num_of_columns'] != rs_qry.total_rows:
                        self.ingstn_file_err_dtl['src_trgt_mapping_eval']=self.ingstn_file_err_dtl.get('src_trgt_mapping_eval','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    else:
                        for r in rs_qry:
                            if r.trgt_tbl_datatyp.lower() != 'string':
                                trgt_data_type_err='Y'
                            src_col.append(r.src_obj_col_nm)
                        if self.ingstn_dict[i]['jdbc_src_parttn_col'] != None and self.ingstn_dict[i]['jdbc_src_parttn_col'] != '':
                            for src_col_temp in self.ingstn_dict[i]['jdbc_src_parttn_col'].split(','):
                                if src_col_temp not in src_col:
                                    src_col_pattrn_err='Y'
                        if trgt_data_type_err=='Y':
                            self.ingstn_file_err_dtl['trgt_data_type_err']=self.ingstn_file_err_dtl.get('trgt_data_type_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                        if src_col_pattrn_err=='Y':
                            self.ingstn_file_err_dtl['src_col_pattrn_err']=self.ingstn_file_err_dtl.get('src_col_pattrn_err','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    if self.ingstn_dict[i]['jdbc_src_incrmnt_flg'] == None or self.ingstn_dict[i]['jdbc_src_incrmnt_flg'] == '' or self.ingstn_dict[i]['jdbc_src_incrmnt_flg'] not in ('C','c','Y','y','N','n'):
                        self.ingstn_file_err_dtl['jdbc_src_incrmnt_flg_empty']=self.ingstn_file_err_dtl.get('jdbc_src_incrmnt_flg_empty','')+self.ingstn_dict[i]['col_refrn_nm']+","
                    elif self.ingstn_dict[i]['jdbc_src_incrmnt_flg'] not in ('N','n'):
                        query="select src_obj_col_nm,src_obj_col_datatyp from "+self.fdl_src_trgt_mapping_full_path+" where trgt_tbl_nm='"+self.my_dict[self.ingstn_dict[i]['col_refrn_nm']]+"' and src_obj_nm_1='"+self.ingstn_dict[i]['src_tbl_full_path']+"' and actv_flg='Y' and src_col_key_ind in ('i','I')"
                        rs_qry=sql_instance.bq_sql(query)
                        #print('vinoth test')
                        print(rs_qry.total_rows)
                        if rs_qry.total_rows == 0 or rs_qry.total_rows > 1:
                            self.ingstn_file_err_dtl['jdbc_src_incrmnt_flg_col_val']=self.ingstn_file_err_dtl.get('jdbc_src_incrmnt_flg_col_val','')+self.ingstn_dict[i]['col_refrn_nm']+","
                            for r in rs_qry:
                                if r.src_obj_col_datatyp == None or r.src_obj_col_datatyp=='' or r.src_obj_col_datatyp not in ('Integer','integer','int64','INT64','Int64','date','Date','DATE','Timestamp','timestamp'):
                                    self.ingstn_file_err_dtl['jdbc_src_incrmnt_flg_data_type']=self.ingstn_file_err_dtl.get('jdbc_src_incrmnt_flg_data_type','')++self.ingstn_dict[i]['col_refrn_nm']+","
                                if trim(self.ingstn_dict[i]['jdbc_src_incrmnt_col']) != trim(r.src_obj_col_nm) and self.ingstn_dict[i]['jdbc_src_incrmnt_flg'] in ('Y','y'):
                                    self.ingstn_file_err_dtl['jdbc_src_incrmnt_col_val']=self.ingstn_file_err_dtl.get('jdbc_src_incrmnt_col_val','')+self.ingstn_dict[i]['col_refrn_nm']+","
                                if '"' in trim(self.ingstn_dict[i]['jdbc_src_incrmnt_col']) and self.ingstn_dict[i]['jdbc_src_incrmnt_flg'] in ('C','c'):
                                    self.ingstn_file_err_dtl['jdbc_src_incrmnt_col_custom_val']=self.ingstn_file_err_dtl.get('jdbc_src_incrmnt_col_custom_val','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.fdp_prcs_typ.lower()=='ingestion':
                    if self.ingstn_dict[i]['ingstn_eml_notifctn_flg'] in ('Y','y') and (self.ingstn_dict[i]['ingstn_to_eml_id'] == None or  self.ingstn_dict[i]['ingstn_to_eml_id'] == ''):
                        self.ingstn_file_err_dtl['ingstn_to_eml_id']=self.ingstn_file_err_dtl.get('ingstn_to_eml_id','')+self.ingstn_dict[i]['col_refrn_nm']+","
                if self.fdp_prcs_typ.lower()=='egress':
                    if self.ingstn_dict[i]['egress_eml_notifctn_flg'] in ('Y','y') and (self.ingstn_dict[i]['egress_to_eml_id'] == None or  self.ingstn_dict[i]['egress_to_eml_id'] == ''):
                        self.ingstn_file_err_dtl['egress_to_eml_id']=self.ingstn_file_err_dtl.get('egress_to_eml_id','')+self.ingstn_dict[i]['col_refrn_nm']+","
                i=i+1
        except:
            print(traceback.format_exc())
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message 
    
    
    def Md5_string_formation(self,prjct_nm,dtst_nme,tbl_name,num_of_cols,md5_col_exclusion,md5_col_inclusive):
        """
    Constructs an MD5 string formation query based on the table schema.

    Args:
        prjct_nm (str): Project name.
        dtst_nme (str): Dataset name.
        tbl_name (str): Table name.
        num_of_cols (int): Number of columns to include in the MD5 calculation.
        md5_col_exclusion (str): Comma-separated string of columns to exclude from MD5.
        md5_col_inclusive (str): Comma-separated string of columns to include in MD5.

    Returns:
        str: The MD5 string formation query.
        """
        self.md5_string=''
        sql_md5="select column_name,ordinal_position,data_type from "+prjct_nm+"."+dtst_nme+".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+tbl_name+"' order by ordinal_position asc"
        sql_result_md5=sql_instance.bq_sql(sql_md5)
        for rs_md5 in sql_result_md5:
            md5_excl_flg='N'
            md5_incl_flg='N'
            if md5_col_exclusion != None:
                for md5_exlc in md5_col_exclusion.split(','):
                    if md5_excl.lower() == rs_md5.column_name.lower():
                        md5_excl_flg='Y'
            #print(md5_col_inclusive)
            if md5_col_inclusive != None:
                for md5_incl in md5_col_inclusive.split(','):
                    #print(md5_incl)
                    if md5_incl.lower() == rs_md5.column_name.lower():
                        print('true')
                        md5_incl_flg='Y'
            if rs_md5.ordinal_position <= num_of_cols and md5_excl_flg == 'N':
                if rs_md5.data_type == 'STRING':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",''),"
                if rs_md5.data_type == 'DATE':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",cast('9999-12-31' as date)),"
                if rs_md5.data_type == 'INT64':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",0),"
                if rs_md5.data_type == 'DATETIME':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",cast('9999-12-31 01:01:01' as datetime)),"
                if rs_md5.data_type == 'TIMESTAMP':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",cast('9999-12-31 01:01:01.111111' as TIMESTAMP)),"
                if rs_md5.data_type == 'NUMERIC':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",0),"
            if rs_md5.ordinal_position > num_of_cols and md5_incl_flg == 'Y':
                if rs_md5.data_type == 'STRING':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",''),"
                if rs_md5.data_type == 'DATE':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",cast('9999-12-31' as date)),"
                if rs_md5.data_type == 'INT64':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",0),"
                if rs_md5.data_type == 'DATETIME':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",cast('9999-12-31 01:01:01' as datetime)),"
                if rs_md5.data_type == 'TIMESTAMP':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",cast('9999-12-31 01:01:01.111111' as TIMESTAMP)),"
                if rs_md5.data_type == 'NUMERIC':
                    self.md5_string=self.md5_string+"coalesce("+rs_md5.column_name+",0),"        
        self.md5_string="md5(concat("+self.md5_string[:-1]+")) md5_val "
        print("self.md5_string")
        print(self.md5_string)
        return self.md5_string
    
    def tbl_col_validation(self,tbl_nm):
        """
    Validates the columns of a specified table.

    This method retrieves the column names from the specified table's INFORMATION_SCHEMA.COLUMNS.

    Args:
        tbl_nm (str): The full name of the table in the format 'project.dataset.table'.

    Returns:
        list: A list of column names in the specified table.
        """
        from google.cloud import bigquery
        client100=bigquery.Client()
        project_name=tbl_nm.split('.')[0]
        dataset_name=tbl_nm.split('.')[1]
        table_name=tbl_nm.split('.')[2]
        return_message=[]
        sql_100="select column_name from "+tbl_nm.split(".")[0]+"."+tbl_nm.split(".")[1]+".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+table_name+"'"
        print(sql_100,"sql+100")
        sql_100_rs=client100.query(sql_100).result()
        for rs in sql_100_rs:
            return_message.append(rs.column_name)
        return return_message
    
    def tbl_vldatn_in_sys_tbl(self,src_file):
        """
    Validates the existence of a table in the system table.

    Args:
        src_file (str): The source file in the format 'project.dataset.table'.

    Returns:
        int: The total number of columns in the specified table.
        """
        from google.cloud import bigquery
        client=bigquery.Client()
        total_col=0
        if len(src_file.split(".")) == 3:
            sql_999="select count(*) cnt from "+src_file.split(".")[0]+"."+src_file.split(".")[1]+".INFORMATION_SCHEMA.COLUMNS             WHERE table_name='"+src_file.split(".")[2]+"'"
            rs_999=client.query(sql_999).result()
            if rs_999.total_rows > 0:
                for rs_9 in rs_999:
                    total_col=rs_9.cnt
        return total_col
    
    def dgb_mtdt_validation(self,tbl_nm,src_obj_nm_1,src_obj_nm_2,dgb_mstr_tbl_full_path,dgb_chld_tbl_lst,dgb_mstr_tbl_lst,dgb_chld_tbl_full_path,encrypt_col_dict,encrypt_func_dict,dgb_col_lvl_lst,src_obj_nm_3=None):
        """
    Validates the DGB metadata against the master table.

    Args:
        tbl_nm (str): The name of the table to validate.
        src_obj_nm_1 (str): Source object name 1.
        src_obj_nm_2 (str): Source object name 2.
        dgb_mstr_tbl_full_path (str): Full path to the DGB master table.
        dgb_chld_tbl_lst (list): List to store child tables.
        dgb_mstr_tbl_lst (list): List to store master tables.
        src_obj_nm_3 (str, optional): Source object name 3.

    Returns:
        tuple: Updated lists of child and master tables.
        """
        from google.cloud import bigquery
        client3=bigquery.Client()
        self.dgb_dict={}
        if src_obj_nm_1 == None:
            src_obj_nm_1=''
        if src_obj_nm_2 == None:
            src_obj_nm_2=''
        local_dgb_col_lst=[]
        sql_s2="select distinct fdp_lnd_full_path,src_obj_nm_1,src_obj_nm_2,src_obj_nm_3,coalesce(num_of_col_encrypt,0) num_of_col_encrypt from "+dgb_mstr_tbl_full_path+" where expr_dt>=current_date and actv_flg='Y' and coalesce(src_obj_nm_1,'')='"+src_obj_nm_1+"' and coalesce(src_obj_nm_2,'')='"+src_obj_nm_2+"' and fdp_lnd_full_path='"+tbl_nm+"'"
        print("dgb_mtdt_validation", sql_s2)
        sql_r2=client3.query(sql_s2).result()
        print('total record in dgb {}'.format(sql_r2.total_rows))
        if sql_r2.total_rows == 1:
            for r2 in sql_r2:
                self.dgb_dict['fdp_lnd_full_path']=r2.fdp_lnd_full_path
                self.dgb_dict['file_pattrn']=r2.src_obj_nm_1
                self.dgb_dict['sheet_name']=r2.src_obj_nm_2
                self.dgb_dict['num_of_col_encrypt']=r2.num_of_col_encrypt
            if self.dgb_dict['num_of_col_encrypt'] > 0 and self.dgb_dict['fdp_lnd_full_path']==tbl_nm:
                sql_s3="select distinct col_nm,func_ref_key from "+dgb_chld_tbl_full_path+" where expr_dt>=current_date and actv_flg='Y' and fdp_lnd_full_path='"+tbl_nm+"'"
                sql_r3=client3.query(sql_s3).result()
                if sql_r3.total_rows == self.dgb_dict['num_of_col_encrypt']:
                    print(tbl_nm,"table_name")
                    local_dgb_col_lst=self.tbl_col_validation(tbl_nm)
                    encrypt_col_dict[tbl_nm]={}
                    dgb_col_lst=[]
                    for r3 in sql_r3:
                        if r3.col_nm in local_dgb_col_lst and r3.func_ref_key in encrypt_func_dict:
                            encrypt_col_dict[tbl_nm][r3.col_nm]=encrypt_func_dict[r3.func_ref_key].replace("encrypt_col_name",r3.col_nm)
                        else:
                            dgb_col_lvl_lst.append(tbl_nm+"."+r3.col_nm+",")
                        dgb_col_lst.append(r3)

                    self.dgb_dict['dgb_col_nm']=dgb_col_lst
                else:
                    dgb_chld_tbl_lst.append(tbl_nm)
        else:
            dgb_mstr_tbl_lst.append(tbl_nm)
        return dgb_chld_tbl_lst,dgb_mstr_tbl_lst,encrypt_col_dict,dgb_col_lvl_lst
