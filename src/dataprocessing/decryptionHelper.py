# Author : Pavan
# This file contains all the decryption specific methods
# "self" will not be used here unlike other files
# instead, fdp_analyzer_object gives access to FDPAnalyzer class' variables and methods

import sys
import datetime
import logging
from google.cloud import bigquery
import ast
import time    
import decryptionUtil as commonUtil

def decrypt_func_prep(dgb_func_ref_tbl_full_path):
    """decrypt_func_prep returns a dictionary with `decryption function reference key` as key and `decryption column name passed as a parameter to voltage jar function` as value

        this function accepts one parameter:
        dgb_func_ref_tbl_full_path (string) - table name

        it returns decrypt_func_dict (dict) - dictionary with function reference keys and formatted column values to be selected from a df
    """
    decrypt_func_dict = {}
    client=bigquery.Client()
    sql="select distinct func_ref_key,func_nm,catg_cd,func_domain from "+dgb_func_ref_tbl_full_path+" where actv_flg='Y' and func_type='decrypt'"
    sql_result=client.query(sql).result()
    for row in sql_result:
        decrypt_func_dict[row.func_ref_key]=row.func_nm+"(decrypt_col_name,'"+row.catg_cd+"_"+row.func_domain+"') as decrypt_col_name"
    return decrypt_func_dict

def decryption_pre_validation(de_src_tbl_nm, de_trgt_tbl_nm, de_egress_incrmnt_col, de_egress_load_typ, de_dataset_nm,sys_conf_dataset_list):
    """decryption_pre_validation makes sure the source and target tables exist, target table is in a decryption dataset and 
    the starting point of decrytion is either cnfv or enrv layer.

    It also checks the metadata entries provided by user including 
    egress increment column, egress load type, dataset name
        
    this function accepts six parameters:
    de_src_tbl_nm (string) - source table
    de_trgt_tbl_nm (string) - target table
    de_egress_incrmnt_col (string) - a column from source table
    de_egress_load_typ (string) - specifies the type of load (t/it/ia)
    de_dataset_nm (string) - target dataset name
    sys_conf_dataset_list - datasets listed in sysconf

    it returns decryption_pre_validation (string) - the validation result
               de_incrmnt_col_chk_result (string) - `datatype` for t/ia/it
    """
    # tbl_existence_chk will return success if table exists
    de_src_tbl_exists_chk = commonUtil.tbl_existence_chk(de_src_tbl_nm)
    de_trgt_tbl_exists_chk = commonUtil.tbl_existence_chk(de_trgt_tbl_nm)

    decryption_pre_validation = 'success'
    de_incrmnt_col_chk_result = ''

    # source table must exist
    if de_src_tbl_exists_chk != 'success':
        decryption_pre_validation = decryption_pre_validation + \
            "; " + de_src_tbl_nm + ' does not exist !'
    # target table must exist
    if de_trgt_tbl_exists_chk != 'success':
        decryption_pre_validation = decryption_pre_validation + \
            "; " + de_trgt_tbl_nm + ' does not exist !'
    # target table must reside in a decryption dataset
    if "dec_pss" not in de_trgt_tbl_nm.split(".")[1].lower():
        decryption_pre_validation = decryption_pre_validation + \
            "; " + de_trgt_tbl_nm + ' - is not in a decryption dataset !'
    # decryption must happen from cnfv/enrv
    if "cnfv" not in de_src_tbl_nm.split(".")[1].lower() and "enrv" not in de_src_tbl_nm.split(".")[1].lower():
        decryption_pre_validation = decryption_pre_validation + \
            "; either cnfv or enrv must be the starting point for decryption !"
    # load type must be one of t/it/ia
    if de_egress_load_typ.lower() not in ('t', 'ia', 'it'):
        decryption_pre_validation = decryption_pre_validation + \
            "; " + 'egress load type must be either t/it/ia'
    # target dataset must be in sysconf
    if de_dataset_nm not in (sys_conf_dataset_list):
        decryption_pre_validation = decryption_pre_validation + \
            "; " + 'dataset name not listed in sys conf'
    # for load type ia and it - de_egress_incrmnt_col must not be empty
    if de_egress_load_typ.lower() in ('t', 'ia', 'it') and (de_egress_incrmnt_col == None or de_egress_incrmnt_col.strip() == ''):
        decryption_pre_validation = decryption_pre_validation + \
            "; " + 'egress load type t/it/ia must not have de_egress_incrmnt_col as empty'
    # for load type ia and it - de_egress_incrmnt_col must contain single column only and must be of 'DATE', 'TIMESTAMP', 'DATETIME'
    if de_egress_load_typ.lower() in ('t','ia', 'it') and (de_egress_incrmnt_col != None and de_egress_incrmnt_col.strip() != ''):
        incrmnt_len = len(de_egress_incrmnt_col.strip().split(","))
        if incrmnt_len != 1:
            decryption_pre_validation = decryption_pre_validation + \
                "; " + 'de_egress_incrmnt_col must not contain more than one column separated by comma'
            
        # obtain the data type of egress increment column
        de_incrmnt_col_chk_result = commonUtil.col_validation_in_metadata(de_src_tbl_nm, de_egress_incrmnt_col.strip())

        if (de_incrmnt_col_chk_result == 'Failed' or de_incrmnt_col_chk_result.upper() not in ('DATE', 'TIMESTAMP', 'DATETIME')):
            decryption_pre_validation = decryption_pre_validation + \
                "; " + 'for egress type t/ia/it, de_egress_incrmnt_col must be of type date or timestamp or datetime'
            
    return decryption_pre_validation,de_incrmnt_col_chk_result

def decryption_lndng_tbl_validation(fdp_dgb_reference, de_trgt_tbl_nm, de_src_tbl_nm, dgb_mstr_tbl_full_path, dgb_chld_tbl_full_path, dgb_func_ref_key_mapping_tbl_full_path):
    """decryption_lndng_tbl_validation checks the primary key columns specified by user, columns that need decryption,
    and makes sure they are present in source and target tables

    this function accepts six parameters:
    fdp_dgb_reference (string) - de_src_tbl_nm string with 'cnfv' replaced with with 'src' if dgb mstr has a record with src else same as de_src_tbl_nm string
    de_trgt_tbl_nm (string) - target table
    de_src_tbl_nm (string) - source table
    dgb_mstr_tbl_full_path (string) - dgb master table
    dgb_chld_tbl_full_path (string) - dgb child table
    dgb_func_ref_key_mapping_tbl_full_path (string) - decryption function ref key mapping table

    it returns return_message (string) - the validation result
            & primary_key_cols (list) - list of primary key columns obtained from a comma separated string
            & target_columns (list) - list or target columns in sequence
    """
    client4 = bigquery.Client()

    return_message = 'success'
    validation_error = ''

    # obtain the primary key column or combination of columns separated by comma
    # that uniquely identify a row
    sql_primary_key_cols = "select distinct cols_carried_to_dec_dataset from "+dgb_mstr_tbl_full_path + \
        " where expr_dt>=current_date and actv_flg='Y' and fdp_lnd_full_path='" + \
        fdp_dgb_reference+"'"
    rs_sql_primary_key_cols = client4.query(sql_primary_key_cols).result()

    # these will be carried to target table in decryption dataset as-is from source
    primary_key_cols = []
    if rs_sql_primary_key_cols.total_rows == 0:
        validation_error = validation_error + "; " + \
            "fdp_dgb_mstr must have an entry for fdp_lnd_full_path=`"+fdp_dgb_reference+"`"
    elif rs_sql_primary_key_cols.total_rows == 1:
        for row in rs_sql_primary_key_cols:
            primary_key_cols = row.cols_carried_to_dec_dataset.split(",")

    print(primary_key_cols)

    # validation - 1
    # primary_key_cols must not be empty
    if len(primary_key_cols) == 0:
        validation_error = validation_error + "; " + \
            "`cols_carried_to_dec_dataset` from fdp_dgb_mstr must contain one or more columns separated by comma"

    # obtain the columns that need decryption
    sql_decryption_cols = "select distinct col_nm, a.func_ref_key, b.func_ref_key_decryption from "+dgb_chld_tbl_full_path+" a inner join " + dgb_func_ref_key_mapping_tbl_full_path + \
        " b on a.func_ref_key = b.func_ref_key_encryption where a.expr_dt>=current_date and a.actv_flg='Y' and a.decryption_needed='Y' and fdp_lnd_full_path='"+fdp_dgb_reference+"'"
    rs_sql_decryption_cols = client4.query(sql_decryption_cols).result()
    
    # these will be decrypted and carried to target table in decryption dataset
    decryption_cols = []

    if rs_sql_decryption_cols.total_rows == 0:
        validation_error = validation_error + "; " + \
            "fdp_dgb_col_dtl must have an entry for fdp_lnd_full_path=`"+fdp_dgb_reference+"`"
    else:
        decryption_cols = [record.col_nm for record in rs_sql_decryption_cols]

    # validation - 2
    # decryption_cols must not be empty
    if len(decryption_cols) == 0:
        validation_error = validation_error + "; " + \
            "fdp_dgb_col_dtl does not have a valid entry with actv_flg=Y and decryption_needed=Y for fdp_lnd_full_path=`"+fdp_dgb_reference+"`"

    # validation - 3
    # a primary key column must not be in decryption_cols
    for column in decryption_cols:
        if column in primary_key_cols:
            validation_error = validation_error + "; " + column + \
                " requires decryption and must not be part of `cols_carried_to_dec_dataset` from fdp_dgb_mstr"

    audit_cols = ['CONNCT_KEY', 'dec_rec_insrt_ts', 'record_start', 'record_end']

    # make sure source and target contains the required columns
    source_columns = []
    target_columns = []

    sql_source_columns = "select column_name,ordinal_position,data_type from "+de_src_tbl_nm.split(".")[0]+"."+de_src_tbl_nm.split(
         ".")[1] + ".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+de_src_tbl_nm.split(".")[2] + "' order by ordinal_position asc"
    rs_sql_source_columns = client4.query(sql_source_columns).result()

    source_columns = [row.column_name for row in rs_sql_source_columns]

    sql_target_columns = "select column_name,ordinal_position,data_type from "+de_trgt_tbl_nm.split(".")[0]+"."+de_trgt_tbl_nm.split(
        ".")[1] + ".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+de_trgt_tbl_nm.split(".")[2] + "' order by ordinal_position asc"
    rs_sql_target_columns = client4.query(sql_target_columns).result()

    target_columns = [row.column_name for row in rs_sql_target_columns]

    # validation - 4
    # no of columns in target must be equal to primary key cols + decryption cols + audit cols
    if len(primary_key_cols)+len(decryption_cols)+len(audit_cols) != len(target_columns):
        expected_cols_count = len(
            primary_key_cols)+len(decryption_cols)+len(audit_cols)
        actual_cols_count = len(target_columns)
        validation_error = validation_error + '; ' + de_trgt_tbl_nm + ' requires ' + \
            ",".join(audit_cols) + ' audit columns, atleast 1 primary key column and atleast 1 decrypted column. Insufficient columns provided'

    # validation - 5
    # all of primary key cols + decryption cols must be present in both source and target tables
    for column in primary_key_cols + decryption_cols:
        if column not in source_columns or column not in target_columns:
            validation_error = validation_error + '; ' + column + \
                ' missing from either ' + de_src_tbl_nm + ' or ' + de_trgt_tbl_nm

    if validation_error != '':
        return_message = validation_error

    return return_message, primary_key_cols, target_columns
    
def decryption_main(fdp_analyzer_object):
    """decryption_main does the metadata validation, reads data from source table, decrypts the data using voltage jar and writes the data to a table in decryption dataset

        this function accepts one parameter:
        fdp_analyzer_object (class) - instance of a class through which main class' variables and methods are accessed

        it returns return_message (string) - final status of decryption process
    """
    from datetime import datetime,timedelta
    from pyspark.sql.functions import col, lit
    from google.cloud import bigquery
    client=bigquery.Client()
    
    # fdp_analyzer_object is same as "self" from analyticProcUtil.py
    fdp_prcs_typ = fdp_analyzer_object.fdp_prcs_typ
    dgb_func_ref_tbl_full_path = fdp_analyzer_object.dgb_func_ref_tbl_full_path
    grp_prcs_nm = fdp_analyzer_object.grp_prcs_nm
    prcs_nm = fdp_analyzer_object.prcs_nm
    prcs_chld_full_path = fdp_analyzer_object.prcs_chld_full_path
    sys_conf_dataset_list = fdp_analyzer_object.sys_conf_dataset_list
    dgb_mstr_tbl_full_path = fdp_analyzer_object.dgb_mstr_tbl_full_path
    dgb_chld_tbl_full_path = fdp_analyzer_object.dgb_chld_tbl_full_path
    dgb_func_ref_key_mapping_tbl_full_path = fdp_analyzer_object.dgb_func_ref_key_mapping_tbl_full_path
    hiveContext = fdp_analyzer_object.hiveContext
    sysConf = fdp_analyzer_object.sysConf
    yarn_app_id = fdp_analyzer_object.yarn_app_id
    ingst_abc_tbl_full_path = fdp_analyzer_object.ingst_abc_tbl_full_path
    
    return_message = 'success'
    return_message_temp = ''
    decrypt_func_dict = {}
    decrypt_col_dict = {}
    dtl_mtdt_dict = {}
    
    if fdp_prcs_typ.lower() == 'decryption':
        decrypt_func_dict = decrypt_func_prep(dgb_func_ref_tbl_full_path)
        
        dtl_mtdt_dict = commonUtil.job_dtl_cntrl_mtdt_dict(prcs_chld_full_path,grp_prcs_nm, prcs_nm)
        
        if len(dtl_mtdt_dict) == 0:
            return_message = prcs_chld_full_path + ' does not have entry for the group process name - '+grp_prcs_nm+' and process name - '+prcs_nm
        else:
            current_row = 0
            total_rows = len(dtl_mtdt_dict)
            
            # for each record in dtl mtdt
            while current_row < total_rows:
                # source and target tables
                de_src_tbl_nm = dtl_mtdt_dict[current_row]['src_tbl_full_path']
                de_trgt_tbl_nm = dtl_mtdt_dict[current_row]['prjct_nm']+'.' + \
                        dtl_mtdt_dict[current_row]['dtst_nm'] + \
                        '.'+dtl_mtdt_dict[current_row]['tbl_nm']

                # applicable for t/ia/it load types
                de_egress_incrmnt_col = dtl_mtdt_dict[current_row]['egress_incrmnt_col']

                # t,it,ia are supported
                de_egress_load_typ = dtl_mtdt_dict[current_row]['egress_load_typ']

                # target dataset must be in sysconf
                de_dataset_nm = dtl_mtdt_dict[current_row]['dtst_nm']
                    
                # de_incrmnt_col_chk checks the data type of egress increment column
                de_incrmnt_col_chk = ''

                print("execution " + str(current_row) + ": -  src : " + de_src_tbl_nm + " and tgt: " + de_trgt_tbl_nm)
                
                # pre validation below must be success for decryption
                de_pre_validation,de_incrmnt_col_chk = decryption_pre_validation(de_src_tbl_nm, de_trgt_tbl_nm, de_egress_incrmnt_col, de_egress_load_typ, de_dataset_nm,sys_conf_dataset_list)
                
                print(de_egress_incrmnt_col + " type is " + de_incrmnt_col_chk )
                
                if de_pre_validation == 'success':
                        print("decryption pre-validation done...")
                        # if the source is cnfv, first replace it with src and get more details from dgb child table
                        #     if found, query dgb child table using src reference, (typical ingestion via framework case)
                        #     else, query dgb child table using cnfv reference (typical EDP case)
                        
                        # if the source is enrv, query dgb child table using enrv reference
                        fdp_dgb_reference = de_src_tbl_nm

                        if "cnfv" in de_src_tbl_nm.split(".")[1].lower():
                            src_tbl_name_for_cnfv_tbl = de_src_tbl_nm.split(".")[0] + "." + de_src_tbl_nm.split(".")[1].lower().replace(
                                "cnfv", "src") + "." + de_src_tbl_nm.split(".")[2]
                            
                            sql_src_tbl_info = "select distinct fdp_lnd_full_path from "+ dgb_mstr_tbl_full_path + \
                                " where expr_dt>=current_date and actv_flg='Y' and fdp_lnd_full_path='" + \
                                src_tbl_name_for_cnfv_tbl+"'"
                            print("checking for src reference")
                            print(sql_src_tbl_info)
                            rs_sql_src_tbl_info = client.query(sql_src_tbl_info).result()
                            
                            # src reference found
                            if rs_sql_src_tbl_info.total_rows != 0:
                                fdp_dgb_reference = src_tbl_name_for_cnfv_tbl
                        
                        print("dgb will be queried using : " + fdp_dgb_reference)
                        
                        return_message, primary_key_cols, target_columns = decryption_lndng_tbl_validation(fdp_dgb_reference, de_trgt_tbl_nm, de_src_tbl_nm,dgb_mstr_tbl_full_path, dgb_chld_tbl_full_path, dgb_func_ref_key_mapping_tbl_full_path)
                        print("decryption landing table validation done...")
                        print("return message")
                        print(return_message)
                        print("primary key columns")
                        print(primary_key_cols)
                        print("all target columns")
                        print(target_columns)
                            
                        if return_message == 'success':
                            decrypt_col_dict[de_trgt_tbl_nm] = {}

                            decryption_cols_sql = "select distinct col_nm, a.func_ref_key, b.func_ref_key_decryption from "+dgb_chld_tbl_full_path+" a inner join " + dgb_func_ref_key_mapping_tbl_full_path + \
                                    " b on a.func_ref_key = b.func_ref_key_encryption where a.expr_dt>=current_date and a.actv_flg='Y' and a.decryption_needed='Y' and fdp_lnd_full_path='"+fdp_dgb_reference+"'"

                            decryption_cols_sql_res = client.query(decryption_cols_sql).result()
                                
                            # entries found for decryption - decryption_cols_sql_res
                            de_trgt_tbl_all_cols = commonUtil.tbl_col_validation(de_trgt_tbl_nm)
                                    
                            for row in decryption_cols_sql_res:
                                if row.col_nm in de_trgt_tbl_all_cols and row.func_ref_key_decryption in decrypt_func_dict:
                                    decrypt_col_dict[de_trgt_tbl_nm][row.col_nm] = decrypt_func_dict[row.func_ref_key_decryption].replace(
                                        "decrypt_col_name", row.col_nm)

                            if len(decrypt_col_dict[de_trgt_tbl_nm]) == 0:
                                return_message = "Either column name or function reference key decryption is incorrect. Nothing to decrypt."
                            else:
                                # get all columns from target table
                                de_tgt_tbl_dict = commonUtil.ddl_extr_from_sys_tbl(de_trgt_tbl_nm)
                                        
                                primary_key_cols_sql_string = ''
                                de_sel_sql_string = ''
                                counter = 1
                                total_columns = len(de_tgt_tbl_dict)
                                while counter <= total_columns:
                                    if de_tgt_tbl_dict[counter]['column_name'] in primary_key_cols:
                                        primary_key_cols_sql_string = primary_key_cols_sql_string + \
                                            de_tgt_tbl_dict[counter]['column_name'].strip() + ","
                                    elif de_tgt_tbl_dict[counter]['column_name'] in decrypt_col_dict[de_trgt_tbl_nm]:
                                        de_sel_sql_string = de_sel_sql_string + \
                                            decrypt_col_dict[de_trgt_tbl_nm][de_tgt_tbl_dict[counter]['column_name']] + ","
                                    counter = counter+1
                                    
                                # primary_key_cols_sql_string contains all the primary key columns, obtained from user input,
                                # to be selected from the source table
                                       
                                # de_sel_sql_string contains all the decrypted columns, formatted appropriately
                                # to be selected from the source table
                                        
                                print("this will be selected from source")
                                print(primary_key_cols_sql_string+de_sel_sql_string)
                                            
                                # the last four columns of the target table will be 'CONNCT_KEY','dec_rec_insrt_ts','record_start','record_end'
                                connct_key = yarn_app_id+'_' + str(datetime.now()).split('.')[1]
                                job_strt_tm = datetime.now()
                                job_strt_tm_minus_onesec = job_strt_tm - timedelta(seconds = 1)
                                future_dt = datetime.strptime("01/01/9999 23:59:59", "%d/%m/%Y %H:%M:%S")

                                # read the source table
                                # this df reads INTEGER type as decimal ?
                                df = hiveContext.read.format('bigquery').option('table', de_src_tbl_nm).option("viewsEnabled", "true").option(
                                            'materializationDataset', sysConf.sourceDB["sourceBigQueryStageSchema"]).option('materializationProject', f"anbc-pss-{sysConf.env['env']}").load()
                                #df.show(2)
                                        
                                print("full source schema")
                                df.printSchema()
                                df2 = df.registerTempTable("src_tbl")

                                # before and after load counts check
                                de_total_src_rec_read = 0
                                de_before_load_trgt_cnt = 0  # applicable for ia type only
                                de_after_load_trgt_cnt = 0

                                # for abc ingest table update
                                dec_status = ''
                                dec_err_msg = ''
                                
                                min_range = ''
                                max_range = ''
                                
                                # under this grp prcs_nm and prcs_nm
                                # look for the source table and target table's max(src_tbl_max_rec_ts)
                                sql_max = "select coalesce(cast(max(src_tbl_max_rec_ts) as "+de_incrmnt_col_chk+"),'1900-01-01') as max_val from " + ingst_abc_tbl_full_path+" where grp_prcs_nm='" + \
                                    grp_prcs_nm+"' and prcs_nm='"+prcs_nm+"' and trgt_lnd_tbl='"+de_trgt_tbl_nm + \
                                    "' and fle_full_path='"+de_src_tbl_nm+"' and src_tbl_max_rec_ts is not null"
                                print("Max query from ingst_abc")
                                print(sql_max)
                                rs_sql_max = client.query(sql_max).result()
                                for rs in rs_sql_max:
                                    max_val = rs.max_val
                                
                                total_src_rec_read_sql = "select min_value,max_value,total_record from (select min("+de_egress_incrmnt_col+") as               min_value, max("+de_egress_incrmnt_col+") as max_value,count(*) total_record from " + \
                                    de_src_tbl_nm+") a where min_value is not null and max_value is not null"
                                    
                                # look for records in source with de_egress_incrmnt_col > max_val (from ingest abc) obtained above
                                if de_egress_load_typ in ('it','ia'):
                                    total_src_rec_read_sql = "select min_value,max_value,total_record from (select min("+de_egress_incrmnt_col+") as               min_value, max("+de_egress_incrmnt_col+") as max_value,count(*) total_record from " + \
                                        de_src_tbl_nm+" where "+de_egress_incrmnt_col + \
                                        " > cast('"+str(max_val)+"' as "+de_incrmnt_col_chk + \
                                        ")) a where min_value is not null and max_value is not null"
                                    
                                    print("Look for records in source greater than max value")
                                    
                                print(total_src_rec_read_sql)

                                rs_total_src_rec_read_sql = client.query(total_src_rec_read_sql).result()
                                if rs_total_src_rec_read_sql.total_rows == 1:
                                    for rs in rs_total_src_rec_read_sql:
                                        # new records found in source after applying filter
                                        de_total_src_rec_read = rs.total_record
                                        min_range = str(rs.min_value)
                                        max_range = str(rs.max_value)
                                        # handling a scenario that does not work for ingest abc
                                        # cast('2020-07-09 05:57:11+00:00' as DATETIME) does not work but
                                        # cast('2020-07-09 05:57:11' as DATETIME) works
                                        # select CAST(cast('2020-07-09 05:57:11+00:00' as TIMESTAMP) AS DATETIME) # 2020-07-09T05:57:11
                                        # select cast('2020-07-09 05:57:11' as DATETIME) # 2020-07-09T05:57:11
                                            
                                        if min_range.endswith('+00:00'):
                                            min_range = min_range[:-6]
                                            
                                        if max_range.endswith('+00:00'):
                                            max_range = max_range[:-6]
                                            
                                print("From ingest abc - Max: " + str(max_val))
                                print("From source -  Min: " + str(min_range) + "Max: " + str(max_range))
                                
                                # for 't', select everything from source
                                df2_sql = "select "+primary_key_cols_sql_string + "" + \
                                    de_sel_sql_string+"'"+connct_key+"' CONNCT_KEY from src_tbl"
                                
                                if de_egress_load_typ in ('it','ia'):
                                    # from src_tbl filter records with de_egress_incrmnt_col > max_val
                                    df2_sql = "select "+primary_key_cols_sql_string + "" + de_sel_sql_string+"'"+connct_key + \
                                        "' CONNCT_KEY from src_tbl where "+de_egress_incrmnt_col + \
                                        " > cast('"+str(max_val) + \
                                        "' as "+de_incrmnt_col_chk+")"
                                
                                print(df2_sql)
                                
                                df_pre_final = hiveContext.sql(df2_sql)
                                df_final = df_pre_final.withColumn("dec_rec_insrt_ts", lit(job_strt_tm)).withColumn(
                                    "record_start", lit(job_strt_tm)).withColumn("record_end", lit(future_dt))
                                df_final_in_order = df_final.select(target_columns)
                                df_final_in_order.printSchema()
                                total_src_rec_cnt = int(df_final_in_order.count())
                                
                                print(total_src_rec_cnt)
                                print("df count of source above")
                                
                                # ******** load type t ********* 
                                if de_egress_load_typ == 't':
                                    print("de_egress_load_typ is t")
                                    
                                    # delete the target table and append decrypted data
                                    commonUtil.delete_table_function(de_trgt_tbl_nm)
                                    df_final_in_order.write.mode('append').format('bigquery').save(de_trgt_tbl_nm)
                                    
                                    # source count check
                                    de_sql_src_rec_cnt = "select count(*) cnt from " + de_src_tbl_nm
                                    rs_de_sql_src_rec_cnt = client.query(de_sql_src_rec_cnt).result()
                                    
                                    for r in rs_de_sql_src_rec_cnt:
                                        if rs_de_sql_src_rec_cnt.total_rows == 1:
                                            de_total_src_rec_read = r.cnt
                                        else:
                                            de_total_src_rec_read = 0
                                            
                                    # target count check
                                    mtdt_dict = commonUtil.table_metadata_extract(de_trgt_tbl_nm)
                                    de_after_load_trgt_cnt = mtdt_dict['row_count']
                                    
                                    if de_total_src_rec_read != de_after_load_trgt_cnt:
                                        dec_status = "Abend"
                                        dec_err_msg = "Source and Target counts are not matching"
                                        return_message = dec_err_msg  # added this for abend
                                    elif de_total_src_rec_read == de_after_load_trgt_cnt and de_total_src_rec_read == 0:
                                        dec_status = "Completed"
                                        dec_err_msg = "Zero records in source"
                                    elif de_total_src_rec_read == de_after_load_trgt_cnt and de_total_src_rec_read > 0:
                                        dec_status = 'Completed'
                                        dec_err_msg = 'NA'

                                    if de_total_src_rec_read == 0 or (min_range == '' and max_range == ''):
                                        # since no records found in source
                                        # min_range and max_range will be null
                                        # so are the last two columns are null below
                                        dec_sql_insert = "insert into "+ingst_abc_tbl_full_path + " values ('"+grp_prcs_nm+"','"+prcs_nm+"','"+de_trgt_tbl_nm+"','"+de_src_tbl_nm+"',null,"+str(de_total_src_rec_read)+","+str(
                                            de_after_load_trgt_cnt)+",'"+yarn_app_id+"','"+connct_key+"','"+dec_status+"','"+dec_err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                                        print(dec_sql_insert)
                                    else:
                                        dec_sql_insert = "insert into "+ingst_abc_tbl_full_path + " values ('"+grp_prcs_nm+"','"+prcs_nm+"','"+de_trgt_tbl_nm+"','"+de_src_tbl_nm+"',null,"+str(de_total_src_rec_read)+","+str(
                                            de_after_load_trgt_cnt)+",'"+yarn_app_id+"','"+connct_key+"','"+dec_status+"','"+dec_err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,cast('"+min_range[0:26]+"' as datetime),cast('"+max_range[0:26]+"' as datetime))"
                                        print(dec_sql_insert)
                                        
                                    
                                    rs_dec_sql_insert = client.query(dec_sql_insert).result()
                                    
                                # ******** load type it ********* 
                                elif de_egress_load_typ == 'it':
                                    print("de_egress_load_typ is it")
                                    
                                    if de_total_src_rec_read > 0:
                                        # delete the target table and append decrypted data
                                        commonUtil.delete_table_function(de_trgt_tbl_nm)
                                        df_final_in_order.write.mode('append').format('bigquery').save(de_trgt_tbl_nm)

                                        # target count check
                                        mtdt_dict = commonUtil.table_metadata_extract(de_trgt_tbl_nm)
                                        de_after_load_trgt_cnt = mtdt_dict['row_count']
                                    else:
                                        de_total_src_rec_read = 0
                                        de_after_load_trgt_cnt = 0
                                        
                                    if de_total_src_rec_read != de_after_load_trgt_cnt:
                                        dec_status = "Abend"
                                        dec_err_msg = "Source and Target counts are not matching"
                                        return_message = dec_err_msg  # added this for abend
                                    elif de_total_src_rec_read == de_after_load_trgt_cnt and de_total_src_rec_read == 0:
                                        dec_status = "Completed"
                                        dec_err_msg = "Zero records in source"
                                    elif de_total_src_rec_read == de_after_load_trgt_cnt and de_total_src_rec_read > 0:
                                        dec_status = 'Completed'
                                        dec_err_msg = 'NA'
                                        
                                    if de_total_src_rec_read == 0 or (min_range == '' and max_range == ''):
                                        # since no new records found in source
                                        # min_range and max_range will be null
                                        # so are the last two columns are null below
                                        dec_sql_insert = "insert into "+ingst_abc_tbl_full_path + " values ('"+grp_prcs_nm+"','"+prcs_nm+"','"+de_trgt_tbl_nm+"','"+de_src_tbl_nm+"',null,"+str(de_total_src_rec_read)+","+str(
                                            de_after_load_trgt_cnt)+",'"+yarn_app_id+"','"+connct_key+"','"+dec_status+"','"+dec_err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                                        print(dec_sql_insert)
                                    else:
                                        dec_sql_insert = "insert into "+ingst_abc_tbl_full_path + " values ('"+grp_prcs_nm+"','"+prcs_nm+"','"+de_trgt_tbl_nm+"','"+de_src_tbl_nm+"',null,"+str(de_total_src_rec_read)+","+str(
                                            de_after_load_trgt_cnt)+",'"+yarn_app_id+"','"+connct_key+"','"+dec_status+"','"+dec_err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,cast('"+min_range[0:26]+"' as datetime),cast('"+max_range[0:26]+"' as datetime))"
                                        print(dec_sql_insert)
                                        
                                    
                                    rs_dec_sql_insert = client.query(dec_sql_insert).result()
                                
                                # ******** load type ia ********* 
                                elif de_egress_load_typ == 'ia':
                                    print("de_egress_load_typ is ia")
                                    de_total_trgt_rec_cnt = 0
                                    
                                    # step 1: set record end date for a record with primary key cols repeated
                                    
                                    # this contains src.col1=tgt.col1 and src.col2=tgt.col2...
                                    src_target_join_condition = ''
                                    for col in primary_key_cols:
                                        src_target_join_condition = src_target_join_condition + \
                                            "src."+col+" = tgt."+col+" and "
                                    src_target_join_condition = src_target_join_condition[:-4]
                                    
                                    # this contains tgt.col1,tgt.col2...
                                    selection_from_tgt = ''
                                    for col in primary_key_cols:
                                        selection_from_tgt = selection_from_tgt + "tgt." + col + ","
                                    selection_from_tgt = selection_from_tgt[:-1]
                                    
                                    # are there any rows in the target with same values in primary key cols ?
                                    primary_cols_repeated = "select " + selection_from_tgt + " from (select "+primary_key_cols_sql_string[:-1] + " from " + de_src_tbl_nm + " where "+de_egress_incrmnt_col + " > cast('"+str(max_val)+"' as "+de_incrmnt_col_chk+")) src inner join " + de_trgt_tbl_nm + " tgt on " + src_target_join_condition + " where CAST(tgt.record_end AS DATETIME) = CAST('9999-01-01 23:59:59' AS DATETIME)"
                                    
                                    print("are there any rows in the target with same values in primary key cols ?")
                                    print(primary_cols_repeated)
                                    
                                    primary_cols_repeated_result = client.query(primary_cols_repeated).result()
                                    if primary_cols_repeated_result.total_rows == 0:
                                        print(str(primary_cols_repeated_result.total_rows) + " updates needed on target...")
                                    else:
                                        print(str(primary_cols_repeated_result.total_rows) + "updates needed on target...")
                                        # set record end to matched rows
                                        for row in primary_cols_repeated_result:
                                            
                                            update_tgt_primary_cols = "UPDATE " + de_trgt_tbl_nm + \
                                                " SET record_end = '" + \
                                                str(job_strt_tm_minus_onesec) + \
                                                "' WHERE CAST(record_end AS DATETIME) = CAST('9999-01-01 23:59:59' AS DATETIME) and "
                                            
                                            update_tgt_condition = ''
                                            for col in primary_key_cols:
                                                column_value = row[col]
                                                current_col_type_chk = commonUtil.col_validation_in_metadata(de_trgt_tbl_nm, col)
                                                # handling the type
                                                if current_col_type_chk in ('INTEGER', 'INT64', 'NUMERIC', 'BIGNUMERIC', 'FLOAT64', 'BOOLEAN'):
                                                    update_tgt_condition = update_tgt_condition + col + "=" + str(column_value) + " and "
                                                else:
                                                    update_tgt_condition = update_tgt_condition + col + "='" + column_value + "' and "
                                                    
                                            if update_tgt_condition != '':
                                                # update each row
                                                update_a_row = client.query(update_tgt_primary_cols + update_tgt_condition[:-4]).result()
                                                
                                            print("updating on target completed ...")
                                            
                                    # step 2: append records with record end date as infinite (9999-12-31)
                                    
                                    if de_total_src_rec_read > 0:
                                        
                                        # before load count from target table
                                        mtdt_dict = commonUtil.table_metadata_extract(de_trgt_tbl_nm)
                                        de_before_load_trgt_cnt = mtdt_dict['row_count']

                                        df_final_in_order.write.mode('append').format('bigquery').save(de_trgt_tbl_nm)

                                        # after load count from target table
                                        mtdt_dict = commonUtil.table_metadata_extract(de_trgt_tbl_nm)
                                        de_after_load_trgt_cnt = mtdt_dict['row_count']

                                        de_total_trgt_rec_cnt = de_after_load_trgt_cnt-de_before_load_trgt_cnt
                                    else:
                                        de_total_src_rec_read = 0
                                        de_after_load_trgt_cnt = 0
                                        
                                    if de_total_src_rec_read != de_total_trgt_rec_cnt:
                                        dec_status = "Abend"
                                        dec_err_msg = "Source and Target counts are not matching"
                                        return_message = dec_err_msg  # added this for abend
                                    elif de_total_src_rec_read == de_total_trgt_rec_cnt and de_total_src_rec_read == 0:
                                        dec_status = "Completed"
                                        dec_err_msg = "Zero records in source"
                                    elif de_total_src_rec_read == de_total_trgt_rec_cnt and de_total_src_rec_read > 0:
                                        dec_status = 'Completed'
                                        dec_err_msg = 'NA'
                                    
                                    if de_total_src_rec_read == 0 or (min_range == '' and max_range == ''):
                                        # since no new records found in source
                                        # min_range and max_range will be null
                                        # so are the last two columns are null below
                                        dec_sql_insert = "insert into "+ingst_abc_tbl_full_path + " values ('"+grp_prcs_nm+"','"+prcs_nm+"','"+de_trgt_tbl_nm+"','"+de_src_tbl_nm+"',null,"+str(de_total_src_rec_read)+","+str(
                                            de_total_trgt_rec_cnt)+",'"+yarn_app_id+"','"+connct_key+"','"+dec_status+"','"+dec_err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,null,null)"
                                        print(dec_sql_insert)
                                    else:
                                        dec_sql_insert = "insert into "+ingst_abc_tbl_full_path + " values ('"+grp_prcs_nm+"','"+prcs_nm+"','"+de_trgt_tbl_nm+"','"+de_src_tbl_nm+"',null,"+str(de_total_src_rec_read)+","+str(
                                            de_total_trgt_rec_cnt)+",'"+yarn_app_id+"','"+connct_key+"','"+dec_status+"','"+dec_err_msg+"',cast('"+str(job_strt_tm)+"' as datetime),current_datetime,cast('"+min_range[0:26]+"' as datetime),cast('"+max_range[0:26]+"' as datetime))"
                                        print(dec_sql_insert)
                                    rs_sql_insert = client.query(dec_sql_insert).result()
                else:  # decryption pre-validation not success
                    return_message = "decryption pre-validation: " + de_pre_validation
                    
                # before moving on to next item in loop, store the return_message_temp
                if return_message != 'success':
                    return_message_temp = return_message_temp + " execution " + str(current_row+1) + " out of " + str(total_rows) + " : with  src : " + de_src_tbl_nm + " and tgt: " + de_trgt_tbl_nm + " has failed " + return_message
                        
                # run for all the records
                current_row = current_row + 1
    else:  # fdp_prcs_typ=='decryption' is not met
        return_message = 'process type must be decryption'
    
    # all entries in loop ran successfully, check final status
    if return_message_temp != '':
        return_message = return_message_temp
    
    print("return message from decryption_main")
    print(return_message)
    return return_message