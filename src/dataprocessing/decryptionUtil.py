# Author: Pavan
# This file is being used by decryptionHelper
# do not modify existing methods without prior approval

import sys
import datetime
import logging
from google.cloud import bigquery
import ast
import time

def job_dtl_cntrl_mtdt_dict(prcs_chld_full_path,grp_prcs_nm,prcs_nm):
    """job_dtl_cntrl_mtdt_dict retrieves active records from prcs_chld_full_path for a given grp_prcs_nm and prcs_nm and returns the information in a dict

        this function accepts three parameters:
        prcs_chld_full_path (string) - table name
        grp_prcs_nm (string) - group process name
        prcs_nm (string) - process name
        
        it returns dtl_mtdt_dict (dict) - a dictionary with entries from prcs_chld_full_path table
    """
    client=bigquery.Client() 
    return_message='success'
    i=0
    dtl_mtdt_dict = {}
    
    sql="select * from "+prcs_chld_full_path+" where actv_flg='Y' and grp_prcs_nm='"+grp_prcs_nm+"' and prcs_nm='"+prcs_nm+"'"
    sql_result=client.query(sql).result()
    if sql_result.total_rows != 0:
        for row in sql_result:
            dtl_mtdt_dict[i]=dict(row.items())
            i=i+1

    return dtl_mtdt_dict

def tbl_existence_chk(tbl_full_path):
    """tbl_existence_chk checks if the provided table exists in bq

        this function accepts one parameter:
        tbl_full_path (string) - full table name
        
        it returns return_message (string) - 'success' or 'Table not found'
    """
    client=bigquery.Client()
    if tbl_full_path==None:
        tbl_full_path=''
    return_message='success'
    prjct_dtst=tbl_full_path.split(".")[0]+"."+tbl_full_path.split(".")[1]
    tbl_nm=tbl_full_path.split(".")[2]
    
    sql="select table_name from "+prjct_dtst+".INFORMATION_SCHEMA.TABLES WHERE table_name='"+tbl_nm+"'"
    sql_result=client.query(sql).result()
    if sql_result.total_rows == 0:
        return_message="Table not found"
        
    return return_message

def col_validation_in_metadata(tbl_full_path,column_name):
    """col_validation_in_metadata checks the data type of a column name

        this function accepts two parameters:
        tbl_full_path (string) - full table name
        column_name (string) - column name
        
        it returns return_message (string) - data type of the column or 'Failed'
    """
    client=bigquery.Client()
    return_message='Failed'
    tbl_dict=ddl_extr_from_sys_tbl(tbl_full_path)
    i=1
    j=len(tbl_dict)
    select_sql=''
    while i<=j:
        if tbl_dict[i]['column_name']==column_name:
            return_message=tbl_dict[i]['data_type']
        i=i+1
    return return_message

def ddl_extr_from_sys_tbl(tbl_full_path):
    """ddl_extr_from_sys_tbl gives column name, data type and ordinal position for all columns in a given table

        this function accepts two parameters:
        tbl_full_path (string) - full table name
        
        it returns tbl_dict (dict) - dictionary with columns information
    """
    client=bigquery.Client()
    tbl_dict={}
    prj_nm=tbl_full_path.split(".")[0]
    dt_nme=tbl_full_path.split(".")[1]
    tbl_nme=tbl_full_path.split(".")[2]
    
    sql_88="select column_name,data_type,ordinal_position from "+prj_nm+"."+dt_nme+".INFORMATION_SCHEMA.COLUMNS where table_name='"+tbl_nme+"' order by ordinal_position asc"
    rs_sql_88=client.query(sql_88).result()
    for rs in rs_sql_88:
        tbl_dict[rs.ordinal_position]=dict(rs.items())
        
    return tbl_dict

def tbl_col_validation(tbl_nm):
    """tbl_col_validation gives all column names in a given table

        this function accepts two parameters:
        tbl_nm (string) - full table name
        
        it returns return_message (list) - list with all column names
    """
    client=bigquery.Client()
    project_name=tbl_nm.split('.')[0]
    dataset_name=tbl_nm.split('.')[1]
    table_name=tbl_nm.split('.')[2]
    return_message=[]
        
    sql="select column_name from "+project_name+"."+dataset_name+".INFORMATION_SCHEMA.COLUMNS WHERE table_name='"+table_name+"'"
    sql_result=client.query(sql).result()
    for row in sql_result:
        return_message.append(row.column_name)
            
    return return_message

def delete_table_function(tbl_full_path):
    """delete_table_function deletes a given table

        this function accepts two parameters:
        tbl_full_path (string) - full table name
        
        it returns nothing
    """
    client=bigquery.Client()
    sql="delete from "+tbl_full_path+" where 1=1"
    sql_result=client.query(sql).result()

def table_metadata_extract(tbl_full_path):
    """table_metadata_extract extracts metadata of a given table

        this function accepts one parameter:
        tbl_full_path (string) - full table name
        
        it returns mtdt_dict (dict) - a dictionary containing table metadata
    """
    client=bigquery.Client()
    mtdt_dict={}
    tbl_prjct_dtst=tbl_full_path.split(".")[0]+"."+tbl_full_path.split(".")[1]
    tbl_nm=tbl_full_path.split(".")[2]
    sql="select * from "+tbl_prjct_dtst+".__TABLES__ where table_id='"+tbl_nm+"'"
    sql_result=client.query(sql).result()
    for row in sql_result:
        mtdt_dict=dict(row.items())
        
    return mtdt_dict