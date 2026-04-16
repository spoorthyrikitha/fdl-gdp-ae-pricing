#!/usr/bin/env python
# coding: utf-8

# In[ ]:


def dedup_tbl_comparison_chk(self,src_tbl_full_path,trgt_tbl_full_path,num_of_cols):
    """
    Compares the columns of a source table and a target table to check for duplicates.

    Args:
        src_tbl_full_path (str): Full path of the source table in the format 'project.dataset.table'.
        trgt_tbl_full_path (str): Full path of the target table in the format 'project.dataset.table'.
        num_of_cols (int): Expected number of columns in the source table.

    Returns:
        str: 'success' if the number of matching columns is equal to num_of_cols, otherwise 'Fail'.
    """
    from google.cloud import bigquery
    client=bigquery.Client()
    return_message='success'
    src_prjct_dtst=src_tbl_full_path.split(".")[0]+"."+src_tbl_full_path.split(".")[1]
    src_tbl_nm=src_tbl_full_path.split(".")[2]
    trgt_prjct_dtst=trgt_tbl_full_path.split(".")[0]+"."+trgt_tbl_full_path.split(".")[1]
    trgt_tbl_nm=trgt_tbl_full_path.split(".")[2]
    sql_2="select a.column_name col1,b.column_name col2 from "+src_prjct_dtst+".INFORMATION_SCHEMA.COLUMNS a inner join "        +trgt_prjct_dtst+".INFORMATION_SCHEMA.COLUMNS b on lower(a.column_name)=lower(b.column_name) and a.table_name=b.table_name         where a.table_name='"+src_tbl_nm+"'        and b.table_name='"+trgt_tbl_nm+"'"
    rs_sql_2=client.query(sql_2).result()
    if rs_sql_2.total_rows!=num_of_cols:
        return_message="Fail"
    return return_message
    


# In[ ]:




