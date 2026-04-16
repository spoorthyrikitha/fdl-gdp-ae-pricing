#!/usr/bin/env python
# coding: utf-8

# In[ ]:


#!/usr/bin/env python
# coding: utf-8

# In[ ]:


class fdpMaskingHelper:
    import os
    import sys
    import datetime
    import logging
    from google.cloud import bigquery
    import ast
    import time    
    
    
    def masking_validation(self,record_ind,ingstn_dict,env,fdp_mask_col_dtl_full_path,fdp_mask_col_func_ref_full_path):
        from google.cloud import bigquery
        import traceback
        import re
        return_message='success'
        self.ingstn_dict=ingstn_dict
        self.env=env
        self.fdp_mask_col_dtl_full_path  =fdp_mask_col_dtl_full_path  
        self.fdp_mask_col_func_ref_full_path=fdp_mask_col_func_ref_full_path      
        try:
            client=bigquery.Client()
            env_flag='N'
            env_list=[]
#             print("num of cols mask",self.ingstn_dict[record_ind]['num_of_cols_mask'])
            #capturing empty sting
            if self.ingstn_dict[record_ind]['envs_needed_mask'] is not None:
                if self.ingstn_dict[record_ind]['envs_needed_mask'].strip()=='':
                    self.ingstn_dict[record_ind]['envs_needed_mask']=None
                else:
                    env_list=self.ingstn_dict[record_ind]['envs_needed_mask'].lower().split(",")
#                     print(env_list)
                    if self.env in env_list:
                        env_flag='Y'
            if self.ingstn_dict[record_ind]['num_of_cols_mask'] ==0:
                self.ingstn_dict[record_ind]['num_of_cols_mask']=None

            if self.ingstn_dict[record_ind]['num_of_cols_mask'] is not None :
                if self.ingstn_dict[record_ind]['num_of_cols_mask'] <0:
                    return_message="""Value num_of_cols_mask {} is negetive but it expecting greater than > 0  for masking, impacted col_refrn_nm --> {}""".format(self.ingstn_dict[record_ind]['num_of_cols_mask'],self.ingstn_dict[record_ind]['col_refrn_nm'])
            if self.ingstn_dict[record_ind]['num_of_cols_mask'] is not None :            
                if self.ingstn_dict[record_ind]['envs_needed_mask'] is not None or self.ingstn_dict[record_ind]['envs_needed_mask']!='':
                    if self.ingstn_dict[record_ind]['envs_needed_mask'] is not None and env_flag!='Y':
                        return_message="""envs_needed_mask - {} but envs_needed_mask should be mentioned like dev,test,prod for masking, impacted col_refrn_nm --> {}""".format(self.ingstn_dict[record_ind]['envs_needed_mask'].lower(),self.ingstn_dict[record_ind]['col_refrn_nm'])
                if self.ingstn_dict[record_ind]['envs_needed_mask'] is None or self.ingstn_dict[record_ind]['envs_needed_mask'] =='':
                    return_message="""Environment needed masking should not be EMPTY/NULL.Values should be ( dev,test,prod ) for masking, impacted col_refrn_nm --> {}""".format(self.ingstn_dict[record_ind]['col_refrn_nm'])
                tbl_nm=self.ingstn_dict[record_ind]['prjct_nm']+'.'+self.ingstn_dict[record_ind]['dtst_nm']+'.'+self.ingstn_dict[record_ind]['tbl_nm']
                sql_c2="""SELECT count(1) as cnt
                      FROM {}.{}.INFORMATION_SCHEMA.COLUMNS a 
                       JOIN {} b ON a.table_name=SPLIT(b.src_vw_tbl_full_path,'.')[OFFSET(2)] 
                        AND lower(a.column_name)=lower(b.col_nm) AND current_date BETWEEN apprvd_dt AND expr_dt and b.prcs_nm= '{}'
                        AND upper(b.actv_flg)='Y' WHERE a.table_name='{}' """.format(self.ingstn_dict[record_ind]['prjct_nm'],self.ingstn_dict[record_ind]['dtst_nm'],self.fdp_mask_col_dtl_full_path,self.ingstn_dict[record_ind]['prcs_nm'],self.ingstn_dict[record_ind]['tbl_nm'])
#                 print(sql_c2)
                rs=client.query(sql_c2).result()
                if rs.total_rows == 0:
                    print('rs_total',rs.total_rows)
                    return_message="""Columns details unmatched/expired/inactive between num_of_cols_mask-{} and fdp_mask_col_dtl table has {} matching  entry for masking, impacted col_refrn_nm --> {}""".format(self.ingstn_dict[record_ind]['num_of_cols_mask'],rs.total_rows,self.ingstn_dict[record_ind]['col_refrn_nm'])

                else:
                    for r in rs:
#                         print('rcount',r.cnt)
#                         print('num_of_cols_mask',self.ingstn_dict[record_ind]['num_of_cols_mask'])
                        if self.ingstn_dict[record_ind]['num_of_cols_mask'] is not None and self.ingstn_dict[record_ind]['num_of_cols_mask']!=r.cnt:
                            return_message="""Columns details unmatched/expired/inactive between num_of_cols_mask -{} and fdp_mask_col_dtl table has {} matching entry for masking, impacted col_refrn_nm --> {}""".format(self.ingstn_dict[record_ind]['num_of_cols_mask'],r.cnt,self.ingstn_dict[record_ind]['col_refrn_nm'])

            if self.ingstn_dict[record_ind]['envs_needed_mask'] is not None:
                if self.ingstn_dict[record_ind]['num_of_cols_mask'] is None:
#                     print("envs_needed_mask-",self.ingstn_dict[record_ind]['envs_needed_mask'])
#                     print("num_of_cols_mask-",self.ingstn_dict[record_ind]['num_of_cols_mask'])
                    return_message="""In metadata details cntrl table num_of_cols_mask should not be null/0 when envs_needed_mask is {} for masking, impacted col_refrn_nm --> {}""".format(self.ingstn_dict[record_ind]['envs_needed_mask'],self.ingstn_dict[record_ind]['col_refrn_nm'])
            if self.ingstn_dict[record_ind]['egress_load_typ'] is not None and self.ingstn_dict[record_ind]['egress_load_typ'].lower() in ('t','ia','it') and self.ingstn_dict[record_ind]['envs_needed_mask'] is not None and self.ingstn_dict[record_ind]['num_of_cols_mask'] is not None:
                prj_nm=self.ingstn_dict[record_ind]['src_tbl_full_path'].split(".")[0]
                dtst_nm=self.ingstn_dict[record_ind]['src_tbl_full_path'].split(".")[1]
                tbl_nm=self.ingstn_dict[record_ind]['src_tbl_full_path'].split(".")[2]
                sql_c3="""SELECT  DISTINCT prcs_nm,  a.column_name,UPPER(c.data_type) as c_data_type,  CASE    WHEN UPPER(c.data_type) LIKE ('%'||a.data_type||'%') THEN 'Y'  ELSE  'N'END  AS data_type_match
                            FROM  {}.{}.INFORMATION_SCHEMA.COLUMNS a JOIN  {} b
                            ON  a.column_name=b.col_nm  AND a.table_name='{}' and b.actv_flg='Y' and b.expr_dt>current_date 
                            JOIN  {} c ON  b.func_ref_key=c.func_ref_key
                        WHERE  prcs_nm='{}' """.format(prj_nm,dtst_nm,self.fdp_mask_col_dtl_full_path,tbl_nm,self.fdp_mask_col_func_ref_full_path,self.ingstn_dict[record_ind]['prcs_nm'])

    #             print(sql_c3)
                rs=client.query(sql_c3).result()
                if rs.total_rows == 0:
#                     print('rs_total',rs.total_rows)
                    return_message="""Columns details unmatched/expired/inactive between num_of_cols_mask -{} and fdp_mask_col_dtl table has {} matching entry for masking, impacted col_refrn_nm --> {}""".format(self.ingstn_dict[record_ind]['num_of_cols_mask'],rs.total_rows,self.ingstn_dict[record_ind]['col_refrn_nm'])

                else:
                    for r in rs:
                        if r.data_type_match=='N':
                            return_message="""The masking column in {} for column {} datatype should be like {} , impacted col_refrn_nm --> {}""".format(self.ingstn_dict[record_ind]['src_tbl_full_path'],r.column_name,r.c_data_type,self.ingstn_dict[record_ind]['col_refrn_nm'])
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return return_message
        
    def masking_str_sha2(self,colm):        
        return "to_hex(sha256(cast("+colm+" as string))) as "+colm+","
    
    def masking_base_sha2(self,colm):        
        return "to_base64(sha256(cast("+colm+" as string))) as "+colm+","
    
    def masking_num_aes(self,colm):
        return "to_base64(AEAD.ENCRYPT(KEYS.NEW_KEYSET('AEAD_AES_GCM_256'),cast("+colm+" as string),'2')) as "+colm+","
    
    def masking_helper(self,record_ind,ingstn_dict,src_tab,fdp_mask_col_dtl_full_path,fdp_mask_col_func_ref_full_path):
        
        self.ingstn_dict=ingstn_dict
        self.src_tab=src_tab
        self.fdp_mask_col_dtl_full_path=fdp_mask_col_dtl_full_path
        self.fdp_mask_col_func_ref_full_path=fdp_mask_col_func_ref_full_path
        sel_qry=''
        from google.cloud import bigquery
        client=bigquery.Client()
        return_message='success'
        
        query = """SELECT func_ref_key, func_nm  FROM {} where actv_flg='Y' """.format(self.fdp_mask_col_func_ref_full_path)
        query_job_1 = client.query(query).result()
        funcs={}
        for rs in query_job_1:
            funcs[rs.func_ref_key]=eval("self."+rs.func_nm)
#         funcs: dict = {
#             1: masking_str_sha2 ,
#             2: masking_num_aes ,
#             3: masking_num_pyffx,
#             4: masking_num_complex_trans,
#             5: masking_datetime_oneway,
#             6: masking_datetime_random,
#             7: masking_str_oneway,
#             8: masking_num_oneway,
#             9: masking_num_random 
#         }
        
        sel_sql_string='select '
        sql_m="""SELECT DISTINCT a.column_name, a.data_type, a.ordinal_position,coalesce(b.func_ref_key,0) func_ref_key 
                  FROM {}.{}.INFORMATION_SCHEMA.COLUMNS a 
                  LEFT JOIN {} b ON a.table_name=SPLIT(b.src_vw_tbl_full_path,'.')[OFFSET(2)] 
                    AND a.column_name=b.col_nm AND current_date BETWEEN apprvd_dt AND expr_dt and b.prcs_nm= '{}'
                    AND upper(b.actv_flg)='Y' WHERE a.table_name='{}'  
                    ORDER BY  ordinal_position ASC""".format(self.ingstn_dict[record_ind]['prjct_nm'],self.ingstn_dict[record_ind]['dtst_nm'],self.fdp_mask_col_dtl_full_path,self.ingstn_dict[record_ind]['prcs_nm'],self.ingstn_dict[record_ind]['tbl_nm'])
                        
#         print(sql_m)
        rs_m = client.query(sql_m).result()
        sel_sql_string='select '
        for rs in rs_m:
            if rs.func_ref_key ==0:
                sel_sql_string=sel_sql_string+rs.column_name+", "
               
            else:
                sel_sql_string=sel_sql_string+funcs.get(rs.func_ref_key)(rs.column_name)
        sel_qry=sel_sql_string+" from "+self.src_tab
        print(sel_qry)


        return sel_qry
    

