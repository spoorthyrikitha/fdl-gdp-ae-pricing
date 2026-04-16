import sys
import datetime
import logging
from google.cloud import bigquery
import ast
import time
import google_crc32c
import traceback
import re
import os

from bq_connect import bq_connect
sql_instance = bq_connect()

class securityUtil:
    
    def encrypt_func_prep(dgb_func_ref_tbl_full_path):
        encrypt_func_dict={}
        #client=bigquery.Client()
        sql="select distinct func_ref_key,func_nm,catg_cd,func_domain from "+dgb_func_ref_tbl_full_path+" where actv_flg='Y' and func_type='encrypt'"
        #sql_rs=client.query(sql).result()
        sql_rs=sql_instance.bq_sql(sql)
        for rs in sql_rs:
            encrypt_func_dict[rs.func_ref_key]=rs.func_nm+"(encrypt_col_name,'"+rs.catg_cd+"_"+rs.func_domain+"') as encrypt_col_name"
        return encrypt_func_dict
    
    
    def private_key_identification_process(self,entry_key):
        pattern='PRIVATE KEY' 
        if pattern in entry_key:
            return True
        else:
            return False

    def secret_key_fetch_process(self,prjct_nm,secret_id,secret_version):
        from google.cloud import secretmanager
        return_message='success'
        non_private_entry_key=''
        private_entry_key=''
        try:
            if secret_id==None or secret_id == '':
                return_message="Invalid Secret ID passed"
            if secret_version==None or secret_version == '' or secret_version <= 0:
                return_message="Invalid Secret ID Version Passed"
            if return_message=='success':
                sec_client = secretmanager.SecretManagerServiceClient()
                secret_name = f"projects/{prjct_nm}/secrets/{secret_id}/versions/latest"
                response = sec_client.access_secret_version(request={"name": secret_name})
                # Verify payload checksum.
                crc32c = google_crc32c.Checksum()
                crc32c.update(response.payload.data)
                if response.payload.data_crc32c != int(crc32c.hexdigest(), 16):
                    return_message="Secret Key Data corruption detected"
                else:
                    # Print the secret payload.
                    payload = response.payload.data.decode("UTF-8")
                    if 'PRIVATE KEY' in payload:
                        private_entry_key=payload
                    else:
                        non_private_entry_key=payload
        except:
            return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
            print(return_message)
        return return_message,private_entry_key,non_private_entry_key
        