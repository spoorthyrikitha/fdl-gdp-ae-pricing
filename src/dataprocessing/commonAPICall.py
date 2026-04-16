#!/usr/bin/env python
# coding: utf-8

# In[ ]:


import pandas as pd
from google.cloud import bigquery
import json
import subprocess
import traceback
import re
import xml.dom.minidom
from defusedxml.minidom import parseString

class APICall:
    """
    A class to handle API calls and data retrieval from external servers.
    """
    azure_token=None
    def __init__(self, analytics_instance,**kwargs):
        """
        Initializes the APICall instance with necessary parameters.

        Args:
            analytics_instance: An instance of the analytics class.
            **kwargs: Additional parameters for external server configuration.
        """
        self.ai = analytics_instance
        self.extrnl_srvr_file_path = kwargs.get('extrnl_srvr_file_path')
        self.extrnl_jdbc_srvr_nm=kwargs.get('extrnl_jdbc_srvr_nm')
        self.extrnl_jdbc_srvr_port=kwargs.get('extrnl_jdbc_srvr_port')
        self.extrnl_srvr_usr_id=kwargs.get('extrnl_srvr_usr_id')
        self.api_hdr=kwargs.get('api_hdr')
        self.api_body=kwargs.get('api_body')
        self.extrnl_srvr_typ=kwargs.get('extrnl_srvr_typ')
        self.azure_token=None
        
    def curl_executor(self,cmd):
        """
        Executes a shell command using curl and returns the output.

        Args:
            cmd (str): The command to be executed.

        Returns:
            str: The output of the command.
        """
        output=''
        try:
            shell_output = subprocess.check_output(cmd, shell=True)
            output = shell_output.decode('utf-8')
        except:
                return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return output
    
    def api_auth(self,tenant_id,client_id,scope):  
        """
        Authenticates with Azure to obtain an access token.

        Args:
            tenant_id (str): The Azure tenant ID.
            client_id (str): The Azure client ID.
            scope (str): The scope for the token.

        Returns:
            str: A message indicating success or failure.
        """
        
        return_message='success'
        try:
            cmd="""curl -H "Metadata-Flavor: Google"   'http://metadata/computeMetadata/v1/instance/service-accounts/default/identity?audience=api://AzureADTokenExchange'"""

            gcp_token=self.curl_executor(cmd)

            cmd=f"""curl GET 'https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token'                 --header 'Content-Type: application/x-www-form-urlencoded'                 --data-urlencode 'client_id={client_id}'                 --data-urlencode 'scope={scope}'                 --data-urlencode 'client_assertion_type=urn:ietf:params:oauth:client-assertion-type:jwt-bearer'                 --data-urlencode 'client_assertion={gcp_token}'                 --data-urlencode 'grant_type=client_credentials'"""   
            output=self.curl_executor(cmd)
            if len(output)==0:
                return_message="Token exchange failed for GCP to Azure !!"
            token_data = json.loads(output)
            self.azure_token=token_data.get('access_token', 'Key not found')
        except:
                return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return   self.azure_token   
    
           
   
    def get_dataframe_json(self):        
        """
        Retrieves data from an external server and converts it to a DataFrame.

        Returns:
            DataFrame: A pandas DataFrame containing the retrieved data.
        """
        output_json=''
        return_message='success'
        self.azure_token=self.api_auth(self.ai.fdp_tenant_id,self.ai.fdp_ingstn_jdbc_usr_id ,self.ai.fdp_ingstn_jdbc_srvr_nm)
        if return_message=='success':
            try:
                cmd=f"""curl {self.extrnl_srvr_file_path} -H "Authorization: Bearer {self.azure_token}" """
                output_json=self.curl_executor(cmd)
                gcs_data = json.loads(output_json)
                data = [gcs_data] if isinstance(gcs_data, dict) else gcs_data
                this_df = pd.DataFrame(data)
                df=this_df.astype(str)
                df=self.hiveContext.createDataFrame(df)
            except:
                return_message=re.sub('\n',' ',str(re.sub('\'', ' ', str(traceback.format_exc()))))
        return df
    
    def get_datarow_xml(self,df_cols):
        """
        Retrieves data rows from an external server in XML format.

        Args:
            df_cols (list): The list of column names to extract from the XML.

        Returns:
            list: A list of rows extracted from the XML data.
        """
        rows=[]
        output=''
#        df_cols = self.ai.projConf.df_cols["cols"]
        non_private_key=self.ai.non_private_entry_key.strip()
        cmd=f"""curl -x {self.extrnl_jdbc_srvr_nm}:{self.extrnl_jdbc_srvr_port} -U {self.extrnl_srvr_usr_id}:{non_private_key} -X POST -H {self.api_hdr} -d {self.api_body} --{self.extrnl_srvr_typ} {self.extrnl_srvr_file_path}"""
        output = self.curl_executor(cmd)
        if len(output)==0:
            return_message="Its return nothing!! Check with Pega team!!"
        else:
            #xmlparse = xml.dom.minidom.parseString(output)
            # xmlparse = defusedxml.dom.minidom.parseString(output)
            xmlparse = parseString(output)
            rules = xmlparse.getElementsByTagName("Rules")

            
            def get_data(e):
                    return e.firstChild and e.firstChild.data or ''
            for rule in rules:
                list = []
                for x in df_cols:
                    Rule_V = get_data(rule.getElementsByTagName(x)[0])
                    list.append(Rule_V)
                rows.append(list)                        
            if len(rows)==0:
                return_message="Its return nothing!! Check with Pega team!!"
        return rows


# In[ ]:




