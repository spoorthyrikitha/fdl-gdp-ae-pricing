#!/usr/bin/env python
# coding: utf-8

# In[ ]:



# coding: utf-8

# In[ ]:


################################################

#Name  :gms_common_utility.py
#Purpose: This script will contain static helper methods
#Version: v1.0
#Author:Sudipta Sengupta
#Date :09/30/2021
#Details: Initial Development

##############################################

################################################

#Name  :gms_common_utility.py
#Purpose: This script will contain static helper methods
#Version: v1.0
#Author:Sudipta Sengupta
#Date :09/30/2021
#Details: Initial Development

##############################################
#Version: v1.1
#Author:Hari Nagisetty
#Date :07/25/2022
#Details: 1) Modified email block to handle multiple email recipients
#         2) Added method to send plain email without html tag
#         3) Modified email block to send attachments 



import os
import sys
sys.dont_write_bytecode=True
# import ConfigParser
import datetime
import logging
from google.cloud import bigquery
from collections import OrderedDict
import time
import ast
import socket
import smtplib
from google.cloud import bigquery
import subprocess
import time


class GMSUtility:



    def executeBQQueryToReturnDf(self,cmd,env={}):
        
        print("RETURN PDF")

        print("Query Executed   *** {} *** ".format(cmd))
        self.log.info("Query Executed   *** {} *** ".format(cmd))
        bq_setup=self.bqClient.query(cmd)
        result=bq_setup.result()
        result_df =result.to_dataframe()

        return result_df



    def executeBQQuery(self,cmd,env={}):
        
        
        print("RETYRN EXECUTE BQ QUERY")

        print("Query Executed   *** {} *** ".format(cmd))
        self.log.info("Query Executed   *** {} *** ".format(cmd))
        bq_setup=self.bqClient.query(cmd)
        bq_setup.result()


    def executeBQCountQuery(self,cmd,env={}):
        
        
        print("RETURN COUNT")

        print("Query Executed   *** {} *** ".format(cmd))
        self.log.info("Query Executed   *** {} *** ".format(cmd))
        bq_setup=self.bqClient.query(cmd)
        bq_count=bq_setup.result()
        for val in bq_count:
            return val.size
        
    def replaceQuery(self,query,**termed):


        for key , value in termed.items():

            if key in query:
                query=query.replace(key,value)

        return query 
    
    
    
    


# In[ ]:




