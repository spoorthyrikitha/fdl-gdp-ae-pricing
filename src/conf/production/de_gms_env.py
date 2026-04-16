#!/usr/bin/env python
# coding: utf-8

# In[ ]:





# In[ ]:


'''
=============================================
#
# Script Name: fdp_env
#
# Syntax: import {path_to_lib}/fdm_env
#         AnalyticProcessor.{function}
#
# Description: This package define the class to hold the environment variables
#
# Version: 1.1
#
# Date: 07-22-2022
#
# Author: c109510 - Yuntao Liu
#
==============================================
'''


# In[ ]:


class de_gms_conf():

#     targetDB={"targetHiveSchema":"fdp_sndbx",
#              "targetTeraSchema":"sr_ao",
#              "targetTeraUser":"**********",
#              "targetTeraEncryptedPass":"************"}
#     hiveToTeraConf={
#         "insertLog":"frw_sndbx.tmp_fdm_hiveToTera_insert_log_v1"
#     }
#     teraToHiveConf={
#         "insertLog":"frw_sndbx.tmp_fdm_teraToHive_insert_log_v1"
#     }
    integratedJobTracker={
        "jobTrackerLogDB":"fdm_stg_pss_dev.itgt_job_tracker",
        "bigQueryBucket":"de-gms-data-pss-dev"
    }
# In[ ]:




