#!/usr/bin/env python
# coding: utf-8

# In[ ]:





# In[ ]:


'''
=============================================
#
# Script Name: fdp_env
#
# Syntax: import {path_to_lib}/fdp_env
#         AnalyticProcessor.{function}
#
# Description: This package define the class to hold the environment variables
#
# Version: 1.1
#
# Date: 03-01-2020
#
# Author: c109510 - Yuntao Liu
#
==============================================
'''


# In[ ]:


class fdp_conf():
    
#     import importlib
#     sysConf = importlib.import_module( "fdm_env" ).fdm_conf()
    def __init__(self,tenantName="",env=""):
            self.tenant_name=tenantName
            self.env=env
            if(tenantName=="fdm_off"):
                t=tenantName.replace("_","-")
            else:
                t=tenantName
               
            self.tenant={
                "fdp_tenant":self.tenant_name
            }
            self.env={
                "env":self.env
            }
            self.sourceDB={
                      "sourceBigQueryAudtSchema":self.tenant["fdp_tenant"]+"_abc_pss_"+self.env["env"],
                      "sourceBigQueryLandingSchema":self.tenant["fdp_tenant"]+"_src_pss_"+self.env["env"],
                      "sourceBigQueryConformedSchema":self.tenant["fdp_tenant"]+"_cnf_pss_"+self.env["env"],
                      "sourceBigQueryConformedVSchema":self.tenant["fdp_tenant"]+"_cnfv_pss_"+self.env["env"],
                      "sourceBigQueryEnrichSchema":self.tenant["fdp_tenant"]+"_enr_pss_"+self.env["env"],
                      "sourceBigQueryEnrichVSchema":self.tenant["fdp_tenant"]+"_enrv_pss_"+self.env["env"],
                      "sourceBigQueryStageSchema":self.tenant["fdp_tenant"]+"_stg_pss_"+self.env["env"],
                      "sourceBigQueryDataset":"anbc-pss-"+self.env["env"],
                     }
          
            self.integratedJobTracker={
                "jobTrackerLogDB":self.tenant["fdp_tenant"]+"_pss_"+self.env["env"]+".itgt_job_tracker",
                "bigQueryBucket":str(t)+'-code-pss-'+self.env["env"]

            }
            self.mtdtcntrltbl={
                "prcs_mstr":"fdp_job_cntrl_mtdt",
                "prcs_chld":"fdp_job_dtl_cntrl_mtdt",
                "prcs_abc":"fdp_job_abc",
                "err_cd_tbl":"fdp_err_cd",
                "dgb_mstr_tbl":"fdp_dgb_mstr",
                "dgb_chld_tbl":"fdp_dgb_col_dtl",
                "ingst_abc_tbl":"fdp_ingst_abc"
            }


# In[ ]:





# In[ ]:



