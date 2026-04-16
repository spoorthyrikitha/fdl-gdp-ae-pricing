#!/usr/bin/env python
# coding: utf-8

# In[ ]:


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
                      "sourceBigQueryEgressVSchemaGMS":"de_gms"+"_enrv_pss_"+self.env["env"],
                      "sourceBigQueryEgressVSchemaFDM":"fdm"+"_enrv_pss_"+self.env["env"],
                    #   "sourceBigQueryDecryptionSchemaFDM":"fdm"+"_gms_dec_pss_"+self.env["env"], # commenting out since test/prod datasets are not created yet
                      #"sourceBigQueryEgressVSchemaCCT":"cct"+"_enrv_pss_"+self.env["env"], #Commenting out CCT due to access issue in PROD for VTAGCLM Ingestion
                     }
          
            self.integratedJobTracker={
                "jobTrackerLogDB":self.tenant["fdp_tenant"]+"_abc_pss_"+self.env["env"]+".itgt_job_tracker",
                "bigQueryBucket":str(t)+'-data-pss-'+self.env["env"]

            }
            self.targetDB={"targetHiveSchema":"frw_sndbx"}
            
            self.mtdtcntrltbl={
                "prcs_mstr":"fdp_job_cntrl_mtdt",
                "prcs_chld":"fdp_job_dtl_cntrl_mtdt",
                "prcs_abc":"fdp_job_abc",
                "err_cd_tbl":"fdp_err_cd",
                "dgb_mstr_tbl":"fdp_dgb_mstr",
                "dgb_chld_tbl":"fdp_dgb_col_dtl",
                "ingst_abc_tbl":"fdp_ingst_abc",
                "dgb_func_ref":"fdp_dgb_col_func_ref",
                "dgb_func_ref_key_mapping":"fdp_dgb_col_func_ref_key_mapping",
                "egress_custm_trggr_rul":"fdm_egress_custm_trggr_rul",
                "fdl_src_cnf_enr_lnk":"fdl_src_cnf_enr_lnk",
                "fdp_dqa_rule_dtl":"fdp_dqa_rule_dtl",
                "fdp_dqa_rule_ref":"fdp_dqa_rule_ref",
                "fdl_cnf_enr_dqa_abc":"fdl_cnf_enr_dqa_abc",
                "fdl_src_cnf_abc":"fdl_src_cnf_abc",
                "fdl_email_notify_temp":"fdl_email_notify_temp",
                "fdp_mask_col_dtl":"fdp_mask_col_dtl",
                "fdp_mask_col_func_ref":"fdp_mask_col_func_ref",
                "fdl_src_trgt_mapping":"fdl_src_trgt_mapping",
                "fdl_src_incrmnt_col_val":"fdl_src_incrmnt_col_val_cntrl_tbl"
                
            }
            
            self.errtbl={
                "err_tbl_lvl":"fdl_src_err_tbl_lvl",
                "err_row_lvl":"fdl_src_err_row_lvl"
                #"err_row_lvl":"dfm_src_err_row_lvl",
                #"err_tbl_lvl":"dfm_src_err_tbl_lvl"
            }

            self.tpt_gcs_dtl={
                "tpt_tmplte_fle_path":"config-files/tpt_template/tpt_template.txt",
                "tpt_bucket_name":"fdm-data-pss-"+self.env["env"],
                "tpt_script_log_path":"tpt_job_log/",
                "bteq_tmplte_fle_path":"config-files/tpt_template/bteq_template.txt"
                
            }
            
            self.external_objects={"extrnl_prjct":"['pbm-mac-lp-prod-de']",
                                   "extrnl_dtst":"['fdm_staging']"
                                  }

# In[ ]:





# In[ ]:



