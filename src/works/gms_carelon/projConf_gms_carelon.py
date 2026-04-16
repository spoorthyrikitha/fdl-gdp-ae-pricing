#!/usr/bin/env python
# coding: utf-8

# In[ ]:

# this Config file is no longer; all the Config data is stored in BigQuery tables
# the file is still required for the FDM framework job to work..


class project_conf():
    ### When migrating to the project solution, 
    ### - remove the individual user ID and password
    ### - change the project string
    def __init__(self,tenantName="",env=""):
        tenant_name=tenantName
        env=env

        from random import seed
        from random import randint
        import time
        # millis = int(round(time.time() * 1000))
        millis = int(round(time.time()))
        seed(millis)
        value = randint(0, 1000000)
        ext = '_' + str(value)

        self.sql={ 
            "outputTB":str(tenant_name)+"_cnf_pss_"+str(env)+".GMS_SPCLTY_SRXFEE",
            "tempViewDB":"temp_fdp_jims_ViewDB"+ext,
            "tempDumpDB":"frw_sndbx.fdp_etl_temp_fdp_jims_v1_safeTodelete"+ext, 
            #"tempDumpDB":"fdm_off_stg_pss_dev.fdp_etl_temp_fdp_jims_v1_safeTodelete"+ext,
            "inputTB":str(tenant_name)+"_src_pss_"+str(env)+".GMS_SPCLTY_SRXFEE",
            "inputTBRaw":str(tenant_name)+"_src_pss_"+str(env)+".GMS_SPCLTY_SRXFEE",
            "inputDataSet":str(tenant_name)+"_src_pss_"+str(env),
            "outputDataSet":str(tenant_name)+"_cnf_pss_"+str(env),
            "outputDataSetProj":"anbc-pss-"+str(env),
            "inputDataSetProj":"anbc-pss-"+str(env),
            "mac1026_fltr":"mac_list_id='MAC1026'",
            "gms_irx_drg_mac_hist_prod":"edp-prod-pbmstorage.edp_pbm_core_cnsv.v_drug_mac_hist",
            "SRC_CNFV_DRG_MAC_HIST_RO":"anbc-pss-prod.fdm_cnfv_pss_prod.v_drug_mac_hist",
            }
        self.projString={
            "projectName":"Tutorial - sample sprint project Demo - FDP ",

                  }
        self.projString_sc={
        "projectName":"FDP",
        "fdpProjectName":"anbc-pss-"+str(env)
              }
        self.email={
            "project_id":"anbc-pss-"+str(env),
            "topic_id":"io-cloud-dag-status-pss-"+str(env),
            "from_email": "ajay.nawale@cvshealth.com",
            "to_email": ["ajay.nawale@cvshealth.com"],
            "cc_email": ["ajay.nawale@cvshealth.com"]
        }
        
        self.processIdLog={
            "insertProcessId":"insert into $SF_PROCESS_TBL values('$PROESSID' , 'SF')",
            "getProcessId":"select process_id  as size from $SF_PROCESS_TBL where processs_name='SF' order by process_id desc limit 1"
        }
        
        self.runTimeParameters={
            "$BREAKOUT":"R"             
        }
        
        self.processIdLog={
            "insertProcessId":"insert into $SF_PROCESS_TBL values('$PROESSID' , 'SF')",
            "getProcessId":"select process_id  as size from $SF_PROCESS_TBL where processs_name='SF' order by process_id desc limit 1"
        }

# In[ ]: