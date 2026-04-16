#!/usr/bin/env python
# coding: utf-8

# In[ ]:


class project_conf():
    ### When migrating to the project solution, 
    ### - remove the individual user ID and password
    ### - change the project string
    def __init__(self,tenantName="", env=""):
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
            #"outputTB":str(tenant_name)+"_enr_pss_"+str(env)+".V_TAG_CLM",
            #"tempViewDB":"temp_fdp_jims_ViewDB"+ext,
            #"tempDumpDB":"frw_sndbx.fdp_etl_temp_fdp_jims_v1_safeTodelete"+ext, 
            #"tempDumpDB":"fdm_off_stg_pss_dev.fdp_etl_temp_fdp_jims_v1_safeTodelete"+ext,
            #"inputTB":str(tenant_name)+"_cnf_pss_"+str(env)+".V_TAG_CLM",
            #"inputTBRaw":str(tenant_name)+"_cnf_pss_"+str(env)+".V_TAG_CLM",
            #"inputDataSet":str(tenant_name)+"_cnf_pss_"+str(env),
            #"outputDataSetProj":"anbc-"+str(env)
            }
        self.projString={
            "projectName":"Tutorial - sample sprint project Demo - FDL-GDP-AE ",

                  }
        self.projString_sc={
        "projectName":"FDL-GDP-AE",
        "fdpProjectName":"anbc-"+str(env)
              }
        self.email={
            "project_id":"anbc-"+str(env),
            "topic_id":"io-cloud-dag-status-"+str(env),
            "from_email": "aboorva.sathishkumar@cvshealth.com",
            "to_email": ["aboorva.sathishkumar@cvshealth.com"],
            "cc_email": ["aboorva.sathishkumar@cvshealth.com"]
        }
        
        self.processIdLog={
            "insertProcessId":"insert into $SF_PROCESS_TBL values('$PROESSID' , 'SF')",
            "getProcessId":"select process_id  as size from $SF_PROCESS_TBL where processs_name='SF' order by process_id desc limit 1"
        }
        
        self.runTimeParameters={
            "$BREAKOUT":"R"             
        }
        


# In[ ]: