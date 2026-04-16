#!/usr/bin/env python
# -*- coding: utf-8 -*-

### ================================================
###
### Project Configuration for MAC Appeals
###
### Description: Contains table mappings and config
###              for MAC Appeals data load pipeline
###
### ================================================

import json


class project_conf:
    """
    Project configuration for MAC Appeals
    Contains metadata table mappings and SQL queries
    """
    
    def __init__(self, tenantName="", env=""):
        # Store tenant and environment
        self.tenant_name = tenantName
        self.env = env if env else 'dev'
        
        # Initialize SQL dictionary
        self.sql = {}
        
        # Project metadata
        self.projString = {
            "projectName": "MAC_APPEALS_DATA_LOAD",
            "lob": "Caremark",
            "product": "MAC_APPEALS",
            "process_name": "MAC_APPEALS_DATA_LOAD"
        }
        
        self.projString_sc = {
            "projectName": "FDL-GDP-AE",
            "fdpProjectName": f"anbc-{self.env}"
        }
        
        self.email = {
            "project_id": f"anbc-{self.env}",
            "topic_id": f"io-cloud-dag-status-{self.env}",
            "from_email": "abhishek.teli@cvshealth.com",
            "to_email": ["abhishek.teli@cvshealth.com"],
            "cc_email": ["abhishek.teli@cvshealth.com"]
        }
        
        self.processIdLog = {
            "insertProcessId": "insert into $SF_PROCESS_TBL values('$PROESSID' , 'SF')",
            "getProcessId": "select process_id as size from $SF_PROCESS_TBL where processs_name='SF' order by process_id desc limit 1"
        }
        
        self.runTimeParameters = {
            "$BREAKOUT": "R"
        }
        
        # Initialize metadata dictionary (similar to my_dict pattern)
        self.metadata = self.get_metadata_config()
    
    def get_metadata_config(self):
        """
        Get metadata configuration
        This dictionary structure follows the pattern from prc_cmk_gpi_ndc_rxclaim_split.py
        where col_ref_nm is the key and table name is the value
        """
        
        config = {
            # ============================================================
            # BIGQUERY SOURCE TABLES (PROD - Always read from PROD)
            # ============================================================
            "SOURCE_TABLES": {
                "MAC_APPEAL": "anbc-prod.fdl_ent_cnfv_prod.gms_sb_finance_macappeal",
                "MAC_APPEAL_DETAIL": "anbc-prod.fdl_ent_cnfv_prod.gms_sb_finance_macappealdetail",
                "CLAIMS": "anbc-prod.fdl_gdp_ae_ent_enrv_prod.agent_iq_v_pharmy_unq_clm",
                "VCML_REFERENCE": "anbc-prod.fdl_ent_cnfv_prod.gms_v_ger_opt_vcml_reference_lp",
                "CLIENT_ACCOUNT": "anbc-prod.fdl_ent_cnfv_prod.v_clnt_acct_denorm",
                "DRUG_HIST": "anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_drug_hist_dedup",
                "NDC_LOOKUP": "edp-prod-storage.edp_ent_core_cnfv.NATIONAL_DRUG_CODE_LOOKUP_VIEW",
                "DRUG_CHARGE": "anbc-prod.fdl_ent_cnfv_prod.v_drug_chrg",
                "PHARMACY": "anbc-prod.fdl_ent_cnfv_prod.V_PHMCY_DENORM",
                "DRUG_MAC_HIST": "anbc-prod.fdl_ent_cnfv_prod.v_drug_mac_hist",
                "CLAIMS_CMK": "anbc-prod.fdl_gdp_ae_ent_enr_prod.landing_GER_OPT_CLIENT_PHARM_CLAIMS_STANDARD",
                "CLAIMS_IRX": "anbc-prod.fdl_gdp_ae_ent_enrv_prod.gms_irx_ger_opt_client_pharm_claims_standard",
                "CLAIMS_BER": "anbc-prod.fdl_gdp_ae_ent_enr_prod.landing_BER_OPT_CLIENT_PHARM_CLAIMS_STANDARD",
                "CLAIMS_TRU": "anbc-prod.fdl_gdp_ae_ent_enr_prod.gms_truecost_client_pharm_claims_standard"
            },
            
            # ============================================================
            # BIGQUERY TARGET TABLES (Environment-specific)
            # ============================================================
            "STAGING_TABLE": f"anbc-{{env}}.fdl_gdp_ae_ent_enr_{{env}}.agnt_iq_appls_stg",
            "HISTORY_TABLE": f"anbc-{{env}}.fdl_gdp_ae_ent_enr_{{env}}.agnt_iq_appls_hist",
            "READ_CONTROL_TABLE": f"anbc-{{env}}.fdl_gdp_ae_ent_enr_{{env}}.agnt_iq_appls_read_cntrl",
            "INVOICE_READ_CONTROL_TABLE": f"anbc-{{env}}.fdl_gdp_ae_ent_enr_{{env}}.agnt_iq_appls_invce_read_cntrl",
            "PASS_KEYS_TABLE": f"anbc-{{env}}.fdl_gdp_ae_ent_enr_{{env}}.agnt_iq_appls_pass_keys",
            "METADATA_TABLE": f"anbc-{{env}}.fdl_gdp_ae_ent_enr_{{env}}.agnt_iq_appls_table_col_metadata",
            
            # ============================================================
            # POSTGRESQL TARGET TABLES (by Environment)
            # ============================================================
            "POSTGRES_DEV": {
                "host": "10.252.173.123",
                "port": 5432,
                "database": "dsmart_dev",
                "schema": "agent_iq",
                "user": "fdl_gdp_ae_dsmart_user",
                "password_key": "postgres"  # Key to fetch from PASS_KEYS_TABLE
            },
            
            "POSTGRES_TEST": {
                "host": "10.247.163.214",
                "port": 5432,
                "database": "dsmart_test",
                "schema": "agent_iq",
                "user": "fdl_gdp_ae_dsmart_user",
                "password_key": "postgres",
                "sslmode": "require"  # SSL required for TEST
            },
            
            "POSTGRES_PROD": {
                "host": "10.247.10.210",
                "port": 5432,
                "database": "dsmart_prod",
                "schema": "agent_iq",
                "user": "fdl_gdp_ae_dsmart_user",
                "password_key": "postgres",
                "sslmode": "require"  # SSL required for PROD
            },
            
            # ============================================================
            # POSTGRESQL TABLES TO LOAD (APPEND ONLY - No Truncate)
            # ============================================================
            "POSTGRES_TABLES": [
                # Core tables - Can be loaded with APPEND or TRUNCATE_LOAD
                "appeal_drug",                      # Drug information
                "appeal_drug_price_snapshot",       # Drug pricing history
                "appeal_pharmacy",                  # Pharmacy information
                "appeals",                          # Main appeals table
                "appeal_invoice_file_location",     # Invoice file paths
                "appeal_timeline"                   # Appeal timeline/history
            ],
            
            # Note: All other tables are excluded
            # - Reference/lookup tables (appeal_type, appeal_lob, etc.) - static, no need to load
            # - User tables (appeal_user, etc.) - managed separately
            # - AI recommendation (appeal_ai_recommendation) - loaded by separate DAG
            
            # Load strategy options:
            # - "APPEND": Incremental load with UPSERT (INSERT ... ON CONFLICT DO UPDATE)
            # - "TRUNCATE_LOAD": Manual refresh - TRUNCATE table, then INSERT (no duplicates)
            # 
            # For manual refresh, set LOAD_STRATEGY to "TRUNCATE_LOAD"
            # For incremental load, set LOAD_STRATEGY to "APPEND"
            "LOAD_STRATEGY": "APPEND",  # Change to "TRUNCATE_LOAD" for manual refresh
            
            # Price rounding: All price/cost/amt columns are automatically rounded to 4 decimal places
            
            # ============================================================
            # SQL SERVER CONFIGURATION (for invoice files)
            # ============================================================
            "SQL_SERVER": {
                "host": "10.217.160.195",
                "port": 6795,
                "database": "PharmacyPortal",
                "user": "sfdl_gdp_ae_gcp_sqlsevr",
                "password_key": "sql_server"  # Key to fetch from PASS_KEYS_TABLE
            },
            
            # ============================================================
            # GCS BUCKET PATHS (Environment-specific)
            # ============================================================
            "GCS_BUCKETS": {
                "dev": "gs://fdl-gdp-ae-ent-cmk-dev/macappeal/invoicefiles/",
                "test": "gs://fdl-gdp-ae-ent-cmk-test/macappeal/invoicefiles/",
                "prod": "gs://fdl-gdp-ae-ent-cmk-prod/macappeal/invoicefiles/"
            },
            
            # ============================================================
            # SMB FILE SHARE PATH (for invoice downloads)
            # ============================================================
            "SMB_BASE_PATH": r"\\shea-x400s01.corp.cvscaremark.com\medd_web\Prod\BC\macappeal",
            
            # ============================================================
            # AI API CONFIGURATION
            # ============================================================
            "AI_API": {
                "base_url": "https://fdl-gdp-ds-ddate-anbc-ds-ai-agentiq.dev.aig.aetna.com",
                "endpoint": "llm_job/trigger_batch_job",
                "timeout": 300
            },
            
            # ============================================================
            # PROCESS METADATA
            # ============================================================
            "PROCESS_INFO": {
                "lob": "Caremark",
                "product": "MAC_APPEALS",
                "process_name": "MAC_APPEALS_DATA_LOAD",
                "created_by": "abhishek.teli@cvshealth.com"
            }
        }
        
        return config
    
    def get_config_for_env(self, env):
        """
        Get environment-specific configuration
        Replaces {env} placeholders with actual environment
        """
        config = self.metadata.copy()
        
        # Replace environment placeholders
        config["STAGING_TABLE"] = config["STAGING_TABLE"].format(env=env)
        config["HISTORY_TABLE"] = config["HISTORY_TABLE"].format(env=env)
        config["READ_CONTROL_TABLE"] = config["READ_CONTROL_TABLE"].format(env=env)
        config["INVOICE_READ_CONTROL_TABLE"] = config["INVOICE_READ_CONTROL_TABLE"].format(env=env)
        config["PASS_KEYS_TABLE"] = config["PASS_KEYS_TABLE"].format(env=env)
        
        # Add environment to config
        config["env"] = env
        
        return config
    
    def get_table_mapping(self):
        """
        Get table mapping in the format: col_ref_nm -> table_name
        This follows the pattern used in prc_cmk_gpi_ndc_rxclaim_split.py
        """
        mapping = {}
        
        # Map reference names to actual table names
        for key, value in self.metadata["SOURCE_TABLES"].items():
            mapping[key] = value
        
        return mapping
    
    def to_dict(self, env='dev'):
        """
        Convert configuration to dictionary format for my_dict
        This is passed to PySpark jobs
        """
        return self.get_config_for_env(env)


# Example usage and testing
if __name__ == "__main__":
    conf = project_conf()
    
    # Get DEV configuration
    dev_config = conf.get_config_for_env('dev')
    
    print("=" * 80)
    print("MAC APPEALS CONFIGURATION - DEV")
    print("=" * 80)
    print(json.dumps(dev_config, indent=2, default=str))
    
    # Get table mapping
    print("\n" + "=" * 80)
    print("TABLE MAPPING")
    print("=" * 80)
    table_mapping = conf.get_table_mapping()
    for key, value in table_mapping.items():
        print(f"{key:30s} -> {value}")
