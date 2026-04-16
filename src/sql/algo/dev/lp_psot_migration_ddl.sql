--DDL
--step1


create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as
select * from `anbc-pss-dev.de_gms_stg_pss_dev.prc_cmk_tru_lp_price_approved`;

delete from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved` where 1=1;

ALTER TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved`
RENAME COLUMN client_name TO customer_id;




create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved_hist`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as
select * from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved`

delete from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved_hist` where 1=1;





CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_price_recomendations`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select a.*, null as BRND_MACPRC, a.macprc AS GNRC_MACPRC,null as BRND_CurrentMAC,currentmac as GNRC_CurrentMAC  from  `pbm-mac-lp-prod-ai.ds_production_lp.LP_Price_Recomendations` a



CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_pm_run_review_status`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from  `pbm-mac-lp-prod-ai.psot.pm_run_review_status`



CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_pm_cnp_client_run_specific_info`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from  `pbm-mac-lp-prod-ai.psot.pm_cnp_client_run_specific_info`


CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_lp_audit_log`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from  `pbm-mac-lp-prod-de.publish.LP_AUDIT_LOG`

-----------------------------------------------------
--step2


create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as
select * from `anbc-pss-dev.de_gms_stg_pss_dev.prc_cmk_tru_lp_price_qc_check`;

delete from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check` where 1=1;

ALTER TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`
RENAME COLUMN client_name TO customer_id;


----------

CREATE VIEW  `anbc-dev.fdl_gdp_ae_ent_enr_dev.v_prc_cmk_lp_psot_price_approved` 
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
SELECT
lp.*
FROM  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved`  lp
LEFT JOIN `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check` qc
ON qc.maclist = lp.maclist
AND qc.gpi = lp.gpi
AND qc.gppc = lp.gppc
AND qc.ndc11 = lp.ndc11
AND qc.run_id = lp.run_id
AND qc.process_gid = lp.process_gid
WHERE qc.maclist IS NULL
;

---------



CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_output_text_files_hist`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from  `anbc-pss-prod.fdm_cnfv_pss_prod.gms_vw_ger_opt_output_text_files_hist_lp_hist`;


CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_base_mac_lists`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from  `anbc-pss-prod.fdm_cnfv_pss_prod.gms_ger_opt_base_mac_lists`;

CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_vcml_reference`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from  `anbc-pss-prod.fdm_cnfv_pss_prod.gms_v_ger_opt_vcml_reference_lp`;


CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_hard_locked_clients`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from  `pbm-mac-lp-prod-de.publish.ger_cmk_hard_locked_clients`;

----step3

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_pricing_adhoc_eff_date`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as
select * from `anbc-pss-dev.de_gms_stg_pss_dev.prc_cmk_tru_lp_pricing_custom_eff_date`;

delete from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_pricing_adhoc_eff_date` where 1=1;

ALTER TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_pricing_adhoc_eff_date`
RENAME COLUMN client_name TO customer_id;

--step 4
CREATE or replace view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_override_merge`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from `anbc-pss-prod.fdm_cnfv_pss_prod.gms_ger_opt_vw_price_override_merge`


CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_price_recommendation_reference_merge`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from `anbc-pss-prod.fdm_cnfv_pss_prod.gms_ger_opt_vw_price_recommendation_reference_merge`



CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_medd_egwp_client_list`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from `pbm-mac-lp-prod-de.landing.GER_OPT_MEDD_EGWP_CLIENT_LIST` 




CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_plan_finder_dates_calendar`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from `pbm-mac-lp-prod-de.staging.plan_finder_dates_calendar`;

--step5

CREATE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_audit_log`
(
  process_name STRING, 
  customer_id  STRING,
  mac_list_id  STRING,
  process_gid STRING,
  run_id STRING,
  Process_TS TIMESTAMP,
  Total_Records_Received INT64,
  Total_QC_Failed INT64,
  Total_Future_Dated_Overlaps INT64,
  Total_Non_Termed_Records INT64,
  Total_Termed_Records INT64,
  Total_Excluded INT64,
  Total_Records_Sent_To_RxClaim INT64,
  Brand_Floors_Used INT64,
  Brand_Overrides_Used INT64,
  Brand_Total_Inc_Records INT64,
  Brand_Tot_Inc_0_to_10  INT64,
  Brand_Tot_Inc_10_to_25 INT64, 
  Brand_Tot_Inc_25_to_100 INT64,
  Brand_Tot_Inc_gt_100 INT64,
  Brand_Total_Dec_Records INT64,
  Brand_Tot_Dec_0_to_10  INT64,
  Brand_Tot_Dec_10_to_25 INT64, 
  Brand_Tot_Dec_25_to_100 INT64,
  Brand_Tot_Dec_gt_100 INT64,
  Brand_Total_No_Chg_Records INT64,
  Generic_Floors_Used INT64,
  Generic_Overrides_Used INT64,
  Generic_Total_Inc_Records INT64,
  Generic_Tot_Inc_0_to_10  INT64,
  Generic_Tot_Inc_10_to_25 INT64, 
  Generic_Tot_Inc_25_to_100 INT64,
  Generic_Tot_Inc_gt_100 INT64,
  Generic_Total_Dec_Records INT64,
  Generic_Tot_Dec_0_to_10  INT64,
  Generic_Tot_Dec_10_to_25 INT64, 
  Generic_Tot_Dec_25_to_100 INT64,
  Generic_Tot_Dec_gt_100 INT64,
  Generic_Total_No_Chg_Records INT64,
  Inc_Go_Live_DT DATE,
  Dec_Go_Live_DT DATE,
  No_Chg_Go_Live_DT DATE,
  QC_Status STRING,
  Processed_Status STRING,
  Load_Success STRING
)
OPTIONS(
  expiration_timestamp=Null,
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com"), ("data_owner_tenancy_name", "de-gms")]
);


CREATE table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_audit_log_maclist`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
select * from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_audit_log`


delete from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_audit_log_maclist` where 1=1





CREATE or replace VIEW  `anbc-dev.fdl_gdp_ae_ent_enr_dev.v_prc_cmk_lp_psot_price_approved` 
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
SELECT
lp.*
FROM  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved`  lp
LEFT JOIN `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check` qc
ON qc.maclist = lp.maclist
AND qc.gpi = lp.gpi
AND qc.gppc = lp.gppc
AND qc.ndc11 = lp.ndc11
AND qc.run_id = lp.run_id
AND qc.process_gid = lp.process_gid
--and qc.qc_failed_ind ='N'
WHERE qc.maclist IS NULL and valid_record_ind ='Y'


--------------column rename--------------



ALTER TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved_hist`
SET OPTIONS (
  labels = [
   STRUCT( 'gpi', 'mac_gpi_cd'),
    STRUCT('gppc' , 'mac_gppc_cd'),
    STRUCT('ndc11' , 'drug_id'),
    STRUCT('name', 'process_name'),
    STRUCT('effdate','eff_date'),
    STRUCT('termdate' , 'exprn_date'),
    STRUCT('insert_ts' , 'process_ts')
  ]
);


CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved_hist_rn` AS
SELECT
maclist AS mac_list_id,
  gpi AS mac_gpi_cd,
  gppc AS mac_gppc_cd,
  ndc11 AS drug_id,
  name AS process_name,
  effdate AS eff_date,
  termdate AS exprn_date,
  brnd_macprc,gnrc_macprc,brnd_currentmac,gnrc_currentmac,customer_id,ds_timestamp,run_id,process_gid,
  insert_ts AS process_ts 
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved_hist`;

DROP TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved_hist`;
ALTER TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved_hist_rn` RENAME TO `prc_cmk_lp_psot_price_approved_hist`;


SELECT distinct process_gid FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved_hist`;


------------------

CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check_rm` AS
SELECT
customer_id,
  maclist AS mac_list_id,
  gpi AS mac_gpi_cd,
  gppc AS mac_gppc_cd,
  ndc11 AS drug_id,
  effdate AS eff_date,
  termdate AS exprn_date,
  brnd_macprc,gnrc_macprc,brnd_currentmac,gnrc_currentmac,
  run_id,process_gid,
  name as process_name,

insert_ts as process_ts,
qc_status as pricing_qc_status,
multi_run_status,overlap_run_status,termed_status,hard_locked_status,excluded_status
,future_dated_status,qc_failed_ind,valid_record_ind
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`;

drop table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`;



ALTER TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check_rm` RENAME TO `prc_cmk_lp_psot_price_qc_check`;


-----------------------------------







