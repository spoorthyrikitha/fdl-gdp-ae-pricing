SELECT ddl
FROM `anbc-test.fdl_gdp_ae_ent_enr_test.INFORMATION_SCHEMA.TABLES`
WHERE table_name 
in ('prc_tru_lp_cust_price_approved_hist',
'prc_tru_lp_cust_price_approved',
'prc_tru_lp_cust_audit_log',
'prc_tru_lp_cust_custom_eff_date',
'prc_tru_lp_cust_load_log',
'prc_tru_lp_cust_price_excluded',
'prc_tru_lp_cust_price_non_excluded',
'prc_tru_lp_cust_price_qc_check',
'prc_tru_lp_cust_price_qc_termed',
'prc_tru_lp_cust_ucl_cmk_price_recommendation_qc_failed_hist',
'prc_tru_lp_cust_price_termed_hist',
'prc_tru_lp_cust_pricing_hist',
'prc_tru_lp_cust_pricing',
'prc_tru_lp_cust_pricing_rxclaim',
'prc_tru_lp_cust_process_id',
'prc_tru_lp_cust_rxclaim_export'
)


--ddl
CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_ucl_cmk_price_recommendation_qc_failed_hist`
(
  maclist STRING,
  gpi STRING,
  gppc STRING,
  ndc11 STRING,
  name STRING,
  effdate STRING,
  termdate STRING,
  BRND_MACPRC STRING,
  GNRC_MACPRC STRING,
  BRND_CurrentMAC STRING,
  GNRC_CurrentMAC STRING,
  client_name STRING,
  timestamp STRING,
  run_id STRING,
  process_gid STRING,
  insert_ts TIMESTAMP,
  load_dt DATE,
  Failed_Reason STRING
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_price_termed_hist`
(
  maclist STRING,
  gpi STRING,
  gppc STRING,
  ndc11 STRING,
  name STRING,
  effdate STRING,
  termdate STRING,
  BRND_MACPRC STRING,
  GNRC_MACPRC STRING,
  BRND_CurrentMAC STRING,
  GNRC_CurrentMAC STRING,
  client_name STRING,
  timestamp STRING,
  run_id STRING,
  process_gid STRING,
  insert_ts TIMESTAMP,
  load_dt DATE,
  Termed_Reason STRING
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_pricing`
(
  maclist STRING,
  GPI STRING,
  GPPC STRING,
  NDC_LABEL STRING,
  NDCPROD STRING,
  NDCPKG STRING,
  FROMDT STRING,
  THRUDT STRING,
  out_BRNDPrice FLOAT64,
  out_GNRCPrice FLOAT64,
  floor_price NUMERIC,
  BRND_override_price NUMERIC,
  GNRC_override_price NUMERIC,
  vcml_brnd_mac_prc NUMERIC,
  vcml_gnrc_mac_prc NUMERIC,
  UCL_MAC_APEAL_CD STRING,
  BRND_final_price FLOAT64,
  GNRC_final_price FLOAT64,
  BRND_PRICE_CATEGORY STRING,
  GNRC_PRICE_CATEGORY STRING,
  brnd_change_percent STRING,
  gnrc_change_percent STRING,
  client_name STRING,
  timestamp STRING,
  run_id STRING,
  process_gid STRING,
  insert_ts TIMESTAMP,
  Termed STRING
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_price_qc_check`
(
  client_name STRING,
  maclist STRING,
  gpi STRING,
  gppc STRING,
  ndc11 STRING,
  run_id STRING,
  qc_status INT64,
  multi_run_status STRING,
  overlap_run_status STRING
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_pricing_rxclaim`
(
  DEFAULT_COLUMN STRING,
  FILLER STRING,
  MACLIST STRING,
  GPI STRING,
  GPPC STRING,
  NDC_LABEL STRING,
  NDCPROD STRING,
  NDCPKG STRING,
  STATUS STRING,
  medd_client_indicator STRING,
  go_live_dt STRING,
  brnd_change_percent STRING,
  gnrc_change_percent STRING,
  THRUDT STRING,
  BRND_Rounded_Price STRING,
  GNRC_Rounded_Price STRING,
  BRND_MACPRC STRING,
  GNRC_MACPRC STRING,
  UCL_MAC_APEAL_CD STRING,
  CHR13 STRING,
  CREATE_DATETIME TIMESTAMP,
  CREATED_TEXT_FILE_NAME STRING,
  BRND_override_price STRING,
  GNRC_override_price STRING,
  Termed STRING,
  client_name STRING,
  timestamp STRING,
  run_id STRING,
  process_gid STRING,
  insert_ts TIMESTAMP
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_load_log`
(
  process_id STRING,
  process_nm STRING,
  sub_process STRING,
  process_start_time TIMESTAMP,
  process_end_time TIMESTAMP,
  status STRING,
  failed_reason STRING,
  logfile_path STRING,
  load_timestamp TIMESTAMP
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_audit_log`
(
  client_name STRING,
  process_gid STRING,
  run_id STRING,
  Total_Records_Received INT64,
  Total_QC_Failed INT64,
  Total_Non_Termed_Records INT64,
  Total_Termed_Records INT64,
  Total_Records_Sent_To_RxClaim INT64,
  Floors_Used INT64,
  Overrides_Used INT64,
  TIMESTAMP TIMESTAMP,
  QC_STATUS STRING,
  Processed_Status STRING,
  Load_Success STRING,
  go_live_dt DATE,
  Total_Excluded INT64
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_price_non_excluded`
(
  chnl_ind STRING,
  base_mac_list_id STRING,
  maclist STRING,
  gpi STRING,
  gppc STRING,
  ndc11 STRING,
  name STRING,
  effdate STRING,
  termdate STRING,
  BRND_MACPRC NUMERIC,
  GNRC_MACPRC NUMERIC,
  vcml_brnd_mac_prc NUMERIC,
  vcml_gnrc_mac_prc NUMERIC,
  BRND_CurrentMAC NUMERIC,
  GNRC_CurrentMAC NUMERIC,
  UCL_MAC_APEAL_CD STRING,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  client_name STRING,
  timestamp STRING,
  run_id STRING,
  process_gid STRING,
  Termed_Reason STRING,
  insert_ts TIMESTAMP
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_price_approved_hist`
(
  maclist STRING,
  gpi STRING,
  gppc STRING,
  ndc11 STRING,
  name STRING,
  effdate STRING,
  termdate STRING,
  BRND_MACPRC NUMERIC,
  GNRC_MACPRC NUMERIC,
  BRND_CurrentMAC NUMERIC,
  GNRC_CurrentMAC NUMERIC,
  client_name STRING,
  timestamp STRING,
  run_id STRING,
  process_gid STRING,
  insert_ts TIMESTAMP
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_rxclaim_export`
(
  default_column STRING,
  filler STRING,
  maclist STRING,
  gpi STRING,
  gppc STRING,
  ndc_label STRING,
  ndcprod STRING,
  ndcpkg STRING,
  status STRING,
  fromdt STRING,
  thrudt STRING,
  BRNDPRC STRING,
  GNRCPRC STRING,
  MACAPEAL STRING,
  LAST INT64
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_custom_eff_date`
(
  client_name STRING,
  run_id STRING,
  change_indicator STRING,
  eff_date STRING,
  insert_ts TIMESTAMP
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);

CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_price_excluded`
(
  maclist STRING,
  gpi STRING,
  gppc STRING,
  ndc11 STRING,
  name STRING,
  effdate STRING,
  termdate STRING,
  BRND_MACPRC STRING,
  GNRC_MACPRC STRING,
  BRND_CurrentMAC STRING,
  GNRC_CurrentMAC STRING,
  client_name STRING,
  timestamp STRING,
  run_id STRING,
  process_gid STRING,
  insert_ts TIMESTAMP
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);

CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_pricing_hist`
(
  DEFAULT_COLUMN STRING,
  FILLER STRING,
  MACLIST STRING,
  GPI STRING,
  GPPC STRING,
  NDC_LABEL STRING,
  NDCPROD STRING,
  NDCPKG STRING,
  STATUS STRING,
  FROMDT STRING,
  THRUDT STRING,
  BRND_MACPRC STRING,
  GNRC_MACPRC STRING,
  UCL_MAC_APEAL_CD STRING,
  CREATE_DATETIME TIMESTAMP,
  CREATED_TEXT_FILE_NAME STRING,
  client_name STRING,
  timestamp STRING,
  run_id STRING,
  process_gid STRING,
  insert_ts TIMESTAMP
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);
CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_process_id`
(
  process_id STRING
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_price_qc_termed`
(
  maclist STRING,
  gpi STRING,
  gppc STRING,
  ndc11 STRING,
  client_name STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  vcml_brnd_mac_prc NUMERIC,
  vcml_gnrc_mac_prc NUMERIC,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  UCL_MAC_APEAL_CD STRING,
  run_id STRING,
  Termed_Reason STRING
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);


CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_lp_cust_price_approved`
(
  maclist STRING,
  gpi STRING,
  gppc STRING,
  ndc11 STRING,
  name STRING,
  effdate STRING,
  termdate STRING,
  BRND_MACPRC NUMERIC,
  GNRC_MACPRC NUMERIC,
  BRND_CurrentMAC NUMERIC,
  GNRC_CurrentMAC NUMERIC,
  client_name STRING,
  timestamp STRING,
  run_id STRING,
  process_gid STRING,
  insert_ts TIMESTAMP
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);

CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.tru_cmk_override_pricing`
(
  Customer_ID STRING,
  VCML_ID STRING,
  MAC_GPI_CD STRING,
  MAC_GPPC_CD STRING,
  Drug_ID STRING,
  Price_Ovrd_CD STRING,
  Brnd_Price_Ovrd_Amount NUMERIC,
  Gnrc_Price_Ovrd_Amount NUMERIC,
  Price_Ovrd_Eff_DT DATE,
  Price_Ovrd_Exprn_DT DATE,
  Comments STRING,
  Rec_Curr_Ind STRING,
  Rec_Add_User STRING,
  Rec_Add_TS TIMESTAMP,
  Rec_Chg_User STRING,
  Rec_Chg_TS TIMESTAMP,
  Unique_GID NUMERIC,
  process_gid STRING
)
options(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],
  expiration_timestamp=Null
);



--views
CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_lp_cust_pm_run_review_status_ucl`
OPTIONS( labels=[("owner",
      "fdl_gdp_ae_de_team"),
    ("data_owner_tenancy_name",
      "fdl-gdp-ae"),
    ("costcenter",
      "295301")] )
AS select * from `pbm-mac-lp-prod-ai.pricing_management.pm_run_review_status_ucl`;


CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_lp_cust_price_recomendations_ucl_custom`
OPTIONS( labels=[("owner",
      "fdl_gdp_ae_de_team"),
    ("data_owner_tenancy_name",
      "fdl-gdp-ae"),
    ("costcenter",
      "295301")] )
AS select * from `pbm-mac-lp-prod-ai.ds_production_lp.LP_Price_Recomendations_UCL_Custom`;


CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_lp_cust_pm_run_review_status_ucl_custom`
OPTIONS( labels=[("owner",
      "fdl_gdp_ae_de_team"),
    ("data_owner_tenancy_name",
      "fdl-gdp-ae"),
    ("costcenter",
      "295301")] )
AS select * from `pbm-mac-lp-prod-ai.pricing_management.pm_run_review_status_UCL_custom`;