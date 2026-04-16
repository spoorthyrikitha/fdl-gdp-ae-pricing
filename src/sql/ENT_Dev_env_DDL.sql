
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.rxclaim_file_suffix_process_dtls`
(
  process_name STRING,
  start_index NUMERIC,
  end_index NUMERIC,
  chunk_size STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);

CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_lp_cmps_review_status`
(
  customer_id STRING,
  run_id STRING,
  business_approval BOOL,
  data_science_approval BOOL,
  business_approver STRING,
  data_science_approver STRING,
  business_approval_ts TIMESTAMP,
  data_science_approval_ts TIMESTAMP,
  rec_ins_ts TIMESTAMP,
  rec_upd_ts TIMESTAMP,
  process_gid STRING,
  filename STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);


CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_wrong_db`
(
  anthem_mac_list_error_message STRING,
  mac_list_id_basemac STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);

CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_drugs_getting_termed`
(
  vcml_id STRING,
  mac_exprn_dt STRING,
  drugs_expiring STRING,
  total_drugs STRING,
  percent_expiring STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_aetna_ger_drug_pricing_sf_algo`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_pricing_gpi_ndc`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_cp_algo`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);

CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_lp_algo_qc_hist`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  termed_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  future_dated_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING,
  comments STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);

CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_opt_mac_price_override`
(
  customer_id STRING,
  vcml_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  price_ovrd_cd STRING,
  price_ovrd_amount NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  comments STRING,
  rec_curr_ind STRING,
  rec_add_user STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_user STRING,
  rec_chg_ts TIMESTAMP,
  unique_gid NUMERIC,
  price_override_source STRING,
  rxclaim_eff_dt DATE,
  priceovrd_create_rxc_uploadfile_ind STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);

CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_truecost_gpi_14_drug_list`
(
  FAF_ID STRING,
  GPI STRING,
  DRUG_NAME STRING,
  BRAND_GENERIC STRING,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_1 NUMERIC,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_2 NUMERIC,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_3 NUMERIC,
  BENCHMARK_PRICE NUMERIC,
  GROSS_PRICE_YEAR_1 NUMERIC,
  GROSS_PRICE_YEAR_2 NUMERIC,
  GROSS_PRICE_YEAR_3 NUMERIC,
  REBATE_TIER_YEAR_1 STRING,
  REBATE_TIER_YEAR_2 STRING,
  REBATE_TIER_YEAR_3 STRING,
  SPECIALITY_LEVEL_LDD STRING,
  SPLTY_DISP_FEE_Y1 NUMERIC,
  SPLTY_DISP_FEE_Y2 NUMERIC,
  SPLTY_DISP_FEE_Y3 NUMERIC,
  LOAD_TIMESTAMP DATETIME
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_lp_approved_hist`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  customer_id STRING,
  ds_timestamp TIMESTAMP,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
PARTITION BY DATE(process_ts)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_gcp_dag_monitor_airflow_env`
(
  env STRING,
  airflow_url STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_plan_finder_dates_calendar_hist`
(
  plan_finder_cycle STRING,
  coding_deadline DATE,
  formulary_effective STRING,
  pcf_files_created DATE,
  hpms_submission_start DATE,
  hpms_submission_end DATE,
  medicare_gov_display_start DATE,
  medicare_gov_display_end DATE,
  calendar_year NUMERIC
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_vcml_base_drugcount_hist`
(
  vcml_id STRING,
  base_mac_list_id STRING,
  vcml_drug_count STRING,
  base_mac_drug_count STRING,
  basemac_vcml_difference STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_aetna_sf_factors_approved_hist`
(
  customer_id STRING,
  mac_list_id STRING,
  base_mac_list_id STRING,
  scale_factor NUMERIC,
  eff_date DATE,
  exprn_date DATE,
  ds_timestamp TIMESTAMP,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_vcml_change_template_rejects`
(
  rownm INT64,
  change_type_cd STRING,
  change_type STRING,
  customer_id STRING,
  chnl_ind STRING,
  customer_name STRING,
  vcml_id STRING,
  base_mac_list_id_old STRING,
  scale_factor_old NUMERIC,
  base_mac_list_id_new STRING,
  scale_factor_new NUMERIC,
  process_date TIMESTAMP,
  floor_ind STRING,
  lp_client STRING,
  clone_vcml STRING,
  notes STRING,
  file_name STRING,
  rejection_reason STRING,
  process_gid STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);


CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_gcp_dag_monitor_dag_status_stg`
(
  dag_id STRING,
  date DATE DEFAULT current_date,
  status STRING,
  run_type STRING,
  run_id STRING,
  start_ts TIMESTAMP,
  end_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null

);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_opt_customer_gpi_exclusion`
(
  Customer_ID STRING,
  Customer_name STRING,
  MAC_GPI_CD STRING,
  DRUG_ID STRING,
  REC_CURR_IND STRING,
  Comments STRING,
  Eff_dt DATE,
  Exprn_dt DATE,
  Rec_Add_User STRING,
  Rec_Add_TS TIMESTAMP,
  Rec_Chg_User STRING,
  Rec_Chg_TS TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.price_reversal_rxclaim_export`
(
  default_ STRING,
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
  macprc STRING,
  last STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_pricing_type_3_qc`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  eff_date DATE,
  exprn_dt DATE,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  rejection_reason STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null

);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.rxclaim_file_suffix_control_table`
(
  used_date DATE,
  suffix STRING,
  round NUMERIC,
  process_name STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_ger_drug_lp_cust_qc_check`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  termed_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  future_dated_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING,
  comments STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_current_pricing`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  ucl_seq_nbr NUMERIC,
  chg_pgm_nm STRING,
  chg_user_nm STRING,
  curr_ind STRING,
  ucl_brnd_unt_cost_amt NUMERIC,
  ucl_gnrc_unt_cost_amt NUMERIC,
  ucl_mac_apeal_cd STRING,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  ucl_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  valid_gppc STRING
)
CLUSTER BY mac_list_id
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_future_stacking_lp_cmps`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  run_id STRING,
  process_gid STRING,
  medd_client_indicator STRING,
  created_text_file_name STRING,
  pricing_sent_flag STRING,
  lob STRING,
  product_name STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
  );
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_pricing_audit_report_lp_psot`
(
  customer_id STRING,
  medd_client_indicator STRING,
  mac_list_id STRING,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  total_records_received INT64,
  total_qc_failed INT64,
  total_future_dated_overlaps INT64,
  total_non_termed_records INT64,
  total_termed_records INT64,
  total_excluded INT64,
  total_records_sent_to_rxclaim INT64,
  brand_floors_used INT64,
  brand_cap_used INT64,
  brand_overrides_used INT64,
  brand_lower_bound_used INT64,
  brand_upper_bound_used INT64,
  brand_total_inc_records INT64,
  brand_tot_inc_0_to_10 INT64,
  brand_tot_inc_10_to_25 INT64,
  brand_tot_inc_25_to_100 INT64,
  brand_tot_inc_gt_100 INT64,
  brand_total_dec_records INT64,
  brand_tot_dec_0_to_10 INT64,
  brand_tot_dec_10_to_25 INT64,
  brand_tot_dec_25_to_100 INT64,
  brand_tot_dec_gt_100 INT64,
  brand_total_no_chg_records INT64,
  generic_floors_used INT64,
  generic_cap_used INT64,
  generic_overrides_used INT64,
  generic_lower_bound_used INT64,
  generic_upper_bound_used INT64,
  generic_total_inc_records INT64,
  generic_tot_inc_0_to_10 INT64,
  generic_tot_inc_10_to_25 INT64,
  generic_tot_inc_25_to_100 INT64,
  generic_tot_inc_gt_100 INT64,
  generic_total_dec_records INT64,
  generic_tot_dec_0_to_10 INT64,
  generic_tot_dec_10_to_25 INT64,
  generic_tot_dec_25_to_100 INT64,
  generic_tot_dec_gt_100 INT64,
  generic_total_no_chg_records INT64,
  inc_go_live_dt DATE,
  dec_go_live_dt DATE,
  no_chg_go_live_dt DATE,
  qc_status STRING,
  processed_status STRING,
  pricing_type STRING,
  brand_pcd_used_count INT64,
  brand_nadac_used_count INT64,
  brand_wac_used_count INT64,
  brand_awp_used_count INT64,
  brand_base_used_count INT64,
  generic_pcd_used_count INT64,
  generic_nadac_used_count INT64,
  generic_wac_used_count INT64,
  generic_awp_used_count INT64,
  generic_base_used_count INT64,
  load_success STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_cp_new_factors_approved_hist`
(
  customer_id STRING,
  mac_list_id STRING,
  base_mac_list_id STRING,
  scale_factor NUMERIC,
  eff_date DATE,
  exprn_date DATE,
  ds_timestamp TIMESTAMP,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_cmk_vcml_crosswalk_read_cntrl`
(
  process_gid STRING,
  last_read TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null

);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_with_less_drugs_hist`
(
  MAC_LIST_ID STRING,
  DRUG_ID_COUNT STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_overrides_rejects`
(
  Customer_ID STRING,
  VCML_ID STRING,
  MAC_GPI_CD STRING,
  MAC_GPPC_CD STRING,
  Drug_ID STRING,
  Price_Ovrd_CD STRING,
  Price_Ovrd_Amount FLOAT64,
  Price_Ovrd_Eff_DT DATE,
  Price_Ovrd_Exprn_DT DATE,
  Comments STRING,
  Unique_GID FLOAT64,
  Rej_Res STRING,
  source STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.landing_GER_OPT_CLIENT_PHARM_CLAIMS_STANDARD`
(
  Customer_Id STRING,
  Claim_ID STRING,
  Client_Name STRING,
  CLAIMNBR STRING,
  SEQNBR INT64,
  CARRIER_ID STRING,
  ACCOUNT_ID STRING,
  GROUP_ID STRING,
  Network STRING,
  Pharmacy_ID STRING,
  GPI STRING,
  NDCPKG STRING,
  NDC STRING,
  DOF DATE,
  Zero_Balance_Indicator STRING,
  GNRCIND STRING,
  MLOR_CD STRING,
  PSTCOPAY NUMERIC,
  FULLAWP NUMERIC,
  NORMING NUMERIC,
  UCAMT NUMERIC,
  PSTCOSTTYPE STRING,
  Quantity NUMERIC,
  DAYSSPLY INT64,
  Network_ID_from_Customer_Info STRING,
  Season_Grp_ID STRING,
  Client_Type STRING,
  Channel STRING,
  Rate NUMERIC,
  Measurement_Rate_Category STRING,
  Measurement_Clean STRING,
  Customer_Info_Source STRING,
  ORGNL_INGRD_COST NUMERIC,
  PSTFEE NUMERIC,
  PSTINGPD NUMERIC,
  SRX_DRUG_FLG STRING,
  MEDD_CLM_IND STRING,
  CLIENT_GUARANTEE STRING,
  CLIENT_EXCL_RULE_ID INT64,
  CLIENT_EXCL_REASON STRING,
  CLAIM_TYPE STRING,
  CLIENT_MAC_LIST STRING,
  APPINGPD NUMERIC,
  APPFEE NUMERIC,
  PHARMACY_RATE NUMERIC,
  CHAIN_CODE STRING,
  Reject_flag STRING,
  RECON_FLAG STRING,
  PHARMACY_GUARANTEE STRING,
  PHM_EXCL_REASON STRING,
  PHARMACY_MAC_LIST STRING,
  CHAIN_GROUP STRING,
  NCI STRING,
  MBR_APPLD_DEDTBL_AMT NUMERIC,
  MBR_COINS_AMT NUMERIC,
  MBR_FLAT_COPAY_AMT NUMERIC,
  MBR_ACCT_GID NUMERIC,
  INDVL_DEDTBL_AMT NUMERIC,
  INDVL_ACMLT_DEDTBL_PTD_AMT NUMERIC,
  FMLY_DEDTBL_AMT NUMERIC,
  FMLY_ACMLT_DEDTBL_PTD_AMT NUMERIC,
  PRFR_PHMCY_NTWRK_IND STRING,
  measurement_clean_std STRING,
  LVL1_ACCT_GID NUMERIC,
  LVL3_ACCT_GID NUMERIC,
  BASE_PLAN_ID STRING,
  COPAY_IND STRING,
  TIER_COPAY_AMT NUMERIC,
  TIER_MIN_COPAY_AMT NUMERIC,
  TIER_MAX_COPAY_AMT NUMERIC,
  CSC_STEP_NBR NUMERIC,
  TIER_COPAY_NBR STRING,
  COINS_IND STRING,
  MBR_APPLD_DEDTBL_BASIC_AMT NUMERIC,
  CLNT_PRLGC_INGRD_COST_AMT NUMERIC,
  PHARM_FULLAWP NUMERIC,
  max_copay NUMERIC,
  COINSURANCE NUMERIC,
  mac_reconciliation STRING,
  ORGNL_CLNT_BILL_INGRD_COST_AMT NUMERIC,
  ORGNL_CNTRCT_BUY_RA_INGRD_COST_AMT NUMERIC,
  POS_TRNMSN_FEE_IND STRING,
  POS_TRNMSN_FEE_AMT NUMERIC,
  MAC_LIST_NM STRING,
  recon_metric STRING,
  target_ic_amt NUMERIC,
  nadac_unt_price_amt NUMERIC,
  wac_unt_price_amt NUMERIC,
  acc_unit_cost NUMERIC,
  target_pfee NUMERIC,
  disp_fee_var NUMERIC,
  ic_var NUMERIC,
  CLIENT_TARGET_DISP_FEE NUMERIC,
  PGM_TRK_FEE FLOAT64,
  RECON_PFEE_FLAG STRING,
  PGM_TRK_RATE NUMERIC
)
OPTIONS(
  labels=[("owner", "nagaraj_pethe_cvs_health"), ("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp =NULL
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_aet_ger_drug_sf_algo_qc_check_hist`
(
  customer_id STRING,
  mac_list_id STRING,
  base_mac_list_id STRING,
  scale_factor NUMERIC,
  eff_date DATE,
  exprn_date DATE,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_aetna_ger_drug_pricing_sf_bounds_hist`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  lower_bound NUMERIC,
  upper_bound NUMERIC,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_all_nwa_drug_prices`
(
  gpi_cd STRING,
  drug_id STRING,
  brnd_gnrc_cd STRING,
  gms_drug_price NUMERIC,
  gms_drug_price_type STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.adjusted_brnd_pcd_drug_prices`
(
  FAF_ID STRING,
  GPI14 STRING,
  Drug_Name STRING,
  brand_generic STRING,
  guaranteed_truecost_gross_price_year_1 NUMERIC,
  guaranteed_truecost_net_price_year_1 NUMERIC,
  guaranteed_truecost_net_price_year_2 NUMERIC,
  guaranteed_truecost_net_price_year_3 NUMERIC,
  Drug_Name_abbr STRING,
  YTD_Claims STRING,
  YTD_WAC STRING,
  Est_Rebate_Impact STRING,
  Notes STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_text_qc`
(
  created_text_file_name STRING,
  mismatch_description STRING,
  customer_id STRING,
  customer_name STRING,
  base_mac_list_id STRING,
  vcml_mac_list_id STRING,
  chnl_ind STRING,
  GPI STRING,
  GPPC STRING,
  NDC_LABEL STRING,
  NDC_PROD STRING,
  NDC_PKG STRING,
  DRUG_ID STRING,
  DRUG_BRND_NM STRING,
  DRUG_LBL_NM STRING,
  base_src_chg_pgm_nm STRING,
  base_src_chg_user_nm STRING,
  base_curr_ind STRING,
  base_ucl_stus_cd STRING,
  vcml_src_chg_pgm_nm STRING,
  vcml_src_chg_user_nm STRING,
  vcml_curr_ind STRING,
  vcml_mac_stus_cd STRING,
  vcml_ref_rec_eff_dt DATE,
  vcml_ref_rec_exprn_dt DATE,
  text_eff_dt DATE,
  text_exprn_dt DATE,
  vcml_eff_dt DATE,
  vcml_exprn_dt DATE,
  base_eff_dt DATE,
  base_exprn_dt DATE,
  gpi_desc STRING,
  calc_vcml_brnd_desc STRING,
  calc_vcml_gnrc_desc STRING,
  vucl_brnd_calc_price NUMERIC,
  vucl_gnrc_calc_price NUMERIC,
  base_brnd_mac_price NUMERIC,
  base_gnrc_mac_price NUMERIC,
  calc_vcml_brnd_mac_price NUMERIC,
  calc_vcml_gnrc_mac_price NUMERIC,
  cap_price NUMERIC,
  floor_price NUMERIC,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  scale_factor NUMERIC,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_drug_base_maint_pricing_hist`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  ucl_seq_nbr NUMERIC,
  chg_pgm_nm STRING,
  chg_user_nm STRING,
  curr_ind STRING,
  ucl_brnd_unt_cost_amt NUMERIC,
  ucl_gnrc_unt_cost_amt NUMERIC,
  ucl_mac_apeal_cd STRING,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  ucl_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  valid_gppc STRING,
  chg_desc STRING,
  process_ts TIMESTAMP,
  process_gid STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_vcml_reference_work_stg`
(
  vcml_reference_work_gid NUMERIC NOT NULL,
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id_old STRING,
  base_mac_list_id_new STRING,
  vcml_id STRING,
  scale_factor_old NUMERIC,
  scale_factor_new NUMERIC,
  process_date TIMESTAMP,
  client_type STRING,
  rec_effective_date_old DATE,
  rec_effective_date_new DATE,
  rec_expiration_date_old DATE,
  rec_expiration_date_new DATE,
  rec_curr_ind STRING,
  rec_add_user STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_user STRING,
  rec_chg_ts TIMESTAMP,
  rec_del_user STRING,
  rec_del_ts TIMESTAMP,
  base_factor NUMERIC,
  transaction_type_cd STRING,
  transaction_type_desc STRING,
  status_flag STRING,
  etl_processed_timestamp TIMESTAMP,
  comments STRING,
  user_action STRING,
  floor_ind STRING,
  brand_generic_cd STRING,
  customer_name STRING,
  lp_client STRING,
  clone_vcml STRING,
  chain_ind STRING,
  buy_sell_ind STRING,
  file_name STRING,
  process_gid STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null

);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_base_qc`
(
  MISMATCH_DESCRIPTION STRING,
  CUSTOMER_ID STRING,
  CLIENT_NAME STRING,
  PRICE_OVRD_EFF_DT DATE,
  PRICE_OVRD_EXPRN_DT DATE,
  OVRD_COMMENTS STRING,
  BASE_MAC_LIST_ID STRING,
  VCML_MAC_LIST_ID STRING,
  VCML_ID_VCML_REF STRING,
  CHNL_ID STRING,
  GPI STRING,
  GPI_DESC STRING,
  GPPC_CD STRING,
  NDC STRING,
  VCML_CHG_USER_NM STRING,
  VCML_Ref_Eff_Date DATE,
  VCML_Ref_Expn_Date DATE,
  Base_Eff_Date DATE,
  VCML_Effective_Date DATE,
  Base_Expn_Date DATE,
  VCML_Expiration_Date DATE,
  GNRC_CALC_VCML_DESC STRING,
  BRND_CALC_VCML_DESC STRING,
  MAX_GNRC_CALC_PRICE NUMERIC,
  MAX_BRND_CALC_PRICE NUMERIC,
  MAX_SCALE_FACTOR NUMERIC,
  MAX_GNRC_Price_Ovrd_Amount NUMERIC,
  MAX_BRND_Price_Ovrd_Amount NUMERIC,
  MAX_FLOOR_PRICE NUMERIC,
  MAX_CAP_PRICE NUMERIC,
  MAX_UCL_GNRC_UNT_COST_AMT NUMERIC,
  MAX_UCL_BRND_UNT_COST_AMT NUMERIC,
  MAX_VCML_GNRC_UNT_COST_AMT NUMERIC,
  MAX_VCML_BRND_UNT_COST_AMT NUMERIC,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_cmk_vcml_crosswalk_process_id`
(
  process_gid STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
  
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_pricing_reject_hist`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  eff_date DATE,
  exprn_dt DATE,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  rejection_reason STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
  
  );
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_pricing_hist`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null

);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_pricing_mac_maintenance`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_medispan_conversion`
(
  OLD_GPI STRING,
  NEW_GPI STRING,
  OLD_EFF_DT DATE,
  OLD_EXPRN_DT DATE,
  NEW_EFF_DT DATE,
  NEW_EXPRN_DT DATE
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_pricing_custom_eff_date`
(
  customer_id STRING,
  run_id STRING,
  transaction_type_cd STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  inc_eff_dt DATE,
  dec_eff_dt DATE
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_plan_finder_dates_calendar`
(
  PLAN_FINDER_CYCLE STRING,
  CODING_DEADLINE DATE,
  FORMULARY_EFFECTIVE STRING,
  PCF_FILES_CREATED DATE,
  HPMS_SUBMISSION_START DATE,
  HPMS_SUBMISSION_END DATE,
  MEDICARE_GOV_DISPLAY_START DATE,
  MEDICARE_GOV_DISPLAY_END DATE,
  calender_year STRING,
  Curr_Ind STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_drug_lp_approved_hist`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  customer_id STRING,
  ds_timestamp TIMESTAMP,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_aetna_cag_crosswalk`
(
  psu_id STRING,
  customer_id STRING,
  client STRING,
  carrier_id STRING,
  account_id STRING,
  group_id STRING,
  executor_id STRING,
  process_id STRING,
  load_timestamp TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_with_less_drugs`
(
  MAC_LIST_ID STRING,
  DRUG_ID_COUNT STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_wrong_db_hist`
(
  anthem_mac_list_error_message STRING,
  mac_list_id_basemac STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_mac_appeal_pricing_report`
(
  customer_id STRING,
  clname STRING,
  carrier STRING,
  account STRING,
  grp STRING,
  drug_brnd_nm STRING,
  drug_id STRING,
  ncpdp STRING,
  clm_nbr STRING,
  ndc11 STRING,
  days_supply NUMERIC,
  fill_dt DATE,
  src_clm_fill_dt DATE,
  evnt_dt DATE,
  clm_stus_cd STRING,
  gpi_cd STRING,
  post_mac NUMERIC,
  pre_mac NUMERIC,
  post_qty NUMERIC,
  pre_qty NUMERIC,
  mac_appeal STRING,
  delta NUMERIC,
  reimbursement_incr NUMERIC,
  clm_adj_ind STRING,
  src_clm STRING,
  carrier_nm STRING,
  group_nm STRING,
  phmcy_nm STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_irx_ger_opt_vcml_to_pharmacy_group_mapping_table`
(
  vcml_id STRING,
  pharmacy_group STRING,
  independent_ind STRING,
  rec_effective_date DATE,
  rec_expiration_date DATE,
  rec_curr_ind STRING,
  rec_add_user STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_user STRING,
  rec_chg_ts TIMESTAMP,
  unique_row_gid NUMERIC
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.price_reversal_lp_hist`
(
  maclist STRING,
  gpi STRING,
  gppc STRING,
  ndc_label STRING,
  ndc_prod STRING,
  ndc_pkg STRING,
  fromdt STRING,
  thrudt STRING,
  macprc STRING,
  create_datetime TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_medispan_conversion_chains`
(
  FAF_ID STRING,
  old_gpi_pcd_flag INT64,
  New_GPI STRING,
  Old_GPI STRING,
  medispan_conv_dt DATE,
  BRAND_GENERIC STRING,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_1 NUMERIC,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_2 NUMERIC,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_3 NUMERIC,
  BENCHMARK_PRICE NUMERIC,
  GROSS_PRICE_YEAR_1 NUMERIC,
  GROSS_PRICE_YEAR_2 NUMERIC,
  GROSS_PRICE_YEAR_3 NUMERIC,
  depth INT64
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_cmk_vcml_crosswalk_job_status`
(
  process_gid STRING,
  process_name STRING,
  job_status STRING,
  reason STRING,
  insert_ts TIMESTAMP,
  file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.rxclaim_file_suffix_control_tablev2`
(
  used_date DATE,
  suffix STRING,
  round NUMERIC,
  process_name STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_mactru_pricing_type_1_qc`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  eff_date DATE,
  exprn_dt DATE,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  rejection_reason STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_cp_bounds`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  lower_bound NUMERIC,
  upper_bound NUMERIC,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_ger_drug_pricing_lp_cust`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor INT64,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt INT64,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt INT64,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt INT64,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt INT64,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt INT64,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent INT64,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_text_qc_hist`
(
  text_file_name STRING,
  mismatch_description STRING,
  customer_id STRING,
  customer_name STRING,
  base_mac_list_id STRING,
  vcml_mac_list_id STRING,
  chnl_ind STRING,
  GPI STRING,
  GPPC STRING,
  NDC_LABEL STRING,
  NDC_PROD STRING,
  NDC_PKG STRING,
  DRUG_ID STRING,
  DRUG_BRND_NM STRING,
  DRUG_LBL_NM STRING,
  base_src_chg_pgm_nm STRING,
  base_src_chg_user_nm STRING,
  base_curr_ind STRING,
  base_ucl_stus_cd STRING,
  vcml_src_chg_pgm_nm STRING,
  vcml_src_chg_user_nm STRING,
  vcml_curr_ind STRING,
  vcml_mac_stus_cd STRING,
  VCML_Ref_Eff_Date DATE,
  VCML_Ref_Expn_Date DATE,
  TEXT_FILE_EFF_DT DATE,
  TEXT_FILE_EXPRN_DT DATE,
  VCML_Effective_Date DATE,
  VCML_Expiration_Date DATE,
  Base_Eff_Date DATE,
  Base_Expn_Date DATE,
  GPI_DESC STRING,
  calc_vcml_brnd_desc STRING,
  calc_vcml_gnrc_desc STRING,
  vucl_brnd_calc_price NUMERIC,
  vucl_gnrc_calc_price NUMERIC,
  base_brnd_mac_price NUMERIC,
  base_gnrc_mac_price NUMERIC,
  BRND_CALCULATED_VCML_PRICE NUMERIC,
  GNRC_CALCULATED_VCML_PRICE NUMERIC,
  CAP_PRICE NUMERIC,
  FLOOR_PRICE NUMERIC,
  BRND_OVERRIDE_PRICE NUMERIC,
  GNRC_OVERRIDE_PRICE NUMERIC,
  SCALE_FACTOR NUMERIC,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_override_customer_gpi_exclusion`
(
  Customer_ID STRING,
  Customer_name STRING,
  MAC_GPI_CD STRING,
  DRUG_ID STRING,
  REC_CURR_IND STRING,
  Comments STRING,
  Eff_dt DATE,
  Exprn_dt DATE,
  Rec_Add_User STRING,
  Rec_Add_TS TIMESTAMP,
  Rec_Chg_User STRING,
  Rec_Chg_TS TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_type_1_drug_pricing`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_drug_current_pricing_snapshot`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  ucl_seq_nbr NUMERIC,
  chg_pgm_nm STRING,
  chg_user_nm STRING,
  curr_ind STRING,
  ucl_brnd_unt_cost_amt NUMERIC,
  ucl_gnrc_unt_cost_amt NUMERIC,
  ucl_mac_apeal_cd STRING,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  ucl_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  valid_gppc STRING,
  load_date DATE
)
PARTITION BY load_date
CLUSTER BY mac_list_id
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_drug_pricing_mac_maintenance`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_ger_opt_vcml_to_pharmacy_group_mapping_table`
(
  vcml_id STRING,
  pharmacy_group STRING,
  independent_ind STRING,
  rec_effective_date DATE,
  rec_expiration_date DATE,
  rec_curr_ind STRING,
  rec_add_user STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_user STRING,
  rec_chg_ts TIMESTAMP,
  unique_row_gid NUMERIC
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_floor_pricing`
(
  vcml_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  cap_amt NUMERIC,
  floor_amt NUMERIC,
  rec_effective_date DATE,
  rec_expiration_date DATE,
  rec_curr_ind STRING,
  rec_add_user STRING,
  rec_add_ts DATE,
  rec_chg_user STRING,
  rec_chg_ts DATE
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_lp_cust_rxclaim_export`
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
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_lp_cmps_outbound`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  run_id STRING,
  process_gid STRING,
  medd_client_indicator STRING,
  created_text_file_name STRING,
  pricing_sent_flag STRING,
  lob STRING,
  product_name STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_cp_bounds_hist`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  lower_bound NUMERIC,
  upper_bound NUMERIC,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_base_qc_hist`
(
  MISMATCH_DESCRIPTION STRING,
  CUSTOMER_ID STRING,
  CLIENT_NAME STRING,
  PRICE_OVRD_EFF_DT DATE,
  PRICE_OVRD_EXPRN_DT DATE,
  OVRD_COMMENTS STRING,
  BASE_MAC_LIST_ID STRING,
  VCML_MAC_LIST_ID STRING,
  VCML_ID_VCML_REF STRING,
  CHNL_ID STRING,
  GPI STRING,
  GPI_DESC STRING,
  GPPC_CD STRING,
  NDC STRING,
  VCML_CHG_USER_NM STRING,
  VCML_Ref_Eff_Date DATE,
  VCML_Ref_Expn_Date DATE,
  Base_Eff_Date DATE,
  VCML_Effective_Date DATE,
  Base_Expn_Date DATE,
  VCML_Expiration_Date DATE,
  GNRC_CALC_VCML_DESC STRING,
  BRND_CALC_VCML_DESC STRING,
  MAX_GNRC_CALC_PRICE NUMERIC,
  MAX_BRND_CALC_PRICE NUMERIC,
  MAX_SCALE_FACTOR NUMERIC,
  MAX_GNRC_Price_Ovrd_Amount NUMERIC,
  MAX_BRND_Price_Ovrd_Amount NUMERIC,
  MAX_FLOOR_PRICE NUMERIC,
  MAX_CAP_PRICE NUMERIC,
  MAX_UCL_GNRC_UNT_COST_AMT NUMERIC,
  MAX_UCL_BRND_UNT_COST_AMT NUMERIC,
  MAX_VCML_GNRC_UNT_COST_AMT NUMERIC,
  MAX_VCML_BRND_UNT_COST_AMT NUMERIC,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_vcml_change_template`
(
  rownm INT64,
  change_type_cd STRING,
  change_type STRING,
  customer_id STRING,
  chnl_ind STRING,
  customer_name STRING,
  vcml_id STRING,
  base_mac_list_id_old STRING,
  scale_factor_old NUMERIC,
  base_mac_list_id_new STRING,
  scale_factor_new NUMERIC,
  process_date TIMESTAMP,
  floor_ind STRING,
  brand_generic_cd STRING,
  lp_client STRING,
  clone_vcml STRING,
  chain_ind STRING,
  buy_sell_ind STRING,
  notes STRING,
  file_name STRING,
  process_gid STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_all_nwa_drug_prices_snapshot`
(
  gpi_cd STRING,
  drug_id STRING,
  brnd_gnrc_cd STRING,
  gms_drug_price NUMERIC,
  gms_drug_price_type STRING,
  load_date DATE
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_lp_cmps_review_status_wrk`
(
  customer_id STRING,
  run_id STRING,
  business_approval BOOL,
  data_science_approval BOOL,
  business_approver STRING,
  data_science_approver STRING,
  business_approval_ts TIMESTAMP,
  data_science_approval_ts TIMESTAMP,
  rec_ins_ts TIMESTAMP,
  rec_upd_ts TIMESTAMP,
  process_gid STRING,
  filename STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_gpi_ndc_qc_check`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  termed_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  future_dated_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING,
  comments STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.rxclaim_split_file_history`
(
  product_name STRING,
  process_name STRING,
  source STRING,
  suffix_control_round NUMERIC,
  file_name STRING,
  row_cnt INT64,
  gcs_file_loc STRING,
  gcs_arch_file_loc STRING,
  created_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_cp_algo_qc_hist`
(
  customer_id STRING,
  mac_list_id STRING,
  base_mac_list_id STRING,
  scale_factor NUMERIC,
  eff_date DATE,
  exprn_date DATE,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_drug_pricing_lp_cust`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_drug_pricing_hist`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  CREATEd_text_file_name STRING
)
PARTITION BY DATE(process_ts)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_type_3_drug_pricing`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_pricing_type_3_qc`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  eff_date DATE,
  exprn_dt DATE,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  rejection_reason STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_lp_cmps_hist`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  run_id STRING,
  process_gid STRING,
  medd_client_indicator STRING,
  created_text_file_name STRING,
  pricing_sent_flag STRING,
  lob STRING,
  product_name STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  filename STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_pricing_type_1_qc`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  eff_date DATE,
  exprn_dt DATE,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  rejection_reason STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_truecost_client_pharm_claims_standard`
(
  CLIENT_NAME STRING,
  CUSTOMER_ID STRING,
  FAF_ID STRING,
  CLIENT_TYPE STRING,
  CARRIER_ID STRING,
  ACCOUNT_ID STRING,
  GROUP_ID STRING,
  CONTRACT_START DATE,
  CONTRACT_END DATE,
  PRICING_EFF_DT DATE,
  ACQUISITION_BENCHMARK NUMERIC,
  MARKUPS NUMERIC,
  GROSS_PRICE NUMERIC,
  NET_COST_GUARANTEE NUMERIC,
  REBATE_TIER STRING,
  REBATE_PERCENTAGE NUMERIC,
  REBATE_PROJECTION NUMERIC,
  ADTNL_REBATE_PERCENTAGE NUMERIC,
  ADTNL_REBATE_PROJECTION NUMERIC,
  SPECIALITY_LEVEL_LDD STRING,
  REINVESTED_REBATES STRING,
  CLIENT_TARGET_DISP_FEE NUMERIC,
  PSTFEE NUMERIC,
  TARGET_ING_COST NUMERIC,
  NORMING NUMERIC,
  LOWER_OF_NADAC_WAC_AWP_DESC STRING,
  NTM_IND STRING,
  GPI STRING,
  MEDISPAN_UPDT_IND STRING,
  OLD_GPI STRING,
  CHANNEL STRING,
  CLAIM_ID STRING,
  CLAIMNBR STRING,
  SEQNBR INT64,
  GNRCIND STRING,
  DOF DATE,
  EVNT_DT DATE,
  CLM_STUS_CD STRING,
  PHARMACY_ID STRING,
  NETWORK STRING,
  DRUG_BRND_NM STRING,
  NDC STRING,
  NDCLBLR STRING,
  NDCPROD STRING,
  NDCPKG STRING,
  LVL1_ACCT_GID NUMERIC,
  LVL3_ACCT_GID NUMERIC,
  FULLAWP NUMERIC,
  UCAMT NUMERIC,
  PHMCY_DUE NUMERIC,
  MAC_TRU_GNRC_COST NUMERIC,
  MAC_TRU_BRND_COST NUMERIC,
  PSTCOSTTYPE STRING,
  QUANTITY NUMERIC,
  DAYSSPLY INT64,
  CLNT_PRLGC_INGRD_COST_AMT NUMERIC,
  ORGNL_INGRD_COST NUMERIC,
  PSTINGPD NUMERIC,
  INGPD NUMERIC,
  PSTCOPAY NUMERIC,
  CLNT_BILL_AMT NUMERIC,
  CLAIM_TYPE STRING,
  SRX_DRUG_FLG STRING,
  LDD_IND STRING,
  MEDD_CLM_IND STRING,
  ORGNL_CLNT_BILL_INGRD_COST_AMT NUMERIC,
  ORGNL_CNTRCT_BUY_RA_INGRD_COST_AMT NUMERIC,
  POS_TRNMSN_FEE_IND STRING,
  POS_TRNMSN_FEE_AMT NUMERIC,
  APPINGPD NUMERIC,
  APPFEE NUMERIC,
  PHARMACY_RATE NUMERIC,
  CHAIN_CODE STRING,
  REJECT_FLAG STRING,
  RECON_FLAG STRING,
  PHARMACY_GUARANTEE STRING,
  PHM_EXCL_REASON STRING,
  PHARMACY_MAC_LIST STRING,
  CHAIN_GROUP STRING,
  NCI STRING,
  PHARM_FULLAWP NUMERIC,
  RECON_METRIC STRING,
  NADAC_UNT_PRICE_AMT NUMERIC,
  WAC_UNT_PRICE_AMT NUMERIC,
  TARGET_IC_AMT NUMERIC,
  TARGET_PFEE NUMERIC,
  DISP_FEE_VAR NUMERIC,
  IC_VAR NUMERIC,
  ACC_COST_BAND STRING,
  ACC_UNIT_COST NUMERIC,
  PGM_TRK_RATE NUMERIC,
  PGM_TRK_FEE NUMERIC,
  RECON_PFEE_FLAG STRING,
  AWP_UNT_PRICE_AMT NUMERIC,
  MBR_APPLD_DEDTBL_AMT NUMERIC,
  MBR_APPLD_DEDTBL_BASIC_AMT INT64,
  MBR_COINS_AMT NUMERIC,
  MBR_FLAT_COPAY_AMT NUMERIC,
  MBR_ACCT_GID NUMERIC,
  INDVL_DEDTBL_AMT NUMERIC,
  INDVL_ACMLT_DEDTBL_PTD_AMT NUMERIC,
  FMLY_DEDTBL_AMT NUMERIC,
  FMLY_ACMLT_DEDTBL_PTD_AMT NUMERIC,
  PRFR_PHMCY_NTWRK_IND STRING,
  COPAY_IND STRING,
  COINS_IND STRING,
  COINSURANCE NUMERIC,
  MAX_COPAY NUMERIC,
  MEASUREMENT_CLEAN STRING,
  MEASUREMENT_CLEAN_STD STRING,
  MEASUREMENT_RATE_CATEGORY STRING,
  BASE_PLAN_ID STRING,
  RATE NUMERIC,
  CSC_STEP_NBR NUMERIC,
  MAC_LIST_NM STRING,
  MAC_RECONCILIATION STRING,
  NETWORK_ID_FROM_CUSTOMER_INFO STRING,
  SEASON_GRP_ID STRING,
  TIER_COPAY_AMT NUMERIC,
  TIER_COPAY_NBR STRING,
  TIER_MAX_COPAY_AMT NUMERIC,
  TIER_MIN_COPAY_AMT NUMERIC,
  CUSTOMER_INFO_SOURCE STRING,
  ZERO_BALANCE_INDICATOR STRING,
  MLOR_CD STRING,
  CLIENT_MAC_LIST STRING,
  CLIENT_GUARANTEE STRING,
  CLIENT_EXCL_REASON STRING,
  CLIENT_EXCL_RULE_ID INT64,
  OLD_EFF_DT DATE,
  OLD_EXPRN_DT DATE,
  NEW_EFF_DT DATE,
  NEW_EXPRN_DT DATE,
  CALC_VCML STRING,
  PENCD_IND STRING,
  PRICE_SCHD_DESC_TXT STRING,
  PROCESS_ID STRING,
  EXECUTOR_ID STRING,
  LOAD_TIMESTAMP DATETIME
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null

);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_lp_cust_qc_check`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  termed_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  future_dated_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING,
  comments STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_vcml_change_template_rejects_concat`
(
  load_date DATE,
  rownm INT64,
  change_type_cd STRING,
  change_type STRING,
  customer_id STRING,
  chnl_ind STRING,
  customer_name STRING,
  vcml_id STRING,
  base_mac_list_id_old STRING,
  scale_factor_old NUMERIC,
  base_mac_list_id_new STRING,
  scale_factor_new NUMERIC,
  process_date TIMESTAMP,
  floor_ind STRING,
  lp_client STRING,
  clone_vcml STRING,
  notes STRING,
  file_name STRING,
  rejection_reason STRING,
  vcml_prefix STRING,
  process_gid STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_base_maint_pricing`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  ucl_seq_nbr NUMERIC,
  chg_pgm_nm STRING,
  chg_user_nm STRING,
  curr_ind STRING,
  ucl_brnd_unt_cost_amt NUMERIC,
  ucl_gnrc_unt_cost_amt NUMERIC,
  ucl_mac_apeal_cd STRING,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  ucl_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  valid_gppc STRING,
  chg_desc STRING
)
CLUSTER BY mac_list_id
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_truecost_client_info`
(
  CLIENT_NAME STRING,
  CUSTOMER_ID STRING,
  FAF_ID STRING,
  FAF_STATUS STRING,
  FAF_LOB STRING,
  CARRIER_LOB STRING,
  CLIENT_TYPE STRING,
  CARRIERID STRING,
  ACCOUNTID STRING,
  GROUPID STRING,
  CONTRACT_START DATE,
  CONTRACT_END DATE,
  CALC_CONTRACT_END DATE,
  PRICING_START_DT DATE,
  PRICING_END_DT DATE,
  PRICING_YEAR STRING,
  NETWORK_NAME STRING,
  BRAND_GENERIC STRING,
  LEVEL STRING,
  DISP_FEE NUMERIC,
  METHODX STRING,
  TYPEX STRING,
  RECONCILE_R30_R90_GER_TOGETHER STRING,
  COST_SAVER STRING,
  X340B STRING,
  X340B_OPTION STRING,
  COMPOUND STRING,
  PAPER STRING,
  COB STRING,
  CLAIMS_PAID_AT_GOVT_REQUIRED_AMOUNTS STRING,
  ZBD STRING,
  U_C STRING,
  SSG STRING,
  LDD STRING,
  LDD_OPTION STRING,
  COVID_TREATMENT_CLAIMS STRING,
  BIOSIMILARS STRING,
  OTC STRING,
  VACCINE STRING,
  VACCINE_OPTION STRING,
  TIER0_REBATE_WAC_PERCENT NUMERIC,
  TIER1_REBATE_WAC_PERCENT NUMERIC,
  TIER2_REBATE_WAC_PERCENT NUMERIC,
  TIER3_REBATE_WAC_PERCENT NUMERIC,
  TIER4_REBATE_WAC_PERCENT NUMERIC,
  TIER5_REBATE_WAC_PERCENT NUMERIC,
  TIER6_REBATE_WAC_PERCENT NUMERIC,
  TIER7_REBATE_WAC_PERCENT NUMERIC,
  ADDITIONAL_REBATES_PERCENTAGE NUMERIC,
  REBATE_CONTRACT_TYPE STRING,
  REINVESTED_REBATES STRING,
  UCL_RECONCILIATION STRING,
  CURR_IND STRING,
  INSERT_BY STRING,
  INSERT_TS DATETIME,
  MODIFIED_BY STRING,
  MODIFIED_TS DATETIME
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_vcml_base_drugcount`
(
  vcml_id STRING,
  base_mac_list_id STRING,
  vcml_drug_count STRING,
  base_mac_drug_count STRING,
  basemac_vcml_difference STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_gcp_dag_monitor_list`
(
  dag_id STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_mac_appeal_price_incr`
(
  CARRIER_ID STRING,
  CARRIER_NAME STRING,
  GROUP_NAME STRING,
  DATE_OF_FILL DATE,
  CLAIM_NUMBER STRING,
  GPI STRING,
  MAC_LIST_ID STRING,
  DRUG_NAME STRING,
  PHARMACY_NAME STRING,
  ncpdp STRING,
  DRUG_ID STRING,
  PRE_APPEAL_PRICE NUMERIC,
  POST_APPEAL_PRICE NUMERIC,
  DISPENSE_QTY NUMERIC,
  clm_adj_ind STRING,
  mac_appeal STRING,
  TOTAL_MAC_APPEAL_COST NUMERIC,
  BRND_GNRC_IND STRING,
  account_id STRING,
  group_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_opt_mac_price_override_staging`
(
  Customer_ID STRING,
  VCML_ID STRING,
  MAC_GPI_CD STRING,
  MAC_GPPC_CD STRING,
  Drug_ID STRING,
  Price_Ovrd_CD STRING,
  Price_Ovrd_Amount FLOAT64,
  Price_Ovrd_Eff_DT DATE,
  Price_Ovrd_Exprn_DT DATE,
  Comments STRING,
  Rec_Curr_Ind STRING,
  Rec_Add_User STRING,
  Rec_Add_TS TIMESTAMP,
  Rec_Chg_User STRING,
  Rec_Chg_TS TIMESTAMP,
  Unique_GID INT64,
  Price_Override_Source STRING,
  RxClaim_Eff_Dt DATE,
  PriceOvrd_Create_RxC_UploadFile_Ind STRING,
  source STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.cp_ger_opt_vcml_reference_stg`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  vcml_id STRING,
  scale_factor NUMERIC,
  rec_effective_date DATE,
  rec_expiration_date DATE,
  reporting_gid NUMERIC,
  rec_curr_ind STRING,
  rec_add_user STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_user STRING,
  rec_chg_ts TIMESTAMP,
  unique_row_id NUMERIC,
  base_factor NUMERIC,
  vcml_reference_worktable_gid NUMERIC,
  floor_ind STRING,
  brand_generic_cd STRING,
  timestamp STRING,
  run_id STRING,
  process_gid STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_gpi_ndc`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  run_id STRING,
  process_gid STRING,
  medd_client_indicator STRING,
  created_text_file_name STRING,
  pricing_sent_flag STRING,
  lob STRING,
  product_name STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_specialty_overrides_gpi`
(
  gpi_cd STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_drug_floor_pricing`
(
  vcml_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  cap_amt NUMERIC,
  floor_amt NUMERIC,
  rec_effective_date DATE,
  rec_expiration_date DATE,
  rec_curr_ind STRING,
  rec_add_user STRING,
  rec_add_ts DATE,
  rec_chg_user STRING,
  rec_chg_ts DATE
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_gcp_dag_monitor_dag_status`
(
  dag_id STRING,
  date DATE DEFAULT current_date,
  status STRING,
  run_type STRING,
  run_id STRING,
  start_ts TIMESTAMP,
  end_ts TIMESTAMP,
  created_ts TIMESTAMP,
  updated_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_gpi_ndc_qc_check`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  termed_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  future_dated_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING,
  comments STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_mactru_pricing_type_1`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_unit_cost_lists`
(
  drug_unit_cost_list_gid BIGNUMERIC,
  lvl1_acct_gid BIGNUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  ucl_seq_nbr NUMERIC,
  src_chg_pgm_nm STRING,
  src_chg_user_nm STRING,
  curr_ind STRING,
  ucl_brnd_unt_cost_amt NUMERIC,
  ucl_gnrc_unt_cost_amt NUMERIC,
  ucl_mac_apeal_cd STRING,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  ucl_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  rec_hist_gid STRING,
  drug_id STRING,
  valid_gppc STRING,
  gnrc_drug_pkg_cd STRING,
  rnk INT64
)
CLUSTER BY mac_list_id
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.tru_cmk_unit_cost_lists`
(
  DRUG_UNIT_COST_LIST_GID BIGNUMERIC,
  lvl1_acct_gid BIGNUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  UCL_SEQ_NBR NUMERIC,
  SRC_CHG_PGM_NM STRING,
  SRC_CHG_USER_NM STRING,
  curr_ind STRING,
  UCL_BRND_UNT_COST_AMT NUMERIC,
  UCL_GNRC_UNT_COST_AMT NUMERIC,
  UCL_MAC_APEAL_CD STRING,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  UCL_STUS_CD STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  rec_hist_gid STRING,
  drug_id STRING,
  valid_gppc STRING,
  gnrc_drug_pkg_cd STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_vcml_reference_work`
(
  vcml_reference_work_gid NUMERIC,
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id_old STRING,
  base_mac_list_id_new STRING,
  vcml_id STRING,
  scale_factor_old NUMERIC,
  scale_factor_new NUMERIC,
  process_date TIMESTAMP,
  client_type STRING,
  rec_effective_date_old DATE,
  rec_effective_date_new DATE,
  rec_expiration_date_old DATE,
  rec_expiration_date_new DATE,
  rec_curr_ind STRING,
  rec_add_user STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_user STRING,
  rec_chg_ts TIMESTAMP,
  rec_del_user STRING,
  rec_del_ts TIMESTAMP,
  base_factor NUMERIC,
  transaction_type_cd STRING,
  transaction_type_desc STRING,
  status_flag STRING,
  etl_processed_timestamp TIMESTAMP,
  comments STRING,
  user_action STRING,
  floor_ind STRING,
  brand_generic_cd STRING,
  customer_name STRING,
  lp_client STRING,
  clone_vcml STRING,
  chain_ind STRING,
  buy_sell_ind STRING,
  vcml_prefix STRING,
  file_name STRING,
  process_gid STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_lp_psot`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  run_id STRING,
  process_gid STRING,
  medd_client_indicator STRING,
  created_text_file_name STRING,
  pricing_sent_flag STRING,
  lob STRING,
  product_name STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_pricing_custom_eff_date`
(
  customer_id STRING,
  run_id STRING,
  inc_eff_dt DATE,
  dec_eff_dt DATE,
  insert_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_sfs_pricing`
(
  customer_id STRING,
  vcml_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  disc_rate STRING,
  awp_price NUMERIC,
  sfs_pricing NUMERIC,
  scaled_price NUMERIC,
  final_price NUMERIC
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_drug_lp_cust_approved`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  customer_id STRING,
  ds_timestamp TIMESTAMP,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_lp_cust_qc_check`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  termed_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  future_dated_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING,
  comments STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_pricing_type_1`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_medispan_conversion_pcd_prices`
(
  FAF_ID STRING,
  GPI STRING,
  BRAND_GENERIC STRING,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_1 NUMERIC,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_2 NUMERIC,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_3 NUMERIC,
  BENCHMARK_PRICE NUMERIC,
  GROSS_PRICE_YEAR_1 NUMERIC,
  GROSS_PRICE_YEAR_2 NUMERIC,
  GROSS_PRICE_YEAR_3 NUMERIC,
  load_timestamp TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_mactru_pricing_type_3`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_pricing_client_filter`
(
  run_id STRING,
  customer_id STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_drug_lp_cust_qc_check`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  termed_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  future_dated_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING,
  comments STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_all_process_gid`
(
  lob STRING,
  product STRING,
  process_name STRING,
  process_gid STRING,
  process_ts TIMESTAMP,
  process_status STRING,
  created_by STRING,
  updated_by STRING,
  updated_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_current_pricing_snapshot`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  ucl_seq_nbr NUMERIC,
  chg_pgm_nm STRING,
  chg_user_nm STRING,
  curr_ind STRING,
  ucl_brnd_unt_cost_amt NUMERIC,
  ucl_gnrc_unt_cost_amt NUMERIC,
  ucl_mac_apeal_cd STRING,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  ucl_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  valid_gppc STRING,
  load_date DATE
)
PARTITION BY load_date
CLUSTER BY mac_list_id
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.tru_cmk_unit_cost_lists_snapshot`
(
  DRUG_UNIT_COST_LIST_GID BIGNUMERIC,
  lvl1_acct_gid BIGNUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  UCL_SEQ_NBR NUMERIC,
  SRC_CHG_PGM_NM STRING,
  SRC_CHG_USER_NM STRING,
  curr_ind STRING,
  UCL_BRND_UNT_COST_AMT NUMERIC,
  UCL_GNRC_UNT_COST_AMT NUMERIC,
  UCL_MAC_APEAL_CD STRING,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  UCL_STUS_CD STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  rec_hist_gid STRING,
  drug_id STRING,
  valid_gppc STRING,
  gnrc_drug_pkg_cd STRING,
  load_date DATE
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_plan_finder_dates_calendar`
(
  plan_finder_cycle STRING,
  coding_deadline DATE,
  formulary_effective STRING,
  pcf_files_created DATE,
  hpms_submission_start DATE,
  hpms_submission_end DATE,
  medicare_gov_display_start DATE,
  medicare_gov_display_end DATE,
  calendar_year NUMERIC
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_lp_psot_qc_check`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  termed_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  future_dated_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING,
  comments STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_pricing_lp_cust`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  run_id STRING,
  process_gid STRING,
  medd_client_indicator STRING,
  created_text_file_name STRING,
  pricing_sent_flag STRING,
  lob STRING,
  product_name STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.landing_BER_OPT_CLIENT_PHARM_CLAIMS_STANDARD`
(
  Customer_Id STRING,
  Claim_ID STRING,
  Client_Name STRING,
  CLAIMNBR STRING,
  SEQNBR INT64,
  CARRIER_ID STRING,
  ACCOUNT_ID STRING,
  GROUP_ID STRING,
  Network STRING,
  Pharmacy_ID STRING,
  GPI STRING,
  NDCPKG STRING,
  NDC STRING,
  DOF DATE,
  Zero_Balance_Indicator STRING,
  GNRCIND STRING,
  MLOR_CD STRING,
  PSTCOPAY NUMERIC,
  FULLAWP NUMERIC,
  NORMING NUMERIC,
  UCAMT NUMERIC,
  PSTCOSTTYPE STRING,
  Quantity NUMERIC,
  DAYSSPLY INT64,
  Network_ID_from_Customer_Info STRING,
  Season_Grp_ID STRING,
  Client_Type STRING,
  Channel STRING,
  Rate NUMERIC,
  Measurement_Rate_Category STRING,
  Measurement_Clean STRING,
  Customer_Info_Source STRING,
  ORGNL_INGRD_COST NUMERIC,
  PSTFEE NUMERIC,
  PSTINGPD NUMERIC,
  SRX_DRUG_FLG STRING,
  MEDD_CLM_IND STRING,
  CLIENT_GUARANTEE STRING,
  CLIENT_EXCL_RULE_ID INT64,
  CLIENT_EXCL_REASON STRING,
  CLAIM_TYPE STRING,
  CLIENT_MAC_LIST STRING,
  APPINGPD NUMERIC,
  APPFEE NUMERIC,
  PHARMACY_RATE NUMERIC,
  CHAIN_CODE STRING,
  Reject_flag STRING,
  RECON_FLAG STRING,
  PHARMACY_GUARANTEE STRING,
  PHM_EXCL_REASON STRING,
  PHARMACY_MAC_LIST STRING,
  CHAIN_GROUP STRING,
  NCI STRING,
  MBR_APPLD_DEDTBL_AMT NUMERIC,
  MBR_COINS_AMT NUMERIC,
  MBR_FLAT_COPAY_AMT NUMERIC,
  MBR_ACCT_GID NUMERIC,
  INDVL_DEDTBL_AMT NUMERIC,
  INDVL_ACMLT_DEDTBL_PTD_AMT NUMERIC,
  FMLY_DEDTBL_AMT NUMERIC,
  FMLY_ACMLT_DEDTBL_PTD_AMT NUMERIC,
  PRFR_PHMCY_NTWRK_IND STRING,
  measurement_clean_std STRING,
  LVL1_ACCT_GID INT64,
  LVL3_ACCT_GID INT64,
  BASE_PLAN_ID STRING,
  COPAY_IND STRING,
  TIER_COPAY_AMT INT64,
  TIER_MIN_COPAY_AMT INT64,
  TIER_MAX_COPAY_AMT INT64,
  CSC_STEP_NBR INT64,
  TIER_COPAY_NBR STRING,
  COINS_IND STRING,
  MBR_APPLD_DEDTBL_BASIC_AMT INT64,
  CLNT_PRLGC_INGRD_COST_AMT INT64,
  PHARM_FULLAWP NUMERIC,
  MAX_COPAY NUMERIC,
  COINSURANCE NUMERIC,
  MAC_RECONCILIATION STRING,
  recon_metric STRING,
  target_ic_amt NUMERIC,
  nadac_unt_price_amt NUMERIC,
  wac_unt_price_amt NUMERIC,
  acc_unit_cost NUMERIC,
  target_pfee NUMERIC,
  disp_fee_var NUMERIC,
  ic_var NUMERIC,
  CLIENT_TARGET_DISP_FEE NUMERIC,
  PGM_TRK_FEE FLOAT64,
  RECON_PFEE_FLAG STRING,
  PGM_TRK_RATE NUMERIC
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_drugs_getting_termed_hist`
(
  vcml_id STRING,
  mac_exprn_dt STRING,
  drugs_expiring STRING,
  total_drugs STRING,
  percent_expiring STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_drug_lp_algo_qc_hist`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  termed_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  future_dated_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_lp_cust`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  run_id STRING,
  process_gid STRING,
  medd_client_indicator STRING,
  created_text_file_name STRING,
  pricing_sent_flag STRING,
  lob STRING,
  product_name STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_mactru_pricing_type_3_qc`
(
  customer_id STRING,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  eff_date DATE,
  exprn_dt DATE,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  rejection_reason STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_vcml_qc`
(
  mismatch_description STRING,
  base_mac_list_id STRING,
  vcml_id STRING,
  drug_gpi_description STRING,
  vcml_gpi STRING,
  vcml_gppc STRING,
  vcml_ndc STRING,
  base_gpi STRING,
  base_ndc STRING,
  vcml_eff_date STRING,
  vcml_exprn_dt STRING,
  base_exprn_dt STRING,
  vcml_ucl_brnd_unt_cost_amt STRING,
  vcml_ucl_gnrc_unt_cost_amt STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_medispan_conversion_client_pcd_info`
(
  FAF_ID STRING,
  New_GPI STRING,
  Old_GPI STRING,
  medispan_conv_dt DATE,
  one_yr_prior_cntrct_st_dt DATE,
  old_gpi_pcd_flag INT64,
  BRAND_GENERIC STRING,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_1 NUMERIC,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_2 NUMERIC,
  GUARANTEED_TRUECOST_NET_PRICE_YEAR_3 NUMERIC,
  BENCHMARK_PRICE NUMERIC,
  GROSS_PRICE_YEAR_1 NUMERIC,
  GROSS_PRICE_YEAR_2 NUMERIC,
  GROSS_PRICE_YEAR_3 NUMERIC
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_gpi_ndc_approved`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  customer_id STRING,
  ds_timestamp TIMESTAMP,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_type_3`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  run_id STRING,
  process_gid STRING,
  medd_client_indicator STRING,
  created_text_file_name STRING,
  pricing_sent_flag STRING,
  lob STRING,
  product_name STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_vcml_reference`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  vcml_id STRING,
  scale_factor NUMERIC,
  rec_effective_date DATE,
  rec_expiration_date DATE,
  reporting_gid NUMERIC,
  rec_curr_ind STRING,
  rec_add_user STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_user STRING,
  rec_chg_ts TIMESTAMP,
  unique_row_id NUMERIC,
  base_factor NUMERIC,
  vcml_reference_worktable_gid NUMERIC,
  floor_ind STRING,
  brand_generic_cd STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_qc_load_log`
(
  process_id STRING,
  process_nm STRING,
  process_start_time STRING,
  process_end_time STRING,
  status STRING,
  comments STRING,
  logfile_path STRING,
  load_dt STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_base_mac_lists`
(
  drug_mac_hist_gid NUMERIC,
  lvl1_acct_gid NUMERIC,
  prod_gid NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  mac_seq_nbr INT64,
  chg_pgm_nm STRING,
  chg_user_nm STRING,
  curr_ind STRING,
  mac_cost_amt NUMERIC,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  mac_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  rec_hist_gid NUMERIC,
  drug_id STRING,
  valid_gppc STRING,
  gnrc_drug_pkg_cd STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.rxclaim_file_suffix_process_dtlsv2`
(
  process_name STRING,
  start_index NUMERIC,
  end_index NUMERIC,
  chunk_size STRING,
  prefix STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_base_mac_lists_snapshot`
(
  drug_mac_hist_gid NUMERIC,
  lvl1_acct_gid NUMERIC,
  prod_gid NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  mac_seq_nbr INT64,
  chg_pgm_nm STRING,
  chg_user_nm STRING,
  curr_ind STRING,
  mac_cost_amt NUMERIC,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  mac_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  rec_hist_gid NUMERIC,
  drug_id STRING,
  valid_gppc STRING,
  gnrc_drug_pkg_cd STRING,
  load_date DATE
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_vcml_qc_hist`
(
  mismatch_description STRING,
  base_mac_list_id STRING,
  vcml_id STRING,
  drug_gpi_description STRING,
  vcml_gpi STRING,
  vcml_gppc STRING,
  vcml_ndc STRING,
  base_gpi STRING,
  base_ndc STRING,
  vcml_eff_date STRING,
  vcml_exprn_dt STRING,
  base_exprn_dt STRING,
  vcml_ucl_brnd_unt_cost_amt STRING,
  vcml_ucl_gnrc_unt_cost_amt STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_all_process_audit_log`
(
  process_gid STRING,
  process_name STRING,
  process_step STRING,
  start_time TIMESTAMP,
  end_time TIMESTAMP,
  status STRING,
  failed_reason STRING,
  logfile_path STRING,
  load_dt DATE
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_pricing_type_3`
(
  customer_id STRING,
  chnl_ind STRING,
  base_mac_list_id STRING,
  brnd_scale_factor NUMERIC,
  gnrc_scale_factor NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  base_brnd_unt_cost_amt NUMERIC,
  base_gnrc_unt_cost_amt NUMERIC,
  base_mac_eff_dt DATE,
  base_mac_exprn_dt DATE,
  vcml_brnd_unt_cost_amt NUMERIC,
  vcml_gnrc_unt_cost_amt NUMERIC,
  vcml_mac_eff_dt DATE,
  vcml_mac_exprn_dt DATE,
  floor_amt NUMERIC,
  cap_amt NUMERIC,
  floor_eff_dt DATE,
  floor_exprn_dt DATE,
  brnd_price_ovrd_amt NUMERIC,
  gnrc_price_ovrd_amt NUMERIC,
  price_ovrd_eff_dt DATE,
  price_ovrd_exprn_dt DATE,
  brnd_calc_amt NUMERIC,
  gnrc_calc_amt NUMERIC,
  mac_apeal_cd STRING,
  brnd_unt_cost_amt NUMERIC,
  gnrc_unt_cost_amt NUMERIC,
  brnd_price_category STRING,
  gnrc_price_category STRING,
  brnd_change_percent NUMERIC,
  gnrc_change_percent NUMERIC,
  final_mac_eff_dt DATE,
  final_mac_exprn_dt DATE,
  medd_client_indicator STRING,
  pricing_sent_flag STRING,
  run_id STRING,
  lob STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  created_text_file_name STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_speciality_gpi_ndc_list`
(
  prc_lvl STRING,
  value STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_cp_algo_qc_check`
(
  customer_id STRING,
  mac_list_id STRING,
  base_mac_list_id STRING,
  scale_factor NUMERIC,
  eff_date DATE,
  exprn_date DATE,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  pricing_qc_status STRING,
  multi_run_status STRING,
  overlap_run_status STRING,
  hard_locked_status STRING,
  excluded_status STRING,
  qc_failed_ind STRING,
  valid_record_ind STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_base_maint_pricing_hist`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  ucl_seq_nbr NUMERIC,
  chg_pgm_nm STRING,
  chg_user_nm STRING,
  curr_ind STRING,
  ucl_brnd_unt_cost_amt NUMERIC,
  ucl_gnrc_unt_cost_amt NUMERIC,
  ucl_mac_apeal_cd STRING,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  ucl_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  valid_gppc STRING,
  chg_desc STRING,
  process_ts TIMESTAMP,
  process_gid STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_gpi_ndc_pricing_raw`
(
  customer_id STRING,
  maclist STRING,
  gpi STRING,
  gppc STRING,
  drug_id STRING,
  brand_price STRING,
  generic_price STRING,
  current_brand_price STRING,
  current_generic_price STRING,
  eff_date STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_mac_price_override`
(
  Customer_ID STRING,
  VCML_ID STRING,
  MAC_GPI_CD STRING,
  MAC_GPPC_CD STRING,
  Drug_ID STRING,
  Price_Ovrd_CD STRING,
  Price_Ovrd_Amount NUMERIC,
  Price_Ovrd_Eff_DT DATE,
  Price_Ovrd_Exprn_DT DATE,
  Comments STRING,
  Rec_Curr_Ind STRING,
  Rec_Add_User STRING,
  Rec_Add_TS TIMESTAMP,
  Rec_Chg_User STRING,
  Rec_Chg_TS TIMESTAMP,
  Unique_GID NUMERIC,
  Price_Override_Source STRING,
  RxClaim_Eff_Dt DATE,
  PriceOvrd_Create_RxC_UploadFile_Ind STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_ger_drug_lp_cust_approved`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  customer_id STRING,
  ds_timestamp TIMESTAMP,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.price_reversal_rxclaim_export_stg`
(
  default_ STRING,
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
  macprc STRING,
  last STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_pricing_audit_report`
(
  customer_id STRING,
  medd_client_indicator STRING,
  mac_list_id STRING,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  total_records_received INT64,
  total_qc_failed INT64,
  total_future_dated_overlaps INT64,
  total_non_termed_records INT64,
  total_termed_records INT64,
  total_excluded INT64,
  total_records_sent_to_rxclaim INT64,
  brand_floors_used INT64,
  brand_cap_used INT64,
  brand_overrides_used INT64,
  brand_lower_bound_used INT64,
  brand_upper_bound_used INT64,
  brand_total_inc_records INT64,
  brand_tot_inc_0_to_10 INT64,
  brand_tot_inc_10_to_25 INT64,
  brand_tot_inc_25_to_100 INT64,
  brand_tot_inc_gt_100 INT64,
  brand_total_dec_records INT64,
  brand_tot_dec_0_to_10 INT64,
  brand_tot_dec_10_to_25 INT64,
  brand_tot_dec_25_to_100 INT64,
  brand_tot_dec_gt_100 INT64,
  brand_total_no_chg_records INT64,
  generic_floors_used INT64,
  generic_cap_used INT64,
  generic_overrides_used INT64,
  generic_lower_bound_used INT64,
  generic_upper_bound_used INT64,
  generic_total_inc_records INT64,
  generic_tot_inc_0_to_10 INT64,
  generic_tot_inc_10_to_25 INT64,
  generic_tot_inc_25_to_100 INT64,
  generic_tot_inc_gt_100 INT64,
  generic_total_dec_records INT64,
  generic_tot_dec_0_to_10 INT64,
  generic_tot_dec_10_to_25 INT64,
  generic_tot_dec_25_to_100 INT64,
  generic_tot_dec_gt_100 INT64,
  generic_total_no_chg_records INT64,
  inc_go_live_dt DATE,
  dec_go_live_dt DATE,
  no_chg_go_live_dt DATE,
  qc_status STRING,
  processed_status STRING,
  load_success STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_drug_base_maint_pricing`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  drug_id STRING,
  ucl_seq_nbr NUMERIC,
  chg_pgm_nm STRING,
  chg_user_nm STRING,
  curr_ind STRING,
  ucl_brnd_unt_cost_amt NUMERIC,
  ucl_gnrc_unt_cost_amt NUMERIC,
  ucl_mac_apeal_cd STRING,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  ucl_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  valid_gppc STRING,
  chg_desc STRING
)
CLUSTER BY mac_list_id
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_lp_cust_approved`
(
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  drug_id STRING,
  eff_date DATE,
  exprn_date DATE,
  brnd_macprc NUMERIC,
  gnrc_macprc NUMERIC,
  brnd_currentmac NUMERIC,
  gnrc_currentmac NUMERIC,
  customer_id STRING,
  ds_timestamp TIMESTAMP,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_overrides_rejects_hist`
(
  Customer_ID STRING,
  VCML_ID STRING,
  MAC_GPI_CD STRING,
  MAC_GPPC_CD STRING,
  Drug_ID STRING,
  Price_Ovrd_CD STRING,
  Price_Ovrd_Amount FLOAT64,
  Price_Ovrd_Eff_DT DATE,
  Price_Ovrd_Exprn_DT DATE,
  Comments STRING,
  Unique_GID FLOAT64,
  Rej_Res STRING,
  source STRING,
  process_ts TIMESTAMP
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_drug_prices`
(
  gpi_cd STRING,
  drug_id STRING,
  brnd_gnrc_cd STRING,
  nadac_price FLOAT64,
  wac_price FLOAT64,
  awp_price FLOAT64
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_mac_appeal_pricing`
(
  customer_id STRING,
  clname STRING,
  carrier STRING,
  account STRING,
  grp STRING,
  drug_brnd_nm STRING,
  drug_ID STRING,
  ncpdp STRING,
  clm_nbr STRING,
  ndc11 STRING,
  days_supply NUMERIC,
  fill_Dt DATE,
  evnt_dt DATE,
  clm_stus_cd STRING,
  awp NUMERIC,
  gpi_cd STRING,
  post_mac NUMERIC,
  pre_mac NUMERIC,
  post_qty NUMERIC,
  pre_qty NUMERIC,
  PHMCY_CHRG_BASIS_QLFR_CD STRING,
  ORIG_PHMCY_PRC_SRC_CD STRING,
  MAC_APPEAL STRING,
  CLM_ADJ_IND STRING,
  carrier_nm STRING,
  group_nm STRING,
  phmcy_nm STRING,
  delta NUMERIC,
  reimbursement_incr NUMERIC,
  load_date DATE
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_cp_new_factors_approved`
(
  customer_id STRING,
  mac_list_id STRING,
  base_mac_list_id STRING,
  scale_factor NUMERIC,
  eff_date DATE,
  exprn_date DATE,
  ds_timestamp TIMESTAMP,
  run_id STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_pricing_audit_report`
(
  customer_id STRING,
  medd_client_indicator STRING,
  mac_list_id STRING,
  run_id STRING,
  product_name STRING,
  process_gid STRING,
  process_name STRING,
  process_ts TIMESTAMP,
  total_records_received INT64,
  total_qc_failed INT64,
  total_future_dated_overlaps INT64,
  total_non_termed_records INT64,
  total_termed_records INT64,
  total_excluded INT64,
  total_records_sent_to_rxclaim INT64,
  brand_floors_used INT64,
  brand_cap_used INT64,
  brand_overrides_used INT64,
  brand_lower_bound_used INT64,
  brand_upper_bound_used INT64,
  brand_total_inc_records INT64,
  brand_tot_inc_0_to_10 INT64,
  brand_tot_inc_10_to_25 INT64,
  brand_tot_inc_25_to_100 INT64,
  brand_tot_inc_gt_100 INT64,
  brand_total_dec_records INT64,
  brand_tot_dec_0_to_10 INT64,
  brand_tot_dec_10_to_25 INT64,
  brand_tot_dec_25_to_100 INT64,
  brand_tot_dec_gt_100 INT64,
  brand_total_no_chg_records INT64,
  generic_floors_used INT64,
  generic_cap_used INT64,
  generic_overrides_used INT64,
  generic_lower_bound_used INT64,
  generic_upper_bound_used INT64,
  generic_total_inc_records INT64,
  generic_tot_inc_0_to_10 INT64,
  generic_tot_inc_10_to_25 INT64,
  generic_tot_inc_25_to_100 INT64,
  generic_tot_inc_gt_100 INT64,
  generic_total_dec_records INT64,
  generic_tot_dec_0_to_10 INT64,
  generic_tot_dec_10_to_25 INT64,
  generic_tot_dec_25_to_100 INT64,
  generic_tot_dec_gt_100 INT64,
  generic_total_no_chg_records INT64,
  inc_go_live_dt DATE,
  dec_go_live_dt DATE,
  no_chg_go_live_dt DATE,
  qc_status STRING,
  processed_status STRING,
  pricing_type STRING,
  brand_pcd_used_count INT64,
  brand_nadac_used_count INT64,
  brand_wac_used_count INT64,
  brand_awp_used_count INT64,
  brand_base_used_count INT64,
  generic_pcd_used_count INT64,
  generic_nadac_used_count INT64,
  generic_wac_used_count INT64,
  generic_awp_used_count INT64,
  generic_base_used_count INT64,
  load_success STRING
)
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_specialty_overrides_ndc`
(
  drug_id STRING
)
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);
CREATE OR REPLACE TABLE `anbc-dev.fdl_gdp_ae_ent_enr_dev.GER_OPT_BASE_MAC_LISTS_HIST`
(
  drug_mac_hist_gid NUMERIC,
  lvl1_acct_gid NUMERIC,
  prod_gid NUMERIC,
  mac_list_id STRING,
  mac_gpi_cd STRING,
  mac_gppc_cd STRING,
  mac_ndc_lblr_id STRING,
  mac_ndc_prod_cd STRING,
  mac_ndc_pkg_cd STRING,
  mac_seq_nbr INT64,
  chg_pgm_nm STRING,
  chg_user_nm STRING,
  curr_ind STRING,
  mac_cost_amt NUMERIC,
  mac_eff_dt DATE,
  mac_exprn_dt DATE,
  mac_stus_cd STRING,
  rec_add_ts TIMESTAMP,
  rec_chg_ts TIMESTAMP,
  src_add_dt DATE,
  src_chg_ts TIMESTAMP,
  rec_hist_gid NUMERIC,
  drug_id STRING,
  valid_gppc STRING,
  gnrc_drug_pkg_cd STRING,
  split_by_dt DATE,
  LOAD_DATE DATE
)
PARTITION BY LOAD_DATE
OPTIONS(
  labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null
);









CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_tru_pcd_drug_prices`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS with gpi_list
as
(
  select 
  FAF_ID
  , GPI
  , BRAND_GENERIC
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_1
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_2
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_3
  , BENCHMARK_PRICE
  , GROSS_PRICE_YEAR_1
  , GROSS_PRICE_YEAR_2
  , GROSS_PRICE_YEAR_3 
  , 1 as medispan_mapped_gpi
  from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_medispan_conversion_pcd_prices

  union all

  select 
  FAF_ID
  , GPI
  , BRAND_GENERIC
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_1
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_2
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_3
  , BENCHMARK_PRICE
  , GROSS_PRICE_YEAR_1
  , GROSS_PRICE_YEAR_2
  , GROSS_PRICE_YEAR_3 
  , 0 as medispan_mapped_gpi
  from `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_truecost_gpi_14_drug_list`  
)
select
customer_id
,client_name
,faf_id
,client_type
,CONTRACT_START
,CONTRACT_END
,reinvested_rebates
,gpi
,PRICING_YEAR
,pcd_amt_brnd
,adjusted_pcd_amt_brnd
,case when pcd_amt_brnd is not null then pcd_category end as pcd_brnd_category
,pcd_amt_gnrc
,case when pcd_amt_gnrc is not null then pcd_category end as pcd_gnrc_category
,medispan_mapped_gpi
from
(
SELECT DISTINCT
  cust.customer_id,
  cust.client_name,
  cust.faf_id,
  cust.client_type,
  cust.reinvested_rebates,
  cust.CONTRACT_START,
  cust.CONTRACT_END,
  PRICING_YEAR,
  PRICING_START_DT,
  PRICING_END_DT,
  gpi_list.gpi,
  case when upper(gpi_list.brand_generic) = 'B' then 'brnd'
    when upper(gpi_list.brand_generic) = 'G' then 'gnrc'
    else 'UNKNOWN' end as brand_generic,
  case 
    when cust.reinvested_rebates = 'Y' then 
      case 
        when PRICING_YEAR = '1' then  gpi_list.guaranteed_truecost_net_price_year_1
        when PRICING_YEAR = '2' then  gpi_list.guaranteed_truecost_net_price_year_2
        when PRICING_YEAR = '3' then  gpi_list.guaranteed_truecost_net_price_year_3 end
    else 
      case
        when PRICING_YEAR = '1' then  gpi_list.gross_price_year_1 
        when PRICING_YEAR = '2' then  gpi_list.gross_price_year_2 
        when PRICING_YEAR = '3' then  gpi_list.gross_price_year_3 end 
    end as pcd_amt,
    case 
    when cust.reinvested_rebates = 'Y' then 
      case 
        when PRICING_YEAR = '1' then  adjusted_gpi_list.guaranteed_truecost_net_price_year_1
        when PRICING_YEAR = '2' then  adjusted_gpi_list.guaranteed_truecost_net_price_year_2
        when PRICING_YEAR = '3' then  adjusted_gpi_list.guaranteed_truecost_net_price_year_3 end
    else 
       NULL
    end as adjusted_pcd_amt,
  case when cust.reinvested_rebates = 'Y' then 'Net' else 'Gross' end as pcd_category,
  gpi_list.medispan_mapped_gpi
FROM
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_truecost_client_info` cust
JOIN
 gpi_list
ON
 gpi_list.faf_id = cust.faf_id
left join `anbc-dev.fdl_gdp_ae_ent_enr_dev.adjusted_brnd_pcd_drug_prices` adjusted_gpi_list
on adjusted_gpi_list.faf_id = cust.faf_id and adjusted_gpi_list.GPI14 = gpi_list.GPI and gpi_list.brand_generic='B'
WHERE
  cust.faf_status = 'Implemented'
  AND current_date() between PRICING_START_DT and PRICING_END_DT
  AND current_date() between CONTRACT_START and CONTRACT_END
) pivot(sum(pcd_amt) as pcd_amt,sum(adjusted_pcd_amt) as adjusted_pcd_amt for brand_generic in ('brnd', 'gnrc'));


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.pm_cnp_client_run_specific_info`
AS select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.pm_cnp_client_run_specific_info;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_irx_medd_egwp_plan_finder_dates`
AS SELECT
  medd_egwp.*,
  CASE 
    WHEN medd_egwp.mpf = 'Y' THEN
      CASE 
        WHEN mpf_dates.medicare_gov_display_start IS NULL THEN CURRENT_DATE() + 2
        ELSE mpf_dates.medicare_gov_display_start
      END
    ELSE CURRENT_DATE() + 2
  END AS medicare_gov_display_start
FROM (
  SELECT DISTINCT
    customer_id,
    mpf,
    CASE 
      WHEN CURRENT_DATE() > '2025-11-29' AND mpf = 'Y' THEN MAX(calendar_year)
      ELSE MIN(calendar_year)
    END AS year
  FROM
    anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_irx_medd_egwp_client_list
  WHERE
    calendar_year >= EXTRACT(year FROM CURRENT_DATE()) 
  GROUP BY ALL
) medd_egwp
LEFT JOIN (
  SELECT
    *
  FROM (
    SELECT
      a.*,
      ROW_NUMBER() OVER (PARTITION BY calendar_year ORDER BY coding_deadline) AS earliest_deadline
    FROM
      anbc-dev.fdl_gdp_ae_ent_enrv_dev.prc_irx_plan_finder_dates_calendar a
    WHERE
      coding_deadline >= CURRENT_DATE()
  )
  WHERE
    earliest_deadline = 1
) mpf_dates
ON
  medd_egwp.year = CAST(mpf_dates.calendar_year AS INT);
  
  
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_irx_ger_opt_base_mac_lists`
AS select * from anbc-prod.fdl_ent_cnfv_prod.gms_irx_ger_opt_base_mac_lists;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_tru_customer_ids`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
    customer_id
FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference`
WHERE rec_curr_ind = 'Y'
    AND (vcml_id LIKE 'TRU%' OR base_mac_list_id LIKE 'MACTRU%')
GROUP BY customer_id;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.NATIONAL_DRUG_CODE_LOOKUP_VIEW`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from edp-prod-storage.edp_ent_core_cnfv.NATIONAL_DRUG_CODE_LOOKUP_VIEW;





CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_gms_ger_opt_base_mac_lists`
AS select * from anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_base_mac_lists;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_gpi_desc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from `edp-prod-pbmstorage.edp_pbm_core_cnsv.V_GPI_DESC`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_irx_ger_opt_client_pharm_claims_standard`
OPTIONS(
  labels=[(""owner"", ""aravind_channa_cvs_health"")]
)
AS select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_irx_ger_opt_client_pharm_claims_standard;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_drug_denorm`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT * FROM `edp-prod-pbmstorage.edp_pbm_core_cnsv.V_DRUG_DENORM`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ger_drug_override_pricing`
AS select * from anbc-dev.fdl_gdp_ae_ent_enrv_dev.prc_cmk_drug_override_pricing;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_irx_ger_drug_override_pricing`
AS select ovrd_lvl, customer_id, vcml_id, mac_gpi_cd, mac_gppc_cd, drug_id, ovrd_cost_amt, price_ovrd_cd, price_ovrd_amount as price_ovrd_amt, price_ovrd_eff_dt, price_ovrd_exprn_dt, base_mac_list_id, base_cost_amt, base_eff_dt, base_exprn_dt, vcml_scale_factor, rec_add_user, rec_add_ts, rec_chg_user, rec_chg_ts, price_override_source, rxclaim_eff_dt, priceovrd_create_rxc_uploadfile_ind from anbc-prod.fdl_ent_cnfv_prod.gms_irx_ger_opt_vw_price_override_merge;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_irx_lp_psot_pm_run_review_status`
AS SELECT * FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_irx_lp_psot_pm_run_review_status`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_lp_price_recomendations_custom_ucl`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from pbm-mac-lp-prod-ai.ds_production_lp.LP_Price_Recomendations_UCL_Custom;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_irx_medd_egwp_client_list`
AS SELECT
  customer_id,
  client_name,
  algorithm,
  medd_egwp,
  owner,
  mpf,
  rec_curr_ind,
  rec_add_user,
  rec_add_ts,
  rec_chg_user,
  rec_chg_ts,
  year as calendar_year
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_medd_egwp_client_list`;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.CP_PRICE_BOUNDS`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from pbm-mac-lp-prod-ai.ds_production_lp.CP_PRICE_BOUNDS;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_tru_mac_drug_override_pricing`
AS select ovrd_lvl, customer_id, vcml_id, mac_gpi_cd, mac_gppc_cd, drug_id, ovrd_cost_amt, price_ovrd_cd, gnrc_price_ovrd_amt as price_ovrd_amt, price_ovrd_eff_dt, price_ovrd_exprn_dt, base_mac_list_id, base_cost_amt, base_eff_dt, base_exprn_dt, vcml_scale_factor, rec_add_user, rec_add_ts, rec_chg_user, rec_chg_ts, price_override_source, rxclaim_eff_dt, priceovrd_create_rxc_uploadfile_ind 
from `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_tru_drug_override_pricing`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_tru_pcd_drug_prices_custom`
AS with gpi_list
as
(
  select 
  FAF_ID
  , GPI
  , BRAND_GENERIC
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_1
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_2
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_3
  , BENCHMARK_PRICE
  , GROSS_PRICE_YEAR_1
  , GROSS_PRICE_YEAR_2
  , GROSS_PRICE_YEAR_3 
  , 1 as medispan_mapped_gpi
  from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_medispan_conversion_pcd_prices_custom`

  union all

  select 
  FAF_ID
  , GPI
  , BRAND_GENERIC
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_1
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_2
  , GUARANTEED_TRUECOST_NET_PRICE_YEAR_3
  , BENCHMARK_PRICE
  , GROSS_PRICE_YEAR_1
  , GROSS_PRICE_YEAR_2
  , GROSS_PRICE_YEAR_3 
  , 0 as medispan_mapped_gpi
  from `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_truecost_gpi_14_drug_list_ws`  
)
select
customer_id
,client_name
,faf_id
,client_type
,CONTRACT_START
,CONTRACT_END
,reinvested_rebates
,gpi
,PRICING_YEAR
,pcd_amt_brnd
,adjusted_pcd_amt_brnd
,case when pcd_amt_brnd is not null then pcd_category end as pcd_brnd_category
,pcd_amt_gnrc
,case when pcd_amt_gnrc is not null then pcd_category end as pcd_gnrc_category
,medispan_mapped_gpi
from
(
SELECT DISTINCT
  cust.customer_id,
  cust.client_name,
  cust.faf_id,
  cust.client_type,
  cust.reinvested_rebates,
  cust.CONTRACT_START,
  cust.CONTRACT_END,
  PRICING_YEAR,
  PRICING_START_DT,
  PRICING_END_DT,
  gpi_list.gpi,
  case when upper(gpi_list.brand_generic) = 'B' then 'brnd'
    when upper(gpi_list.brand_generic) = 'G' then 'gnrc'
    else 'UNKNOWN' end as brand_generic,
  case 
    when cust.reinvested_rebates = 'Y' then 
      case 
        when PRICING_YEAR = '1' then  gpi_list.guaranteed_truecost_net_price_year_1
        when PRICING_YEAR = '2' then  gpi_list.guaranteed_truecost_net_price_year_2
        when PRICING_YEAR = '3' then  gpi_list.guaranteed_truecost_net_price_year_3 end
    else 
      case
        when PRICING_YEAR = '1' then  gpi_list.gross_price_year_1 
        when PRICING_YEAR = '2' then  gpi_list.gross_price_year_2 
        when PRICING_YEAR = '3' then  gpi_list.gross_price_year_3 end 
    end as pcd_amt,
    case 
    when cust.reinvested_rebates = 'Y' then 
      case 
        when PRICING_YEAR = '1' then  adjusted_gpi_list.guaranteed_truecost_net_price_year_1
        when PRICING_YEAR = '2' then  adjusted_gpi_list.guaranteed_truecost_net_price_year_2
        when PRICING_YEAR = '3' then  adjusted_gpi_list.guaranteed_truecost_net_price_year_3 end
    else 
       NULL
    end as adjusted_pcd_amt,
  case when cust.reinvested_rebates = 'Y' then 'Net' else 'Gross' end as pcd_category,
  gpi_list.medispan_mapped_gpi
FROM
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_gms_truecost_client_info_custom` cust
JOIN
 gpi_list
ON
 gpi_list.faf_id = cust.faf_id
left join `anbc-dev.fdl_gdp_ae_ent_enr_dev.adjusted_brnd_pcd_drug_prices` adjusted_gpi_list
on adjusted_gpi_list.faf_id = cust.faf_id and adjusted_gpi_list.GPI14 = gpi_list.GPI and gpi_list.brand_generic='B'
WHERE
  cust.faf_status = 'Implemented'
  AND date(2026,1,1) between PRICING_START_DT and PRICING_END_DT
  AND date(2026,1,1) between CONTRACT_START and CONTRACT_END
) pivot(sum(pcd_amt) as pcd_amt,sum(adjusted_pcd_amt) as adjusted_pcd_amt for brand_generic in ('brnd', 'gnrc'));


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ucl_drug_pricing_lp_cust_ucl_prices_rxc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
  '*DEFAULT' AS default_column
  , ' ' AS filler
  , RPAD(prc.mac_list_id, 10, ' ') AS maclist
  , prc.mac_gpi_cd AS gpi
  , prc.mac_gppc_cd AS gppc
  , prc.mac_ndc_lblr_id AS ndclabel
  , prc.mac_ndc_prod_cd AS ndcprod
  , prc.mac_ndc_pkg_cd AS ndcpkg
  , ' ' AS status
  , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
  , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.brnd_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS brnd_macprc
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS gnrc_macprc
  , prc.mac_apeal_cd AS mac_apeal
  , CHR(13) AS last
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_pricing_lp_cust` prc
WHERE
  prc.mac_list_id NOT LIKE 'MAC%'
  AND prc.pricing_sent_flag = 'Y'
  AND DATE(prc.process_ts) = CURRENT_DATE()
ORDER BY mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id, mac_ndc_prod_cd, mac_ndc_pkg_cd, final_mac_eff_dt;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_spclt_srxfee_fnl_full`
AS select * from anbc-pss-prod.fdm_enrv_pss_prod.v_spclt_srxfee_fnl_full;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ucl_drug_pricing_lp_cust_mac_prices_rxc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
  '*DEFAULT' AS default_column,
  RPAD(' ',1,' ') AS filler,
  RPAD(prc.mac_list_id, 10, ' ') AS maclist,
  RPAD(prc.mac_gpi_cd,14,' ') AS gpi,
  RPAD(prc.mac_gppc_cd,8,' ') AS gppc,
  RPAD(prc.mac_ndc_lblr_id,5,' ') AS ndc_label,
  RPAD(prc.mac_ndc_prod_cd,4,' ') AS ndcprod,
  RPAD(prc.mac_ndc_pkg_cd,2,' ') AS ndcpkg,
  RPAD(' ',1,' ') AS status
  , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
  , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
  , LPAD(LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0'),13, ' ') AS macprc
  , NULL AS last
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_pricing_lp_cust` prc
WHERE
  prc.mac_list_id LIKE 'MAC%'
  AND prc.pricing_sent_flag = 'Y'
  AND DATE(prc.process_ts) = CURRENT_DATE()
ORDER BY mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id, mac_ndc_prod_cd, mac_ndc_pkg_cd, final_mac_eff_dt;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.prc_cmk_plan_finder_dates_calendar`
OPTIONS(
  labels=[(""owner"", ""nagaraj_pethe_cvs_health""), (""data_owner_tenancy_name"", ""gms""), (""costcenter"", ""295301"")]
)
AS select 
  plan_finder_cycle,
  coding_deadline,
  formulary_effective,
  pcf_files_created,
  hpms_submission_start,
  hpms_submission_end,
  medicare_gov_display_start,
  medicare_gov_display_end,
  cast(calender_year as numeric) as calendar_year
from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_plan_finder_dates_calendar`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ucl_drug_pricing_mac_maintenance_rxc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select
RPAD(default_column,8,' ') AS default_
,RPAD(filler,1,' ') AS filler
,RPAD(maclist,10,' ') AS maclist
,RPAD(gpi,14,' ') AS gpi
,RPAD(gppc,8,' ') AS gppc
,RPAD(NDCLABEL,5,' ') AS ndc_label
,RPAD(ndcprod,4,' ') AS ndcprod
,RPAD(ndcpkg,2,' ') AS ndcpkg
,RPAD(STATUS,1,' ') AS status
,RPAD(FROMDT,7,' ') AS fromdt
,RPAD(THRUDT,7,' ') AS thrudt
,RPAD(brnd_macprc,13,' ') AS brnd_macprc
,RPAD(gnrc_macprc,13,' ') as gnrc_macprc
,RPAD(MAC_APEAL,1,' ') AS mac_apeal,
NULL AS LAST
From  (
select
'*DEFAULT' AS DEFAULT_COLUMN
, ' ' AS FILLER
, prc.mac_list_id as maclist
, prc.mac_gpi_cd as GPI
, prc.mac_gppc_cd as GPPC
, prc.mac_ndc_lblr_id as NDCLABEL
, prc.mac_ndc_prod_cd as NDCPROD
, prc.mac_ndc_pkg_cd as NDCPKG
-- , case when mac_exprn_dt < mac_eff_dt then 'I' else ' ' end AS STATUS
,' ' AS STATUS
,'1' || cast(final_mac_eff_dt as string format 'YYMMDD') AS FROMDT
,'1' || cast(final_mac_exprn_dt as string format 'YYMMDD') AS THRUDT
,LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.brnd_unt_cost_amt AS float64),4) AS numeric))AS string),'.',''),13,'0') AS BRND_MACPRC
,LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS numeric))AS string),'.',''),13,'0') AS GNRC_MACPRC
,prc.mac_apeal_cd AS MAC_APEAL, CHR(13) AS LAST
FROM
`anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_pricing_mac_maintenance` prc
where extract(date from process_ts AT TIME ZONE 'America/Chicago') = current_date()

)
ORDER BY MACLIST, GPI, GPPC, NDC_LABEL, NDCPROD, NDCPKG, FROMDT;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ger_drug_pricing_lp_psot_rxc`
AS SELECT
  '*DEFAULT' AS default_column
  , ' ' AS filler
  , RPAD(prc.mac_list_id, 10, ' ') AS maclist
  , prc.mac_gpi_cd AS gpi
  , prc.mac_gppc_cd AS gppc
  , prc.mac_ndc_lblr_id AS ndclabel
  , prc.mac_ndc_prod_cd AS ndcprod
  , prc.mac_ndc_pkg_cd AS ndcpkg
  , ' ' AS status
  , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
  , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS macprc
  , CHR(13) AS last
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_lp_psot` prc
WHERE
  prc.pricing_sent_flag = 'Y' and (prc.run_id like 'LP%' or prc.run_id like 'ALP%' or prc.run_id like 'SPLP%');
  
  
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_hard_locked_clients`
AS select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_hard_locked_clients;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_nwa_drug_prices_agg`
AS select
coalesce(bp.gpi_cd, gp.gpi_cd) as gpi_cd
,coalesce(bp.drug_id, gp.drug_id) as drug_id
,bp.gms_drug_price as brnd_nwa_price
,bp.gms_drug_price_type as brnd_nwa_price_type
,gp.gms_drug_price as gnrc_nwa_price
,gp.gms_drug_price_type as gnrc_nwa_price_type
from
(select * from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_all_nwa_drug_prices` 
where BRND_GNRC_CD = 'BRND') bp
full outer join 
(select * from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_all_nwa_drug_prices` 
where BRND_GNRC_CD = 'GNRC') gp
on bp.gpi_cd = gp.gpi_cd
and bp.drug_id = gp.drug_id
group by all
order by gpi_cd,drug_id;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ger_drug_pricing_type_3_rxc`
AS SELECT
  '*DEFAULT' AS default_column
  , ' ' AS filler
  , RPAD(prc.mac_list_id, 10, ' ') AS maclist
  , prc.mac_gpi_cd AS gpi
  , prc.mac_gppc_cd AS gppc
  , prc.mac_ndc_lblr_id AS ndclabel
  , prc.mac_ndc_prod_cd AS ndcprod
  , prc.mac_ndc_pkg_cd AS ndcpkg
  , ' ' AS status
  , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
  , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS macprc
  , CHR(13) AS last
FROM anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_type_3 prc
WHERE
  prc.pricing_sent_flag = 'Y';
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.ws_cmk_override_pricing`
AS select * from anbc-dev.fdl_gdp_ae_ent_enrv_dev.prc_cmk_drug_override_pricing
where '2026-01-01' between price_ovrd_eff_dt and price_ovrd_exprn_dt;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_maclist_with_less_drugs_entry_logic`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
  mac.MAC_LIST_ID,
  CAST(COUNT(mac.DRUG_ID) AS string) AS DRUG_ID_COUNT, current_datetime() as insert_datetime
FROM
  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists` mac
JOIN
  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_vcml_reference`  ref
ON
  ref.VCML_ID = mac.MAC_LIST_ID
WHERE
  mac.CURR_IND IN ('Y')
  AND ref.vcml_id LIKE 'TRU%'
  AND ref.Rec_Effective_Date <> Current_Date
  AND ref.Rec_Curr_Ind IN ('Y')
  AND mac.UCL_STUS_CD IN ('A')
  AND mac.MAC_EXPRN_DT = '2039-12-31'
GROUP BY
  mac.MAC_LIST_ID
HAVING
  COUNT(mac.DRUG_ID) < 10.0
UNION DISTINCT
SELECT
  mac.MAC_LIST_ID,
  CAST(COUNT(mac.DRUG_ID) AS string) AS DRUG_ID_COUNT, current_datetime() as insert_datetime
FROM
  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists` mac
JOIN
  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_vcml_reference`  ref
ON
  ref.Base_MAC_List_ID = mac.MAC_LIST_ID
WHERE
  mac.CURR_IND IN ('Y')
  AND ref.vcml_id LIKE 'TRU%'
  AND ref.Rec_Effective_Date <> Current_Date
  AND ref.Rec_Curr_Ind IN ('Y')
  AND mac.UCL_STUS_CD IN ('A')
  AND mac.MAC_EXPRN_DT = '2039-12-31'
GROUP BY
  mac.MAC_LIST_ID
HAVING
  COUNT(mac.DRUG_ID) < 10.0;
  
  
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ucl_mac_lists`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT DISTINCT vcml_id AS mac_list_id, 'VCML' as mac_type
FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference`
WHERE customer_id IN (
    SELECT DISTINCT customer_id
FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference`
WHERE base_mac_list_id like '%UCL%' or vcml_id like 'UCL%'
) and rec_curr_ind='Y'
UNION ALL
SELECT DISTINCT base_mac_list_id AS mac_list_id, 'BASE' as mac_type
FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference`
WHERE customer_id IN (
    SELECT DISTINCT customer_id
FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference`
WHERE base_mac_list_id like '%UCL%' or vcml_id like 'UCL%'
) and rec_curr_ind='Y'
union all 
select ""UCL100"" as mac_list_id, 'BASE' as mac_type
union all 
select ""MACUCL100"" as mac_list_id, 'BASE' as mac_type;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_irx_drug_floor_pricing`
AS select vcml_id, mac_gpi_cd, mac_gppc_cd, drug_id, cap_price as cap_amt, floor_price as floor_amt, rec_effective_date, rec_expiration_date, rec_curr_ind, rec_add_user, rec_add_ts, rec_chg_user, rec_chg_ts, unique_row_id from anbc-prod.fdl_ent_cnfv_prod.gms_irx_ger_opt_vw_price_recommendation_reference_merge;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.prc_cmk_drug_floor_pricing`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select vcml_id, mac_gpi_cd, mac_gppc_cd, drug_id, cap_price as cap_amt, floor_price as floor_amt, rec_effective_date, rec_expiration_date, rec_curr_ind, rec_add_user, rec_add_ts, rec_chg_user, rec_chg_ts, unique_row_id 
from anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_vw_price_recommendation_reference_merge;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_vcml_base_drugcount_entry_logic`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
    c.Customer_id,
    c.VCML_ID AS VCML_ID,
    c.rec_effective_date AS VCML_EFF_DT,
    c.VCML_Drugs AS VCML_Drugs,
    c.Base_MAC_List_ID,
    d.MAC_Drugs AS Base_Drugs,
    c.VCML_Drugs-d.MAC_Drugs AS Delta,
    CAST(CAST (((c.vcml_drugs-d.mac_drugs)/d.MAC_Drugs) * 100 AS STRING FORMAT ('09999.99999') ) AS FLOAT64) AS Percent_Delta
  FROM (
    SELECT
      b.Customer_ID,
      a.mac_list_id AS VCML_ID,
      b.rec_effective_date,
      b.Base_MAC_List_ID,
      Count (*) AS VCML_Drugs
    FROM
        `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists`  a
    JOIN
     `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_vcml_reference`  b
    ON
      a.MAC_LIST_ID = b.VCML_ID
    WHERE
      b.rec_curr_ind = 'Y'
      AND b.vcml_id LIKE 'TRU%'
      AND a.mac_exprn_dt = '2039-12-31'
    GROUP BY
      b.Customer_id,
      a.MAC_LIST_ID,
      b.rec_effective_date,
      b.Base_MAC_List_ID ) c
  JOIN (
    SELECT
      mac_list_id,
      Count (*) AS MAC_Drugs
    FROM
        `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists` 
    WHERE
      CURR_IND = 'Y'
      AND MAC_EXPRN_DT = '2039-12-31'
      AND SRC_ADD_DT <> CURRENT_DATE -1
    GROUP BY
      mac_list_id ) d
  ON
    c.base_mac_list_id = d.mac_list_id
  WHERE
    c.rec_effective_date <> Current_Date
    AND c.VCML_Drugs >10;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_tru_mac_lists`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT DISTINCT vcml_id AS mac_list_id, 'VCML' as mac_type
FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference`
WHERE customer_id IN (
    SELECT DISTINCT customer_id
FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference`
WHERE base_mac_list_id like '%TRU%' or vcml_id like 'TRU%'
) and rec_curr_ind='Y'
UNION distinct
SELECT DISTINCT base_mac_list_id AS mac_list_id, 'BASE' as mac_type
FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference`
WHERE customer_id IN (
    SELECT DISTINCT customer_id
FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference`
WHERE base_mac_list_id like '%TRU%' or vcml_id like 'TRU%'
) and rec_curr_ind='Y'
union distinct
select
'MACTRU252' as mac_list_id
,'BASE' as mac_type;



CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_spclt_drug_hist`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from anbc-pss-prod.fdm_cnfv_pss_prod.v_spclt_drug_hist;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ger_drug_pricing_lp_cust_rxc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
DISTINCT
  '*DEFAULT' AS default_column,
  RPAD(' ',1,' ') AS filler,
  RPAD(prc.mac_list_id, 10, ' ') AS maclist,
  RPAD(prc.mac_gpi_cd,14,' ') AS gpi,
  RPAD(prc.mac_gppc_cd,8,' ') AS gppc,
  RPAD(prc.mac_ndc_lblr_id,5,' ') AS ndclabel,
  RPAD(prc.mac_ndc_prod_cd,4,' ') AS ndcprod,
  RPAD(prc.mac_ndc_pkg_cd,2,' ') AS ndcpkg,
  RPAD(' ',1,' ') AS status
  , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
  , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
  , LPAD(LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0'),13, ' ') AS macprc
  , NULL AS last
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_lp_cust` prc
where pricing_sent_flag = 'Y';


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_pm_run_review_status_ucl_custom`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from pbm-mac-lp-prod-ai.pricing_management.pm_run_review_status_UCL_custom;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ger_drug_pricing_gpi_ndc_rxc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
  '*DEFAULT' AS default_column,
  RPAD(' ',1,' ') AS filler,
  RPAD(prc.mac_list_id, 10, ' ') AS maclist,
  RPAD(prc.mac_gpi_cd,14,' ') AS gpi,
  RPAD(prc.mac_gppc_cd,8,' ') AS gppc,
  RPAD(prc.mac_ndc_lblr_id,5,' ') AS ndclabel,
  RPAD(prc.mac_ndc_prod_cd,4,' ') AS ndcprod,
  RPAD(prc.mac_ndc_pkg_cd,2,' ') AS ndcpkg,
  RPAD(' ',1,' ') AS status
  , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
  , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
  , LPAD(LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0'),13, ' ') AS macprc
  , NULL AS last
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_gpi_ndc` prc;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_agnt_iq_appls_main_stg`
AS select *
from `anbc-dev.fdl_gdp_ae_ent_enr_dev.agnt_iq_appls_stg` as b
qualify row_number() over (partition by appeal_id, claim_number order by claim_seq_number) = 1;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_maclist_wrong_db_entry_logic`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
    DISTINCT mac.Mac_List_Id AS Mac_List_Id,
    CASE
      WHEN ( LENGTH(mac.Mac_List_Id) >8 AND (mac.Mac_List_Id LIKE 'MAC6%' OR mac.Mac_List_Id LIKE 'MAC7%' OR mac.Mac_List_Id LIKE 'MAC8%' OR mac.Mac_List_Id LIKE 'MAC9%') AND mac.Mac_List_Id <> 'MAC6500' ) THEN 'MAC List may belong to Anthem'
      ELSE 'MAC List may not belong to Anthem'
  END
    AS Mac_List_Flag
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists` mac
  WHERE
    mac.CURR_IND = 'Y';


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_drug_floor_pricing`
AS select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_floor_pricing;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_aetna_sf_new_factors`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from pbm-mac-lp-prod-ai.ds_production_lp.GMS_AETNA_SF_NEW_FACTORS;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.prc_cmk_medd_egwp_client_list`
OPTIONS(
  labels=[(""owner"", ""nagaraj_pethe_cvs_health""), (""data_owner_tenancy_name"", ""gms""), (""costcenter"", ""295301"")]
)
AS select customer_id, client_name, algorithm, medd_egwp, owner, mpf, rec_curr_ind, rec_add_user, rec_add_ts, rec_chg_user, rec_chg_ts, year as calendar_year from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_medd_egwp_client_list;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_pm_run_review_status`
AS select * from  `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_pm_run_review_status`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_output_text_files_hist`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select default_column, filler, maclist as mac_list_id, gpi as mac_gpi_cd, gppc as mac_gppc_cd, 
ndclabel, ndcprod ,ndcpkg, ndclabel || ndcprod || ndcpkg as drug_id, status, fromdt, thrudt, macprc, create_datetime as process_ts, created_text_file_name
from `anbc-prod.fdl_ent_cnfv_prod.gms_vw_ger_opt_output_text_files_hist_lp`;

CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_pm_run_review_status`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
    *
FROM `pbm-mac-lp-prod-ai.pricing_management.pm_run_review_status`;

CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_specialty_overrides_compare_data`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from (
select
cast(b.customer_id as string) as customer_id,
cast(a.mac_list_id as string) as vcml_id,
cast(a.mac_gpi_cd as  string) as mac_gpi_cd,
cast(a.mac_gppc_cd as string) as mac_gppc_cd,
cast(a.drug_id as string) as drug_id,
cast('Fixed_Price' as string) as Price_Ovrd_CD,
a.mac_cost_amt as Price_Ovrd_Amount,
 MAC_EFF_DATE as Price_Ovrd_Eff_Dt,
PARSE_DATE('%m/%d/%Y', '12/31/2039') as Price_Ovrd_Exprn_DT,
'Specialty Freeze Refresh '||FORMAT_DATE('_%m-%d-%Y', CURRENT_DATE('America/Chicago')) as Comments
from (
select mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, gnrc_unt_cost_amt as mac_cost_amt,final_mac_eff_dt AS MAC_EFF_DATE
from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_pricing_hist`
where mac_list_id in (
select distinct(vcml_id)
from anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference
where rec_curr_ind = 'Y')
and mac_gpi_cd in (
select value
from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_speciality_gpi_ndc_list` where prc_lvl='gpi'  )
-- and valid_gppc = 'Y'
and final_mac_exprn_dt = '2039-12-31' 
and date(process_ts)=CURRENT_DATE('America/Chicago')
and pricing_sent_flag='Y'
) a,
anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference b
where a.mac_list_id = b.vcml_id
and b.rec_curr_ind = 'Y'
union distinct 

select
cast(b.customer_id as string) as customer_id,
cast(a.mac_list_id as string) as vcml_id,
cast(a.mac_gpi_cd as  string) as mac_gpi_cd,
cast(a.mac_gppc_cd as string) as mac_gppc_cd,
cast(a.drug_id as string) as drug_id,
cast('Fixed_Price' as string) as Price_Ovrd_CD,
a.mac_cost_amt as Price_Ovrd_Amount,
MAC_EFF_DATE as Price_Ovrd_Eff_Dt,
PARSE_DATE('%m/%d/%Y', '12/31/2039') as Price_Ovrd_Exprn_DT,
'Specialty Freeze Refresh '||FORMAT_DATE('_%m-%d-%Y', CURRENT_DATE('America/Chicago')) as Comments
from (
select mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, gnrc_unt_cost_amt as mac_cost_amt,final_mac_eff_dt AS MAC_EFF_DATE
from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_pricing_hist`
where mac_list_id in (
select distinct(vcml_id)
from anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference
where rec_curr_ind = 'Y')
and drug_id in (
select value
from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_speciality_gpi_ndc_list` where prc_lvl='ndc'  )
-- and valid_gppc = 'Y'
and final_mac_exprn_dt = '2039-12-31' 
and date(process_ts)=CURRENT_DATE('America/Chicago')
and pricing_sent_flag='Y'
) a,
anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference b
where a.mac_list_id = b.vcml_id
and b.rec_curr_ind = 'Y'
)
where Price_Ovrd_Amount!=0;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_tru_drug_current_pricing`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
  mac_list_id
  , mac_gpi_cd
  , mac_gppc_cd
  , mac_ndc_lblr_id
  , mac_ndc_prod_cd
  , mac_ndc_pkg_cd
  , drug_id
  , ucl_seq_nbr
  , chg_pgm_nm
  , chg_user_nm
  , curr_ind
  , ucl_brnd_unt_cost_amt
  , ucl_gnrc_unt_cost_amt
  , ucl_mac_apeal_cd
  , mac_eff_dt
  , mac_exprn_dt
  , ucl_stus_cd
  , rec_add_ts
  , rec_chg_ts
  , src_add_dt
  , src_chg_ts
  , valid_gppc
FROM
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_tru_drug_current_pricing`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_vcml_reference`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT * FROM `anbc-prod.fdl_ent_cnfv_prod.gms_v_ger_opt_vcml_reference_lp`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.prc_cmk_drug_override_pricing`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select ovrd_lvl, customer_id, vcml_id, mac_gpi_cd, mac_gppc_cd, drug_id, ovrd_cost_amt, price_ovrd_cd, price_ovrd_amount as price_ovrd_amt, price_ovrd_eff_dt, price_ovrd_exprn_dt, base_mac_list_id, base_cost_amt, base_eff_dt, base_exprn_dt, vcml_scale_factor, rec_add_user, rec_add_ts, rec_chg_user, rec_chg_ts, price_override_source, rxclaim_eff_dt, priceovrd_create_rxc_uploadfile_ind 
from `anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_vw_price_override_merge`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_drugs_getting_termed_entry_logic`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
    a.VCML_ID,
    c.MAC_EXPRN_DT,
    c.drugs AS Drugs_Expiring,
    d.drugs AS Total_Drugs,
    CAST(CAST ((c.drugs/d.drugs) * 100 AS STRING FORMAT ('09999.99999') ) AS FLOAT64) AS PERCENT_EXPIRING
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_vcml_reference` a
  JOIN (
    SELECT
      mac_list_id,
      MAC_EXPRN_DT,
      COUNT(*) AS drugs
    FROM
      `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists`
    GROUP BY
      MAC_LIST_ID,
      MAC_EXPRN_DT ) c
  ON
    a.VCML_ID = c.MAC_LIST_ID
  JOIN (
    SELECT
      mac_list_id,
      COUNT(*) AS drugs
    FROM
      `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists`
    GROUP BY
      MAC_LIST_ID ) d
  ON
    c.MAC_LIST_ID = d.MAC_LIST_ID
  WHERE
    MAC_EXPRN_DT > Current_Date
    AND mac_exprn_dt <> '2039-12-31'
    AND rec_Curr_Ind = 'Y'
    AND a.vcml_id LIKE 'TRU%';


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_lp_price_recomendations`
OPTIONS(
  labels=[(""owner"", ""nagaraj_pethe_cvs_health""), (""data_owner_tenancy_name"", ""gms""), (""costcenter"", ""295301"")]
)
AS select * from `pbm-mac-lp-prod-ai.ds_production_lp.LP_Price_Recomendations`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ger_drug_pricing_cp_algo_rxc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
  '*DEFAULT' AS default_column,
  RPAD(' ',1,' ') AS filler,
  RPAD(prc.mac_list_id, 10, ' ') AS maclist,
  RPAD(prc.mac_gpi_cd,14,' ') AS gpi,
  RPAD(prc.mac_gppc_cd,8,' ') AS gppc,
  RPAD(prc.mac_ndc_lblr_id,5,' ') AS ndc_label,
  RPAD(prc.mac_ndc_prod_cd,4,' ') AS ndcprod,
  RPAD(prc.mac_ndc_pkg_cd,2,' ') AS ndcpkg,
  RPAD(' ',1,' ') AS status
  , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
  , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
  , LPAD(LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0'),13, ' ') AS macprc
  , NULL AS last
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_cp_algo` prc
ORDER BY mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id, mac_ndc_prod_cd, mac_ndc_pkg_cd;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_ger_opt_valid_process_dates_mac`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select
valid_process_date,	
next_business_dt,	
day_of_process_dt
from `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_valid_process_dates_mac`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_medd_egwp_plan_finder_dates`
AS SELECT
  medd_egwp.*,
  CASE 
    WHEN medd_egwp.mpf = 'Y' THEN
      CASE 
        WHEN mpf_dates.medicare_gov_display_start IS NULL THEN CURRENT_DATE() + 2
        ELSE mpf_dates.medicare_gov_display_start
      END
    ELSE CURRENT_DATE() + 2
  END AS medicare_gov_display_start
FROM (
  SELECT DISTINCT
    customer_id,
    mpf,
    CASE 
      WHEN CURRENT_DATE() > '2025-12-05' AND mpf = 'Y' THEN MAX(calendar_year)
      ELSE MIN(calendar_year)
    END AS year
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.prc_cmk_medd_egwp_client_list`
  WHERE
    calendar_year >= EXTRACT(year FROM CURRENT_DATE()) 
  GROUP BY ALL
) medd_egwp
LEFT JOIN (
  SELECT
    *
  FROM (
    SELECT
      a.*,
      ROW_NUMBER() OVER (PARTITION BY calendar_year ORDER BY coding_deadline) AS earliest_deadline
    FROM
      `anbc-dev.fdl_gdp_ae_ent_enrv_dev.prc_cmk_plan_finder_dates_calendar` a
    WHERE
      coding_deadline >= CURRENT_DATE()
  )
  WHERE
    earliest_deadline = 1
) mpf_dates
ON
  medd_egwp.year = CAST(mpf_dates.calendar_year AS INT);
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_lp_price_recomendations_custom`
OPTIONS(
  labels=[(""owner"", ""nagaraj_pethe_cvs_health""), (""data_owner_tenancy_name"", ""gms""), (""costcenter"", ""295301"")]
)
AS select * from pbm-mac-lp-prod-ai.ds_production_lp.LP_Price_Recomendations_Custom;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ger_drug_pricing_lp_cmps_rxc`
AS SELECT
  '*DEFAULT' AS default_column
  , ' ' AS filler
  , RPAD(prc.mac_list_id, 10, ' ') AS maclist
  , prc.mac_gpi_cd AS gpi
  , prc.mac_gppc_cd AS gppc
  , prc.mac_ndc_lblr_id AS ndclabel
  , prc.mac_ndc_prod_cd AS ndcprod
  , prc.mac_ndc_pkg_cd AS ndcpkg
  , ' ' AS status
  , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
  , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS macprc
  , null AS last
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_lp_cmps_outbound` prc
WHERE
  prc.pricing_sent_flag = 'Y'
ORDER BY mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id, mac_ndc_prod_cd, mac_ndc_pkg_cd;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_irx_lp_custom_pm_run_review_status`
AS SELECT * FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.gms_irx_lp_custom_pm_run_review_status`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ucl_type_3_drug_pricing_rxc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select
RPAD(default_column,8,' ') AS default_
,RPAD(filler,1,' ') AS filler
,RPAD(maclist,10,' ') AS maclist
,RPAD(gpi,14,' ') AS gpi
,RPAD(gppc,8,' ') AS gppc
,RPAD(NDCLABEL,5,' ') AS ndc_label
,RPAD(ndcprod,4,' ') AS ndcprod
,RPAD(ndcpkg,2,' ') AS ndcpkg
,RPAD(STATUS,1,' ') AS status
,RPAD(FROMDT,7,' ') AS fromdt
,RPAD(THRUDT,7,' ') AS thrudt
,RPAD(brnd_macprc,13,' ') AS brnd_macprc
,RPAD(gnrc_macprc,13,' ') as gnrc_macprc
,RPAD(MAC_APEAL,1,' ') AS mac_apeal,
NULL AS LAST
From  (
select
'*DEFAULT' AS DEFAULT_COLUMN
, ' ' AS FILLER
, prc.mac_list_id as maclist
, prc.mac_gpi_cd as GPI
, prc.mac_gppc_cd as GPPC
, prc.mac_ndc_lblr_id as NDCLABEL
, prc.mac_ndc_prod_cd as NDCPROD
, prc.mac_ndc_pkg_cd as NDCPKG
-- , case when mac_exprn_dt < mac_eff_dt then 'I' else ' ' end AS STATUS
,' ' AS STATUS
,'1' || cast(final_mac_eff_dt as string format 'YYMMDD') AS FROMDT
,'1' || cast(final_mac_exprn_dt as string format 'YYMMDD') AS THRUDT
,LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.brnd_unt_cost_amt AS float64),4) AS numeric))AS string),'.',''),13,'0') AS BRND_MACPRC
,LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS numeric))AS string),'.',''),13,'0') AS GNRC_MACPRC
,prc.mac_apeal_cd AS MAC_APEAL, CHR(13) AS LAST
FROM
`anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_type_3_drug_pricing` prc

)
ORDER BY MACLIST, GPI, GPPC, NDC_LABEL, NDCPROD, NDCPKG, FROMDT;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists`
OPTIONS(
  labels=[(""owner"", ""sayantan_bhaumik_cvs_health"")]
)
AS select 
DRUG_UNIT_COST_LIST_GID,	
lvl1_acct_gid,	
mac_list_id,	
mac_gpi_cd,	
mac_gppc_cd,	
mac_ndc_lblr_id,	
mac_ndc_prod_cd,	
mac_ndc_pkg_cd,	
UCL_SEQ_NBR,	
SRC_CHG_PGM_NM,	
SRC_CHG_USER_NM,	
curr_ind,	
UCL_BRND_UNT_COST_AMT,	
UCL_GNRC_UNT_COST_AMT,	
UCL_MAC_APEAL_CD,	
mac_eff_dt,	
mac_exprn_dt,	
UCL_STUS_CD,	
rec_add_ts,	
rec_chg_ts,	
src_add_dt,	
src_chg_ts,	
rec_hist_gid,	
drug_id,	
valid_gppc,	
gnrc_drug_pkg_cd,	
from
anbc-dev.fdl_gdp_ae_ent_enr_dev.tru_cmk_unit_cost_lists;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ucl_drug_pricing_gpi_ndc_mac_prices_rxc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
  '*DEFAULT' AS default_column,
  RPAD(' ',1,' ') AS filler,
  RPAD(prc.mac_list_id, 10, ' ') AS maclist,
  RPAD(prc.mac_gpi_cd,14,' ') AS gpi,
  RPAD(prc.mac_gppc_cd,8,' ') AS gppc,
  RPAD(prc.mac_ndc_lblr_id,5,' ') AS ndc_label,
  RPAD(prc.mac_ndc_prod_cd,4,' ') AS ndcprod,
  RPAD(prc.mac_ndc_pkg_cd,2,' ') AS ndcpkg,
  RPAD(' ',1,' ') AS status
  , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
  , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
  , LPAD(LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0'),13, ' ') AS macprc
  , NULL AS last
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_pricing_gpi_ndc` prc
WHERE
  prc.mac_list_id LIKE 'MAC%'
  AND prc.pricing_sent_flag = 'Y'
  AND DATE(prc.process_ts) = CURRENT_DATE()
ORDER BY mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id, mac_ndc_prod_cd, mac_ndc_pkg_cd, final_mac_eff_dt;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_pm_cnp_client_run_specific_info`
OPTIONS(

  labels=[(""owner"", ""saranya_vasudeva_cvs_health"")]
)
AS SELECT
    *
FROM `pbm-mac-lp-prod-ai.pricing_management.pm_cnp_client_run_specific_info`;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_aetna_sf_run_review_status`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from pbm-mac-lp-prod-ai.ds_production_lp.GMS_AETNA_SF_RUN_REVIEW_STATUS;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_lp_cmps_price_recomendations`
AS select a.* from `pbm-mac-lp-prod-ai.ds_production_lp.LP_Price_Recomendations` a 
join `pbm-mac-lp-prod-ai.pricing_management.pm_run_review_status` b
on a.AT_RUN_ID = b.Run_id
where lower(a.AT_RUN_ID) like '%cmplp%' and b.Status = 'Pending';


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.LP_Price_Recomendations_Elevance`
AS select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.LP_Price_Recomendations_Elevance;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ucl_drug_pricing_gpi_ndc_ucl_prices_rxc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
  '*DEFAULT' AS default_column
  , ' ' AS filler
  , RPAD(prc.mac_list_id, 10, ' ') AS maclist
  , prc.mac_gpi_cd AS gpi
  , prc.mac_gppc_cd AS gppc
  , prc.mac_ndc_lblr_id AS ndclabel
  , prc.mac_ndc_prod_cd AS ndcprod
  , prc.mac_ndc_pkg_cd AS ndcpkg
  , ' ' AS status
  , '1' || CAST(prc.final_mac_eff_dt AS STRING FORMAT 'YYMMDD') AS fromdt
  , '1' || CAST(prc.final_mac_exprn_dt AS STRING FORMAT 'YYMMDD') AS thrudt
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.brnd_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS brnd_macprc
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS gnrc_macprc
  , prc.mac_apeal_cd AS mac_apeal
  , CHR(13) AS last
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_pricing_gpi_ndc` prc
WHERE
  prc.mac_list_id NOT LIKE 'MAC%'
  AND prc.pricing_sent_flag = 'Y'
  AND DATE(prc.process_ts) = CURRENT_DATE()
ORDER BY mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id, mac_ndc_prod_cd, mac_ndc_pkg_cd, final_mac_eff_dt;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_irx_ger_opt_vcml_reference`
AS select * from anbc-prod.fdl_ent_cnfv_prod.gms_irx_ger_opt_vcml_reference;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_base_qc_entry_logic`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS WITH
  inner_query AS (  
SELECT DISTINCT
BMAC.*, 
PCD.CLIENT_NAME, 
OVD.PRICE_OVRD_EFF_DT,
OVD.PRICE_OVRD_EXPRN_DT,
'' AS OVRD_COMMENTS,
BMAC.MAC_LIST_ID AS BMAC_LIST_ID,
VCML.MAC_LIST_ID AS VCML_MAC_LIST_ID,
BMAC.VCML_ID AS VCML_ID_VCML_REF,
BMAC.CHNL_IND AS CHNL_ID ,
BMAC.MAC_GPI_CD AS GPI,
GPI_DESC.GPI_DESC,
BMAC.MAC_GPPC_CD AS GPPC_CD,
(BMAC.MAC_NDC_LBLR_ID||BMAC.MAC_NDC_PROD_CD||BMAC.MAC_NDC_PKG_CD) AS NDC,
BMAC.SRC_CHG_USER_NM AS VCML_CHG_USER_NM,
VCML.MAC_EFF_DT AS VCML_Ref_Eff_Date,
VCML.MAC_EXPRN_DT AS VCML_Ref_Expn_Date,
BMAC.MAC_EFF_DT AS Base_Eff_Date,
VCML.MAC_EFF_DT AS VCML_Effective_Date,
BMAC.MAC_EXPRN_DT AS Base_Expn_Date,
VCML.MAC_EXPRN_DT AS VCML_Expiration_Date,
COALESCE(BMAC.SCALE_FACTOR,0) AS BMAC_SCALE_FACTOR,
OVD.gnrc_price_ovrd_amt as GNRC_Price_Ovrd_Amount,
OVD.brnd_price_ovrd_amt as BRND_Price_Ovrd_Amount,
PR.floor_amt,
PR.cap_amt,
BMAC.UCL_GNRC_UNT_COST_AMT AS UCL_GNRC_UNT_COST_AMT1,
BMAC.UCL_BRND_UNT_COST_AMT AS UCL_BRND_UNT_COST_AMT1, 
VCML.UCL_GNRC_UNT_COST_AMT AS VCML_GNRC_UNT_COST_AMT,
VCML.UCL_BRND_UNT_COST_AMT AS VCML_BRND_UNT_COST_AMT, 
case when BMAC.mac_gppc_cd = '********' then coalesce(pcd.pcd_amt_gnrc, case when BMAC.UCL_GNRC_UNT_COST_AMT <> 0 
     then dp.gms_drug_price else (BMAC.UCL_GNRC_UNT_COST_AMT * BMAC.VCML_SCALE_FACTOR) end)
  else (BMAC.UCL_GNRC_UNT_COST_AMT * BMAC.VCML_SCALE_FACTOR) 
  end as GNRC_CALC_PRICE_1 ,
case when BMAC.mac_gppc_cd = '********' then coalesce(pcd.pcd_amt_brnd, case when BMAC.UCL_BRND_UNT_COST_AMT <> 0 
      then dp.gms_drug_price else (BMAC.UCL_BRND_UNT_COST_AMT * BMAC.VCML_SCALE_FACTOR) end)
  else (BMAC.UCL_BRND_UNT_COST_AMT * BMAC.VCML_SCALE_FACTOR)
  end as BRND_CALC_PRICE_1,
  case when BMAC.mac_gppc_cd = '********' then coalesce(pcd.pcd_brnd_category, case when BMAC.UCL_BRND_UNT_COST_AMT <> 0 
  then dp.gms_drug_price_type else 'Base' end)   else 'Base'
  end as BRND_PRC_CATEGORY_1,
case when BMAC.mac_gppc_cd = '********' then coalesce(pcd.pcd_gnrc_category, case when BMAC.UCL_GNRC_UNT_COST_AMT <> 0 
then dp.gms_drug_price_type else 'Base' end)   else 'Base'
  end as GNRC_PRC_CATEGORY_1,
  BMAC.VALID_GPPC AS BASE_VALID_GPPC

 FROM (
    SELECT 
    VCML.CUSTOMER_ID, 
    VCML.CHNL_IND, 
    VCML.SCALE_FACTOR, 
    VCML.VCML_ID, 
    VCML.BASE_MAC_LIST_ID,
    VCML.REC_CHG_TS AS XW_REC_CHG_TS , 
    VCML.REC_ADD_TS AS XW_REC_ADD_TS,
    VCML.SCALE_FACTOR AS VCML_SCALE_FACTOR,
    H.*
    FROM  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_vcml_reference`  VCML
    INNER JOIN `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists`   H 
    ON (H.MAC_LIST_ID = VCML.Base_MAC_List_ID) 
  
                WHERE H.CURR_IND = 'Y'
                AND H.UCL_STUS_CD = 'A'
                AND VCML.REC_CURR_IND ='Y'
                AND H.MAC_EXPRN_DT > CURRENT_DATE
                AND VCML.VCML_ID LIKE 'TRU%'


    ) BMAC
LEFT JOIN `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists`   VCML
                  ON  BMAC.VCML_ID = VCML.MAC_LIST_ID 
                  AND BMAC.MAC_GPI_CD = VCML.MAC_GPI_CD
                  AND BMAC.MAC_GPPC_CD = VCML.MAC_GPPC_CD
                  AND BMAC.MAC_NDC_LBLR_ID = VCML.MAC_NDC_LBLR_ID 
                  AND BMAC.MAC_NDC_PROD_CD = VCML.MAC_NDC_PROD_CD 
                  AND BMAC.MAC_NDC_PKG_CD = VCML.MAC_NDC_PKG_CD
                  AND VCML.UCL_STUS_CD = 'A' 
                  AND VCML.CURR_IND = 'Y'
                  
                  
LEFT JOIN (SELECT * FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_floor_pricing` WHERE VCML_ID LIKE 'TRU%') PR  
    ON BMAC.VCML_ID = PR.VCML_ID
    AND BMAC.MAC_GPI_CD = PR.MAC_GPI_CD
    AND BMAC.MAC_GPPC_CD = PR.MAC_GPPC_CD
    AND CONCAT(BMAC.MAC_NDC_LBLR_ID,BMAC.MAC_NDC_PROD_CD,BMAC.MAC_NDC_PKG_CD) = PR.DRUG_ID
    AND cast(VCML.SRC_CHG_TS as date) BETWEEN PR.Rec_Effective_Date AND PR.Rec_Expiration_Date 
    AND pr.REC_CURR_IND = 'Y'
    AND pr.REC_EXPIRATION_DATE = '2039-12-31'
    AND pr.floor_amt <> 0.00000
    

           
LEFT JOIN 
(SELECT DISTINCT OV.*
FROM  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_lp_cust_override_pricing` OV WHERE VCML_ID LIKE 'TRU%' ) OVD
ON (            BMAC.VCML_ID = OVD.VCML_ID
            AND BMAC.MAC_GPI_CD = OVD.MAC_GPI_CD
            AND BMAC.MAC_GPPC_CD = OVD.MAC_GPPC_CD
            AND (BMAC.MAC_NDC_LBLR_ID||BMAC.MAC_NDC_PROD_CD||BMAC.MAC_NDC_PKG_CD) = OVD.DRUG_ID
            AND CAST (VCML.SRC_CHG_TS as date) BETWEEN OVD.Price_Ovrd_Eff_DT AND OVD.Price_Ovrd_Exprn_DT
AND CAST (OVD.REC_ADD_TS AS DATE) < CAST (BMAC.XW_REC_ADD_TS AS DATE)
AND CAST (OVD.PRICE_OVRD_EXPRN_DT AS DATE) >= CURRENT_DATE
           
)

LEFT JOIN `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_tru_pcd_drug_prices` pcd
on pcd.customer_id = BMAC.customer_id
and pcd.gpi = bmac.mac_gpi_cd


LEFT JOIN `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_gms_drug_price_used` dp
on dp.gpi_cd = BMAC.mac_gpi_cd

LEFT JOIN `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_gpi_desc` GPI_DESC  -- Nagaraj to provide an update on this 
	  on 	(BMAC.MAC_GPI_CD =GPI_DESC.GPI_CD)

WHERE
CAST(BMAC.MAC_EXPRN_DT AS DATE) > CURRENT_DATE 
AND CAST(BMAC.XW_REC_ADD_TS AS TIMESTAMP) < current_timestamp - Interval '1' day
AND BMAC.SRC_CHG_TS < current_timestamp - Interval '1' day

)

SELECT 

CUSTOMER_ID,
CLIENT_NAME,
PRICE_OVRD_EFF_DT,
PRICE_OVRD_EXPRN_DT,
OVRD_COMMENTS,
BMAC_LIST_ID AS BASE_MAC_LIST_ID,
VCML_MAC_LIST_ID,
VCML_ID_VCML_REF,
CHNL_ID,
GPI,
GPI_DESC,
GPPC_CD,
NDC,
VCML_CHG_USER_NM,
VCML_Ref_Eff_Date,
VCML_Ref_Expn_Date,
Base_Eff_Date,
VCML_Effective_Date,
Base_Expn_Date,
VCML_Expiration_Date,
BMAC_SCALE_FACTOR AS SCALE_FACTOR,
GNRC_Price_Ovrd_Amount,
BRND_Price_Ovrd_Amount,
floor_amt,
cap_amt,
UCL_GNRC_UNT_COST_AMT1 AS UCL_GNRC_UNT_COST_AMT ,
UCL_BRND_UNT_COST_AMT1 AS UCL_BRND_UNT_COST_AMT,
VCML_GNRC_UNT_COST_AMT ,
VCML_BRND_UNT_COST_AMT ,
CASE 
    WHEN brnd_calc_price_1 = 0.00000 THEN 0.00000     
    WHEN brnd_price_ovrd_amount IS NOT NULL THEN brnd_price_ovrd_amount      
    WHEN (floor_amt IS NULL OR cap_amt IS NULL) THEN brnd_calc_price_1       
    WHEN floor_amt > brnd_calc_price_1 AND floor_amt <= cap_amt  THEN floor_amt      
    WHEN floor_amt > brnd_calc_price_1 AND floor_amt > cap_amt  THEN cap_amt     
    WHEN floor_amt <= brnd_calc_price_1 AND brnd_calc_price_1 <= cap_amt THEN brnd_calc_price_1     
    WHEN floor_amt < brnd_calc_price_1 AND brnd_calc_price_1 > cap_amt THEN cap_amt       
    ELSE brnd_calc_price_1 END AS BRND_CALC_PRICE,
CASE 
    WHEN gnrc_calc_price_1 = 0.00000 THEN 0.00000     
    WHEN gnrc_price_ovrd_amount IS NOT NULL THEN gnrc_price_ovrd_amount      
    WHEN (floor_amt IS NULL OR cap_amt IS NULL) THEN gnrc_calc_price_1      
    WHEN floor_amt > gnrc_calc_price_1 AND floor_amt <= cap_amt  THEN floor_amt      
    WHEN floor_amt > gnrc_calc_price_1 AND floor_amt > cap_amt  THEN cap_amt    
    WHEN floor_amt <= gnrc_calc_price_1 AND gnrc_calc_price_1 <= cap_amt THEN gnrc_calc_price_1      
    WHEN floor_amt < gnrc_calc_price_1 AND gnrc_calc_price_1 > cap_amt THEN cap_amt      
    ELSE gnrc_calc_price_1 END AS GNRC_CALC_PRICE,
CASE
    WHEN brnd_calc_price_1 = 0.00000 THEN BRND_PRC_CATEGORY_1
    WHEN brnd_price_ovrd_amount IS NOT NULL THEN 'Override'
    WHEN (floor_amt IS NULL OR cap_amt IS NULL) THEN BRND_PRC_CATEGORY_1
    WHEN floor_amt > brnd_calc_price_1 AND floor_amt <= cap_amt  THEN 'Floor'
    WHEN floor_amt > brnd_calc_price_1 AND floor_amt > cap_amt  THEN 'Cap'
    WHEN floor_amt <= brnd_calc_price_1 AND brnd_calc_price_1 <= cap_amt THEN BRND_PRC_CATEGORY_1
    WHEN floor_amt < brnd_calc_price_1 AND brnd_calc_price_1 > cap_amt THEN 'Cap'
    ELSE BRND_PRC_CATEGORY_1 END AS BRND_CALC_VCML_DESC,
CASE 
    WHEN GNRC_Calc_Price_1 = 0.00000 THEN GNRC_PRC_CATEGORY_1
    WHEN gnrc_price_ovrd_amount IS NOT NULL THEN 'Override'
    WHEN (floor_amt IS NULL OR cap_amt IS NULL) THEN GNRC_PRC_CATEGORY_1
    WHEN floor_amt > GNRC_Calc_Price_1 AND floor_amt <= cap_amt  THEN 'Floor'
    WHEN floor_amt > GNRC_Calc_Price_1 AND floor_amt > cap_amt  THEN 'Cap'
    WHEN floor_amt <= GNRC_Calc_Price_1 AND GNRC_Calc_Price_1 <= cap_amt THEN GNRC_PRC_CATEGORY_1
    WHEN floor_amt < GNRC_Calc_Price_1 AND GNRC_Calc_Price_1 > cap_amt THEN 'Cap'
    ELSE GNRC_PRC_CATEGORY_1 END AS GNRC_CALC_VCML_DESC ,
BASE_VALID_GPPC 
FROM inner_query

 A
GROUP BY
CUSTOMER_ID,
CLIENT_NAME,
PRICE_OVRD_EFF_DT,
PRICE_OVRD_EXPRN_DT,
OVRD_COMMENTS,
BMAC_LIST_ID ,
VCML_MAC_LIST_ID,
VCML_ID_VCML_REF,
CHNL_ID,
GPI,
GPI_DESC,
GPPC_CD,
NDC,
VCML_CHG_USER_NM,
VCML_Ref_Eff_Date,
VCML_Ref_Expn_Date,
Base_Eff_Date,
VCML_Effective_Date,
Base_Expn_Date,
VCML_Expiration_Date,
BMAC_SCALE_FACTOR ,
GNRC_Price_Ovrd_Amount,
BRND_Price_Ovrd_Amount,
floor_amt,
cap_amt,
UCL_GNRC_UNT_COST_AMT1  ,
UCL_BRND_UNT_COST_AMT1 ,
VCML_GNRC_UNT_COST_AMT ,
VCML_BRND_UNT_COST_AMT,
brnd_calc_price_1,
gnrc_calc_price_1,
BASE_VALID_GPPC,
BRND_PRC_CATEGORY_1,
GNRC_PRC_CATEGORY_1;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_irx_ger_opt_output_text_files_hist`
AS select default_column, filler, maclist as mac_list_id, gpi as mac_gpi_cd, gppc as mac_gppc_cd, ndclabel, ndcprod, ndcpkg, concat(ndclabel,ndcprod,ndcpkg) as drug_id, status, fromdt, thrudt, macprc, create_datetime as process_ts, created_text_file_name 
from anbc-prod.fdl_ent_cnfv_prod.gms_irx_ger_opt_output_text_files_hist;


CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_text_qc_second_entry_logic`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
  x.created_text_file_name,
  CASE
    WHEN x.vucl_brnd_calc_price < x.floor_price OR x.vucl_gnrc_calc_price < x.floor_price THEN 'Floor price not applied'
    WHEN x.vucl_brnd_calc_price <> b.BRND_Price_Ovrd_Amt
  OR x.vucl_gnrc_calc_price <> b.GNRC_Price_Ovrd_Amt THEN 'Price override not applied'
    WHEN x.vcml_src_chg_user_nm <> 'ROBOT' THEN 'Manual entry in RxClaim conflicts with calculated price'
    WHEN x.base_mac_list_id IS NULL
  AND x.vcml_exprn_dt <> '2039-12-31' THEN 'Drug not on base MAC termed from VCML'
    WHEN x.vcml_mac_list_id IS NULL THEN 'Drug not on VCML'
    WHEN x.vcml_exprn_dt <> '2039-12-31' THEN 'Drug expiring on VCML'
    WHEN x.base_eff_dt >= x.vcml_eff_dt THEN 'Possible timing issue due to base MAC price change'
    ELSE 'Price Mismatch – needs additional research'
END
  AS mismatch_description,
  x.customer_id,
  x.customer_name,
  x.base_mac_list_id,
  x.vcml_mac_list_id,
  x.chnl_ind,
  x.GPI,
  x.GPPC,
  x.NDC_LABEL,
  x.NDC_PROD,
  x.NDC_PKG,
  x.DRUG_ID,
  x.cap_price,
  x.floor_price,
  x.brnd_price_ovrd_amt,
  x.gnrc_price_ovrd_amt,
  x.ovrd_eff_dt,
  x.ovrd_exprn_dt,
  x.text_brnd_mac_price,
  x.text_gnrc_mac_price,
  x.base_brnd_mac_price,
  x.base_gnrc_mac_price,
  x.calc_vcml_brnd_mac_price,
  x.calc_vcml_gnrc_mac_price,
  x.text_brnd_mac_price-x.calc_vcml_brnd_mac_price AS BRND_SUBMITTED_CALCULATED_DELTA,
  x.text_brnd_mac_price-x.vucl_brnd_calc_price BRND_SUBMITTED_ACTUAL_DELTA,
  x.text_gnrc_mac_price-x.calc_vcml_gnrc_mac_price AS gnrc_SUBMITTED_CALCULATED_DELTA,
  x.text_gnrc_mac_price-x.vucl_gnrc_calc_price gnrc_SUBMITTED_ACTUAL_DELTA,
  x.scale_factor,
  x.base_src_chg_pgm_nm,
  x.base_src_chg_user_nm,
  x.base_curr_ind,
  x.base_ucl_stus_cd,
  x.vcml_src_chg_pgm_nm,
  x.vcml_src_chg_user_nm,
  x.vcml_curr_ind,
  x.vcml_mac_stus_cd,
  x.text_create_datetime,
  x.text_rec_chg_ts,
  x.text_rec_add_ts,
  x.base_src_chg_ts,
  x.vcml_src_chg_ts,
  x.base_rec_add_ts,
  x.vcml_rec_add_ts,
  x.text_rec_eff_dt,
  x.text_rec_exprn_dt,
  x.text_eff_dt,
  x.base_eff_dt,
  x.vcml_eff_dt,
  x.text_exprn_dt,
  x.base_exprn_dt,
  x.vcml_exprn_dt,
  x.ucl_brnd_calc_price,
  x.ucl_gnrc_calc_price,
  x.vucl_brnd_calc_price,
  x.vucl_gnrc_calc_price,
  x.calc_vcml_brnd_desc,
  x.calc_brnd_price_mismatch_flag,
  x.calc_vcml_gnrc_desc,
  x.calc_gnrc_price_mismatch_flag
FROM
  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_text_qc_first_entry_logic` x
LEFT JOIN
  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_lp_cust_override_pricing` b
ON
  x.text_vcml_id = b.VCML_ID
    AND x.GPI = b.MAC_GPI_CD
    AND x.DRUG_ID = b.DRUG_ID
WHERE
  x.text_create_datetime BETWEEN CAST(CURRENT_DATE -1 AS timestamp)
  AND CAST(CURRENT_DATE AS timestamp)
  AND (x.base_mac_list_id IS NULL
    OR (x.base_mac_list_id IS NOT NULL
      AND x.base_exprn_dt = '2039-12-31')
    AND (x.base_brnd_mac_price <> 0 and x.base_gnrc_mac_price <> 0 and x.vcml_brnd_mac_price <> 0 and x.vcml_gnrc_mac_price <> 0) 
    )
  AND (vcml_brnd_mac_price<>x.CALC_VCML_BRND_MAC_PRICE or vcml_gnrc_mac_price<>x.CALC_VCML_gnrc_MAC_PRICE
    OR x.vcml_mac_list_id IS NULL
    OR (x.base_exprn_dt = '2039-12-31'
      AND x.vcml_exprn_dt <> '2039-12-31'))
  AND (x.base_brnd_mac_price <> 0 and x.base_gnrc_mac_price <> 0 and x.vcml_brnd_mac_price <> 0 and x.vcml_gnrc_mac_price <> 0) 
  AND (x.CALC_BRND_PRICE_MISMATCH_FLAG = 'Y' and x.CALC_gnrc_PRICE_MISMATCH_FLAG ='Y');
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_ger_opt_retired_base_mac_list`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from `anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_retired_base_mac_list`;

CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.CP_NEW_FACTORS`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from pbm-mac-lp-prod-ai.ds_production_lp.CP_NEW_FACTORS;

CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.pm_run_review_status_elevance`
AS select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.pm_run_review_status_elevance;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.lp_price_recommendation_hist`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT 
  '*DEFAULT' as DEFAULT_COLUMN
  , ' ' AS FILLER
  , mac_list_id AS MACLIST
  , mac_gpi_cd AS GPI
  , mac_gppc_cd AS GPPC
  , mac_ndc_lblr_id AS NDC_LABEL
  , mac_ndc_prod_cd  AS NDCPROD
  , mac_ndc_pkg_cd AS NDCPKG
  , ' ' AS STATUS
  , '1'||SUBSTR(LTRIM(RTRIM(cast(format_date('%Y%m%d',final_mac_eff_dt) as string))),3,6) AS FROMDT
  , '1'||SUBSTR(LTRIM(RTRIM(cast(format_date('%Y%m%d',final_mac_exprn_dt) as string))),3,6) AS THRUDT
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(gnrc_unt_cost_amt AS float64),4) AS numeric))AS string),'.',''),13,'0') AS MACPRC
  , process_ts AS CREATE_DATETIME
  , created_text_file_name AS CREATED_TEXT_FILE_NAME
  , customer_id AS client_name
  , CAST(process_ts AS STRING) AS timestamp
  , run_id
  , process_gid
  , process_ts AS insert_ts
FROM
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_drug_pricing_hist`
WHERE
  pricing_sent_flag = 'Y'
  AND product_name = 'GER'
  AND process_name in ('LP_PSOT', 'LP_CUSTOM', 'GPI_NDC');
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_vcml_qc_entry_logic`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select 
Case when b.mac_gpi_cd is null then 'Drug on VCML, not on base MAC' 
else 'Drug active on VCML, expired on Base' end as Description,  
v.VCML_ID VCML_ID,
v.mac_gpi_cd as VCML_GPI, 
v.mac_gppc_cd as VCML_GPPC,                                
v.drug_id as VCML_NDC,
v.UCL_BRND_UNT_COST_AMT as VCML_UCL_BRND_UNT_COST_AMT, 
v.UCL_GNRC_UNT_COST_AMT as VCML_UCL_GNRC_UNT_COST_AMT,                      
v.vcml_eff_dt,                                          
v.vcml_exprn_dt,                                       
v.base_mac_list_id as BASE_MAC_LIST_ID,      
b.mac_gpi_cd as BASE_GPI,
b.drug_id as BASE_NDC,
b.base_exprn_dt                                      
from 
(select 
v.base_mac_list_id,
a.mac_list_id as vcml_ID,
a.mac_gpi_cd,
a.mac_gppc_cd,
a.drug_id,
a.mac_eff_dt as VCML_EFF_DT,                        
a.mac_exprn_dt as VCML_EXPRN_DT,
a.UCL_BRND_UNT_COST_AMT, 
a.UCL_GNRC_UNT_COST_AMT,
a.SRC_CHG_USER_NM,
a.valid_gppc                                      
from  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists` a
join `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_vcml_reference` v
on a.mac_list_id = v.vcml_id
where v.rec_curr_ind = 'Y' 
AND v.vcml_id like 'TRU%'
and a.mac_exprn_dt = '2039-12-31' 
and a.UCL_STUS_CD = 'A' 
and a.curr_ind = 'Y') v

left join 
(select 
v.vcml_id,
a.mac_list_id as base_mac_list_id,
a.mac_gpi_cd,
a.mac_gppc_cd,
a.drug_id,
a.mac_exprn_dt as BASE_EXPRN_DT
from  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_tru_cmk_unit_cost_lists` a
join `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_vcml_reference` v
on a.mac_list_id = v.base_mac_list_id
where v.rec_curr_ind = 'Y' 
AND v.vcml_id like 'TRU%'
and a.UCL_STUS_CD = 'A' 
and a.curr_ind = 'Y'
) b       

on v.vcml_id = b.vcml_id 
and v.base_mac_List_id = b.base_mac_List_id 
and v.mac_gpi_cd = b.mac_gpi_cd 
and v.drug_id = b.drug_id 
and v.mac_gppc_cd = b.mac_gppc_cd
where v.UCL_BRND_UNT_COST_AMT > 0
and v.UCL_GNRC_UNT_COST_AMT > 0
and (v.vcml_exprn_dt<>b.base_exprn_dt or b.base_exprn_dt is null)
and v.valid_gppc = 'Y';
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_ger_opt_taxonomy_final_lp`
AS select new_customer_id as customer_id,contract_end_date as contract_Exprn_dt from  anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_ger_opt_taxonomy_final_custom_acomm_new
union all
select customer_id ,contract_exprn_dt from anbc-dev.fdl_gdp_ae_ent_enrv_dev.gms_aetna_ger_opt_taxonomy_final_ws
union all
select customer_id ,contract_exprn_dt from anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_taxonomy_final_ws;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.prc_cmk_vcml_reference`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_vcml_reference;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.ger_opt_specialty_overrides_compare_data`
AS select
b.customer_id ,
a.mac_list_id  as vcml_id,
a.mac_gpi_cd ,
a.mac_gppc_cd,
a.drug_id ,
'Fixed_Price' as Price_Ovrd_CD,
a.mac_cost_amt  as Price_Ovrd_Amount,
current_date()  as Price_Ovrd_Eff_Dt,
cast('2039-12-31' as date) as Price_Ovrd_Exprn_DT,
'Specialty Freeze Refresh'||current_date() as Comments
from (
select mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, mac_cost_amt
from anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_base_mac_lists
where mac_list_id in (
select distinct(vcml_id)
from anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_vcml_reference
where rec_curr_ind = 'Y')
and mac_gpi_cd in (
select gpi_cd
from anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_specialty_overrides_gpi )
and valid_gppc = 'Y'
and mac_exprn_dt = '2039-12-31') a,
anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_vcml_reference b
where a.mac_list_id = b.vcml_id
and b.rec_curr_ind = 'Y'
union all
select
b.customer_id ,
a.mac_list_id  as vcml_id,
a.mac_gpi_cd ,
a.mac_gppc_cd,
a.drug_id ,
'Fixed_Price' as Price_Ovrd_CD,
a.mac_cost_amt  as Price_Ovrd_Amount,
current_date()  as Price_Ovrd_Eff_Dt,
cast('2039-12-31' as date) as Price_Ovrd_Exprn_DT,
'Specialty Freeze Refresh'||current_date() as Comments
from (
select mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, mac_cost_amt
from anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_base_mac_lists
where mac_list_id in (
select distinct(vcml_id)
from anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_vcml_reference
where rec_curr_ind = 'Y')
and drug_id in (
select drug_id
from anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_specialty_overrides_ndc  )
and valid_gppc = 'Y'
and mac_exprn_dt = '2039-12-31' )a,
anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_vcml_reference b
where a.mac_list_id = b.vcml_id
and b.rec_curr_ind = 'Y';
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.GMS_AETNA_PRICE_BOUNDS`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from pbm-mac-lp-prod-ai.ds_production_lp.GMS_AETNA_PRICE_BOUNDS;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_pm_run_review_status_custom`
AS select  * from pbm-mac-lp-prod-ai.pricing_management.pm_run_review_status_custom;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_irx_hard_locked_clients`
AS SELECT * FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_irx_hard_locked_clients`;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ucl_type_1_drug_pricing_rxc`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select
RPAD(default_column,8,' ') AS default_
,RPAD(filler,1,' ') AS filler
,RPAD(maclist,10,' ') AS maclist
,RPAD(gpi,14,' ') AS gpi
,RPAD(gppc,8,' ') AS gppc
,RPAD(NDCLABEL,5,' ') AS ndc_label
,RPAD(ndcprod,4,' ') AS ndcprod
,RPAD(ndcpkg,2,' ') AS ndcpkg
,RPAD(STATUS,1,' ') AS status
,RPAD(FROMDT,7,' ') AS fromdt
,RPAD(THRUDT,7,' ') AS thrudt
,RPAD(brnd_macprc,13,' ') AS brnd_macprc
,RPAD(gnrc_macprc,13,' ') as gnrc_macprc
,RPAD(MAC_APEAL,1,' ') AS mac_apeal,
NULL AS LAST
From  (
select
'*DEFAULT' AS DEFAULT_COLUMN
, ' ' AS FILLER
, prc.mac_list_id as maclist
, prc.mac_gpi_cd as GPI
, prc.mac_gppc_cd as GPPC
, prc.mac_ndc_lblr_id as NDCLABEL
, prc.mac_ndc_prod_cd as NDCPROD
, prc.mac_ndc_pkg_cd as NDCPKG
-- , case when mac_exprn_dt < mac_eff_dt then 'I' else ' ' end AS STATUS
,' ' AS STATUS
,'1' || cast(final_mac_eff_dt as string format 'YYMMDD') AS FROMDT
,'1' || cast(final_mac_exprn_dt as string format 'YYMMDD') AS THRUDT
,LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.brnd_unt_cost_amt AS float64),4) AS numeric))AS string),'.',''),13,'0') AS BRND_MACPRC
,LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS numeric))AS string),'.',''),13,'0') AS GNRC_MACPRC
,prc.mac_apeal_cd AS MAC_APEAL, CHR(13) AS LAST
FROM
`anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_type_1_drug_pricing` prc
where DATE(process_ts)=current_date()
)
ORDER BY MACLIST, GPI, GPPC, NDC_LABEL, NDCPROD, NDCPKG, FROMDT;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_drug_hist_dedup`
AS SELECT
REC_EFF_DT
, REC_EXPRN_DT
, DRUG_HIST_GID
, PROD_GID
, DRUG_ID
,EFF_DT
,EXPRN_DT
,gnrc_drug_pkg_cd,
gpi_cd,
drug_lbl_nm,
mddb_multsrc_cd,
PBM_DRUG_MULTI_SRC_CD
FROM (
  SELECT REC_EFF_DT, REC_EXPRN_DT, DRUG_HIST_GID, PROD_GID, DRUG_ID,drug_lbl_nm,
  ROW_NUMBER() OVER (PARTITION BY PROD_GID, REC_EXPRN_DT ORDER BY DRUG_HIST_GID DESC) RNB ,
  EFF_DT, 
  EXPRN_DT,
  ROW_NUMBER() OVER (PARTITION BY PROD_GID, REC_EFF_DT ORDER BY DRUG_HIST_GID DESC) RNB2,
  gnrc_drug_pkg_cd,
  gpi_cd,
  mddb_multsrc_cd,
  PBM_DRUG_MULTI_SRC_CD
  FROM `anbc-prod.fdl_ent_cnfv_prod.V_DRUG_HIST`
  WHERE SRC_CD = 'D'AND STUS_CD = 'A') ABC
WHERE ABC.RNB = 1 and RNB2=1;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ucl_drug_current_pricing`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS SELECT
  mac_list_id
  , mac_gpi_cd
  , mac_gppc_cd
  , mac_ndc_lblr_id
  , mac_ndc_prod_cd
  , mac_ndc_pkg_cd
  , drug_id
  , ucl_seq_nbr
  , chg_pgm_nm
  , chg_user_nm
  , curr_ind
  , ucl_brnd_unt_cost_amt
  , ucl_gnrc_unt_cost_amt
  , ucl_mac_apeal_cd
  , mac_eff_dt
  , mac_exprn_dt
  , ucl_stus_cd
  , rec_add_ts
  , rec_chg_ts
  , src_add_dt
  , src_chg_ts
  , valid_gppc
FROM
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_drug_current_pricing`;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_ger_opt_price_approval`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.ger_opt_price_approval;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.CP_RUN_REVIEW_STATUS`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select * from pbm-mac-lp-prod-ai.ds_production_lp.CP_RUN_REVIEW_STATUS;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.price_reversal_rxclaim_export_stg`
OPTIONS(
  labels=[(""owner"", ""hari_nagisetty_cvs_health"")]
)
AS select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.price_reversal_rxclaim_export_stg;
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_aetna_drug_bounds_pricing_sf`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select
coalesce(bounds.mac_list_id, flr.vcml_id) as vcml_id,
coalesce(flr.mac_gpi_cd, flr.mac_gpi_cd) as mac_gpi_cd,
coalesce(flr.mac_gppc_cd, flr.mac_gppc_cd) as mac_gppc_cd,
coalesce(flr.drug_id, flr.drug_id) as drug_id,
case when flr.cap_amt is null then bounds.upper_bound
  when bounds.upper_bound is null then flr.cap_amt
  else LEAST(flr.cap_amt, bounds.upper_bound) end as cap_amt,
case when flr.floor_amt is null then bounds.lower_bound
  when bounds.lower_bound is null then flr.floor_amt
  else GREATEST(flr.floor_amt, bounds.lower_bound) end as floor_amt,
 
case when flr.cap_amt is null then 'Upper Bound'
  when bounds.upper_bound is null then 'Cap'
  when flr.cap_amt < bounds.upper_bound then 'Cap'
  else 'Upper Bound' end cap_category,
case when flr.floor_amt is null then 'Lower Bound'
  when bounds.lower_bound is null then 'Floor'
  when flr.floor_amt > bounds.lower_bound then 'Floor'
  else 'Lower Bound' end floor_category,
 
coalesce(flr.rec_effective_date, CURRENT_DATE) as rec_effective_date,
coalesce(flr.rec_expiration_date, '2039-12-31') as rec_expiration_date,
coalesce(flr.rec_curr_ind, 'Y') as rec_curr_ind
from
  (
    SELECT * FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_drug_floor_pricing`
    WHERE
      vcml_id in (
      select distinct vcml_id from `anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_vcml_reference`
      where customer_id in (select distinct customer_id from 
      `anbc-dev.fdl_gdp_ae_ent_stg_dev.prc_aetna_sf_factors_approved`)
      and rec_curr_ind = 'Y'
    )
  ) flr
FULL OUTER JOIN
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_cp_bounds` bounds
ON
  trim(bounds.mac_list_id) = trim(flr.vcml_id)
  AND trim(bounds.mac_gpi_cd) = trim(flr.mac_gpi_cd);
CREATE OR REPLACE VIEW `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_cmk_ucl_drug_override_pricing`
OPTIONS(
    labels=[("owner", "fdl_gdp_ae_de_team"),("data_owner_tenancy_name", "fdl-gdp-ae"), ("costcenter", "295301")],expiration_timestamp=Null)
AS select ovrd_lvl, customer_id, vcml_id, mac_gpi_cd, mac_gppc_cd, drug_id, ovrd_cost_amt, price_ovrd_cd, price_ovrd_amount as gnrc_price_ovrd_amt, null as brnd_price_ovrd_amt , price_ovrd_eff_dt, price_ovrd_exprn_dt, base_mac_list_id, base_cost_amt, base_eff_dt, base_exprn_dt, vcml_scale_factor, rec_add_user, rec_add_ts, rec_chg_user, rec_chg_ts, price_override_source, rxclaim_eff_dt, priceovrd_create_rxc_uploadfile_ind 
from `anbc-prod.fdl_ent_cnfv_prod.gms_ger_opt_vw_price_override_merge` ovd
union all
select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ucl_mfp_overrides;