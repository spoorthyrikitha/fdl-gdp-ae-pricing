from google.cloud import bigquery
cl=bigquery.Client()
sql="""

select distinct dtst_nm,tbl_nm
from anbc-test.fdl_ent_abc_test.fdp_job_dtl_cntrl_mtdt
where grp_prcs_nm='truecost'

"""
sql_job = cl.query(sql)
for row in sql_job:
    print(dict(row))


SELECT ddl
FROM `anbc-test.fdl_gdp_ae_ent_enr_test.INFORMATION_SCHEMA.TABLES`
WHERE table_name in('prc_tru_pricing_qc_load_log','prc_tru_pricing_sur_maclist_with_less_drugs_hist',
'prc_tru_pricing_sur_maclist_wrong_db','prc_tru_pricing_text_qc_hist','prc_tru_pricing_base_qc_hist',
'prc_tru_pricing_sur_drugs_getting_termed','prc_tru_pricing_vcml_qc','prc_tru_pricing_sur_vcml_base_drugcount',
'prc_tru_pricing_sur_maclist_wrong_db_hist','prc_tru_pricing_base_qc','prc_tru_pricing_text_qc',
'prc_tru_pricing_vcml_qc_hist','prc_tru_pricing_sur_vcml_base_drugcount_hist','prc_tru_pricing_sur_drugs_getting_termed_hist',
'prc_tru_pricing_sur_maclist_with_less_drugs','v_gpi_desc','v_drug_denorm',
'v_prc_tru_pricing_sur_drugs_getting_termed_entry_logic','v_prc_tru_pricing_sur_vcml_base_drugcount_entry_logic',
'v_prc_tru_pricing_sur_maclist_with_less_drugs_entry_logic','v_prc_tru_pricing_vcml_qc_entry_logic',
'v_prc_tru_pricing_text_qc_second_entry_logic','v_prc_tru_pricing_base_qc_entry_logic',
'v_prc_tru_pricing_sur_maclist_wrong_db_entry_logic'
)

CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_qc_load_log`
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
  expiration_timestamp=null,
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
);

CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_sur_maclist_wrong_db`
(
  anthem_mac_list_error_message STRING,
  mac_list_id_basemac STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
   
  expiration_timestamp= null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_sur_drugs_getting_termed`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_sur_vcml_base_drugcount_hist`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_sur_maclist_with_less_drugs_hist`
(
  MAC_LIST_ID STRING,
  DRUG_ID_COUNT STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_text_qc`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_base_qc`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_sur_maclist_with_less_drugs`
(
  MAC_LIST_ID STRING,
  DRUG_ID_COUNT STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_sur_maclist_wrong_db_hist`
(
  anthem_mac_list_error_message STRING,
  mac_list_id_basemac STRING,
  insert_datetime DATETIME,
  process_id STRING
)
OPTIONS(
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_text_qc_hist`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_base_qc_hist`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_sur_vcml_base_drugcount`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_sur_drugs_getting_termed_hist`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_vcml_qc`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_qc_load_log`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 
 CREATE TABLE `anbc-test.fdl_gdp_ae_ent_enr_test.prc_tru_pricing_vcml_qc_hist`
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
   
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
); 



-------------------------------------
--views
SELECT ddl
FROM `anbc-test.fdl_gdp_ae_ent_enrv_test.INFORMATION_SCHEMA.TABLES`
WHERE table_name in('v_gpi_desc','v_drug_denorm','v_prc_tru_pricing_sur_drugs_getting_termed_entry_logic','v_prc_tru_pricing_sur_vcml_base_drugcount_entry_logic','v_prc_tru_pricing_sur_maclist_with_less_drugs_entry_logic','v_prc_tru_pricing_vcml_qc_entry_logic','v_prc_tru_pricing_text_qc_second_entry_logic','v_prc_tru_pricing_base_qc_entry_logic','v_prc_tru_pricing_sur_maclist_wrong_db_entry_logic'
)


CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_gpi_desc`
OPTIONS(
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
)
AS select * from `edp-prod-pbmstorage.edp_pbm_core_cnsv.V_GPI_DESC`; 
 CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_drug_denorm`
OPTIONS(
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
)
AS SELECT * FROM `edp-prod-pbmstorage.edp_pbm_core_cnsv.V_DRUG_DENORM`; 
 CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_pricing_sur_maclist_with_less_drugs_entry_logic`
OPTIONS(
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
)
AS SELECT
  mac.MAC_LIST_ID,
  CAST(COUNT(mac.DRUG_ID) AS string) AS DRUG_ID_COUNT, current_datetime() as insert_datetime
FROM
  `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists` mac
JOIN
  `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_cmk_lp_psot_ger_opt_vcml_reference`  ref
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
  `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists` mac
JOIN
  `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_cmk_lp_psot_ger_opt_vcml_reference`  ref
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
 CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_pricing_sur_vcml_base_drugcount_entry_logic`
OPTIONS(
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
)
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
        `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists`  a
    JOIN
     `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_cmk_lp_psot_ger_opt_vcml_reference`  b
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
        `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists` 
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
 CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_pricing_sur_maclist_wrong_db_entry_logic`
OPTIONS(
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
)
AS SELECT
    DISTINCT mac.Mac_List_Id AS Mac_List_Id,
    CASE
      WHEN ( LENGTH(mac.Mac_List_Id) >8 AND (mac.Mac_List_Id LIKE 'MAC6%' OR mac.Mac_List_Id LIKE 'MAC7%' OR mac.Mac_List_Id LIKE 'MAC8%' OR mac.Mac_List_Id LIKE 'MAC9%') AND mac.Mac_List_Id <> 'MAC6500' ) THEN 'MAC List may belong to Anthem'
      ELSE 'MAC List may not belong to Anthem'
  END
    AS Mac_List_Flag
  FROM
    `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists` mac
  WHERE
    mac.CURR_IND = 'Y'; 
 CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_pricing_sur_drugs_getting_termed_entry_logic`
OPTIONS(
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
)
AS SELECT
    a.VCML_ID,
    c.MAC_EXPRN_DT,
    c.drugs AS Drugs_Expiring,
    d.drugs AS Total_Drugs,
    CAST(CAST ((c.drugs/d.drugs) * 100 AS STRING FORMAT ('09999.99999') ) AS FLOAT64) AS PERCENT_EXPIRING
  FROM
    `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_cmk_lp_psot_ger_opt_vcml_reference` a
  JOIN (
    SELECT
      mac_list_id,
      MAC_EXPRN_DT,
      COUNT(*) AS drugs
    FROM
      `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists`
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
      `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists`
    GROUP BY
      MAC_LIST_ID ) d
  ON
    c.MAC_LIST_ID = d.MAC_LIST_ID
  WHERE
    MAC_EXPRN_DT > Current_Date
    AND mac_exprn_dt <> '2039-12-31'
    AND rec_Curr_Ind = 'Y'
    AND a.vcml_id LIKE 'TRU%'; 
 
 
 
 CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_pricing_base_qc_entry_logic`
OPTIONS(
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
)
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
OVD.GNRC_Price_Ovrd_Amount,
OVD.BRND_Price_Ovrd_Amount,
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
  case when BMAC.mac_gppc_cd = '********' then coalesce(pcd.pcd_price_category, case when BMAC.UCL_BRND_UNT_COST_AMT <> 0 
  then dp.gms_drug_price_type else 'Base' end)   else 'Base'
  end as BRND_PRC_CATEGORY_1,
case when BMAC.mac_gppc_cd = '********' then coalesce(pcd.pcd_price_category, case when BMAC.UCL_GNRC_UNT_COST_AMT <> 0 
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
    FROM  `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_cmk_lp_psot_ger_opt_vcml_reference`  VCML
    INNER JOIN `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists`   H 
    ON (H.MAC_LIST_ID = VCML.Base_MAC_List_ID) 
  
                WHERE H.CURR_IND = 'Y'
                AND H.UCL_STUS_CD = 'A'
                AND VCML.REC_CURR_IND ='Y'
                AND H.MAC_EXPRN_DT > CURRENT_DATE
                AND VCML.VCML_ID LIKE 'TRU%'


    ) BMAC
LEFT JOIN `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists`   VCML
                  ON  BMAC.VCML_ID = VCML.MAC_LIST_ID 
                  AND BMAC.MAC_GPI_CD = VCML.MAC_GPI_CD
                  AND BMAC.MAC_GPPC_CD = VCML.MAC_GPPC_CD
                  AND BMAC.MAC_NDC_LBLR_ID = VCML.MAC_NDC_LBLR_ID 
                  AND BMAC.MAC_NDC_PROD_CD = VCML.MAC_NDC_PROD_CD 
                  AND BMAC.MAC_NDC_PKG_CD = VCML.MAC_NDC_PKG_CD
                  AND VCML.UCL_STUS_CD = 'A' 
                  AND VCML.CURR_IND = 'Y'
                  
                  
LEFT JOIN (SELECT * FROM `anbc-test.fdl_gdp_ae_ent_enr_test.prc_cmk_drug_floor_pricing` WHERE VCML_ID LIKE 'TRU%') PR  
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
FROM  `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_lp_cust_override_pricing` OV WHERE VCML_ID LIKE 'TRU%' ) OVD
ON (            BMAC.VCML_ID = OVD.VCML_ID
            AND BMAC.MAC_GPI_CD = OVD.MAC_GPI_CD
            AND BMAC.MAC_GPPC_CD = OVD.MAC_GPPC_CD
            AND (BMAC.MAC_NDC_LBLR_ID||BMAC.MAC_NDC_PROD_CD||BMAC.MAC_NDC_PKG_CD) = OVD.DRUG_ID
            AND CAST (VCML.SRC_CHG_TS as date) BETWEEN OVD.Price_Ovrd_Eff_DT AND OVD.Price_Ovrd_Exprn_DT
AND CAST (OVD.REC_ADD_TS AS DATE) < CAST (BMAC.XW_REC_ADD_TS AS DATE)
AND CAST (OVD.PRICE_OVRD_EXPRN_DT AS DATE) >= CURRENT_DATE
           
)

LEFT JOIN `anbc-pss-test.de_gms_enrv_pss_test.v_tru_cmk_pcd_drug_price` pcd
on pcd.customer_id = BMAC.customer_id
and pcd.gpi = bmac.mac_gpi_cd


LEFT JOIN `anbc-pss-test.de_gms_enrv_pss_test.v_gms_drug_price_used` dp
on dp.gpi_cd = BMAC.mac_gpi_cd

LEFT JOIN anbc-pss-test.fdm_cnfv_pss_test.v_gpi_desc GPI_DESC  -- Nagaraj to provide an update on this 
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
 CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_pricing_text_qc_second_entry_logic`
OPTIONS(
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
)
AS SELECT
  x.created_text_file_name,
  CASE
    WHEN x.vucl_brnd_calc_price < x.floor_price OR x.vucl_gnrc_calc_price < x.floor_price THEN 'Floor price not applied'
    WHEN x.vucl_brnd_calc_price <> b.BRND_Price_Ovrd_Amount
  OR x.vucl_gnrc_calc_price <> b.GNRC_Price_Ovrd_Amount THEN 'Price override not applied'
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
  `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_pricing_text_qc_first_entry_logic` x
LEFT JOIN
  `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_lp_cust_override_pricing` b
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
 
 
 
 CREATE VIEW `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_tru_pricing_vcml_qc_entry_logic`
OPTIONS(
  expiration_timestamp=null,
  labels=[('owner', 'aboorva_sathishkumar_cvshealth_com')]
)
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
       from  `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists` a
       join `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_cmk_lp_psot_ger_opt_vcml_reference` v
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
       from  `anbc-test.fdl_gdp_ae_ent_enrv_test.v_tru_cmk_unit_cost_lists` a
       join `anbc-test.fdl_gdp_ae_ent_enrv_test.v_prc_cmk_lp_psot_ger_opt_vcml_reference` v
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


       
