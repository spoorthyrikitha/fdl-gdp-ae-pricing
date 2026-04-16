--base qc

INSERT INTO
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_base_qc_hist`
SELECT
  *
FROM (
  SELECT
    CASE
      WHEN UCL_GNRC_UNT_COST_AMT <> GNRC_Price_Ovrd_Amount THEN 'Generic price override not applied'
      WHEN UCL_BRND_UNT_COST_AMT <> BRND_Price_Ovrd_Amount THEN 'Brand price override not applied'
      WHEN base_mac_list_id IS NULL AND Base_Expn_Date <> date '2039-12-31' THEN 'Drug not on base MAC termed from VCML'
      WHEN VCML_MAC_LIST_ID IS NULL THEN 'Drug not on VCML'
      WHEN Base_Expn_Date <> date '2039-12-31' THEN 'Drug expiring on VCML'
      ELSE 'Price Mismatch needs additional research'
  END
    AS MISMATCH_DESCRIPTION,
    CUSTOMER_ID,
    CLIENT_NAME,
    PRICE_OVRD_EFF_DT,
    PRICE_OVRD_EXPRN_DT,
    OVRD_COMMENTS,
    BASE_MAC_LIST_ID,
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
    GNRC_CALC_VCML_DESC,
    BRND_CALC_VCML_DESC,
    MAX(GNRC_CALC_PRICE) AS MAX_GNRC_CALC_PRICE,
    MAX(BRND_CALC_PRICE) AS MAX_BRND_CALC_PRICE,
    MAX(SCALE_FACTOR) AS MAX_SCALE_FACTOR,
    MAX(GNRC_Price_Ovrd_Amount) AS MAX_GNRC_Price_Ovrd_Amount,
    MAX(BRND_Price_Ovrd_Amount) AS MAX_BRND_Price_Ovrd_Amount,
    MAX(FLOOR_PRICE) AS MAX_FLOOR_PRICE,
    MAX(CAP_PRICE) AS MAX_CAP_PRICE,
    MAX(UCL_GNRC_UNT_COST_AMT) AS MAX_UCL_GNRC_UNT_COST_AMT,
    MAX(UCL_BRND_UNT_COST_AMT) AS MAX_UCL_BRND_UNT_COST_AMT,
    MAX(VCML_GNRC_UNT_COST_AMT) AS MAX_VCML_GNRC_UNT_COST_AMT,
    MAX(VCML_BRND_UNT_COST_AMT) AS MAX_VCML_BRND_UNT_COST_AMT,
    CURRENT_DATETIME(),
    B.PROCESS_ID
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_base_qc_entry_logic` A
  INNER JOIN (
    SELECT
      DISTINCT PROCESS_ID,
      LOAD_DT
    FROM
      `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_qc_load_log`
    QUALIFY
      MAX(CAST (PROCESS_START_TIME AS datetime )) OVER(PARTITION BY PROCESS_NM) = CAST (PROCESS_START_TIME AS datetime )
      AND UPPER(TRIM(STATUS))='IN-PROGRESS' ) B
  ON
    1=1
  GROUP BY
    UCL_GNRC_UNT_COST_AMT,
    GNRC_Price_Ovrd_Amount,
    UCL_BRND_UNT_COST_AMT,
    BRND_Price_Ovrd_Amount,
    base_mac_list_id,
    Base_Expn_Date,
    VCML_MAC_LIST_ID,
    CUSTOMER_ID,
    CLIENT_NAME,
    PRICE_OVRD_EFF_DT,
    PRICE_OVRD_EXPRN_DT,
    OVRD_COMMENTS,
    BASE_MAC_LIST_ID,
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
    GNRC_CALC_VCML_DESC,
    BRND_CALC_VCML_DESC,
    B.PROCESS_ID ) A
WHERE
  MISMATCH_DESCRIPTION NOT IN ('Price Mismatch needs additional research');
INSERT INTO
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_base_qc`
SELECT
  DISTINCT MISMATCH_DESCRIPTION,
  CUSTOMER_ID,
  CLIENT_NAME,
  PRICE_OVRD_EFF_DT,
  PRICE_OVRD_EXPRN_DT,
  OVRD_COMMENTS,
  BASE_MAC_LIST_ID,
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
  GNRC_CALC_VCML_DESC,
  BRND_CALC_VCML_DESC,
  MAX_GNRC_CALC_PRICE,
  MAX_BRND_CALC_PRICE,
  MAX_SCALE_FACTOR,
  MAX_GNRC_Price_Ovrd_Amount,
  MAX_BRND_Price_Ovrd_Amount,
  MAX_FLOOR_PRICE,
  MAX_CAP_PRICE,
  MAX_UCL_GNRC_UNT_COST_AMT,
  MAX_UCL_BRND_UNT_COST_AMT,
  MAX_VCML_GNRC_UNT_COST_AMT,
  MAX_VCML_BRND_UNT_COST_AMT,
  INSERT_DATETIME,
  PROCESS_ID
FROM
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_base_qc_hist`
WHERE
  DATE(INSERT_DATETIME) = CURRENT_DATE();
DELETE
FROM
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_base_qc`
WHERE
  DATE(INSERT_DATETIME) < CURRENT_DATE - 14;


---VCML QC

--VCML QC Report 
--inserting INTO VCML QC HIST TABLE 
insert INTO `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_vcml_qc_hist`
SELECT
  DISTINCT a11.Description AS mismatch_description,
  a11.BASE_MAC_LIST_ID AS base_mac_list_id,
  a11.VCML_ID AS vcml_id,
  a12.GPI_DESC AS drug_gpi_description,
  a11.VCML_GPI AS vcml_gpi,
  a11.VCML_GPPC AS vcml_gppc,
  a11.VCML_NDC AS vcml_ndc,
  a11.BASE_GPI AS base_gpi,
  a11.BASE_NDC AS base_ndc,
  CAST(a11.VCML_EFF_DT AS string) AS vcml_eff_date,
  CAST(a11.VCML_EXPRN_DT AS string) AS vcml_exprn_dt,
  CAST(a11.BASE_EXPRN_DT AS string) AS base_exprn_dt,
  CAST(a11.VCML_UCL_BRND_UNT_COST_AMT AS string) AS vcml_ucl_brnd_unt_cost_amt,
  CAST(a11.VCML_UCL_GNRC_UNT_COST_AMT AS string) AS vcml_ucl_gnrc_unt_cost_amt,
  CURRENT_DATETIME() AS insert_datetime,
  B.PROCESS_ID AS process_id
FROM
  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_vcml_qc_entry_logic` a11
INNER JOIN (
  SELECT
    DISTINCT PROCESS_ID,
    LOAD_DT
  FROM
   `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_qc_load_log`
  QUALIFY
    MAX(CAST (PROCESS_START_TIME AS datetime )) OVER(PARTITION BY PROCESS_NM) = CAST (PROCESS_START_TIME AS datetime )
    AND UPPER(TRIM(STATUS))='IN-PROGRESS' ) B
ON
  1=1
LEFT OUTER JOIN
  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_gpi_desc` a12
ON
  a11.VCML_GPI = a12.GPI_CD
LEFT OUTER JOIN
  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_drug_denorm` a13
ON
  a11.VCML_NDC = a13.Drug_ID
WHERE
  a11.Description IS NOT NULL ; 
  
--inserting INTO VCML QC TABLE 
insert INTO `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_vcml_qc`
SELECT
  mismatch_description,
  base_mac_list_id,
  vcml_id,
  drug_gpi_description,
  vcml_gpi,
  vcml_gppc,
  vcml_ndc,
  base_gpi,
  base_ndc,
  vcml_eff_date,
  vcml_exprn_dt,
  base_exprn_dt,
  vcml_ucl_brnd_unt_cost_amt,
  vcml_ucl_gnrc_unt_cost_amt,
  insert_datetime,
  process_id
FROM
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_vcml_qc_hist`
WHERE
  DATE(INSERT_DATETIME) = CURRENT_DATE(); 
  
  
  --deleting records older than 15 days
DELETE
FROM
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_vcml_qc`
WHERE
  DATE(insert_datetime) < CURRENT_DATE - 14;


  ---text qc

              --TEXT QC
            --inserting into VCML QC HIST table
            insert into `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_text_qc_hist`
            SELECT  a11.created_text_file_name AS text_file_name,
                a11.mismatch_description AS mismatch_description,
                a11.customer_id,
                a11.customer_name ,
                a11.base_mac_list_id,
                a11.vcml_mac_list_id,
                a11.chnl_ind,
                a11.GPI,
                a11.GPPC,
                a11.NDC_LABEL,
                a11.NDC_PROD,
                a11.NDC_PKG,
                a11.DRUG_ID,
                a12.DRUG_BRND_NM,
                a12.DRUG_LBL_NM,
                a11.base_src_chg_pgm_nm,
                a11.base_src_chg_user_nm,
                a11.base_curr_ind,
                a11.base_ucl_stus_cd,
                a11.vcml_src_chg_pgm_nm,
                a11.vcml_src_chg_user_nm,
                a11.vcml_curr_ind,
                a11.vcml_mac_stus_cd,
                a11.text_rec_eff_dt AS VCML_Ref_Eff_Date,
                a11.text_rec_exprn_dt AS VCML_Ref_Expn_Date,
                a11.text_eff_dt AS TEXT_FILE_EFF_DT,
                a11.text_exprn_dt AS TEXT_FILE_EXPRN_DT,
                a11.vcml_eff_dt AS VCML_Effective_Date,
                a11.vcml_exprn_dt AS VCML_Expiration_Date,
                a11.base_eff_dt AS Base_Eff_Date,
                a11.base_exprn_dt AS Base_Expn_Date,
                a13.GPI_DESC,
                a11.calc_vcml_brnd_desc,
            a11.calc_vcml_gnrc_desc,
            Max(a11.vucl_brnd_calc_price) AS vucl_brnd_calc_price,
            Max(a11.vucl_brnd_calc_price) AS vucl_brnd_calc_price,
                Max(a11.base_brnd_mac_price) AS base_brnd_mac_price,
            Max(a11.base_gnrc_mac_price) AS base_gnrc_mac_price,
                Max(a11.calc_vcml_brnd_mac_price) AS BRND_CALCULATED_VCML_PRICE,
            Max(a11.calc_vcml_gnrc_mac_price) AS BRND_CALCULATED_VCML_PRICE,
                Max(a11.cap_price) AS CAP_PRICE,
                Max(a11.floor_price) AS FLOOR_PRICE,
                max(a11.brnd_price_ovrd_amt) as BRND_OVERRIDE_PRICE,
            max(a11.gnrc_price_ovrd_amt) as GNRC_OVERRIDE_PRICE,
                Max(a11.scale_factor) AS SCALE_FACTOR,
   current_datetime() as insert_datetime,
   B.PROCESS_ID as process_id
            FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_text_qc_second_entry_logic` a11
            INNER JOIN 
				(
				select distinct PROCESS_ID , LOAD_DT
				from
				`anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_qc_load_log`   
				qualify max(cast (PROCESS_START_TIME as datetime )) over(partition by PROCESS_NM) = cast (PROCESS_START_TIME as datetime )
				and upper(trim(STATUS))='IN-PROGRESS'
				 ) B ON 1=1
                LEFT JOIN `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_drug_denorm` a12
                ON    (a11.DRUG_ID = a12.Drug_ID)
                LEFT JOIN `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_gpi_desc` a13
                ON    (a11.GPI = a13.GPI_CD)
            GROUP BY all;
            --inserting into TEXT QC table
            insert into `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_text_qc`
            SELECT 
                text_file_name,
                mismatch_description AS mismatch_description,
                customer_id,
                customer_name ,
                base_mac_list_id,
                vcml_mac_list_id,
                chnl_ind,
                GPI,
                GPPC,
                NDC_LABEL,
                NDC_PROD,
                NDC_PKG,
                DRUG_ID,
                DRUG_BRND_NM,
                DRUG_LBL_NM,
                base_src_chg_pgm_nm,
                base_src_chg_user_nm,
                base_curr_ind,
                base_ucl_stus_cd,
                vcml_src_chg_pgm_nm,
                vcml_src_chg_user_nm,
                vcml_curr_ind,
                vcml_mac_stus_cd,
                VCML_Ref_Eff_Date,
                VCML_Ref_Expn_Date,
                TEXT_FILE_EFF_DT,
                TEXT_FILE_EXPRN_DT,
                VCML_Effective_Date,
                  VCML_Expiration_Date,
                Base_Eff_Date,
             Base_Expn_Date,
                GPI_DESC,
                calc_vcml_brnd_desc,
                calc_vcml_gnrc_desc,
                vucl_brnd_calc_price,
                vucl_brnd_calc_price,
                base_brnd_mac_price,
                base_gnrc_mac_price,
                BRND_CALCULATED_VCML_PRICE,
                BRND_CALCULATED_VCML_PRICE,
                CAP_PRICE,
                FLOOR_PRICE,
                BRND_OVERRIDE_PRICE,
                GNRC_OVERRIDE_PRICE,
                SCALE_FACTOR,
                insert_datetime,
                process_id
            FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_text_qc_hist`
            WHERE DATE(INSERT_DATETIME) = CURRENT_DATE();    
            
           --deleting records older than 15 days
            DELETE FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_text_qc`
            WHERE date(insert_datetime) < CURRENT_DATE - 14; 


            --------------------------

            CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_drugs_getting_termed_entry_logic`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
SELECT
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


    --------------------------------------------


    CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_maclist_with_less_drugs_entry_logic`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
SELECT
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


  ----------------


  CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_maclist_wrong_db_entry_logic`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
SELECT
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


    ---------------

    CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_vcml_base_drugcount_entry_logic`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
SELECT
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
--------

--GER Surveillance Reports : Active MAC Lists with less than 10 Drugs
--inserting into QC HIST table
insert into `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_vcml_base_drugcount_hist`
WITH
  VCML_Drugs AS (
  SELECT
    DISTINCT r1.VCML_ID AS VCML_ID,
    r1.VCML_Drugs AS VCML_Drug_Count
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_vcml_base_drugcount_entry_logic` r1 ),
  Base_MAC_Drugs AS (
  SELECT
    r1.VCML_ID AS VCML_ID,
    r1.BASE_MAC_LIST_ID AS BASE_MAC_LIST_ID,
    r1.Base_Drugs AS Base_MAC_Drug_Count,
    r1.Delta AS basemac_vcml_difference,
    r1.Percent_Delta AS Percent_Delta
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_vcml_base_drugcount_entry_logic` r1 )
SELECT
  base.VCML_ID AS vcml_id,
  base.BASE_MAC_LIST_ID AS base_mac_list_id,
  CAST(vcml.VCML_Drug_Count AS string) AS vcml_drug_count,
  CAST(base.Base_MAC_Drug_Count AS string) AS base_mac_drug_count,
  CAST(base.basemac_vcml_difference AS string) AS basemac_vcml_difference,
  current_datetime as insert_datetime,
   B.PROCESS_ID as process_id
FROM
  Base_MAC_Drugs base
  INNER JOIN 
				(
				select distinct PROCESS_ID , LOAD_DT
				from
				`anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_qc_load_log`  
				qualify max(cast (PROCESS_START_TIME as datetime )) over(partition by PROCESS_NM) = cast (PROCESS_START_TIME as datetime )
				and upper(trim(STATUS))='IN-PROGRESS'
				 ) B ON 1=1
JOIN
  VCML_Drugs vcml
ON
  base.VCML_ID = vcml.VCML_ID
WHERE
  ABS(base.Percent_Delta) >= 0.8;
--inserting into QC table
insert into `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_vcml_base_drugcount`
SELECT
  vcml_id,
  base_mac_list_id,
  vcml_drug_count,
  base_mac_drug_count,
  basemac_vcml_difference,
  insert_datetime,
  process_id
FROM
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_vcml_base_drugcount_hist`
    WHERE DATE(INSERT_DATETIME) = CURRENT_DATE(); 
--deleting records older than 15 days
DELETE FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_vcml_base_drugcount`
WHERE date(insert_datetime) < CURRENT_DATE - 14;
--GER Surveillance Reports :Active VCMLs where high % of drugs are terming in the near future
--inserting into QC HIST table
insert into `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_drugs_getting_termed_hist`
 SELECT
  r2.VCML_ID AS vcml_id,
  CAST(r2.MAC_EXPRN_DT AS string) AS mac_exprn_dt,
  CAST(r2.Drugs_Expiring AS string) AS drugs_expiring,
  CAST(r2.Total_Drugs AS string) AS total_drugs,
  CAST(r2.Percent_Expiring AS string) AS percent_expiring,
  current_datetime() as insert_datetime,
  B.PROCESS_ID as process_id
FROM
 `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_drugs_getting_termed_entry_logic` r2
 INNER JOIN 
				(
				select distinct PROCESS_ID , LOAD_DT
				from
				`anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_qc_load_log`  
				qualify max(cast (PROCESS_START_TIME as datetime )) over(partition by PROCESS_NM) = cast (PROCESS_START_TIME as datetime )
				and upper(trim(STATUS))='IN-PROGRESS'
				 ) B ON 1=1
WHERE
  r2.Percent_Expiring > 50 ;
--inserting into QC table
insert into  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_drugs_getting_termed`
 SELECT
  vcml_id,
  mac_exprn_dt,
  drugs_expiring,
  total_drugs,
  percent_expiring,
  insert_datetime,
  process_id
FROM
 `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_drugs_getting_termed_hist`
WHERE DATE(INSERT_DATETIME) = CURRENT_DATE(); 
--deleting records older than 15 days
DELETE FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_drugs_getting_termed`
WHERE date(insert_datetime) < CURRENT_DATE - 14;





--GER Surveillance Reports : MAC List in Wrong Database
--inserting into QC HIST table
insert into  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_wrong_db_hist`
SELECT
  Mac_List_Flag AS anthem_mac_list_error_message,
  Mac_List_Id AS mac_list_id_basemac,
  current_datetime() as insert_datetime,
  B.PROCESS_ID as process_id
FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_maclist_wrong_db_entry_logic` r
INNER JOIN 
				(
				select distinct PROCESS_ID , LOAD_DT
				from
				`anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_qc_load_log`  
				qualify max(cast (PROCESS_START_TIME as datetime )) over(partition by PROCESS_NM) = cast (PROCESS_START_TIME as datetime )
				and upper(trim(STATUS))='IN-PROGRESS'
				 ) B ON 1=1
WHERE
  r.Mac_List_Flag = 'MAC List may belong to Anthem';
--inserting into QC table
insert into  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_wrong_db`
SELECT
  anthem_mac_list_error_message,
  mac_list_id_basemac,
  insert_datetime,
  process_id
FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_wrong_db_hist`
WHERE DATE(INSERT_DATETIME) = CURRENT_DATE();
--deleting records older than 15 days
DELETE FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_wrong_db`
WHERE date(insert_datetime) < CURRENT_DATE - 14;





--GER Surveillance Reports : Active VCMLs that have different drug count than Base MAC
--inserting into QC table
insert into `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_with_less_drugs_hist`
SELECT a.*,
   B.PROCESS_ID as process_id 
from  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_sur_maclist_with_less_drugs_entry_logic` a 
INNER JOIN 
				(
				select distinct PROCESS_ID , LOAD_DT
				from
				`anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_qc_load_log`  
				qualify max(cast (PROCESS_START_TIME as datetime )) over(partition by PROCESS_NM) = cast (PROCESS_START_TIME as datetime )
				and upper(trim(STATUS))='IN-PROGRESS'
				 ) B ON 1=1;
--inserting into QC table
insert into  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_with_less_drugs`
SELECT *
from  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_with_less_drugs_hist`
WHERE DATE(INSERT_DATETIME) = CURRENT_DATE();
--deleting records older than 15 days
DELETE FROM  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_with_less_drugs`
WHERE date(insert_datetime) < CURRENT_DATE - 14;


-----------------------------------------------


