--step1
--TRUNCATE table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved`
--INSERT INTO `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved`
SELECT
  DISTINCT
  TRIM(a.maclist) as mac_list_id,
  TRIM(a.gpi) as mac_gpi_cd,
  TRIM(a.gppc) as mac_gppc_cd,
  TRIM(a.ndc11) as drug_id,
  TRIM(a.name) as name,
  parse_date('%Y%m%d', TRIM(a.effdate)) as eff_date,
  parse_date('%Y%m%d', TRIM(a.termdate)) as exprn_date,
  CAST (a.BRND_MACPRC AS numeric) as brnd_macprc,  
  CAST (a.GNRC_MACPRC AS numeric) as gnrc_macprc, 
  CAST(a.BRND_CurrentMAC AS numeric) as brnd_currentmac,  
  CAST(a.GNRC_CurrentMAC AS numeric) as gnrc_currentmac,   
  TRIM(a.client_name,"'") as customer_id,    
  a.timestamp as ds_timestamp,   
  a.at_run_id as run_id,
  "1234567893" as process_gid,  -- Generated in the DAG for every run
  'LP PSOT' as process_name,
  CURRENT_TIMESTAMP() as process_ts
FROM
 `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_price_recomendations` a
INNER JOIN (
  SELECT
    r.*,
    RANK() OVER (PARTITION BY run_id ORDER BY dm_begn_dtm DESC ) AS rank
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_pm_run_review_status` r) rs
ON
  TRIM(a.at_run_id)=TRIM(rs.run_id)
INNER JOIN
  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_pm_cnp_client_run_specific_info` cnp
ON
  rs.run_id = cnp.run_id
WHERE
  rs.rank=1
  AND FORMAT_DATE("%Y%m%d",rs.dm_begn_dtm) >= FORMAT_DATE("%Y%m%d",DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 20 day))
  AND LOWER(TRIM(rs.status))='approved'
  AND rs.run_id NOT IN (
  SELECT
    DISTINCT run_id
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_lp_audit_log`   -- can we have One Audit log for all the runs??
  WHERE
    load_success='SUCCESS' -- and process_gid <> '1745866914'
    ) 
  --AND run_id LIKE 'UCL%'
  ; 

--select * from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved 

--89947
--5,326,003 
--900,627 
--delete  from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check` where  process_gid=  "1234567893"




--step 1.1
--INSERT INTO  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved_hist` 
select * from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved`;





--select distinct process_gid from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check` where  process_gid=  "1234567893" 
 --GROUP BY 1



--step2
--insert into `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`
SELECT
  customer_id,     
  maclist,
  gpi,
  gppc,
  ndc11,
  name,
  effdate,
  termdate,
  brnd_macprc,
  gnrc_macprc,
  brnd_currentmac,
  gnrc_currentmac,
  run_id,
  process_gid,
  insert_ts,
  pricing_qc_status AS qc_status,
  multi_run_status,
  overlap_run_status,
  termed_status,
  hard_locked_status,
  excluded_status,
  future_dated_status,
  
CASE
    WHEN (pricing_qc_status IS NOT NULL OR multi_run_status IS NOT NULL OR overlap_run_status IS NOT NULL OR hard_locked_status IS NOT NULL) THEN 'Y'
    ELSE 'N'
  END AS qc_failed_ind, --WHOLE RUN ID
  --'Y' as valid_record_ind
  CASE
    WHEN (pricing_qc_status IS NULL AND multi_run_status IS NULL AND overlap_run_status IS NULL AND hard_locked_status IS NULL
          AND termed_status IS NULL AND excluded_status IS NULL AND future_dated_status IS NULL) THEN 'Y'
    ELSE 'N'
  END AS valid_record_ind

FROM (
  SELECT
    lp.customer_id,
    maclist,
    gpi,
    gppc,
    ndc11,
    name,
    effdate,
    termdate,
    brnd_macprc,
    gnrc_macprc,
    brnd_currentmac,
    gnrc_currentmac,
    --VCML_PRC.mac_cost_amt AS vcml_mac_prc,
    run_id,
    process_gid,
    insert_ts,
    CASE
     WHEN maclist IS NOT NULL AND LENGTH(maclist)<=10 AND gpi IS NOT NULL AND LENGTH(GPI)=14 AND LENGTH(GPPC)=8 AND LENGTH(ndc11)=11 AND LENGTH(COALESCE(name,''))<=10 
				--AND REGEXP_CONTAINS(EFFDATE, r'^[0-9]{8}$') AND REGEXP_CONTAINS(TERMDATE,r'^[0-9]{8}$') 
			    AND (BRND_MACPRC >= 0 OR BRND_MACPRC is NULL) AND (GNRC_MACPRC IS NULL OR GNRC_MACPRC >= 0 )
				AND (BRND_CurrentMAC IS NULL OR BRND_CurrentMAC >= 0)AND(GNRC_CurrentMAC IS NULL OR GNRC_CurrentMAC >= 0) THEN NULL
      ELSE 'pricing column values are either null or invalid'
  END
    AS pricing_qc_status, --'FAILED DUE TO ONE OR MORE PRCING ERRORS'
    CASE
      WHEN COUNT(run_id) OVER (PARTITION BY (lp.customer_id || maclist || gpi || gppc || ndc11) ORDER BY run_id ) > 1 THEN 'Same Client exists with multiple run_ids'
      ELSE NULL
  END
    AS multi_run_status,
    CASE
      WHEN lp.customer_id  IN ( SELECT DISTINCT client_name FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_lp_audit_log` WHERE DATE(timestamp) >= CURRENT_DATE - 1 AND Load_success = 'SUCCESS' ) THEN 'Client already processed Today or Yesterday'
      ELSE NULL
  END
    AS overlap_run_status,
    CASE
      WHEN BASE_PRC.mac_exprn_dt <= CURRENT_DATE() THEN 'DRUG EXPIRED ON BASE MAC'
      WHEN VCML_REF.VCML_ID IS NULL THEN 'VCML IS TERMED IN REFERENCE TABLE'
      WHEN BASE_PRC.MAC_LIST_ID IS NULL THEN 'GPI/DRUG ID not found in BASE MAC'
      ELSE NULL
  END
    AS termed_status,
    CASE
      WHEN lp.customer_id IN ( SELECT DISTINCT client_code FROM `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_hard_locked_clients` WHERE hard_lock_client_flag = 'Y' ) THEN 'Rejected - Hard Locked Client'
      ELSE NULL
  END
    AS hard_locked_status,
    CASE
      WHEN FORMAT_DATE ("%Y%m%d", HIST.CREATE_DATETIME) >= FORMAT_DATE ("%Y%m%d", DATE_SUB (RV.RUN_Date, INTERVAL 2 day)) THEN 'Y'
      ELSE NULL
  END
    AS excluded_status,
    CASE
      WHEN VCML_PRC.MAC_EFF_DT > CURRENT_DATE THEN 'Y'
      ELSE NULL
  END
    AS future_dated_status
  FROM
     `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved` LP  
  LEFT JOIN
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_vcml_reference` VCML_REF
  ON
    LP.MACLIST = VCML_REF.VCML_ID
    AND VCML_REF.rec_curr_ind = 'Y'
  LEFT JOIN
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_base_mac_lists` BASE_PRC -- added SNAPSHOT TABLE
  ON
    VCML_REF.Base_MAC_List_ID = BASE_PRC.MAC_LIST_ID
    AND LP.GPI = BASE_PRC.MAC_GPI_CD
    AND LP.GPPC = BASE_PRC.MAC_GPPC_CD
    AND LP.NDC11 = BASE_PRC.DRUG_ID
    AND BASE_PRC.VALID_GPPC = 'Y'
    --AND BASE_PRC.load_date = current_date - 7
  LEFT JOIN
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_base_mac_lists` VCML_PRC -- added SNAPSHOT TABLE
  ON
    LP.MACLIST = VCML_PRC.MAC_LIST_ID
    AND LP.GPI = VCML_PRC.MAC_GPI_CD
    AND LP.GPPC = VCML_PRC.MAC_GPPC_CD
    AND LP.NDC11 = VCML_PRC.DRUG_ID
    AND VCML_PRC.VALID_GPPC = 'Y'
    --AND VCML_PRC.load_date = current_date 
  LEFT JOIN (
    SELECT
      DISTINCT
    MACLIST AS HIST_MACLIST,
    GPI AS HIST_GPI,
    GPPC AS HIST_GPPC,
    NDCLABEL,
    NDCPROD,
    NDCPKG,
    CREATED_TEXT_FILE_NAME,
    CREATE_DATETIME
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_output_text_files_hist`
  WHERE
    CREATED_TEXT_FILE_NAME LIKE 'ger_daily_maintenance_%'
    AND DATE (CREATE_DATETIME) >= DATE ( (
      SELECT
        MIN(run_date)
      FROM (
        SELECT
          run_id,
          run_date,
          status
        FROM
          `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_pm_run_review_status`)
      WHERE
        run_id IN (
        SELECT
          DISTINCT run_id
        FROM
          `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved`  )
        AND status = 'Approved'
      LIMIT
        1 ) ) ) HIST
ON
  TRIM(HIST.HIST_MACLIST) = LP.maclist
  AND TRIM(HIST.HIST_GPI) = LP.gpi
  AND TRIM(HIST.HIST_GPPC) = LP.gppc
  AND TRIM(HIST.NDCLABEL) || TRIM(HIST.NDCPROD) || TRIM(HIST.NDCPKG) = LP.NDC11 
  --AND LOWER(HIST.CREATED_TEXT_FILE_NAME) LIKE 'ger_daily_maintenance_%'
LEFT JOIN (
  SELECT
    DISTINCT run_id AS run_id1,
    run_date,
    status
  FROM (
    SELECT
      run_id,
      run_date,
      status
    FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_pm_run_review_status` ) ) rv
ON
  rv.run_id1 = lp.run_id
  AND RV.status = 'Approved' )
  ;

--merge of pricing qc status
/* MERGE `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check` AS target
USING (
  SELECT *
  FROM `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`
  WHERE qc_status IS NOT NULL
) AS source
ON target.customer_id = source.customer_id
WHEN MATCHED THEN
  UPDATE SET qc_status = 'FAILED DUE TO ONE OR MORE PRICING ERRORS';
  */

--step 2.1
  UPDATE  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`
  SET qc_status = 'FAILED DUE TO ONE OR MORE PRICING ERRORS'
  WHERE CUSTOMER_ID IN (SELECT DISTINCT CUSTOMER_ID FROM  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`  WHERE qc_status IS NOT NULL and process_gid ='1234567893'); --addedd process id for testing


--step3

--insert into `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_pricing_adhoc_eff_date`
select distinct customer_id, run_id, parse_date('%Y-%m-%d','2025-04-24') as inc_eff_dt, parse_date('%Y-%m-%d','2025-04-04') as dec_eff_dt, current_timestamp()
from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`;

--select * from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_pricing_adhoc_eff_date`


--step4
INSERT INTO
 `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_drug_pricing`
(customer_id, chnl_ind, base_mac_list_id, brnd_scale_factor, gnrc_scale_factor, mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id, mac_ndc_prod_cd, mac_ndc_pkg_cd,
  drug_id, base_brnd_unt_cost_amt, base_gnrc_unt_cost_amt, base_mac_eff_dt, base_mac_exprn_dt, vcml_brnd_unt_cost_amt, vcml_gnrc_unt_cost_amt, vcml_mac_eff_dt, vcml_mac_exprn_dt,
  floor_amt, cap_amt, floor_eff_dt, floor_exprn_dt, brnd_price_ovrd_amt, gnrc_price_ovrd_amt, price_ovrd_eff_dt, price_ovrd_exprn_dt, brnd_calc_amt, gnrc_calc_amt, mac_apeal_cd,
  brnd_unt_cost_amt, gnrc_unt_cost_amt, brnd_price_category, gnrc_price_category, brnd_change_percent, gnrc_change_percent, final_mac_eff_dt, final_mac_exprn_dt,
  run_id, process_gid, medd_client_indicator, create_datetime, created_text_file_name)
SELECT
  temp.customer_id,
  temp.chnl_ind,
  temp.base_mac_list_id,
  temp.brnd_scale_factor,
  temp.gnrc_scale_factor,
  temp.mac_list_id,
  temp.mac_gpi_cd,
  temp.mac_gppc_cd,
  temp.mac_ndc_lblr_id,
  temp.mac_ndc_prod_cd,
  temp.mac_ndc_pkg_cd,
  temp.drug_id,
  temp.base_brnd_unt_cost_amt,
  temp.base_gnrc_unt_cost_amt,
  temp.base_mac_eff_dt,
  temp.base_mac_exprn_dt,
  temp.vcml_brnd_unt_cost_amt,
  temp.vcml_gnrc_unt_cost_amt,
  temp.vcml_mac_eff_dt,
  temp.vcml_mac_exprn_dt,
  temp.floor_amt,
  temp.cap_amt,
  temp.floor_eff_dt,
  temp.floor_exprn_dt,
  temp.brnd_price_ovrd_amt,
  temp.gnrc_price_ovrd_amt,
  temp.price_ovrd_eff_dt,
  temp.price_ovrd_exprn_dt,
  temp.brnd_calc_amt,
  temp.gnrc_calc_amt,
  temp.mac_apeal_cd,
  temp.brnd_unt_cost_amt,
  temp.gnrc_unt_cost_amt, 
  temp.brnd_price_category, 
  temp.gnrc_price_category,
  /* CASE
    WHEN vcml_brnd_unt_cost_amt = 0 THEN 0
    ELSE ((brnd_unt_cost_amt - vcml_brnd_unt_cost_amt) / vcml_brnd_unt_cost_amt) * 100
  END AS brnd_change_percent,*/
  null as brnd_change_percent,
  CASE
    WHEN vcml_gnrc_unt_cost_amt = 0 THEN 0
    ELSE ((gnrc_unt_cost_amt - vcml_gnrc_unt_cost_amt) / vcml_gnrc_unt_cost_amt) * 100
  END AS gnrc_change_percent,
  CASE
    WHEN medd.CUSTOMER_ID IS NOT NULL 
      AND ((brnd_unt_cost_amt > vcml_brnd_unt_cost_amt) or (gnrc_unt_cost_amt > vcml_gnrc_unt_cost_amt)) 
      AND mpf.medicare_gov_display_start >= CURRENT_DATE()+1 
      AND mpf.medicare_gov_display_start <> '2039-12-31' 
    THEN COALESCE(cust.inc_eff_dt, mpf.medicare_gov_display_start)
    WHEN medd.CUSTOMER_ID IS NULL 
      AND ((brnd_unt_cost_amt > vcml_brnd_unt_cost_amt) or (gnrc_unt_cost_amt > vcml_gnrc_unt_cost_amt)) 
    THEN COALESCE(cust.inc_eff_dt, Current_Date + 2)
    ELSE COALESCE(cust.dec_eff_dt, Current_Date + 2)
  END AS final_mac_eff_dt,
  temp.vcml_mac_exprn_dt AS final_mac_exprn_dt,
  temp.run_id,
  temp.process_gid,

  CASE
    WHEN medd.CUSTOMER_ID IS NOT NULL THEN 'Y'
    ELSE 'N'
END
  AS medd_client_indicator,

  CURRENT_TIMESTAMP() AS create_datetime,
  temp.customer_id || '_' || temp.run_id || '_' || process_gid AS created_text_file_name
FROM (
  SELECT
    src.customer_id AS customer_id,
    ref.CHNL_IND AS chnl_ind,
    ref.Base_MAC_List_ID AS base_mac_list_id,
    ref.scale_factor as brnd_scale_factor,
    ref.scale_factor as gnrc_scale_factor,
    src.maclist AS mac_list_id,
    mac.MAC_GPI_CD AS mac_gpi_cd,
    mac.MAC_GPPC_CD AS mac_gppc_cd,
    mac.MAC_NDC_LBLR_ID AS mac_ndc_lblr_id,
    mac.MAC_NDC_PROD_CD AS mac_ndc_prod_cd,
    mac.MAC_NDC_PKG_CD AS mac_ndc_pkg_cd,
    mac.DRUG_ID AS drug_id,
    null as base_brnd_unt_cost_amt,
    mac.mac_cost_amt AS base_gnrc_unt_cost_amt,
    mac.MAC_EFF_DT AS base_mac_eff_dt,
    mac.MAC_EXPRN_DT AS base_mac_exprn_dt,
    null AS vcml_brnd_unt_cost_amt,
    vcml_price.mac_cost_amt AS vcml_gnrc_unt_cost_amt,
    vcml_price.MAC_EFF_DT AS vcml_mac_eff_dt,
    vcml_price.MAC_EXPRN_DT AS vcml_mac_exprn_dt,
    pr.floor_amt AS floor_amt,
    pr.cap_amt AS cap_amt,
    pr.Rec_Effective_Date AS floor_eff_dt,
    pr.Rec_Expiration_Date AS floor_exprn_dt,
   null as brnd_price_ovrd_amt,
    ovd.price_ovrd_amount AS gnrc_price_ovrd_amt,
    ovd.Price_Ovrd_Eff_DT AS price_ovrd_eff_dt,
    ovd.Price_Ovrd_exprn_DT AS price_ovrd_exprn_dt,
    src.brnd_macprc AS brnd_calc_amt,
    src.gnrc_macprc AS gnrc_calc_amt,
   -- mac.UCL_MAC_APEAL_CD as mac_apeal_cd,
   '' as mac_apeal_cd,
    -- GER Clients
	null as brnd_unt_cost_amt,
	/*CASE
    when src.BRND_MACPRC IS NULL THEN vcml_brnd_unt_cost_amt
    WHEN ovd.BRND_Price_Ovrd_Amount IS NOT NULL THEN ovd.BRND_Price_Ovrd_Amount
    --WHEN pr.floor_Price > src.BRND_MACPRC THEN pr.floor_price
    ELSE src.BRND_MACPRC
END
  AS brnd_unt_cost_amt,*/
  CASE
    when src.GNRC_MACPRC IS NULL THEN vcml_price.mac_cost_amt
    WHEN ovd.price_ovrd_amount IS NOT NULL THEN ovd.price_ovrd_amount
    WHEN pr.floor_amt > src.GNRC_MACPRC THEN pr.floor_amt
    ELSE src.gnrc_macprc
END
  AS gnrc_unt_cost_amt,
 /*CASE
    when src.brnd_macprc IS NULL THEN 'calc'
    WHEN ovd.BRND_Price_Ovrd_Amount IS NOT NULL THEN 'ovd'
    --WHEN pr.floor_Price > src.BRND_MACPRC THEN 'floor'
    ELSE 'calc'
END
  AS BRND_PRICE_CATEGORY,*/
  '' as BRND_PRICE_CATEGORY,
  CASE
     when src.gnrc_macprc IS NULL THEN 'calc'
    WHEN ovd.price_ovrd_amount IS NOT NULL THEN 'ovd'
    WHEN pr.floor_amt > src.gnrc_macprc THEN 'floor'
    ELSE 'calc'
END
  AS GNRC_PRICE_CATEGORY,

    --vcml_price.mac_exprn_dt AS final_mac_exprn_dt,
    src.run_id AS run_id,
    src.process_gid AS process_gid,
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`  src
  INNER JOIN
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_vcml_reference` ref
  ON
    ref.VCML_ID = src.maclist
    AND ref.Rec_Curr_Ind = 'Y'
  INNER JOIN
   `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_base_mac_lists` mac -- added SNAPSHOT TABLE
  ON
    mac.MAC_LIST_ID = ref.Base_MAC_List_ID
    AND mac.MAC_GPI_CD = src.gpi
    AND mac.MAC_GPPC_CD = src.gppc
    AND mac.DRUG_ID = src.ndc11
    AND mac.MAC_EXPRN_DT > Current_Date
    AND mac.VALID_GPPC = 'Y'
    AND mac.mac_stus_cd = 'A'
    AND mac.curr_ind = 'Y'
    --AND mac.load_date = current_date - 7
  LEFT JOIN
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_ger_opt_base_mac_lists` vcml_price -- added SNAPSHOT TABLE
  ON
    vcml_price.MAC_LIST_ID = ref.VCML_ID
    AND vcml_price.MAC_GPI_CD = mac.MAC_GPI_CD
    AND vcml_price.MAC_GPPC_CD = mac.MAC_GPPC_CD
    AND vcml_price.DRUG_ID = mac.DRUG_ID
    AND vcml_price.MAC_EXPRN_DT > Current_Date
    AND vcml_price.VALID_GPPC = 'Y'
    AND vcml_price.mac_stus_cd = 'A'
    AND vcml_price.curr_ind = 'Y'
    --AND vcml_price.load_date = current_date - 7
  LEFT JOIN
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_override_merge` ovd
  ON
    ovd.VCML_ID = src.maclist
    AND ovd.MAC_GPI_CD = mac.MAC_GPI_CD
    AND ovd.MAC_GPPC_CD = mac.MAC_GPPC_CD
    AND ovd.DRUG_ID = mac.DRUG_ID
    AND Current_Date BETWEEN ovd.Price_Ovrd_Eff_DT
    AND ovd.Price_Ovrd_exprn_DT --AND ovd.rec_curr_ind = 'Y'
  LEFT JOIN
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_price_recommendation_reference_merge` pr
  ON
    pr.VCML_ID = src.maclist
    AND pr.MAC_GPI_CD = mac.MAC_GPI_CD
    AND pr.MAC_GPPC_CD = mac.MAC_GPPC_CD
    AND pr.DRUG_ID = mac.DRUG_ID
    AND pr.REC_CURR_IND = 'Y'
    AND pr.REC_EXPIRATION_DATE = '2039-12-31'
    AND pr.floor_amt <> 0.00000
    AND CURRENT_DATE() BETWEEN pr.rec_effective_date
    AND pr.rec_expiration_date
    AND REPLACE(src.maclist, CONCAT('MAC', src.customer_id),"") != '2'
  WHERE
    process_gid = '1234567893'
    AND valid_record_ind ='Y' --added
    /*AND qc_failed_ind = 'N' 
    --AND valid_record_ind ='Y' --added
    AND excluded_status IS NULL
    AND future_dated_status IS NOT NULL --added for testing
    AND termed_status IS NULL
    AND hard_locked_status IS NULL */
    ) TEMP
LEFT JOIN
   `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_medd_egwp_client_list` medd
ON
  medd.Customer_ID = temp.Customer_ID
  AND medd.MPF = 'Y'
  AND medd.Rec_Curr_Ind = 'Y'
  AND Year = CAST(EXTRACT(YEAR
    FROM
      CURRENT_DATE()) AS INTEGER)
LEFT JOIN (
  SELECT
    CAST(medicare_gov_display_start AS DATE) AS medicare_gov_display_start,
    CAST(CODING_DEADLINE AS DATE) AS CODING_DEADLINE
  FROM
    `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_plan_finder_dates_calendar`
  WHERE
    coding_deadline >= CURRENT_DATE()
    AND curr_ind = 'Y'
    AND calender_year = CAST(EXTRACT(YEAR
      FROM
        CURRENT_DATE()) AS string)
  QUALIFY
    ROW_NUMBER() OVER (PARTITION BY calender_year ORDER BY coding_deadline) = 1 ) mpf
ON
  1 = 1
  AND medicare_gov_display_start IS NOT NULL
LEFT JOIN
  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_pricing_adhoc_eff_date` cust
ON
  temp.customer_id = cust.customer_id
  AND temp.run_id = cust.run_id;


--step5
--select * delete from `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_audit_log` where process_gid='1234567893'
--insert into `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_audit_log` 
SELECT
  DISTINCT 
  FINAL.process_name,
  FINAL.customer_id,
  'ALL' as mac_list_id,
  FINAL.process_gid,
  FINAL.run_id,
  FINAL.TIMESTAMP as Process_TS,
  FINAL.Total_Records_Received,
  FINAL.Total_QC_Failed,
  FINAL.Total_Future_Dated_Overlaps,
  FINAL.Total_Non_Termed_Records,
  FINAL.Total_Termed_Records,
  FINAL.Total_Excluded,
  FINAL.Total_Records_Sent_To_RxClaim,
  FINAL.Brand_Floors_Used,
  FINAL.Brand_Overrides_Used,
  FINAL.Brand_Total_Inc_Records,
    FINAL.Brand_Tot_Inc_0_to_10,
  FINAL.Brand_Tot_Inc_10_to_25,
  FINAL.Brand_Tot_Inc_25_to_100,
  FINAL.Brand_Tot_Inc_gt_100, 
  FINAL.Brand_Total_Dec_Records,
    FINAL.Brand_Tot_Dec_0_to_10 ,
  FINAL.Brand_Tot_Dec_10_to_25 ,
  FINAL.Brand_Tot_Dec_25_to_100 ,
  FINAL.Brand_Tot_Dec_gt_100 ,
  FINAL.Brand_Total_No_Chg_Records,
    FINAL.Generic_Floors_Used,
  FINAL.Generic_Overrides_Used,
  FINAL.Generic_Total_Inc_Records,
    FINAL.Generic_Tot_Inc_0_to_10 ,
  FINAL.Generic_Tot_Inc_10_to_25 ,
  FINAL.Generic_Tot_Inc_25_to_100 ,
  FINAL.Generic_Tot_Inc_gt_100 ,
  FINAL.Generic_Total_Dec_Records,
    FINAL.Generic_Tot_Dec_0_to_10,  
  FINAL.Generic_Tot_Dec_10_to_25 ,
  FINAL.Generic_Tot_Dec_25_to_100 ,
  FINAL.Generic_Tot_Dec_gt_100 ,
  FINAL.Generic_Total_No_Chg_Records,
   --PARSE_DATE('%Y-%m-%d','2025-04-04') AS go_live_dt,
   FINAL.Inc_Go_Live_DT,
 FINAL.Dec_Go_Live_DT,
 FINAL.No_Chg_Go_Live_DT ,
    FINAL.QC_STATUS,
  FINAL.Processed_Status,
  CASE
    WHEN Final.QC_STATUS='True' AND Final.Processed_Status ='True' 
    THEN 'SUCCESS'
    ELSE 'FAILED'
END
  AS Load_Success
FROM (
  SELECT
    AUDIT.*,
    CASE
      WHEN AUDIT.total_qc_failed > 0 THEN 'False'
      WHEN AUDIT.Total_Records_Received=AUDIT.Total_QC_Failed+AUDIT.Total_Non_Termed_Records + AUDIT.Total_Termed_Records THEN 'True'
      ELSE 'False'
  END
    AS QC_STATUS,
    CASE
      WHEN AUDIT.Total_Non_Termed_Records-AUDIT.Total_Excluded=AUDIT.Total_Records_Sent_To_RxClaim THEN 'True'
      ELSE 'False'
  END
    AS Processed_Status,
  FROM (
    SELECT
    'LP_PSOT' AS process_name,
      A.effdate AS go_live_dt,
      CASE WHEN Brand_Total_Inc_Records>0 OR Generic_Total_Inc_Records>0 THEN A.effdate
      else null
      end as Inc_Go_Live_DT,
       CASE WHEN Brand_Total_Dec_Records>0 OR Generic_Total_Dec_Records>0 THEN A.effdate
      else null
      end as Dec_Go_Live_DT,
      CASE WHEN Brand_Total_No_Chg_Records>0 OR Generic_Total_No_Chg_Records>0 THEN A.effdate
      else null
      end as No_Chg_Go_Live_DT,
      A.customer_id,
      A.process_gid,
      A.run_id,
      C.Total_Records_Received,
      COALESCE(C.Total_QC_Failed, 0) AS Total_QC_Failed,
      COALESCE(C.Total_Future_Dated_Overlaps, 0) AS Total_Future_Dated_Overlaps,
      COALESCE(C.Total_Non_Termed_Records, 0) AS Total_Non_Termed_Records,
      COALESCE(C.Total_Termed_Records, 0) AS Total_Termed_Records,
      COALESCE(D.Total_Records_Sent_To_RxClaim, 0) AS Total_Records_Sent_To_RxClaim,
      COALESCE(D.Brand_Floors_Used, 0) AS Brand_Floors_Used,
      COALESCE(D.Brand_Overrides_Used, 0) AS Brand_Overrides_Used,
      COALESCE(D.Generic_Floors_Used, 0) AS Generic_Floors_Used,
      COALESCE(D.Generic_Overrides_Used, 0) AS Generic_Overrides_Used,
      --COALESCE(F.Floors_Used_Error, 0) AS Floors_Used_Error,
      COALESCE(C.Total_Excluded, 0) AS Total_Excluded,
      COALESCE(D.Brand_Total_Inc_Records, 0) AS Brand_Total_Inc_Records,
        COALESCE(D.Brand_Tot_Inc_0_to_10, 0) AS Brand_Tot_Inc_0_to_10,
  COALESCE(D.Brand_Tot_Inc_10_to_25, 0) AS Brand_Tot_Inc_10_to_25,
  COALESCE(D.Brand_Tot_Inc_25_to_100, 0) AS Brand_Tot_Inc_25_to_100,
  COALESCE(D.Brand_Tot_Inc_gt_100, 0) AS Brand_Tot_Inc_gt_100,
      COALESCE(D.Brand_Total_Dec_Records, 0) AS Brand_Total_Dec_Records,
        COALESCE(D.Brand_Tot_Dec_0_to_10, 0) AS Brand_Tot_Dec_0_to_10,
  COALESCE(D.Brand_Tot_Dec_10_to_25, 0) AS Brand_Tot_Dec_10_to_25,
  COALESCE(D.Brand_Tot_Dec_25_to_100, 0) AS Brand_Tot_Dec_25_to_100,
  COALESCE(D.Brand_Tot_Dec_gt_100, 0) AS Brand_Tot_Dec_gt_100,
      COALESCE(D.Brand_Total_No_Chg_Records, 0) AS Brand_Total_No_Chg_Records,
      COALESCE(D.Generic_Total_Inc_Records, 0) AS Generic_Total_Inc_Records,
        COALESCE(D.Generic_Tot_Inc_0_to_10, 0) AS Generic_Tot_Inc_0_to_10,
  COALESCE(D.Generic_Tot_Inc_10_to_25, 0) AS Generic_Tot_Inc_10_to_25,
  COALESCE(D.Generic_Tot_Inc_25_to_100, 0) AS Generic_Tot_Inc_25_to_100,
  COALESCE(D.Generic_Tot_Inc_gt_100, 0) AS Generic_Tot_Inc_gt_100,
      COALESCE(D.Generic_Total_Dec_Records, 0) AS Generic_Total_Dec_Records,
        COALESCE(D.Generic_Tot_Dec_0_to_10, 0) AS Generic_Tot_Dec_0_to_10,
  COALESCE(D.Generic_Tot_Dec_10_to_25, 0) AS Generic_Tot_Dec_10_to_25,
  COALESCE(D.Generic_Tot_Dec_25_to_100, 0) AS Generic_Tot_Dec_25_to_100,
  COALESCE(D.Generic_Tot_Dec_gt_100, 0) AS Generic_Tot_Dec_gt_100,
      COALESCE(D.Generic_Total_No_Chg_Records, 0) AS Generic_Total_No_Chg_Records,
      CURRENT_TIMESTAMP() AS TIMESTAMP
    FROM (
      SELECT
        DISTINCT FIRST_VALUE(final_mac_eff_dt) OVER (PARTITION BY customer_id, process_gid, run_id ORDER BY final_mac_eff_dt ) AS effdate,
        FIRST_VALUE(process_gid) OVER (PARTITION BY customer_id, process_gid, run_id ORDER BY process_gid ) AS process_gid,
        FIRST_VALUE(run_id) OVER (PARTITION BY customer_id, process_gid, run_id ORDER BY run_id ) AS run_id,
        FIRST_VALUE(customer_id) OVER (PARTITION BY customer_id, process_gid, run_id ORDER BY customer_id ) AS customer_id
        -- COUNT(process_gid) OVER (PARTITION BY customer_id, process_gid, run_id ORDER BY final_mac_eff_dt ) AS Total_Records_Received
      FROM
        `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_drug_pricing`) A
    LEFT JOIN (
      SELECT
        customer_id,
        process_gid,
        run_id,
        COUNT(process_gid) AS Total_Records_Received,
        COUNT(termed_status) AS Total_Termed_Records,
        COUNT(CASE
            WHEN termed_status IS NULL THEN 1
        END
          ) AS Total_Non_Termed_Records,
        COUNT(CASE
            WHEN qc_failed_ind = 'Y' THEN 1
            ELSE NULL
        END
          ) AS Total_QC_Failed,
        COUNT(CASE
            WHEN excluded_status = 'Y' THEN 1
            ELSE NULL
        END
          ) AS Total_Excluded,
        COUNT(CASE
            WHEN future_dated_status = 'Y' THEN 1
            ELSE NULL
        END
          ) AS Total_Future_Dated_Overlaps
      FROM
        `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`
      WHERE
        process_gid = '1234567893'
      GROUP BY
        customer_id,
        process_gid,
        run_id ) C
    ON
      A.customer_id = C.customer_id
      AND A.run_id=C.run_id
      AND A.process_gid = C.process_gid
    LEFT JOIN (
      SELECT
        customer_id,
        process_gid,
        run_id,
        COUNT(CASE
            WHEN brnd_price_category = 'floor' THEN 1
            ELSE NULL
        END
          ) AS Brand_Floors_Used,
        COUNT(CASE
            WHEN brnd_price_category = 'ovd' THEN 1
            ELSE NULL
        END
          ) AS Brand_Overrides_Used,
                  COUNT(CASE
            WHEN gnrc_price_category = 'floor' THEN 1
            ELSE NULL
        END
          ) AS Generic_Floors_Used,
        COUNT(CASE
            WHEN gnrc_price_category = 'ovd' THEN 1
            ELSE NULL
        END
          ) AS Generic_Overrides_Used,
        COUNT(1) AS Total_Records_Sent_To_RxClaim,
        COUNT(CASE
            WHEN brnd_change_percent > 0 THEN 1
            ELSE NULL
        END
          ) AS Brand_Total_Inc_Records,
        COUNT(CASE
            WHEN brnd_change_percent between 0 and 10 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Inc_0_to_10,
          COUNT(CASE
            WHEN brnd_change_percent between 10 and 25 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Inc_10_to_25,
          COUNT(CASE
            WHEN brnd_change_percent between 25 and 100 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Inc_25_to_100,
          COUNT(CASE
            WHEN brnd_change_percent > 100 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Inc_gt_100,
        COUNT(CASE
            WHEN brnd_change_percent < 0 THEN 1
            ELSE NULL
        END
          ) AS Brand_Total_Dec_Records,
                  COUNT(CASE
            WHEN brnd_change_percent between 0 and -10 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Dec_0_to_10,
          COUNT(CASE
            WHEN brnd_change_percent between -10 and -25 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Dec_10_to_25,
          COUNT(CASE
            WHEN brnd_change_percent between -25 and -100 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Dec_25_to_100,
          COUNT(CASE
            WHEN brnd_change_percent < -100 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Dec_gt_100,
        COUNT(CASE
            WHEN brnd_change_percent = 0 THEN 1
            ELSE NULL
        END
          ) AS Brand_Total_No_Chg_Records,
           COUNT(CASE
            WHEN gnrc_change_percent > 0 THEN 1
            ELSE NULL
        END
          ) AS Generic_Total_Inc_Records,
                  COUNT(CASE
            WHEN gnrc_change_percent between 0 and 10 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Inc_0_to_10,
          COUNT(CASE
            WHEN gnrc_change_percent between 10 and 25 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Inc_10_to_25,
          COUNT(CASE
            WHEN gnrc_change_percent between 25 and 100 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Inc_25_to_100,
          COUNT(CASE
            WHEN gnrc_change_percent > 100 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Inc_gt_100,
        COUNT(CASE
            WHEN gnrc_change_percent < 0 THEN 1
            ELSE NULL
        END
          ) AS Generic_Total_Dec_Records,
                COUNT(CASE
            WHEN gnrc_change_percent between 0 and -10 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Dec_0_to_10,
          COUNT(CASE
            WHEN gnrc_change_percent between -10 and -25 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Dec_10_to_25,
          COUNT(CASE
            WHEN gnrc_change_percent between -25 and -100 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Dec_25_to_100,
          COUNT(CASE
            WHEN gnrc_change_percent < -100 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Dec_gt_100,  
        COUNT(CASE
            WHEN gnrc_change_percent = 0 THEN 1
            ELSE NULL
        END
          ) AS Generic_Total_No_Chg_Records
      FROM
        `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_drug_pricing`
      WHERE
        process_gid = '1234567893'
      GROUP BY
        customer_id,
        process_gid,
        run_id ) D
    ON
      A.customer_id = D.customer_id
      AND A.run_id=D.run_id
      AND A.process_gid = D.process_gid
    WHERE
      A.process_gid = '1234567893' ) AUDIT ) FINAL;

--------------------------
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
and qc.qc_failed_ind ='N'
WHERE qc.maclist IS NULL and valid_record_ind ='Y'
;


--step 5.1 ---needs some enhancement 
--insert into `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_audit_log_maclist` 
SELECT
  DISTINCT 
  FINAL.process_name,
  FINAL.customer_id,
  FINAL.mac_list_id,
  FINAL.process_gid,
  FINAL.run_id,
  FINAL.TIMESTAMP as Process_TS,
  FINAL.Total_Records_Received,
  FINAL.Total_QC_Failed,
  FINAL.Total_Future_Dated_Overlaps,
  FINAL.Total_Non_Termed_Records,
  FINAL.Total_Termed_Records,
  FINAL.Total_Excluded,
  FINAL.Total_Records_Sent_To_RxClaim,
  FINAL.Brand_Floors_Used,
  FINAL.Brand_Overrides_Used,
  FINAL.Brand_Total_Inc_Records,
    FINAL.Brand_Tot_Inc_0_to_10,
  FINAL.Brand_Tot_Inc_10_to_25,
  FINAL.Brand_Tot_Inc_25_to_100,
  FINAL.Brand_Tot_Inc_gt_100, 
  FINAL.Brand_Total_Dec_Records,
    FINAL.Brand_Tot_Dec_0_to_10 ,
  FINAL.Brand_Tot_Dec_10_to_25 ,
  FINAL.Brand_Tot_Dec_25_to_100 ,
  FINAL.Brand_Tot_Dec_gt_100 ,
  FINAL.Brand_Total_No_Chg_Records,
    FINAL.Generic_Floors_Used,
  FINAL.Generic_Overrides_Used,
  FINAL.Generic_Total_Inc_Records,
    FINAL.Generic_Tot_Inc_0_to_10 ,
  FINAL.Generic_Tot_Inc_10_to_25 ,
  FINAL.Generic_Tot_Inc_25_to_100 ,
  FINAL.Generic_Tot_Inc_gt_100 ,
  FINAL.Generic_Total_Dec_Records,
    FINAL.Generic_Tot_Dec_0_to_10,  
  FINAL.Generic_Tot_Dec_10_to_25 ,
  FINAL.Generic_Tot_Dec_25_to_100 ,
  FINAL.Generic_Tot_Dec_gt_100 ,
  FINAL.Generic_Total_No_Chg_Records,
   --PARSE_DATE('%Y-%m-%d','2025-04-04') AS go_live_dt,
   FINAL.Inc_Go_Live_DT,
 FINAL.Dec_Go_Live_DT,
 FINAL.No_Chg_Go_Live_DT ,
    FINAL.QC_STATUS,
  FINAL.Processed_Status,
  CASE
    WHEN Final.QC_STATUS='True' AND Final.Processed_Status ='True' 
    THEN 'SUCCESS'
    ELSE 'FAILED'
END
  AS Load_Success
FROM (
  SELECT
    AUDIT.*,
    CASE
      WHEN AUDIT.total_qc_failed > 0 THEN 'False'
      WHEN AUDIT.Total_Records_Received=AUDIT.Total_QC_Failed+AUDIT.Total_Non_Termed_Records + AUDIT.Total_Termed_Records THEN 'True'
      ELSE 'False'
  END
    AS QC_STATUS,
    CASE
      WHEN AUDIT.Total_Non_Termed_Records-AUDIT.Total_Excluded=AUDIT.Total_Records_Sent_To_RxClaim THEN 'True'
      ELSE 'False'
  END
    AS Processed_Status,
  FROM (
    SELECT
    'LP_PSOT' AS process_name,
      A.effdate AS go_live_dt,
      CASE WHEN Brand_Total_Inc_Records>0 OR Generic_Total_Inc_Records>0 THEN A.effdate
      else null
      end as Inc_Go_Live_DT,
       CASE WHEN Brand_Total_Dec_Records>0 OR Generic_Total_Dec_Records>0 THEN A.effdate
      else null
      end as Dec_Go_Live_DT,
      CASE WHEN Brand_Total_No_Chg_Records>0 OR Generic_Total_No_Chg_Records>0 THEN A.effdate
      else null
      end as No_Chg_Go_Live_DT,
      A.customer_id,
      A.mac_list_id,
      A.process_gid,
      A.run_id,
      C.Total_Records_Received,
      COALESCE(C.Total_QC_Failed, 0) AS Total_QC_Failed,
      COALESCE(C.Total_Future_Dated_Overlaps, 0) AS Total_Future_Dated_Overlaps,
      COALESCE(C.Total_Non_Termed_Records, 0) AS Total_Non_Termed_Records,
      COALESCE(C.Total_Termed_Records, 0) AS Total_Termed_Records,
      COALESCE(D.Total_Records_Sent_To_RxClaim, 0) AS Total_Records_Sent_To_RxClaim,
      COALESCE(D.Brand_Floors_Used, 0) AS Brand_Floors_Used,
      COALESCE(D.Brand_Overrides_Used, 0) AS Brand_Overrides_Used,
      COALESCE(D.Generic_Floors_Used, 0) AS Generic_Floors_Used,
      COALESCE(D.Generic_Overrides_Used, 0) AS Generic_Overrides_Used,
      --COALESCE(F.Floors_Used_Error, 0) AS Floors_Used_Error,
      COALESCE(C.Total_Excluded, 0) AS Total_Excluded,
      COALESCE(D.Brand_Total_Inc_Records, 0) AS Brand_Total_Inc_Records,
        COALESCE(D.Brand_Tot_Inc_0_to_10, 0) AS Brand_Tot_Inc_0_to_10,
  COALESCE(D.Brand_Tot_Inc_10_to_25, 0) AS Brand_Tot_Inc_10_to_25,
  COALESCE(D.Brand_Tot_Inc_25_to_100, 0) AS Brand_Tot_Inc_25_to_100,
  COALESCE(D.Brand_Tot_Inc_gt_100, 0) AS Brand_Tot_Inc_gt_100,
      COALESCE(D.Brand_Total_Dec_Records, 0) AS Brand_Total_Dec_Records,
        COALESCE(D.Brand_Tot_Dec_0_to_10, 0) AS Brand_Tot_Dec_0_to_10,
  COALESCE(D.Brand_Tot_Dec_10_to_25, 0) AS Brand_Tot_Dec_10_to_25,
  COALESCE(D.Brand_Tot_Dec_25_to_100, 0) AS Brand_Tot_Dec_25_to_100,
  COALESCE(D.Brand_Tot_Dec_gt_100, 0) AS Brand_Tot_Dec_gt_100,
      COALESCE(D.Brand_Total_No_Chg_Records, 0) AS Brand_Total_No_Chg_Records,
      COALESCE(D.Generic_Total_Inc_Records, 0) AS Generic_Total_Inc_Records,
        COALESCE(D.Generic_Tot_Inc_0_to_10, 0) AS Generic_Tot_Inc_0_to_10,
  COALESCE(D.Generic_Tot_Inc_10_to_25, 0) AS Generic_Tot_Inc_10_to_25,
  COALESCE(D.Generic_Tot_Inc_25_to_100, 0) AS Generic_Tot_Inc_25_to_100,
  COALESCE(D.Generic_Tot_Inc_gt_100, 0) AS Generic_Tot_Inc_gt_100,
      COALESCE(D.Generic_Total_Dec_Records, 0) AS Generic_Total_Dec_Records,
        COALESCE(D.Generic_Tot_Dec_0_to_10, 0) AS Generic_Tot_Dec_0_to_10,
  COALESCE(D.Generic_Tot_Dec_10_to_25, 0) AS Generic_Tot_Dec_10_to_25,
  COALESCE(D.Generic_Tot_Dec_25_to_100, 0) AS Generic_Tot_Dec_25_to_100,
  COALESCE(D.Generic_Tot_Dec_gt_100, 0) AS Generic_Tot_Dec_gt_100,
      COALESCE(D.Generic_Total_No_Chg_Records, 0) AS Generic_Total_No_Chg_Records,
      CURRENT_TIMESTAMP() AS TIMESTAMP
    FROM (
      SELECT
        DISTINCT FIRST_VALUE(final_mac_eff_dt) OVER (PARTITION BY customer_id, mac_list_id,process_gid, run_id ORDER BY final_mac_eff_dt ) AS effdate,
        FIRST_VALUE(process_gid) OVER (PARTITION BY customer_id, mac_list_id,process_gid, run_id ORDER BY process_gid ) AS process_gid,
        FIRST_VALUE(run_id) OVER (PARTITION BY customer_id,mac_list_id, process_gid, run_id ORDER BY run_id ) AS run_id,
        FIRST_VALUE(customer_id) OVER (PARTITION BY customer_id, mac_list_id,process_gid, run_id ORDER BY customer_id ) AS customer_id,
        FIRST_VALUE(mac_list_id) OVER (PARTITION BY customer_id, mac_list_id, process_gid, run_id ORDER BY customer_id ) AS mac_list_id
        -- COUNT(process_gid) OVER (PARTITION BY customer_id, process_gid, run_id ORDER BY final_mac_eff_dt ) AS Total_Records_Received
      FROM
        `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_drug_pricing`) A
    LEFT JOIN (
      SELECT
        customer_id,
        process_gid,
        run_id,
        COUNT(process_gid) AS Total_Records_Received,
        COUNT(termed_status) AS Total_Termed_Records,
        COUNT(CASE
            WHEN termed_status IS NULL THEN 1
        END
          ) AS Total_Non_Termed_Records,
        COUNT(CASE
            WHEN qc_failed_ind = 'Y' THEN 1
            ELSE NULL
        END
          ) AS Total_QC_Failed,
        COUNT(CASE
            WHEN excluded_status = 'Y' THEN 1
            ELSE NULL
        END
          ) AS Total_Excluded,
        COUNT(CASE
            WHEN future_dated_status = 'Y' THEN 1
            ELSE NULL
        END
          ) AS Total_Future_Dated_Overlaps
      FROM
        `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check`
      WHERE
        process_gid = '1234567893'
      GROUP BY
        customer_id,
        process_gid,
        run_id ) C
    ON
      A.customer_id = C.customer_id
      AND A.run_id=C.run_id
      AND A.process_gid = C.process_gid
    LEFT JOIN (
      SELECT
        customer_id,
        process_gid,
        run_id,
        COUNT(CASE
            WHEN brnd_price_category = 'floor' THEN 1
            ELSE NULL
        END
          ) AS Brand_Floors_Used,
        COUNT(CASE
            WHEN brnd_price_category = 'ovd' THEN 1
            ELSE NULL
        END
          ) AS Brand_Overrides_Used,
                  COUNT(CASE
            WHEN gnrc_price_category = 'floor' THEN 1
            ELSE NULL
        END
          ) AS Generic_Floors_Used,
        COUNT(CASE
            WHEN gnrc_price_category = 'ovd' THEN 1
            ELSE NULL
        END
          ) AS Generic_Overrides_Used,
        COUNT(1) AS Total_Records_Sent_To_RxClaim,
        COUNT(CASE
            WHEN brnd_change_percent > 0 THEN 1
            ELSE NULL
        END
          ) AS Brand_Total_Inc_Records,
        COUNT(CASE
            WHEN brnd_change_percent between 0 and 10 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Inc_0_to_10,
          COUNT(CASE
            WHEN brnd_change_percent between 10 and 25 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Inc_10_to_25,
          COUNT(CASE
            WHEN brnd_change_percent between 25 and 100 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Inc_25_to_100,
          COUNT(CASE
            WHEN brnd_change_percent > 100 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Inc_gt_100,
        COUNT(CASE
            WHEN brnd_change_percent < 0 THEN 1
            ELSE NULL
        END
          ) AS Brand_Total_Dec_Records,
                  COUNT(CASE
            WHEN brnd_change_percent between 0 and -10 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Dec_0_to_10,
          COUNT(CASE
            WHEN brnd_change_percent between -10 and -25 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Dec_10_to_25,
          COUNT(CASE
            WHEN brnd_change_percent between -25 and -100 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Dec_25_to_100,
          COUNT(CASE
            WHEN brnd_change_percent < -100 THEN 1
            ELSE NULL
        END
          ) AS Brand_Tot_Dec_gt_100,
        COUNT(CASE
            WHEN brnd_change_percent = 0 THEN 1
            ELSE NULL
        END
          ) AS Brand_Total_No_Chg_Records,
           COUNT(CASE
            WHEN gnrc_change_percent > 0 THEN 1
            ELSE NULL
        END
          ) AS Generic_Total_Inc_Records,
                  COUNT(CASE
            WHEN gnrc_change_percent between 0 and 10 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Inc_0_to_10,
          COUNT(CASE
            WHEN gnrc_change_percent between 10 and 25 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Inc_10_to_25,
          COUNT(CASE
            WHEN gnrc_change_percent between 25 and 100 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Inc_25_to_100,
          COUNT(CASE
            WHEN gnrc_change_percent > 100 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Inc_gt_100,
        COUNT(CASE
            WHEN gnrc_change_percent < 0 THEN 1
            ELSE NULL
        END
          ) AS Generic_Total_Dec_Records,
                COUNT(CASE
            WHEN gnrc_change_percent between 0 and -10 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Dec_0_to_10,
          COUNT(CASE
            WHEN gnrc_change_percent between -10 and -25 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Dec_10_to_25,
          COUNT(CASE
            WHEN gnrc_change_percent between -25 and -100 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Dec_25_to_100,
          COUNT(CASE
            WHEN gnrc_change_percent < -100 THEN 1
            ELSE NULL
        END
          ) AS Generic_Tot_Dec_gt_100,  
        COUNT(CASE
            WHEN gnrc_change_percent = 0 THEN 1
            ELSE NULL
        END
          ) AS Generic_Total_No_Chg_Records
      FROM
        `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_drug_pricing`
      WHERE
        process_gid = '1234567893'
      GROUP BY
        customer_id,
        process_gid,
        run_id ) D
    ON
      A.customer_id = D.customer_id
      AND A.run_id=D.run_id
      AND A.process_gid = D.process_gid
    WHERE
      A.process_gid = '1234567893' ) AUDIT ) FINAL;

--------------------------
CREATE OR REPLACE VIEW  `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_cmk_lp_psot_price_approved` 
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 
SELECT
lp.*
FROM  `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_approved`  lp
LEFT JOIN `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_lp_psot_price_qc_check` qc
ON qc.mac_list_id = lp.mac_list_id
AND qc.mac_gpi_cd = lp.mac_gpi_cd
AND qc.mac_gppc_cd = lp.mac_gppc_cd
AND qc.drug_id = lp.drug_id
AND qc.run_id = lp.run_id
AND qc.process_gid = lp.process_gid
and qc_failed_ind ='N'
and qc.valid_record_ind ='Y'

