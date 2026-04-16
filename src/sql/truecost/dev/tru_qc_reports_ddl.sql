--base qc

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_base_qc_hist`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_base_qc_hist`;


create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_base_qc`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_base_qc`;



CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_base_qc_entry_logic`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 

WITH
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
PR.FLOOR_PRICE,
PR.CAP_PRICE,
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
    FROM  `anbc-pss-prod.fdm_cnfv_pss_prod.gms_v_ger_opt_vcml_reference_lp`  VCML
    INNER JOIN `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_unit_cost_lists`   H 
    ON (H.MAC_LIST_ID = VCML.Base_MAC_List_ID) 
  
                WHERE H.CURR_IND = 'Y'
                AND H.UCL_STUS_CD = 'A'
                AND VCML.REC_CURR_IND ='Y'
                AND H.MAC_EXPRN_DT > CURRENT_DATE
                AND VCML.VCML_ID LIKE 'TRU%'


    ) BMAC
LEFT JOIN `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_unit_cost_lists`   VCML
                  ON  BMAC.VCML_ID = VCML.MAC_LIST_ID 
                  AND BMAC.MAC_GPI_CD = VCML.MAC_GPI_CD
                  AND BMAC.MAC_GPPC_CD = VCML.MAC_GPPC_CD
                  AND BMAC.MAC_NDC_LBLR_ID = VCML.MAC_NDC_LBLR_ID 
                  AND BMAC.MAC_NDC_PROD_CD = VCML.MAC_NDC_PROD_CD 
                  AND BMAC.MAC_NDC_PKG_CD = VCML.MAC_NDC_PKG_CD
                  AND VCML.UCL_STUS_CD = 'A' 
                  AND VCML.CURR_IND = 'Y'
                  
                  
LEFT JOIN (SELECT * FROM `anbc-pss-dev.de_gms_enr_pss_dev.gms_ger_opt_vw_price_recommendation_reference_merge_lp` WHERE VCML_ID LIKE 'TRU%') PR  
    ON BMAC.VCML_ID = PR.VCML_ID
    AND BMAC.MAC_GPI_CD = PR.MAC_GPI_CD
    AND BMAC.MAC_GPPC_CD = PR.MAC_GPPC_CD
    AND CONCAT(BMAC.MAC_NDC_LBLR_ID,BMAC.MAC_NDC_PROD_CD,BMAC.MAC_NDC_PKG_CD) = PR.DRUG_ID
    AND cast(VCML.SRC_CHG_TS as date) BETWEEN PR.Rec_Effective_Date AND PR.Rec_Expiration_Date 
    AND pr.REC_CURR_IND = 'Y'
    AND pr.REC_EXPIRATION_DATE = '2039-12-31'
    AND pr.FLOOR_PRICE <> 0.00000
    

           
LEFT JOIN 
(SELECT DISTINCT OV.*
FROM  `anbc-pss-dev.de_gms_enr_pss_dev.gms_ger_opt_vw_price_override_merge_truecost` OV WHERE VCML_ID LIKE 'TRU%' ) OVD
ON (            BMAC.VCML_ID = OVD.VCML_ID
            AND BMAC.MAC_GPI_CD = OVD.MAC_GPI_CD
            AND BMAC.MAC_GPPC_CD = OVD.MAC_GPPC_CD
            AND (BMAC.MAC_NDC_LBLR_ID||BMAC.MAC_NDC_PROD_CD||BMAC.MAC_NDC_PKG_CD) = OVD.DRUG_ID
            AND CAST (VCML.SRC_CHG_TS as date) BETWEEN OVD.Price_Ovrd_Eff_DT AND OVD.Price_Ovrd_Exprn_DT
AND CAST (OVD.REC_ADD_TS AS DATE) < CAST (BMAC.XW_REC_ADD_TS AS DATE)
AND CAST (OVD.PRICE_OVRD_EXPRN_DT AS DATE) >= CURRENT_DATE
           
)

LEFT JOIN `anbc-pss-dev.de_gms_enrv_pss_dev.v_tru_cmk_pcd_drug_price` pcd
on pcd.customer_id = BMAC.customer_id
and pcd.gpi = bmac.mac_gpi_cd


LEFT JOIN `anbc-pss-dev.de_gms_enrv_pss_dev.v_gms_drug_price_used` dp
on dp.gpi_cd = BMAC.mac_gpi_cd

LEFT JOIN anbc-pss-dev.fdm_cnfv_pss_dev.v_gpi_desc GPI_DESC  -- Nagaraj to provide an update on this 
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
FLOOR_PRICE,
CAP_PRICE,
UCL_GNRC_UNT_COST_AMT1 AS UCL_GNRC_UNT_COST_AMT ,
UCL_BRND_UNT_COST_AMT1 AS UCL_BRND_UNT_COST_AMT,
VCML_GNRC_UNT_COST_AMT ,
VCML_BRND_UNT_COST_AMT ,
CASE 
    WHEN brnd_calc_price_1 = 0.00000 THEN 0.00000     
    WHEN brnd_price_ovrd_amount IS NOT NULL THEN brnd_price_ovrd_amount      
    WHEN (floor_price IS NULL OR cap_price IS NULL) THEN brnd_calc_price_1       
    WHEN floor_price > brnd_calc_price_1 AND floor_price <= cap_price  THEN floor_price      
    WHEN floor_price > brnd_calc_price_1 AND floor_price > cap_price  THEN cap_price     
    WHEN floor_price <= brnd_calc_price_1 AND brnd_calc_price_1 <= cap_price THEN brnd_calc_price_1     
    WHEN floor_price < brnd_calc_price_1 AND brnd_calc_price_1 > cap_price THEN cap_price       
    ELSE brnd_calc_price_1 END AS BRND_CALC_PRICE,
CASE 
    WHEN gnrc_calc_price_1 = 0.00000 THEN 0.00000     
    WHEN gnrc_price_ovrd_amount IS NOT NULL THEN gnrc_price_ovrd_amount      
    WHEN (floor_price IS NULL OR cap_price IS NULL) THEN gnrc_calc_price_1      
    WHEN floor_price > gnrc_calc_price_1 AND floor_price <= cap_price  THEN floor_price      
    WHEN floor_price > gnrc_calc_price_1 AND floor_price > cap_price  THEN cap_price    
    WHEN floor_price <= gnrc_calc_price_1 AND gnrc_calc_price_1 <= cap_price THEN gnrc_calc_price_1      
    WHEN floor_price < gnrc_calc_price_1 AND gnrc_calc_price_1 > cap_price THEN cap_price      
    ELSE gnrc_calc_price_1 END AS GNRC_CALC_PRICE,
CASE
    WHEN brnd_calc_price_1 = 0.00000 THEN BRND_PRC_CATEGORY_1
    WHEN brnd_price_ovrd_amount IS NOT NULL THEN 'Override'
    WHEN (floor_price IS NULL OR cap_price IS NULL) THEN BRND_PRC_CATEGORY_1
    WHEN floor_price > brnd_calc_price_1 AND floor_price <= cap_price  THEN 'Floor'
    WHEN floor_price > brnd_calc_price_1 AND floor_price > cap_price  THEN 'Cap'
    WHEN floor_price <= brnd_calc_price_1 AND brnd_calc_price_1 <= cap_price THEN BRND_PRC_CATEGORY_1
    WHEN floor_price < brnd_calc_price_1 AND brnd_calc_price_1 > cap_price THEN 'Cap'
    ELSE BRND_PRC_CATEGORY_1 END AS BRND_CALC_VCML_DESC,
CASE 
    WHEN GNRC_Calc_Price_1 = 0.00000 THEN GNRC_PRC_CATEGORY_1
    WHEN gnrc_price_ovrd_amount IS NOT NULL THEN 'Override'
    WHEN (floor_price IS NULL OR cap_price IS NULL) THEN GNRC_PRC_CATEGORY_1
    WHEN floor_price > GNRC_Calc_Price_1 AND floor_price <= cap_price  THEN 'Floor'
    WHEN floor_price > GNRC_Calc_Price_1 AND floor_price > cap_price  THEN 'Cap'
    WHEN floor_price <= GNRC_Calc_Price_1 AND GNRC_Calc_Price_1 <= cap_price THEN GNRC_PRC_CATEGORY_1
    WHEN floor_price < GNRC_Calc_Price_1 AND GNRC_Calc_Price_1 > cap_price THEN 'Cap'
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
FLOOR_PRICE,
CAP_PRICE,
UCL_GNRC_UNT_COST_AMT1  ,
UCL_BRND_UNT_COST_AMT1 ,
VCML_GNRC_UNT_COST_AMT ,
VCML_BRND_UNT_COST_AMT,
brnd_calc_price_1,
gnrc_calc_price_1,
BASE_VALID_GPPC,
BRND_PRC_CATEGORY_1,
GNRC_PRC_CATEGORY_1




-------------------------------------------

--load log

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_qc_load_log`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_stg_pss_dev.tru_cmk_pricing_qc_load_log`

  --------------vcml qc


create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_vcml_qc_hist`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_vcml_qc_hist`;



CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_gpi_desc`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 

select * from `edp-prod-pbmstorage.edp_pbm_core_cnsv.V_GPI_DESC`;



CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_drug_denorm`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 

SELECT * FROM `edp-prod-pbmstorage.edp_pbm_core_cnsv.V_DRUG_DENORM`;

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_vcml_qc`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_vcml_qc`;


---text qc

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_text_qc`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_text_qc`;

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_text_qc_hist`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_text_qc_hist`;


CREATE view `anbc-dev.fdl_gdp_ae_ent_enrv_dev.v_prc_tru_pricing_text_qc_second_entry_logic`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")] ,expiration_timestamp=Null
)
as 

SELECT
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
  `anbc-pss-dev.de_gms_enrv_pss_dev.v_tru_cmk_pricing_text_qc_first_entry_logic` x
LEFT JOIN
  `anbc-pss-prod.de_gms_enrv_pss_prod.v_tru_cmk_override_pricing` b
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


  -----------------------------------------------------------


  --surv reports


  create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_drugs_getting_termed`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_sur_drugs_getting_termed`;

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_drugs_getting_termed_hist`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_sur_drugs_getting_termed_hist`;

----
create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur__maclist_with_less_drugs`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_sur_maclist_with_less_drugs`;


create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_with_less_drugs_hist`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_sur_maclist_with_less_drugs_hist`;

------

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_wrong_db`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_sur_maclist_wrong_db`;

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_maclist_wrong_db_hist`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_sur_maclist_wrong_db_hist`;

-----

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_vcml_base_drugcount`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_sur_vcml_base_drugcount`;

create table `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_tru_pricing_sur_vcml_base_drugcount_hist`
OPTIONS(
  labels=[("owner", "aboorva_sathishkumar_cvshealth_com")]
) as

select * from `anbc-pss-dev.de_gms_enr_pss_dev.tru_cmk_pricing_sur_vcml_base_drugcount_hist`;

