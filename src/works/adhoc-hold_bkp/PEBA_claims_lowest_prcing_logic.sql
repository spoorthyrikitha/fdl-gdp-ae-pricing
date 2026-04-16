Truncate Table anbc_prod.fdl_gdp_ae_enr_prod.prc_cmk_sosc_peba_auto30_cag_info;


create or replace table anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_claims_testing_stg
as
select clms.*,


coalesce(v_drg_mac_gpi_lvl.mac_seq_nbr,v_drg_ucl_gpi_lvl.ucl_seq_nbr)  as mac_gpi_seq_nbr,
coalesce(v_drg_mac_gpi_lvl.mac_cost_amt,v_drg_ucl_gpi_lvl.ucl_gnrc_unt_cost_amt) as adj_gpi_gnrc_prc, 
coalesce(v_drg_ucl_gpi_lvl.ucl_brnd_unt_cost_amt) as adj_gpi_brnd_prc,
coalesce(v_drg_mac_gpi_lvl.mac_eff_dt,v_drg_ucl_gpi_lvl.mac_eff_dt) as mac_gpi_eff_dt
, coalesce(v_drg_mac_gpi_lvl.mac_exprn_dt,v_drg_ucl_gpi_lvl.mac_exprn_dt) as mac_gpi_exprn_dt,



coalesce(v_drg_mac_ndc_lvl.mac_seq_nbr,v_drg_ucl_ndc_lvl.ucl_seq_nbr)  as mac_ndc_seq_nbr,
coalesce(v_drg_mac_ndc_lvl.mac_cost_amt,v_drg_ucl_ndc_lvl.ucl_gnrc_unt_cost_amt) as adj_ndc_gnrc_prc, 
coalesce(v_drg_ucl_ndc_lvl.ucl_brnd_unt_cost_amt) as adj_ndc_brnd_prc,
coalesce(v_drg_mac_ndc_lvl.mac_eff_dt,v_drg_ucl_ndc_lvl.mac_eff_dt) as mac_ndc_eff_dt
, coalesce(v_drg_mac_ndc_lvl.mac_exprn_dt,v_drg_ucl_ndc_lvl.mac_exprn_dt) as mac_ndc_exprn_dt,

case when coalesce(v_drg_ucl_ndc_lvl.mac_list_id,v_drg_mac_ndc_lvl.mac_list_id ) is not null then 'NDC'
when coalesce(v_drg_ucl_gpi_lvl.mac_list_id,v_drg_mac_gpi_lvl.mac_list_id ) is not null then 'GPI'

end  as adj_lvl
 from
(

    select             
                a.CLM_NBR,
                a.CLM_SEQ_NBR,
                a.PHMCY_PTY_GID ,
                PHMCY.ADDR_ST_ABBR_CD,
                a.fill_dt,
                a.EVNT_DT,
                a.CLM_STUS_CD,
                denorm.lvl1_acct_id,
                denorm.lvl2_acct_id,
                denorm.lvl3_acct_id,
                denorm.lvl3_acct_gid,
                a.mbr_acct_gid,
                a.CLNT_CHRG_BASIS_QLFR_CD,
                a.CLNT_BILL_INGRD_COST_AMT,
                a.DSPNS_UNT_QTY,
                f.DRUG_ID,
                f.GPI_CD,
                a.drug_prod_gid,
                a.CLNT_DSPNS_FEE_AMT,
                a.ORGNL_CLNT_CHRG_BASIS_QLFR_CD,
                a.bill_mac_list_id,
                a.pay_mac_list_id,
                a.ORGNL_CLNT_BILL_INGRD_COST_AMT,
                            CASE
                    WHEN a.gnrc_ind_ovrd_cd IN ('Y', 'N', 'O') THEN CASE
                        WHEN (
                            a.gnrc_ind_ovrd_cd = 'Y'
                            OR (
                                a.gnrc_ind_ovrd_cd = 'O'
                                AND Coalesce(a.PROD_SLCTN_CD, '') = '5'
                            )
                        ) THEN 'Generic'
                        ELSE 'Brand'
                    end
                    ELSE CASE
                        WHEN (
                            a.DRUG_TYP_MDDB_CD = 'Y'
                            OR (
                                a.DRUG_TYP_MDDB_CD = 'O'
                                AND Coalesce(a.PROD_SLCTN_CD, '') = '5'
                            )
                        ) THEN 'Generic'
                        ELSE 'Brand'
                    end
                end AS Generic_Brand,
    l.carrier as auto30_carrier
    from 
    `anbc-prod.fdl_ent_cnfv_prod.V_PHMCY_CLM` a
    INNER JOIN `anbc-prod.fdl_ent_cnfv_prod.v_clnt_acct_denorm`  AS denorm ON a.lvl3_acct_gid = denorm.lvl3_acct_gid
    INNER JOIN `anbc-prod.fdl_ent_cnfv_prod.V_DRUG_DENORM` AS f ON a.drug_prod_gid = f.drug_prod_gid
    inner JOIN (

select distinct(auto30.carrier) as CARRIER from `anbc-prod.fdl_ent_cnfv_prod.gms_gms_auto30archive_detail` auto30 join 

(select * from (
select * except(CLIENT_TYPE)
,CASE WHEN UPPER(client_name) LIKE '%MEDICAID%' THEN 'MEDICAID'
       WHEN medd = 0 AND egwp = 0 THEN 'COMMERCIAL' 
       ELSE 'MEDD' 
       END AS CLIENT_TYPE 
       from `anbc-prod.fdl_gdp_ae_ent_enrv_prod.GER_OPT_TAXONOMY_FINAL`
) where CLIENT_TYPE='COMMERCIAL') taxo

on auto30.clcode=taxo.customer_id
    ) l ON denorm.LVL1_ACCT_ID = l.CARRIER
    INNER JOIN 
                    `anbc-prod.fdl_ent_cnfv_prod.V_PHMCY_DENORM` AS PHMCY
    ON (a.PHMCY_PTY_GID = PHMCY.PHMCY_PTY_GID and PHMCY.ADDR_ST_ABBR_CD='SC')
           WHERE
                -- a.fill_dt >= '2025-10-15'
                -- AND a.fill_dt <= '2025-10-17'
                a.EVNT_DT>=current_date -2
                and CLM_STUS_CD IN ('P')
                and REGEXP_CONTAINS(BILL_MAC_LIST_ID, r'^(MAC|UCL|TRU)')
) clms
left join  `anbc-prod.fdl_ent_cnfv_prod.v_drug_unit_cost_list` v_drg_ucl_ndc_lvl on
clms.bill_mac_list_id=v_drg_ucl_ndc_lvl.mac_list_id and
v_drg_ucl_ndc_lvl.ucl_stus_cd='A'
and v_drg_ucl_ndc_lvl.curr_ind='Y'
and clms.fill_dt between v_drg_ucl_ndc_lvl.mac_eff_dt and v_drg_ucl_ndc_lvl.mac_exprn_dt and
clms.gpi_cd=v_drg_ucl_ndc_lvl.mac_gpi_cd and
-- clms.gppc_cd = v_drg_ucl_ndc_lvl.mac_gppc_cd and
clms.drug_id= concat(v_drg_ucl_ndc_lvl.MAC_NDC_LBLR_ID, v_drg_ucl_ndc_lvl.MAC_NDC_PROD_CD, v_drg_ucl_ndc_lvl.MAC_NDC_PKG_CD)

left join  `anbc-prod.fdl_ent_cnfv_prod.v_drug_unit_cost_list` v_drg_ucl_gpi_lvl on
clms.bill_mac_list_id=v_drg_ucl_gpi_lvl.mac_list_id and
v_drg_ucl_gpi_lvl.ucl_stus_cd='A'
and v_drg_ucl_gpi_lvl.curr_ind='Y'
and clms.fill_dt between v_drg_ucl_gpi_lvl.mac_eff_dt and v_drg_ucl_gpi_lvl.mac_exprn_dt and
clms.gpi_cd=v_drg_ucl_gpi_lvl.mac_gpi_cd and
 v_drg_ucl_gpi_lvl.mac_gppc_cd like '%*%' and
concat(v_drg_ucl_gpi_lvl.MAC_NDC_LBLR_ID, v_drg_ucl_gpi_lvl.MAC_NDC_PROD_CD, v_drg_ucl_gpi_lvl.MAC_NDC_PKG_CD) like '%*%'


left join  `anbc-prod.fdl_ent_cnfv_prod.v_drug_mac_hist` v_drg_mac_ndc_lvl on
clms.bill_mac_list_id=v_drg_mac_ndc_lvl.mac_list_id and
v_drg_mac_ndc_lvl.mac_stus_cd='A'
and clms.fill_dt between v_drg_mac_ndc_lvl.mac_eff_dt and v_drg_mac_ndc_lvl.mac_exprn_dt and
clms.gpi_cd=v_drg_mac_ndc_lvl.mac_gpi_cd and
-- clms.gppc_cd = v_drg_ucl_ndc_lvl.mac_gppc_cd and
clms.drug_id= concat(v_drg_mac_ndc_lvl.MAC_NDC_LBLR_ID, v_drg_mac_ndc_lvl.MAC_NDC_PROD_CD, v_drg_mac_ndc_lvl.MAC_NDC_PKG_CD)

left join  `anbc-prod.fdl_ent_cnfv_prod.v_drug_mac_hist` v_drg_mac_gpi_lvl on
clms.bill_mac_list_id=v_drg_mac_gpi_lvl.mac_list_id and
v_drg_mac_gpi_lvl.mac_stus_cd='A'
and clms.fill_dt between v_drg_mac_gpi_lvl.mac_eff_dt and v_drg_mac_gpi_lvl.mac_exprn_dt and
clms.gpi_cd=v_drg_mac_gpi_lvl.mac_gpi_cd and
 v_drg_mac_gpi_lvl.mac_gppc_cd like '%*%' and
concat(v_drg_mac_gpi_lvl.MAC_NDC_LBLR_ID, v_drg_mac_gpi_lvl.MAC_NDC_PROD_CD, v_drg_mac_gpi_lvl.MAC_NDC_PKG_CD) like '%*%';





create or replace table   `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_claims_testing`
as
select main.* from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_claims_testing_stg `main`
join 
(select CLM_NBR,CLM_SEQ_NBR,min(mac_gpi_seq_nbr) as min_gpi_seq_nbr,min(mac_ndc_seq_nbr) as min_ndc_seq_nbr from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_claims_testing_stg group by all 
-- having count(*)>1
) dup
on 
 (main.CLM_NBR=dup.CLM_NBR and main.CLM_SEQ_NBR=dup.CLM_SEQ_NBR and  dup.min_gpi_seq_nbr is not null and main.mac_gpi_seq_nbr=dup.min_gpi_seq_nbr and dup.min_ndc_seq_nbr is  null )
or  (main.CLM_NBR=dup.CLM_NBR and main.CLM_SEQ_NBR=dup.CLM_SEQ_NBR and  dup.min_ndc_seq_nbr is not null and main.mac_ndc_seq_nbr=dup.min_ndc_seq_nbr and dup.min_gpi_seq_nbr is  null) 
or  (main.CLM_NBR=dup.CLM_NBR and main.CLM_SEQ_NBR=dup.CLM_SEQ_NBR and  dup.min_ndc_seq_nbr is not null and main.mac_ndc_seq_nbr=dup.min_ndc_seq_nbr and  dup.min_ndc_seq_nbr is not null and main.mac_ndc_seq_nbr=dup.min_ndc_seq_nbr) 




create or replace table anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_sosc_min_gnrc_prices as
with init_drug_list as (
select mac_gpi_cd,mac_gppc_cd,drug_id,not ucl_gnrc_unt_cost_amt =0 as gnrc_flag,  not ucl_brnd_unt_cost_amt =0 as brnd_flag, case when drug_id like '%*%' then 'GPI' else 'NDC' end as prc_lvl
from anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_cmk_ucl_drug_current_pricing src

inner join (select * from `anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_cmk_vcml_reference` where customer_id ='672C' and rec_curr_ind='Y') vcml_ref 
on vcml_ref.vcml_id=src.mac_list_id
group by all 
) ,
t1 as (
  select mac_gpi_cd,mac_gppc_cd,drug_id,prc_lvl,

  CASE
    WHEN SUM(CASE WHEN gnrc_flag = TRUE  THEN 1 ELSE 0 END) > 0 THEN TRUE
    WHEN SUM(CASE WHEN gnrc_flag = FALSE THEN 1 ELSE 0 END) > 0 THEN FALSE
    ELSE NULL
  END AS gnrc_flag,
CASE
    WHEN SUM(CASE WHEN brnd_flag = TRUE  THEN 1 ELSE 0 END) > 0 THEN TRUE
    WHEN SUM(CASE WHEN brnd_flag = FALSE THEN 1 ELSE 0 END) > 0 THEN FALSE
    ELSE NULL
  END AS brnd_flag
  from init_drug_list
group by all 
),

clms_ndc_join as(

  select distinct  clm_ndc.* from t1 
  left join `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_claims_testing` clm_ndc
    on clm_ndc.gpi_cd=t1.mac_gpi_cd 
    and clm_ndc.drug_id=t1.drug_id
    and t1.prc_lvl='NDC'
  where clm_ndc.gpi_cd is not null
  

),
clms_gpi_join as (
select distinct clm_gpi.* from t1 
left join `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_claims_testing` clm_gpi
on clm_gpi.gpi_cd=t1.mac_gpi_cd 
and t1.prc_lvl='GPI'
  
  where clm_gpi.gpi_cd is not null
  and concat(clm_gpi.CLM_NBR,clm_gpi.clm_seq_nbr) not in (
    select distinct concat(CLM_NBR,clm_seq_nbr) from clms_ndc_join
  )

)


,t2 as (
select t1.* ,
case when t1.gnrc_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Generic'   then clm_ndc.adj_ndc_gnrc_prc
when t1.gnrc_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Generic' then clm_gpi.adj_gpi_gnrc_prc
end as gnrc_prc,

case when t1.gnrc_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Generic'   then clm_ndc.clm_nbr
when t1.gnrc_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Generic' then clm_gpi.clm_nbr
end as gnrc_clm_nbr,

case when t1.gnrc_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Generic'   then clm_ndc.clm_seq_nbr
when t1.gnrc_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Generic' then clm_gpi.clm_seq_nbr
end as gnrc_clm_seq_nbr,




case when t1.brnd_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Brand'   then clm_ndc.adj_ndc_brnd_prc
when t1.brnd_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Brand' then clm_gpi.adj_gpi_brnd_prc
end as brnd_prc,

case when t1.brnd_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Brand'   then clm_ndc.clm_nbr
when t1.brnd_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Brand' then clm_gpi.clm_nbr
end as brnd_clm_nbr,

case when t1.brnd_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Brand'   then clm_ndc.clm_seq_nbr
when t1.brnd_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Brand' then clm_gpi.clm_seq_nbr
end as brnd_clm_seq_nbr,


from t1 --drug_list
left join clms_ndc_join clm_ndc
on clm_ndc.gpi_cd=t1.mac_gpi_cd 
and clm_ndc.drug_id=t1.drug_id
and t1.prc_lvl='NDC'

left join clms_gpi_join clm_gpi
on clm_gpi.gpi_cd=t1.mac_gpi_cd 
and t1.prc_lvl='GPI'
and clm_ndc.gpi_cd is null


)


select mac_gpi_cd,mac_gppc_cd,drug_id,gnrc_flag, prc_lvl ,gnrc_prc,gnrc_clm_nbr,gnrc_clm_seq_nbr, 
current_timestamp as created_ts

from t2 qualify gnrc_prc=min(gnrc_prc) over ( partition by mac_gpi_cd,mac_gppc_cd,drug_id,gnrc_flag, prc_lvl);





create or replace table anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_sosc_min_brnd_prices as
with init_drug_list as (
select mac_gpi_cd,mac_gppc_cd,drug_id,not ucl_gnrc_unt_cost_amt =0 as gnrc_flag,  not ucl_brnd_unt_cost_amt =0 as brnd_flag, case when drug_id like '%*%' then 'GPI' else 'NDC' end as prc_lvl
from anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_cmk_ucl_drug_current_pricing src

inner join (select * from `anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_cmk_vcml_reference` where customer_id ='672C' and rec_curr_ind='Y') vcml_ref 
on vcml_ref.vcml_id=src.mac_list_id
group by all 
) ,
t1 as (
  select mac_gpi_cd,mac_gppc_cd,drug_id,prc_lvl,

  CASE
    WHEN SUM(CASE WHEN gnrc_flag = TRUE  THEN 1 ELSE 0 END) > 0 THEN TRUE
    WHEN SUM(CASE WHEN gnrc_flag = FALSE THEN 1 ELSE 0 END) > 0 THEN FALSE
    ELSE NULL
  END AS gnrc_flag,
CASE
    WHEN SUM(CASE WHEN brnd_flag = TRUE  THEN 1 ELSE 0 END) > 0 THEN TRUE
    WHEN SUM(CASE WHEN brnd_flag = FALSE THEN 1 ELSE 0 END) > 0 THEN FALSE
    ELSE NULL
  END AS brnd_flag
  from init_drug_list
group by all 
),

clms_ndc_join as(

  select distinct  clm_ndc.* from t1 
  left join `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_claims_testing` clm_ndc
    on clm_ndc.gpi_cd=t1.mac_gpi_cd 
    and clm_ndc.drug_id=t1.drug_id
    and t1.prc_lvl='NDC'
  where clm_ndc.gpi_cd is not null
  

),
clms_gpi_join as (
select distinct clm_gpi.* from t1 
left join `anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_claims_testing` clm_gpi
on clm_gpi.gpi_cd=t1.mac_gpi_cd 
and t1.prc_lvl='GPI'
  
  where clm_gpi.gpi_cd is not null
  and concat(clm_gpi.CLM_NBR,clm_gpi.clm_seq_nbr) not in (
    select distinct concat(CLM_NBR,clm_seq_nbr) from clms_ndc_join
  )

)


,t2 as (
select t1.* ,
case when t1.gnrc_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Generic'   then clm_ndc.adj_ndc_gnrc_prc
when t1.gnrc_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Generic' then clm_gpi.adj_gpi_gnrc_prc
end as gnrc_prc,

case when t1.gnrc_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Generic'   then clm_ndc.clm_nbr
when t1.gnrc_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Generic' then clm_gpi.clm_nbr
end as gnrc_clm_nbr,

case when t1.gnrc_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Generic'   then clm_ndc.clm_seq_nbr
when t1.gnrc_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Generic' then clm_gpi.clm_seq_nbr
end as gnrc_clm_seq_nbr,




case when t1.brnd_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Brand'   then clm_ndc.adj_ndc_brnd_prc
when t1.brnd_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Brand' then clm_gpi.adj_gpi_brnd_prc
end as brnd_prc,

case when t1.brnd_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Brand'   then clm_ndc.clm_nbr
when t1.brnd_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Brand' then clm_gpi.clm_nbr
end as brnd_clm_nbr,

case when t1.brnd_flag and t1.prc_lvl='NDC' and clm_ndc.Generic_Brand='Brand'   then clm_ndc.clm_seq_nbr
when t1.brnd_flag and t1.prc_lvl='GPI' and clm_gpi.Generic_Brand='Brand' then clm_gpi.clm_seq_nbr
end as brnd_clm_seq_nbr,


from t1
left join clms_ndc_join clm_ndc
on clm_ndc.gpi_cd=t1.mac_gpi_cd 
and clm_ndc.drug_id=t1.drug_id
and t1.prc_lvl='NDC'

left join clms_gpi_join clm_gpi
on clm_gpi.gpi_cd=t1.mac_gpi_cd 
and t1.prc_lvl='GPI'
and clm_ndc.gpi_cd is null


)


select mac_gpi_cd,mac_gppc_cd,drug_id,brnd_flag, prc_lvl ,brnd_prc,brnd_clm_nbr,brnd_clm_seq_nbr, 
current_timestamp as created_ts

from t2 qualify brnd_prc=min(brnd_prc) over ( partition by mac_gpi_cd,mac_gppc_cd,drug_id,brnd_flag, prc_lvl);





create table anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_sosc_pricing as
select * ,current_timestamp as created_ts from (
select * ,
case when vcml_gnrc_price=0 then 0.000
else ((gnrc_unt_cost_amt-vcml_gnrc_price)/vcml_gnrc_price) *100 end as gnrc_chg_percent,
case when vcml_brnd_price=0 then 0.000
else ((brnd_unt_cost_amt-vcml_brnd_price)/vcml_brnd_price) *100 end as brnd_chg_percent,
from (

select vcml_price.mac_list_id,bsmac.mac_gpi_cd,bsmac.mac_gppc_cd, bsmac.drug_id, 
bsmac.mac_list_id as bsmac_list_id,
bsmac.ucl_gnrc_unt_cost_amt as bsmac_gnrc_price,bsmac.ucl_brnd_unt_cost_amt as bsmac_brnd_price, 
bsmac.mac_eff_dt as bsmac_eff_dt , bsmac.mac_exprn_dt as bsmac_exprn_dt,
vcml_price.ucl_gnrc_unt_cost_amt as vcml_gnrc_price,vcml_price.ucl_brnd_unt_cost_amt as vcml_brnd_price, 
vcml_price.mac_eff_dt as vcml_eff_dt , vcml_price.mac_exprn_dt as vcml_exprn_dt,
        pr.floor_amt AS floor_amt
      , 'Floor' AS floor_amt_category
      , pr.cap_amt AS cap_amt
      , 'Cap' AS cap_amt_category
      , pr.rec_effective_date AS floor_eff_dt
      , pr.rec_expiration_date AS floor_exprn_dt
        , ovd.brnd_price_ovrd_amt AS brnd_price_ovrd_amt
      , ovd.gnrc_price_ovrd_amt AS gnrc_price_ovrd_amt
      , ovd.price_ovrd_eff_dt AS price_ovrd_eff_dt
      , ovd.price_ovrd_exprn_dt AS price_ovrd_exprn_dt
      ,clms_gnrc_min.gnrc_prc as clm_min_gnrc_prc
      ,clms_gnrc_min.gnrc_clm_dtls
      ,clms_brnd_min.brnd_prc as clm_min_brnd_prc
      ,clms_brnd_min.brnd_clm_dtls
      ,coalesce(ovd.gnrc_price_ovrd_amt,pr.floor_amt, case when vcml_price.ucl_gnrc_unt_cost_amt>clms_gnrc_min.gnrc_prc then clms_gnrc_min.gnrc_prc else  vcml_price.ucl_gnrc_unt_cost_amt end ) as gnrc_unt_cost_amt

      ,coalesce(ovd.brnd_price_ovrd_amt, case when vcml_price.ucl_brnd_unt_cost_amt>clms_brnd_min.brnd_prc then clms_brnd_min.brnd_prc else  vcml_price.ucl_brnd_unt_cost_amt end ) as brnd_unt_cost_amt
      ,case when ovd.gnrc_price_ovrd_amt is not null then 'Override'
      when pr.floor_amt is not  null then 'Floor'
      when vcml_price.ucl_gnrc_unt_cost_amt>clms_gnrc_min.gnrc_prc then 'Claims_Min_Price'
        
        else 'Existing_Price'
      end as gnrc_price_category
      ,case when ovd.brnd_price_ovrd_amt is not null then 'Override'
      when vcml_price.ucl_brnd_unt_cost_amt>clms_brnd_min.brnd_prc then 'Claims_Min_Price'
        else 'Existing_Price'
      end as brnd_price_category


from 

anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_cmk_ucl_drug_current_pricing bsmac

inner join (select * from `anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_cmk_vcml_reference` where customer_id ='672C' and rec_curr_ind='Y') vcml_ref 
on vcml_ref.base_mac_list_id=bsmac.mac_list_id

left join anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_cmk_ucl_drug_current_pricing vcml_price
on vcml_price.mac_list_id = vcml_ref.vcml_id
      AND vcml_price.mac_gpi_cd = bsmac.mac_gpi_cd
      AND vcml_price.mac_gppc_cd = bsmac.mac_gppc_cd
      AND vcml_price.drug_id = bsmac.drug_id
      AND vcml_price.mac_exprn_dt > Current_Date
      AND vcml_price.valid_gppc = 'Y'
      AND vcml_price.ucl_stus_cd = 'A'
      AND vcml_price.curr_ind = 'Y'
LEFT JOIN
      `anbc-prod.fdl_gdp_ae_ent_enrv_prod.v_cmk_ucl_drug_override_pricing` ovd
    ON
      ovd.vcml_id = vcml_price.mac_list_id
      AND ovd.mac_gpi_cd = bsmac.mac_gpi_cd
      AND ovd.mac_gppc_cd = bsmac.mac_gppc_cd
      AND ovd.drug_id = bsmac.drug_id
      -- AND ovd.rec_curr_ind = 'Y'
      AND Current_Date BETWEEN ovd.price_ovrd_eff_dt AND ovd.price_ovrd_exprn_dt
      LEFT JOIN
      `anbc-prod.fdl_gdp_ae_ent_enrv_prod.prc_cmk_drug_floor_pricing` pr
    ON
      pr.vcml_id = vcml_price.mac_list_id
      AND pr.mac_gpi_cd = bsmac.mac_gpi_cd
      AND pr.mac_gppc_cd = bsmac.mac_gppc_cd
      AND pr.drug_id = bsmac.drug_id
      AND pr.rec_curr_ind = 'Y'
      AND pr.rec_expiration_date = '2039-12-31'
      AND pr.floor_amt <> 0.00000
      AND Current_Date BETWEEN pr.rec_effective_date AND pr.rec_expiration_date
LEFT JOIN ( select mac_gpi_cd,mac_gppc_cd,drug_id,gnrc_flag, prc_lvl ,gnrc_prc,Array_Agg(struct(gnrc_clm_nbr,gnrc_clm_seq_nbr) ) as gnrc_clm_dtls from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_sosc_min_gnrc_prices group by all) clms_gnrc_min
on
 clms_gnrc_min.mac_gpi_cd = bsmac.mac_gpi_cd
      AND clms_gnrc_min.mac_gppc_cd = bsmac.mac_gppc_cd
      AND clms_gnrc_min.drug_id = bsmac.drug_id

LEFT JOIN ( select mac_gpi_cd,mac_gppc_cd,drug_id,brnd_flag, prc_lvl ,brnd_prc,Array_Agg(struct(brnd_clm_nbr,brnd_clm_seq_nbr)) as brnd_clm_dtls from anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_peba_sosc_min_brnd_prices group by all) clms_brnd_min
on
 clms_brnd_min.mac_gpi_cd = bsmac.mac_gpi_cd
      AND clms_brnd_min.mac_gppc_cd = bsmac.mac_gppc_cd
      AND clms_brnd_min.drug_id = bsmac.drug_id

where 
  bsmac.mac_exprn_dt > Current_Date
      AND bsmac.valid_gppc = 'Y'
      AND bsmac.ucl_stus_cd = 'A'
      AND bsmac.curr_ind = 'Y'
      and vcml_price.mac_list_id is not null

)) where gnrc_chg_percent!=0 or brnd_chg_percent!=0 

