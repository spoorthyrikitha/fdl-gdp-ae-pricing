truncate table {self.my_dict["GMS ENR GER OPT BASE MAC LISTS WR"]} ;

insert into {self.my_dict["GMS ENR GER OPT BASE MAC LISTS WR"]}
select
drug_mac_hist_gid
,lvl1_acct_gid
,prod_gid
,mac_list_id
,mac_gpi_cd
,mac_gppc_cd
,mac_ndc_lblr_id
,mac_ndc_prod_cd
,mac_ndc_pkg_cd
,mac_seq_nbr
,chg_pgm_nm
,chg_user_nm
,trim(curr_ind) as curr_ind
,mac_cost_amt
,mac_eff_dt
,mac_exprn_dt
,trim(mac_stus_cd) as mac_stus_cd
,rec_add_ts
,rec_chg_ts
,src_add_dt
,src_chg_ts
,rec_hist_gid
,mac_ndc_lblr_id||mac_ndc_prod_cd||mac_ndc_pkg_cd as drug_id
,valid_gppc
,gnrc_drug_pkg_cd
from (
select T1.*
,case when mac_gppc_cd = '********' then 'Y'
when mac_gppc_cd = gnrc_drug_pkg_cd then 'Y'
else 'N' end as valid_gppc
FROM
(
select a.*,b.gnrc_drug_pkg_cd
from {self.my_dict["FDM CNFV DRUG MAC HIST"]} a
left outer join {self.my_dict["FDM CNFV DRUG DENORM"]} b
on a.mac_ndc_lblr_id||a.mac_ndc_prod_cd||a.mac_ndc_pkg_cd = b.drug_id
where trim(a.curr_ind) = 'Y'
and trim(a.mac_stus_cd) = 'A'
) T1
) T2
;