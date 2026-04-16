### =============================================
###
### Script Name: gms_unified_pricing_engine.py
###
### Description: This script provides a unified interface for managing and executing
###         pricing processes within the GMS framework.
###
### Version: 1.0
###
### Date: 15-May-2025
###
### Author: Nagaraj Pethe
###
### ==============================================

import time
from datetime import datetime

class UnifiedPricingEngine:

    def __init__(self, lob, product, process_name, sub_process, cloning=False, rxclaim_format=False, use_overrides=True, use_floors=True, use_bounds=False, **kwargs):
        """
        :param lob: Line of Business (e.g. Caremark, Carelon, Aetna)
        :param product: Pricing product (e.g. GER, TrueCost, UCL)
        :param process_name: Type of Process being executed (e.g. Impelementation Model [imp_model], Algo Run [algo])
        :param sub_process: Sub-process being executed (e.g. Type1, Type2, LP, CP, etc.)
        :param cloning: Default False. Use True if VCML Cloning process is required
        :param rxclaim_format: Default False. Use True if RxClaim format is required. The final table should have RxClaim format columns
        :param use_overrides: Default True. Turn it to False if overrides is not applicable for a specific process
        :param use_floors: Default True. Turn it to False if floors is not applicable for a specific process
        :param use_bounds: Default False. Turn it to True if bounds is applicable for a specific process (e.g. CP runs). use_floors needs to be True for the bounds to be picked up.
        :param kwargs: Additional parameters if required to be added
        :return: None
        """
        self.lob = lob.lower()
        self.product = product.lower()
        self.process_name = process_name.lower()
        self.sub_process = sub_process.lower()
        self.cloning = cloning
        self.rxclaim_format = rxclaim_format
        self.use_overrides = use_overrides
        self.use_floors = use_floors
        self.use_bounds = use_bounds
        self.kwargs = kwargs
        self.timezone = '"America/Chicago"'
        self.today = datetime.now()
        self.transaction_type_cd = self.sub_process.replace("type", "")
        self.lob_dict = {
            'all': {
                'ger': {
                    'imp_model': ['type1', 'type2', 'type3', 'type4', 'type5', 'type6'],
                },
                # 'truecost': {
                    
                # },
                # 'ucl': {
                    
                # },
                'all': {
                    'core_data': ['override', 'floor', 'crosswalk', 'base_pricing'],
                    'imp_model': ['type1', 'type2', 'type3', 'type4', 'type5', 'type6','maint'],
                }
            },
            'caremark': {
                'ger': {
                    'imp_model': ['type1', 'type2', 'type3', 'type4', 'type6', 'maint'],
                    'algo': ['lp_cmps','lp_psot', 'lp_cust', 'cp'],
                    'adhoc': ['gpi_ndc','glob_maint']
                },
                'truecost': {
                    'imp_model': ['type1', 'type3', 'type4', 'type6', 'maint'],
                    'tru_mac': ['type1', 'type3', 'type4', 'type6', 'maint'],
                    'algo': ['lp_psot', 'lp_cust'],
                    'adhoc': ['gpi_ndc']
                },
                'ucl': {
                    'imp_model': ['type1', 'type2', 'type3', 'type4', 'type6', 'maint'],
                    'algo': ['lp_psot', 'lp_cust'],
                    'adhoc': ['gpi_ndc']
                }
            },
            'carelon': {
                'ger': {
                    'imp_model': ['type1', 'type2', 'type3', 'type4', 'type5', 'maint'],
                    'algo': ['lp_psot', 'lp_cust', 'sf']
                },
                # 'truecost': {
                #     'imp_model': [],
                #     'algo': []
                # }
            },
            'aetna': {
                'ger': {
                    # 'imp_model': [],
                    'algo': ['sf']
                },
                # 'truecost': {
                #     'imp_model': [],
                #     'algo': []
                # }
            }
        }
        self.reset_variables()
        self.validate_object_parameters()
        self.set_query_parameters()


    def reset_variables(self):
        """
        This function resets all the variables to default values
        :return: None
        """
        self.lob_short = None
        self.product_dict = None
        self.process_dict = None
        self.sub_process_data = None
        self.table_name = None
        self.owner_name = None
        self.project_name = None
        self.dataset_name = None
        self.create_table_name = None
        self.create_mac_pricing_cols = None
        self.create_mac_apeal_cols = None
        self.ddl = None
        self.cloning_condition = None
        self.vcml_for_join = None
        self.rec_user = None
        self.created_text_file_name_prefix = None
        self.created_text_file_name = None
        self.base_mac_list_id = None
        self.src_tbl_nm = None
        self.rec_curr_ind = None
        self.change_percent_cols = None
        self.floor_cols = None
        self.floor_join = None
        self.override_cols = None
        self.override_join = None
        self.mac_ucl = None
        self.src_filter_conditions = None
        self.src_filter_additional_conditions = None
        self.customer_id = None
        self.chnl_ind = None
        self.brnd_scale_factor = None
        self.gnrc_scale_factor = None
        self.vcml_id = None
        self.process_name_details = None
        self.run_id = None
        self.mac_maint_join = None
        self.base_pricing_join_conditions = None
        self.custom_date_join = None
        self.calc_cols = None
        self.final_calc_cols = None
        self.calc_dates = None
        self.truecost_drug_pricing_join = None
        self.override_cols = None
        self.prc_nm = None
        self.base_cost_amt = None
        self.vcml_cost_amt = None
        self.mac_apeal_cd = None
        self.src_filter_additional_conditions = None
        self.calc_deact_cols = None
        self.calc_deact_dates = None
        self.vcml_check = None
        self.pricing_active_records_insertion_query = None
        self.vcml_reference_update_query = None
        self.vcml_reference_insert_query = None
        self.vcml_reference_work_update_query = None
        self.pricing_deactivate_records_query = None
        self.pricing_history_records_query = None
        self.pricing_ins_approval_query = None
        self.price_stack_query = None
        self.process_gid = None
        self.process_gid_insert_query = None
        self.process_gid_update_query = None
        self.process_audit_log_insert_query = None
        self.process_audit_log_update_query = None
        self.task_name = None
        self.process_step = None
        self.failed_reason = None
        self.logfile_path = None
        self.status = None
        self.process_status = None
        self.pricing_cols = None
        self.lp_approved_pricing_query = None
        self.cp_approved_pricing_query = None
        self.cp_approved_bounds_query = None
        self.lp_price_qc_query = None
        self.cp_price_qc_query = None
        self.audit_report = None
        self.insert_truecost_imp_columns = None
        self.audit_truecost_imp_columns = None
        self.calc_truecost_imp_columns = None
        self.brand_price_length_check = None
        self.mac_apeal_cd_check = None
        self.current_pricing_join = None
        self.mac_list_id_prefix = None
        self.macprc = None
        self.ndclabel = None
        self.final_mac_exprn_dt = None
        self.product_col = None
        self.lob_col = None
        self.qc_cte = None
        self.rec_expiration_date_new_update = None
        self.clone_join=None
        self.rejection_reason_filter=None

    def validate_object_parameters(self):
        """
        This funtion will validate the parameters passed during Object creation
        :return: None
        """

        try:
            self.product_dict = self.lob_dict[self.lob]
            # print(self.product_dict)
        except KeyError:
            # print(f"Line of Business (LOB) provided - '{self.lob}' is invalid..\n    Valid LOBs - {list(self.lob_dict.keys())}")
            print(f"Line of Business (LOB) provided - '{self.lob}' is invalid..")
            print(f"\tValid LOBs - {list(self.lob_dict.keys())}")
            exit(1)
        
        try:
            self.process_dict = self.product_dict[self.product]
            # print(self.process_dict)
        except KeyError:
            # print(f"Product information provided - '{self.product}' is invalid..\n    Valid Products - {list(self.product_dict.keys())}")
            print(f"Product information provided - '{self.product}' is invalid..")
            print(f"\tValid Products for '{self.lob.title()}' LOB : {list(self.product_dict.keys())}")
            exit(1)
        
        try:
            self.sub_process_data = self.process_dict[self.process_name]
            # print(self.sub_process_data)
        except KeyError:
            # print(f"Process information provided - '{self.process_name}' is invalid..\n    Valid Processes - {list(self.process_dict.keys())}")
            print(f"Process information provided - '{self.process_name}' is invalid..")
            print(f"\tValid Processes for '{self.lob.title()} - {self.product.upper()}' Product : {list(self.process_dict.keys())}")
            exit(1)

        try:
            if self.sub_process in self.sub_process_data:
                # print(f"Sub-Process - {self.sub_process} is valid entry for {self.product} - {self.process_name}")
                print("Unified Pricing Engine Initiated...")

                if self.cloning and (self.lob not in ['caremark','all'] or self.process_name != 'imp_model' or self.sub_process not in ['type2', 'type3']):
                    print("VCML Cloning process is only applicable for Caremark or All Implementation Model - Type2 (Scale Factor) and Type3 (New VCML)")
                    exit(1)
            else:
                raise Exception
        except Exception:
            # print(f"Sub-Process information provided - '{self.sub_process}' is invalid..\n    Valid Sub-Processes - {self.sub_process_data}")
            print(f"Sub-Process information provided - '{self.sub_process}' is invalid..")
            print(f"\tValid Sub-Processes for '{self.lob.title()} - {self.product.upper()} - {self.process_name}' Process: {self.sub_process_data}")
            exit(1)

        try:
            if self.use_bounds == True and self.use_floors == False:
                raise Exception
        except Exception:
            print(f"Floors needs to be used for the Bounds logic to work for the {self.sub_process.upper()} process..")
            print(f"\tValues provided use_bounds: {self.use_bounds}; use_floors: {self.use_floors}")
            exit(1)
    

    def set_query_parameters(self):
        """
        This function sets all the required parameters to generate query.
        :return: None
        """
        # set parameters for process_gid
        # if self.process_id is None or self.process_id == "":
        #     self.process_id = self.generate_process_id()
        # else:
        #     self.process_id = "src.process_gid" if self.process_name == "algo" else f"'{self.process_id}'"  # WIP

        # Generate Short LOB names
        if self.lob == "caremark":
            self.lob_short = "cmk"
        elif self.lob == "carelon":
            self.lob_short = "irx"
        elif self.lob == "aetna":
            self.lob_short = "aet"
        else:
            self.lob_short = self.lob[:3]  # Default to first 3 characters if not recognized

        # set parameters to generate table name
        if self.sub_process in ['cp', 'sf']:
            self.table_name_gen = self.sub_process + "_algo"
        else:
            self.table_name_gen = self.sub_process
        
        # set parameters for run_id
        if self.process_name in ["imp_model", "tru_mac"]:
            self.run_id = f"'IM-T{self.transaction_type_cd}-{self.today.strftime('%Y%m%d%H%M%S%f')}'"    # WIP
        elif self.process_name == "algo" or self.sub_process == 'gpi_ndc':
            self.run_id = "src.run_id"   # WIP
        else:
            self.run_id = f"'{self.sub_process.upper()}_{self.today.strftime('%Y%m%d%H%M%S%f')}' || '_' || src.customer_id"

        # set parameter for MAC or UCL keyword
        if (self.product == "truecost" or self.product == "ucl"  ) and self.process_name != "tru_mac":
            self.mac_ucl = "ucl"
        else:
            self.mac_ucl = "mac"
            
        # set parameters for customer_id, chnl_ind, brnd_scale_factor, gnrc_scale_factor,
        # vcml_id, base_mac_list_id, rec_curr_ind (imp_model), custom_date_join
        if self.process_name in ["imp_model", "tru_mac"]:
            # customer_id
            self.customer_id = "src.customer_id"
            # chnl_ind
            self.chnl_ind = "src.chnl_ind"
            # scale_factor
            if self.product in ["ger"] or self.process_name == "tru_mac" :
                self.brnd_scale_factor = "NULL"
                self.gnrc_scale_factor = "src.scale_factor_new"
            elif self.product == "truecost" or self.product == "ucl":
                self.brnd_scale_factor = "src.scale_factor_new"
                self.gnrc_scale_factor = "src.scale_factor_new"
            # vcml_id
            self.vcml_id = "src.vcml_id"
            # base_mac_list_id
            if self.sub_process == "type1" or self.sub_process == "type3":
                self.base_mac_list_id = "src.base_mac_list_id_new"
            else:
                self.base_mac_list_id = "src.base_mac_list_id_old"
            # base_pricing_join_conditions
            self.base_pricing_join_conditions = ""
            # rec_curr_ind
            if self.product == "truecost":
                self.rec_curr_ind = "T"
            elif self.product == "ucl":
                self.rec_curr_ind = "U"
            else:
                self.rec_curr_ind = "Y"
            # custom_date_join
            self.custom_date_join = "AND custom_date.transaction_type_cd = temp.transaction_type_cd"
        elif self.process_name in ["algo", "adhoc"]:
            # customer_id
            self.customer_id = "ref.customer_id"
            # chnl_ind
            self.chnl_ind = "ref.chnl_ind"
            # scale_factor
            if self.product == "ger":
                self.brnd_scale_factor = "NULL"
                self.gnrc_scale_factor = "ref.scale_factor"
            elif self.product == "truecost" or self.product == "ucl":
                self.brnd_scale_factor = "ref.scale_factor"
                self.gnrc_scale_factor = "ref.scale_factor"
            # vcml_id
            self.vcml_id = "src.mac_list_id"
            # base_mac_list_id
            self.base_mac_list_id = "ref.base_mac_list_id"
            # base_pricing_join_conditions
            if self.sub_process == "cp" or self.sub_process == "sf":
                self.base_pricing_join_conditions = ""
            else:
                self.base_pricing_join_conditions = """AND mac.mac_gpi_cd = src.mac_gpi_cd
      AND mac.mac_gppc_cd = src.mac_gppc_cd
      AND mac.drug_id = src.drug_id"""
            # base_mac_list_id
            self.custom_date_join = "AND custom_date.run_id = temp.run_id"

        # set parametes for Cloning process
        if self.cloning:
            self.cloning_condition = "src.clone_vcml IS NOT NULL"
            self.vcml_for_join = "src.vcml_id"
            self.src_filter_additional_conditions = "AND clone_price.mac_list_id IS NOT NULL"
            self.mac_maint_join = f"""LEFT JOIN
      `{{GMS ENR PRICING MAC MAINT RO}}` mac_maint
    ON
      mac_maint.mac_list_id = src.clone_vcml
      AND mac_maint.mac_gpi_cd = mac.mac_gpi_cd
      AND mac_maint.mac_gppc_cd = mac.mac_gppc_cd
      AND mac_maint.drug_id = mac.drug_id
      AND extract(date from mac_maint.process_ts) = Current_Date"""
        else:
            self.cloning_condition = "src.clone_vcml IS NULL"
            self.vcml_for_join = "src.vcml_id"
            self.src_filter_additional_conditions = ""
            self.mac_maint_join = ""
        
        # set parameter for Source table & filter conditions
        if self.process_name in ["imp_model", "tru_mac"]:
            self.src_tbl_nm = f'{{GMS ENR VCML REFERENCE WRK}}'
            self.src_filter_conditions = f"""WHERE EXTRACT(DATE FROM src.process_date) = CURRENT_DATE
      AND src.rec_curr_ind = '{self.rec_curr_ind}'
      AND src.transaction_type_cd = '{self.transaction_type_cd}'
      AND src.etl_processed_timestamp IS NULL
      AND {self.cloning_condition}"""
            if self.process_name == "tru_mac":
                self.src_filter_additional_conditions = "AND src.vcml_id like 'MAC%'"
            elif self.product == "truecost":
                self.src_filter_additional_conditions = "AND src.vcml_id like 'TRU%'"
            elif self.product == "ucl":
                self.src_filter_additional_conditions = "AND src.vcml_id LIKE 'UCL%'"
        elif self.process_name == "algo" or self.process_name == "adhoc":
            if self.sub_process == "lp_psot" or self.sub_process == "lp_cust" or self.sub_process == "lp_cmps":
                self.src_tbl_nm = f'{{GMS ENR LP PRICE QC RO}}'
                self.src_filter_conditions = f"WHERE src.valid_record_ind = 'Y'"
            elif self.sub_process == "sf":
                self.src_tbl_nm = f'{{GMS ENRV SF RECOMMENDATION RO}}'
                self.src_filter_conditions = f"WHERE src.valid_record_ind = 'Y'"
            elif self.sub_process == "cp":
                self.src_tbl_nm = f'{{GMS ENRV CP FACTORS RO}}'
                self.src_filter_conditions = f"WHERE src.valid_record_ind = 'Y'"
            elif self.sub_process == "gpi_ndc":
                self.src_tbl_nm = f'{{GMS ENRV GPI NDC RO}}'
                self.src_filter_conditions = f"WHERE src.valid_record_ind = 'Y'"
            self.src_filter_additional_conditions = "AND ref.vcml_id IS NOT NULL"
            self.base_mac_list_id = "ref.base_mac_list_id"
            self.vcml_for_join = "ref.vcml_id"
        
        # set parameters for Base prices, VCML prices, Override columns, Calc prices, Mac Apeal Code,
        # Final prices, Price Category, Change percent columns, PCD join (truecost only)
        if self.product == "truecost" or self.product == "ucl":
            if self.process_name == 'tru_mac':
              # base_cost_amt
              self.base_cost_amt = """NULL as base_brnd_unt_cost_amt
        , mac.mac_cost_amt AS base_gnrc_unt_cost_amt"""
              # vcml_cost_amt
              self.vcml_cost_amt = """NULL AS vcml_brnd_unt_cost_amt
        , vcml_price.mac_cost_amt AS vcml_gnrc_unt_cost_amt"""
              # override_cols
              self.override_cols = """null as brnd_price_ovrd_amt
        ,ovd.price_ovrd_amt as gnrc_price_ovrd_amt
        , ovd.price_ovrd_eff_dt AS price_ovrd_eff_dt
        , ovd.price_ovrd_exprn_dt AS price_ovrd_exprn_dt"""  
              self.mac_apeal_cd = "'Y' AS mac_apeal_cd"
              self.calc_cols = """NULL as brnd_calc_amt
      , case 
          when mac.mac_ndc_pkg_cd <> '**' and mac.mac_cost_amt = 0.00000 then 0.00000 
          else coalesce(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.mac_cost_amt * src.Scale_Factor_new) 
        end as gnrc_calc_amt
      , cast(NULL as string) as brnd_calc_category
      , case 
          when mac.mac_ndc_pkg_cd <> '**' and mac.mac_cost_amt = 0.00000 then 'Base'
          else coalesce(pcd.pcd_gnrc_category, dp.gnrc_nwa_price_type, 'Base')
        end as gnrc_calc_category"""
            else:     
              # base_cost_amt
              self.base_cost_amt = """mac.ucl_brnd_unt_cost_amt AS base_brnd_unt_cost_amt
      , mac.ucl_gnrc_unt_cost_amt AS base_gnrc_unt_cost_amt"""
              # vcml_cost_amt
              self.vcml_cost_amt = """vcml_price.ucl_brnd_unt_cost_amt AS vcml_brnd_unt_cost_amt
      , vcml_price.ucl_gnrc_unt_cost_amt AS vcml_gnrc_unt_cost_amt"""
              # override_cols
              self.override_cols = """ovd.brnd_price_ovrd_amt AS brnd_price_ovrd_amt
      , ovd.gnrc_price_ovrd_amt AS gnrc_price_ovrd_amt
      , ovd.price_ovrd_eff_dt AS price_ovrd_eff_dt
      , ovd.price_ovrd_exprn_dt AS price_ovrd_exprn_dt"""
              # mac_apeal_cd
              self.mac_apeal_cd = "mac.ucl_mac_apeal_cd AS mac_apeal_cd"
            # calc_cols
            if self.process_name == "imp_model":
                if self.cloning:
                    self.calc_cols = "Calculation Loading......"  # WIP
                else:
                    if self.product == "truecost":
                        self.calc_cols = """ CASE 
          WHEN mac.mac_ndc_pkg_cd <> '**' AND mac.ucl_brnd_unt_cost_amt = 0.00000 THEN 0.00000 
          ELSE COALESCE(pcd.pcd_amt_brnd, dp.brnd_nwa_price, mac.ucl_brnd_unt_cost_amt * src.Scale_Factor_new) 
        END AS brnd_calc_amt

      , CASE 
          WHEN mac.mac_ndc_pkg_cd <> '**' AND mac.ucl_gnrc_unt_cost_amt = 0.00000 THEN 0.00000 
          ELSE COALESCE(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, mac.ucl_gnrc_unt_cost_amt * src.Scale_Factor_new) 
        END AS gnrc_calc_amt

      , CASE 
          WHEN mac.mac_ndc_pkg_cd <> '**' AND mac.ucl_brnd_unt_cost_amt = 0.00000 THEN 'Base'
          ELSE COALESCE(pcd.pcd_brnd_category, dp.brnd_nwa_price_type, 'Base')
        END AS brnd_calc_category

      , CASE 
          WHEN mac.mac_ndc_pkg_cd <> '**' AND mac.ucl_gnrc_unt_cost_amt = 0.00000 THEN 'Base'
          ELSE COALESCE(pcd.pcd_gnrc_category, dp.gnrc_nwa_price_type, 'Base')
        END AS gnrc_calc_category"""  # WIP
                    elif self.product == "ucl":
                        self.calc_cols = """mac.ucl_brnd_unt_cost_amt * src.scale_factor_new AS brnd_calc_amt
      , mac.ucl_gnrc_unt_cost_amt * src.scale_factor_new AS gnrc_calc_amt
      , 'Base' as brnd_calc_category
      , 'Base' as gnrc_calc_category"""  # WIP
            elif self.process_name in ["algo", "adhoc"]:
                if self.sub_process in ['lp_cmps','lp_cust', 'lp_psot', 'gpi_ndc']:  # WIP
                    self.calc_cols = f"""coalesce(src.brnd_macprc, vcml_price.ucl_brnd_unt_cost_amt) AS brnd_calc_amt
      , coalesce(src.gnrc_macprc, vcml_price.ucl_gnrc_unt_cost_amt) AS gnrc_calc_amt
      , CASE WHEN src.brnd_macprc IS NULL THEN 'VCML' ELSE '{self.sub_process.upper()}' END AS brnd_calc_category
      , CASE WHEN src.gnrc_macprc IS NULL THEN 'VCML' ELSE '{self.sub_process.upper()}' END AS gnrc_calc_category"""  # WIP
            # mac_apeal_cd
            # self.mac_apeal_cd = "mac.ucl_mac_apeal_cd AS mac_apeal_cd"
            # final_calc_cols
            if self.cloning:
                self.final_calc_cols = "Calculation Loading......"  # WIP
            else:
                if self.product == "truecost":
                    self.final_calc_cols = """calc.brnd_calc_amt as brnd_unt_cost_amt
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 0.00000
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN calc.gnrc_price_ovrd_amt
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt
        ELSE calc.gnrc_calc_amt
      END AS gnrc_unt_cost_amt
    , calc.brnd_calc_category AS brnd_price_category
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 'Base'
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN 'Override'
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt_category
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt_category
        ELSE calc.gnrc_calc_category
      END AS gnrc_price_category"""   # WIP
                elif self.product == "ucl":
                    self.final_calc_cols = """CASE
        WHEN calc.brnd_calc_amt = 0.00000 THEN 0.00000
        WHEN calc.brnd_price_ovrd_amt IS NOT NULL THEN calc.brnd_price_ovrd_amt
        -- WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.brnd_calc_amt THEN calc.floor_amt
        -- WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.brnd_calc_amt THEN calc.cap_amt
        ELSE calc.brnd_calc_amt
      END AS brnd_unt_cost_amt
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 0.00000
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN calc.gnrc_price_ovrd_amt
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt
        ELSE calc.gnrc_calc_amt
      END AS gnrc_unt_cost_amt
    , CASE
        WHEN calc.brnd_calc_amt = 0.00000 THEN 'Base'
        WHEN calc.brnd_price_ovrd_amt IS NOT NULL THEN 'Override'
        -- WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.brnd_calc_amt THEN calc.floor_amt_category
        -- WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.brnd_calc_amt THEN calc.cap_amt_category
        ELSE calc.brnd_calc_category
      END AS brnd_price_category
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 'Base'
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN 'Override'
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt_category
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt_category
        ELSE calc.gnrc_calc_category
      END AS gnrc_price_category"""   # WIP

            if self.process_name == "tru_mac":
                  self.change_percent_cols = """NULL AS brnd_change_percent
  , CASE
      WHEN COALESCE(temp.vcml_gnrc_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
      ELSE ((temp.gnrc_unt_cost_amt - temp.vcml_gnrc_unt_cost_amt) / temp.vcml_gnrc_unt_cost_amt) * 100
    END AS gnrc_change_percent"""
            else:
                  self.change_percent_cols = """CASE
      WHEN COALESCE(temp.vcml_brnd_unt_cost_amt, 0.0000) = 0.00000 THEN 0.00000
      ELSE ((temp.brnd_unt_cost_amt - temp.vcml_brnd_unt_cost_amt) / temp.vcml_brnd_unt_cost_amt) * 100
    END AS brnd_change_percent
  , CASE
      WHEN COALESCE(temp.vcml_gnrc_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
      ELSE ((temp.gnrc_unt_cost_amt - temp.vcml_gnrc_unt_cost_amt) / temp.vcml_gnrc_unt_cost_amt) * 100
    END AS gnrc_change_percent"""   # WIP

        else:
            # base_cost_amt
            self.base_cost_amt = """NULL AS base_brnd_unt_cost_amt
      , mac.mac_cost_amt AS base_gnrc_unt_cost_amt"""
            # vcml_cost_amt
            self.vcml_cost_amt = """NULL AS vcml_brnd_unt_cost_amt
      , vcml_price.mac_cost_amt AS vcml_gnrc_unt_cost_amt"""
            # override_cols
            self.override_cols = """NULL AS brnd_price_ovrd_amt
      , ovd.price_ovrd_amt AS gnrc_price_ovrd_amt
      , ovd.price_ovrd_eff_dt AS price_ovrd_eff_dt
      , ovd.price_ovrd_exprn_dt AS price_ovrd_exprn_dt"""
            # calc_cols
            if self.process_name == "imp_model":
                if self.cloning:
                    self.calc_cols = """NULL AS brnd_calc_amt
      , COALESCE(mac_maint.gnrc_unt_cost_amt, clone_price.gnrc_unt_cost_amt) AS gnrc_calc_amt
      , CAST(NULL AS STRING) AS brnd_calc_category
      , CASE WHEN mac_maint.gnrc_unt_cost_amt IS NOT NULL THEN 'MAC_Maint' ELSE 'Clone' END AS gnrc_calc_category"""  # WIP
                else:
                    self.calc_cols = """NULL AS brnd_calc_amt
      , ROUND(mac.mac_cost_amt * src.scale_factor_new, 4) AS gnrc_calc_amt
      , CAST(NULL AS STRING) AS brnd_calc_category
      , 'Base' AS gnrc_calc_category"""   # WIP
            elif self.process_name in ["algo", "adhoc"]:   # WIP
                if self.sub_process in ["lp_cmps","lp_psot", "lp_cust", "gpi_ndc"]:
                    self.calc_cols = f"""NULL AS brnd_calc_amt
      , src.gnrc_macprc as gnrc_calc_amt
      , CAST(NULL AS STRING) AS brnd_calc_category
      , '{self.sub_process.upper()}' AS gnrc_calc_category"""
                elif self.sub_process == "sf" or self.sub_process == "cp":
                    self.calc_cols = f"""NULL AS brnd_calc_amt
      , ROUND(mac.mac_cost_amt * src.scale_factor, 4) AS gnrc_calc_amt
      , CAST(NULL AS STRING) AS brnd_calc_category
      , '{self.sub_process.upper()}' AS gnrc_calc_category"""
                else:
                    self.calc_cols = """Calculation Loading......"""
            # mac_apeal_cd
            self.mac_apeal_cd = "'Y' AS mac_apeal_cd"
            # final_calc_cols
            if self.cloning:
                self.final_calc_cols = """calc.brnd_calc_amt AS brnd_unt_cost_amt
    , calc.gnrc_calc_amt AS gnrc_unt_cost_amt
    , calc.brnd_calc_category AS brnd_price_category
    , calc.gnrc_calc_category AS gnrc_price_category"""   # WIP
            else:
                self.final_calc_cols = """calc.brnd_calc_amt AS brnd_unt_cost_amt
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 0.00000
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN calc.gnrc_price_ovrd_amt
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt
        ELSE calc.gnrc_calc_amt
      END AS gnrc_unt_cost_amt
    , calc.brnd_calc_category AS brnd_price_category
    , CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 'Base'
        WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN 'Override'
        WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt_category
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt_category
        ELSE calc.gnrc_calc_category
      END AS gnrc_price_category"""   # WIP

            self.change_percent_cols = """NULL AS brnd_change_percent
  , CASE
      WHEN COALESCE(temp.vcml_gnrc_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
      ELSE ((temp.gnrc_unt_cost_amt - temp.vcml_gnrc_unt_cost_amt) / temp.vcml_gnrc_unt_cost_amt) * 100
    END AS gnrc_change_percent"""   # WIP
            self.truecost_drug_pricing_join = ""
        
        # start - set parameters for Floor Columns, Bounds Join and Bound columns
        if not self.use_bounds:
            self.floor_cols = f"""pr.floor_amt AS floor_amt
      , 'Floor' AS floor_amt_category
      , pr.cap_amt AS cap_amt
      , 'Cap' AS cap_amt_category
      , pr.rec_effective_date AS floor_eff_dt
      , pr.rec_expiration_date AS floor_exprn_dt"""
            self.bounds_join = ""
            self.bounds_cols_ins_stmt = ""
            self.bounds_cols_sel_stmt = ""
            self.bounds_cols_calc = ""
            self.bounds_cols_audit_rpt = ""
        else:
            self.floor_cols = f"""CASE
          WHEN mac.mac_ndc_pkg_cd <> '**' THEN pr.floor_amt
          ELSE
            (CASE
              WHEN bounds.lower_bound IS NOT NULL AND pr.floor_amt IS NOT NULL THEN
                GREATEST(bounds.lower_bound, pr.floor_amt)
              WHEN bounds.lower_bound IS NULL AND pr.floor_amt IS NOT NULL THEN pr.floor_amt
              WHEN pr.floor_amt IS NULL AND bounds.lower_bound IS NOT NULL THEN bounds.lower_bound
              ELSE NULL
            END)
        END AS floor_amt
      , CASE
          WHEN mac.mac_ndc_pkg_cd <> '**' AND pr.floor_amt IS NOT NULL THEN 'Floor'
          ELSE
            (CASE
              WHEN bounds.lower_bound IS NOT NULL AND pr.floor_amt IS NOT NULL THEN
                CASE WHEN bounds.lower_bound > pr.floor_amt THEN 'Lower Bound'
                  ELSE 'Floor' END
              WHEN bounds.lower_bound IS NULL AND pr.floor_amt IS NOT NULL THEN 'Floor'
              WHEN pr.floor_amt IS NULL AND bounds.lower_bound IS NOT NULL THEN 'Lower Bound'
              ELSE NULL
            END)
        END AS floor_amt_category
      , CASE
          WHEN mac.mac_ndc_pkg_cd <> '**' THEN pr.cap_amt
          ELSE
            (CASE
              WHEN bounds.upper_bound IS NOT NULL AND pr.cap_amt IS NOT NULL THEN
                LEAST(bounds.upper_bound, pr.cap_amt)
              WHEN bounds.upper_bound IS NULL AND pr.cap_amt IS NOT NULL THEN pr.cap_amt
              WHEN pr.cap_amt IS NULL AND bounds.upper_bound IS NOT NULL THEN bounds.upper_bound
              ELSE NULL
            END)
          END AS cap_amt
        , CASE
          WHEN mac.mac_ndc_pkg_cd <> '**' AND pr.cap_amt IS NOT NULL THEN 'Cap'
          ELSE
            (CASE
              WHEN bounds.upper_bound IS NOT NULL AND pr.cap_amt IS NOT NULL THEN
                CASE WHEN bounds.upper_bound < pr.cap_amt THEN 'Upper Bound'
                ELSE 'Cap' END
              WHEN bounds.upper_bound IS NULL AND pr.cap_amt IS NOT NULL THEN 'Cap'
              WHEN pr.cap_amt IS NULL AND bounds.upper_bound IS NOT NULL THEN 'Upper Bound'
              ELSE NULL
            END )
        END AS cap_amt_category
      , CASE
          WHEN mac.mac_ndc_pkg_cd <> '**' THEN pr.rec_effective_date
          ELSE
            (CASE
              WHEN bounds.lower_bound IS NOT NULL AND pr.floor_amt IS NOT NULL THEN
                CASE WHEN bounds.lower_bound > pr.floor_amt THEN CURRENT_DATE
                  ELSE pr.rec_effective_date END
              WHEN bounds.lower_bound IS NULL AND pr.floor_amt IS NOT NULL THEN pr.rec_effective_date
              WHEN pr.floor_amt IS NULL AND bounds.lower_bound IS NOT NULL THEN CURRENT_DATE
              ELSE NULL
            END)
        END AS floor_eff_dt
      , CASE
          WHEN bounds.upper_bound IS NULL AND pr.floor_amt IS NULL THEN NULL
          ELSE pr.rec_expiration_date
        END AS floor_exprn_dt"""
            self.bounds_join = f"""LEFT JOIN
      `{{GMS ENRV BOUNDS PRICING RO}}` bounds
    ON
      bounds.mac_list_id = {self.vcml_id}
      AND bounds.mac_gpi_cd = mac.mac_gpi_cd
      AND bounds.run_id = src.run_id"""
            self.bounds_cols_ins_stmt = "brand_lower_bound_used, brand_upper_bound_used, generic_lower_bound_used, generic_upper_bound_used,"
            self.bounds_cols_sel_stmt = """, audit.brand_lower_bound_used
  , audit.brand_upper_bound_used
  , audit.generic_lower_bound_used
  , audit.generic_upper_bound_used"""
            self.bounds_cols_calc = """, SUM(CASE WHEN prc.brnd_price_category = 'Lower Bound' THEN 1 ELSE 0 END) AS brand_lower_bound_used
    , SUM(CASE WHEN prc.brnd_price_category = 'Upper Bound' THEN 1 ELSE 0 END) AS brand_upper_bound_used
    , SUM(CASE WHEN prc.gnrc_price_category = 'Lower Bound' THEN 1 ELSE 0 END) AS generic_lower_bound_used
    , SUM(CASE WHEN prc.gnrc_price_category = 'Upper Bound' THEN 1 ELSE 0 END) AS generic_upper_bound_used"""
            self.bounds_cols_audit_rpt = """SUM(CASE WHEN prc.brnd_price_category = 'Lower Bound' THEN 1 ELSE 0 END) AS brand_lower_bound_used
    , SUM(CASE WHEN prc.brnd_price_category = 'Upper Bound' THEN 1 ELSE 0 END) AS brand_upper_bound_used
    , SUM(CASE WHEN prc.gnrc_price_category = 'Lower Bound' THEN 1 ELSE 0 END) AS generic_lower_bound_used
    , SUM(CASE WHEN prc.gnrc_price_category = 'Upper Bound' THEN 1 ELSE 0 END) AS generic_upper_bound_used"""
            # end - set parameters for Floor Columns, Bounds Join and Bound columns

        
        # start - set parameters for Floor Join, Override Join
        self.floor_join = f"""LEFT JOIN
      `{{GMS ENRV FLOOR PRICING RO}}` pr
    ON
      pr.vcml_id = {self.vcml_id}
      AND pr.mac_gpi_cd = mac.mac_gpi_cd
      AND pr.mac_gppc_cd = mac.mac_gppc_cd
      AND pr.drug_id = mac.drug_id
      AND pr.rec_curr_ind = 'Y'
      AND pr.rec_expiration_date = '2039-12-31'
      AND pr.floor_amt <> 0.00000
      AND Current_Date BETWEEN pr.rec_effective_date AND pr.rec_expiration_date
    {self.bounds_join}"""

        self.override_join = f"""LEFT JOIN
      `{{GMS ENRV OVERRIDE PRICING RO}}` ovd
    ON
      ovd.vcml_id = {self.vcml_id}
      AND ovd.mac_gpi_cd = mac.mac_gpi_cd
      AND ovd.mac_gppc_cd = mac.mac_gppc_cd
      AND ovd.drug_id = mac.drug_id
      -- AND ovd.rec_curr_ind = 'Y'
      AND Current_Date BETWEEN ovd.price_ovrd_eff_dt AND ovd.price_ovrd_exprn_dt"""
        # end - set parameters for Floor Join, Override Join
        
        # start- pricing flag condition for cp,sf
        if self.sub_process in ['cp', 'sf']:
            self.pricing_sent_flag = f"CASE WHEN src.excluded_status = 'New Scale Factor >25%' THEN 'P' ELSE 'Y' END"
        else:
            self.pricing_sent_flag = "'Y'"
        # end -pricing flag conditions
        
        # start - set parameters for effective date and expiration date

        if self.process_name in ["imp_model", "tru_mac"]:
            if self.sub_process == "type3":
                if self.cloning:
                    self.calc_dates = f"""vcml_price.mac_eff_dt AS calc_eff_dt
      , vcml_price.mac_exprn_dt AS calc_exprn_dt"""
                else:
                    self.calc_dates = f"""mac.mac_eff_dt AS calc_eff_dt
      , mac.mac_exprn_dt AS calc_exprn_dt"""
            else:
                if self.cloning:
                    self.calc_dates = """, CASE 
            WHEN clone_price.mac_eff_dt > CURRENT_DATE() THEN clone_price.mac_eff_dt
            WHEN mac.mac_eff_dt > CURRENT_DATE() THEN mac.mac_eff_dt + 2 
            ELSE CURRENT_DATE() + 2
          END as calc_eff_dt 
        ,clone_price.mac_exprn_dt as calc_exprn_dt"""
                else:
                    self.calc_dates = f"""CASE WHEN vcml_price.mac_eff_dt > Current_Date THEN vcml_price.mac_eff_dt
        WHEN mac.mac_eff_dt > Current_Date THEN mac.mac_eff_dt + 2
          ELSE Current_Date + 2
        END as calc_eff_dt
      , mac.mac_exprn_dt as calc_exprn_dt"""
        elif self.process_name in ["algo", "adhoc"]:
            self.calc_dates = f"""CASE WHEN vcml_price.mac_eff_dt > Current_Date THEN vcml_price.mac_eff_dt
          ELSE Current_Date + 2
        END as calc_eff_dt
      , vcml_price.mac_exprn_dt as calc_exprn_dt"""
        # end - set parameters for effective date and expiration date
        
        # start - set parameters for deactivation columns
        if self.process_name in ["imp_model", "tru_mac"]:
            # calc_deact_dates
            if self.sub_process == "type1":
                self.calc_deact_dates = f"""vcml_price.mac_eff_dt as calc_eff_dt
      , CASE
          WHEN vcml_price.mac_eff_dt > Current_Date + 2 THEN vcml_price.mac_eff_dt - 1
          ELSE Current_Date + 1
        END as calc_exprn_dt"""
            elif self.sub_process == "type3":
                self.calc_deact_dates = f"""vcml_price.mac_eff_dt as calc_eff_dt
      , vcml_price.mac_eff_dt - 1 as calc_exprn_dt"""

            # calc_deact_cols
            if (self.product == "truecost" and self.process_name =="imp_model") or self.product == "ucl":
                self.calc_deact_cols = f"""vcml_price.ucl_brnd_unt_cost_amt as brnd_calc_amt
      , vcml_price.ucl_gnrc_unt_cost_amt as gnrc_calc_amt
      , 'VCML' as brnd_calc_category
      , 'VCML' as gnrc_calc_category"""
            else:
                self.calc_deact_cols = f"""NULL as brnd_calc_amt
      , vcml_price.mac_cost_amt as gnrc_calc_amt
      , CAST(NULL AS STRING) as brnd_calc_category
      , 'VCML' as gnrc_calc_category"""
        # end - set parameters for deactivation columns

        # start - set parameters for created_text_file_name & process_names
        if self.sub_process == 'type1':
            self.created_text_file_name_prefix = f"'{self.product.upper()}_Work_Table_Option_1_Base_MAC_Change'"
            self.prc_nm = f"{self.process_name.upper()} - Base MAC Change"
            self.rec_user = "ETL New Base Option 1 Worktable"
        elif self.sub_process == 'type2':
            if self.cloning:
                self.created_text_file_name_prefix = f"'{self.product.upper()}_Work_Table_Option_2_SF_Clone_VCML'"
                self.prc_nm = f"{self.process_name.upper()} - Scale Factor Clone"
                self.rec_user = "ETL New Scale Clone Option 2 Worktable"
            else:
                self.created_text_file_name_prefix = f"'{self.product.upper()}_Work_Table_Option_2_Scale_Factor_Change'"
                self.prc_nm = f"{self.process_name.upper()} - Scale Factor Change"
                self.rec_user = "ETL New Scale Option 2 Worktable"
        elif self.sub_process == 'type3':
            if self.cloning:
                self.created_text_file_name_prefix = f"'{self.product.upper()}_Work_Table_Option_3_New_Clone_VCML'"
                self.prc_nm = f"{self.process_name.upper()} - New VCML Clone"
                self.rec_user = "ETL New VCML Clone Option 3 Worktable"
            else:
                self.created_text_file_name_prefix = f"'{self.product.upper()}_Work_Table_Option_3_New_VCML_Creation'"
                self.prc_nm = f"{self.process_name.upper()} - New VCML Creation"
                self.rec_user = "ETL New VCML Option 3 Worktable"
        elif self.sub_process == 'type4':
            self.created_text_file_name_prefix = f"'{self.product.upper()}_Work_Table_Option_4_VCML_Deactivation'"
            self.prc_nm = f"{self.process_name.upper()} - VCML Deactivation"
            self.rec_user = "VCML Deactivation Option 4 Worktable"
        elif self.sub_process == 'type5':
            self.rec_user = "ETL New Product Option 5 Worktable"
        elif self.sub_process == 'type6':
            self.rec_user = "VCML Reactivation Option 6 Worktable"
            self.prc_nm = f"{self.process_name.upper()} - VCML Reactivation"
            self.created_text_file_name_prefix = f"{self.product.upper()}_Work_Table_Option_6_VCML_Reactivation"
        elif self.sub_process in ['lp_psot', 'lp_cust', 'lp_cmps']:
            self.created_text_file_name_prefix = "temp.customer_id || '_' || temp.run_id || '_' || temp.process_gid"
            self.prc_nm = {"lp_psot": "LP_PSOT", "lp_cust": "LP_CUSTOM", "lp_cmps": "LP_CMPS"}[self.sub_process]
        elif self.sub_process == "sf":
            self.created_text_file_name_prefix = "temp.customer_id || '_' || temp.run_id || '_' || temp.process_gid"     # WIP
            self.prc_nm = "SF_ALGO"
        elif self.sub_process == "cp":
            self.created_text_file_name_prefix = "temp.customer_id || '_' || temp.run_id || '_' || temp.process_gid"     # WIP
            self.prc_nm = "CP_ALGO"
        else:
            self.created_text_file_name_prefix = "temp.customer_id || '_' || temp.run_id || '_' || temp.process_gid"     # WIP
            self.prc_nm = self.sub_process.upper()
        
        if self.process_name == "algo":
            self.created_text_file_name = self.created_text_file_name_prefix
        else:
            self.created_text_file_name = f"{self.created_text_file_name_prefix} || '_{self.today.strftime('%m-%d-%Y')}.txt'"
        # end - set parameters for created_text_file_name & process_names

        # update Overrides and Floors columns when not applicable
        if not self.use_overrides:
            self.override_cols = f"""NULL AS brnd_price_ovrd_amt
      , NULL AS gnrc_price_ovrd_amt
      , CAST(NULL AS DATE) AS price_ovrd_eff_dt
      , CAST(NULL AS DATE) AS price_ovrd_exprn_dt"""
            self.override_join = "-- Overrides not applicable for this process"
        
        if not self.use_floors:
            self.floor_cols = f"""NULL AS floor_amt
      , NULL AS cap_amt
      , CAST(NULL AS DATE) AS floor_eff_dt
      , CAST(NULL AS DATE) AS floor_exprn_dt"""
            self.floor_join = "-- Floors not applicable for this process"
      
        # Process GID Name
        self.process_gid_name = self.process_name.upper() if self.process_name in ["imp_model","tru_mac"] else self.prc_nm
        
        # Process ID table JOIN
        self.process_gid_join = f"""INNER JOIN
  `{{GMS ENR PROCESS ID RO}}` prcs
ON
  prcs.client_segment = '{self.lob.title()}'
  AND prcs.product = '{self.product.upper()}'
  AND prcs.process_name = '{self.process_gid_name}'
  AND prcs.process_status = 'active'
  AND DATE(prcs.process_ts) = Current_Date"""
        # Query Header to be printed on top of each SQL
        if self.process_name == "imp_model":
            self.sql_query_header = f"""
-- LOB: {self.lob.title()}; Product: {self.product.upper()}; Process: {self.process_name.title()}; Transaction type: {self.transaction_type_cd};
-- Cloning: {self.cloning}; RxClaim Format: {self.rxclaim_format};
-- Using Overrides: {self.use_overrides}; Using Floors: {self.use_floors}; Using Bounds: {self.use_bounds}
"""
        else:
            self.sql_query_header = f"""
-- LOB: {self.lob.title()}; Product: {self.product.upper()}; Process: {self.process_name.title()}; Sub-process: {self.sub_process.upper()};
-- Using Overrides: {self.use_overrides}; Using Floors: {self.use_floors}; Using Bounds: {self.use_bounds}
"""
        
        # Join PSOT client specific table for PSOT approved algo runs
        if self.sub_process == "lp_psot" or self.sub_process == "lp_cmps":
            self.cnp_client_run_specific_info_join = f"""INNER JOIN
  `{{GMS ENR LP CNP CLIENT RUN SPECIFIC INFO RO}}` cnp
ON
  rs.run_id = cnp.run_id"""
        else:
            self.cnp_client_run_specific_info_join = ""
        
        # audit report - qc status, processed status
        if self.process_name == "imp_model":
            self.qc_status = "'True'"    # WIP
            self.processed_status = "'True'"    # WIP
            self.load_success = "'True'"    # WIP
        elif self.process_name in ["algo", "adhoc"] and self.sub_process in ["lp_cmps","lp_psot", "lp_cust", "gpi_ndc"]:
            self.qc_status = f"""CASE
      WHEN audit.total_qc_failed > 0 THEN 'False'
      ELSE 'True'
    END"""
            self.processed_status = f"""CASE
      WHEN audit.total_records_received = audit.total_qc_failed + audit.total_non_termed_records + audit.total_excl_termed THEN 'True'
      ELSE 'False'
    END"""
            self.load_success = """CASE WHEN processed_status = 'True' and qc_status = 'True' THEN 'SUCCESS'
            ELSE 'FAILED' END"""    # WIP
        else:
            self.qc_status = "'True'"    # WIP
            self.processed_status = "'True'"    # WIP
            self.load_success = "'SUCCESS'"    # WIP

        # audit report source and columns
        if self.process_name in ["algo", "adhoc"] and self.sub_process in ["lp_cmps","lp_psot", "lp_cust", "gpi_ndc"]:
            self.audit_table_source = f"""`{{GMS ENR PRICING QC RO}}` qc
  LEFT JOIN
    `{{GMS ENR PRICING TABLE RO}}` prc
  ON
    prc.process_gid = qc.process_gid
    AND prc.run_id = qc.run_id
    AND prc.customer_id = qc.customer_id
    AND prc.mac_list_id = qc.mac_list_id
    AND prc.mac_gpi_cd = qc.mac_gpi_cd
    AND prc.mac_gppc_cd = qc.mac_gppc_cd
    AND prc.drug_id = qc.drug_id
    AND prc.pricing_sent_flag = 'Y'"""
            self.audit_report_columns = f"""qc.customer_id
    , qc.mac_list_id
    , qc.run_id
    , qc.product_name
    , qc.process_gid
    , qc.process_name
    , qc.process_ts
    , COUNT(app.mac_list_id) AS total_records_received
    , SUM(CASE WHEN qc.qc_failed_ind = 'Y' THEN 1 ELSE 0 END) AS total_qc_failed
    , COUNT(qc.future_dated_status) AS total_future_dated_overlaps
    , SUM(CASE WHEN qc.valid_record_ind = 'Y' THEN 1 ELSE 0 END) AS total_non_termed_records
    , COUNT(qc.termed_status) AS total_termed_records
    , COUNT(qc.excluded_status) AS total_excluded
    , COUNT(CASE WHEN valid_record_ind = 'N' THEN COALESCE(excluded_status,'') || COALESCE(termed_status,'') ELSE NULL END) AS total_excl_termed """
            # approved table join
            self.approved_table_join = f"""LEFT JOIN (
    SELECT
      customer_id
      , run_id
      , process_gid
      , mac_list_id
      , count(1) as cnt_received
    FROM
      `{{GMS ENR APPROVED RO}}`
    GROUP BY ALL
  ) app
  ON
    app.customer_id = qc.customer_id
    AND app.run_id = qc.run_id
    AND app.process_gid = qc.process_gid
    AND app.mac_list_id = qc.mac_list_id"""
            # process_gid additional join
            self.process_gid_add_join_cond = "AND prcs.process_gid = qc.process_gid"
            self.audit_table_filter_conditions = ""
        else:
            self.audit_table_source = f"`{{GMS ENR PRICING TABLE RO}}` prc"
            self.audit_report_columns = f"""prc.customer_id
    , prc.mac_list_id
    , prc.run_id
    , prc.product_name
    , prc.process_gid
    , prc.process_name
    , prc.process_ts
    , NULL AS total_records_received
    , NULL AS total_qc_failed
    , NULL AS total_future_dated_overlaps
    , NULL AS total_non_termed_records
    , NULL AS total_termed_records
    , NULL AS total_excluded
    , NULL AS total_excl_termed"""
            self.approved_table_join = "-- Approved table join not applicable for this process"
            self.process_gid_add_join_cond = "AND prcs.process_gid = prc.process_gid"
            self.audit_table_filter_conditions = f"""WHERE
    prc.pricing_sent_flag = 'Y'"""
        if self.process_name in ["imp_model", "tru_mac"] and self.product == "truecost":
          self.truecost_drug_pricing_join = f"""LEFT JOIN `{{GMS ENRV DRUG PCD PRICING RO}}` pcd
    ON pcd.customer_id = src.customer_id
       AND pcd.gpi = mac.MAC_GPI_CD

LEFT JOIN {{GMS ENRV DRUG NWA PRICING RO}} dp
    ON dp.gpi_cd = mac.mac_gpi_cd
       AND dp.drug_id = mac.drug_id"""
        else:
          self.truecost_drug_pricing_join = ""
        self.insert_truecost_imp_columns = ""
        self.audit_truecost_imp_columns = ""
        self.calc_truecost_imp_columns = ""
        if self.lob == 'caremark':
            if self.product == 'truecost':
                if self.process_name in ["imp_model", "tru_mac"]:
                    self.insert_truecost_imp_columns = """, pricing_type, brand_pcd_used_count, brand_nadac_used_count, brand_wac_used_count
, brand_awp_used_count, brand_base_used_count, generic_pcd_used_count, generic_nadac_used_count, generic_wac_used_count
, generic_awp_used_count, generic_base_used_count"""
                    self.audit_truecost_imp_columns = """, audit.pricing_type, audit.brand_pcd_used_count
  , audit.brand_nadac_used_count
  , audit.brand_wac_used_count
  , audit.brand_awp_used_count
  , audit.brand_base_used_count
  , audit.generic_pcd_used_count
  , audit.generic_nadac_used_count
  , audit.generic_wac_used_count
  , audit.generic_awp_used_count
  , audit.generic_base_used_count"""
                    self.calc_truecost_imp_columns ="""    , CASE WHEN prc.mac_ndc_pkg_cd = '**' THEN 'GPI' ELSE 'NDC' END AS pricing_type     
    , SUM(CASE WHEN UPPER(brnd_price_category) in ('GROSS','NET') THEN 1 ELSE 0 END) AS brand_pcd_used_count
    , SUM(CASE WHEN UPPER(brnd_price_category) in ('NADAC') THEN 1 ELSE 0 END) AS brand_nadac_used_count
    , SUM(CASE WHEN UPPER(brnd_price_category) in ('WAC') THEN 1 ELSE 0 END) AS brand_wac_used_count
    , SUM(CASE WHEN UPPER(brnd_price_category) in ('AWP') THEN 1 ELSE 0 END) AS brand_awp_used_count
    , SUM(CASE WHEN UPPER(brnd_price_category) in ('BASE') THEN 1 ELSE 0 END) AS brand_base_used_count
    , SUM(CASE WHEN UPPER(gnrc_price_category) in ('GROSS','NET') THEN 1 ELSE 0 END) AS generic_pcd_used_count
    , SUM(CASE WHEN UPPER(gnrc_price_category) in ('NADAC') THEN 1 ELSE 0 END) AS generic_nadac_used_count
    , SUM(CASE WHEN UPPER(gnrc_price_category) in ('WAC') THEN 1 ELSE 0 END) AS generic_wac_used_count
    , SUM(CASE WHEN UPPER(gnrc_price_category) in ('AWP') THEN 1 ELSE 0 END) AS generic_awp_used_count
    , SUM(CASE WHEN UPPER(gnrc_price_category) in ('BASE') THEN 1 ELSE 0 END) AS generic_base_used_count"""
        
        # Setting pricing reject parameters
        if self.product in ["ucl", "truecost"] and self.process_name == "imp_model":
          self.brand_price_length_check = "CASE WHEN CHAR_LENGTH(prcv.brnd_macprc) = 13 THEN NULL ELSE 'Brand Drug price length is not 13 characters' END,"
          self.mac_apeal_cd_check = "CASE WHEN (prcv.maclist LIKE 'TRU%' OR prcv.maclist LIKE 'UCL%') AND prcv.mac_apeal <> base.ucl_mac_apeal_cd THEN 'MAC Apeal Code mismatch' ELSE NULL END,"
          self.ndclabel="prcv.ndc_label"
          self.macprc="prcv.gnrc_macprc"
          self.current_pricing_join = f"""
LEFT JOIN 
  `{{GMS ENRV CURRENT PRICING RO}}` base
  ON bsmc.Base_MAC_List_ID_new = base.mac_list_id
  AND prcv.gpi = base.mac_gpi_cd
  AND prcv.gppc = base.mac_gppc_cd
  AND prcv.ndc_label = base.mac_ndc_lblr_id
  AND prcv.ndcprod = base.mac_ndc_prod_cd
  AND prcv.ndcpkg = base.mac_ndc_pkg_cd
  AND base.mac_exprn_dt > CURRENT_DATE
  AND base.valid_gppc = 'Y'
  """
        else:
          self.brand_price_length_check = ""
          self.mac_apeal_cd_check = ""
          self.ndclabel="prcv.ndclabel"
          self.macprc="prcv.macprc"
          self.current_pricing_join = ""

        if self.product in ["ucl", "truecost"] and self.process_name != "tru_mac":
          self.mac_list_id_prefix = 'TRU'
        else:
          self.mac_list_id_prefix = 'MAC'
            
        if self.lob == "all" and self.product == "all" and self.process_name == "imp_model":
            self.stus_cd = "stus_cd"
            if self.cloning:
                self.macprc="prcv.gnrc_macprc"
        else:
            self.stus_cd = f"{self.mac_ucl}_stus_cd"
        
        #sbal Setting parameters for all lobs and all products
        if self.lob == "all" and self.product == "all":
            if self.process_name == "imp_model":
                if self.sub_process == "type2":
                    if self.cloning == True:
                        self.brnd_scale_factor = "NULL"
                        self.gnrc_scale_factor = "src.scale_factor_new"
                        self.base_cost_amt = """NULL AS base_brnd_unt_cost_amt
      , mac.gnrc_unt_cost_amt AS base_gnrc_unt_cost_amt"""
                        self.calc_dates = """CASE 
            WHEN clone_price.mac_eff_dt > CURRENT_DATE() THEN clone_price.mac_eff_dt
            WHEN mac.mac_eff_dt > CURRENT_DATE() THEN mac.mac_eff_dt + 2 
            ELSE CURRENT_DATE() + 2
          END as calc_eff_dt 
        ,clone_price.mac_exprn_dt as calc_exprn_dt
        """
                        self.lob_col = "src.lob"
                        self.product_col = """CASE 
            WHEN COALESCE(src.base_mac_list_id_new, src.base_mac_list_id_old) like '%UCL%' THEN 'UCL'
            WHEN COALESCE(src.base_mac_list_id_new, src.base_mac_list_id_old) like '%TRU%' THEN 'TRUECOST'
            ELSE 'GER'
          END"""
                        self.final_mac_exprn_dt = "COALESCE(temp.calc_exprn_dt, temp.base_mac_exprn_dt) AS final_mac_exprn_dt"
                        self.clone_join = f"""LEFT JOIN
        `{{GMS ENRV CURRENT PRICING RO}}` clone_price
      ON
        clone_price.mac_list_id = src.clone_vcml
        AND clone_price.mac_gpi_cd = mac.mac_gpi_cd
        AND clone_price.mac_gppc_cd = mac.mac_gppc_cd
        AND clone_price.drug_id = mac.drug_id
        AND clone_price.mac_exprn_dt > Current_Date
        AND clone_price.valid_gppc = 'Y'
        AND clone_price.stus_cd = 'A'"""
                        self.vcml_cost_amt = """NULL AS vcml_brnd_unt_cost_amt
        , vcml_price.gnrc_unt_cost_amt AS vcml_gnrc_unt_cost_amt"""
                        self.override_cols = """NULL AS brnd_price_ovrd_amt
        , ovd.gnrc_price_ovrd_amt AS gnrc_price_ovrd_amt
        , ovd.price_ovrd_eff_dt AS price_ovrd_eff_dt
        , ovd.price_ovrd_exprn_dt AS price_ovrd_exprn_dt"""
                        self.qc_cte = """
WITH qc AS (
"""
                        self.rejection_reason_filter = """
)
SELECT * FROM qc
WHERE rejection_reason <> ''"""
                        self.rejects_delete_or_update_query = f"""
-- Update statement to set pricing_sent_flag to 'N' for rejected records in the pricing table
UPDATE `{{GMS ENR PRICING TABLE WR}}` prc
set pricing_sent_flag = 'N'
from `{{GMS ENR PRC QC WR}}` rej
where rej.mac_list_id = prc.mac_list_id
  AND rej.mac_gpi_cd = prc.mac_gpi_cd
  AND rej.mac_gppc_cd = prc.mac_gppc_cd
  AND rej.drug_id = prc.drug_id
  AND rej.rejection_reason <> ''
;"""
                        self.rec_expiration_date_new_update = ""
        
        else:
            self.clone_join=''
            self.lob_col = f"'{self.lob.title()}'"
            self.product_col = f"'{self.product.upper()}'"
            self.final_mac_exprn_dt = "COALESCE(temp.base_mac_exprn_dt, temp.vcml_mac_exprn_dt) AS final_mac_exprn_dt"
            self.qc_cte = ""
            self.rejection_reason_filter = ""
            self.rejects_delete_or_update_query = f"""
-- Deleting rejected records from table: `{{GMS ENR PRICING TABLE WR}}`
DELETE FROM `{{GMS ENR PRICING TABLE WR}}` prc
WHERE NOT EXISTS (
  SELECT *
  FROM `{{GMS ENR PRC QC WR}}` qc
  WHERE qc.mac_list_id = prc.mac_list_id
    AND qc.mac_gpi_cd = prc.mac_gpi_cd
    AND qc.mac_gppc_cd = prc.mac_gppc_cd
    AND qc.drug_id = prc.drug_id
    AND qc.rejection_reason = ''
);"""   
            self.rec_expiration_date_new_update = ", rec_expiration_date_new = Current_Date()"


        # Pricing INSERT SELECT columns
        self.pricing_ins_sel_cols = f"""customer_id, chnl_ind, base_mac_list_id, brnd_scale_factor, gnrc_scale_factor, mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id,
  mac_ndc_prod_cd, mac_ndc_pkg_cd, drug_id, base_brnd_unt_cost_amt, base_gnrc_unt_cost_amt, base_mac_eff_dt, base_mac_exprn_dt,
  vcml_brnd_unt_cost_amt, vcml_gnrc_unt_cost_amt, vcml_mac_eff_dt, vcml_mac_exprn_dt, floor_amt, cap_amt, floor_eff_dt, floor_exprn_dt,
  brnd_price_ovrd_amt, gnrc_price_ovrd_amt, price_ovrd_eff_dt, price_ovrd_exprn_dt, brnd_calc_amt, gnrc_calc_amt, mac_apeal_cd,
  brnd_unt_cost_amt, gnrc_unt_cost_amt, brnd_price_category, gnrc_price_category, brnd_change_percent, gnrc_change_percent,
  final_mac_eff_dt, final_mac_exprn_dt, medd_client_indicator, pricing_sent_flag, run_id, lob, product_name, process_gid,
  process_name, process_ts, created_text_file_name"""
        


    def generate_create_table_ddl(self, table_name_suffix=None, owner_name="fdl_gdp_ae_de_team", tenancy_name="fdl-gdp-ae", project_name="anbc-dev", dataset_name="fdl_gdp_ae_ent_enr_dev"):
        """
        This function creates a DDL for intermediatary Pricing table to hold the data that is to be processed.
        :param table_name_suffix: Optional. Default None. Suffix for the table to be created. Provide only the table name without the project or dataset name. (e.g. "lp_psot", "lp_custom", "cp_algo", "type1", "type3", etc.)
        :param owner_name: Required. Default="fdl_gdp_ae_de_team". Owner Name for the table created for tracking purpose
        :param tenancy_name: Required. Default="fdl-gdp-ae". Tenancy Name for the table created for tracking purpose
        :param project_name: Required. Default="anbc-dev". GCP Project for the table to reside
        :param dataset_name: Required. Default="fdl_gdp_ae_ent_enr_dev". GCP dataset for the table to reside
        :return: DDL
        """
        self.table_name_suffix = self.table_name_gen if table_name_suffix is None else table_name_suffix
        self.owner_name = owner_name
        self.tenancy_name = tenancy_name
        self.project_name = project_name
        self.dataset_name = dataset_name
        self.view_dataset_name = self.dataset_name.replace("enr", "enrv")
        self.table_name = "prc_" + self.lob_short + "_" + self.product[:3] + "_drug_pricing_" + self.table_name_suffix
        self.view_name = self.table_name.replace("prc_", "v_") + "_rxc"
        self.create_table_name = self.project_name + "." + self.dataset_name + '.' + self.table_name
        self.create_view_name = self.project_name + "." + self.view_dataset_name + '.' + self.view_name

        if self.rxclaim_format:
            if self.product == 'ger':
                self.create_mac_pricing_cols = "MACPRC string"
                self.create_mac_apeal_cols = "--"
            elif self.product == 'truecost':
                self.create_mac_pricing_cols = "BRND_MACPRC string,\n GNRC_MACPRC string"
                self.create_mac_apeal_cols = "MAC_APEAL string"
            
            self.create_table_name = self.create_table_name + "_rxc"

            self.ddl = f"""
CREATE TABLE {self.create_table_name}
(
DEFAULT_COLUMN STRING,
FILLER STRING,
MACLIST STRING,
GPI STRING,
GPPC STRING,
NDCLABEL STRING,
NDCPROD STRING,
NDCPKG STRING,
STATUS STRING,
FROMDT STRING,
THRUDT STRING,
{self.create_mac_pricing_cols},
{self.create_mac_apeal_cols},
LAST STRING,
CREATE_DATETIME timestamp,
CREATED_TEXT_FILE_NAME STRING
)
OPTIONS(
labels=[("owner", "{self.owner_name}"), ("data_owner_tenancy_name", "{self.tenancy_name}")],
expiration_timestamp=Null
);
            """
        else:
            self.ddl = f"""
CREATE TABLE {self.create_table_name}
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
created_text_file_name string
)
OPTIONS(
labels=[("owner", "{self.owner_name}"), ("data_owner_tenancy_name", "{self.tenancy_name}")],
expiration_timestamp=Null
);


CREATE VIEW {self.create_view_name}
OPTIONS(
labels=[("owner", "{self.owner_name}"), ("data_owner_tenancy_name", "{self.tenancy_name}")],
expiration_timestamp=Null
) AS
SELECT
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
  , {"NULL" if self.product == "ger" else "LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.brnd_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0')"} AS brnd_macprc
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS gnrc_macprc
  , {"NULL" if self.product == "ger" else "prc.mac_apeal_cd"} AS mac_apeal
  , CHR(13) AS last
FROM {self.create_table_name} prc
WHERE
  prc.pricing_sent_flag = 'Y'
  AND prc.mac_list_id {"LIKE" if self.product == "ger" else "NOT LIKE"} 'MAC%'
ORDER BY mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id, mac_ndc_prod_cd, mac_ndc_pkg_cd, final_mac_eff_dt
;
"""

        return self.ddl


    def generate_process_gid(self, task_name="Process GID Generation Step"):
        """
        This function generates a new process ID
        :return: Process ID Insert Query
        """
        self.task_name = task_name
        self.process_gid = str(time.time()).split(".")[0] # Generate a unique process ID based on current time
        self.process_gid_insert_query = f"""
MERGE `{{GMS ENR PROCESS ID WR}}` tgt
USING (
  SELECT
    '{self.lob.title()}' AS client_segment   -- FROM UPE: lob -> title()
    , '{self.product.upper()}' AS product    -- FROM UPE: product -> upper()
    , '{self.process_gid_name}' AS process_name   -- FROM UPE: If Algo then sub_process -> else process_name -> upper()
    , '{self.process_gid}' AS process_gid  -- str(time.time()).split(".")[0] -> generate using BQ functionality
    , CURRENT_TIMESTAMP() AS process_ts  -- Current Timestamp
    , 'active' AS process_status  -- Initial Value. Check at each step and update to Failed or Success at the end of the job run
    , '{self.task_name}' AS created_by  -- created by the sub-process
  ) AS src
ON
  tgt.client_segment = src.client_segment
  AND tgt.product = src.product
  AND tgt.process_name = src.process_name
  AND tgt.process_status = src.process_status
  AND DATE(tgt.process_ts) = DATE(src.process_ts)
WHEN NOT MATCHED THEN
INSERT (client_segment, product, process_name, process_gid, process_ts, process_status, created_by)
VALUES
  (src.client_segment, src.product, src.process_name, src.process_gid, src.process_ts, src.process_status, src.created_by)
;
"""
        return self.process_gid_insert_query
    

    def update_process_gid(self, task_name="Process GID Status Update", failed_reason=None):
        """
        This function updates the status of process ID in the process table
        :return: Process ID Update Query
        """
        self.task_name = task_name
        self.failed_reason = failed_reason
        self.process_status = 'success' if self.failed_reason == None else 'failed'
        self.process_gid_update_query = f"""
UPDATE `{{GMS ENR PROCESS ID WR}}`
SET process_status = '{self.process_status}'
  , updated_by = '{self.task_name}'
  , updated_ts = CURRENT_TIMESTAMP()
WHERE
  client_segment = '{self.lob.title()}'
  AND product = '{self.product.upper()}'
  AND process_name = '{self.process_gid_name}'
  AND process_status = 'active'
  AND DATE(process_ts) = CURRENT_DATE()
;"""
        return self.process_gid_update_query
    

    def generate_process_audit_log(self, process_step):
        """
        This function generates the process audit log query
        :return: Process Audit Log Insert Query
        """
        self.process_step = process_step
        self.process_audit_log_insert_query = f"""
INSERT INTO `{{GMS ENR PROCESS AUDIT LOG WR}}`
(process_gid, process_name, process_step, start_time, status, load_dt)
SELECT
  process_gid
  , process_name
  , '{self.process_step}' AS process_step
  , CURRENT_TIMESTAMP() AS start_time
  , 'running' AS status
  , CURRENT_DATE() AS load_dt
FROM `{{GMS ENR PROCESS ID RO}}`
WHERE
  client_segment = '{self.lob.title()}'
  AND product = '{self.product.upper()}'
  AND process_name = '{self.process_gid_name}'
  AND process_status = 'active'
  AND DATE(process_ts) = CURRENT_DATE()
;
"""
        return self.process_audit_log_insert_query
    

    def update_process_audit_log(self, process_step, failed_reason=None, logfile_path=None):
        """
        This function updates the process audit log with end time and status
        :return: Process Audit Log Update Query
        """
        self.process_step = process_step
        self.failed_reason = failed_reason
        self.logfile_path = logfile_path
        self.status = 'success' if self.failed_reason == None else 'failed'
        self.process_audit_log_update_query = f"""
UPDATE `{{GMS ENR PROCESS AUDIT LOG WR}}`
SET end_time = CURRENT_TIMESTAMP()
  , status = '{self.status}'
  , failed_reason = '{self.failed_reason}'
  , logfile_path = '{self.logfile_path}'
WHERE
  process_gid in (SELECT process_gid FROM `{{GMS ENR PROCESS ID RO}}`
    WHERE
      client_segment = '{self.lob.title()}'
      AND product = '{self.product.upper()}'
      AND process_name = '{self.process_gid_name}'
      AND process_status = 'active'
      AND DATE(process_ts) = CURRENT_DATE()
    )
  AND process_step = '{self.process_step}'
;
"""
        return self.process_audit_log_update_query


    def generate_pricing_insert_query(self, future_dated_only=False, use_stacking_table=False):
        """
        This function generates the pricing insert query for the process
        
        Args:
            future_dated_only (bool): If True, only include records where 
                                    future_dated_status = 'Y' from QC table
            use_stacking_table (bool): If True, use stacking future table instead of main pricing table
        
        :return: Pricing Insert Query
        """

        if future_dated_only:
            qc_filter_cte = """
            -- Filter for future dated records from QC table
            qc_future_filter AS (
            SELECT DISTINCT 
            mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id
            FROM `{GMS ENR LP PRICE QC RO}` a
            WHERE UPPER(future_dated_status) LIKE '%FUTURE%'
            ),
            """
            
            qc_join_clause = f"""    INNER JOIN qc_future_filter qcf
            ON {self.vcml_id} = qcf.mac_list_id
            AND mac.mac_gpi_cd = qcf.mac_gpi_cd
            AND mac.mac_gppc_cd = qcf.mac_gppc_cd
            AND mac.drug_id = qcf.drug_id
            """
        else:
            qc_filter_cte = ""
            qc_join_clause = ""
        
        # Determine which table to use based on use_stacking_table parameter
        target_table = "{GMS ENR PRICING TABLE STACKING FUTURE WR}" if use_stacking_table else "{GMS ENR PRICING TABLE WR}"
        
        self.pricing_active_records_insertion_query = f"""
{self.sql_query_header}
-- Pricing will be loaded to {target_table}, and pricing file will be generated from this table.

INSERT INTO
 `{target_table}`
(
  {self.pricing_ins_sel_cols}
)
WITH 
{qc_filter_cte} pricing_calculation AS (
  SELECT
    temp.customer_id
    , temp.chnl_ind
    , temp.base_mac_list_id
    , temp.brnd_scale_factor
    , temp.gnrc_scale_factor
    , temp.mac_list_id
    , temp.mac_gpi_cd
    , temp.mac_gppc_cd
    , temp.mac_ndc_lblr_id
    , temp.mac_ndc_prod_cd
    , temp.mac_ndc_pkg_cd
    , temp.drug_id
    , temp.base_brnd_unt_cost_amt
    , temp.base_gnrc_unt_cost_amt
    , temp.base_mac_eff_dt
    , temp.base_mac_exprn_dt
    , temp.vcml_brnd_unt_cost_amt
    , temp.vcml_gnrc_unt_cost_amt
    , temp.vcml_mac_eff_dt
    , temp.vcml_mac_exprn_dt
    , temp.floor_amt
    , temp.cap_amt
    , temp.floor_eff_dt
    , temp.floor_exprn_dt
    , temp.brnd_price_ovrd_amt
    , temp.gnrc_price_ovrd_amt
    , temp.price_ovrd_eff_dt
    , temp.price_ovrd_exprn_dt
    , temp.brnd_calc_amt
    , temp.gnrc_calc_amt
    , temp.mac_apeal_cd
    , temp.brnd_unt_cost_amt
    , temp.gnrc_unt_cost_amt
    , temp.brnd_price_category
    , temp.gnrc_price_category
    , {self.change_percent_cols}
    , CASE
        WHEN medd.customer_id IS NOT NULL AND temp.vcml_gnrc_unt_cost_amt IS NOT NULL
          AND ((temp.brnd_unt_cost_amt > temp.vcml_brnd_unt_cost_amt) OR (temp.gnrc_unt_cost_amt > temp.vcml_gnrc_unt_cost_amt))
          AND medd.medicare_gov_display_start >= CURRENT_DATE() + 1
          AND medd.medicare_gov_display_start <> '2039-12-31' 
          THEN COALESCE(custom_date.inc_eff_dt, medd.medicare_gov_display_start)
        WHEN medd.customer_id IS NULL 
          AND ((brnd_unt_cost_amt > vcml_brnd_unt_cost_amt) OR (gnrc_unt_cost_amt > vcml_gnrc_unt_cost_amt)) 
          THEN COALESCE(custom_date.inc_eff_dt, temp.calc_eff_dt)
        ELSE COALESCE(custom_date.dec_eff_dt, temp.calc_eff_dt)
      END AS final_mac_eff_dt
    , {self.final_mac_exprn_dt}
    , CASE
        WHEN medd.customer_id IS NOT NULL THEN 'Y'
        ELSE 'N'
      END AS medd_client_indicator
    , temp.pricing_sent_flag
    , temp.run_id
    , temp.lob
    , temp.product_name
    , temp.process_gid
    , temp.process_name
    , CURRENT_TIMESTAMP() AS process_ts
    , {self.created_text_file_name} AS created_text_file_name
  FROM (
    SELECT *
      , {self.final_calc_cols}
    FROM (
      SELECT
        {self.customer_id} AS customer_id
        , {self.chnl_ind} AS chnl_ind
        , {self.base_mac_list_id} AS base_mac_list_id
        , {self.brnd_scale_factor} AS brnd_scale_factor
        , {self.gnrc_scale_factor} AS gnrc_scale_factor
        , {self.vcml_id} AS mac_list_id
        , mac.mac_gpi_cd AS mac_gpi_cd
        , mac.mac_gppc_cd AS mac_gppc_cd
        , mac.mac_ndc_lblr_id AS mac_ndc_lblr_id
        , mac.mac_ndc_prod_cd AS mac_ndc_prod_cd
        , mac.mac_ndc_pkg_cd AS mac_ndc_pkg_cd
        , mac.drug_id AS drug_id
        , {self.base_cost_amt}
        , mac.mac_eff_dt AS base_mac_eff_dt
        , mac.mac_exprn_dt AS base_mac_exprn_dt
        , {self.vcml_cost_amt}
        , vcml_price.mac_eff_dt AS vcml_mac_eff_dt
        , vcml_price.mac_exprn_dt AS vcml_mac_exprn_dt
        , {self.floor_cols}
        , {self.override_cols}
        , {self.calc_cols}
        , {self.mac_apeal_cd}
        , {self.calc_dates}
        , {self.run_id} AS run_id
        , {self.lob_col} AS lob
        , {self.product_col} as product_name
        , prcs.process_gid AS process_gid
        , '{self.prc_nm}' AS process_name
        , '{self.transaction_type_cd}' AS transaction_type_cd
        , {self.pricing_sent_flag} AS pricing_sent_flag

      FROM
        `{self.src_tbl_nm}` src
      LEFT JOIN
        `{{GMS ENRV VCML REF RO}}` ref
      ON
        ref.vcml_id = {self.vcml_id}
        AND ref.rec_curr_ind = 'Y'
      INNER JOIN
        `{{GMS ENRV CURRENT PRICING RO}}` mac
      ON
        mac.mac_list_id = {self.base_mac_list_id}
        {self.base_pricing_join_conditions}
        AND mac.mac_exprn_dt > Current_Date
        AND mac.valid_gppc = 'Y'
        AND mac.{self.stus_cd} = 'A'
        AND mac.curr_ind = 'Y'
      LEFT JOIN
        `{{GMS ENRV CURRENT PRICING RO}}` vcml_price
      ON
        vcml_price.mac_list_id = {self.vcml_for_join}
        AND vcml_price.mac_gpi_cd = mac.mac_gpi_cd
        AND vcml_price.mac_gppc_cd = mac.mac_gppc_cd
        AND vcml_price.drug_id = mac.drug_id
        AND vcml_price.mac_exprn_dt > Current_Date
        AND vcml_price.valid_gppc = 'Y'
        AND vcml_price.{self.stus_cd} = 'A'
        AND vcml_price.curr_ind = 'Y'
      {self.clone_join}
      {self.truecost_drug_pricing_join}
      {self.override_join}
      {self.floor_join}
      {self.mac_maint_join}
      {qc_join_clause}      
      {self.process_gid_join}
      {self.src_filter_conditions}
      {self.src_filter_additional_conditions}
      ) calc
    ) temp

  LEFT JOIN
    `{{GMS ENRV MEDD PLAN FINDER DATES}}` medd
  ON 
    temp.customer_id = medd.customer_id 
  LEFT JOIN
    `{{GMS ENRV PRICING CUSTOM EFF DATE}}` custom_date
  ON
    custom_date.customer_id = temp.customer_id
    {self.custom_date_join}
)
SELECT * FROM pricing_calculation;
"""
        return self.pricing_active_records_insertion_query

    def generate_future_pricing_stack(self):
        """
        This function generates the price stacking query for future dated records.
        It takes the output from generate_pricing_insert_query() for future dated records
        and applies stacking logic to create proper date sequencing with existing pricing records.
        """
        # Clear staging table first
        delete_staging_query = f"""
{self.sql_query_header}
DELETE FROM `{{GMS ENR PRICING TABLE STACKING FUTURE WR}}` where 1=1;
"""
        
        #Call price generation function using stacking table
        pricing_generation_query = self.generate_pricing_insert_query(future_dated_only=True, use_stacking_table=True)
        
        self.price_stack_query = f"""
{delete_staging_query}

{pricing_generation_query}

INSERT INTO `{{GMS ENR PRICING TABLE WR}}`
WITH 
-- Get new price records from pricing insert query output (future dated records)
new_price_records AS (
    SELECT 
        pricing.mac_list_id as MAC_LIST_ID,
        pricing.mac_gpi_cd as MAC_GPI_CD,
        pricing.mac_gppc_cd as MAC_GPPC_CD,
        pricing.drug_id,
        pricing.final_mac_eff_dt as MAC_EFF_DT,
        pricing.final_mac_exprn_dt as MAC_EXPRN_DT,
        CAST(pricing.gnrc_unt_cost_amt AS FLOAT64) as MAC_COST_AMT,
        'NEW_FUTURE_PRICE' as record_type,
        pricing.customer_id,
        pricing.run_id,
        pricing.process_gid,
        pricing.brnd_unt_cost_amt,
        pricing.gnrc_unt_cost_amt,
        pricing.brnd_price_category,
        pricing.gnrc_price_category
    FROM `{{GMS ENR PRICING TABLE STACKING FUTURE RO}}` pricing
    WHERE EXISTS (
        SELECT 1 
        FROM `{{GMS ENR LP PRICE QC WR}}` qc 
        WHERE UPPER(qc.future_dated_status) LIKE '%FUTURE%' 
          AND qc.mac_list_id = pricing.mac_list_id
          AND qc.mac_gpi_cd = pricing.mac_gpi_cd
          AND qc.mac_gppc_cd = pricing.mac_gppc_cd
          AND qc.drug_id = pricing.drug_id
    )
),

-- Get existing historical and future records from drug_mac_hist table
-- Only for the drug combinations that have future dated status in QC check
existing_records AS (
    SELECT
        hist.MAC_LIST_ID,
        hist.MAC_GPI_CD,
        hist.MAC_GPPC_CD,
        hist.MAC_NDC_LBLR_ID||hist.MAC_NDC_PROD_CD||hist.MAC_NDC_PKG_CD as drug_id,
        hist.MAC_EFF_DT,
        hist.MAC_EXPRN_DT,
        hist.MAC_COST_AMT,
        hist.curr_ind,
        CASE 
            WHEN TRIM(hist.curr_ind) = 'Y' AND hist.mac_eff_dt >= CURRENT_DATE() 
                THEN 'EXISTING_FUTURE'
            WHEN trim(hist.curr_ind) = 'N' and hist.mac_exprn_dt >= CURRENT_DATE()
                THEN 'EXISTING_FUTURE_N'
            WHEN trim(hist.curr_ind) = 'N' and hist.mac_exprn_dt < CURRENT_DATE()
                THEN 'EXISTING_PAST'
            ELSE 'OTHER'
        END as record_type,
        ROW_NUMBER() OVER (
            PARTITION BY hist.MAC_LIST_ID, hist.MAC_GPI_CD, hist.MAC_GPPC_CD, 
                         hist.MAC_NDC_LBLR_ID, hist.MAC_NDC_PROD_CD, hist.MAC_NDC_PKG_CD, hist.curr_ind
            ORDER BY hist.MAC_EFF_DT DESC
        ) as rn
    FROM `{{GMS ENRV DRUG MAC HIST RO}}` hist
    INNER JOIN (
        SELECT DISTINCT 
            MAC_LIST_ID, MAC_GPI_CD, MAC_GPPC_CD, 
            drug_id
        FROM new_price_records
    ) npr_filter
        ON hist.MAC_LIST_ID = npr_filter.MAC_LIST_ID
       AND hist.MAC_GPI_CD = npr_filter.MAC_GPI_CD
       AND hist.MAC_GPPC_CD = npr_filter.MAC_GPPC_CD
       AND hist.MAC_NDC_LBLR_ID || hist.MAC_NDC_PROD_CD || hist.MAC_NDC_PKG_CD  = npr_filter.drug_id
    WHERE hist.{self.stus_cd} = 'A'
),
-- Combine all records for stacking
all_records_for_stacking AS (
    -- Get ALL existing future dated records
    SELECT 
        MAC_LIST_ID, MAC_GPI_CD, MAC_GPPC_CD, 
        drug_id,
        MAC_EFF_DT, MAC_EXPRN_DT, MAC_COST_AMT, record_type,
        CAST(NULL AS STRING) as customer_id,
        CAST(NULL AS STRING) as run_id,
        CAST(NULL AS STRING) as process_gid,
        CAST(NULL AS FLOAT64) as brnd_unt_cost_amt,
        CAST(NULL AS FLOAT64) as gnrc_unt_cost_amt,
        CAST(NULL AS STRING) as brnd_price_category,
        CAST(NULL AS STRING) as gnrc_price_category
  FROM existing_records er
  WHERE record_type IN ('EXISTING_FUTURE', 'EXISTING_FUTURE_N')
    AND NOT EXISTS (
        SELECT 1 FROM new_price_records npr
        WHERE npr.MAC_LIST_ID = er.MAC_LIST_ID
          AND npr.MAC_GPI_CD = er.MAC_GPI_CD
          AND npr.MAC_GPPC_CD = er.MAC_GPPC_CD
          AND npr.drug_id = er.drug_id
          AND npr.MAC_EFF_DT = er.MAC_EFF_DT
    )
    
    UNION ALL
    
    -- Always include all new future price records (give precedence)
    SELECT 
        MAC_LIST_ID, MAC_GPI_CD, MAC_GPPC_CD, 
        drug_id,
        MAC_EFF_DT, MAC_EXPRN_DT, MAC_COST_AMT, record_type,
        customer_id, run_id, process_gid,
        brnd_unt_cost_amt, gnrc_unt_cost_amt,
        brnd_price_category, gnrc_price_category
    FROM new_price_records npr
),

-- Create proper date sequencing
sequenced_records AS (
    SELECT 
        *,
        LEAD(MAC_EFF_DT) OVER (
            PARTITION BY MAC_LIST_ID, MAC_GPI_CD, MAC_GPPC_CD, drug_id 
            ORDER BY MAC_EFF_DT
        ) as next_eff_dt,
        ROW_NUMBER() OVER (
            PARTITION BY MAC_LIST_ID, MAC_GPI_CD, MAC_GPPC_CD, drug_id 
            ORDER BY MAC_EFF_DT
        ) as sequence_num
    FROM all_records_for_stacking
),

-- Final stacked pricing logic
final_stacked_records AS (
    SELECT
        MAC_LIST_ID,
        MAC_GPI_CD,
        MAC_GPPC_CD,
        drug_id,
        MAC_EFF_DT,
        CASE
            WHEN next_eff_dt IS NOT NULL THEN DATE_SUB(next_eff_dt, INTERVAL 1 DAY)
            ELSE MAC_EXPRN_DT
        END as final_mac_exprn_dt,
        MAC_COST_AMT,
        record_type,
        sequence_num,
        customer_id,
        run_id,
        process_gid,
        brnd_unt_cost_amt,
        gnrc_unt_cost_amt,
        brnd_price_category,
        gnrc_price_category
    FROM sequenced_records
)

-- Final result with all 48 columns from left join
SELECT
    COALESCE(p.customer_id, final.customer_id) as customer_id,
    p.chnl_ind,
    p.base_mac_list_id,
    CAST(p.brnd_scale_factor AS NUMERIC) as brnd_scale_factor,
    CAST(p.gnrc_scale_factor AS NUMERIC) as gnrc_scale_factor,
    final.MAC_LIST_ID as mac_list_id,
    final.MAC_GPI_CD as mac_gpi_cd,
    final.MAC_GPPC_CD as mac_gppc_cd,
    p.mac_ndc_lblr_id,
    p.mac_ndc_prod_cd,
    p.mac_ndc_pkg_cd,
    final.drug_id,
    CAST(p.base_brnd_unt_cost_amt AS NUMERIC) as base_brnd_unt_cost_amt,
    CAST(p.base_gnrc_unt_cost_amt AS NUMERIC) as base_gnrc_unt_cost_amt,
    p.base_mac_eff_dt,
    p.base_mac_exprn_dt,
    CAST(p.vcml_brnd_unt_cost_amt AS NUMERIC) as vcml_brnd_unt_cost_amt,
    CAST(p.vcml_gnrc_unt_cost_amt AS NUMERIC) as vcml_gnrc_unt_cost_amt,
    p.vcml_mac_eff_dt,
    p.vcml_mac_exprn_dt,
    CAST(p.floor_amt AS NUMERIC) as floor_amt,
    CAST(p.cap_amt AS NUMERIC) as cap_amt,
    p.floor_eff_dt,
    p.floor_exprn_dt,
    CAST(p.brnd_price_ovrd_amt AS NUMERIC) as brnd_price_ovrd_amt,
    CAST(p.gnrc_price_ovrd_amt AS NUMERIC) as gnrc_price_ovrd_amt,
    p.price_ovrd_eff_dt,
    p.price_ovrd_exprn_dt,
    CAST(p.brnd_calc_amt AS NUMERIC) as brnd_calc_amt,
    CAST(p.gnrc_calc_amt AS NUMERIC) as gnrc_calc_amt,
    p.mac_apeal_cd,
    CAST(COALESCE(p.brnd_unt_cost_amt, final.brnd_unt_cost_amt) AS NUMERIC) as brnd_unt_cost_amt,
    CAST(COALESCE(p.gnrc_unt_cost_amt, final.gnrc_unt_cost_amt) AS NUMERIC) as gnrc_unt_cost_amt,
    COALESCE(p.brnd_price_category, final.brnd_price_category) as brnd_price_category,
    COALESCE(p.gnrc_price_category, final.gnrc_price_category) as gnrc_price_category,
    CAST(p.brnd_change_percent AS NUMERIC) as brnd_change_percent,
    CAST(p.gnrc_change_percent AS NUMERIC) as gnrc_change_percent,
    final.MAC_EFF_DT as final_mac_eff_dt,
    final.final_mac_exprn_dt,
    COALESCE(p.run_id, final.run_id) as run_id,
    COALESCE(p.process_gid, final.process_gid) as process_gid,
    p.medd_client_indicator,
    p.created_text_file_name,
    p.pricing_sent_flag,
    p.lob,
    p.product_name,
    CAST(p.process_name AS STRING) as process_name,
    p.process_ts
FROM final_stacked_records final
LEFT JOIN `{{GMS ENR PRICING TABLE STACKING FUTURE RO}}` p
    ON final.MAC_LIST_ID = p.mac_list_id
   AND final.MAC_GPI_CD = p.mac_gpi_cd
   AND final.MAC_GPPC_CD = p.mac_gppc_cd
   AND final.drug_id = p.drug_id
   AND final.MAC_EFF_DT = p.final_mac_eff_dt
ORDER BY final.MAC_LIST_ID, final.MAC_GPI_CD, final.MAC_GPPC_CD, final.drug_id, final.MAC_EFF_DT;
"""
        return self.price_stack_query

    def generate_pricing_deactivate_query(self):
        """
        This function inserts pricing records that needs to be de-activated due to
        Type1 (BaseMAC change) or Type3 (New VCML - deactivate sample records)
        : return: Data with De-activated Pricing  
        """

        if self.sub_process == "type1":
            self.base_mac_list_id = "src.base_mac_list_id_old"
            self.src_filter_additional_conditions = "AND pricing_table.mac_list_id IS NULL"
            if self.process_name == "tru_mac":
                self.src_filter_additional_conditions = """AND src.vcml_id like 'MAC%'
AND pricing_table.mac_list_id IS NULL"""
            elif self.product == "truecost":
                self.src_filter_additional_conditions = """AND src.vcml_id like 'TRU%'
AND pricing_table.mac_list_id IS NULL"""

        self.pricing_deactivate_records_query = f"""
{self.sql_query_header}
-- Pricing will be loaded to {{GMS ENR PRICING TABLE WR}}, and pricing file will be generated from this table.

INSERT INTO
 `{{GMS ENR PRICING TABLE WR}}`
(
  {self.pricing_ins_sel_cols}
)
SELECT
  temp.customer_id
  , temp.chnl_ind
  , temp.base_mac_list_id
  , temp.brnd_scale_factor
  , temp.gnrc_scale_factor
  , temp.mac_list_id
  , temp.mac_gpi_cd
  , temp.mac_gppc_cd
  , temp.mac_ndc_lblr_id
  , temp.mac_ndc_prod_cd
  , temp.mac_ndc_pkg_cd
  , temp.drug_id
  , temp.base_brnd_unt_cost_amt
  , temp.base_gnrc_unt_cost_amt
  , temp.base_mac_eff_dt
  , temp.base_mac_exprn_dt
  , temp.vcml_brnd_unt_cost_amt
  , temp.vcml_gnrc_unt_cost_amt
  , temp.vcml_mac_eff_dt
  , temp.vcml_mac_exprn_dt
  , temp.floor_amt
  , temp.cap_amt
  , temp.floor_eff_dt
  , temp.floor_exprn_dt
  , temp.brnd_price_ovrd_amt
  , temp.gnrc_price_ovrd_amt
  , temp.price_ovrd_eff_dt
  , temp.price_ovrd_exprn_dt
  , temp.brnd_calc_amt
  , temp.gnrc_calc_amt
  , temp.mac_apeal_cd
  , temp.brnd_unt_cost_amt
  , temp.gnrc_unt_cost_amt
  , temp.brnd_price_category
  , temp.gnrc_price_category
  , {self.change_percent_cols}
  , temp.calc_eff_dt AS final_mac_eff_dt  -- WIP
  , temp.calc_exprn_dt AS final_mac_exprn_dt  -- WIP
  , CASE
      WHEN medd.customer_id IS NOT NULL THEN 'Y'
      ELSE 'N'
    END AS medd_client_indicator
  , 'Y' as pricing_sent_flag
  , temp.run_id
  , temp.lob
  , temp.product_name
  , temp.process_gid
  , temp.process_name
  , CURRENT_TIMESTAMP() AS process_ts
  , {self.created_text_file_name} AS created_text_file_name
FROM (
  SELECT *
    , calc.brnd_calc_amt AS brnd_unt_cost_amt
    , calc.gnrc_calc_amt AS gnrc_unt_cost_amt
    , calc.brnd_calc_category AS brnd_price_category
    , calc.gnrc_calc_category AS gnrc_price_category
  FROM (
    SELECT
      {self.customer_id} AS customer_id
      , {self.chnl_ind} AS chnl_ind
      , {self.base_mac_list_id} AS base_mac_list_id
      , {self.brnd_scale_factor} AS brnd_scale_factor
      , {self.gnrc_scale_factor} AS gnrc_scale_factor
      , {self.vcml_id} AS mac_list_id
      , vcml_price.mac_gpi_cd AS mac_gpi_cd
      , vcml_price.mac_gppc_cd AS mac_gppc_cd
      , vcml_price.mac_ndc_lblr_id AS mac_ndc_lblr_id
      , vcml_price.mac_ndc_prod_cd AS mac_ndc_prod_cd
      , vcml_price.mac_ndc_pkg_cd AS mac_ndc_pkg_cd
      , vcml_price.drug_id AS drug_id
      , {self.base_cost_amt}
      , mac.mac_eff_dt AS base_mac_eff_dt
      , mac.mac_exprn_dt AS base_mac_exprn_dt
      , {self.vcml_cost_amt}
      , vcml_price.mac_eff_dt AS vcml_mac_eff_dt
      , vcml_price.mac_exprn_dt AS vcml_mac_exprn_dt
      , {self.floor_cols}
      , {self.override_cols}
      , {self.calc_deact_cols}
      , {self.mac_apeal_cd}
      , {self.calc_deact_dates}
      , {self.run_id} as run_id
      , '{self.lob.title()}' as lob
      , '{self.product.upper()}' as product_name
      , prcs.process_gid    -- WIP: change to pickup from PROCESS ID table
      , '{self.prc_nm}' as process_name
      , '{self.transaction_type_cd}' as transaction_type_cd
      , {self.pricing_sent_flag} AS pricing_sent_flag
    FROM
      `{self.src_tbl_nm}` src
    LEFT JOIN
      `{{GMS ENRV VCML REF RO}}` ref
    ON
      ref.vcml_id = {self.vcml_id}
      AND ref.rec_curr_ind = 'Y'
    INNER JOIN
      `{{GMS ENRV CURRENT PRICING RO}}` vcml_price
    ON
      vcml_price.mac_list_id = {self.vcml_for_join}
      AND vcml_price.mac_exprn_dt > Current_Date
      AND vcml_price.valid_gppc = 'Y'
      AND vcml_price.{self.stus_cd} = 'A'
      AND vcml_price.curr_ind = 'Y'
    LEFT JOIN
      `{{GMS ENRV CURRENT PRICING RO}}` mac
    ON
      mac.mac_list_id = {self.base_mac_list_id}
      AND mac.mac_gpi_cd = vcml_price.mac_gpi_cd
      AND mac.mac_gppc_cd = vcml_price.mac_gppc_cd
      AND mac.drug_id = vcml_price.drug_id
      AND mac.mac_exprn_dt > Current_Date
      AND mac.valid_gppc = 'Y'
      AND mac.{self.stus_cd} = 'A'
      AND mac.curr_ind = 'Y'
    LEFT JOIN
      `{{GMS ENR PRICING TABLE RO}}` pricing_table
    ON
      pricing_table.mac_list_id = {self.vcml_for_join}
      AND pricing_table.mac_gpi_cd = vcml_price.mac_gpi_cd
      AND pricing_table.mac_gppc_cd = vcml_price.mac_gppc_cd
      AND pricing_table.drug_id = vcml_price.drug_id
    {self.truecost_drug_pricing_join}
    {self.override_join}
    {self.floor_join}
    {self.mac_maint_join}
    {self.process_gid_join}
    {self.src_filter_conditions}
    {self.src_filter_additional_conditions}
    ) calc
  ) temp
LEFT JOIN
  `{{GMS ENRV MEDD PLAN FINDER DATES}}` medd
ON 
  temp.customer_id = medd.customer_id 
;
"""
        return self.pricing_deactivate_records_query


    def populate_pricing_history_query(self):
        """
        This function generates the script to Populate pricing history table
        :return: Populate Pricing History Query
        """

        condition = (f"""INNER JOIN
          `{{GMS ENR PROCESS ID RO}}` prcs
        ON
          prcs.client_segment = '{self.lob.title()}'
          AND prcs.product = '{self.product.upper()}'
          AND prcs.process_name = '{self.process_gid_name}'
          AND UPPER(prcs.process_status) = 'SUCCESS'
          WHERE NOT EXISTS (
              SELECT 1
              FROM `{{GMS ENR PRICING HIST WR}}` hist
              WHERE hist.process_gid = a.process_gid
                AND hist.process_name = '{self.process_gid_name}'
            )
          """ if self.process_gid_name.lower() == 'lp_cmps' else self.process_gid_join)
        
        self.pricing_history_records_query = f"""
{self.sql_query_header}
-- Pricing will be loaded to {{GMS ENR PRICING HIST WR}}, for maintaining history of pricing data

INSERT INTO
  `{{GMS ENR PRICING HIST WR}}`
(
  {self.pricing_ins_sel_cols}
)
SELECT
  a.customer_id, a.chnl_ind, a.base_mac_list_id, a.brnd_scale_factor, a.gnrc_scale_factor, a.mac_list_id, a.mac_gpi_cd, a.mac_gppc_cd, a.mac_ndc_lblr_id,
  a.mac_ndc_prod_cd, a.mac_ndc_pkg_cd, a.drug_id, a.base_brnd_unt_cost_amt, a.base_gnrc_unt_cost_amt, a.base_mac_eff_dt, a.base_mac_exprn_dt,
  a.vcml_brnd_unt_cost_amt, a.vcml_gnrc_unt_cost_amt, a.vcml_mac_eff_dt, a.vcml_mac_exprn_dt, a.floor_amt, a.cap_amt, a.floor_eff_dt, a.floor_exprn_dt,
  a.brnd_price_ovrd_amt, a.gnrc_price_ovrd_amt, a.price_ovrd_eff_dt, a.price_ovrd_exprn_dt, a.brnd_calc_amt, a.gnrc_calc_amt, a.mac_apeal_cd,
  a.brnd_unt_cost_amt, a.gnrc_unt_cost_amt, a.brnd_price_category, a.gnrc_price_category, a.brnd_change_percent, a.gnrc_change_percent,
  a.final_mac_eff_dt, a.final_mac_exprn_dt, a.medd_client_indicator, a.pricing_sent_flag, a.run_id, a.lob, a.product_name, a.process_gid,
  a.process_name, a.process_ts, a.created_text_file_name
FROM
  `{{GMS ENR PRICING TABLE RO}}` a
  {condition}
  AND prcs.process_gid = a.process_gid
;
"""
        return self.pricing_history_records_query


    def populate_pricing_run_review_query(self):
        """
        This function generates the script to Populate pricing approvals table
        :return: Populate Pricing approvals Query
        """
        
        self.pricing_ins_approval_query = f"""
{self.sql_query_header}
-- Entry will be loaded to {{GMS RUN REVIEW STUS RO}}, for tracking the approvals of pricing data

INSERT INTO
  `{{GMS RUN REVIEW STUS WR}}`
(customer_id, run_id, business_approval, data_science_approval, business_approver, data_science_approver,
  business_approval_ts, data_science_approval_ts, rec_ins_ts , rec_upd_ts , process_gid, filename)
SELECT DISTINCT  customer_id,{self.run_id} , true ,     CAST(NULL AS BOOL) ,   'AutoApproval',  '',
  CURRENT_TIMESTAMP() as business_approval_ts,  CAST(NULL AS TIMESTAMP) as data_science_approval_ts,   CURRENT_TIMESTAMP() as rec_ins_ts ,   CURRENT_TIMESTAMP() as rec_upd_ts ,
  prcs.process_gid, '' as filename 
FROM
  `{{GMS ENR LP PRICE QC RO}}` src
  {self.process_gid_join}
WHERE run_id like 'CMPLP%' and  DATE(prcs.process_ts) = CURRENT_DATE() and run_id not in (select distinct run_id from `{{GMS RUN REVIEW STUS RO}}` )
;
"""
        return self.pricing_ins_approval_query
    

    def generate_pricing_rejection_query(self):
        """
        This function generates the script to run QC checks after pricing generation to capture any rejections
        :return: Pricing Rejection QC Query
        """      
        self.pricing_rejection_query = f"""
-- QC checks will be performed after pricing generation
TRUNCATE TABLE `{{GMS ENR PRC QC WR}}`;
INSERT INTO `{{GMS ENR PRC QC WR}}` (
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  drug_id,
  brnd_macprc,
  gnrc_macprc,
  eff_date,
  exprn_dt,
  run_id,
  product_name,
  process_gid,
  process_name,
  process_ts,
  rejection_reason
){self.qc_cte}
SELECT
  prct.customer_id,
  prct.mac_list_id,
  prct.mac_gpi_cd,
  prct.mac_gppc_cd,
  prct.drug_id,
  prct.brnd_unt_cost_amt AS brnd_macprc,
  prct.gnrc_unt_cost_amt AS gnrc_macprc,
  prct.final_mac_eff_dt AS eff_date,
  prct.final_mac_exprn_dt AS exprn_dt,
  prct.run_id,
  prct.product_name,
  prct.process_gid,
  prct.process_name,
  prct.process_ts,
  ARRAY_TO_STRING([
    -- Length issues
    CASE WHEN prcv.maclist LIKE '{self.mac_list_id_prefix}%' THEN NULL ELSE 'MACLIST ID prefix is incorrect' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.gpi)) = 14 THEN NULL ELSE 'GPI length is not 14 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.gppc)) = 8 THEN NULL ELSE 'GPPC length is not 8 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM({self.ndclabel})) = 5 THEN NULL ELSE 'NDC label code length is not 5 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.ndcprod)) = 4 THEN NULL ELSE 'NDC product code length is not 4 characters' END,
    CASE WHEN CHAR_LENGTH(TRIM(prcv.ndcpkg)) = 2 THEN NULL ELSE 'NDC package code length is not 2 characters' END,
    CASE WHEN CHAR_LENGTH({self.macprc}) = 13 THEN NULL ELSE 'Generic Drug price length is not 13 characters' END,
    {self.brand_price_length_check}
    CASE WHEN CHAR_LENGTH(prcv.fromdt) = 7 THEN NULL ELSE 'From date is not 7 characters' END,
    CASE WHEN CHAR_LENGTH(prcv.thrudt) = 7 THEN NULL ELSE 'Expiration date is not 7 characters' END,

    -- Value issues
    {self.mac_apeal_cd_check}
    CASE WHEN COALESCE(prct.final_mac_eff_dt > prct.vcml_mac_eff_dt,FALSE) AND COALESCE(prct.vcml_mac_eff_dt > CURRENT_DATE({self.timezone}),FALSE) THEN 'Potential date gap issue' END,
    CASE WHEN prct.final_mac_eff_dt > prct.final_mac_exprn_dt AND prct.final_mac_exprn_dt <> prct.final_mac_eff_dt - 1 THEN 'Eff Dt is greater than Term Dt' ELSE NULL END,
    CASE WHEN COALESCE(prct.vcml_mac_eff_dt > CURRENT_DATE({self.timezone}),FALSE) and COALESCE(prct.final_mac_eff_dt) < CURRENT_DATE({self.timezone}) THEN 'Curr Eff Dt is gt than current date but Calc Eff Dt is less than current date' ELSE NULL END
  ], '; ') AS rejection_reason
FROM 
  `{{GMS ENRV PRC VW RO}}` prcv
LEFT JOIN
  `{{GMS ENR PRICING TABLE WR}}` prct
  ON TRIM(prcv.maclist) = prct.mac_list_id
  AND prcv.gpi = prct.mac_gpi_cd
  AND prcv.gppc = prct.mac_gppc_cd
  AND {self.ndclabel} = prct.mac_ndc_lblr_id
  AND prcv.ndcpkg = prct.mac_ndc_pkg_cd
  AND prcv.ndcprod = prct.mac_ndc_prod_cd
  AND PARSE_DATE('%y%m%d', SUBSTR(prcv.fromdt,2)) = prct.final_mac_eff_dt
  AND PARSE_DATE('%y%m%d', SUBSTR(prcv.thrudt,2)) = prct.final_mac_exprn_dt
LEFT JOIN 
  `{{GMS ENR VCML REFERENCE WRK}}` bsmc
  ON trim(prcv.maclist) = bsmc.vcml_id
  AND EXTRACT(DATE FROM bsmc.Process_Date) = CURRENT_DATE
  AND bsmc.Rec_Curr_Ind = '{self.rec_curr_ind}'
  AND bsmc.Transaction_Type_CD = '{self.transaction_type_cd}'
  AND bsmc.ETL_Processed_TimeStamp IS NULL
  AND bsmc.Clone_VCML IS NULL
{self.current_pricing_join}
{self.rejection_reason_filter}
ORDER BY 
  rejection_reason DESC;

{self.rejects_delete_or_update_query}



-- Updating history table with rejected records
INSERT INTO `{{GMS ENR PRC REJECT HIST}}` (
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  drug_id,
  brnd_macprc,
  gnrc_macprc,
  eff_date,
  exprn_dt,
  run_id,
  product_name,
  process_gid,
  process_name,
  process_ts,
  rejection_reason
)
SELECT
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  drug_id,
  brnd_macprc,
  gnrc_macprc,
  eff_date,
  exprn_dt,
  run_id,
  product_name,
  process_gid,
  process_name,
  process_ts,
  rejection_reason
FROM `{{GMS ENR PRC QC WR}}`
WHERE rejection_reason <> '';
"""
        return self.pricing_rejection_query


    def generate_vcml_reference_update_query(self):
        """
        This function generates the script to update VCML reference table
        :return: Update VCML Reference Query
        """
        if self.sub_process == "type1":
            self.base_mac_list_id = "src.base_mac_list_id_old"
        if self.process_name in ["imp_model","tru_mac"] and self.sub_process in ['type1', 'type2']:
            self.vcml_reference_update_query = f"""
{self.sql_query_header}
-- VCML Reference table will be updated with the new VCML data
UPDATE
  `{{GMS ENR VCML REF WR}}` as ref
SET
  rec_expiration_date = Current_Date - 1
  , rec_curr_ind = 'N'
  , rec_chg_user = '{self.rec_user}'
  , rec_chg_ts = CURRENT_TIMESTAMP()
FROM
  (
    SELECT customer_id, {self.base_mac_list_id} as base_mac_list_id, vcml_id
    FROM
      `{self.src_tbl_nm}` src
    {self.src_filter_conditions}
  ) src
WHERE
  ref.customer_id = src.customer_id
  AND ref.base_mac_list_id = src.base_mac_list_id
  AND ref.vcml_id = src.vcml_id
  AND ref.rec_curr_ind = 'Y'
;
"""
        else:
            self.vcml_reference_update_query = f"""
{self.sql_query_header}
-- VCML Reference table will be updated with the new VCML data


-- Update VCML Reference Table Query is available only for {self.process_name} - type1 & type2...

"""

        return self.vcml_reference_update_query
    

    def generate_vcml_reference_insert_query(self):
        """
        This function generates the script to insert new VCML reference data
        :return: Insert VCML Reference Query
        """
        if self.cloning:
            self.src_filter_additional_conditions = ""

        if self.process_name in ["imp_model","tru_mac"] and self.sub_process in ['type1', 'type2', 'type3']:
            self.vcml_reference_insert_query = f"""
{self.sql_query_header}
-- VCML Reference table will be updated with the new VCML data

INSERT INTO `{{GMS ENR VCML REF WR}}`
(
customer_id,
chnl_ind,
base_mac_list_id,
vcml_id,
scale_factor,
rec_effective_date,
rec_expiration_date,
reporting_gid,
rec_curr_ind,
rec_add_user,
rec_add_ts,
rec_chg_user,
rec_chg_ts,
unique_row_id,
base_factor,
vcml_reference_worktable_gid,
floor_ind,
brand_generic_cd
)
SELECT
src.customer_id AS customer_id,
src.chnl_ind AS chnl_ind,
{self.base_mac_list_id} AS base_mac_list_id,
src.vcml_id AS vcml_id,
{self.gnrc_scale_factor} AS scale_factor,
CURRENT_DATE AS rec_effective_date,
PARSE_DATE('%Y-%m-%d','2039-12-31') AS rec_expiration_date,
NULL AS reporting_gid,
'Y' AS rec_curr_ind,
'{self.rec_user}' AS rec_add_user,
CURRENT_TIMESTAMP() AS rec_add_ts,
'{self.rec_user}' AS rec_chg_user,
CURRENT_TIMESTAMP() AS rec_chg_ts,
mx.max_id + Row_Number() Over (ORDER BY src.vcml_id) AS unique_row_id,
safe_cast(Coalesce(src.base_factor, 1.00000) as numeric) AS base_factor,
src.vcml_reference_work_gid AS vcml_reference_worktable_gid,
CASE WHEN Coalesce(Trim(src.floor_ind), '') = '' THEN 'N' ELSE Trim(src.floor_ind) END AS Floor_Ind,
Coalesce(src.brand_generic_cd, 'G') AS brand_generic_cd

FROM {self.src_tbl_nm} src

INNER JOIN (
  SELECT Coalesce(Max(unique_row_id), 0) AS max_id
  FROM {{GMS ENR VCML REF WR}}
) mx
ON 1 = 1

{self.src_filter_conditions}
{self.src_filter_additional_conditions}
;
"""
        else:
            self.vcml_reference_insert_query = f"""
{self.sql_query_header}
-- VCML Reference table will be updated with the new VCML data


-- INSERT VCML Reference Table Query is available only for {self.process_name} - type1, type2 & type3...

"""
        
        return self.vcml_reference_insert_query


    def generate_vcml_reference_work_update_query(self):
        """
        This function generates the script to update VCML reference work table
        :return: Update VCML Reference Work Query
        """
        if self.cloning:
            self.src_filter_additional_conditions = ""
        if self.process_name in ["imp_model", "tru_mac"] and self.sub_process in ['type1', 'type2', 'type3']:
            self.vcml_check = f"""      AND src.vcml_id IN (
        SELECT vcml_id FROM `{{GMS ENR VCML REF RO}}`
        WHERE rec_curr_ind = 'Y'
        AND EXTRACT(DATE from rec_add_ts) = Current_Date({self.timezone})
        AND rec_add_user = '{self.rec_user}'
      )"""
        else:
            self.vcml_check = ""
        
        if self.process_name in ["imp_model", "tru_mac"]:
            self.vcml_reference_work_update_query = f"""
{self.sql_query_header}
-- VCML Reference Work table will be updated after successful completion of the process

UPDATE {self.src_tbl_nm} src
SET rec_curr_ind = 'N'
, rec_chg_user = '{self.rec_user}'
, rec_chg_ts = CURRENT_TIMESTAMP()
, etl_processed_timestamp = CURRENT_TIMESTAMP()
{self.rec_expiration_date_new_update}
{self.src_filter_conditions}
{self.src_filter_additional_conditions}
{self.vcml_check}
;
"""
        else:
            self.vcml_reference_work_update_query = f"""
{self.sql_query_header}
-- VCML Reference Work table will be updated after successful completion of the process

-- UPDATE VCML Reference Work Table Query is available only for {self.process_name}...
"""
        
        return self.vcml_reference_work_update_query


    def generate_lp_approved_pricing_query(self):
        """
        This function generates the query to populate the Approved Algo Run_IDs or Clients to be processed in the current run.
        """
        if self.product == "truecost" or self.product == "ucl":
            self.pricing_cols = f"""CAST (a.brnd_macprc AS numeric) as brnd_macprc
  , CAST (a.gnrc_macprc AS numeric) as gnrc_macprc
  , CAST(a.brnd_currentmac AS numeric) as brnd_currentmac
  , CAST(a.gnrc_currentmac AS numeric) as gnrc_currentmac"""
            if self.product == "truecost":
                self.approved_table_filter = f"""AND rs.run_id LIKE 'UCL%'
  AND TRIM(a.maclist) IN (
  SELECT
    mac_list_id
  FROM
    `{{GMS ENRV TRU MAC LISTS RO}}`
  )"""
            elif self.product == "ucl":
                self.approved_table_filter = f"""AND rs.run_id LIKE 'UCL%'
  AND TRIM(a.maclist) IN (
  SELECT
    mac_list_id
  FROM
    `{{GMS ENRV UCL MAC LISTS RO}}`
  )"""
        else:
            self.pricing_cols = f"""NULL AS brnd_macprc
  , CAST(a.macprc AS numeric) AS gnrc_macprc
  , NULL AS brnd_currentmac
  , CAST(a.currentmac AS numeric) AS gnrc_currentmac"""
            if self.sub_process in ["lp_cust", "lp_psot"]:
                self.approved_table_filter = "AND rs.run_id NOT LIKE 'CMPLP%'"
            else:
                self.approved_table_filter = "AND rs.run_id LIKE 'CMPLP%'"

        # Set up the load_success condition based on process type
        if self.product == 'ger' and self.sub_process == 'lp_cmps':
            self.load_success_condition = "TRUE"
        else:
            self.load_success_condition = "load_success = 'SUCCESS'"

        self.lp_approved_pricing_query = f"""
{self.sql_query_header}
-- query to populate the Approved Algo Run_IDs or Clients to be processed in the current run

INSERT INTO `{{GMS ENR LP APPROVED WR}}`
(
mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, eff_date, exprn_date,
brnd_macprc, gnrc_macprc, brnd_currentmac, gnrc_currentmac,
customer_id, ds_timestamp, run_id, process_gid, process_name, process_ts
)
SELECT
  DISTINCT
  TRIM(a.maclist) AS mac_list_id
  , TRIM(a.gpi) AS mac_gpi_cd
  , TRIM(a.gppc) AS mac_gppc_cd
  , TRIM(a.ndc11) AS drug_id
  , PARSE_DATE('%Y%m%d', TRIM(a.effdate)) AS eff_date
  , PARSE_DATE('%Y%m%d', TRIM(a.termdate)) AS exprn_date
  , {self.pricing_cols}
  , TRIM(a.client_name,"'") AS customer_id
  --, a.timestamp AS ds_timestamp
  , rs.run_date AS ds_timestamp
  , a.at_run_id AS run_id
  , prcs.process_gid AS process_gid    -- WIP: change to pickup from PROCESS ID table
  , '{self.prc_nm}' AS process_name
  , CURRENT_TIMESTAMP() AS process_ts
FROM
  `{{GMS LP PRICE RECOMMENDATIONS RO}}` a
INNER JOIN (
  SELECT
    r.*
    , RANK() OVER (PARTITION BY run_id ORDER BY dm_begn_dtm DESC ) AS rank
  FROM
    `{{GMS LP RUN REVIEW STATUS RO}}` r
) rs
ON
  TRIM(a.at_run_id) = TRIM(rs.run_id)
{self.cnp_client_run_specific_info_join}
{self.process_gid_join}
WHERE
  rs.rank = 1
  AND FORMAT_DATE("%Y%m%d",rs.dm_begn_dtm) >= FORMAT_DATE("%Y%m%d",DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 20 day))
  AND LOWER(TRIM(rs.status)) = LOWER(TRIM(CASE WHEN '{self.product}' = 'ger' AND '{self.sub_process}' = 'lp_cmps' THEN 'pending' ELSE 'approved' END))
  AND rs.run_id NOT IN (
  SELECT
    DISTINCT run_id
  FROM
    `{{GMS ENR PRICING AUDIT REPORT RO}}`
  WHERE
    {self.load_success_condition}
  )
  {self.approved_table_filter}
;
"""
        return self.lp_approved_pricing_query


    def generate_cp_approved_pricing_query(self):
        """
        This function generates the query to populate the CP Approved Pricing table.
        """
        self.cp_approved_pricing_query = f"""
{self.sql_query_header}
-- query to populate the CP Approved Pricing table

INSERT INTO `{{GMS ENR CP APPROVED WR}}`
(
customer_id, mac_list_id, base_mac_list_id, scale_factor, eff_date, exprn_date,
ds_timestamp, run_id, process_gid, process_name, process_ts
)
SELECT
  TRIM(a.customer_id) AS customer_id
  , TRIM(a.vcml_id) AS mac_list_id
  , TRIM(a.base_mac_list_id) AS base_mac_list_id
  , CAST (a.scale_factor AS numeric) AS scale_factor
  , PARSE_DATE('%Y%m%d', TRIM(a.effdate)) AS eff_date
  , PARSE_DATE('%Y%m%d', TRIM(a.termdate)) AS exprn_date
  --, a.timestamp AS ds_timestamp
  , rs.run_date AS ds_timestamp
  , a.at_run_id AS run_id
  , prcs.process_gid AS process_gid    -- WIP: change to pickup from PROCESS ID table
  , '{self.prc_nm}' AS process_name
  , CURRENT_TIMESTAMP() AS process_ts
FROM
  `{{GMS ENRV CP FACTORS RO}}` a
INNER JOIN (
  SELECT
    r.*
    , RANK() OVER (PARTITION BY r.run_id, r.vcml_id ORDER BY dm_begn_dtm DESC ) AS rank
  FROM
    `{{GMS ENRV CP RUN REVIEW STATUS RO}}` r
) rs
ON
  TRIM(rs.run_id) = TRIM(a.at_run_id)
  AND TRIM(rs.vcml_id) = TRIM(a.vcml_id)
{self.process_gid_join}
WHERE
  rs.rank = 1
  AND FORMAT_DATE("%Y%m%d",rs.dm_begn_dtm) >= FORMAT_DATE("%Y%m%d",DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 7 day))
  AND LOWER(TRIM(rs.status)) = 'approved'
  AND rs.run_id NOT IN (
  SELECT
    DISTINCT run_id
  FROM
    `{{GMS ENR PRICING AUDIT REPORT RO}}`
  WHERE
    load_success = 'SUCCESS'
  );
"""
        return self.cp_approved_pricing_query
    

    def generate_cp_approved_bounds_query(self):
        """
        This function generates the query to populate the CP Approved Bounds table.
        """
        self.cp_approved_bounds_query = f"""
{self.sql_query_header}
-- query to populate the CP Approved Bounds table
INSERT INTO `{{GMS ENR CP APPROVED BOUNDS WR}}`
(
customer_id, mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id,
lower_bound, upper_bound, run_id, process_gid, process_name, process_ts
)
SELECT
  TRIM(cp.customer_id) AS customer_id
  , TRIM(a.vcml_id) AS mac_list_id
  , TRIM(a.gpi) AS mac_gpi_cd
  , CAST(NULL AS STRING) AS mac_gppc_cd
  , CAST(NULL AS STRING) AS drug_id
  , ROUND(CAST (a.lower_bound AS numeric), 4) AS lower_bound
  , ROUND(CAST (a.upper_bound AS numeric), 4) AS upper_bound
  , a.at_run_id AS run_id
  , cp.process_gid AS process_gid
  , '{self.prc_nm}' AS process_name
  , CURRENT_TIMESTAMP() AS process_ts
FROM
  `{{GMS ENRV CP BOUNDS RO}}` a
INNER JOIN
  `{{GMS ENR CP APPROVED RO}}` cp
ON
  cp.run_id = a.at_run_id
  AND cp.mac_list_id = a.vcml_id
;
"""
        return self.cp_approved_bounds_query


    def generate_lp_price_qc_query(self):
        """
        This function generates the query to populate the LP Price QC table.
        """
        self.lp_price_qc_query = f"""
{self.sql_query_header}
-- query to populate the LP Price QC table

INSERT INTO `{{GMS ENR LP PRICE QC WR}}`
(
customer_id, mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, eff_date, exprn_date,
brnd_macprc, gnrc_macprc, brnd_currentmac, gnrc_currentmac, run_id, product_name, process_gid,
process_name, process_ts, pricing_qc_status, multi_run_status, overlap_run_status,
termed_status, hard_locked_status, excluded_status, future_dated_status,
qc_failed_ind, valid_record_ind
)
SELECT
  customer_id
  , mac_list_id
  , mac_gpi_cd
  , mac_gppc_cd
  , drug_id
  , eff_date
  , exprn_date
  , brnd_macprc
  , gnrc_macprc
  , brnd_currentmac
  , gnrc_currentmac
  , run_id
  , product_name
  , process_gid
  , process_name
  , process_ts
  , pricing_qc_status
  , multi_run_status
  , overlap_run_status
  , termed_status
  , hard_locked_status
  , excluded_status
  , future_dated_status
  , CASE
      WHEN (pricing_qc_status IS NOT NULL OR multi_run_status IS NOT NULL
            OR overlap_run_status IS NOT NULL OR hard_locked_status IS NOT NULL OR future_dated_status IS NOT NULL) THEN 'Y'
      ELSE 'N'
    END AS qc_failed_ind,
  # modified valid_record_ind for future dated records to be marked as valid as part of CMPSS Future Stacking
  #  CASE
  #     WHEN (pricing_qc_status IS NULL AND multi_run_status IS NULL
  #           AND overlap_run_status IS NULL AND termed_status IS NULL
  #           AND hard_locked_status IS NULL AND excluded_status IS NULL
  #           AND future_dated_status IS NULL) THEN 'Y'
  #     ELSE 'N'
  #   END AS valid_record_ind
CASE
  WHEN pricing_qc_status IS NULL 
       AND multi_run_status IS NULL
       AND overlap_run_status IS NULL 
       AND termed_status IS NULL
       AND hard_locked_status IS NULL 
       AND excluded_status IS NULL
       AND (
           (run_id NOT LIKE 'CMP%' AND future_dated_status IS NULL)
           OR 
           (run_id LIKE 'CMP%' AND upper(future_dated_status) like 'FUTURE%')
           or 
           (run_id LIKE 'CMP%' AND future_dated_status is null)
       ) THEN 'Y'
  ELSE 'N'
END AS valid_record_ind
FROM
(
  SELECT
    lp.customer_id
    , lp.mac_list_id
    , lp.mac_gpi_cd
    , lp.mac_gppc_cd
    , lp.drug_id
    , lp.eff_date
    , lp.exprn_date
    , lp.brnd_macprc
    , lp.gnrc_macprc
    , lp.brnd_currentmac
    , lp.gnrc_currentmac
    , lp.run_id
    , '{self.product.upper()}' AS product_name
    , lp.process_gid
    , lp.process_name
    , lp.process_ts
    , CASE
        WHEN (lp.mac_list_id IS NOT NULL AND LENGTH(lp.mac_list_id) <= 10)
            AND (lp.mac_gpi_cd IS NOT NULL AND LENGTH(lp.mac_gpi_cd) = 14)
            AND (lp.mac_gppc_cd IS NOT NULL AND LENGTH(lp.mac_gppc_cd) = 8)
            AND (lp.drug_id IS NOT NULL AND LENGTH(lp.drug_id) = 11)
            AND (lp.brnd_macprc IS NULL OR lp.brnd_macprc > 0)
            AND (lp.gnrc_macprc IS NULL OR lp.gnrc_macprc > 0)
            THEN NULL
        ELSE 'Pricing column values are either NULL or invalid'
      END AS pricing_qc_status
    , CASE
        WHEN COUNT(DISTINCT lp.run_id) OVER (PARTITION BY lp.customer_id, lp.mac_list_id, lp.mac_gpi_cd, lp.mac_gppc_cd, lp.drug_id) > 1 THEN 'Same pricing record exists with multiple run_ids'
        ELSE NULL
      END AS multi_run_status
    , CASE
        WHEN prcng.customer_id IS NOT NULL 
            THEN 'Client and drugs already processed either yesterday or today'
        ELSE NULL
      END AS overlap_run_status
    , CASE
        WHEN base_price.mac_exprn_dt <= CURRENT_DATE THEN 'Drug expired on BaseMAC'
        WHEN ref.vcml_id IS NULL THEN 'VCML not found or termed in VCML Reference table'
        WHEN base_price.mac_list_id IS NULL THEN 'Pricing not found in BaseMAC for the GPI/NDC combination'
        ELSE NULL
      END AS termed_status
    , CASE
        WHEN lp.customer_id IN (SELECT DISTINCT customer_id FROM `{{GMS ENRV HARD LOCK CLIENTS RO}}`
                WHERE hard_lock_client_flag = 'Y')
            THEN 'Rejected - Hard Locked Client'
        ELSE NULL
      END AS hard_locked_status
    , CASE
        WHEN pricing_hist.mac_list_id IS NOT NULL THEN 'Rejected as part of MAC Maintenance exclusion'
        ELSE NULL
      END AS excluded_status
    , CASE
        -- added condition to exclude mac maintenance records from future dated check
        WHEN pricing_hist.mac_list_id IS NULL  AND vcml_price.mac_eff_dt > CURRENT_DATE THEN 'Future Dated'
        ELSE NULL
      END AS future_dated_status
  FROM
    `{{GMS ENR LP APPROVED RO}}` lp
  LEFT JOIN
    `{{GMS ENRV VCML REF RO}}` ref
  ON
    ref.vcml_id = lp.mac_list_id
    AND ref.rec_curr_ind = 'Y'
  LEFT JOIN
    `{{GMS ENRV CURRENT PRICING RO}}` base_price
  ON
    base_price.mac_list_id = ref.base_mac_list_id
    AND base_price.mac_gpi_cd = lp.mac_gpi_cd
    AND base_price.mac_gppc_cd = lp.mac_gppc_cd
    AND base_price.drug_id = lp.drug_id
    AND base_price.valid_gppc = 'Y'
    AND base_price.{self.stus_cd} = 'A'
    AND base_price.curr_ind = 'Y'
  LEFT JOIN
    `{{GMS ENRV CURRENT PRICING RO}}` vcml_price
  ON
    vcml_price.mac_list_id = lp.mac_list_id
    AND vcml_price.mac_gpi_cd = lp.mac_gpi_cd
    AND vcml_price.mac_gppc_cd = lp.mac_gppc_cd
    AND vcml_price.drug_id = lp.drug_id
    AND vcml_price.valid_gppc = 'Y'
    AND vcml_price.{self.stus_cd} = 'A'
    AND vcml_price.curr_ind = 'Y'
  LEFT JOIN (
    SELECT
      DISTINCT mnt.mac_list_id
      , mnt.mac_gpi_cd
      , mnt.mac_gppc_cd
      , mnt.drug_id
      --, mnt.process_ts
    FROM
      `{{GMS ENR PRICING HIST RO}}` mnt
    INNER JOIN
      `{{GMS ENR LP APPROVED RO}}` lp
    ON
      lp.mac_list_id = mnt.mac_list_id
      AND lp.mac_gpi_cd = mnt.mac_gpi_cd
      AND lp.mac_gppc_cd = mnt.mac_gppc_cd
      AND lp.drug_id = mnt.drug_id
    WHERE
      mnt.created_text_file_name like '%maintenance%'
      AND DATE(mnt.process_ts) >= DATE(lp.ds_timestamp) - 2
  ) pricing_hist
  ON
    pricing_hist.mac_list_id = lp.mac_list_id
    AND pricing_hist.mac_gpi_cd = lp.mac_gpi_cd
    AND pricing_hist.mac_gppc_cd = lp.mac_gppc_cd
    AND pricing_hist.drug_id = lp.drug_id
  LEFT JOIN 
   (
   select  DISTINCT   
   audit.customer_id,
   prc.mac_list_id,
   prc.mac_gpi_cd,
   prc.mac_gppc_cd,
   prc.drug_id
   from
   `{{GMS ENR PRICING HIST RO}}` prc
   INNER JOIN 
   `{{GMS ENR PRICING AUDIT REPORT RO}}` audit 
   ON audit.mac_list_id = prc.mac_list_id
   where DATE(prc.process_ts) >= CURRENT_DATE - 1 AND audit.load_success = 'SUCCESS' AND DATE(audit.process_ts) >= CURRENT_DATE - 1
    ) prcng
   ON
   lp.mac_list_id = prcng.mac_list_id
   AND lp.mac_gpi_cd = prcng.mac_gpi_cd
   AND lp.mac_gppc_cd = prcng.mac_gppc_cd
   AND lp.drug_id = prcng.drug_id
  )
;

-- To check the number of records inserted in the LP Price QC table
SELECT 'Number of Records inserted : ' || @@row_count;

-- query to update all the records corresponding to QC Failures as 'Invalid' in the LP Price QC table
UPDATE `{{GMS ENR LP PRICE QC WR}}`
  SET valid_record_ind = 'N'
  , comments = 'Invalid due to QC Failures in the same run_id for the customer'
WHERE
  valid_record_ind = 'Y'
  AND customer_id IN (
    SELECT DISTINCT customer_id FROM `{{GMS ENR LP PRICE QC WR}}`
    WHERE qc_failed_ind = 'Y'
);
"""
        return self.lp_price_qc_query
    

    def generate_cp_price_qc_query(self):
        """
        This function generates the query to populate the CP Price QC table.
        """
        self.cp_price_qc_query = f"""
{self.sql_query_header}
-- query to populate the CP Price QC table

INSERT INTO `{{GMS ENR CP PRICE QC WR}}`
(
customer_id, mac_list_id, base_mac_list_id, scale_factor, eff_date, exprn_date,
run_id, product_name, process_gid, process_name, process_ts, pricing_qc_status, multi_run_status,
overlap_run_status, hard_locked_status, excluded_status, qc_failed_ind, valid_record_ind
)
SELECT
  customer_id
  , mac_list_id
  , base_mac_list_id
  , scale_factor
  , eff_date
  , exprn_date
  , run_id
  , product_name
  , process_gid
  , process_name
  , process_ts
  , pricing_qc_status
  , multi_run_status
  , overlap_run_status
  , hard_locked_status
  , excluded_status
  , CASE
      WHEN excluded_status = 'New Scale Factor >25%' THEN 'N'
      WHEN (pricing_qc_status IS NOT NULL OR multi_run_status IS NOT NULL
          OR overlap_run_status IS NOT NULL OR hard_locked_status IS NOT NULL
          OR excluded_status IS NOT NULL) THEN 'Y'
      ELSE 'N'
    END AS qc_failed_ind
  , CASE
      WHEN excluded_status = 'New Scale Factor >25%' THEN 'Y'
      WHEN (pricing_qc_status IS NULL AND multi_run_status IS NULL
            AND overlap_run_status IS NULL AND hard_locked_status IS NULL
            AND excluded_status IS NULL) THEN 'Y'
      ELSE 'N'
    END AS valid_record_ind
FROM
(
  SELECT
    cp.customer_id
    , cp.mac_list_id
    , cp.base_mac_list_id
    , cp.scale_factor
    , cp.eff_date
    , cp.exprn_date
    , cp.run_id
    , '{self.product.upper()}' AS product_name 
    , cp.process_gid
    , cp.process_name
    , cp.process_ts
    , CASE
        WHEN (cp.mac_list_id IS NOT NULL AND LENGTH(cp.mac_list_id) <= 10)
            AND (cp.base_mac_list_id IS NOT NULL AND LENGTH(cp.base_mac_list_id) <= 10)
            AND (cp.scale_factor IS NOT NULL AND CAST(cp.scale_factor AS numeric) > 0)
            -- > 25% check
            -- > Duplicate Bounds info
            THEN NULL
        ELSE 'Pricing column values are either NULL or invalid'
      END AS pricing_qc_status
    , CASE
        WHEN COUNT(DISTINCT cp.run_id) OVER (PARTITION BY cp.customer_id, cp.mac_list_id) > 1 THEN 'Same MAC_LIST_ID exists with multiple run_ids'
        ELSE NULL
      END AS multi_run_status
    , CASE
        WHEN cp.customer_id in (SELECT DISTINCT customer_id FROM `{{GMS ENR PRICING AUDIT REPORT RO}}`
                WHERE load_success = 'SUCCESS' AND DATE(process_ts) >= CURRENT_DATE - 1)
            THEN 'Client already processed either yesterday or today'
        ELSE NULL
      END AS overlap_run_status
    , CASE
        WHEN cp.customer_id IN (SELECT DISTINCT customer_id FROM `{{GMS ENRV HARD LOCK CLIENTS RO}}`
                WHERE hard_lock_client_flag = 'Y')
            THEN 'Rejected - Hard Locked Client'
        ELSE NULL
      END AS hard_locked_status
    , CASE
        WHEN cp.base_mac_list_id <> ref.base_mac_list_id THEN 'Base MAC List ID mismatch'
        -- WHEN cp.scale_factor = ref.scale_factor THEN 'New & Existing Scale Factor are same'
        WHEN (cp.scale_factor - ref.scale_factor) / ref.scale_factor * 100 > 25 THEN 'New Scale Factor >25%'
        ELSE NULL
      END AS excluded_status
  FROM
    `{{GMS ENR CP APPROVED RO}}` cp
  LEFT JOIN
    `{{GMS ENRV VCML REF RO}}` ref
  ON
    ref.vcml_id = cp.mac_list_id
    AND ref.rec_curr_ind = 'Y'
);
"""
        return self.cp_price_qc_query
    

    def populate_algo_qc_hist_query(self):
        """
        This function generates the query to populate the QC History table.
        """

        if self.sub_process in ['lp_cust', 'lp_psot', 'gpi_ndc']:
            self.qc_sel_cols = f"customer_id, mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, brnd_macprc, gnrc_macprc"
            self.add_qc_cols = f", termed_status, future_dated_status"
        else:
            self.qc_sel_cols = f"customer_id, mac_list_id, base_mac_list_id, scale_factor"
            self.add_qc_cols = ""

        self.qc_hist_query = f"""
INSERT INTO `{{GMS ENR PRICE QC HIST WR}}`
(
  {self.qc_sel_cols}
  , eff_date, exprn_date, run_id, product_name, process_gid, process_name, process_ts
  , pricing_qc_status, multi_run_status, overlap_run_status, hard_locked_status, excluded_status
  , qc_failed_ind, valid_record_ind, comments
  {self.add_qc_cols}
)
SELECT
  {self.qc_sel_cols}
  , eff_date, exprn_date, run_id, product_name, a.process_gid, process_name, process_ts
  , pricing_qc_status, multi_run_status, overlap_run_status, hard_locked_status, excluded_status
  , qc_failed_ind, valid_record_ind, comments
  {self.add_qc_cols}
FROM
  `{{GMS ENR PRICE QC RO}}` a
{self.process_gid_join}
  AND prcs.process_gid = a.process_gid
WHERE
  a.valid_record_ind = 'N'
;
"""
        return self.qc_hist_query


    def generate_audit_report(self):
        """
        This function generates the audit report for the pricing generated
        """
        self.audit_report = f"""
{self.sql_query_header}
-- query to populate the audit report for the pricing generated

INSERT INTO `{{GMS ENR PRICING AUDIT REPORT WR}}`
(
customer_id, medd_client_indicator, mac_list_id, run_id, product_name, process_gid, process_name, process_ts,
total_records_received, total_qc_failed, total_future_dated_overlaps, total_non_termed_records,
total_termed_records, total_excluded, total_records_sent_to_rxclaim, brand_floors_used, brand_overrides_used,
brand_total_inc_records, brand_tot_inc_0_to_10, brand_tot_inc_10_to_25, brand_tot_inc_25_to_100,
brand_tot_inc_gt_100, brand_total_dec_records, brand_tot_dec_0_to_10, brand_tot_dec_10_to_25,
brand_tot_dec_25_to_100, brand_tot_dec_gt_100, brand_total_no_chg_records,
generic_floors_used, generic_overrides_used, generic_total_inc_records, generic_tot_inc_0_to_10,
generic_tot_inc_10_to_25, generic_tot_inc_25_to_100, generic_tot_inc_gt_100, generic_total_dec_records,
generic_tot_dec_0_to_10, generic_tot_dec_10_to_25, generic_tot_dec_25_to_100, generic_tot_dec_gt_100,
generic_total_no_chg_records, {self.bounds_cols_ins_stmt}
inc_go_live_dt, dec_go_live_dt, no_chg_go_live_dt, qc_status,
processed_status{self.insert_truecost_imp_columns}, load_success
)
SELECT 
    *, {self.load_success} AS load_success
FROM (
SELECT
  audit.customer_id
  , CASE
      WHEN medd.CUSTOMER_ID IS NOT NULL THEN 'Y'
      ELSE 'N'
    END AS medd_client_indicator
  , audit.mac_list_id
  , audit.run_id
  , audit.product_name
  , audit.process_gid
  , audit.process_name
  , audit.process_ts
  , audit.total_records_received
  , audit.total_qc_failed
  , audit.total_future_dated_overlaps
  , audit.total_non_termed_records
  , audit.total_termed_records
  , audit.total_excluded
  , audit.total_records_sent_to_rxclaim
  , audit.brand_floors_used
  , audit.brand_overrides_used
  , audit.brand_total_inc_records
  , audit.brand_tot_inc_0_to_10
  , audit.brand_tot_inc_10_to_25
  , audit.brand_tot_inc_25_to_100
  , audit.brand_tot_inc_gt_100
  , audit.brand_total_dec_records
  , audit.brand_tot_dec_0_to_10
  , audit.brand_tot_dec_10_to_25
  , audit.brand_tot_dec_25_to_100
  , audit.brand_tot_dec_gt_100
  , audit.brand_total_no_chg_records
  , audit.generic_floors_used
  , audit.generic_overrides_used
  , audit.generic_total_inc_records
  , audit.generic_tot_inc_0_to_10
  , audit.generic_tot_inc_10_to_25
  , audit.generic_tot_inc_25_to_100
  , audit.generic_tot_inc_gt_100
  , audit.generic_total_dec_records
  , audit.generic_tot_dec_0_to_10
  , audit.generic_tot_dec_10_to_25
  , audit.generic_tot_dec_25_to_100
  , audit.generic_tot_dec_gt_100
  , audit.generic_total_no_chg_records
  {self.bounds_cols_sel_stmt}
  , dates.inc_go_live_dt
  , dates.dec_go_live_dt
  , dates.no_chg_go_live_dt
  , {self.qc_status} AS qc_status
  , {self.processed_status} AS processed_status
  {self.audit_truecost_imp_columns}
FROM
(
  SELECT
    {self.audit_report_columns}
    , COUNT(prc.mac_list_id) AS total_records_sent_to_rxclaim
    , SUM(CASE WHEN prc.brnd_price_category = 'Floor' THEN 1 ELSE 0 END) AS brand_floors_used
    , SUM(CASE WHEN prc.brnd_price_category = 'Override' THEN 1 ELSE 0 END) AS brand_overrides_used
    , SUM(CASE WHEN prc.brnd_change_percent > 0 THEN 1 ELSE 0 END) AS brand_total_inc_records
    , SUM(CASE WHEN prc.brnd_change_percent > 0 AND prc.brnd_change_percent < 10 THEN 1 ELSE 0 END) AS brand_tot_inc_0_to_10
    , SUM(CASE WHEN prc.brnd_change_percent >= 10 AND prc.brnd_change_percent < 25 THEN 1 ELSE 0 END) AS brand_tot_inc_10_to_25
    , SUM(CASE WHEN prc.brnd_change_percent >= 25 AND prc.brnd_change_percent < 100 THEN 1 ELSE 0 END) AS brand_tot_inc_25_to_100
    , SUM(CASE WHEN prc.brnd_change_percent >= 100 THEN 1 ELSE 0 END) AS brand_tot_inc_gt_100
    , SUM(CASE WHEN prc.brnd_change_percent < 0 THEN 1 ELSE 0 END) AS brand_total_dec_records
    , SUM(CASE WHEN prc.brnd_change_percent > -10 AND prc.brnd_change_percent < 0 THEN 1 ELSE 0 END) AS brand_tot_dec_0_to_10
    , SUM(CASE WHEN prc.brnd_change_percent > -25 AND prc.brnd_change_percent <= -10 THEN 1 ELSE 0 END) AS brand_tot_dec_10_to_25
    , SUM(CASE WHEN prc.brnd_change_percent > -100 AND prc.brnd_change_percent <= -25 THEN 1 ELSE 0 END) AS brand_tot_dec_25_to_100
    , SUM(CASE WHEN prc.brnd_change_percent <= -100 THEN 1 ELSE 0 END) AS brand_tot_dec_gt_100
    , SUM(CASE WHEN prc.brnd_change_percent = 0 THEN 1 ELSE 0 END) AS brand_total_no_chg_records
    , SUM(CASE WHEN prc.gnrc_price_category = 'Floor' THEN 1 ELSE 0 END) AS generic_floors_used
    , SUM(CASE WHEN prc.gnrc_price_category = 'Override' THEN 1 ELSE 0 END) AS generic_overrides_used
    , SUM(CASE WHEN prc.gnrc_change_percent > 0 THEN 1 ELSE 0 END) AS generic_total_inc_records
    , SUM(CASE WHEN prc.gnrc_change_percent > 0 AND prc.gnrc_change_percent < 10 THEN 1 ELSE 0 END) AS generic_tot_inc_0_to_10
    , SUM(CASE WHEN prc.gnrc_change_percent >= 10 AND prc.gnrc_change_percent < 25 THEN 1 ELSE 0 END) AS generic_tot_inc_10_to_25
    , SUM(CASE WHEN prc.gnrc_change_percent >= 25 AND prc.gnrc_change_percent < 100 THEN 1 ELSE 0 END) AS generic_tot_inc_25_to_100
    , SUM(CASE WHEN prc.gnrc_change_percent >= 100 THEN 1 ELSE 0 END) AS generic_tot_inc_gt_100
    , SUM(CASE WHEN prc.gnrc_change_percent < 0 THEN 1 ELSE 0 END) AS generic_total_dec_records
    , SUM(CASE WHEN prc.gnrc_change_percent > -10 AND prc.gnrc_change_percent < 0 THEN 1 ELSE 0 END) AS generic_tot_dec_0_to_10
    , SUM(CASE WHEN prc.gnrc_change_percent > -25 AND prc.gnrc_change_percent <= -10 THEN 1 ELSE 0 END) AS generic_tot_dec_10_to_25
    , SUM(CASE WHEN prc.gnrc_change_percent > -100 AND prc.gnrc_change_percent <= -25 THEN 1 ELSE 0 END) AS generic_tot_dec_25_to_100
    , SUM(CASE WHEN prc.gnrc_change_percent <= -100 THEN 1 ELSE 0 END) AS generic_tot_dec_gt_100
    , SUM(CASE WHEN prc.gnrc_change_percent = 0 THEN 1 ELSE 0 END) AS generic_total_no_chg_records
    {self.bounds_cols_calc}
    {self.calc_truecost_imp_columns}
    -- , inc_go_live_dt
    -- , dec_go_live_dt
    -- , no_chg_go_live_dt
    -- , qc_status
    -- , processed_status
    -- , load_success
  FROM
    {self.audit_table_source}
  {self.approved_table_join}
  {self.process_gid_join}
  {self.process_gid_add_join_cond}
  {self.audit_table_filter_conditions}
  GROUP BY ALL
) audit
LEFT JOIN
  `{{GMS ENRV MEDD EGWP CLIENT LIST}}` medd
ON 
  audit.customer_id = medd.customer_id AND medd.calendar_year = EXTRACT(YEAR FROM CURRENT_DATE)
LEFT JOIN
(
  SELECT
    customer_id
    , run_id
    , process_gid
    , mac_list_id
    , eff_dt_inc as inc_go_live_dt
    , eff_dt_dec as dec_go_live_dt
    , eff_dt_no_chg as no_chg_go_live_dt
  FROM
  (
    SELECT
      customer_id
      , run_id
      , process_gid
      , mac_list_id
      , CASE 
          WHEN (brnd_change_percent > 0 OR gnrc_change_percent > 0) THEN 'inc'
          WHEN (brnd_change_percent is null and gnrc_change_percent = 0)  THEN 'no_chg'
          WHEN (brnd_change_percent = 0 and gnrc_change_percent is null) THEN 'no_chg' 
          WHEN (brnd_change_percent = 0 AND gnrc_change_percent = 0) THEN 'no_chg'
          ELSE 'dec'
        END as change_ind
      , APPROX_TOP_COUNT(final_mac_eff_dt, 1) as eff_dt
    FROM
      `{{GMS ENR PRICING TABLE RO}}`
    WHERE pricing_sent_flag = 'Y'
    GROUP BY ALL
  )
  PIVOT (
    MAX(eff_dt[0][0]) as eff_dt FOR change_ind IN ('inc', 'dec', 'no_chg')
  )
) dates
ON
  dates.customer_id = audit.customer_id
  AND dates.run_id = audit.run_id
  AND dates.process_gid = audit.process_gid
  AND dates.mac_list_id = audit.mac_list_id
);
"""
        return self.audit_report


    def generate_audit_report_agg_data(self, medd_ind=None):
        """
        This function generates the SQL to pull audit report data for the pricing generated
        """
        if medd_ind is None:
            medd_ind_filter = ""
        else:
            medd_ind_filter = f"AND a.medd_client_indicator = '{medd_ind}'"
        
        if self.use_bounds:
            if self.product == 'ger':
                bounds_cols_audit_rpt = """, SUM(a.generic_lower_bound_used) AS LOWER_BOUND_USED
  , SUM(a.generic_upper_bound_used) AS UPPER_BOUND_USED"""
            elif self.product == 'ucl' or self.product == 'truecost':
                bounds_cols_audit_rpt = """, SUM(a.brand_lower_bound_used) AS BRND_LOWER_BOUND_USED
  , SUM(a.brand_upper_bound_used) AS BRND_UPPER_BOUND_USED
  , SUM(a.generic_lower_bound_used) AS GNRC_LOWER_BOUND_USED
  , SUM(a.generic_upper_bound_used) AS GNRC_UPPER_BOUND_USED"""
        else:
            bounds_cols_audit_rpt = ""


        if self.product == 'ger':
            self.audit_pull_query = f"""
SELECT
  a.customer_id AS CLIENT_ID
  , a.run_id AS RUN_ID
  , a.process_gid AS PROCESS_GID
  , a.medd_client_indicator AS MEDD_CLIENT_INDICATOR
  , SUM(a.total_records_received) AS TOTAL_RECORDS_RECEIVED
  , SUM(a.total_records_sent_to_rxclaim) AS TOTAL_RECORDS_SENT_TO_RXCLAIM
  , SUM(a.total_termed_records) AS TOTAL_TERMED_RECORDS
  , SUM(a.total_excluded) AS MAC_MAINTENANCE
  , SUM(a.total_future_dated_overlaps) AS TOTAL_FUTURE_DATED_OVERLAPS
  , SUM(a.generic_floors_used) AS FLOORS_USED
  , SUM(a.generic_overrides_used) AS OVERRIDES_USED
  {bounds_cols_audit_rpt}
  , SUM(a.generic_total_inc_records) AS TOTAL_INCREASES
  , SUM(a.generic_tot_inc_0_to_10) AS TOT_INC_0_to_10
  , SUM(a.generic_tot_inc_10_to_25) AS TOT_INC_10_to_25
  , SUM(a.generic_tot_inc_25_to_100) AS TOT_INC_25_to_100
  , SUM(a.generic_tot_inc_gt_100) AS TOT_INC_GT_100
  , STRING_AGG(DISTINCT CAST(a.inc_go_live_dt AS STRING), ', ') as INC_GO_LIVE_DATE
  , SUM(a.generic_total_dec_records) as TOTAL_DECREASES
  , SUM(a.generic_tot_dec_0_to_10) AS TOT_DEC_0_to_10
  , SUM(a.generic_tot_dec_10_to_25) AS TOT_DEC_10_to_25
  , SUM(a.generic_tot_dec_25_to_100) AS TOT_DEC_25_to_100
  , SUM(a.generic_tot_dec_gt_100) AS TOT_DEC_GT_100
  , STRING_AGG(DISTINCT CAST(a.dec_go_live_dt AS STRING), ', ') as DEC_GO_LIVE_DATE
  , SUM(a.generic_total_no_chg_records) AS TOTAL_NO_CHANGE
  , STRING_AGG(DISTINCT CAST(a.no_chg_go_live_dt AS STRING), ', ') as NO_CHG_GO_LIVE_DATE
FROM
  `{{GMS ENR PRICING AUDIT REPORT RO}}` a
{self.process_gid_join}
  AND prcs.process_gid = a.process_gid
WHERE
  a.load_success = 'SUCCESS'
  {medd_ind_filter}
GROUP BY ALL
;
"""
        elif self.product == 'ucl' or self.product == 'truecost':
            self.audit_pull_query = f"""
SELECT
  a.customer_id AS CLIENT_ID
  , a.run_id AS RUN_ID
  , a.process_gid AS PROCESS_GID
  , a.medd_client_indicator AS MEDD_CLIENT_INDICATOR
  , SUM(a.total_records_received) AS TOTAL_RECORDS_RECEIVED
  , SUM(a.total_records_sent_to_rxclaim) AS TOTAL_RECORDS_SENT_TO_RXCLAIM
  , SUM(a.total_termed_records) AS TOTAL_TERMED_RECORDS
  , SUM(a.total_excluded) AS MAC_MAINTENANCE
  , SUM(a.total_future_dated_overlaps) AS TOTAL_FUTURE_DATED_OVERLAPS
  , SUM(a.generic_floors_used) AS FLOORS_USED
  , SUM(a.generic_overrides_used) AS OVERRIDES_USED
  {bounds_cols_audit_rpt}
  , SUM(a.brand_total_inc_records) AS BRND_TOTAL_INCREASES
  , SUM(a.brand_tot_inc_0_to_10) AS BRND_TOT_INC_0_to_10
  , SUM(a.brand_tot_inc_10_to_25) AS BRND_TOT_INC_10_to_25
  , SUM(a.brand_tot_inc_25_to_100) AS BRND_TOT_INC_25_to_100
  , SUM(a.brand_tot_inc_gt_100) AS BRND_TOT_INC_GT_100
  , SUM(a.generic_total_inc_records) AS GNRC_TOTAL_INCREASES
  , SUM(a.generic_tot_inc_0_to_10) AS GNRC_TOT_INC_0_to_10
  , SUM(a.generic_tot_inc_10_to_25) AS GNRC_TOT_INC_10_to_25
  , SUM(a.generic_tot_inc_25_to_100) AS GNRC_TOT_INC_25_to_100
  , SUM(a.generic_tot_inc_gt_100) AS GNRC_TOT_INC_GT_100
  , STRING_AGG(DISTINCT CAST(a.inc_go_live_dt AS STRING), ', ') as INC_GO_LIVE_DATE
  , SUM(a.brand_total_dec_records) as BRND_TOTAL_DECREASES
  , SUM(a.brand_tot_dec_0_to_10) AS BRND_TOT_DEC_0_to_10
  , SUM(a.brand_tot_dec_10_to_25) AS BRND_TOT_DEC_10_to_25
  , SUM(a.brand_tot_dec_25_to_100) AS BRND_TOT_DEC_25_to_100
  , SUM(a.brand_tot_dec_gt_100) AS BRND_TOT_DEC_GT_100
  , SUM(a.generic_total_dec_records) as GNRC_TOTAL_DECREASES
  , SUM(a.generic_tot_dec_0_to_10) AS GNRC_TOT_DEC_0_to_10
  , SUM(a.generic_tot_dec_10_to_25) AS GNRC_TOT_DEC_10_to_25
  , SUM(a.generic_tot_dec_25_to_100) AS GNRC_TOT_DEC_25_to_100
  , SUM(a.generic_tot_dec_gt_100) AS GNRC_TOT_DEC_GT_100
  , STRING_AGG(DISTINCT CAST(a.dec_go_live_dt AS STRING), ', ') as DEC_GO_LIVE_DATE
  , SUM(a.brand_total_no_chg_records) AS BRND_TOTAL_NO_CHANGE
  , SUM(a.generic_total_no_chg_records) AS GNRC_TOTAL_NO_CHANGE
  , STRING_AGG(DISTINCT CAST(a.no_chg_go_live_dt AS STRING), ', ') as NO_CHG_GO_LIVE_DATE
FROM
  `{{GMS ENR PRICING AUDIT REPORT RO}}` a
{self.process_gid_join}
  AND prcs.process_gid = a.process_gid
WHERE
  a.load_success = 'SUCCESS'
  {medd_ind_filter}
GROUP BY ALL
;
"""

        return self.audit_pull_query
