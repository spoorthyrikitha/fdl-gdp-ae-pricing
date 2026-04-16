"""
Pricing Generator
==================
A clean, modular interface for generating pricing queries.

This module dynamically loads configurations from the UnifiedPricingEngine
based on input parameters, without hardcoding SQL values.

Usage:
    from gms_unified_pricing_generator import PricingGenerator
    
    generator = PricingGenerator(
        client_segment="caremark",
        product="ger",
        process_type="imp_model",
        sub_process="type1"
    )
    
    # Get generated parameters
    params = generator.get_parameters()
    
    # Generate pricing query
    query = generator.generate_pricing_query()
"""

from dataclasses import dataclass, field
from typing import Optional, Dict, Any, List
from enum import Enum
from datetime import datetime
import importlib.util
import os


# =============================================================================
# ENUMS FOR TYPE SAFETY
# =============================================================================

class ClientSegment(str, Enum):
    """Client Segment options."""
    ALL = "all"
    CAREMARK = "caremark"
    CARELON = "carelon"
    AETNA = "aetna"


class ClientSegmentShort(str, Enum):
    """Short Client Segment options."""
    ALL = "all"
    CAREMARK = "cmk"
    CARELON = "irx"
    AETNA = "aet"


class Product(str, Enum):
    """Product type options."""
    ALL = "all"
    GER = "ger"
    TRUECOST = "truecost"
    UCL = "ucl"


class ProcessType(str, Enum):
    """Process type options."""
    IMP_MODEL = "imp_model"
    ALGO = "algo"
    ADHOC = "adhoc"
    TRU_MAC = "tru_mac"
    CORE_DATA = "core_data"


class SubProcess(str, Enum):
    """Sub-process options."""
    TYPE1 = "type1"
    TYPE2 = "type2"
    TYPE3 = "type3"
    TYPE4 = "type4"
    TYPE5 = "type5"
    TYPE6 = "type6"
    MAINT = "maint"
    LP_CMPS = "lp_cmps"
    LP_CUST = "lp_cust"
    LP_PSOT = "lp_psot"
    GPI_NDC = "gpi_ndc"
    CP = "cp"
    SF = "sf"


class ProcessName(str, Enum):
    """Process name templates and static values."""
    
    # Templates for imp_model/tru_mac processes (dynamic based on process_type)
    BASE_MAC_CHANGE = "Base MAC Change"
    SCALE_FACTOR_CLONE = "Scale Factor Clone"
    SCALE_FACTOR_CHANGE = "Scale Factor Change"
    NEW_VCML_CLONE = "New VCML Clone"
    NEW_VCML_CREATION = "New VCML Creation"
    PRODUCT_ID_CHANGE = "Product ID Change"
    VCML_DEACTIVATION = "VCML Deactivation"
    VCML_REACTIVATION = "VCML Reactivation"
    MAC_MAINTENANCE = "MAC Maintenance"
    
    # Static values for algo processes
    LP_PSOT = "LP_PSOT"
    LP_CUSTOM = "LP_CUSTOM"
    LP_CMPS = "LP_CMPS"
    SF_ALGO = "SF_ALGO"
    CP_ALGO = "CP_ALGO"
    
    @classmethod
    def get_process_name(cls, process_type: str, sub_process: str, cloning: bool = False) -> str:
        """
        Get the process name based on process type, sub-process, and cloning flag.
        
        Args:
            process_type: Process type (imp_model, tru_mac, algo, etc.)
            sub_process: Sub-process (type1, type2, lp_psot, etc.)
            cloning: Whether cloning is enabled
            
        Returns:
            Formatted process name string
        """
        process_upper = process_type.upper()
        
        # For imp_model and tru_mac processes
        if process_type in ["imp_model", "tru_mac"]:
            if sub_process == "maint":
                return f"{cls.MAC_MAINTENANCE.value}"
            elif sub_process == "type1":
                return f"{process_upper} - {cls.BASE_MAC_CHANGE.value}"
            elif sub_process == "type2":
                template = cls.SCALE_FACTOR_CLONE if cloning else cls.SCALE_FACTOR_CHANGE
                return f"{process_upper} - {template.value}"
            elif sub_process == "type3":
                template = cls.NEW_VCML_CLONE if cloning else cls.NEW_VCML_CREATION
                return f"{process_upper} - {template.value}"
            elif sub_process == "type4":
                return f"{process_upper} - {cls.VCML_DEACTIVATION.value}"
            elif sub_process == "type5":
                return f"{process_upper} - {cls.PRODUCT_ID_CHANGE.value}"
            elif sub_process == "type6":
                return f"{process_upper} - {cls.VCML_REACTIVATION.value}"
            else:
                # Fallback for unknown sub-processes
                return f"{process_upper} - {sub_process.upper()}"
        
        # For algo processes - static mappings
        elif process_type == "algo":
            mapping = {
                "lp_psot": cls.LP_PSOT.value,
                "lp_cust": cls.LP_CUSTOM.value,
                "lp_cmps": cls.LP_CMPS.value,
                "sf": cls.SF_ALGO.value,
                "cp": cls.CP_ALGO.value,
            }
            return mapping.get(sub_process, sub_process.upper())
        
        # Fallback for other process types
        else:
            return sub_process.upper()


# =============================================================================
# PARAMETER CONFIGURATION
# =============================================================================

@dataclass
class PricingParameters:
    """Container for all pricing parameters."""
    
    # Core identifiers
    client_segment: str
    client_segment_short: str
    product: str
    process_type: str
    sub_process: str
    
    # Feature flags
    cloning: bool = False
    use_overrides: bool = True
    use_floors: bool = True
    use_bounds: bool = False
    
    # Source configuration
    process_name: str = ""
    transaction_type_cd: str = ""
    src_tbl_nm: str = ""
    src_filter_conditions: str = ""
    basic_src_filter_conditions: str = ""
    created_text_file_name_prefix: str = ""
    created_text_file_name: str = ""

    # Pricing table configuration
    pricing_tbl_nm: str = ""
    pricing_qc_tbl_nm: str = ""
    pricing_view_names: dict = field(default_factory=dict)
    
    # Column references
    customer_id: str = ""
    chnl_ind: str = ""
    scale_factor: str = ""
    vcml_id: str = ""
    base_mac_list_id: str = ""
    stus_cd: str = ""
    run_id: str = ""
    mac_prefix: str = ""
    client_segment_col: str = ""
    product_col: str = ""
    product_name: str = ""
        
    # Pricing Columns (loaded dynamically)
    base_amt_cols: str = ""
    vcml_amt_cols: str = ""
    clone_vcml_cols: str = ""
    floor_amt_cols: str = ""
    override_amt_cols: str = ""
    calc_amt_cols: str = ""
    calc_deact_cols: str = ""
    final_calc_amt_cols: str = ""
    calc_dates: str = ""
    calc_deact_dates: str = ""
    final_calc_dates: str = ""
    change_percent_cols: str = ""
    pricing_ins_sel_cols: str = ""
    mac_apeal_cd: str = ""
    pricing_sent_flag: str = ""
    comments: str = ""
    
    # Join definitions (loaded dynamically)
    clone_vcml_join: str = ""
    base_pricing_join_conditions: str = ""
    custom_date_join: str = ""
    override_join: str = ""
    floor_join: str = ""
    truecost_drug_pricing_join: str = ""
    process_gid_join: str = ""
    cnp_client_run_specific_info_join: str = ""
    audit_table_source: str = ""
    approved_table_join: str = ""
    sfs_table_join: str = ""
    
    # SQL Query header
    sql_query_header: str = ""
    
    # Record user for audit trail
    rec_user: str = ""
    
    # Metadata
    table_name_gen: str = ""
    timezone: str = '"America/Chicago"'
    today: datetime = field(default_factory=datetime.now)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert parameters to dictionary."""
        return {k: v for k, v in self.__dict__.items() if not k.startswith('_')}


# =============================================================================
# PRICING GENERATOR
# =============================================================================

class ParameterLoader:
    """
    Loads parameters for a given combination of client segment, product, process, and sub-process.
    """
    
    # def _get_process_name(self, process_type: str, sub_process: str, cloning: bool = False) -> str:
    #     """
    #     Get the standardized process name using the ProcessName enum.
    #     This replaces the scattered if-elif logic with a centralized, type-safe approach.
    #     """
    #     return ProcessName.get_process_name(process_type, sub_process, cloning)

    def _set_all_parameters(self, client_segment, product, process_type, sub_process, cloning, use_overrides, use_floors, use_bounds):
        def _process_name():
            """
            Determines the process_name based on the process type and sub-process.
            For Algo processes, the process_name is derived from the sub_process. For other processes, it's derived from the process_type.
            """
            return ProcessName.get_process_name(process_type, sub_process, cloning)

        def _transaction_type_cd():
            """
            Replaces 'type' keyword in the sub_process for the imp_model process to determine the transaction type code.
            """
            return sub_process.replace("type", "")

        def _src_tbl_nm():
            """
            Determines the source table name based on the process type and sub-process.
                - For imp_model and tru_mac processes, the source table is the VCML Reference Work table.
                - For algorithms (lp_psot, lp_cust, lp_cmps, cp, sf), the source table is the DS provided table.
                - For adhoc sub-process gpi_ndc, the source table is the Business provided file landing table.
            """
            if sub_process == "maint":
                src_tbl_nm = f'{{GMS ENR BASE MAINTENANCE PRICING}}'
            elif process_type in ["imp_model", "tru_mac"]:
                src_tbl_nm = f'{{GMS ENR VCML REFERENCE WRK}}'
            elif process_type in ["algo", "adhoc"]:
                if sub_process in ["lp_psot", "lp_cust", "lp_cmps"]:
                    src_tbl_nm = f'{{GMS ENR LP PRICE QC}}'
                elif sub_process == "sf":
                    src_tbl_nm = f'{{GMS ENRV SF RECOMMENDATION}}'
                elif sub_process == "cp":
                    src_tbl_nm = f'{{GMS ENRV CP FACTORS}}'
                elif sub_process == "gpi_ndc":
                    src_tbl_nm = f'{{GMS ENRV GPI NDC}}'
            else: 
                src_tbl_nm = f"-- (Undefined source table for process_type: {process_type}, sub_process: {sub_process})"
            return src_tbl_nm
        
        def _src_filter_conditions():
            """
            Determines the source filter conditions based on the process type, sub-process, and cloning flag.
            """
            src_filter_conditions = ""

            if process_type in ["imp_model", "tru_mac"]:
                # cloning condition
                if cloning:
                    cloning_condition = """src.clone_vcml IS NOT NULL"""
                else:
                    cloning_condition = """src.clone_vcml IS NULL"""

                if sub_process == "maint":
                    # src_filter_conditions = "WHERE 1 = 1"  # No filters for maintenance process - include all records
                    src_filter_conditions = f"""WHERE ref.vcml_id NOT IN (
        SELECT DISTINCT vcml_id FROM `{{GMS ENR VCML REFERENCE WRK}}`
        WHERE DATE(process_date) = CURRENT_DATE
        AND rec_curr_ind = 'Y'
        AND etl_processed_timestamp IS NULL
        AND LOWER(status_flag) = 'approved'
        AND transaction_type_cd IN ('1', '2')
      )"""
                else:
                    src_filter_conditions = f"""WHERE EXTRACT(DATE FROM src.process_date) = CURRENT_DATE
      AND src.rec_curr_ind = 'Y'
      AND src.transaction_type_cd = '{_transaction_type_cd()}'
      AND src.etl_processed_timestamp IS NULL
      AND LOWER(src.status_flag) = 'approved'
      AND {cloning_condition}"""
                
                # Add customer_segment filter for non-all client segments
                if client_segment != "all":
                    src_filter_conditions = f"{src_filter_conditions}\n      AND lower(src.client_segment) = '{client_segment.lower()}'"
                
                # Add product-specific filters
                if product in ["ger", "truecost", "ucl"]:
                    product_filter = f"AND {_product_col()} = '{product.upper()}'"
                else:
                    # For cases like client_segment="all", product="all", process_type="imp_model"
                    product_filter = ""
                
                # Combine filters appropriately
                if product_filter:
                    src_filter_conditions = f"{src_filter_conditions}\n      {product_filter}"

            elif process_type in ["algo", "adhoc"]:
                src_filter_conditions = """WHERE src.valid_record_ind = 'Y'
      AND ref.vcml_id IS NOT NULL"""
            
            return src_filter_conditions

        def _basic_src_filter_conditions():
            """
            Returns only the basic source filter condition without additional filters.
            Use this for specific cases like algo/cp where only the basic filter is needed.
            """
            return "WHERE src.valid_record_ind = 'Y'"

        def _created_text_file_name_prefix():
            """
            Determines the created_text_file_name_prefix based on sub_process and cloning.
                This is used for naming the output text files in a standardized way.
            """
            if sub_process == 'type1':
                return f"'{product.upper()}_Work_Table_Option_1_Base_MAC_Change'"
            elif sub_process == 'type2':
                if cloning:
                    return f"'{product.upper()}_Work_Table_Option_2_SF_Clone_VCML'"
                else:
                    return f"'{product.upper()}_Work_Table_Option_2_Scale_Factor_Change'"
            elif sub_process == 'type3':
                if cloning:
                    return f"'{product.upper()}_Work_Table_Option_3_New_Clone_VCML'"
                else:
                    return f"'{product.upper()}_Work_Table_Option_3_New_VCML_Creation'"
            elif sub_process == 'type4':
                return f"'{product.upper()}_Work_Table_Option_4_VCML_Deactivation'"
            elif sub_process == 'type6':
                return f"'{product.upper()}_Work_Table_Option_6_VCML_Reactivation'"
            elif sub_process == 'maint':
                return f"'{product.upper()}_Daily_MAC_Maintenance'"
            elif sub_process in ['lp_psot', 'lp_cust', 'lp_cmps']:
                return "temp.customer_id || '_' || temp.run_id || '_' || temp.process_gid"
            elif sub_process == "sf":
                return "temp.customer_id || '_' || temp.run_id || '_' || temp.process_gid"
            elif sub_process == "cp":
                return "temp.customer_id || '_' || temp.run_id || '_' || temp.process_gid"
            else:
                return "temp.customer_id || '_' || temp.run_id || '_' || temp.process_gid"

        def _created_text_file_name():
            """
            Determines the created_text_file_name based on process_type and prefix.
            """
            from datetime import datetime
            prefix = _created_text_file_name_prefix()
            if process_type == "algo":
                return prefix
            else:
                today = datetime.now()
                return f"{prefix} || '_' || FORMAT_DATE('%m-%d-%Y', CURRENT_DATE()) || '.txt'"
            
        def _pricing_tbl_nm():
            """
            Returns a format-string template for the pricing table name.

            The template contains {GMS ENR PRICING TABLE} as a runtime placeholder.
            The executor resolves it via _patch_table_dict() + query.format(**table_dict),
            where table_dict['GMS ENR PRICING TABLE'] starts as:
                'anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_all_drug_pricing'
            and _patch_table_dict replaces 'prc_all_drug_pricing' with the
            client/product-specific prefix (e.g. 'prc_cmk_ger_drug_pricing').

                - For algo/adhoc processes, the suffix is derived from process_name().
                - For imp_model/tru_mac processes, the suffix is sub_process
                  (with "_clone" appended when cloning).
            """
            if process_type in ["algo", "adhoc"]:
                tbl_suffix = _process_name().lower()
            else:
                tbl_suffix = f"{sub_process.lower()}_clone" if cloning else sub_process.lower()

            return f"{{GMS ENR PRICING TABLE}}_{tbl_suffix}"

        def _pricing_qc_tbl_nm():
            """
            Returns a format-string template for the pricing QC table name.

            Follows the same pattern as _pricing_tbl_nm: {GMS ENR PRICING QC TABLE}
            is the runtime placeholder resolved by the executor's _patch_table_dict().

                - For algo/adhoc processes, the suffix is derived from process_name().
                - For imp_model/tru_mac processes, the suffix is sub_process
                  (with "_clone" appended when cloning).
            """
            if process_type in ["algo", "adhoc"]:
                tbl_suffix = _process_name().lower()
            else:
                tbl_suffix = f"{sub_process.lower()}_clone" if cloning else sub_process.lower()

            return f"{{GMS ENR PRICING QC TABLE}}_{tbl_suffix}"

        def _pricing_view_names():
            """
            Derives the unqualified MAC and non-MAC RxClaim view names for the
            current pricing configuration using the standard naming convention.

            View names are computed directly from client_short + product + suffix
            so they are deterministic at parameter-load time (no placeholder
            substitution required — views are never referenced via table_dict).

            Returns a dict with keys:
                view_stem    – unqualified base view name (without _mac/_non_mac suffix)
                mac_view     – unqualified MAC RxClaim view name
                non_mac_view – unqualified non-MAC RxClaim view name
            """
            client_short = ClientSegmentShort[client_segment.upper()].value
            if process_type in ["algo", "adhoc"]:
                tbl_suffix = _process_name().lower()
            else:
                tbl_suffix = f"{sub_process.lower()}_clone" if cloning else sub_process.lower()

            if client_short == "all" and product[:3] == "all":
                table_name = "prc_all_drug_pricing_" + tbl_suffix
            else:
                table_name = f"prc_{client_short}_{product[:3]}_drug_pricing_{tbl_suffix}"

            view_stem = table_name.replace("prc_", "v_", 1) + "_rxc"
            return {
                "view_stem":    view_stem,
                "mac_view":     view_stem.replace("_rxc", "_mac_rxc"),
                "non_mac_view": view_stem.replace("_rxc", "_non_mac_rxc"),
            }

        def _customer_id():
            """
            Determines the customer_id column reference based on the process type.
            For imp_model and tru_mac processes, the customer_id is sourced from the src table. For algo and adhoc processes, it is sourced from the ref table.
            """
            if process_type in ["imp_model", "tru_mac"] and sub_process != "maint":
                return "src.customer_id"
            else:
                return "ref.customer_id"
        
        def _chnl_ind():
            """
            Determines the chnl_ind column reference based on the process type.
            For imp_model and tru_mac processes, the chnl_ind is sourced from the src table. For algo and adhoc processes, it is sourced from the ref table.
            """
            if process_type in ["imp_model", "tru_mac"] and sub_process != "maint":
                return "src.chnl_ind"
            else:
                return "ref.chnl_ind"

        def _scale_factor():
            """
            Determines the scale_factor column reference based on the process type.
                - For algo processes, the scale factor is sourced from the src table for specific sub_processes (lp_psot, lp_cust, lp_cmps) and from the ref table for others.
                - For imp_model and tru_mac processes, the scale factor is sourced from the src table if the product is truecost or ucl; otherwise, it is set to NULL.
                - For other process types, it defaults to NULL.
            """
            if process_type in ["imp_model", "tru_mac"] and sub_process != "maint":
                return "src.scale_factor_new"
            elif process_type == "algo" and sub_process in ["sf", "cp"]:
                return "src.scale_factor"
            else:
                return "ref.scale_factor"

        def _vcml_id():
            """
            Determines the vcml_id column reference based on the process type.
                - For imp_model and tru_mac processes, the vcml_id is sourced from the src table.
                - For algo and adhoc processes, the vcml_id is sourced from the ref table.
            """
            if process_type in ["imp_model", "tru_mac"] and sub_process != "maint":
                return "src.vcml_id"
            else:
                return "ref.vcml_id"
            
        def _base_mac_list_id():
            """
            Determines the base_mac_list_id column reference based on the process type and sub_process.
                - For type1 and type3 imp_model/tru_mac processes, the base_mac_list_id is sourced from the src table's new column.
                - For other imp_model/tru_mac processes, it is sourced from the src table's old column.
                - For all other process types, it is sourced from the reference table.
            """
            if process_type in ["imp_model", "tru_mac"] and sub_process != "maint":
                if sub_process in ["type1", "type3"]:
                    return "src.base_mac_list_id_new"
                else:
                    return "src.base_mac_list_id_old"
            else:
                return "ref.base_mac_list_id"
            
        def _stus_cd():
            """
            Determines the stus_cd column reference based on the product and process type.
            """
            # if product == "all" and process_type == "imp_model":
            #     return "stus_cd"
            # elif product in ["truecost", "ucl"] and process_type != "tru_mac":
            #     return "ucl_stus_cd"
            # else:
            #     return "stus_cd"
            return "stus_cd"
            
        def _run_id():
            """
            Determines the run_id column reference. Placeholder implementation.
            """
            if process_type in ["imp_model", "tru_mac"]:
                if sub_process == "maint":
                    return f"'{sub_process.upper()}' || '_' || FORMAT_TIMESTAMP('%Y%m%d%H%M%S', CURRENT_TIMESTAMP())"
                if not cloning:
                    return f"'IM-T{_transaction_type_cd()}' || '-' || FORMAT_TIMESTAMP('%Y%m%d%H%M%S', CURRENT_TIMESTAMP())"
                else:
                    return f"'IM-T{_transaction_type_cd()}C' || '-' || FORMAT_TIMESTAMP('%Y%m%d%H%M%S', CURRENT_TIMESTAMP())"
            elif process_type == "algo" or sub_process == 'gpi_ndc':
                return "src.run_id"
            else:
                return f"'{sub_process.upper()}' || '_' || FORMAT_TIMESTAMP('%Y%m%d%H%M%S', CURRENT_TIMESTAMP()) || '_' || src.customer_id"
        
        def _mac_prefix():
            """
            Determines the mac_prefix based on the product and process type.
                - For truecost product, the mac_prefix is 'TRU'.
                - For ucl product, the mac_prefix is 'UCL'.
                - For other products, it defaults to an empty string.
            """
            if process_type in ["imp_model", "tru_mac"] and sub_process != "maint":
                return "src.vcml_prefix"
            else:
                return "SUBSTR(ref.vcml_id, 1, 3)"
            
        def _client_segment_col():
            """
            Determines the client_segment_col value based on the process type.
                - For imp_model and tru_mac processes, the client segment is sourced from the src table.
                - For algo and adhoc processes, the client segment is sourced from the ref table.
            """
            if process_type in ["imp_model", "tru_mac"] and sub_process != "maint":
                return "src.client_segment"
            else:
                return "ref.client_segment"
            
        def _product_col():
            """
            Determines the product_col value based on the process type.
                - For imp_model and tru_mac processes, the product type is sourced from the src (Reference Work) table.
                - For algo and adhoc processes, the product type is sourced from the ref (Reference) table.
            """
            if process_type in ["imp_model", "tru_mac"] and sub_process != "maint":
                return "src.product_type"
            else:
                return "ref.product_type"
        
        def _product_name():
            """
            Determines the product_name value based on the product_col value.
                - If product_col is not 'all', it returns the uppercase product name as a string literal.
                - If product_col is 'all', it derives the product name based on the mac_prefix value, mapping 'TRU' to 'TRUECOST', 'UCL' to 'UCL', and defaulting to 'GER' for others.
            """
            if product != "all":
                return f"'{product.upper()}'"
            else:
                return f"{_product_col()}"

        def _base_amt_cols():
            """
            Determines the BaseMAC amount columns based on the product and process type.
            """        
            if product == 'ger':
                base_amt_cols = """NULL AS base_brnd_unt_cost_amt
      , mac.gnrc_unt_cost_amt AS base_gnrc_unt_cost_amt"""
            else:
                base_amt_cols = """mac.brnd_unt_cost_amt AS base_brnd_unt_cost_amt
      , mac.gnrc_unt_cost_amt AS base_gnrc_unt_cost_amt"""
            return base_amt_cols

        def _vcml_amt_cols():
            """
            Determines the VCML amount columns based on the product and process type.
            """
            if product == 'ger':
                vcml_amt_cols = """NULL AS vcml_brnd_unt_cost_amt
      , vcml_price.gnrc_unt_cost_amt AS vcml_gnrc_unt_cost_amt"""
            else:
                vcml_amt_cols = """vcml_price.brnd_unt_cost_amt AS vcml_brnd_unt_cost_amt
      , vcml_price.gnrc_unt_cost_amt AS vcml_gnrc_unt_cost_amt"""
            return vcml_amt_cols
        
        def _clone_vcml_cols():
            """
            Determines the cloned VCML amount columns based on the product and process type.
            """
            if process_type in ["imp_model", "tru_mac"] and cloning:
                return """clone_vcml.mac_list_id AS clone_vcml_id
      , clone_vcml.brnd_unt_cost_amt AS clone_vcml_brnd_unt_cost_amt
      , clone_vcml.gnrc_unt_cost_amt AS clone_vcml_gnrc_unt_cost_amt
      , clone_vcml.mac_eff_dt AS clone_vcml_mac_eff_dt
      , clone_vcml.mac_exprn_dt AS clone_vcml_mac_exprn_dt"""
            else:
                return """CAST(NULL AS STRING) AS clone_vcml_id
      , NULL AS clone_vcml_brnd_unt_cost_amt
      , NULL AS clone_vcml_gnrc_unt_cost_amt
      , CAST(NULL AS DATE) AS clone_vcml_mac_eff_dt
      , CAST(NULL AS DATE) AS clone_vcml_mac_exprn_dt"""

        def _floor_amt_cols():
            """
            Determines the floor and cap amount columns based on the product, process type, and bounds flag.
            If Bounds are applied, the floor and cap amounts are adjusted based on the bounds logic. Otherwise, the original floor and cap amounts from VCML are used.
            The use_floors = False will be handled during the pricing strategy implementation by ignoring the floor_amt and cap_amt columns in the calculations.
            """
            if not use_bounds:
                floor_amt_cols = f"""pr.floor_amt AS floor_amt
      , 'Floor' AS floor_amt_category
      , pr.cap_amt AS cap_amt
      , 'Cap' AS cap_amt_category
      , pr.rec_effective_date AS floor_eff_dt
      , pr.rec_expiration_date AS floor_exprn_dt"""
            else:
                floor_amt_cols = f"""CASE
          WHEN mac.mac_ndc_pkg_cd <> '**' THEN pr.floor_amt
          ELSE
            ( CASE
                WHEN bounds.lower_bound IS NOT NULL AND pr.floor_amt IS NOT NULL THEN
                  GREATEST(bounds.lower_bound, pr.floor_amt)
                WHEN bounds.lower_bound IS NULL AND pr.floor_amt IS NOT NULL THEN pr.floor_amt
                WHEN pr.floor_amt IS NULL AND bounds.lower_bound IS NOT NULL THEN bounds.lower_bound
                ELSE NULL
              END )
        END AS floor_amt
      , CASE
          WHEN mac.mac_ndc_pkg_cd <> '**' AND pr.floor_amt IS NOT NULL THEN 'Floor'
          ELSE
            ( CASE
                WHEN bounds.lower_bound IS NOT NULL AND pr.floor_amt IS NOT NULL THEN
                  ( CASE WHEN bounds.lower_bound > pr.floor_amt THEN 'Lower Bound'
                    ELSE 'Floor' END )
                WHEN bounds.lower_bound IS NULL AND pr.floor_amt IS NOT NULL THEN 'Floor'
                WHEN pr.floor_amt IS NULL AND bounds.lower_bound IS NOT NULL THEN 'Lower Bound'
                ELSE CAST(NULL AS STRING)
              END )
        END AS floor_amt_category
      , CASE
          WHEN mac.mac_ndc_pkg_cd <> '**' THEN pr.cap_amt
          ELSE
            ( CASE
                WHEN bounds.upper_bound IS NOT NULL AND pr.cap_amt IS NOT NULL THEN
                  LEAST(bounds.upper_bound, pr.cap_amt)
                WHEN bounds.upper_bound IS NULL AND pr.cap_amt IS NOT NULL THEN pr.cap_amt
                WHEN pr.cap_amt IS NULL AND bounds.upper_bound IS NOT NULL THEN bounds.upper_bound
                ELSE NULL
              END )
          END AS cap_amt
      , CASE
          WHEN mac.mac_ndc_pkg_cd <> '**' AND pr.cap_amt IS NOT NULL THEN 'Cap'
          ELSE
            ( CASE
                WHEN bounds.upper_bound IS NOT NULL AND pr.cap_amt IS NOT NULL THEN
                  ( CASE WHEN bounds.upper_bound < pr.cap_amt THEN 'Upper Bound'
                    ELSE 'Cap' END )
                WHEN bounds.upper_bound IS NULL AND pr.cap_amt IS NOT NULL THEN 'Cap'
                WHEN pr.cap_amt IS NULL AND bounds.upper_bound IS NOT NULL THEN 'Upper Bound'
                ELSE CAST(NULL AS STRING)
              END )
        END AS cap_amt_category
      , CASE
          WHEN mac.mac_ndc_pkg_cd <> '**' THEN pr.rec_effective_date
          ELSE
            ( CASE
                WHEN bounds.lower_bound IS NOT NULL AND pr.floor_amt IS NOT NULL THEN
                  ( CASE WHEN bounds.lower_bound > pr.floor_amt THEN CURRENT_DATE
                    ELSE pr.rec_effective_date END )
                WHEN bounds.lower_bound IS NULL AND pr.floor_amt IS NOT NULL THEN pr.rec_effective_date
                WHEN pr.floor_amt IS NULL AND bounds.lower_bound IS NOT NULL THEN CURRENT_DATE
                ELSE CAST(NULL AS DATE)
              END )
        END AS floor_eff_dt
      , CASE
          WHEN bounds.upper_bound IS NULL AND pr.floor_amt IS NULL THEN CAST(NULL AS DATE)
          ELSE pr.rec_expiration_date
        END AS floor_exprn_dt"""

            return floor_amt_cols

        def _override_amt_cols():
            """
            Determines the override amount columns based on the product, process type, and bounds flag.
            The use_overrides = False will be handled during the pricing strategy implementation by ignoring the override amount columns in the calculations.
            """
            if product == "ger":
                override_amt_cols = """NULL AS brnd_price_ovrd_amt
      , ovd.gnrc_price_ovrd_amt AS gnrc_price_ovrd_amt
      , ovd.price_ovrd_eff_dt AS price_ovrd_eff_dt
      , ovd.price_ovrd_exprn_dt AS price_ovrd_exprn_dt"""
            else:
                override_amt_cols = """ovd.brnd_price_ovrd_amt AS brnd_price_ovrd_amt
      , ovd.gnrc_price_ovrd_amt AS gnrc_price_ovrd_amt
      , ovd.price_ovrd_eff_dt AS price_ovrd_eff_dt
      , ovd.price_ovrd_exprn_dt AS price_ovrd_exprn_dt"""

            return override_amt_cols

        def _calc_amt_cols():
            """
            Determines the calculated amount columns based on the product, process type, sub_process, and cloning flag.
             - For algo/adhoc processes, the calculated amounts are derived from the source or reference data based on availability, with a fallback to VCML amounts. The category indicates whether the amount is from VCML or the specific algo/adhoc sub-process.
             - For imp_model/tru_mac processes, the calculation logic varies based on the sub_process and cloning flag. For example, in type2 with cloning, it uses the cloned VCML amounts if available; otherwise, it falls back to the original VCML amounts. In type3 with cloning, it prioritizes the maintenance amounts for cloned records and falls back to cloned VCML amounts if maintenance amounts are not available. The category indicates whether the amount is from VCML, maintenance (for cloned records), or the specific sub-process.
             - For other processes or products, placeholders are provided where specific logic can be implemented as needed.
             - The use_floors = False and use_overrides = False flags will be handled during the pricing strategy implementation by ignoring the respective columns in the calculations.
            """
            brnd_amt = f"mac.brnd_unt_cost_amt * {_scale_factor()}"
            gnrc_amt = f"mac.gnrc_unt_cost_amt * {_scale_factor()}"
            tru_brnd_amt = f"""CASE 
          WHEN mac.mac_ndc_pkg_cd <> '**' AND mac.brnd_unt_cost_amt = 0.00000 THEN 0.00000 
          ELSE COALESCE(pcd.pcd_amt_brnd, dp.brnd_nwa_price, {brnd_amt}) 
        END"""
            tru_brnd_category = f"""CASE 
          WHEN mac.mac_ndc_pkg_cd <> '**' AND mac.brnd_unt_cost_amt = 0.00000 THEN 'Base'
          ELSE COALESCE(pcd.pcd_brnd_category, dp.brnd_nwa_price_type, 'Base')
        END"""
            tru_gnrc_amt = f"""CASE 
          WHEN mac.mac_ndc_pkg_cd <> '**' AND mac.gnrc_unt_cost_amt = 0.00000 THEN 0.00000 
          ELSE COALESCE(pcd.pcd_amt_gnrc, dp.gnrc_nwa_price, {gnrc_amt}) 
        END"""
            tru_gnrc_category = f"""CASE 
          WHEN mac.mac_ndc_pkg_cd <> '**' AND mac.gnrc_unt_cost_amt = 0.00000 THEN 'Base'
          ELSE COALESCE(pcd.pcd_gnrc_category, dp.gnrc_nwa_price_type, 'Base')
        END"""

            if process_type in ["algo", "adhoc"]:
                if sub_process not in ['sf', 'cp']:
                    if product in ["truecost", "ucl", "all"]:
                        brnd_calc_amt = f"COALESCE(src.brnd_macprc, vcml_price.brnd_unt_cost_amt)"
                        gnrc_calc_amt = f"COALESCE(src.gnrc_macprc, vcml_price.gnrc_unt_cost_amt)"
                        brnd_calc_category = f"CASE WHEN src.brnd_macprc IS NULL THEN 'VCML' ELSE '{sub_process.upper()}' END"
                        gnrc_calc_category = f"CASE WHEN src.gnrc_macprc IS NULL THEN 'VCML' ELSE '{sub_process.upper()}' END"
                    elif product == "ger":
                        brnd_calc_amt = "NULL"
                        gnrc_calc_amt = "src.gnrc_macprc"
                        brnd_calc_category = "CAST(NULL AS STRING)"
                        gnrc_calc_category = f"'{sub_process.upper()}'"
                    else:
                        brnd_calc_amt = "-- Logic for algo/adhoc with other products - Placeholder"
                        gnrc_calc_amt = "-- Logic for algo/adhoc with other products - Placeholder"
                        brnd_calc_category = "-- Logic for algo/adhoc with other products - Placeholder"
                        gnrc_calc_category = "-- Logic for algo/adhoc with other products - Placeholder"
                else:
                    if product in ["all", "ucl"]:
                        brnd_calc_amt = brnd_amt
                        gnrc_calc_amt = gnrc_amt
                        brnd_calc_category = f"'{sub_process.upper()}'"
                        gnrc_calc_category = f"'{sub_process.upper()}'"
                    elif product == "ger":
                        brnd_calc_amt = "NULL"
                        gnrc_calc_amt = gnrc_amt
                        brnd_calc_category = "CAST(NULL AS STRING)"
                        gnrc_calc_category = f"'{sub_process.upper()}'"
                    else:
                        brnd_calc_amt = "-- Logic for algo/adhoc with other products for sf/cp - Placeholder"
                        gnrc_calc_amt = "-- Logic for algo/adhoc with other products for sf/cp - Placeholder"
                        brnd_calc_category = "-- Logic for algo/adhoc with other products for sf/cp - Placeholder"
                        gnrc_calc_category = "-- Logic for algo/adhoc with other products for sf/cp - Placeholder"
            else:
                if cloning:
                    brnd_calc_amt = "NULL" if product == "ger" else "COALESCE(mac_maint.brnd_unt_cost_amt, clone_vcml.brnd_unt_cost_amt)"
                    gnrc_calc_amt = "COALESCE(mac_maint.gnrc_unt_cost_amt, clone_vcml.gnrc_unt_cost_amt)"
                    brnd_calc_category = "CAST(NULL AS STRING)" if product == "ger" else"""CASE
          WHEN mac_maint.brnd_unt_cost_amt IS NULL AND clone_vcml.brnd_unt_cost_amt IS NULL THEN CAST(NULL AS STRING)
          WHEN mac_maint.brnd_unt_cost_amt IS NOT NULL THEN 'MAC_Maint'
            ELSE 'Clone'
        END"""
                    gnrc_calc_category = """CASE 
          WHEN mac_maint.gnrc_unt_cost_amt IS NULL AND clone_vcml.gnrc_unt_cost_amt IS NULL THEN CAST(NULL AS STRING)
          WHEN mac_maint.gnrc_unt_cost_amt IS NOT NULL THEN 'MAC_Maint'
            ELSE 'Clone'
        END"""
                else:
                    if sub_process == "maint":
                        brnd_calc_amt = f"""CASE
          WHEN {_mac_prefix()} = 'MAC' THEN NULL
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Brand Price Change', 'Drug Add') THEN
            ( CASE
                WHEN {_mac_prefix()} = 'TRU' THEN
                  ( {tru_brnd_amt} )
                ELSE {brnd_amt}
              END )
          ELSE COALESCE(vcml_price.brnd_unt_cost_amt, {brnd_amt})
        END"""
                        gnrc_calc_amt = f"""CASE
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Generic Price Change', 'Drug Add') THEN
            ( CASE
                WHEN {_product_col()} = 'TRUECOST' THEN
                  ( {tru_gnrc_amt} )
                ELSE {gnrc_amt}
              END )
          ELSE COALESCE(vcml_price.gnrc_unt_cost_amt, {gnrc_amt})
        END"""
                        brnd_calc_category = f"""CASE
          WHEN {_mac_prefix()} = 'MAC' THEN CAST(NULL AS STRING)
          WHEN {_mac_prefix()} = 'TRU' THEN
            ( {tru_brnd_category} )
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Brand Price Change', 'Drug Add') THEN 'Base'
          WHEN vcml_price.brnd_unt_cost_amt IS NULL THEN 'Base'
          ELSE 'VCML'
        END"""
                        gnrc_calc_category = f"""CASE
          WHEN {_product_col()} = 'TRUECOST' THEN
            ( {tru_gnrc_category} )
          WHEN mac.chg_desc IN ('Brand & Generic Price Change', 'Generic Price Change', 'Drug Add') THEN 'Base'
          WHEN vcml_price.gnrc_unt_cost_amt IS NULL THEN 'Base'
          ELSE 'VCML'
        END"""
                    elif product == "ger":
                        brnd_calc_amt = "NULL"
                        gnrc_calc_amt = f"COALESCE(sfs.final_price, {gnrc_amt})" if sub_process == "type3" else gnrc_amt
                        brnd_calc_category = "CAST(NULL AS STRING)"
                        gnrc_calc_category = f"CASE WHEN sfs.final_price IS NOT NULL THEN 'SFS' ELSE 'Base' END" if sub_process == "type3" else "'Base'"
                    elif product == "truecost":
                        brnd_calc_amt = tru_brnd_amt
                        gnrc_calc_amt = tru_gnrc_amt
                        brnd_calc_category = tru_brnd_category
                        gnrc_calc_category = tru_gnrc_category
                    elif product == "ucl":
                        brnd_calc_amt = brnd_amt
                        gnrc_calc_amt = gnrc_amt
                        brnd_calc_category = "'Base'"
                        gnrc_calc_category = "'Base'"
                    else:
                        brnd_calc_amt = f"""CASE
          WHEN {_mac_prefix()} = 'TRU' THEN
            ( {tru_brnd_amt} )
          WHEN {_mac_prefix()} = 'UCL' THEN {brnd_amt}
          ELSE NULL
        END"""
                        gnrc_calc_amt = f"""CASE
          WHEN {_product_col()} = 'TRUECOST' THEN
            ( {tru_gnrc_amt} )
          ELSE {"COALESCE(sfs.final_price, " + gnrc_amt + ")" if sub_process == "type3" else gnrc_amt}
        END"""
                        brnd_calc_category = f"""CASE
          WHEN {_mac_prefix()} = 'TRU' THEN
            ( {tru_brnd_category} )
          WHEN {_mac_prefix()} = 'UCL' THEN 'Base'
          ELSE NULL
        END"""
                        gnrc_calc_category = "'Base'" if product == "ger" else f"""CASE
          WHEN {_product_col()} = 'TRUECOST' THEN
            ( {tru_gnrc_category} )
          ELSE {"(CASE WHEN sfs.final_price IS NOT NULL THEN 'SFS' ELSE 'Base' END)" if sub_process == "type3" else "'Base'"}
        END"""

            # Calculate Amount Columns with rounding and category assignment
            return f"""SAFE_CAST(ROUND({brnd_calc_amt}, 4) AS NUMERIC) AS brnd_calc_amt
      , SAFE_CAST(ROUND({gnrc_calc_amt}, 4) AS NUMERIC) AS gnrc_calc_amt
      , {brnd_calc_category} AS brnd_calc_category
      , {gnrc_calc_category} AS gnrc_calc_category"""

        def _calc_deact_cols():
            """
            Determines the columns for deactivation calculations based on the product and process type.
             - For imp_model and tru_mac processes, if the product is "all", "truecost", or "ucl", the deactivation columns are derived from the VCML price columns with appropriate aliases. For other products, the deactivation columns are set to NULL or default values.
            """
            if process_type in ["imp_model", "tru_mac"]:
                if product in ["all", "truecost", "ucl"]:
                    return f"""vcml_price.brnd_unt_cost_amt AS brnd_calc_amt
      , vcml_price.gnrc_unt_cost_amt AS gnrc_calc_amt
      , 'VCML' AS brnd_calc_category
      , 'VCML' AS gnrc_calc_category"""
                else:
                    return f"""NULL AS brnd_calc_amt
      , vcml_price.gnrc_unt_cost_amt AS gnrc_calc_amt
      , CAST(NULL AS STRING) AS brnd_calc_category
      , 'VCML' AS gnrc_calc_category"""
            else:
                return f"""-- Deactivation logic for other process types - Placeholder
      NULL AS brnd_calc_amt
      , NULL AS gnrc_calc_amt
      , CAST(NULL AS STRING) AS brnd_calc_category
      , CAST(NULL AS STRING) AS gnrc_calc_category"""


        def _final_calc_amt_cols():
            """
            Determines the final calculated amount columns that will be used for pricing decisions, incorporating overrides and floor/cap adjustments based on the respective flags.
             - The logic for applying overrides and floor/cap adjustments is conditionally included based on the use_overrides and use_floors flags.
                    If overrides are enabled, the calculation checks for override amounts and uses them if present.
                    If floors/caps are enabled, the calculation checks for floor and cap amounts and applies them accordingly.
            """
            if use_overrides:
                brnd_ovrd = "WHEN calc.brnd_price_ovrd_amt IS NOT NULL THEN calc.brnd_price_ovrd_amt"
                gnrc_ovrd = "WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN calc.gnrc_price_ovrd_amt"
                brnd_ovrd_category = "WHEN calc.brnd_price_ovrd_amt IS NOT NULL THEN 'Override'"
                gnrc_ovrd_category = "WHEN calc.gnrc_price_ovrd_amt IS NOT NULL THEN 'Override'"
            else:
                brnd_ovrd = "-- Overrides not applied"
                gnrc_ovrd = "-- Overrides not applied"
                brnd_ovrd_category = "-- Overrides not applied"
                gnrc_ovrd_category = "-- Overrides not applied"
            
            if use_floors:
                brnd_floor_cap = """WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.brnd_calc_amt THEN calc.floor_amt
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.brnd_calc_amt THEN calc.cap_amt"""
                gnrc_floor_cap = """WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt"""
                brnd_floor_cap_category = """WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.brnd_calc_amt THEN calc.floor_amt_category
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.brnd_calc_amt THEN calc.cap_amt_category"""
                gnrc_floor_cap_category = """WHEN calc.floor_amt IS NOT NULL AND calc.floor_amt > calc.gnrc_calc_amt THEN calc.floor_amt_category
        WHEN calc.cap_amt IS NOT NULL AND calc.cap_amt < calc.gnrc_calc_amt THEN calc.cap_amt_category"""
            else:
                brnd_floor_cap = "-- Floors not applied"
                gnrc_floor_cap = "-- Floors not applied"
                brnd_floor_cap_category = "-- Floors not applied"
                gnrc_floor_cap_category = "-- Floors not applied"
            
            # Generic amount calculations:
            if cloning:
                gnrc_calc_amt = "calc.gnrc_calc_amt"
                gnrc_calc_category = "calc.gnrc_calc_category"
            else:
                gnrc_calc_amt = f"""CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 0.00000
        {gnrc_ovrd}
        {gnrc_floor_cap}
        ELSE calc.gnrc_calc_amt
      END"""
                gnrc_calc_category = f"""CASE
        WHEN calc.gnrc_calc_amt = 0.00000 THEN 'Base'
        {gnrc_ovrd_category}
        {gnrc_floor_cap_category}
        ELSE calc.gnrc_calc_category
      END"""
            
            # Brand amount calculations:
            if cloning:
                brnd_calc_amt = "calc.brnd_calc_amt"
                brnd_calc_category = "calc.brnd_calc_category"
            elif product == "ger":
                brnd_calc_amt = "NULL"
                brnd_calc_category = "CAST(NULL AS STRING)"
            elif product in ["truecost", "ucl"]:
                brnd_calc_amt = f"""CASE
        WHEN calc.brnd_calc_amt = 0.00000 THEN 0.00000
        {brnd_ovrd}
        {brnd_floor_cap}
        ELSE calc.brnd_calc_amt
      END"""
                brnd_calc_category = f"""CASE
        WHEN calc.brnd_calc_amt = 0.00000 THEN 'Base'
        {brnd_ovrd_category}
        {brnd_floor_cap_category}
        ELSE calc.brnd_calc_category
      END"""
            else:
                # Product = "all" - Dynamic logic based on mac_prefix similar to _calc_amt_cols
                brnd_calc_amt = f"""CASE
        WHEN calc.brnd_calc_amt IS NULL THEN NULL       -- MAC vcmls will have NULL brand amounts
        WHEN calc.brnd_calc_amt = 0.00000 THEN 0.00000
        {brnd_ovrd}
        {brnd_floor_cap}
        ELSE calc.brnd_calc_amt
      END"""
                brnd_calc_category = f"""CASE
        WHEN calc.brnd_calc_amt IS NULL THEN NULL       -- MAC vcmls will have NULL brand amounts
        WHEN calc.brnd_calc_amt = 0.00000 THEN 'Base'
        {brnd_ovrd_category}
        {brnd_floor_cap_category}
        ELSE calc.brnd_calc_category
      END"""

            return f"""{brnd_calc_amt} AS brnd_unt_cost_amt
    , {gnrc_calc_amt} AS gnrc_unt_cost_amt
    , {brnd_calc_category} AS brnd_price_category
    , {gnrc_calc_category} AS gnrc_price_category"""

        def _calc_dates():
            """
            Determines the effective and expiration date columns for pricing calculations.
            """
            if sub_process == "maint":
                return f"""CASE
          WHEN mac.chg_desc = 'Drug Term' THEN vcml_price.mac_eff_dt
          WHEN mac.src_add_dt < Current_Date - 1 THEN Current_Date + 1
          WHEN mac.chg_desc = 'Drug Add' THEN mac.mac_eff_dt
          ELSE COALESCE(mac.mac_eff_dt + 2, Current_Date + 2)
        END AS calc_eff_dt
      , CASE
          WHEN mac.chg_desc = 'Drug Term' THEN
            ( CASE
                WHEN mac.mac_exprn_dt + 2 < Current_Date THEN Current_Date + 1
                ELSE mac.mac_exprn_dt + 2
              END )
          ELSE mac.mac_exprn_dt
        END AS calc_exprn_dt"""
            elif process_type in ["imp_model", "tru_mac"]:
                if sub_process == "type3":
                    if cloning:
                        return """clone_vcml.mac_eff_dt AS calc_eff_dt
      , clone_vcml.mac_exprn_dt AS calc_exprn_dt"""
                    else:
                        return """mac.mac_eff_dt AS calc_eff_dt
      , mac.mac_exprn_dt AS calc_exprn_dt"""
                else:
                    if cloning:
                        return """CASE
          WHEN clone_vcml.mac_eff_dt > Current_Date THEN clone_vcml.mac_eff_dt
          WHEN mac.mac_eff_dt > Current_Date THEN mac.mac_eff_dt + 2
          ELSE Current_Date + 2
        END AS calc_eff_dt
      , clone_vcml.mac_exprn_dt AS calc_exprn_dt"""
                    else:
                        return """CASE WHEN vcml_price.mac_eff_dt > Current_Date THEN vcml_price.mac_eff_dt
        WHEN mac.mac_eff_dt > Current_Date THEN mac.mac_eff_dt + 2
          ELSE Current_Date + 2
        END AS calc_eff_dt
      , mac.mac_exprn_dt AS calc_exprn_dt"""
            elif process_type in ["algo", "adhoc"]:
                return """CASE WHEN vcml_price.mac_eff_dt > Current_Date THEN vcml_price.mac_eff_dt
          ELSE Current_Date + 2
        END AS calc_eff_dt
      , vcml_price.mac_exprn_dt AS calc_exprn_dt"""
            
        def _calc_deact_dates():
            """
            Determines the deactivation date columns for pricing calculations.
            """
            if process_type in ["imp_model", "tru_mac"]:
                if sub_process in ["type1", "type6"]:
                    return f"""vcml_price.mac_eff_dt AS calc_eff_dt
      , CASE
          WHEN vcml_price.mac_eff_dt > Current_Date + 2 THEN vcml_price.mac_eff_dt - 1
          ELSE Current_Date + 1
        END AS calc_exprn_dt"""
                elif sub_process == "type3":
                    return f"""vcml_price.mac_eff_dt AS calc_eff_dt
      , vcml_price.mac_eff_dt - 1 AS calc_exprn_dt"""
                
        def _final_calc_dates():
            """
            Determines the final calculation dates for pricing calculations.
            """
            # For maintenance, the effective date does not follow MPF logic
            # For other sub_processes, the effective date follows MPF logic where if there is a price increase, the effective date is the later of the calculated effective date and the Medicare.gov display start date (if available). If there is no price increase, the effective date is the earlier of the calculated effective date and the Medicare.gov display start date (if available).
            if sub_process == "maint":
                final_eff_dt = """CASE
      WHEN ((brnd_unt_cost_amt > vcml_brnd_unt_cost_amt) OR (gnrc_unt_cost_amt > vcml_gnrc_unt_cost_amt))
        THEN COALESCE(custom_date.inc_eff_dt, temp.calc_eff_dt)
      ELSE COALESCE(custom_date.dec_eff_dt, temp.calc_eff_dt)
    END"""
            else:
                final_eff_dt = """CASE
      WHEN medd.customer_id IS NOT NULL AND temp.vcml_gnrc_unt_cost_amt IS NOT NULL
        AND ((temp.brnd_unt_cost_amt > temp.vcml_brnd_unt_cost_amt) OR (temp.gnrc_unt_cost_amt > temp.vcml_gnrc_unt_cost_amt))
        AND medd.medicare_gov_display_start >= CURRENT_DATE() + 1
        AND medd.medicare_gov_display_start <> '2039-12-31' 
        THEN COALESCE(custom_date.inc_eff_dt, medd.medicare_gov_display_start)
      WHEN medd.customer_id IS NULL 
        AND ((brnd_unt_cost_amt > vcml_brnd_unt_cost_amt) OR (gnrc_unt_cost_amt > vcml_gnrc_unt_cost_amt)) 
        THEN COALESCE(custom_date.inc_eff_dt, temp.calc_eff_dt)
      ELSE COALESCE(custom_date.dec_eff_dt, temp.calc_eff_dt)
    END"""
                
            # Expiration date calculation:
            if (sub_process == "maint") or (process_type in ["imp_model", "tru_mac"] and cloning):
                final_exprn_dt = "COALESCE(temp.calc_exprn_dt, temp.base_mac_exprn_dt)"
            else:
                final_exprn_dt = "COALESCE(temp.base_mac_exprn_dt, temp.vcml_mac_exprn_dt)"

            return f"""{final_eff_dt} AS final_mac_eff_dt
  , {final_exprn_dt} AS final_mac_exprn_dt"""

        def _change_percent_cols():
            """
            Determines the change percent columns for pricing calculations.
                - Calculation is based on the existing VCML prices and the newly calculated prices.
            """
            if product == "ger":
                brnd_chg_pct = "NULL"
            elif product in ["truecost", "ucl"]:
                brnd_chg_pct = f"""CASE
      WHEN COALESCE(temp.vcml_brnd_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
      ELSE ((temp.brnd_unt_cost_amt - temp.vcml_brnd_unt_cost_amt) / temp.vcml_brnd_unt_cost_amt) * 100
    END"""
            else:
                brnd_chg_pct = """CASE
      WHEN temp.mac_prefix IN ('TRU', 'UCL') THEN
        ( CASE
            WHEN COALESCE(temp.vcml_brnd_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
            ELSE ((temp.brnd_unt_cost_amt - temp.vcml_brnd_unt_cost_amt) / temp.vcml_brnd_unt_cost_amt) * 100
          END )
      ELSE NULL
    END"""

            gnrc_chg_pct = f"""CASE
      WHEN COALESCE(temp.vcml_gnrc_unt_cost_amt, 0.00000) = 0.00000 THEN 0.00000
      ELSE ((temp.gnrc_unt_cost_amt - temp.vcml_gnrc_unt_cost_amt) / temp.vcml_gnrc_unt_cost_amt) * 100
    END"""

            return f"""{brnd_chg_pct} AS brnd_change_percent
  , {gnrc_chg_pct} AS gnrc_change_percent"""

        def _pricing_ins_sel_cols():
            """
            Determines the pricing insert select columns for INSERT statements.
            Standard column list used across multiple pricing operations.
            """
            return """customer_id, chnl_ind, base_mac_list_id, scale_factor, mac_list_id, mac_gpi_cd, mac_gppc_cd, mac_ndc_lblr_id,
  mac_ndc_prod_cd, mac_ndc_pkg_cd, drug_id, base_brnd_unt_cost_amt, base_gnrc_unt_cost_amt, base_mac_eff_dt, base_mac_exprn_dt,
  vcml_brnd_unt_cost_amt, vcml_gnrc_unt_cost_amt, vcml_mac_eff_dt, vcml_mac_exprn_dt, clone_vcml_id, clone_vcml_brnd_unt_cost_amt,
  clone_vcml_gnrc_unt_cost_amt, clone_vcml_mac_eff_dt, clone_vcml_mac_exprn_dt, floor_amt, cap_amt, floor_eff_dt, floor_exprn_dt,
  brnd_price_ovrd_amt, gnrc_price_ovrd_amt, price_ovrd_eff_dt, price_ovrd_exprn_dt, brnd_calc_amt, gnrc_calc_amt, mac_apeal_cd,
  brnd_unt_cost_amt, gnrc_unt_cost_amt, brnd_price_category, gnrc_price_category, brnd_change_percent, gnrc_change_percent,
  final_mac_eff_dt, final_mac_exprn_dt, medd_client_indicator, pricing_sent_flag, run_id, client_segment, product_name, process_gid,
  process_name, process_ts, created_text_file_name, comments, mac_prefix"""

        def _mac_apeal_cd():
            """
            Determines the MAC appeal code for pricing calculations.
            """
            if product == "all" or (product in ["truecost", "ucl"] and process_type != "tru_mac"):
                return "mac.mac_apeal_cd AS mac_apeal_cd"
            elif product == "ger" or process_type == "tru_mac":
                return "'Y' AS mac_apeal_cd"
            else:
                return "-- Check the Logic for mac_apeal_cd"
        
        def _pricing_sent_flag():
            """
            If Algo provided Scale Factor is greater than 25% then set pricing_sent_flag to 'P' else 'Y'.
            This enables the team to get approval for the prices where there is a significant change in the price due to scale factor impact before sending it to downstream systems.
            """
            if sub_process in ['cp', 'sf']:
                return f"CASE WHEN src.excluded_status = 'New Scale Factor >25%' THEN 'P' ELSE 'Y' END"
            elif sub_process in ['type2']:
                return f"CASE WHEN (src.scale_factor_new - ref.scale_factor) / ref.scale_factor * 100 > 25 THEN 'P' ELSE 'Y' END"
            else:
                return "'Y'"
            
        def _comments():
            """
            Determines the comments for pricing calculations.
            """
            if process_type in ["imp_model", "tru_mac"]:
                if sub_process == "maint":
                    return "CONCAT('Maintenance Type - ', mac.chg_desc)"
                else:
                    return "src.comments"
            else:
                return "CAST(NULL AS STRING)"   # Placeholder for comments in algo/adhoc processes, can be enhanced based on specific requirements for those processes.

        def _clone_vcml_join():
            """
            Join condition used to get the cloned VCML prices for records that are cloned.
            This join will only be applicable for IMP_MODEL process type with type2 and type3 sub_processes when cloning is True.
            For other process types or when cloning is False, this will return an empty string.
            """
            if cloning:
                return f"""INNER JOIN
        `{{GMS ENRV CURRENT PRICING}}` clone_vcml
      ON
        clone_vcml.mac_list_id = src.clone_vcml
        AND clone_vcml.mac_gpi_cd = mac.mac_gpi_cd
        AND clone_vcml.mac_gppc_cd = mac.mac_gppc_cd
        AND clone_vcml.drug_id = mac.drug_id
        AND clone_vcml.mac_exprn_dt > Current_Date
        AND clone_vcml.curr_ind = 'Y'
        AND clone_vcml.valid_gppc = 'Y'
        AND clone_vcml.{_stus_cd()} = 'A'
      LEFT JOIN
        `{{GMS ENR PRICING MAC MAINT}}` mac_maint
      ON
        mac_maint.mac_list_id = src.clone_vcml
        AND mac_maint.mac_gpi_cd = mac.mac_gpi_cd
        AND mac_maint.mac_gppc_cd = mac.mac_gppc_cd
        AND mac_maint.drug_id = mac.drug_id
        AND mac_maint.pricing_sent_flag = 'Y'
        AND CAST(mac_maint.process_ts AS DATE) = CURRENT_DATE"""
            else:
                return ""
        
        def _base_pricing_join_conditions():
            """
            As part of the LP Algo and GPI_NDC processes where the prices are set at GPI/NDC level, the additional join is required to identify the correct Base MAC pricing.
            """
            if process_type in ["algo", "adhoc"] and sub_process not in ['sf', 'cp']:
                return """AND mac.mac_gpi_cd = src.mac_gpi_cd
        AND mac.mac_gppc_cd = src.mac_gppc_cd
        AND mac.drug_id = src.drug_id"""
            else:
                return ""

        def _custom_date_join():
            """
            Join condition used to determine the custom date for the pricing records based on the transaction type or run_id depending on the process type.
            """
            if process_type in ["imp_model", "tru_mac"]:
                return "AND custom_date.transaction_type_cd = temp.transaction_type_cd"
            else:
                return "AND custom_date.run_id = temp.run_id"

        def _override_join():
            """
            Join condition used to apply override pricing if overrides are enabled for the process.
            """
            if not use_overrides:
                return "-- Overrides turned off for this process"
            else:
                return f"""LEFT JOIN
      `{{GMS ENRV OVERRIDE PRICING}}` ovd
    ON
      ovd.vcml_id = {_vcml_id()}
      AND ovd.mac_gpi_cd = mac.mac_gpi_cd
      AND ovd.mac_gppc_cd = mac.mac_gppc_cd
      AND ovd.drug_id = mac.drug_id
      AND CURRENT_DATE BETWEEN ovd.price_ovrd_eff_dt AND ovd.price_ovrd_exprn_dt"""

        def _floor_join():
            """
            Join condition used to apply floor pricing if floors are enabled for the process.
            """
            if use_bounds:
                bounds_join = f"""LEFT JOIN
      `{{GMS ENRV BOUNDS PRICING}}` bounds
    ON
      bounds.mac_list_id = {_vcml_id()}
      AND bounds.mac_gpi_cd = mac.mac_gpi_cd
      AND bounds.run_id = src.run_id"""
            else:
                bounds_join = ""
            
            if not use_floors:
                return "-- Floors turned off for this process"
            else:
                return f"""LEFT JOIN
      `{{GMS ENRV FLOOR PRICING}}` pr
    ON
      pr.vcml_id = {_vcml_id()}
      AND pr.mac_gpi_cd = mac.mac_gpi_cd
      AND pr.mac_gppc_cd = mac.mac_gppc_cd
      AND pr.drug_id = mac.drug_id
      AND pr.rec_curr_ind = 'Y'
      AND pr.rec_expiration_date = '2039-12-31'
      AND pr.floor_amt <> 0.00000
      AND CURRENT_DATE BETWEEN pr.rec_effective_date AND pr.rec_expiration_date
    {bounds_join}"""
            

        def _truecost_drug_pricing_join():
            """
            Join condition used to get the TrueCost drug pricing from PCD and NWA tables for IMP_MODEL processes
            """
            if process_type in ["imp_model", "tru_mac"] and product in ["all", "truecost"] and not cloning:
                return f"""LEFT JOIN
      `{{GMS ENRV DRUG PCD PRICING}}` pcd
    ON
      pcd.customer_id = {_customer_id()}
      AND pcd.gpi = mac.mac_gpi_cd

    LEFT JOIN
      `{{GMS ENRV DRUG NWA PRICING}}` dp
    ON
      dp.gpi_cd = mac.mac_gpi_cd
      AND dp.drug_id = mac.drug_id"""
            else:
                return ""
        
        def _process_gid_join():
            """
            Join condition used to identify the Process GID for the current pricing run based on the process type and sub-process. This is required to link the pricing records to the specific process run for audit and tracking purposes.
            """
            process_status = 'success' if sub_process.lower() == 'lp_cmps' else 'active'
            return f"""INNER JOIN
      `{{GMS ENR PROCESS ID}}` prcs
    ON
      prcs.client_segment = '{client_segment.title()}'
      AND prcs.product = '{product.upper()}'
      AND prcs.process_name = '{_process_name()}'
      AND prcs.process_status = '{process_status}'
      AND DATE(prcs.process_ts) = CURRENT_DATE"""
        
        def _cnp_client_run_specific_info_join():
            """
            Join condition used to get the CNP client run specific information for LP_PSOT and LP_CMPS sub-processes.
            """
            if sub_process in ["lp_psot", "lp_cmps"]:
                return f"""INNER JOIN
  `{{GMS ENR LP CNP CLIENT RUN SPECIFIC INFO}}` cnp
ON
  rs.run_id = cnp.run_id"""
            else:
                return ""
            
        def _audit_table_source():
            """
            Determines the source table for audit purposes based on the process type and sub-process. For certain algo/adhoc sub-processes, the audit source is the QC table joined with the pricing table to capture both the QC and pricing details. For other processes, it defaults to the pricing table.
            """
            if process_type in ["adhoc", "algo"] and sub_process in ['lp_cust', 'lp_psot', 'lp_cmps', 'gpi_ndc']:
                return f"""`{{GMS ENR PRICING QC}}` qc
  LEFT JOIN
    `{_pricing_tbl_nm()}` prc
  ON
    prc.process_gid = qc.process_gid
    AND prc.run_id = qc.run_id
    AND prc.customer_id = qc.customer_id
    AND prc.mac_list_id = qc.mac_list_id
    AND prc.mac_gpi_cd = qc.mac_gpi_cd
    AND prc.mac_gppc_cd = qc.mac_gppc_cd
    AND prc.drug_id = qc.drug_id
    AND prc.pricing_sent_flag = 'Y'"""
            else:
                return f"`{_pricing_tbl_nm()}` prc"
            
        def _approved_table_join():
            """
            Join condition used to get the approved table information for adhoc and algo processes with specific sub-processes.
            """
            if process_type in ["adhoc", "algo"] and sub_process in ['lp_cust', 'lp_psot', 'lp_cmps', 'gpi_ndc']:
                return f"""LEFT JOIN (
    SELECT
      customer_id
      , run_id
      , process_gid
      , mac_list_id
      , count(1) as cnt_received
    FROM
      `{{GMS ENR APPROVED}}`
    GROUP BY ALL
  ) app
  ON
    app.customer_id = qc.customer_id
    AND app.run_id = qc.run_id
    AND app.process_gid = qc.process_gid
    AND app.mac_list_id = qc.mac_list_id"""
            else:
                return "-- Approved table join not applicable for this process type and sub-process"

        def _sfs_table_join():
            """ SFS Prices used only for Type 3 Sub process"""
            if product in ["all", "ger"] and sub_process == "type3" and not cloning:
                return f"""LEFT JOIN `{{GMS ENR SFS PRICING}}` sfs
    ON
      sfs.vcml_id = src.vcml_id
      AND sfs.mac_gpi_cd = mac.mac_gpi_cd
      AND sfs.mac_gppc_cd = mac.mac_gppc_cd
      AND sfs.drug_id = mac.drug_id"""
            else:
                return ""
            
        def _sql_query_header():
            """Generate SQL query header with metadata about the pricing run."""
            
            if process_type == "imp_model":
                return f"""
-- Client Segment: {client_segment.title()}; Product: {product.upper()}; Process: {_process_name().title()}; Transaction type: {_transaction_type_cd()};
-- Cloning: {cloning};
-- Using Overrides: {use_overrides}; Using Floors: {use_floors}; Using Bounds: {use_bounds}
"""
            else:
                return f"""
-- Client Segment: {client_segment.title()}; Product: {product.upper()}; Process: {_process_name().title()}; Sub-process: {sub_process.upper()};
-- Using Overrides: {use_overrides}; Using Floors: {use_floors}; Using Bounds: {use_bounds}
"""

        def _rec_user():
            """Generate record user string for audit trail based on process type and sub-process."""

            if process_type == "imp_model":
                if sub_process == 'type1':
                    return "ETL New Base Option 1 Worktable"
                elif sub_process == 'type2':
                    if cloning:
                        return "ETL New Scale Clone Option 2 Worktable"
                    else:
                        return "ETL New Scale Option 2 Worktable"
                elif sub_process == 'type3':
                    if cloning:
                        return "ETL New VCML Clone Option 3 Worktable"
                    else:
                        return "ETL New VCML Option 3 Worktable"
                elif sub_process == 'type4':
                    return "ETL VCML Deactivation Option 4 Worktable"
                elif sub_process == 'type5':
                    return "ETL New Product Option 5 Worktable"
                elif sub_process == 'type6':
                    return "ETL VCML Reactivation Option 6 Worktable"
            
            # Default for algo and other process types
            return f"ETL - {_process_name().upper()}"

        return {
            "process_name": _process_name(),
            "transaction_type_cd": _transaction_type_cd(),
            "src_tbl_nm": _src_tbl_nm(),
            "src_filter_conditions": _src_filter_conditions(),
            "basic_src_filter_conditions": _basic_src_filter_conditions(),
            "created_text_file_name_prefix": _created_text_file_name_prefix(),
            "created_text_file_name": _created_text_file_name(),
            "pricing_tbl_nm": _pricing_tbl_nm(),
            "pricing_qc_tbl_nm": _pricing_qc_tbl_nm(),
            "pricing_view_names": _pricing_view_names(),
            "customer_id": _customer_id(),
            "chnl_ind": _chnl_ind(),
            "scale_factor": _scale_factor(),
            "vcml_id": _vcml_id(),
            "base_mac_list_id": _base_mac_list_id(),
            "stus_cd": _stus_cd(),
            "run_id": _run_id(),
            "mac_prefix": _mac_prefix(),
            "client_segment_col": _client_segment_col(),
            "product_col": _product_col(),
            "product_name": _product_name(),
            "base_amt_cols": _base_amt_cols(),
            "vcml_amt_cols": _vcml_amt_cols(),
            "clone_vcml_cols": _clone_vcml_cols(),
            "floor_amt_cols": _floor_amt_cols(),
            "override_amt_cols": _override_amt_cols(),
            "calc_amt_cols": _calc_amt_cols(),
            "calc_deact_cols": _calc_deact_cols(),
            "final_calc_amt_cols": _final_calc_amt_cols(),
            "calc_dates": _calc_dates(),
            "calc_deact_dates": _calc_deact_dates(),
            "final_calc_dates": _final_calc_dates(),
            "change_percent_cols": _change_percent_cols(),
            "pricing_ins_sel_cols": _pricing_ins_sel_cols(),
            "mac_apeal_cd": _mac_apeal_cd(),
            "pricing_sent_flag": _pricing_sent_flag(),
            "comments": _comments(),
            "clone_vcml_join": _clone_vcml_join(),
            "base_pricing_join_conditions": _base_pricing_join_conditions(),
            "custom_date_join": _custom_date_join(),
            "override_join": _override_join(),
            "floor_join": _floor_join(),
            "truecost_drug_pricing_join": _truecost_drug_pricing_join(),
            "process_gid_join": _process_gid_join(),
            "cnp_client_run_specific_info_join": _cnp_client_run_specific_info_join(),
            "audit_table_source": _audit_table_source(),
            "approved_table_join": _approved_table_join(),
            "sfs_table_join": _sfs_table_join(),
            "sql_query_header": _sql_query_header(),
            "rec_user": _rec_user()
        }


    def load_parameters(
        self,
        client_segment: str,
        product: str,
        process_type: str,
        sub_process: str,
        cloning: bool = False,
        use_overrides: bool = True,
        use_floors: bool = True,
        use_bounds: bool = False,
        **kwargs
    ) -> PricingParameters:

        return PricingParameters(
            client_segment=client_segment,
            # client_segment_short=ClientSegmentShort.get_short_name(client_segment),
            client_segment_short=ClientSegmentShort[client_segment.upper()].value,
            product=product,
            process_type=process_type,
            sub_process=sub_process,
            cloning=cloning,
            use_overrides=use_overrides,
            use_floors=use_floors,
            use_bounds=use_bounds,
            **self._set_all_parameters(client_segment, product, process_type, sub_process, cloning, use_overrides, use_floors, use_bounds)
        )


# =============================================================================
# PRICING GENERATOR
# =============================================================================

class PricingGenerator:
    """
    Main interface for generating pricing queries.
    
    This class provides a clean API for:
    1. Loading parameters based on inputs
    2. Generating pricing queries
    3. Validating configurations
    
    Example:
        generator = PricingGenerator(
            client_segment="caremark",
            product="ger",
            process_type="imp_model",
            sub_process="type1"
        )
        
        # Access parameters
        print(generator.params.calc_cols)
        
        # Generate query
        query = generator.generate_pricing_query()
    """

    VALID_COMBINATIONS = {
        'all': {
            'all': {
                'core_data': ['override', 'floor', 'crosswalk', 'base_pricing'],
                'imp_model': ['type1', 'type2', 'type3', 'type4', 'type5', 'type6', 'maint'],
            }
        },
        'caremark': {
            'ger': {
                'imp_model': ['type1', 'type2', 'type3', 'type4', 'type6', 'maint'],
                'algo': ['lp_cmps', 'lp_psot', 'lp_cust', 'cp'],
                'adhoc': ['gpi_ndc', 'glob_maint']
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
                'imp_model': ['type1', 'type2', 'type3', 'type4', 'type5', 'type6', 'maint'],
                'algo': ['lp_psot', 'lp_cust', 'sf']
            }
        },
        'aetna': {
            'ger': {
                'algo': ['sf']
            }
        }
    }

    def __init__(
        self,
        client_segment: str,
        product: str,
        process_type: str,
        sub_process: str,
        cloning: bool = False,
        use_overrides: bool = True,
        use_floors: bool = True,
        use_bounds: bool = False,
        **kwargs
    ):
        """
        Initialize the pricing generator.
        
        Args:
            client_segment: Client Segment (caremark, carelon, aetna, all)
            product: Product type (ger, truecost, ucl, all)
            process_type: Process type (imp_model, algo, adhoc, tru_mac)
            sub_process: Sub-process (type1-6, lp_cmps, cp, sf, etc.)
            cloning: Enable VCML cloning
            use_overrides: Apply price overrides
            use_floors: Apply floor prices
            use_bounds: Apply bounds (requires use_floors=True)
            **kwargs: Additional parameters
        """
        self.client_segment = client_segment.lower()
        self.product = product.lower()
        self.process_type = process_type.lower()
        self.sub_process = sub_process.lower()
        self.cloning = cloning
        self.use_overrides = use_overrides
        self.use_floors = use_floors
        self.use_bounds = use_bounds
        self.kwargs = kwargs

        # Validate inputs
        self._validate_inputs()

        # Load parameters from engine
        self._loader = ParameterLoader()
        self._params: Optional[PricingParameters] = None

    def _validate_inputs(self) -> None:
        """Validate input combinations."""
        # Check Client Segment
        if self.client_segment not in self.VALID_COMBINATIONS:
            raise ValueError(
                f"Invalid Client Segment: {self.client_segment}. "
                f"Valid options: {list(self.VALID_COMBINATIONS.keys())}"
            )
        
        # Check Product
        client_segment_products = self.VALID_COMBINATIONS[self.client_segment]
        if self.product not in client_segment_products:
            raise ValueError(
                f"Invalid product '{self.product}' for Client Segment '{self.client_segment}'. "
                f"Valid options: {list(client_segment_products.keys())}"
            )
        
        # Check Process
        product_processes = client_segment_products[self.product]
        if self.process_type not in product_processes:
            raise ValueError(
                f"Invalid process '{self.process_type}' for {self.client_segment}/{self.product}. "
                f"Valid options: {list(product_processes.keys())}"
            )
        
        # Check Sub-process
        valid_sub_processes = product_processes[self.process_type]
        if self.sub_process not in valid_sub_processes:
            raise ValueError(
                f"Invalid sub-process '{self.sub_process}' for "
                f"{self.client_segment}/{self.product}/{self.process_type}. "
                f"Valid options: {valid_sub_processes}"
            )

    @property
    def params(self) -> PricingParameters:
        """Get or load pricing parameters."""
        if self._params is None:
            self._params = self._loader.load_parameters(
                client_segment=self.client_segment,
                product=self.product,
                process_type=self.process_type,
                sub_process=self.sub_process,
                cloning=self.cloning,
                use_overrides=self.use_overrides,
                use_floors=self.use_floors,
                use_bounds=self.use_bounds,
                **self.kwargs
            )
        return self._params
    
    def get_parameters(self) -> Dict[str, Any]:
        """Get all parameters as a dictionary."""
        return self.params.to_dict()
    
    def get_config_summary(self) -> str:
        """Get a summary of the current configuration."""
        transaction_type = f"Transaction:  {self.params.transaction_type_cd}" if self.process_type == 'imp_model' else ""
        
        return f"""
Pricing Generator Configuration
================================
Client Segment:          {self.client_segment.upper()} ({self.params.client_segment_short})
Product:      {self.product.upper()}
Process:      {self.process_type.upper()}
Sub-Process:  {self.sub_process.upper()}
{transaction_type}

Features:
  Cloning:       {self.cloning}
  Overrides:     {self.use_overrides}
  Floors:        {self.use_floors}
  Bounds:        {self.use_bounds}

Source:
  Table:         {self.params.src_tbl_nm}
    Filters:       {self.params.src_filter_conditions}

"""
    
    def preview_columns(self) -> Dict[str, str]:
        """Preview the column definitions that will be used."""
        return {
            'calc_amt_cols': self.params.calc_amt_cols or '(not set)',
            'final_calc_amt_cols': self.params.final_calc_amt_cols or '(not set)',
            'base_amt_cols': self.params.base_amt_cols or '(not set)',
            'vcml_amt_cols': self.params.vcml_amt_cols or '(not set)',
            'override_amt_cols': self.params.override_amt_cols or '(not set)',
            'floor_amt_cols': self.params.floor_amt_cols or '(not set)',
            'change_percent_cols': self.params.change_percent_cols or '(not set)',
            'mac_apeal_cd': self.params.mac_apeal_cd or '(not set)'
        }
    

    def get_table_and_view_names(self, table_name_suffix=None, project_name="anbc-dev", dataset_name="fdl_gdp_ae_ent_enr_dev"):
        """
        Return the fully-qualified pricing table name and the two RxClaim view names
        (MAC and non-MAC) derived from the standard naming convention.

        When table_name_suffix is None (the default), this delegates directly to
        params.pricing_tbl_nm and params.pricing_view_names — no naming logic is
        duplicated here.  Pass a custom table_name_suffix only when generating DDL
        for a specific suffix that differs from the loaded params (e.g. "lp_psot_clone").

        :param table_name_suffix: Optional override for the suffix part of the table
                                  name.  When None the params-derived name is used.
        :param project_name: GCP project.  Default "anbc-dev".
        :param dataset_name: BQ dataset for the pricing table.  Default
                             "fdl_gdp_ae_ent_enr_dev".  Views are placed in the
                             enrv counterpart ("enr" → "enrv").
        :return: dict with keys:
                   pricing_table  – fully-qualified main pricing table
                   table_name     – unqualified table name
                   mac_view       – fully-qualified MAC RxClaim view
                   non_mac_view   – fully-qualified non-MAC RxClaim view
                   view_stem      – unqualified base view name (without _mac/_non_mac suffix)
        """
        view_dataset_name = dataset_name.replace("enr", "enrv")

        if table_name_suffix is None:
            # Derive unqualified table name from the naming convention.
            # params.pricing_tbl_nm is a format-string template ({GMS ENR PRICING TABLE}_...)
            # used for SQL body substitution; it cannot supply a plain table name here.
            # View names come from params.pricing_view_names (computed at load time).
            view_names = self.params.pricing_view_names
            view_stem       = view_names["view_stem"]
            mac_view_nm     = view_names["mac_view"]
            non_mac_view_nm = view_names["non_mac_view"]
            # Reverse the view_stem to get the unqualified table name:
            # view_stem = "v_cmk_ger_drug_pricing_type1_rxc" → table = "prc_cmk_ger_drug_pricing_type1"
            table_name = view_stem.replace("v_", "prc_", 1).replace("_rxc", "")
        else:
            # Custom suffix requested (e.g. from generate_create_table_ddl override)
            client_short = self.params.client_segment_short
            if client_short == "all" and self.params.product[:3] == "all":
                table_name = "prc_all_drug_pricing_" + table_name_suffix
            else:
                table_name = (
                    "prc_"
                    + client_short
                    + "_"
                    + self.params.product[:3]
                    + "_drug_pricing_"
                    + table_name_suffix
                )
            view_stem       = table_name.replace("prc_", "v_") + "_rxc"
            mac_view_nm     = view_stem.replace("_rxc", "_mac_rxc")
            non_mac_view_nm = view_stem.replace("_rxc", "_non_mac_rxc")

        pricing_table = project_name + "." + dataset_name + "." + table_name
        mac_view      = project_name + "." + view_dataset_name + "." + mac_view_nm
        non_mac_view  = project_name + "." + view_dataset_name + "." + non_mac_view_nm

        return {
            "pricing_table": pricing_table,
            "table_name":    table_name,
            "mac_view":      mac_view,
            "non_mac_view":  non_mac_view,
            "view_stem":     view_stem,
        }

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

        # Delegate all naming to get_table_and_view_names — single source of truth
        names = self.get_table_and_view_names(
            table_name_suffix=table_name_suffix,
            project_name=project_name,
            dataset_name=dataset_name,
        )
        create_table_name = names["pricing_table"]

        table_ddl = f"""
-- DDL for creation of table - "{create_table_name}"

CREATE TABLE `{create_table_name}`
(
customer_id STRING,
chnl_ind STRING,
base_mac_list_id STRING,
scale_factor NUMERIC,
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
clone_vcml_id STRING,
clone_vcml_brnd_unt_cost_amt NUMERIC,
clone_vcml_gnrc_unt_cost_amt NUMERIC,
clone_vcml_mac_eff_dt DATE,
clone_vcml_mac_exprn_dt DATE,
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
client_segment STRING,
product_name STRING,
process_gid STRING,
process_name STRING,
process_ts TIMESTAMP,
created_text_file_name STRING,
comments STRING,
mac_prefix STRING
)
OPTIONS(
labels=[("owner", "{owner_name}"), ("data_owner_tenancy_name", "{tenancy_name}")],
expiration_timestamp=Null
);
"""

        # Generate views for MAC and Non-MAC products separately to handle the differences in the columns (e.g. mac_apeal_cd and brnd_macprc for MAC VCMLs which are not applicable for TRU or UCL)
        view_ddl = ""

        # MAC VCMLs - where mac_list_id starts with "MAC"
        mac_view_name = names["mac_view"]
        view_ddl += f"""
-- DDL for creation of MAC pricing view - "{mac_view_name}"

CREATE VIEW `{mac_view_name}`
OPTIONS(
labels=[("owner", "{owner_name}"), ("data_owner_tenancy_name", "{tenancy_name}")],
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
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS macprc
  , CHR(13) AS last
FROM `{create_table_name}` prc
WHERE
  prc.pricing_sent_flag = 'Y'
  AND prc.mac_prefix = 'MAC'
;
"""

        # Non-MAC VCMLs - where mac_list_id does not start with "MAC"
        non_mac_view_name = names["non_mac_view"]
        view_ddl += f"""

-- DDL for creation of TRU and UCL pricing view - "{non_mac_view_name}"

CREATE VIEW `{non_mac_view_name}`
OPTIONS(
labels=[("owner", "{owner_name}"), ("data_owner_tenancy_name", "{tenancy_name}")],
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
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.brnd_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS brnd_macprc
  , LPAD(REPLACE(CAST(FORMAT('%.5f', CAST(ROUND(CAST(prc.gnrc_unt_cost_amt AS float64),4) AS NUMERIC)) AS STRING),'.',''),13,'0') AS gnrc_macprc
  , prc.mac_apeal_cd AS mac_apeal
  , CHR(13) AS last
FROM `{create_table_name}` prc
WHERE
  prc.pricing_sent_flag = 'Y'
  AND prc.mac_prefix <> 'MAC'
;
"""

        # Generate QC table DDL
        # Derive QC table name: when a custom suffix was passed derive it from that suffix,
        # otherwise delegate to params.pricing_qc_tbl_nm (single source of truth).
        if table_name_suffix is None:
            qc_table_name = self.params.pricing_qc_tbl_nm
        else:
            if self.params.client_segment_short == "all" and self.params.product[:3] == "all":
                qc_table_name = "prc_all_drug_pricing_qc_" + table_name_suffix
            else:
                qc_table_name = (
                    "prc_"
                    + self.params.client_segment_short
                    + "_"
                    + self.params.product[:3]
                    + "_drug_pricing_qc_"
                    + table_name_suffix
                )
        create_qc_table_name = project_name + "." + dataset_name + "." + qc_table_name

        qc_table_ddl = f"""

-- DDL for creation of QC rejects table - "{create_qc_table_name}"

CREATE TABLE `{create_qc_table_name}`
(
customer_id STRING,
mac_list_id STRING,
mac_gpi_cd STRING,
mac_gppc_cd STRING,
drug_id STRING,
brnd_unt_cost_amt NUMERIC,
gnrc_unt_cost_amt NUMERIC,
final_mac_eff_dt DATE,
final_mac_exprn_dt DATE,
run_id STRING,
product_name STRING,
process_gid STRING,
process_name STRING,
process_ts TIMESTAMP,
brnd_price_category STRING,
gnrc_price_category STRING,
rejection_reason STRING,
created_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
updated_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
OPTIONS(
labels=[("owner", "{owner_name}"), ("data_owner_tenancy_name", "{tenancy_name}")],
expiration_timestamp=Null
);
"""

        return table_ddl + view_ddl + qc_table_ddl
    

    def generate_process_gid(self, task_name="Process GID Generation Step") -> str:
        """
        This function generates a new process ID
        :return: Process ID Insert Query
        """
        process_gid = "GENERATE_UUID()" if self.params.process_type in ["imp_model", "tru_mac"] else "CAST(UNIX_SECONDS(CURRENT_TIMESTAMP()) AS STRING)"
        query_params = f"use_floors: {self.params.use_floors}; use_overrides: {self.params.use_overrides}; use_bounds: {self.params.use_bounds}"

        process_gid_insert_query = f"""
{self.params.sql_query_header}

MERGE `{{GMS ENR PROCESS ID}}` tgt
USING (
  SELECT
    '{self.params.client_segment.title()}' AS client_segment   -- FROM UPE: client_segment -> title()
    , '{self.params.product.upper()}' AS product    -- FROM UPE: product -> upper()
    , '{self.params.process_name}' AS process_name
    , {process_gid} AS process_gid  -- str(time.time()).split(".")[0] -> generate using BQ functionality
    , CURRENT_TIMESTAMP() AS process_ts  -- Current Timestamp
    , 'active' AS process_status  -- Initial Value. Check at each step and update to Failed or Success at the end of the job run
    , '{task_name}' AS created_by  -- created by the sub-process
    , '{query_params}' AS query_params
  ) AS src
ON
  tgt.client_segment = src.client_segment
  AND tgt.product = src.product
  AND tgt.process_name = src.process_name
  AND tgt.process_status = src.process_status
  AND DATE(tgt.process_ts) = DATE(src.process_ts)
WHEN NOT MATCHED THEN
INSERT (client_segment, product, process_name, process_gid, process_ts, process_status, created_by, query_params)
VALUES
  (src.client_segment, src.product, src.process_name, src.process_gid, src.process_ts, src.process_status, src.created_by, src.query_params)
;
"""
        return process_gid_insert_query
    
    def update_process_gid(self, task_name="Process GID Status Update", failed_reason=None) -> str:
        """
        This function updates the status of process ID in the process table
        :return: Process ID Update Query
        """
        process_status = 'success' if failed_reason is None else 'failed'
        process_gid_update_query = f"""
{self.params.sql_query_header}

UPDATE `{{GMS ENR PROCESS ID}}`
SET process_status = '{process_status}'
  , updated_by = '{task_name}'
  , updated_ts = CURRENT_TIMESTAMP()
WHERE
  client_segment = '{self.params.client_segment.title()}'
  AND product = '{self.params.product.upper()}'
  AND process_name = '{self.params.process_name}'
  AND process_status = 'active'
  AND DATE(process_ts) = CURRENT_DATE()
;"""
        return process_gid_update_query
    
    def generate_process_audit_log(self, process_step) -> str:
        """
        This function generates the process audit log query
        :return: Process Audit Log Insert Query
        """
        process_audit_log_insert_query = f"""
{self.params.sql_query_header}

INSERT INTO `{{GMS ENR PROCESS AUDIT LOG}}`
(process_gid, process_name, process_step, start_time, status, load_dt)
SELECT
  process_gid
  , process_name
  , '{process_step}' AS process_step
  , CURRENT_TIMESTAMP() AS start_time
  , 'running' AS status
  , CURRENT_DATE() AS load_dt
FROM `{{GMS ENR PROCESS ID}}`
WHERE
  client_segment = '{self.params.client_segment.title()}'
  AND product = '{self.params.product.upper()}'
  AND process_name = '{self.params.process_name}'
  AND process_status = 'active'
  AND DATE(process_ts) = CURRENT_DATE()
;
"""
        return process_audit_log_insert_query
    

    def update_process_audit_log(self, process_step, failed_reason=None, logfile_path=None) -> str:
        """
        This function updates the process audit log with end time and status
        :return: Process Audit Log Update Query
        """
        status = 'success' if failed_reason is None else 'failed'

        # Sanitize failed_reason for BigQuery Standard SQL single-quoted string literals.
        # BigQuery Standard SQL uses \' (not '') to escape single quotes inside '...' strings.
        # Backslashes must be escaped first to avoid mangling the \' sequences added next.
        # Double quotes inside a single-quoted literal are plain characters — no escaping needed.
        if failed_reason is None:
            failed_reason_sql = 'NULL'
        else:
            sanitized_reason = (
                str(failed_reason)
                .replace('\r\n', ' ').replace('\n', ' ').replace('\r', ' ')
                .replace('\\', '\\\\')   # escape backslashes first
                .replace("'", "\\'")     # BigQuery Standard SQL: \' for single quote
            )
            failed_reason_sql = f"'{sanitized_reason}'"

        # Sanitize logfile_path the same way
        if logfile_path is None:
            logfile_path_sql = 'NULL'
        else:
            sanitized_logfile = (
                str(logfile_path)
                .replace('\\', '\\\\')
                .replace("'", "\\'")
            )
            logfile_path_sql = f"'{sanitized_logfile}'"

        process_audit_log_update_query = f"""
{self.params.sql_query_header}

UPDATE `{{GMS ENR PROCESS AUDIT LOG}}`
SET end_time = CURRENT_TIMESTAMP()
  , status = '{status}'
  , failed_reason = {failed_reason_sql}
  , logfile_path = {logfile_path_sql}
WHERE
  process_gid in (SELECT process_gid FROM `{{GMS ENR PROCESS ID}}`
    WHERE
      client_segment = '{self.params.client_segment.title()}'
      AND product = '{self.params.product.upper()}'
      AND process_name = '{self.params.process_name}'
      AND process_status = 'active'
      AND DATE(process_ts) = CURRENT_DATE()
    )
  AND process_step = '{process_step}'
;
"""
        return process_audit_log_update_query
    

    def generate_vcml_reference_update_query(self) -> str:
        """
        This function generates the script to update VCML reference table
        :return: Update VCML Reference Query
        """
        if (self.params.process_type in ["imp_model", "tru_mac"] and self.params.sub_process in ['type1', 'type2', 'type4', 'type5']) or (self.params.process_type == "algo" and self.params.sub_process in ['cp', 'sf']):
            exp_date = "CURRENT_DATE()" if self.params.sub_process == "type4" else "CURRENT_DATE() - 1"
            filter_conditions = self.params.src_filter_conditions if self.params.process_type in ["imp_model", "tru_mac"] else self.params.basic_src_filter_conditions
            if self.params.sub_process == "type5":
                upd_vars = "chnl_ind = src.product_id_new"
            else:
                upd_vars = f"""rec_expiration_date = {exp_date}
  , rec_curr_ind = 'N'"""

            vcml_reference_update_query = f"""
{self.params.sql_query_header}
-- VCML Reference table will be updated with the new VCML data
UPDATE
  `{{GMS ENR VCML REF}}` AS ref
SET
  {upd_vars}
  , rec_chg_user = '{self.params.rec_user}'
  , rec_chg_ts = CURRENT_TIMESTAMP()
FROM
  (
    SELECT customer_id, src.base_mac_list_id_old AS base_mac_list_id, vcml_id, chnl_ind, product_id_new
    FROM
      `{self.params.src_tbl_nm}` src
    {filter_conditions}
  ) src
WHERE
  ref.customer_id = src.customer_id
  AND ref.base_mac_list_id = src.base_mac_list_id
  AND ref.vcml_id = src.vcml_id
  AND ref.rec_curr_ind = 'Y'
;
"""
        else:
            vcml_reference_update_query = f"""
{self.params.sql_query_header}

-- Update VCML Reference Table Query is available only for {self.params.process_type.upper()} - type1, type2 & type4...

"""

        return vcml_reference_update_query
    
    def generate_vcml_reference_insert_query(self) -> str:
        """
        This function generates the script to insert new VCML reference data
        :return: Insert VCML Reference Query
        """
        
        if (self.params.process_type in ["imp_model", "tru_mac"] and self.params.sub_process in ['type1', 'type2', 'type3', 'type6']) or (self.params.process_type == "algo" and self.params.sub_process in ['cp', 'sf']):
            base_factor = "SAFE_CAST(Coalesce(src.base_factor, 1.00000) AS NUMERIC)" if self.params.process_type in ["imp_model", "tru_mac"] else "ref.base_factor"
            floor_ind = "CASE WHEN Coalesce(Trim(src.floor_ind), '') = '' THEN 'N' ELSE Trim(src.floor_ind) END" if self.params.process_type in ["imp_model", "tru_mac"] else "ref.floor_ind"
            brnd_generic_cd = "Coalesce(src.brand_generic_cd, 'G')" if self.params.process_type in ["imp_model", "tru_mac"] else "ref.brand_generic_cd"
            client_segment = "src.client_segment" if self.params.process_type in ["imp_model", "tru_mac"] else f"'{self.params.client_segment}'"

            if self.params.process_type == "algo":
                ref_join = f"""LEFT JOIN
(
  SELECT
    DISTINCT vcml_id, product_type
  FROM
    `{{GMS ENRV VCML REF}}` ref
  WHERE
    rec_curr_ind = 'N'
    AND DATE(rec_chg_ts) = CURRENT_DATE()
) ref
ON
  ref.vcml_id = {self.params.vcml_id}"""
            else:
                ref_join = ""

            vcml_reference_insert_query = f"""
{self.params.sql_query_header}
-- VCML Reference table will be updated with the new VCML data

INSERT INTO `{{GMS ENR VCML REF}}`
(
customer_id, chnl_ind, base_mac_list_id, vcml_id, scale_factor,
rec_effective_date, rec_expiration_date, reporting_gid,
rec_curr_ind, rec_add_user, rec_add_ts, rec_chg_user,
rec_chg_ts, unique_row_id, base_factor, vcml_reference_worktable_gid,
floor_ind, brand_generic_cd, process_gid, client_segment, product_type
)
SELECT
  src.customer_id AS customer_id
  , src.chnl_ind AS chnl_ind
  , {self.params.base_mac_list_id} AS base_mac_list_id
  , src.vcml_id AS vcml_id
  , {self.params.scale_factor} AS scale_factor
  , CURRENT_DATE AS rec_effective_date
  , PARSE_DATE('%Y-%m-%d','2039-12-31') AS rec_expiration_date
  , NULL AS reporting_gid
  , 'Y' AS rec_curr_ind
  , '{self.params.rec_user}' AS rec_add_user
  , CURRENT_TIMESTAMP() AS rec_add_ts
  , '{self.params.rec_user}' AS rec_chg_user
  , CURRENT_TIMESTAMP() AS rec_chg_ts
  , mx.max_id + Row_Number() Over (ORDER BY src.vcml_id) AS unique_row_id
  , {base_factor} AS base_factor
  , src.vcml_reference_work_gid AS vcml_reference_worktable_gid
  , {floor_ind} AS floor_ind
  , {brnd_generic_cd} AS brand_generic_cd
  , prcs.process_gid AS process_gid
  , {client_segment} AS client_segment
  , {self.params.product_col} AS product_type

FROM {self.params.src_tbl_nm} src
{ref_join}
{self.params.process_gid_join}
INNER JOIN (
  SELECT Coalesce(Max(unique_row_id), 0) AS max_id
  FROM {{GMS ENR VCML REF}}
) mx
ON 1 = 1

{self.params.src_filter_conditions}
;
"""
        else:
            vcml_reference_insert_query = f"""
{self.params.sql_query_header}

-- INSERT VCML Reference Table Query is available only for {self.params.process_type} - type1, type2 & type3...

"""
        
        return vcml_reference_insert_query
    
    def generate_vcml_reference_work_update_query(self) -> str:
        """
        This function generates the script to update VCML reference work table
        :return: Update VCML Reference Work Query
        """

        if self.params.process_type in ["imp_model", "tru_mac"] and self.params.sub_process in ['type1', 'type2', 'type3', 'type6']:
            vcml_check = f"""  AND src.vcml_id IN (
        SELECT vcml_id FROM `{{GMS ENR VCML REF}}`
        WHERE rec_curr_ind = 'Y'
        AND EXTRACT(DATE FROM rec_add_ts) = CURRENT_DATE()
        AND rec_add_user = '{self.params.rec_user}'
      )"""
        else:
            vcml_check = ""
        
        if self.params.process_type in ["imp_model", "tru_mac"]:
            vcml_reference_work_update_query = f"""
{self.params.sql_query_header}
-- VCML Reference Work table will be updated after successful completion of the process

UPDATE {self.params.src_tbl_nm} src
SET rec_curr_ind = 'N'
, rec_chg_user = '{self.params.rec_user}'
, rec_chg_ts = CURRENT_TIMESTAMP()
, etl_processed_timestamp = CURRENT_TIMESTAMP()
{self.params.src_filter_conditions}
{vcml_check}
;
"""
        else:
            vcml_reference_work_update_query = f"""
{self.params.sql_query_header}

-- UPDATE VCML Reference Work Table Query is available only for IMP_MODEL...
"""
        
        return vcml_reference_work_update_query
    

    def generate_lp_approved_pricing_query(self):
        """
        This function generates the query to populate the Approved Algo Run_IDs or Clients to be processed in the current run.
        """
        if not (self.params.process_type == "algo" and self.params.sub_process in ['lp_cmps', 'lp_psot', 'lp_cust']):
            return f"""{self.params.sql_query_header}
-- ** PROCESS NOT APPLICABLE **
-- Approved Algo Run_IDs or Clients query is available only for ALGO process type and LP_CMPS, LP_PSOT and LP_CUST sub-processes... 
            """

        if self.params.product in ["truecost", "ucl"]:
            pricing_cols = f"""ROUND(CAST(a.brnd_macprc AS NUMERIC), 4) AS brnd_macprc
  , CAST(a.gnrc_macprc AS NUMERIC) AS gnrc_macprc
  , CAST(a.brnd_currentmac AS NUMERIC) AS brnd_currentmac
  , CAST(a.gnrc_currentmac AS NUMERIC) AS gnrc_currentmac"""
            if self.params.product == "truecost":
                approved_table_filter = f"""AND rs.run_id LIKE 'UCL%'
  AND TRIM(a.maclist) IN (
  SELECT
    mac_list_id
  FROM
    `{{GMS ENRV TRU MAC LISTS}}`
  )"""
            elif self.params.product == "ucl":
                approved_table_filter = f"""AND rs.run_id LIKE 'UCL%'
  AND TRIM(a.maclist) IN (
  SELECT
    mac_list_id
  FROM
    `{{GMS ENRV UCL MAC LISTS}}`
  )"""
        else:
            pricing_cols = f"""NULL AS brnd_macprc
  , CAST(a.macprc AS NUMERIC) AS gnrc_macprc
  , NULL AS brnd_currentmac
  , CAST(a.currentmac AS NUMERIC) AS gnrc_currentmac"""
            if self.params.sub_process in ["lp_cust", "lp_psot"]:
                approved_table_filter = "AND rs.run_id NOT LIKE 'CMPLP%'"
            else:
                approved_table_filter = "AND rs.run_id LIKE 'CMPLP%'"

        # Set up the load_success condition based on process type
        if self.params.sub_process == 'lp_cmps':
            status = 'pending'
            load_success_condition = "TRUE"
        else:
            status = 'approved'
            load_success_condition = "load_success = 'SUCCESS'"

        lp_approved_pricing_query = f"""
{self.params.sql_query_header}
-- query to populate the Approved Algo Run_IDs or Clients to be processed in the current run

INSERT INTO `{{GMS ENR LP APPROVED}}`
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
  , {pricing_cols}
  , TRIM(a.client_name,"'") AS customer_id
  , rs.run_date AS ds_timestamp
  , a.at_run_id AS run_id
  , prcs.process_gid AS process_gid
  , '{self.params.process_name}' AS process_name
  , CURRENT_TIMESTAMP() AS process_ts
FROM
  `{{GMS LP PRICE RECOMMENDATIONS}}` a
INNER JOIN (
  SELECT
    r.*
    , RANK() OVER (PARTITION BY run_id ORDER BY dm_begn_dtm DESC ) AS rank
  FROM
    `{{GMS LP RUN REVIEW STATUS}}` r
) rs
ON
  TRIM(a.at_run_id) = TRIM(rs.run_id)
{self.params.cnp_client_run_specific_info_join}
{self.params.process_gid_join}
WHERE
  rs.rank = 1
  AND FORMAT_DATE("%Y%m%d",rs.dm_begn_dtm) >= FORMAT_DATE("%Y%m%d",DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 20 day))
  AND LOWER(TRIM(rs.status)) = '{status}'
  AND rs.run_id NOT IN (
  SELECT
    DISTINCT run_id
  FROM
    `{{GMS ENR PRICING AUDIT REPORT}}`
  WHERE
    {load_success_condition}
  )
  {approved_table_filter}
;
"""
        return lp_approved_pricing_query
    

    def generate_cp_approved_pricing_query(self):
        """
        This function generates the query to populate the CP Approved Pricing table.
        """
        if not (self.params.process_type == "algo" and self.params.sub_process in ['cp', 'sf']):
            return f"""{self.params.sql_query_header}
-- ** PROCESS NOT APPLICABLE **
-- CP Approved Pricing query is available only for ALGO process type and CP and SF sub-processes...
            """

        cp_approved_pricing_query = f"""
{self.params.sql_query_header}
-- query to populate the CP Approved Pricing table

INSERT INTO `{{GMS ENR CP APPROVED}}`
(
customer_id, mac_list_id, base_mac_list_id, scale_factor, eff_date, exprn_date,
ds_timestamp, run_id, process_gid, process_name, process_ts
)
SELECT
  TRIM(a.customer_id) AS customer_id
  , TRIM(a.vcml_id) AS mac_list_id
  , TRIM(a.base_mac_list_id) AS base_mac_list_id
  , CAST (a.scale_factor AS NUMERIC) AS scale_factor
  , PARSE_DATE('%Y%m%d', TRIM(a.effdate)) AS eff_date
  , PARSE_DATE('%Y%m%d', TRIM(a.termdate)) AS exprn_date
  , rs.run_date AS ds_timestamp
  , a.at_run_id AS run_id
  , prcs.process_gid AS process_gid
  , '{self.params.process_name}' AS process_name
  , CURRENT_TIMESTAMP() AS process_ts
FROM
  `{{GMS ENRV CP FACTORS}}` a
INNER JOIN (
  SELECT
    r.*
    , RANK() OVER (PARTITION BY r.run_id, r.vcml_id ORDER BY dm_begn_dtm DESC ) AS rank
  FROM
    `{{GMS ENRV CP RUN REVIEW STATUS}}` r
) rs
ON
  TRIM(rs.run_id) = TRIM(a.at_run_id)
  AND TRIM(rs.vcml_id) = TRIM(a.vcml_id)
{self.params.process_gid_join}
WHERE
  rs.rank = 1
  AND FORMAT_DATE("%Y%m%d",rs.dm_begn_dtm) >= FORMAT_DATE("%Y%m%d",DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 7 day))
  AND LOWER(TRIM(rs.status)) = 'approved'
  AND rs.run_id NOT IN (
  SELECT
    DISTINCT run_id
  FROM
    `{{GMS ENR PRICING AUDIT REPORT}}`
  WHERE
    load_success = 'SUCCESS'
  );
"""
        return cp_approved_pricing_query
    

    def generate_cp_approved_bounds_query(self):
        """
        This function generates the query to populate the CP Approved Bounds table.
        """
        if not (self.params.process_type == "algo" and self.params.sub_process in ['cp', 'sf']):
            return f"""{self.params.sql_query_header}
-- ** PROCESS NOT APPLICABLE **
-- CP Approved Bounds query is available only for ALGO process type and CP and SF sub-processes... 
            """

        cp_approved_bounds_query = f"""
{self.params.sql_query_header}
-- query to populate the CP Approved Bounds table

INSERT INTO `{{GMS ENR CP APPROVED BOUNDS}}`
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
  , ROUND(CAST (a.lower_bound AS NUMERIC), 4) AS lower_bound
  , ROUND(CAST (a.upper_bound AS NUMERIC), 4) AS upper_bound
  , a.at_run_id AS run_id
  , cp.process_gid AS process_gid
  , '{self.params.process_name}' AS process_name
  , CURRENT_TIMESTAMP() AS process_ts
FROM
  `{{GMS ENRV CP BOUNDS}}` a
INNER JOIN
  `{{GMS ENR CP APPROVED}}` cp
ON
  cp.run_id = a.at_run_id
  AND cp.mac_list_id = a.vcml_id
;
"""
        return cp_approved_bounds_query
    

    def generate_lp_price_qc_query(self):
        """
        This function generates the query to populate the LP Price QC table.
        """
        if not (self.params.process_type == "algo" and self.params.sub_process in ['lp_cmps', 'lp_psot', 'lp_cust']):
            return f"""{self.params.sql_query_header}
-- ** PROCESS NOT APPLICABLE **
-- LP Price QC query is available only for ALGO process type and LP_CMPS, LP_PSOT and LP_CUST sub-processes... 
            """

        lp_price_qc_query = f"""
{self.params.sql_query_header}
-- query to populate the LP Price QC table

INSERT INTO `{{GMS ENR LP PRICE QC}}`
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
    END AS qc_failed_ind
  , CASE
      WHEN pricing_qc_status IS NULL
        AND multi_run_status IS NULL
        AND overlap_run_status IS NULL 
        AND termed_status IS NULL
        AND hard_locked_status IS NULL 
        AND excluded_status IS NULL
        AND (
           (run_id NOT LIKE 'CMP%' AND future_dated_status IS NULL)
           OR
           (run_id LIKE 'CMP%' AND UPPER(COALESCE(future_dated_status, 'FUTURE')) LIKE 'FUTURE%')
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
        WHEN recent_updates.customer_id IS NOT NULL 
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
        WHEN lp.customer_id IN (SELECT DISTINCT customer_id FROM `{{GMS ENRV HARD LOCK CLIENTS}}`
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
        WHEN pricing_hist.mac_list_id IS NULL AND vcml_price.mac_eff_dt > CURRENT_DATE THEN 'Future Dated'
        ELSE NULL
      END AS future_dated_status
  FROM
    `{{GMS ENR LP APPROVED}}` lp
  LEFT JOIN
    `{{GMS ENRV VCML REF}}` ref
  ON
    ref.vcml_id = lp.mac_list_id
    AND ref.rec_curr_ind = 'Y'
  LEFT JOIN
    `{{GMS ENRV CURRENT PRICING}}` base_price
  ON
    base_price.mac_list_id = ref.base_mac_list_id
    AND base_price.mac_gpi_cd = lp.mac_gpi_cd
    AND base_price.mac_gppc_cd = lp.mac_gppc_cd
    AND base_price.drug_id = lp.drug_id
    AND base_price.valid_gppc = 'Y'
    AND base_price.{self.params.stus_cd} = 'A'
    AND base_price.curr_ind = 'Y'
  LEFT JOIN
    `{{GMS ENRV CURRENT PRICING}}` vcml_price
  ON
    vcml_price.mac_list_id = lp.mac_list_id
    AND vcml_price.mac_gpi_cd = lp.mac_gpi_cd
    AND vcml_price.mac_gppc_cd = lp.mac_gppc_cd
    AND vcml_price.drug_id = lp.drug_id
    AND vcml_price.valid_gppc = 'Y'
    AND vcml_price.{self.params.stus_cd} = 'A'
    AND vcml_price.curr_ind = 'Y'
  LEFT JOIN (
    SELECT
      DISTINCT mnt.mac_list_id
      , mnt.mac_gpi_cd
      , mnt.mac_gppc_cd
      , mnt.drug_id
      --, mnt.process_ts
    FROM
      `{{GMS ENR PRICING HIST}}` mnt
    INNER JOIN
      `{{GMS ENR LP APPROVED}}` lp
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
      SELECT
        DISTINCT audit.customer_id
        , prc.mac_list_id
        , prc.mac_gpi_cd
        , prc.mac_gppc_cd
        , prc.drug_id
      FROM
        `{{GMS ENR PRICING HIST}}` prc
      INNER JOIN 
        `{{GMS ENR PRICING AUDIT REPORT}}` audit 
       ON
         audit.mac_list_id = prc.mac_list_id
       WHERE
         DATE(prc.process_ts) >= CURRENT_DATE - 1
         AND audit.load_success = 'SUCCESS'
         AND DATE(audit.process_ts) >= CURRENT_DATE - 1
    ) recent_updates
   ON
   lp.mac_list_id = recent_updates.mac_list_id
   AND lp.mac_gpi_cd = recent_updates.mac_gpi_cd
   AND lp.mac_gppc_cd = recent_updates.mac_gppc_cd
   AND lp.drug_id = recent_updates.drug_id
);

-- To check the number of records inserted in the LP Price QC table
SELECT 'Number of Records inserted : ' || @@row_count;

-- query to update all the records corresponding to QC Failures as 'Invalid' in the LP Price QC table
UPDATE `{{GMS ENR LP PRICE QC}}`
  SET valid_record_ind = 'N'
  , comments = 'Invalid due to QC Failures in the same run_id for the customer'
WHERE
  valid_record_ind = 'Y'
  AND customer_id IN (
    SELECT DISTINCT customer_id FROM `{{GMS ENR LP PRICE QC}}`
    WHERE qc_failed_ind = 'Y'
);
"""
        return lp_price_qc_query
    

    def generate_cp_price_qc_query(self):
        """
        This function generates the query to populate the CP Price QC table.
        """
        if not (self.params.process_type == "algo" and self.params.sub_process in ['cp', 'sf']):
            return f"""{self.params.sql_query_header}
-- ** PROCESS NOT APPLICABLE **
-- CP Price QC query is available only for ALGO process type and CP and SF sub-processes... 
            """

        cp_price_qc_query = f"""
{self.params.sql_query_header}
-- query to populate the CP Price QC table

INSERT INTO `{{GMS ENR CP PRICE QC}}`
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
    , '{self.params.product.upper()}' AS product_name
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
        WHEN cp.customer_id in (SELECT DISTINCT customer_id FROM `{{GMS ENR PRICING AUDIT REPORT}}`
                WHERE load_success = 'SUCCESS' AND DATE(process_ts) >= CURRENT_DATE - 1)
            THEN 'Client already processed either yesterday or today'
        ELSE NULL
      END AS overlap_run_status
    , CASE
        WHEN cp.customer_id IN (SELECT DISTINCT customer_id FROM `{{GMS ENRV HARD LOCK CLIENTS}}`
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
    `{{GMS ENR CP APPROVED}}` cp
  LEFT JOIN
    `{{GMS ENRV VCML REF}}` ref
  ON
    ref.vcml_id = cp.mac_list_id
    AND ref.rec_curr_ind = 'Y'
);
"""
        return cp_price_qc_query
    

    def populate_algo_qc_hist_query(self):
        """
        This function generates the query to populate the QC History table.
        """

        if not self.params.process_type in ["algo", "adhoc"]:
            return f"""{self.params.sql_query_header}
-- ** PROCESS NOT APPLICABLE **
-- QC History query is available only for ALGO and ADHOC process types... 
            """

        if self.params.sub_process in ['lp_cust', 'lp_psot', 'lp_cmps', 'gpi_ndc']:
            qc_sel_cols = f"customer_id, mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id, brnd_macprc, gnrc_macprc"
            add_qc_cols = f", termed_status, future_dated_status"
        else:
            qc_sel_cols = f"customer_id, mac_list_id, base_mac_list_id, scale_factor"
            add_qc_cols = ""

        qc_hist_query = f"""
INSERT INTO `{{GMS ENR PRICE QC HIST}}`
(
  {qc_sel_cols}
  , eff_date, exprn_date, run_id, product_name, process_gid, process_name, process_ts
  , pricing_qc_status, multi_run_status, overlap_run_status, hard_locked_status, excluded_status
  , qc_failed_ind, valid_record_ind, comments
  {add_qc_cols}
)
SELECT
  {qc_sel_cols}
  , eff_date, exprn_date, run_id, product_name, a.process_gid, process_name, process_ts
  , pricing_qc_status, multi_run_status, overlap_run_status, hard_locked_status, excluded_status
  , qc_failed_ind, valid_record_ind, comments
  {add_qc_cols}
FROM
  `{{GMS ENR PRICE QC}}` a
{self.params.process_gid_join}
  AND prcs.process_gid = a.process_gid
WHERE
  a.valid_record_ind = 'N'
;
"""
        return qc_hist_query

    
    def _build_pricing_source_joins(self) -> str:
        """
        Return the FROM + primary-table JOIN block for the pricing INSERT query.

        Two structural variants exist depending on the sub-process:

        ``maint``
            The source table (`src_tbl_nm`) IS the pre-filtered base MAC
            maintenance staging table.  VCML REF is joined via
            ``ref.base_mac_list_id = mac.mac_list_id`` (INNER JOIN) with an
            extra guard to exclude VCMLs whose reference record changed today.
            No separate base-pricing join is needed because the source already
            carries base MAC cost amounts.

        All other sub-processes
            Starts from the IMP_MODEL source table, looks up VCML REF via
            ``ref.vcml_id`` (LEFT JOIN), then INNER JOINs the base MAC pricing
            table to pull cost amounts, followed by a LEFT JOIN on the current
            VCML pricing table.
        """
        if self.params.sub_process == "maint":
            return f"""    FROM
      `{self.params.src_tbl_nm}` mac
    INNER JOIN
      `{{GMS ENRV VCML REF}}` ref
    ON
      ref.base_mac_list_id = mac.mac_list_id
      AND ref.rec_curr_ind = 'Y'
      AND DATE(ref.rec_chg_ts) <> CURRENT_DATE()
    LEFT JOIN
      `{{GMS ENRV CURRENT PRICING}}` vcml_price
    ON
      vcml_price.mac_list_id = {self.params.vcml_id}
      AND vcml_price.mac_gpi_cd = mac.mac_gpi_cd
      AND vcml_price.mac_gppc_cd = mac.mac_gppc_cd
      AND vcml_price.drug_id = mac.drug_id
      AND vcml_price.mac_exprn_dt > Current_Date
      AND vcml_price.valid_gppc = 'Y'
      AND vcml_price.{self.params.stus_cd} = 'A'
      AND vcml_price.curr_ind = 'Y'"""
        else:
            return f"""    FROM
      `{self.params.src_tbl_nm}` src
    LEFT JOIN
      `{{GMS ENRV VCML REF}}` ref
    ON
      ref.vcml_id = {self.params.vcml_id}
      AND ref.rec_curr_ind = 'Y'
    INNER JOIN
      `{{GMS ENRV CURRENT PRICING}}` mac
    ON
      mac.mac_list_id = {self.params.base_mac_list_id}
      {self.params.base_pricing_join_conditions}
      AND mac.mac_exprn_dt > Current_Date
      AND mac.valid_gppc = 'Y'
      AND mac.{self.params.stus_cd} = 'A'
      AND mac.curr_ind = 'Y'
    LEFT JOIN
      `{{GMS ENRV CURRENT PRICING}}` vcml_price
    ON
      vcml_price.mac_list_id = {self.params.vcml_id}
      AND vcml_price.mac_gpi_cd = mac.mac_gpi_cd
      AND vcml_price.mac_gppc_cd = mac.mac_gppc_cd
      AND vcml_price.drug_id = mac.drug_id
      AND vcml_price.mac_exprn_dt > Current_Date
      AND vcml_price.valid_gppc = 'Y'
      AND vcml_price.{self.params.stus_cd} = 'A'
      AND vcml_price.curr_ind = 'Y'"""

    def generate_pricing_query(self) -> str:
        """Generate the pricing query based on the loaded parameters."""
        # Placeholder implementation - in real implementation, this would construct the SQL query using the parameters
        # return f"-- SQL query generated for {self.client_segment}/{self.product}/{self.process_type}/{self.sub_process} with cloning={self.cloning}, overrides={self.use_overrides}, floors={self.use_floors}, bounds={self.use_bounds}"

        pricing_query = f"""
{self.params.sql_query_header}
-- Pricing will be loaded to {self.params.pricing_tbl_nm}, and pricing file will be generated from this table.

TRUNCATE TABLE `{self.params.pricing_tbl_nm}`;

INSERT INTO
  `{self.params.pricing_tbl_nm}`
(
  {self.params.pricing_ins_sel_cols}
)
SELECT
  temp.customer_id
  , temp.chnl_ind
  , temp.base_mac_list_id
  , temp.scale_factor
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
  , temp.clone_vcml_id
  , temp.clone_vcml_brnd_unt_cost_amt
  , temp.clone_vcml_gnrc_unt_cost_amt
  , temp.clone_vcml_mac_eff_dt
  , temp.clone_vcml_mac_exprn_dt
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
  , {self.params.change_percent_cols}
  , {self.params.final_calc_dates}
  , CASE
      WHEN medd.customer_id IS NOT NULL THEN 'Y'
      ELSE 'N'
    END AS medd_client_indicator
  , temp.pricing_sent_flag
  , temp.run_id
  , temp.client_segment
  , temp.product_name
  , temp.process_gid
  , temp.process_name
  , CURRENT_TIMESTAMP() AS process_ts
  , {self.params.created_text_file_name} AS created_text_file_name
  , temp.comments
  , temp.mac_prefix
FROM (
  SELECT *
    , {self.params.final_calc_amt_cols}
  FROM (
    SELECT
      {self.params.customer_id} AS customer_id
      , {self.params.chnl_ind} AS chnl_ind
      , {self.params.base_mac_list_id} AS base_mac_list_id
      , {self.params.scale_factor} AS scale_factor
      , {self.params.vcml_id} AS mac_list_id
      , {self.params.mac_prefix} AS mac_prefix
      , mac.mac_gpi_cd AS mac_gpi_cd
      , mac.mac_gppc_cd AS mac_gppc_cd
      , mac.mac_ndc_lblr_id AS mac_ndc_lblr_id
      , mac.mac_ndc_prod_cd AS mac_ndc_prod_cd
      , mac.mac_ndc_pkg_cd AS mac_ndc_pkg_cd
      , mac.drug_id AS drug_id
      , {self.params.base_amt_cols}
      , mac.mac_eff_dt AS base_mac_eff_dt
      , mac.mac_exprn_dt AS base_mac_exprn_dt
      , {self.params.vcml_amt_cols}
      , vcml_price.mac_eff_dt AS vcml_mac_eff_dt
      , vcml_price.mac_exprn_dt AS vcml_mac_exprn_dt
      , {self.params.clone_vcml_cols}
      , {self.params.floor_amt_cols}
      , {self.params.override_amt_cols}
      , {self.params.calc_amt_cols}
      , {self.params.mac_apeal_cd}
      , {self.params.calc_dates}
      , {self.params.run_id} AS run_id
      , {self.params.client_segment_col} AS client_segment
      , {self.params.product_name} AS product_name
      , prcs.process_gid AS process_gid
      , '{self.params.process_name}' AS process_name
      , '{self.params.transaction_type_cd}' AS transaction_type_cd
      , {self.params.pricing_sent_flag} AS pricing_sent_flag
      , {self.params.comments} AS comments
{self._build_pricing_source_joins()}
    {self.params.truecost_drug_pricing_join}
    {self.params.override_join}
    {self.params.floor_join}
    {self.params.clone_vcml_join}
    {self.params.sfs_table_join}
    {self.params.process_gid_join}
    {self.params.src_filter_conditions}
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
  {self.params.custom_date_join}
;
"""
        return pricing_query


    def generate_pricing_deactivate_query(self):
        """
        This function inserts pricing records that needs to be de-activated due to
        Type1 (BaseMAC change) or Type3 (New VCML - deactivate sample records)
        or Type 6 (Re-activate VCML - de-activate drugs that are not in BaseMAC but in VCML)
        : return: Data with De-activated Pricing  
        """
        if self.params.process_type in ["imp_model"] and self.params.sub_process in ["type1", "type3", "type6"]:
            if self.params.sub_process in ["type1", "type6"]:
                base_mac_list_id = "src.base_mac_list_id_old"
                src_filter_additional_conditions = "AND pricing_table.mac_list_id IS NULL"
            else:
                base_mac_list_id = self.params.base_mac_list_id
                src_filter_additional_conditions = ""

            pricing_deactivate_records_query = f"""
{self.params.sql_query_header}
-- Pricing will be loaded to {self.params.pricing_tbl_nm}, and pricing file will be generated from this table.

INSERT INTO
 `{self.params.pricing_tbl_nm}`
(
  {self.params.pricing_ins_sel_cols}
)
SELECT
  temp.customer_id
  , temp.chnl_ind
  , temp.base_mac_list_id
  , temp.scale_factor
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
  , temp.clone_vcml_id
  , temp.clone_vcml_brnd_unt_cost_amt
  , temp.clone_vcml_gnrc_unt_cost_amt
  , temp.clone_vcml_mac_eff_dt
  , temp.clone_vcml_mac_exprn_dt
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
  , {self.params.change_percent_cols}
  , temp.calc_eff_dt AS final_mac_eff_dt  -- WIP
  , temp.calc_exprn_dt AS final_mac_exprn_dt  -- WIP
  , CASE
      WHEN medd.customer_id IS NOT NULL THEN 'Y'
      ELSE 'N'
    END AS medd_client_indicator
  , 'Y' as pricing_sent_flag
  , temp.run_id
  , temp.client_segment
  , temp.product_name
  , temp.process_gid
  , temp.process_name
  , CURRENT_TIMESTAMP() AS process_ts
  , {self.params.created_text_file_name} AS created_text_file_name
  , temp.comments
  , temp.mac_prefix
FROM (
  SELECT *
    , calc.brnd_calc_amt AS brnd_unt_cost_amt
    , calc.gnrc_calc_amt AS gnrc_unt_cost_amt
    , calc.brnd_calc_category AS brnd_price_category
    , calc.gnrc_calc_category AS gnrc_price_category
  FROM (
    SELECT
      {self.params.customer_id} AS customer_id
      , {self.params.chnl_ind} AS chnl_ind
      , {self.params.base_mac_list_id} AS base_mac_list_id
      , {self.params.scale_factor} AS scale_factor
      , {self.params.vcml_id} AS mac_list_id
      , {self.params.mac_prefix} AS mac_prefix
      , vcml_price.mac_gpi_cd AS mac_gpi_cd
      , vcml_price.mac_gppc_cd AS mac_gppc_cd
      , vcml_price.mac_ndc_lblr_id AS mac_ndc_lblr_id
      , vcml_price.mac_ndc_prod_cd AS mac_ndc_prod_cd
      , vcml_price.mac_ndc_pkg_cd AS mac_ndc_pkg_cd
      , vcml_price.drug_id AS drug_id
      , {self.params.base_amt_cols}
      , mac.mac_eff_dt AS base_mac_eff_dt
      , mac.mac_exprn_dt AS base_mac_exprn_dt
      , {self.params.vcml_amt_cols}
      , vcml_price.mac_eff_dt AS vcml_mac_eff_dt
      , vcml_price.mac_exprn_dt AS vcml_mac_exprn_dt
      , {self.params.clone_vcml_cols}
      , {self.params.floor_amt_cols}
      , {self.params.override_amt_cols}
      , {self.params.calc_deact_cols}
      , {self.params.mac_apeal_cd}
      , {self.params.calc_deact_dates}
      , {self.params.run_id} AS run_id
      , {self.params.client_segment_col} AS client_segment
      , {self.params.product_name} AS product_name
      , prcs.process_gid AS process_gid
      , '{self.params.process_name}' AS process_name
      , '{self.params.transaction_type_cd}' AS transaction_type_cd
      , {self.params.pricing_sent_flag} AS pricing_sent_flag
      , {self.params.comments} AS comments
    FROM
      `{self.params.src_tbl_nm}` src
    LEFT JOIN
      `{{GMS ENRV VCML REF}}` ref
    ON
      ref.vcml_id = {self.params.vcml_id}
      AND ref.rec_curr_ind = 'Y'
    INNER JOIN
      `{{GMS ENRV CURRENT PRICING}}` vcml_price
    ON
      vcml_price.mac_list_id = {self.params.vcml_id}
      AND vcml_price.mac_exprn_dt > Current_Date
      AND vcml_price.valid_gppc = 'Y'
      AND vcml_price.{self.params.stus_cd} = 'A'
      AND vcml_price.curr_ind = 'Y'
    LEFT JOIN
      `{{GMS ENRV CURRENT PRICING}}` mac
    ON
      mac.mac_list_id = {base_mac_list_id}
      AND mac.mac_gpi_cd = vcml_price.mac_gpi_cd
      AND mac.mac_gppc_cd = vcml_price.mac_gppc_cd
      AND mac.drug_id = vcml_price.drug_id
      AND mac.mac_exprn_dt > Current_Date
      AND mac.valid_gppc = 'Y'
      AND mac.{self.params.stus_cd} = 'A'
      AND mac.curr_ind = 'Y'
    LEFT JOIN
      `{self.params.pricing_tbl_nm}` pricing_table
    ON
      pricing_table.mac_list_id = {self.params.vcml_id}
      AND pricing_table.mac_gpi_cd = vcml_price.mac_gpi_cd
      AND pricing_table.mac_gppc_cd = vcml_price.mac_gppc_cd
      AND pricing_table.drug_id = vcml_price.drug_id
    {self.params.truecost_drug_pricing_join}
    {self.params.override_join}
    {self.params.floor_join}
    {self.params.clone_vcml_join}
    {self.params.process_gid_join}
    {self.params.src_filter_conditions}
      {src_filter_additional_conditions}
    ) calc
  ) temp
LEFT JOIN
  `{{GMS ENRV MEDD PLAN FINDER DATES}}` medd
ON 
  temp.customer_id = medd.customer_id 
;
"""
            return pricing_deactivate_records_query
        else:
            return f"""{self.params.sql_query_header}
-- ** PROCESS NOT APPLICABLE **
-- Pricing De-activation query is available only for IMP_MODEL process type and TYPE1, TYPE3 and TYPE6 sub-processes... 
"""
        
    
    def generate_pricing_history_query(self):
        """
        This function generates the script to Populate pricing history table
        :return: Populate Pricing History Query
        """
        
        pricing_history_records_query = f"""
{self.params.sql_query_header}
-- Pricing will be loaded to {{GMS ENR PRICING HIST}}, for maintaining history of pricing data

INSERT INTO
  `{{GMS ENR PRICING HIST}}`
(
  {self.params.pricing_ins_sel_cols}
)
SELECT
  a.customer_id, a.chnl_ind, a.base_mac_list_id, a.scale_factor, a.mac_list_id, a.mac_gpi_cd, a.mac_gppc_cd, a.mac_ndc_lblr_id,
  a.mac_ndc_prod_cd, a.mac_ndc_pkg_cd, a.drug_id, a.base_brnd_unt_cost_amt, a.base_gnrc_unt_cost_amt, a.base_mac_eff_dt, a.base_mac_exprn_dt,
  a.vcml_brnd_unt_cost_amt, a.vcml_gnrc_unt_cost_amt, a.vcml_mac_eff_dt, a.vcml_mac_exprn_dt, a.clone_vcml_id, a.clone_vcml_brnd_unt_cost_amt,
  a.clone_vcml_gnrc_unt_cost_amt, a.clone_vcml_mac_eff_dt, a.clone_vcml_mac_exprn_dt, a.floor_amt, a.cap_amt, a.floor_eff_dt, a.floor_exprn_dt,
  a.brnd_price_ovrd_amt, a.gnrc_price_ovrd_amt, a.price_ovrd_eff_dt, a.price_ovrd_exprn_dt, a.brnd_calc_amt, a.gnrc_calc_amt, a.mac_apeal_cd,
  a.brnd_unt_cost_amt, a.gnrc_unt_cost_amt, a.brnd_price_category, a.gnrc_price_category, a.brnd_change_percent, a.gnrc_change_percent,
  a.final_mac_eff_dt, a.final_mac_exprn_dt, a.medd_client_indicator, a.pricing_sent_flag, a.run_id, a.client_segment, a.product_name, a.process_gid,
  a.process_name, a.process_ts, a.created_text_file_name, a.comments, a.mac_prefix
FROM
  `{self.params.pricing_tbl_nm}` a
{self.params.process_gid_join}
  AND prcs.process_gid = a.process_gid
;
"""
        return pricing_history_records_query
    

    def generate_audit_report(self):
        """
        This function generates the audit report for the pricing generated
        """
        # Columns related to bounds when use_bounds parameter is true
        if self.params.use_bounds:
            bounds_cols_ins_stmt = "brand_lower_bound_used, brand_upper_bound_used, generic_lower_bound_used, generic_upper_bound_used,"
            bounds_cols_sel_stmt = """, audit.brand_lower_bound_used
  , audit.brand_upper_bound_used
  , audit.generic_lower_bound_used
  , audit.generic_upper_bound_used"""
            bounds_cols_audit_rpt = """, SUM(CASE WHEN prc.brnd_price_category = 'Lower Bound' THEN 1 ELSE 0 END) AS brand_lower_bound_used
    , SUM(CASE WHEN prc.brnd_price_category = 'Upper Bound' THEN 1 ELSE 0 END) AS brand_upper_bound_used
    , SUM(CASE WHEN prc.gnrc_price_category = 'Lower Bound' THEN 1 ELSE 0 END) AS generic_lower_bound_used
    , SUM(CASE WHEN prc.gnrc_price_category = 'Upper Bound' THEN 1 ELSE 0 END) AS generic_upper_bound_used"""
        else:
            bounds_cols_ins_stmt = ""
            bounds_cols_sel_stmt = ""
            bounds_cols_audit_rpt = ""
        
        # Columns related to true cost when product parameter is truecost and process type is either imp_model or tru_mac
        if self.params.product == "all" or (self.params.product == "truecost" and self.params.process_type in ["imp_model", "tru_mac"]):
            tc_imp_model_cols_ins_stmt = """pricing_type, brand_pcd_used_count, brand_nadac_used_count, brand_wac_used_count,
brand_awp_used_count, brand_base_used_count, generic_pcd_used_count, generic_nadac_used_count, generic_wac_used_count,
generic_awp_used_count, generic_base_used_count,"""
            tc_imp_model_cols_sel_stmt = """, audit.pricing_type, audit.brand_pcd_used_count
  , audit.brand_nadac_used_count
  , audit.brand_wac_used_count
  , audit.brand_awp_used_count
  , audit.brand_base_used_count
  , audit.generic_pcd_used_count
  , audit.generic_nadac_used_count
  , audit.generic_wac_used_count
  , audit.generic_awp_used_count
  , audit.generic_base_used_count"""
            tc_imp_model_cols_audit_rpt =""", CASE WHEN prc.mac_ndc_pkg_cd = '**' THEN 'GPI' ELSE 'NDC' END AS pricing_type     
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
        else:
            tc_imp_model_cols_ins_stmt = ""
            tc_imp_model_cols_sel_stmt = ""
            tc_imp_model_cols_audit_rpt = ""
        
        # QC status, Processed status and Load success logic for adhoc/algo LP and GPI-NDC processes as they have the QC failures impacting the load to RXClaim,
        # whereas for other processes we are considering all records as successfully processed if they are present in the pricing table with pricing_sent_flag as 'Y'
        if self.params.process_type in ["adhoc", "algo"] and self.params.sub_process in ['lp_cust', 'lp_psot', 'lp_cmps', 'gpi_ndc']:
            qc_status = f"""CASE
      WHEN audit.total_qc_failed > 0 THEN 'False'
      ELSE 'True'
    END"""
            processed_status = f"""CASE
      WHEN audit.total_records_received = audit.total_qc_failed + audit.total_non_termed_records + audit.total_excl_termed THEN 'True'
      ELSE 'False'
    END"""
            load_success = """CASE WHEN processed_status = 'True' and qc_status = 'True' THEN 'SUCCESS'
            ELSE 'FAILED' END"""
            audit_report_columns = f"""qc.customer_id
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
            process_gid_add_join_cond = "AND prcs.process_gid = qc.process_gid"
            audit_table_filter_conditions = ""
        else:
            qc_status = "'True'"
            processed_status = "'True'"
            load_success = "'SUCCESS'"
            audit_report_columns = f"""prc.customer_id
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
            process_gid_add_join_cond = "AND prcs.process_gid = prc.process_gid"
            audit_table_filter_conditions = f"""WHERE
    prc.pricing_sent_flag = 'Y'"""

        audit_report_sql = f"""
{self.params.sql_query_header}
-- query to populate the audit report for the pricing generated

INSERT INTO `{{GMS ENR PRICING AUDIT REPORT}}`
(
customer_id, medd_client_indicator, mac_list_id, run_id, product_name, process_gid, process_name, process_ts,
total_records_received, total_qc_failed, total_future_dated_overlaps, total_non_termed_records,
total_termed_records, total_excluded, total_records_sent_to_rxclaim, brand_floors_used, brand_overrides_used,
brand_total_inc_records, brand_tot_inc_0_to_10, brand_tot_inc_10_to_25, brand_tot_inc_25_to_100,
brand_tot_inc_gt_100, brand_total_dec_records, brand_tot_dec_0_to_10, brand_tot_dec_10_to_25,
brand_tot_dec_25_to_100, brand_tot_dec_gt_100, brand_total_no_chg_records,
generic_floors_used, generic_overrides_used, generic_total_inc_records, generic_tot_inc_0_to_10,
generic_tot_inc_10_to_25, generic_tot_inc_25_to_100, generic_tot_inc_gt_100, generic_total_dec_records,
generic_tot_dec_0_to_10, generic_tot_dec_10_to_25, generic_tot_dec_25_to_100, generic_tot_dec_gt_100, generic_total_no_chg_records,
{bounds_cols_ins_stmt}
inc_go_live_dt, dec_go_live_dt, no_chg_go_live_dt, qc_status, processed_status,
{tc_imp_model_cols_ins_stmt}
load_success
)
SELECT 
    *, {load_success} AS load_success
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
  {bounds_cols_sel_stmt}
  , dates.inc_go_live_dt
  , dates.dec_go_live_dt
  , dates.no_chg_go_live_dt
  , {qc_status} AS qc_status
  , {processed_status} AS processed_status
  {tc_imp_model_cols_sel_stmt}
FROM
(
  SELECT
    {audit_report_columns}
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
    {bounds_cols_audit_rpt}
    {tc_imp_model_cols_audit_rpt}
  FROM
    {self.params.audit_table_source}
  {self.params.approved_table_join}
  {self.params.process_gid_join}
  {process_gid_add_join_cond}
  {audit_table_filter_conditions}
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
      `{self.params.pricing_tbl_nm}`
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
        return audit_report_sql
    

    def generate_audit_report_agg_data(self, medd_ind=None):
        """
        This function generates the SQL to pull audit report data for the pricing generated
        """
        if medd_ind is None:
            medd_ind_filter = ""
        else:
            medd_ind_filter = f"AND a.medd_client_indicator = '{medd_ind}'"

        if self.params.use_bounds:
            if self.params.product == 'ger':
                bounds_cols_audit_rpt = """, SUM(a.generic_lower_bound_used) AS LOWER_BOUND_USED
  , SUM(a.generic_upper_bound_used) AS UPPER_BOUND_USED"""
            elif self.params.product in ['ucl', 'truecost', 'all']:
                bounds_cols_audit_rpt = """, SUM(a.brand_lower_bound_used) AS BRND_LOWER_BOUND_USED
  , SUM(a.brand_upper_bound_used) AS BRND_UPPER_BOUND_USED
  , SUM(a.generic_lower_bound_used) AS GNRC_LOWER_BOUND_USED
  , SUM(a.generic_upper_bound_used) AS GNRC_UPPER_BOUND_USED"""
        else:
            bounds_cols_audit_rpt = ""


        if self.params.product == 'ger':
            audit_pull_query = f"""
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
  `{{GMS ENR PRICING AUDIT REPORT}}` a
{self.params.process_gid_join}
  AND prcs.process_gid = a.process_gid
WHERE
  a.load_success = 'SUCCESS'
  {medd_ind_filter}
GROUP BY ALL
;
"""
        elif self.params.product in ['ucl', 'truecost', 'all']:
            audit_pull_query = f"""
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
  `{{GMS ENR PRICING AUDIT REPORT}}` a
{self.params.process_gid_join}
  AND prcs.process_gid = a.process_gid
WHERE
  a.load_success = 'SUCCESS'
  {medd_ind_filter}
GROUP BY ALL
;
"""

        return audit_pull_query
    
    def populate_pricing_run_review_query(self):
        """
        This function generates the script to Populate pricing approvals table
        :return: Populate Pricing approvals Query
        """
        
        pricing_ins_approval_query = f"""
{self.params.sql_query_header}
-- Entry will be loaded to {{GMS RUN REVIEW STUS}}, for tracking the approvals of pricing data

INSERT INTO
  `{{GMS RUN REVIEW STUS}}`
(customer_id, run_id, business_approval, data_science_approval, business_approver, data_science_approver,
  business_approval_ts, data_science_approval_ts, rec_ins_ts , rec_upd_ts , process_gid, filename)
SELECT DISTINCT
  customer_id, {self.params.run_id} AS run_id, True AS business_approval, CAST(NULL AS BOOL) AS data_science_approval, 'AutoApproval' AS business_approver, '' AS data_science_approver,
  CURRENT_TIMESTAMP() AS business_approval_ts, CAST(NULL AS TIMESTAMP) AS data_science_approval_ts, CURRENT_TIMESTAMP() AS rec_ins_ts, CURRENT_TIMESTAMP() AS rec_upd_ts,
  prcs.process_gid, '' AS filename
FROM
  `{{GMS ENR LP PRICE QC}}` src
  {self.params.process_gid_join}
WHERE run_id like 'CMPLP%'
  AND run_id NOT IN (SELECT DISTINCT run_id FROM `{{GMS RUN REVIEW STUS}}`)
;
"""
        return pricing_ins_approval_query
    
    def generate_pricing_qc_query(self) -> str:
        """
        Generate QC validation query for pricing data with proper error capturing.
        
        This function performs quality checks on the pricing data table created by generate_pricing_query().
        
        QC Checks performed:
        1. mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id is not null
        2. mac_gpi_cd = 14 chars, mac_gppc_cd = 8 chars, drug_id = 11 chars
        3. mac_list_id with MAC prefix has brnd_unt_cost_amt is NULL and gnrc_unt_cost_amt is not null
        4. mac_list_id with TRU or UCL prefix should have both pricing cols as not null
        5. final_mac_eff_dt should be lower than final_mac_exprn_dt (except 1-day difference for deactivation)
        6. final_mac_eff_dt should not be less than Current_Date (back-dating check)
        7. brnd_price_category validation against brnd_unt_cost_amt
        8. gnrc_price_category validation against gnrc_unt_cost_amt
        
        Args:
            qc_table_suffix: Suffix for QC rejects table name (default: "qc_rejects")
            
        Returns:
            SQL query string for QC validation, rejection capture, and pricing_sent_flag updates
        """
            
        pricing_qc_query = f"""
{self.params.sql_query_header}
-- Quality Control (QC) checks for pricing data from {self.params.pricing_tbl_nm}
-- QC rejects will be loaded to {self.params.pricing_qc_tbl_nm}
-- Failed records will have pricing_sent_flag updated to 'N' in the source table

-- Step 1: Truncate and populate QC rejects table
TRUNCATE TABLE `{self.params.pricing_qc_tbl_nm}`;

INSERT INTO `{self.params.pricing_qc_tbl_nm}` (
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  drug_id,
  brnd_unt_cost_amt,
  gnrc_unt_cost_amt,
  final_mac_eff_dt,
  final_mac_exprn_dt,
  run_id,
  product_name,
  process_gid,
  process_name,
  process_ts,
  brnd_price_category,
  gnrc_price_category,
  rejection_reason
)
WITH qc_evaluated AS (
  SELECT
    prc.customer_id,
    prc.mac_list_id,
    prc.mac_gpi_cd,
    prc.mac_gppc_cd,
    prc.drug_id,
    prc.brnd_unt_cost_amt,
    prc.gnrc_unt_cost_amt,
    prc.final_mac_eff_dt,
    prc.final_mac_exprn_dt,
    prc.run_id,
    prc.product_name,
    prc.process_gid,
    prc.process_name,
    prc.process_ts,
    prc.brnd_price_category,
    prc.gnrc_price_category,
    ARRAY_TO_STRING([
      -- QC Check 1: Null identifier validation
      CASE WHEN prc.mac_list_id IS NULL THEN 'MAC_LIST_ID is NULL' END,
      CASE WHEN prc.mac_gpi_cd IS NULL THEN 'MAC_GPI_CD is NULL' END,
      CASE WHEN prc.mac_gppc_cd IS NULL THEN 'MAC_GPPC_CD is NULL' END,
      CASE WHEN prc.drug_id IS NULL THEN 'DRUG_ID is NULL' END,
      
      -- QC Check 2: Length validation
      CASE WHEN LENGTH(TRIM(prc.mac_gpi_cd)) <> 14 THEN 'GPI length is not 14 characters' END,
      CASE WHEN LENGTH(TRIM(prc.mac_gppc_cd)) <> 8 THEN 'GPPC length is not 8 characters' END,
      CASE WHEN LENGTH(TRIM(prc.drug_id)) <> 11 THEN 'DRUG_ID length is not 11 characters' END,

      -- QC Check 3: Duplicate record validation based on natural key (customer_id, mac_list_id, mac_gpi_cd, mac_gppc_cd, drug_id)
      CASE WHEN COUNT(*) OVER (PARTITION BY prc.customer_id, prc.mac_list_id, prc.mac_gpi_cd, prc.mac_gppc_cd, prc.drug_id) > 1
           THEN 'Duplicate record based on natural key' END,
      
      -- QC Check 4: MAC pricing structure validation
      CASE WHEN SUBSTR(TRIM(prc.mac_list_id), 1, 3) = 'MAC' AND prc.brnd_unt_cost_amt IS NOT NULL 
           THEN 'MAC prefix should have NULL brand amount' END,
      CASE WHEN SUBSTR(TRIM(prc.mac_list_id), 1, 3) = 'MAC' AND prc.gnrc_unt_cost_amt IS NULL 
           THEN 'MAC prefix should have non-NULL generic amount' END,
      
      -- QC Check 5: TRU/UCL pricing structure validation
      CASE WHEN SUBSTR(TRIM(prc.mac_list_id), 1, 3) IN ('TRU', 'UCL') AND prc.brnd_unt_cost_amt IS NULL 
           THEN 'TRU/UCL prefix should have non-NULL brand amount' END,
      CASE WHEN SUBSTR(TRIM(prc.mac_list_id), 1, 3) IN ('TRU', 'UCL') AND prc.gnrc_unt_cost_amt IS NULL 
           THEN 'TRU/UCL prefix should have non-NULL generic amount' END,
      
      -- QC Check 6: Date logic validation
      CASE WHEN prc.final_mac_eff_dt >= prc.final_mac_exprn_dt 
                AND DATE_DIFF(prc.final_mac_eff_dt, prc.final_mac_exprn_dt, DAY) <> 1
           THEN 'Effective date is greater than expiration date' END,
      CASE WHEN prc.vcml_mac_eff_dt > CURRENT_DATE()
                AND prc.vcml_mac_eff_dt < prc.final_mac_eff_dt
           THEN 'Effective date is greater than existing VCML effective date - Generates Date Gap' END,
      CASE WHEN prc.vcml_mac_eff_dt > CURRENT_DATE()
                AND prc.final_mac_eff_dt < CURRENT_DATE()
                AND prc.final_mac_exprn_dt = DATE('2039-12-31')
           THEN 'Effective date generated is in past and existing VCML effective date is in future' END,
      
      -- QC Check 7: Back-dating validation
      CASE WHEN prc.final_mac_eff_dt < CURRENT_DATE()
                AND prc.process_name NOT LIKE '%New VCML%'
           THEN 'Effective date is in the past (back-dating detected)' END,
      
      -- QC Check 8: Brand price category consistency
      CASE WHEN prc.brnd_unt_cost_amt IS NULL AND prc.brnd_price_category IS NOT NULL
           THEN 'Brand amount is NULL but brand category is not NULL' END,
      CASE WHEN prc.brnd_unt_cost_amt IS NOT NULL AND prc.brnd_price_category IS NULL
           THEN 'Brand amount exists but brand category is NULL' END,
      CASE WHEN prc.brnd_price_category = 'Override' AND ( prc.brnd_price_ovrd_amt IS NULL OR prc.brnd_unt_cost_amt <> prc.brnd_price_ovrd_amt )
           THEN 'Brand category is Override but override amount is NULL or does not match brand amount' END,
      CASE WHEN prc.brnd_price_category = 'Floor' AND ( prc.floor_amt IS NULL OR prc.brnd_unt_cost_amt <> prc.floor_amt )
           THEN 'Brand category is Floor but floor amount is NULL or does not match brand amount' END,
      CASE WHEN prc.brnd_price_category = 'Cap' AND ( prc.cap_amt IS NULL OR prc.brnd_unt_cost_amt <> prc.cap_amt )
           THEN 'Brand category is Cap but cap amount is NULL or does not match brand amount' END,
      
      -- QC Check 9: Generic price category consistency
      CASE WHEN prc.gnrc_unt_cost_amt IS NULL AND prc.gnrc_price_category IS NOT NULL
           THEN 'Generic amount is NULL but generic category is not NULL' END,
      CASE WHEN prc.gnrc_unt_cost_amt IS NOT NULL AND prc.gnrc_price_category IS NULL
           THEN 'Generic amount exists but generic category is NULL' END,
      CASE WHEN prc.gnrc_price_category = 'Override' AND ( prc.gnrc_price_ovrd_amt IS NULL OR prc.gnrc_unt_cost_amt <> prc.gnrc_price_ovrd_amt )
           THEN 'Generic category is Override but override amount is NULL or does not match generic amount' END,
      CASE WHEN prc.gnrc_price_category = 'Floor' AND ( prc.floor_amt IS NULL OR prc.gnrc_unt_cost_amt <> prc.floor_amt )
           THEN 'Generic category is Floor but floor amount is NULL or does not match generic amount' END,
      CASE WHEN prc.gnrc_price_category = 'Cap' AND ( prc.cap_amt IS NULL OR prc.gnrc_unt_cost_amt <> prc.cap_amt )
           THEN 'Generic category is Cap but cap amount is NULL or does not match generic amount' END
    ], '; ') AS rejection_reason
  FROM 
    `{self.params.pricing_tbl_nm}` prc
  {self.params.process_gid_join}
    AND prcs.process_gid = prc.process_gid
)
SELECT
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  drug_id,
  brnd_unt_cost_amt,
  gnrc_unt_cost_amt,
  final_mac_eff_dt,
  final_mac_exprn_dt,
  run_id,
  product_name,
  process_gid,
  process_name,
  process_ts,
  brnd_price_category,
  gnrc_price_category,
  rejection_reason
FROM qc_evaluated
WHERE
  -- Only capture records that failed at least one QC check (rejection_reason is non-empty)
  rejection_reason <> ''
;

-- Step 2: Update pricing_sent_flag to 'N' for rejected records
UPDATE `{self.params.pricing_tbl_nm}` prc
SET pricing_sent_flag = 'N'
FROM
  `{self.params.pricing_qc_tbl_nm}` qc
WHERE
  prc.customer_id = qc.customer_id
  AND prc.mac_list_id = qc.mac_list_id
  AND prc.mac_gpi_cd = qc.mac_gpi_cd
  AND prc.mac_gppc_cd = qc.mac_gppc_cd
  AND prc.drug_id = qc.drug_id
  AND prc.final_mac_eff_dt = qc.final_mac_eff_dt
  AND prc.final_mac_exprn_dt = qc.final_mac_exprn_dt
  AND prc.process_gid = qc.process_gid
;

-- Step 3: Insert rejected records into history table for audit trail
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
  brnd_unt_cost_amt,
  gnrc_unt_cost_amt,
  final_mac_eff_dt,
  final_mac_exprn_dt,
  run_id,
  product_name,
  process_gid,
  process_name,
  process_ts,
  rejection_reason
FROM `{self.params.pricing_qc_tbl_nm}`;
"""

        return pricing_qc_query
    
    def generate_pricing_qc_summary(self, qc_table_suffix: str = "qc_rejects") -> str:
        """
        Generate QC summary report for pricing data validation.
        
        Args:
            qc_table_suffix: Suffix for QC rejects table name (default: "qc_rejects")
            
        Returns:
            SQL query string for QC summary report
        """
            
        qc_summary_query = f"""
{self.params.sql_query_header}
-- QC Summary Report for {self.params.pricing_tbl_nm}

SELECT 
  'QC_SUMMARY' AS report_type,
  '{self.client_segment}/{self.product}/{self.process_type}/{self.sub_process}' AS process_identifier,
  {self.params.run_id} AS run_id,
  
  -- Total counts
  (SELECT COUNT(*) FROM `{self.params.pricing_tbl_nm}` 
   WHERE run_id = {self.params.run_id}) AS total_records,
  
  (SELECT COUNT(*) FROM `{self.params.pricing_qc_tbl_nm}`) AS records_rejected,
  
  (SELECT COUNT(*) FROM `{self.params.pricing_tbl_nm}` 
   WHERE run_id = {self.params.run_id} 
     AND pricing_sent_flag = 'Y') AS records_accepted,
  
  -- Pass rate calculation
  ROUND(
    100.0 * SAFE_DIVIDE(
      (SELECT COUNT(*) FROM `{self.params.pricing_tbl_nm}` 
       WHERE run_id = {self.params.run_id} AND pricing_sent_flag = 'Y'),
      (SELECT COUNT(*) FROM `{self.params.pricing_tbl_nm}` 
       WHERE run_id = {self.params.run_id})
    ),
    2
  ) AS pass_rate_percent,
  
  -- Individual QC failure counts (by parsing rejection_reason)
  SUM(CASE WHEN rejection_reason LIKE '%NULL%' THEN 1 ELSE 0 END) AS null_identifier_failures,
  SUM(CASE WHEN rejection_reason LIKE '%length%' THEN 1 ELSE 0 END) AS length_validation_failures,
  SUM(CASE WHEN rejection_reason LIKE '%MAC prefix%' THEN 1 ELSE 0 END) AS mac_structure_failures,
  SUM(CASE WHEN rejection_reason LIKE '%TRU/UCL prefix%' THEN 1 ELSE 0 END) AS tru_ucl_structure_failures,
  SUM(CASE WHEN rejection_reason LIKE '%Effective date%' THEN 1 ELSE 0 END) AS date_logic_failures,
  SUM(CASE WHEN rejection_reason LIKE '%back-dating%' THEN 1 ELSE 0 END) AS back_dating_failures,
  SUM(CASE WHEN rejection_reason LIKE '%Brand%category%' OR rejection_reason LIKE '%brand%category%' THEN 1 ELSE 0 END) AS brand_category_failures,
  SUM(CASE WHEN rejection_reason LIKE '%Generic%category%' OR rejection_reason LIKE '%generic%category%' THEN 1 ELSE 0 END) AS generic_category_failures,
  
  CURRENT_TIMESTAMP() AS summary_generated_timestamp
  
FROM `{self.params.pricing_qc_tbl_nm}`
GROUP BY ALL;
"""
        
        return qc_summary_query
    
    def generate_crosswalk_file_level_rejects_query(self) -> str:
        """
        Generate the file-level QC validation query for the VCML change template staging table.

        This method returns the SQL that:
          1. Truncates the crosswalk rejection work table.
          2. Evaluates every row in the VCML change template staging table against
             field-level rules (null checks, format checks, prefix mismatches,
             scale-factor range violations, and transaction-type code mismatches).
          3. Inserts all rows that fail at least one rule into the rejection work table,
             joining to the active process GID via self.params.process_gid_join.

        Intended for use with process_type='core_data' / sub_process='crosswalk'.

        Returns:
            SQL query string (table placeholders are resolved at execution time by
            the executor via table_dict / .format(**table_dict)).
        """
        query = f"""
{self.params.sql_query_header}
-- File-level QC validation for VCML Change Template staging table.
-- Rejected records are inserted into the crosswalk rejection work table.

TRUNCATE TABLE `{{PRC VCML CHANGE TEMP REJ WR}}`;


INSERT INTO `{{PRC VCML CHANGE TEMP REJ WR}}`
(
  row_id, change_type_cd, change_type, customer_id, chnl_ind, customer_name,
  vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new,
  scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, comments,
  rejection_reason, brand_generic_cd, product_id_old,
  product_id_new, fle_nme,
  cnf_rec_insrt_ts, process_gid, client_segment
)
SELECT * FROM (
  SELECT
    stg.row_id,
    change_type_cd, change_type, customer_id, chnl_ind, customer_name,
    vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new,
    scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, comments,
    COALESCE(null_cust_id, '')        || COALESCE(null_chnl_ind, '')            || COALESCE(null_vcml_id, '')        || COALESCE(null_cust_name, '') ||
    COALESCE(vcml_id_length_gt_10, '') || COALESCE(vcml_id_cust_id_mismatch, '') || COALESCE(clone_vcml_cust_id_mismatch, '') ||
    COALESCE(inv_sf_old, '')           || COALESCE(inv_sf_new, '')               || COALESCE(sf_lt_50percent, '')     || COALESCE(sf_gt_150percent, '') ||
    COALESCE(incorr_base_mac_old, '')  || COALESCE(incorr_base_mac_new, '')      ||
    COALESCE(base_mac_old_prefix_mismatch, '') || COALESCE(base_mac_new_prefix_mismatch, '') ||
    COALESCE(inv_lp_client, '')        || COALESCE(inv_clone_vcml, '')           || COALESCE(clone_vcml_prefix_mismatch, '') || COALESCE(incorr_transaction_type, '')
      AS rejection_reason,
    CAST(NULL AS STRING) AS brand_generic_cd,
    chnl_ind                           AS product_id_old,
    product_id_new,
    fle_nme                            AS fle_nme,
    CURRENT_TIMESTAMP()                AS cnf_rec_insrt_ts,
    prcs.process_gid,
    qc.client_segment                  AS client_segment
  FROM (
    SELECT
      stg.*
      , CASE WHEN COALESCE(TRIM(stg.customer_id),   '') = '' THEN 'MISSING CUSTOMER_ID | '   END AS null_cust_id
      , CASE WHEN COALESCE(TRIM(stg.chnl_ind),      '') = '' THEN 'MISSING CHNL_IND | '      END AS null_chnl_ind
      , CASE WHEN COALESCE(TRIM(stg.vcml_id),       '') = '' THEN 'MISSING VCML_ID | '       END AS null_vcml_id
      , CASE WHEN COALESCE(TRIM(stg.customer_name), '') = '' THEN 'MISSING CUSTOMER_NAME | ' END AS null_cust_name
      , CASE WHEN LENGTH(stg.vcml_id) > 10 THEN 'VCML_ID LENGTH > 10 | ' END AS vcml_id_length_gt_10
      , CASE WHEN SUBSTR(stg.vcml_id, 4, LENGTH(TRIM(stg.customer_id))) <> TRIM(stg.customer_id)
             THEN 'VCML_ID AND CUSTOMER_ID MISMATCH | ' END AS vcml_id_cust_id_mismatch
      , CASE WHEN COALESCE(TRIM(stg.clone_vcml), '') <> ''
               AND SUBSTR(stg.clone_vcml, 4, LENGTH(TRIM(stg.customer_id))) <> TRIM(stg.customer_id)
             THEN 'CLONE_VCML AND CUSTOMER_ID MISMATCH | ' END AS clone_vcml_cust_id_mismatch
      , CASE WHEN COALESCE(TRIM(CAST(stg.scale_factor_old AS STRING)), '') <> ''
               AND LENGTH(TRIM(CAST(CAST(stg.scale_factor_old / 100 AS INT64) AS STRING))) > 1
             THEN 'INVALID Old Scale Factor | ' END AS inv_sf_old
      , CASE WHEN COALESCE(TRIM(CAST(stg.scale_factor_new AS STRING)), '') <> ''
               AND LENGTH(TRIM(CAST(CAST(stg.scale_factor_new / 100 AS INT64) AS STRING))) > 1
             THEN 'INVALID New Scale Factor | ' END AS inv_sf_new
      , CASE WHEN SAFE_CAST(stg.scale_factor_new AS FLOAT64) / 100 < 0.5
             THEN 'SCALE_FACTOR_NEW LESS THAN 0.5 | ' END AS sf_lt_50percent
      , CASE WHEN SAFE_CAST(stg.scale_factor_new AS FLOAT64) / 100 > 1.5
             THEN 'SCALE_FACTOR_NEW GREATER THAN 1.5 | ' END AS sf_gt_150percent
      , CASE WHEN COALESCE(TRIM(stg.base_mac_list_id_old), '') <> ''
               AND SUBSTR(TRIM(stg.base_mac_list_id_old), 1, 3) NOT IN ('MAC', 'TRU', 'UCL')
             THEN 'BASE_MAC_LIST_ID_OLD FORMAT INCORRECT | ' END AS incorr_base_mac_old
      , CASE WHEN COALESCE(TRIM(stg.base_mac_list_id_new), '') <> ''
               AND SUBSTR(TRIM(stg.base_mac_list_id_new), 1, 3) NOT IN ('MAC', 'TRU', 'UCL')
             THEN 'BASE_MAC_LIST_ID_NEW FORMAT INCORRECT | ' END AS incorr_base_mac_new
      , CASE WHEN COALESCE(TRIM(stg.base_mac_list_id_old), '') <> ''
               AND SUBSTR(TRIM(stg.base_mac_list_id_old), 1, 3) <> SUBSTR(TRIM(stg.vcml_id), 1, 3)
             THEN 'BASE_MAC_LIST_ID_OLD AND VCML_ID PREFIX MISMATCH | ' END AS base_mac_old_prefix_mismatch
      , CASE WHEN COALESCE(TRIM(stg.base_mac_list_id_new), '') <> ''
               AND SUBSTR(TRIM(stg.base_mac_list_id_new), 1, 3) <> SUBSTR(TRIM(stg.vcml_id), 1, 3)
             THEN 'BASE_MAC_LIST_ID_NEW AND VCML_ID PREFIX MISMATCH | ' END AS base_mac_new_prefix_mismatch
      , CASE WHEN COALESCE(TRIM(stg.lp_client), '') <> ''
               AND UPPER(stg.lp_client) NOT IN ('Y', 'N', 'YES', 'NO')
             THEN 'INVALID LP_CLIENT VALUE | ' END AS inv_lp_client
      , CASE WHEN COALESCE(TRIM(stg.clone_vcml), '') <> ''
               AND SUBSTR(TRIM(stg.clone_vcml), 1, 3) NOT IN ('MAC', 'TRU', 'UCL')
             THEN 'INVALID CLONE_VCML | ' END AS inv_clone_vcml
      , CASE WHEN COALESCE(TRIM(stg.clone_vcml), '') <> ''
               AND SUBSTR(TRIM(stg.clone_vcml), 1, 3) <> SUBSTR(TRIM(stg.vcml_id), 1, 3)
             THEN 'CLONE_VCML AND VCML_ID PREFIX MISMATCH | ' END AS clone_vcml_prefix_mismatch
      , CASE WHEN (
              (UPPER(TRIM(stg.change_type)) = 'BASE MAC CHANGE'      AND TRIM(stg.change_type_cd) <> '1')
           OR (UPPER(TRIM(stg.change_type)) = 'SCALE FACTOR CHANGE'  AND TRIM(stg.change_type_cd) <> '2')
           OR (UPPER(TRIM(stg.change_type)) = 'CREATE A NEW VCML'    AND TRIM(stg.change_type_cd) <> '3')
           OR (UPPER(TRIM(stg.change_type)) = 'VCML DEACTIVATION'    AND TRIM(stg.change_type_cd) <> '4')
           OR (UPPER(TRIM(stg.change_type)) = 'PRODUCT ID CHANGE'    AND TRIM(stg.change_type_cd) <> '5')
           OR (UPPER(TRIM(stg.change_type)) = 'VCML REACTIVATION'    AND TRIM(stg.change_type_cd) <> '6')
           ) THEN 'INCORRECT TRANSACTION_TYPE | ' END AS incorr_transaction_type
    FROM `{{PRC VCML CHANGE TEMPLATE STG}}` stg
  ) qc
  {self.params.process_gid_join}
)
WHERE rejection_reason <> ''
;
"""
        return query

    def generate_crosswalk_row_level_rejects_query(self) -> str:
        """
        Generate the row-level (transaction-type) QC validation query for the VCML change
        template staging table.

        Evaluates every staged record against per-transaction-type business rules
        (e.g. null field checks, reference-table lookups, clone VCML validation,
        drug-count thresholds, retired base-MAC checks) and inserts all failing rows
        into the crosswalk rejection work table alongside the active process GID.

        Transaction type codes covered:
          1 = BASE MAC CHANGE      2 = SCALE FACTOR CHANGE  3 = CREATE A NEW VCML
          4 = VCML DEACTIVATION    5 = PRODUCT ID CHANGE    6 = VCML REACTIVATION

        Intended for use with process_type='core_data' / sub_process='crosswalk'.

        Returns:
            SQL query string (table placeholders resolved at runtime via .format(**table_dict)).
        """
        query = f"""
{self.params.sql_query_header}
-- Row-level (transaction-type) QC validation for VCML Change Template staging table.
-- Rejected records are inserted into the crosswalk rejection work table.

INSERT INTO `{{PRC VCML CHANGE TEMP REJ WR}}`
(
  row_id, change_type_cd, change_type, customer_id, chnl_ind, customer_name,
  vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new,
  scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, comments,
  rejection_reason, brand_generic_cd, product_id_old,
  product_id_new, fle_nme,
  cnf_rec_insrt_ts, process_gid, client_segment
)
SELECT * FROM (
  -- =============================================================================
  -- PART 2: TRANSACTION-TYPE QCs (Combined with Common CASE Statements)
  --
  -- Transaction Type Codes:
  --   1 = BASE MAC CHANGE (BMC)       2 = SCALE FACTOR CHANGE (SFC)
  --   3 = CREATE A NEW VCML (NEW)     4 = VCML DEACTIVATION (DEACT)
  --   5 = PRODUCT ID CHANGE (PROD)    6 = VCML REACTIVATION (REACT)
  -- =============================================================================
  WITH
  -- ---------------------------------------------------------------------------
  -- Reference Data (Shared across all transaction types)
  -- ---------------------------------------------------------------------------
  vcml_ref_active AS (
    SELECT vcml_id, customer_id, base_mac_list_id, scale_factor
    FROM `{{GDP ENRV VCML REF}}`
    WHERE rec_curr_ind = 'Y'
    GROUP BY vcml_id, customer_id, base_mac_list_id, scale_factor
  ),
  vcml_ref_all AS (
    SELECT vcml_id, base_mac_list_id, MAX(rec_curr_ind) AS rec_curr_ind
    FROM `{{GDP ENRV VCML REF}}`
    GROUP BY vcml_id, base_mac_list_id
  ),
  drug_counts AS (
    SELECT mac_list_id, no_of_active_pricing_points AS num_prices
    FROM `{{GDP ENRV MACLIST PRC CNTS}}`
  ),
  rxclaim_mac_lists AS (
    SELECT mac_list_id
    FROM `{{GDP ENRV MACLIST PRC CNTS}}`
    GROUP BY mac_list_id
  ),
  retired_base_macs AS (
    SELECT base_mac_list_id
    FROM `{{GDP ENRV RETIRED BASE MACS}}`
  ),
  -- ---------------------------------------------------------------------------
  -- Main QC Query: All Transaction Types with Conditional CASE Statements
  -- ---------------------------------------------------------------------------
  transaction_qc AS (
    SELECT
      stg.row_id,
      stg.change_type_cd,
      stg.change_type,
      stg.customer_id,
      stg.chnl_ind,
      stg.customer_name,
      stg.vcml_id,
      stg.base_mac_list_id_old,
      stg.scale_factor_old,
      stg.base_mac_list_id_new,
      stg.scale_factor_new,
      stg.process_date,
      stg.floor_ind,
      stg.lp_client,
      stg.clone_vcml,
      stg.comments,
      stg.fle_nme,
      stg.product_id_new,
      stg.client_segment,
      UPPER(TRIM(stg.change_type)) AS change_type_normalized,

      -- QC #1: BASE_MAC_LIST_ID_OLD IS NULL (Type 1, 2)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) IN ('BASE MAC CHANGE', 'SCALE FACTOR CHANGE')
          AND COALESCE(TRIM(stg.base_mac_list_id_old), '') = ''
        THEN 'BASE_MAC_LIST_ID_OLD IS NULL | '
      END AS qc_null_base_mac_old,

      -- QC #2: BASE_MAC_LIST_ID_NEW IS NULL (Type 1, 3)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) IN ('BASE MAC CHANGE', 'CREATE A NEW VCML')
          AND COALESCE(TRIM(stg.base_mac_list_id_new), '') = ''
        THEN 'BASE_MAC_LIST_ID_NEW IS NULL | '
      END AS qc_null_base_mac_new,

      -- QC #3: BASE_MAC_LIST_ID_OLD AND NEW ARE SAME (Type 1)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) = 'BASE MAC CHANGE'
          AND stg.base_mac_list_id_new = stg.base_mac_list_id_old
        THEN 'BASE_MAC_LIST_ID_OLD AND NEW ARE SAME | '
      END AS qc_same_base_mac,

      -- QC #4: SCALE_FACTOR_OLD IS NULL (Type 1, 2)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) IN ('BASE MAC CHANGE', 'SCALE FACTOR CHANGE')
          AND COALESCE(TRIM(CAST(stg.scale_factor_old AS STRING)), '') = ''
        THEN 'SCALE_FACTOR_OLD IS NULL | '
      END AS qc_null_sf_old,

      -- QC #5: SCALE_FACTOR_NEW IS NULL (Type 1, 2, 3)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) IN ('BASE MAC CHANGE', 'SCALE FACTOR CHANGE', 'CREATE A NEW VCML')
          AND COALESCE(TRIM(CAST(stg.scale_factor_new AS STRING)), '') = ''
        THEN 'SCALE_FACTOR_NEW IS NULL | '
      END AS qc_null_sf_new,

      -- QC #6: VCML_ID DOES NOT EXIST IN REF TABLE (Type 1, 2, 4, 5, 6)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) IN ('BASE MAC CHANGE', 'SCALE FACTOR CHANGE', 'VCML DEACTIVATION', 'PRODUCT ID CHANGE', 'VCML REACTIVATION')
          AND ref_active.vcml_id IS NULL
          AND ref_all.vcml_id IS NULL
        THEN 'VCML_ID DOES NOT EXIST IN REF TABLE | '
      END AS qc_vcml_not_in_ref,

      -- QC #7: VCML_ID ALREADY EXISTS IN REF TABLE (Type 3)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) = 'CREATE A NEW VCML'
          AND ref_active.vcml_id IS NOT NULL
        THEN 'VCML_ID ALREADY EXISTS IN REF TABLE | '
      END AS qc_vcml_already_in_ref,

      -- QC #8: FLOOR_IND IS NULL (Type 1, 2, 3)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) IN ('BASE MAC CHANGE', 'SCALE FACTOR CHANGE', 'CREATE A NEW VCML')
          AND COALESCE(TRIM(stg.floor_ind), '') = ''
        THEN 'FLOOR_IND IS NULL | '
      END AS qc_null_floor_ind,

      -- QC #9: VCML_ID NOT POPULATED (LESS THAN 10 DRUGS) (Type 1, 2)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) IN ('BASE MAC CHANGE', 'SCALE FACTOR CHANGE')
          AND ml.mac_list_id IS NOT NULL
          AND ml.num_prices < 10
        THEN 'VCML_ID NOT POPULATED (LESS THAN 10 DRUGS) | '
      END AS qc_no_drugs_vcml_id,

      -- QC #10: BASE_MAC_LIST_ID IS RETIRED (Type 1, 2, 3)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) IN ('BASE MAC CHANGE', 'SCALE FACTOR CHANGE', 'CREATE A NEW VCML')
          AND (ret_old.base_mac_list_id IS NOT NULL OR ret_new.base_mac_list_id IS NOT NULL)
        THEN 'BASE_MAC_LIST_ID IS RETIRED | '
      END AS qc_ret_base_mac,

      -- QC #11: BASE_MAC_LIST_ID MISMATCH WITH REFERENCE (Type 2)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) = 'SCALE FACTOR CHANGE'
          AND ref_active.vcml_id IS NOT NULL
          AND stg.base_mac_list_id_old <> ref_active.base_mac_list_id
        THEN 'BASE_MAC_LIST_ID MISMATCH | '
      END AS qc_base_mac_mismatch,

      -- QC #12: INVALID CLONE_VCML — NOT IN REF TABLE (Type 2, 3)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) IN ('SCALE FACTOR CHANGE', 'CREATE A NEW VCML')
          AND stg.clone_vcml IS NOT NULL
          AND clone_ref.vcml_id IS NULL
        THEN 'INVALID CLONE_VCML | '
      END AS qc_inv_clone_vcml,

      -- QC #13: CLONE_VCML HAS LESS THAN 10 DRUGS (Type 2, 3)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) IN ('SCALE FACTOR CHANGE', 'CREATE A NEW VCML')
          AND stg.clone_vcml IS NOT NULL
          AND clone_ref.vcml_id IS NOT NULL
          AND (clone_ml.mac_list_id IS NULL OR clone_ml.num_prices < 10)
        THEN 'CLONE_VCML HAS LESS THAN 10 DRUGS | '
      END AS qc_no_drugs_clone_vcml,

      -- QC #14: BASE_MAC / SCALE_FACTOR DOES NOT MATCH CLONE_VCML (Type 2, 3)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) = 'SCALE FACTOR CHANGE'
          AND stg.clone_vcml IS NOT NULL
          AND stg.base_mac_list_id_old <> clone_ref.base_mac_list_id
        THEN 'BASE_MAC_LIST_ID DOES NOT MATCH CLONE_VCML | '
        WHEN UPPER(TRIM(stg.change_type)) = 'CREATE A NEW VCML'
          AND stg.clone_vcml IS NOT NULL
          AND (stg.base_mac_list_id_new <> clone_ref.base_mac_list_id
               OR stg.scale_factor_new <> clone_ref.scale_factor)
        THEN 'BASE_MAC_LIST_ID OR SCALE_FACTOR DOES NOT MATCH CLONE_VCML | '
      END AS qc_clone_mismatch,

      -- QC #15: VCML_ID NOT CREATED IN RXCLAIM (Type 3)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) = 'CREATE A NEW VCML'
          AND rxc.mac_list_id IS NULL
        THEN 'VCML_ID NOT CREATED IN RXCLAIM | '
      END AS qc_no_vcml_id_rxc,

      -- QC #16: VCML_ID IS ALREADY ACTIVE IN REF TABLE (Type 6)
      CASE
        WHEN UPPER(TRIM(stg.change_type)) = 'VCML REACTIVATION'
          AND ref_all.rec_curr_ind = 'Y'
        THEN 'VCML_ID IS ALREADY ACTIVE IN REF TABLE | '
      END AS qc_vcml_already_active

    FROM `{{PRC VCML CHANGE TEMPLATE STG}}` stg
    LEFT JOIN vcml_ref_active ref_active  ON ref_active.vcml_id  = stg.vcml_id
    LEFT JOIN vcml_ref_all    ref_all     ON ref_all.vcml_id      = stg.vcml_id
    LEFT JOIN vcml_ref_active clone_ref   ON clone_ref.vcml_id    = stg.clone_vcml
    LEFT JOIN drug_counts     ml          ON ml.mac_list_id        = stg.vcml_id
    LEFT JOIN drug_counts     clone_ml    ON clone_ml.mac_list_id  = stg.clone_vcml
    LEFT JOIN rxclaim_mac_lists rxc       ON rxc.mac_list_id       = stg.vcml_id
    LEFT JOIN retired_base_macs ret_old   ON ret_old.base_mac_list_id = stg.base_mac_list_id_old
    LEFT JOIN retired_base_macs ret_new   ON ret_new.base_mac_list_id = stg.base_mac_list_id_new
    WHERE UPPER(TRIM(stg.change_type)) IN (
      'BASE MAC CHANGE', 'SCALE FACTOR CHANGE', 'CREATE A NEW VCML',
      'VCML DEACTIVATION', 'PRODUCT ID CHANGE', 'VCML REACTIVATION'
    )
  )
  -- ===========================================================================
  -- Final Output: Combine all QC results and filter rejections
  -- ===========================================================================
  SELECT
    row_id, change_type_cd, change_type, customer_id, chnl_ind, customer_name,
    vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new,
    scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, comments,
    RTRIM(
      CONCAT(
        COALESCE(qc_null_base_mac_old,    ''), COALESCE(qc_null_base_mac_new,    ''),
        COALESCE(qc_same_base_mac,        ''), COALESCE(qc_null_sf_old,          ''),
        COALESCE(qc_null_sf_new,          ''), COALESCE(qc_vcml_not_in_ref,      ''),
        COALESCE(qc_vcml_already_in_ref,  ''), COALESCE(qc_null_floor_ind,       ''),
        COALESCE(qc_no_drugs_vcml_id,     ''), COALESCE(qc_ret_base_mac,         ''),
        COALESCE(qc_base_mac_mismatch,    ''), COALESCE(qc_inv_clone_vcml,       ''),
        COALESCE(qc_no_drugs_clone_vcml,  ''), COALESCE(qc_clone_mismatch,       ''),
        COALESCE(qc_no_vcml_id_rxc,       ''), COALESCE(qc_vcml_already_active,  '')
      ),
      ' | '
    ) AS rejection_reason,
    CAST(NULL AS STRING) AS brand_generic_cd,
    chnl_ind       AS product_id_old,
    product_id_new,
    fle_nme        AS fle_nme,
    CURRENT_TIMESTAMP() AS cnf_rec_insrt_ts,
    prcs.process_gid,
    transaction_qc.client_segment AS client_segment
  FROM transaction_qc
  {self.params.process_gid_join}
  WHERE
    COALESCE(qc_null_base_mac_old,   '') <> '' OR COALESCE(qc_null_base_mac_new,   '') <> ''
    OR COALESCE(qc_same_base_mac,    '') <> '' OR COALESCE(qc_null_sf_old,         '') <> ''
    OR COALESCE(qc_null_sf_new,      '') <> '' OR COALESCE(qc_vcml_not_in_ref,     '') <> ''
    OR COALESCE(qc_vcml_already_in_ref, '') <> '' OR COALESCE(qc_null_floor_ind,   '') <> ''
    OR COALESCE(qc_no_drugs_vcml_id, '') <> '' OR COALESCE(qc_ret_base_mac,        '') <> ''
    OR COALESCE(qc_base_mac_mismatch,'') <> '' OR COALESCE(qc_inv_clone_vcml,      '') <> ''
    OR COALESCE(qc_no_drugs_clone_vcml, '') <> '' OR COALESCE(qc_clone_mismatch,   '') <> ''
    OR COALESCE(qc_no_vcml_id_rxc,   '') <> '' OR COALESCE(qc_vcml_already_active, '') <> ''
)
;
"""
        return query

    def generate_crosswalk_cascade_customer_rejects_query(self) -> str:
        """
        Generate the cascade-rejection query that moves all remaining staged records
        for any customer who had at least one row-level rejection into the rejection
        work table, flagged as 'Rejected due Customer_ID Failed QC'.

        This ensures that if any single record for a customer fails row-level QC,
        the entire customer's batch is quarantined.

        Intended for use with process_type='core_data' / sub_process='crosswalk',
        executed immediately after generate_crosswalk_row_level_rejects_query().

        Returns:
            SQL query string (table placeholders resolved at runtime via .format(**table_dict)).
        """
        query = f"""
{self.params.sql_query_header}
-- Cascade rejection: move all remaining staged records for customers that failed
-- row-level QC into the crosswalk rejection work table.

INSERT INTO `{{PRC VCML CHANGE TEMP REJ WR}}`
(
  row_id, change_type_cd, change_type, customer_id, chnl_ind, customer_name,
  vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new,
  scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, comments,
  rejection_reason, brand_generic_cd, product_id_old,
  product_id_new, fle_nme,
  cnf_rec_insrt_ts, process_gid, client_segment
)
SELECT
  row_id, change_type_cd, change_type, customer_id, chnl_ind, customer_name,
  vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new,
  scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, comments,
  'Rejected due Customer_ID Failed QC' AS rejection_reason,
  brand_generic_cd, product_id_old,
  product_id_new, fle_nme,
  cnf_rec_insrt_ts, process_gid, client_segment
FROM `{{PRC VCML CHANGE TEMPLATE STG}}`
WHERE row_id NOT IN (SELECT row_id FROM `{{PRC VCML CHANGE TEMP REJ WR}}`)
  AND customer_id IN (
    SELECT DISTINCT customer_id FROM `{{PRC VCML CHANGE TEMP REJ WR}}`
  )
;
"""
        return query

    def generate_crosswalk_rejects_to_history_query(self) -> str:
        """
        Generate the query that copies all records from the crosswalk rejection work
        table into the permanent crosswalk rejection history table for audit and
        long-term tracking.

        Intended for use with process_type='core_data' / sub_process='crosswalk',
        executed as the final step of the row-level QC pipeline.

        Returns:
            SQL query string (table placeholders resolved at runtime via .format(**table_dict)).
        """
        query = f"""
{self.params.sql_query_header}
-- Move all rejected records from the crosswalk rejection work table to the history table.

INSERT INTO `{{PRC VCML CHANGE TEMP REJ HIST}}`
(
  row_id, change_type_cd, change_type, customer_id, chnl_ind, customer_name,
  vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new,
  scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, comments,
  rejection_reason, brand_generic_cd, product_id_old,
  product_id_new, fle_nme,
  cnf_rec_insrt_ts, process_gid, client_segment, rec_add_ts
)
SELECT
  row_id, change_type_cd, change_type, customer_id, chnl_ind, customer_name,
  vcml_id, base_mac_list_id_old, scale_factor_old, base_mac_list_id_new,
  scale_factor_new, process_date, floor_ind, lp_client, clone_vcml, comments,
  rejection_reason, brand_generic_cd, product_id_old,
  product_id_new, fle_nme,
  cnf_rec_insrt_ts, process_gid, client_segment,
  CURRENT_TIMESTAMP() AS rec_add_ts
FROM `{{PRC VCML CHANGE TEMP REJ WR}}`
;
"""
        return query

    def generate_pricing_qc_failures_detail(self, qc_table_suffix: str = "qc_rejects") -> str:
        """
        Generate detailed report of QC failures for pricing data.
        
        Args:
            qc_table_suffix: Suffix for QC rejects table name (default: "qc_rejects")
            
        Returns:
            SQL query string for detailed QC failure report
        """
        
        qc_failures_detail_query = f"""
{self.params.sql_query_header}
-- QC Failures Detail Report for {self.params.pricing_tbl_nm}

SELECT 
  'QC_FAILURES_DETAIL' AS report_type,
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  mac_gppc_cd,
  drug_id,
  brnd_unt_cost_amt,
  gnrc_unt_cost_amt,
  final_mac_eff_dt,
  final_mac_exprn_dt,
  brnd_price_category,
  gnrc_price_category,
  product_name,
  
  -- Categorize failure types for easier analysis
  CASE 
    WHEN rejection_reason LIKE '%NULL%' THEN 'NULL_IDENTIFIERS'
    WHEN rejection_reason LIKE '%length%' THEN 'LENGTH_VALIDATION'
    WHEN rejection_reason LIKE '%MAC prefix%' THEN 'MAC_STRUCTURE'
    WHEN rejection_reason LIKE '%TRU/UCL prefix%' THEN 'TRU_UCL_STRUCTURE'
    WHEN rejection_reason LIKE '%Effective date%' THEN 'DATE_LOGIC'
    WHEN rejection_reason LIKE '%back-dating%' THEN 'BACK_DATING'
    WHEN rejection_reason LIKE '%Brand%category%' OR rejection_reason LIKE '%brand%category%' THEN 'BRAND_CATEGORY'
    WHEN rejection_reason LIKE '%Generic%category%' OR rejection_reason LIKE '%generic%category%' THEN 'GENERIC_CATEGORY'
    ELSE 'OTHER'
  END AS failure_category,
  
  rejection_reason AS detailed_failure_reason,
  run_id,
  process_gid,
  process_name,
  process_ts
  
FROM `{self.params.pricing_qc_tbl_nm}`
ORDER BY 
  customer_id,
  mac_list_id,
  mac_gpi_cd,
  failure_category;
"""
        
        return qc_failures_detail_query
    
    


# =============================================================================
# FACTORY FUNCTIONS
# =============================================================================

def create_pricing_generator(
    client_segment: str,
    product: str,
    process_type: str,
    sub_process: str,
    **kwargs
) -> PricingGenerator:
    """
    Factory function to create a PricingGenerator.
    
    This is the recommended entry point for using the pricing generator.
    
    Example:
        generator = create_pricing_generator(
            client_segment="caremark",
            product="ger",
            process_type="imp_model",
            sub_process="type1",
            cloning=True
        )
    """
    return PricingGenerator(
        client_segment=client_segment,
        product=product,
        process_type=process_type,
        sub_process=sub_process,
        **kwargs
    )


def get_valid_combinations(client_segment: str = None) -> Dict[str, Any]:
    """
    Get valid Client Segment/Product/Process/SubProcess combinations.
    
    Args:
        client_segment: Optional - filter by specific Client Segment
        
    Returns:
        Dictionary of valid combinations
    """
    if client_segment:
        return PricingGenerator.VALID_COMBINATIONS.get(client_segment.lower(), {})
    return PricingGenerator.VALID_COMBINATIONS




# =============================================================================
# EXAMPLE USAGE
# =============================================================================

if __name__ == "__main__":
    
    try:
        # generator = create_pricing_generator(client_segment="caremark", product="ucl", process_type="imp_model", sub_process="type3", cloning=True, use_bounds=False)
        generator = create_pricing_generator(client_segment="all", product="all", process_type="imp_model", sub_process="type3", cloning=True, use_bounds=False)
        # column_preview = generator.preview_columns()
            
        # print("Pricing Query:")
        # print(generator.generate_pricing_query())
        print(generator.generate_pricing_deactivate_query())
        # print(generator.generate_process_gid())
        # print(generator.generate_process_audit_log(process_step="Insert into audit log"))
        # print(generator.update_process_audit_log(process_step="Insert into audit log"))
        # print(generator.update_process_gid())
        # print(generator.generate_vcml_reference_update_query())
        # print(generator.generate_vcml_reference_work_update_query())

    except Exception as e:
        print(f"Error: {e}")