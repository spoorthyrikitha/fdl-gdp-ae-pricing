#!/usr/bin/env python
# coding: utf-8
"""
### =============================================
###
### Script Name: unified_pricing_egress_file_split.py
###
### Description: Egress file split for unified pricing.
###
###   Reads a fully-priced BigQuery table (or views) via Spark,
###   sorts it, respects composite-key group boundaries, and writes
###   fixed-width chunk files to GCS using the suffix control tables.
###
###   Behaviour is split by product:
###     • product == "ger"  → export the underlying pricing table directly
###                           (same behaviour as rxclaim_split.py)
###     • any other product → derive the MAC and Non-MAC RxClaim views
###                           from the PricingGenerator naming convention,
###                           check each for records, and export whichever
###                           views are non-empty (mac_rxc and/or non_mac_rxc)
###
### Version: 1.0
###
### Date: 03-Apr-2026
###
### Author: Nagaraj Pethe
###
### ==============================================
"""

import os
import sys
import pyspark
from pyspark import SparkContext
sc = SparkContext.getOrCreate()
from gms_unified_pricing_executor import PricingExecutor

import pandas as pd

# Environment setup
if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
else:
    os.chdir("/home/nagaraj_pethe/workStation/PyFrameWork/fdl-gdp-ae-pricing/src/works/unified_pricing")
    sys.path.insert(0, '../../dataprocessing')

from analyticProcUtil import AnalyticProcessor, FDPAnalyzer
from fdpPySparkUtil import fdpPySparkConfig, fdpPySparkOps
from pandasUtil import pandasOps
from pysparkUtil import pysparkOps
from xlsxUtil import xlsxOps
from teradataUtil import teradataOps
from helperUtil import helperOps
from rdbmsUtil import rdbmsOps

conf = fdpPySparkConfig()
ops = fdpPySparkOps()
ops.startOps(conf)
pdOps = pandasOps()
pyOps = pysparkOps()
xOps = xlsxOps()
teraOps = teradataOps()
hpOps = helperOps()
dbOps = rdbmsOps()

hiveContext = ops.getHiveContext()
sc = ops.getSparkContext()

if os.path.exists('libs.zip'):
    sc.addPyFile("libs.zip")
    sys.path.insert(0, 'libs.zip')
else:
    sys.path.insert(0, '../../libs')

if os.path.exists('works.zip'):
    sc.addPyFile("works.zip")
    sys.path.insert(0, 'works.zip')

if os.path.exists('conf.zip'):
    sys.path.insert(0, 'conf.zip')
    sc.addPyFile("conf.zip")
else:
    sys.path.insert(0, '../../conf/sndbx')


def _count_rows(executor, fq_table):
    """Return the row count of a fully-qualified BQ table or view."""
    result = executor.execute_query(
        f"SELECT COUNT(*) AS cnt FROM `{fq_table}`",
        f"Row count check: {fq_table}"
    )
    return [row['cnt'] for row in result][0]


class unified_pricing_egress_file_split(FDPAnalyzer):

    def processData(self, my_dict):
        self.jobTracker.insert("processData", "initiated", "Customized ProcessData()")
        print("***************************************************")
        print("unified_pricing_egress_file_split processData ....")
        print("***************************************************")

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(f" **************************** Start time: {current_time} ******************************")
        return_from_main = 'success'
        import traceback
        import re

        try:
            print(self.my_dict)
            mydict = self.my_dict

            print(self.env)
            env = self.env if hasattr(self, 'env') else 'dev'

            # ── DAG / metadata parameters ────────────────────────────────────
            unified_args = getattr(self, 'unified_args', {}) or {}

            if unified_args:
                print(f"[processData] Using DAG parameters from unified_args: {unified_args}")
            else:
                print("[processData] No unified_args found, using metadata defaults")

            client_segment = unified_args.get('client_segment') or mydict.get('client_segment', 'all')
            product        = unified_args.get('product')        or mydict.get('product', 'all')
            process_type   = unified_args.get('process_type')   or mydict.get('process_type', 'imp_model')
            sub_process    = unified_args.get('sub_process')    or mydict.get('sub_process', None)
            cloning        = unified_args.get('cloning',        mydict.get('cloning',        False))
            use_overrides  = unified_args.get('use_overrides',  mydict.get('use_overrides',  True))
            use_floors     = unified_args.get('use_floors',     mydict.get('use_floors',     True))
            use_bounds     = unified_args.get('use_bounds',     mydict.get('use_bounds',     False))
            task_name      = unified_args.get('task_name')      or mydict.get('task_name',   'UNIFIED_PRICING')

            # ── Egress-specific parameters ───────────────────────────────────
            # process_name used to look up suffix control tables.
            # Defaults to <PRODUCT>_<SUB_PROCESS> if not supplied.
            process_name = (
                unified_args.get('egress_process_name')
                or mydict.get('egress_process_name')
                or f"{product.upper()}_{sub_process.upper()}"
            )

            # BQ project / dataset — used only to derive table/view names when
            # tbl_nm is not explicitly supplied.
            project_name, dataset_name, table_name = mydict.get('GMS ENR PRICING TABLE').split('.')

            # Override the source table fully if provided; otherwise derived below.
            explicit_tbl_nm = mydict.get('egress_tbl_nm')

            # GCS output paths — required in mydict (or unified_args).
            output_gcs_path  = (
                unified_args.get('output_gcs_path')
                or mydict.get('output_gcs_path')
                or f"gs://fdl-gdp-ae-ent-cmk-{env}/{env}/caremark/egress/{product}/{datetime.now().date()}/"
            )
            arch_gcs_path    = (
                unified_args.get('arch_gcs_path')
                or mydict.get('arch_gcs_path')
                or f"gs://fdl-gdp-ae-ent-data-{env}/{env}/caremark/egress/{product}/archive/{datetime.now().date()}/"
            )
            rxclaim_gcs_path = (
                unified_args.get('rxclaim_gcs_path')
                or mydict.get('rxclaim_gcs_path')
            )  # Optional — None means no third copy

            # Suffix control table keys (same names as rxclaim_split scripts).
            suffix_dtls_table  = mydict.get("RXCLAIM FILE SUFFIX DTLS")
            suffix_cntrl_table = mydict.get("RXCLAIM FILE SUFFIX CNTRL")

            # Optional overrides for sort / group key columns and cols to drop.
            sort_cols      = unified_args.get('sort_cols')      or mydict.get('sort_cols')
            group_key_cols = unified_args.get('group_key_cols') or mydict.get('group_key_cols')
            drop_cols      = unified_args.get('drop_cols')      or mydict.get('drop_cols', ['last'])

            print(
                f"Using args: client_segment={client_segment}, product={product}, "
                f"process_type={process_type}, sub_process={sub_process}, cloning={cloning}, "
                f"use_overrides={use_overrides}, use_floors={use_floors}, use_bounds={use_bounds}, "
                f"env={env}, process_name={process_name}"
            )

            # ── Create executor ───────────────────────────────────────────────
            executor = PricingExecutor(
                client_segment=client_segment,
                product=product,
                process_type=process_type,
                sub_process=sub_process,
                cloning=cloning,
                use_overrides=use_overrides,
                use_floors=use_floors,
                use_bounds=use_bounds
            )

            # ── Derive naming via PricingGenerator (single source of truth) ──
            names = executor.pricing_generator.get_table_and_view_names(
                project_name=project_name,
                dataset_name=dataset_name,
            )
            print(f"✓ Derived names:")
            print(f"  pricing_table : {names['pricing_table']}")
            print(f"  mac_view      : {names['mac_view']}")
            print(f"  non_mac_view  : {names['non_mac_view']}")

            # ── Load audit process ────────────────────────────────────────────
            executor.load_audit_prcs(f"{task_name}_EGRESS_SPLIT", mydict)

            # ═════════════════════════════════════════════════════════════════
            # BRANCH: GER  →  export the underlying pricing table directly
            # ═════════════════════════════════════════════════════════════════
            if product.lower() == 'ger':
                print("\n" + "=" * 60)
                print("PRODUCT = GER — Exporting pricing table directly")
                print("=" * 60)

                tbl_nm = explicit_tbl_nm or names['pricing_table']
                print(f"✓ Source table: {tbl_nm}")

                result = executor.generate_egress_file_split(
                    env=env,
                    process_name=process_name,
                    tbl_nm=tbl_nm,
                    table_dict=mydict,
                    output_gcs_path=output_gcs_path,
                    arch_gcs_path=arch_gcs_path,
                    rxclaim_gcs_path=rxclaim_gcs_path,
                    sort_cols=sort_cols,
                    group_key_cols=group_key_cols,
                    suffix_dtls_table=suffix_dtls_table,
                    suffix_cntrl_table=suffix_cntrl_table,
                    drop_cols=drop_cols,
                )
                print(
                    f"✓ GER egress split complete — "
                    f"{result['total_rows']:,} rows, "
                    f"{result['total_chunks']} file(s): {result['files_written']}"
                )

            # ═════════════════════════════════════════════════════════════════
            # BRANCH: non-GER  →  check MAC and non-MAC views, export each
            #                     that has records
            # ═════════════════════════════════════════════════════════════════
            else:
                print("\n" + "=" * 60)
                print(f"PRODUCT = {product.upper()} — Checking MAC / Non-MAC views")
                print("=" * 60)

                views_to_export = []

                # ── MAC view ──────────────────────────────────────────────────
                print(f"\n[MAC view] Checking: {names['mac_view']}")
                try:
                    mac_count = _count_rows(executor, names['mac_view'])
                    print(f"  → {mac_count:,} rows found in MAC view")
                    if mac_count > 0:
                        views_to_export.append({
                            "label":        "MAC",
                            "tbl_nm":       names['mac_view'],
                            "process_name": process_name + "_MAC",
                        })
                    else:
                        print("  → MAC view is empty — skipping export")
                except Exception as e:
                    print(f"  ✗ Failed to count MAC view rows: {e}")
                    raise

                # ── Non-MAC view ──────────────────────────────────────────────
                print(f"\n[Non-MAC view] Checking: {names['non_mac_view']}")
                try:
                    non_mac_count = _count_rows(executor, names['non_mac_view'])
                    print(f"  → {non_mac_count:,} rows found in Non-MAC view")
                    if non_mac_count > 0:
                        views_to_export.append({
                            "label":        "NON_MAC",
                            "tbl_nm":       names['non_mac_view'],
                            "process_name": process_name + "_NON_MAC",
                        })
                    else:
                        print("  → Non-MAC view is empty — skipping export")
                except Exception as e:
                    print(f"  ✗ Failed to count Non-MAC view rows: {e}")
                    raise

                if not views_to_export:
                    print("\n✓ Both MAC and Non-MAC views are empty — nothing to export.")
                else:
                    for view_spec in views_to_export:
                        print("\n" + "=" * 60)
                        print(f"EXPORTING: {view_spec['label']} view → {view_spec['tbl_nm']}")
                        print("=" * 60)

                        result = executor.generate_egress_file_split(
                            env=env,
                            process_name=view_spec['process_name'],
                            tbl_nm=view_spec['tbl_nm'],
                            table_dict=mydict,
                            output_gcs_path=output_gcs_path,
                            arch_gcs_path=arch_gcs_path,
                            rxclaim_gcs_path=rxclaim_gcs_path,
                            sort_cols=sort_cols,
                            group_key_cols=group_key_cols,
                            suffix_dtls_table=suffix_dtls_table,
                            suffix_cntrl_table=suffix_cntrl_table,
                            drop_cols=drop_cols,
                        )
                        print(
                            f"✓ {view_spec['label']} egress split complete — "
                            f"{result['total_rows']:,} rows, "
                            f"{result['total_chunks']} file(s): {result['files_written']}"
                        )

            # ── Update audit process for success ──────────────────────────────
            executor.update_audit_prcs(f"{task_name}_EGRESS_SPLIT", mydict)

            print("\n" + "=" * 60)
            print("EGRESS FILE SPLIT COMPLETED SUCCESSFULLY")
            print("=" * 60)

        except Exception as e:
            try:
                executor.update_audit_prcs(f"{task_name}_EGRESS_SPLIT", mydict, e)
            except Exception:
                pass
            print(traceback.format_exc())
            return_from_main = re.sub(r'[\W_]+', ' ', str(traceback.format_exc()))
            print(return_from_main)

        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%Y-%m-%d %H:%M:%S")
        print(f" **************************** End time: {current_time} ******************************")
        return return_from_main


def processing(
    sysConfName='fdl_gdp_ae_env',
    projConfName='unified_pricing.projConf_unified_pricing',
    tenantName='fdl-gdp-ae',
    env='dev',
    compute_mtdt_identifier='fdl-gdp-ae-ent',
    unified_args=None,
):
    myProcessor = unified_pricing_egress_file_split(
        sysConfName=sysConfName,
        projConfName=projConfName,
        tenantName=tenantName,
        env=env,
        compute_mtdt_identifier=compute_mtdt_identifier,
    )

    if unified_args:
        myProcessor.unified_args = unified_args
        print(f"Stored unified_args on processor: {unified_args}")

    # Use parallel-safe processing: ABC audit row is keyed as prcs_nm + '_' + sub_process
    # so concurrent types (e.g. type1 and type3) do not race on the same audit row
    parallel_run_key = (unified_args or {}).get('sub_process', None)
    myProcessor.processing_with_parallel_support(parallel_run_key=parallel_run_key)
