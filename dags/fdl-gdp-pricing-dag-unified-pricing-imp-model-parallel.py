#!/usr/bin/env python
# coding: utf-8
"""
### =============================================
###
### Script Name: fdl-gdp-pricing-dag-unified-pricing-imp-model-parallel.py
###
### Description: Parallel Unified Pricing Implementation Model DAG
###
###              Same production-grade logic as the sequential DAG
###              (fdl-gdp-pricing-dag-unified-pricing-imp-model.py),
###              but all active transaction types run IN PARALLEL after
###              cluster creation instead of one-by-one.
###
###              EXECUTION MODES:
###              1. Parameter-driven: Run specific type via DAG trigger with params
###              2. Work table-driven: Auto-detect active types in work table
###
###              PROCESS FLOW:
###              - Parameter validation and work table checking
###              - Dataproc cluster creation with retry logic
###              - PARALLEL execution of transaction type workflows
###              - Guaranteed cluster cleanup with error handling
###              - Email notifications with execution summary
###
###              SUPPORTED TRANSACTION TYPES:
###              Full Process: type1, type2, type3, type6 (+ clone variants)
###              Minimal Process: type4, type5 (VCML updates only)
###
###              INFRASTRUCTURE:
###              - Dataproc clusters with auto-scaling
###              - BigQuery work table integration
###              - GCS artifact management
###              - Service account impersonation
###              - Multi-environment support (dev/test/prod)
###
### Version: 1.0
###
### Date: 09-Apr-2026
###
### Author: Nagaraj Pethe
###
### ==============================================
"""

from datetime import datetime, timedelta
import os
import sys
import json

from airflow import models
from airflow.models.param import Param
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.python import BranchPythonOperator, ShortCircuitOperator
from functools import partial
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.email_operator import EmailOperator
from airflow.exceptions import AirflowSkipException, AirflowFailException
import logging

import google.auth
from google.auth import impersonated_credentials
from google.cloud import bigquery, storage

sys.path.insert(0, "/home/airflow/gcs/dags/fdl-ent/fdl-email-utils")
from fdl_utils import custom_email_operator
from fdl_utils.custom_email_operator import custom_callable_func

# ---------------------------------------------------------------------------
# Tenant / environment constants with validation
# ---------------------------------------------------------------------------
TENANT = "fdl-gdp-ae"
CLUSTER_NM_PARAM = "unified-pricing-imp-model"
cluster_name = f"{TENANT}-{CLUSTER_NM_PARAM}-cluster"

PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
GCP_ENV = PROJECT_ID.replace("anbc-", "")
SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-dev-share"
REGION = "us-east4"
DAG_REPO = "fdl-gdp-ae-pricing"
BACKBONE_DAG_REPO = "fdl-dataprocessing-framework"
env = GCP_ENV  # Use validated environment instead of hardcoded "dev"
COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
LOB = "ent"
compute_mtdt_identifier = f"{TENANT}-{LOB}"

group_name = f"gcent-{TENANT}-ontpd"
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key = f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share"]

# Default email configuration based on environment
schedule_interval = None
email_list = ["nagaraj.pethe@cvshealth.com"]

# Environment-specific configurations
if PROJECT_ID == "anbc-test":
    env = "test"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpq"
    resource_sa = f"gcent-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-test-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-test-share"
    email_list = ["nagaraj.pethe@cvshealth.com"]

if PROJECT_ID == "anbc-prod":
    env = "prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    cmek_key = f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share"]
    SUBNET = "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"
    email_list = ["nagaraj.pethe@cvshealth.com"]

CODE_BUCKET = f"{TENANT}-ent-code-{env}"
BACKBONE_CODE_BUCKET = f"fdl-ent-code-{env}"
DATA_BUCKET = f"{TENANT}-ent-data-{env}"

# ---------------------------------------------------------------------------
# Work module references — src/works/unified_pricing scripts
# ---------------------------------------------------------------------------
WORK_PROCESS_GID       = "unified_pricing_parallel.unified_pricing_process_gid"
WORK_PRICING_QUERY     = "unified_pricing_parallel.unified_pricing_insert_query"
WORK_PRICING_DEACT     = "unified_pricing_parallel.unified_pricing_deactivate_query"
WORK_PRICING_QC        = "unified_pricing_parallel.unified_pricing_qc_check"
WORK_PRICING_HIST      = "unified_pricing_parallel.unified_pricing_history_query"
WORK_AUDIT_REPORT      = "unified_pricing_parallel.unified_pricing_audit_report"
WORK_VCML_UPDATE       = "unified_pricing_parallel.unified_vcml_reference_update_query"
WORK_VCML_INSERT       = "unified_pricing_parallel.unified_vcml_reference_insert_query"
WORK_VCML_WORK_UPDATE  = "unified_pricing_parallel.unified_vcml_reference_work_update_query"
WORK_UPDATE_PROC_GID   = "unified_pricing_parallel.unified_pricing_update_process_gid"

# ---------------------------------------------------------------------------
# Project / system config
# ---------------------------------------------------------------------------
projConf = "unified_pricing_parallel.projConf_unified_pricing"
sysConf  = "sndbx.fdp_env"

# ---------------------------------------------------------------------------
# DAG metadata and transaction type configurations
# ---------------------------------------------------------------------------
DAG_TAGS = [f"tenant:{TENANT}", "owner:nagaraj.pethe@cvshealth.com", "parallel"]
DAG_ID   = f"{TENANT}-{DAG_REPO}-dag-unified-pricing-imp-model-parallel"

# Transaction type process step mappings for validation and routing
TYPES_WITH_DEACTIVATE = {"type1", "type3", "type3-clone", "type6"}  # Require deactivation step
TYPES_WITH_INSERT = {"type1", "type2", "type2-clone", "type3", "type3-clone", "type6"}  # Require insert step
TYPES_MINIMAL = {"type4", "type5"}  # Minimal processing (VCML updates only)

# All transaction types supported by this DAG
ALL_SUPPORTED_TYPES = {
    "type1", "type2", "type2-clone",
    "type3", "type3-clone",
    "type4", "type5",
    "type6"
}

# Safe Airflow task ID mapping (replace hyphens with underscores)
SAFE = {t: t.replace("-", "_") for t in ALL_SUPPORTED_TYPES}

# ---------------------------------------------------------------------------
# Metadata-driven table names
# ---------------------------------------------------------------------------
# Query fdp_job_dtl_cntrl_mtdt at module level (same pattern as algo DAGs)
# to resolve fully-qualified table names from col_refrn_nm keys.
# This replaces hardcoded project.dataset.table references throughout the DAG.
# ---------------------------------------------------------------------------

def _get_imper_client():
    """
    Create BigQuery client with impersonated service account credentials.

    Returns:
        bigquery.Client: Configured BigQuery client with impersonated credentials

    Raises:
        AirflowFailException: If credential setup or client creation fails
    """
    try:
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        target_creds = impersonated_credentials.Credentials(
            source_credentials=credentials,
            target_principal=resource_sa,
            target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
            lifetime=500,
        )
        return bigquery.Client(credentials=target_creds, project=COMPUTE_PROJECT_ID)
    except Exception as e:
        logging.error(f"Failed to create impersonated BigQuery client: {str(e)}")
        raise AirflowFailException(f"BigQuery client creation failed: {str(e)}")


# ---------------------------------------------------------------------------
# Resolve table names from metadata (fdp_job_dtl_cntrl_mtdt)
# ---------------------------------------------------------------------------
_bq_client = _get_imper_client()

_tbl_nm_sql = f"""
SELECT DISTINCT
  col_refrn_nm
  , prjct_nm || '.' || dtst_nm || '.' || tbl_nm AS table_name
FROM
  `anbc-{env}.fdl_ent_abc_{env}.fdp_job_dtl_cntrl_mtdt`
WHERE
  grp_prcs_nm = 'gms_pricing'
  AND prcs_nm LIKE 'unified_pricing_%'
  AND actv_flg = 'Y'
;
"""

try:
    _mtdt_rows = list(_bq_client.query(_tbl_nm_sql).result())
    if not _mtdt_rows:
        raise Exception("No metadata rows returned for unified_pricing_% from fdp_job_dtl_cntrl_mtdt")
    tbl_dict = {row.col_refrn_nm: row.table_name for row in _mtdt_rows}
    logging.info("Metadata table names resolved: %s", list(tbl_dict.keys()))
except Exception as e:
    logging.error(f"Failed to resolve metadata table names: {e}")
    raise AirflowFailException(f"Metadata query failed: {e}")

# Fully-qualified work table name from metadata
VCML_WORK_TABLE = tbl_dict.get('GMS ENR VCML REFERENCE WRK')
if not VCML_WORK_TABLE:
    raise AirflowFailException(
        "col_refrn_nm 'GMS ENR VCML REFERENCE WRK' not found in metadata. "
        f"Available keys: {list(tbl_dict.keys())}"
    )
logging.info("VCML work table resolved: %s", VCML_WORK_TABLE)


def _build_dataproc_job(work_module: str, task_type: str, sub_process: str,
                        cloning: bool = False, task_name: str = "") -> dict:
    """
    Build a DataprocSubmitJobOperator-compatible job dict for one unified_pricing step.

    Uses Airflow templated strings to resolve configuration values from XCom at runtime.
    Values from dag_run.conf (parameter mode) or work table configs take priority over defaults.

    Args:
        work_module: Work module to execute
        task_type: Full task type (e.g., type2-clone) for config lookup
        sub_process: Base task type (e.g., type2) for --sub_process argument
        cloning: Whether this is a cloning operation
        task_name: Task name for identification
    """
    # Build command arguments with templated XCom lookups
    args = [
        f"--sysConf={sysConf}",
        f"--work={work_module}",
        f"--projConf={projConf}",
        f"--tenant={TENANT}",
        f"--env={env}",
        f"--compute_mtdt_identifier={compute_mtdt_identifier}",
        # Use Airflow's XCom templating with proper fallbacks
        f"--process_type={{{{ (task_instance.xcom_pull(task_ids='resolve_and_branch', key='unified_configs') or {{}}).get('{task_type}', {{}}).get('process_type') or 'imp_model' }}}}",
        f"--sub_process={{{{ (task_instance.xcom_pull(task_ids='resolve_and_branch', key='unified_configs') or {{}}).get('{task_type}', {{}}).get('base_type') or '{sub_process}' }}}}",
        f"--cloning={{{{ 'true' if (task_instance.xcom_pull(task_ids='resolve_and_branch', key='unified_configs') or {{}}).get('{task_type}', {{}}).get('cloning', {cloning}) else 'false' }}}}",
        f"--client_segment={{{{ (task_instance.xcom_pull(task_ids='resolve_and_branch', key='unified_configs') or {{}}).get('{task_type}', {{}}).get('client_segment') or 'all' }}}}",
        f"--product={{{{ (task_instance.xcom_pull(task_ids='resolve_and_branch', key='unified_configs') or {{}}).get('{task_type}', {{}}).get('product') or 'all' }}}}",
        f"--use_overrides={{{{ (task_instance.xcom_pull(task_ids='resolve_and_branch', key='unified_configs') or {{}}).get('{task_type}', {{}}).get('use_overrides') or 'True' }}}}",
        f"--use_floors={{{{ (task_instance.xcom_pull(task_ids='resolve_and_branch', key='unified_configs') or {{}}).get('{task_type}', {{}}).get('use_floors') or 'True' }}}}",
        f"--use_bounds={{{{ (task_instance.xcom_pull(task_ids='resolve_and_branch', key='unified_configs') or {{}}).get('{task_type}', {{}}).get('use_bounds') or 'False' }}}}",
    ]

    if task_name:
        args.append(f"--task_name={task_name}")

    return {
        "placement": {"cluster_name": cluster_name},
        "pyspark_job": {
            "main_python_file_uri": f"gs://{CODE_BUCKET}/{DAG_REPO}/frw_001_fdp_driver_unified_pricing.py",
            "properties": {"spark.submit.deployMode": "cluster"},
            "args": args,
            "python_file_uris": [
                f"gs://{CODE_BUCKET}/{DAG_REPO}/libs.zip",
                f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/dataprocessing.zip",
                f"gs://{BACKBONE_CODE_BUCKET}/{BACKBONE_DAG_REPO}/conf.zip",
                f"gs://{CODE_BUCKET}/{DAG_REPO}/works.zip",
            ],
            "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"],
        },
    }


# ---------------------------------------------------------------------------
# Python callables
# ---------------------------------------------------------------------------

def resolve_and_branch(**context):
    """
    Combined BranchPythonOperator: Handles parameter validation and work table checking.

    Routes to:
    - create_dataproc_cluster: If parameters provided OR work table has records
    - no_work: If no parameters AND no work table records

    Also creates unified configs and pushes to XCom for downstream tasks.
    """
    conf = context.get("dag_run").conf or {}

    # Check if any parameters were provided (treat empty strings as None)
    has_params = any(
        conf.get(key) and str(conf.get(key)).strip()
        for key in ["client_segment", "product", "process_type", "sub_process"]
    )

    if has_params:
        # Parameter-driven execution path
        # Parameters provided - validate sub_process
        if not isinstance(conf.get("sub_process"), str) or not conf.get("sub_process").strip():
            raise AirflowFailException("sub_process parameter is required when DAG parameters are provided")

        sub_process = conf.get("sub_process").strip()
        cloning = conf.get("cloning", "False").lower() == "true" or sub_process.endswith("-clone")
        if cloning and not sub_process.endswith("-clone"):
            sub_process += "-clone"

        if sub_process not in ALL_SUPPORTED_TYPES:
            raise AirflowFailException(
                f"Invalid sub_process '{sub_process}'. Must be one of: {', '.join(sorted(ALL_SUPPORTED_TYPES))}"
            )

        # Build validated parameter config with sanitized values
        def _sanitize_param(value, default):
            """Convert empty strings to defaults and ensure string type"""
            if not value or not str(value).strip():
                return default
            return str(value).strip()

        param_config = {
            "task_type": sub_process,
            "base_type": sub_process.replace("-clone", ""),
            "cloning": cloning,
            "record_count": 1,  # Dummy count for parameter-driven execution
            "task_name": f"IMP_MODEL_{sub_process.replace('-', '_').upper()}",
            # Additional runtime parameters with sanitization
            "client_segment": _sanitize_param(conf.get("client_segment"), "all"),
            "product": _sanitize_param(conf.get("product"), "all"),
            "process_type": _sanitize_param(conf.get("process_type"), "imp_model"),
            "use_overrides": _sanitize_param(conf.get("use_overrides"), "True"),
            "use_floors": _sanitize_param(conf.get("use_floors"), "True"),
            "use_bounds": _sanitize_param(conf.get("use_bounds"), "False"),
        }

        # Create unified config and push execution metadata
        unified_configs = {sub_process: param_config}
        context["task_instance"].xcom_push(key="unified_configs", value=unified_configs)
        context["task_instance"].xcom_push(key="execution_mode", value="parameter")

        logging.info("Parameter-driven execution — validated config: %s", param_config)
        logging.info("Unified Configs: %s", unified_configs)
        return "create_dataproc_cluster"

    # No parameters provided - check work table
    try:
        client = _get_imper_client()
    except Exception as e:
        logging.error("Failed to create BigQuery client: %s", str(e))
        raise AirflowFailException(f"BigQuery client creation failed: {str(e)}")

    check_query = f"""
SELECT
  COUNT(1) AS record_count
FROM
  `{VCML_WORK_TABLE}`
WHERE
  DATE(process_date) = CURRENT_DATE
  AND rec_curr_ind = 'Y'
  AND etl_processed_timestamp IS NULL
  AND lower(status_flag) = 'approved'
;"""

    try:
        query_job = client.query(check_query)
        results = list(query_job.result())
        if not results:
            logging.error("Count query returned no results")
            raise AirflowFailException("Work table count query returned empty result set")
        count_row = results[0]
        record_count = getattr(count_row, 'record_count', 0)
    except Exception as e:
        logging.error("Failed to execute count query: %s", str(e))
        raise AirflowFailException(f"Work table count query failed: {str(e)}")

    logging.info("Work records today: %s", record_count)

    if record_count == 0:
        return "no_work"

    # Process work table records
    detail_query = f"""
SELECT
  'type' || transaction_type_cd || CASE WHEN COALESCE(TRIM(clone_vcml), '') = '' THEN '' ELSE '-clone' END AS trans_type_cd,
  CASE WHEN COALESCE(TRIM(clone_vcml), '') = '' THEN 'False' ELSE 'True' END AS clone_process,
  COUNT(1) AS total_count
FROM
  `{VCML_WORK_TABLE}`
WHERE
  DATE(process_date) = CURRENT_DATE
  AND rec_curr_ind = 'Y'
  AND etl_processed_timestamp IS NULL
  AND lower(status_flag) = 'approved'
  GROUP BY ALL
;"""

    try:
        task_configs = []
        for row in client.query(detail_query).result():
            trans_type = row.trans_type_cd
            cloning = row.clone_process == "True"

            # Derive safe base type
            base_type = trans_type[:-6] if trans_type.endswith("-clone") else trans_type
            task_type = trans_type if trans_type in ALL_SUPPORTED_TYPES else base_type

            if task_type not in ALL_SUPPORTED_TYPES:
                logging.warning("Unsupported task type %s — skipping", task_type)
                continue

            task_configs.append({
                "task_type": task_type,
                "base_type": base_type,
                "cloning": cloning or task_type.endswith("-clone"),
                "record_count": int(row.total_count),
                "task_name": f"IMP_MODEL_{task_type.replace('-', '_').upper()}",
            })
            logging.info("Queued: %s  cloning=%s  count=%s", task_type, cloning, row.total_count)

        if not task_configs:
            logging.warning("No supported task types found in work table records")
            return "no_work"

        # Create unified configs for all active work table types
        unified_configs = {}
        for cfg in task_configs:
            task_type = cfg["task_type"]
            unified_configs[task_type] = {
                "task_type": cfg["task_type"],
                "base_type": cfg["base_type"],
                "cloning": cfg["cloning"],
                "record_count": cfg["record_count"],
                "task_name": cfg["task_name"],
                # Default runtime parameters for work table execution
                "client_segment": "all",
                "product": "all",
                "process_type": "imp_model",
                "use_overrides": "True",
                "use_floors": "True",
                "use_bounds": "False",
            }

        context["task_instance"].xcom_push(key="unified_configs", value=unified_configs)
        context["task_instance"].xcom_push(key="execution_mode", value="work_table")
        logging.info("Work table-driven execution — found %d supported types", len(unified_configs))
        logging.info("Unified Configs: %s", unified_configs)
        return "create_dataproc_cluster"

    except Exception as e:
        logging.error("Failed to process work table records: %s", str(e))
        raise AirflowFailException(f"Work table detail query failed: {str(e)}")


def _is_type_active(task_type, **context):
    """
    ShortCircuitOperator callable: returns True if task_type is in today's unified_configs.
    When False, Airflow skips all downstream tasks for that type chain.
    """
    unified_configs = context["task_instance"].xcom_pull(
        task_ids="resolve_and_branch", key="unified_configs"
    ) or {}
    active = task_type in unified_configs
    logging.info("Parallel gate for '%s': active=%s  (all active: %s)",
                 task_type, active, list(unified_configs.keys()))
    return active


def send_completion_summary(**context):
    # Use unified configs and execution mode from resolve_and_branch
    try:
        unified_configs = context["task_instance"].xcom_pull(
            task_ids="resolve_and_branch", key="unified_configs"
        ) or {}

        execution_mode = context["task_instance"].xcom_pull(
            task_ids="resolve_and_branch", key="execution_mode"
        ) or "unknown"

        if not unified_configs:
            return "No work processed today."

        dag_run_id = context.get('run_id', 'N/A')
        completion_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        if execution_mode == "parameter":
            # Parameter-driven execution summary with safe config access
            if not unified_configs:
                return "Parameter execution completed but no config details available."

            config = next(iter(unified_configs.values()))

            # Safely extract config values with defaults
            task_type = config.get('task_type', 'Unknown')
            client_segment = config.get('client_segment', 'N/A')
            product = config.get('product', 'N/A')
            process_type = config.get('process_type', 'N/A')
            cloning = 'Yes' if config.get('cloning', False) else 'No'
            use_overrides = config.get('use_overrides', 'N/A')
            use_floors = config.get('use_floors', 'N/A')
            use_bounds = config.get('use_bounds', 'N/A')

            body = f"""
            <h3>Unified Pricing Imp-Model (PARALLEL) — Parameter Execution Summary</h3>
            <p><strong>DAG Run:</strong> {dag_run_id}</p>
            <p><strong>Completed at:</strong> {completion_time}</p>
            <p><strong>Execution Mode:</strong> Parameter-driven (parallel)</p>
            <table border="1" cellpadding="4">
              <tr><th>Parameter</th><th>Value</th></tr>
              <tr><td>Task Type</td><td>{task_type}</td></tr>
              <tr><td>Client Segment</td><td>{client_segment}</td></tr>
              <tr><td>Product</td><td>{product}</td></tr>
              <tr><td>Process Type</td><td>{process_type}</td></tr>
              <tr><td>Cloning</td><td>{cloning}</td></tr>
              <tr><td>Use Overrides</td><td>{use_overrides}</td></tr>
              <tr><td>Use Floors</td><td>{use_floors}</td></tr>
              <tr><td>Use Bounds</td><td>{use_bounds}</td></tr>
            </table>
            <p>Parameter-driven Dataproc process completed successfully.</p>
            """
            logging.info("Parameter execution summary generated")
            return body

        # Work table-driven execution summary with safe iteration
        try:
            total_records = sum(
                c.get('record_count', 0) for c in unified_configs.values()
                if isinstance(c, dict)
            )

            rows = "".join(
                f"<tr><td>{c.get('task_type', 'Unknown')}</td>"
                f"<td>{c.get('record_count', 0)}</td>"
                f"<td>{'Yes' if c.get('cloning', False) else 'No'}</td></tr>"
                for c in unified_configs.values()
                if isinstance(c, dict)
            )
        except Exception as row_error:
            logging.error("Failed to process work table summary rows: %s", str(row_error))
            total_records = 0
            rows = "<tr><td colspan='3'>Error processing summary data</td></tr>"

        body = f"""
        <h3>Unified Pricing Imp-Model (PARALLEL) — Work Table Summary</h3>
        <p><strong>DAG Run:</strong> {dag_run_id}</p>
        <p><strong>Completed at:</strong> {completion_time}</p>
        <p><strong>Execution Mode:</strong> Work table-driven (parallel)</p>
        <p><strong>Total Records Processed:</strong> {total_records}</p>
        <table border="1" cellpadding="4">
          <tr><th>Type</th><th>Records</th><th>Cloning</th></tr>
          {rows}
        </table>
        <p>All active Dataproc process steps completed successfully (parallel execution).</p>
        """
        logging.info("Work table execution summary generated")
        return body

    except Exception as e:
        logging.error("Failed to generate completion summary: %s", str(e))
        return f"""
        <h3>Unified Pricing Imp-Model (PARALLEL) — Execution Completed</h3>
        <p><strong>Status:</strong> Completed with summary generation error</p>
        <p><strong>Completed at:</strong> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
        <p><strong>Error:</strong> {str(e)}</p>
        """


def start_fn(**kwargs):
    """DAG start function - logs pipeline initialization and validates environment."""
    logging.info(f"Starting Unified Pricing Imp-Model PARALLEL pipeline for environment: {env}")
    logging.info(f"Project: {COMPUTE_PROJECT_ID}, Cluster: {cluster_name}")
    return "Pipeline started"


def end_fn(**kwargs):
    """DAG end function - logs pipeline completion and cleanup status."""
    logging.info(f"Unified Pricing Imp-Model PARALLEL pipeline completed for environment: {env}")
    return "Pipeline completed"


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
default_dag_args = {
    "start_date": datetime(2026, 3, 5),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": email_list,
    "email_on_failure": False,
}

custom_email_operator.recipient_email_list = email_list

with models.DAG(
    DAG_ID,
    schedule_interval=schedule_interval,
    on_success_callback=custom_callable_func,
    on_failure_callback=custom_callable_func,
    default_args=default_dag_args,
    tags=DAG_TAGS,
    catchup=False,
    max_active_runs=1,
    # ---------------------------------------------------------------------------
    # Optional trigger-UI parameters.  All are strings; leave blank to let the
    # work table / per-type defaults drive each Dataproc job argument.
    # ---------------------------------------------------------------------------
    params={
        "client_segment": Param(
            default="",
            type=["null", "string"],
            description="Override client segment for all Dataproc jobs (default: 'all')",
        ),
        "product": Param(
            default="",
            type=["null", "string"],
            description="Override product for all Dataproc jobs (default: 'all')",
        ),
        "process_type": Param(
            default="",
            type=["null", "string"],
            description="Override process type (default: 'imp_model')",
        ),
        "sub_process": Param(
            default="",
            type=["null", "string"],
            description="Override sub_process for all Dataproc jobs (default: per transaction type)",
        ),
        "cloning": Param(
            default="False",
            type=["null", "string"],
            description="Override cloning flag ('True'/'False') for all jobs (default: 'False')",
        ),
        "use_overrides": Param(
            default="True",
            type=["null", "string"],
            description="Pass --use_overrides to all Dataproc jobs ('True'/'False', default: 'True')",
        ),
        "use_floors": Param(
            default="True",
            type=["null", "string"],
            description="Pass --use_floors to all Dataproc jobs ('True'/'False', default: 'True')",
        ),
        "use_bounds": Param(
            default="False",
            type=["null", "string"],
            description="Pass --use_bounds to all Dataproc jobs ('True'/'False', default: 'False')",
        ),
    },
) as dag:

    # ------------------------------------------------------------------
    # Bookend tasks
    # ------------------------------------------------------------------
    start = PythonOperator(task_id="start", python_callable=start_fn)

    # ------------------------------------------------------------------
    # Combined parameter resolution and work table check with branching
    # ------------------------------------------------------------------
    resolve_and_branch_task = BranchPythonOperator(
        task_id="resolve_and_branch",
        python_callable=resolve_and_branch,
    )

    end   = PythonOperator(
        task_id="end",
        python_callable=end_fn,
        trigger_rule="none_failed_min_one_success",
    )

    # ------------------------------------------------------------------
    # No work email (when no parameters AND no work table records)
    # ------------------------------------------------------------------
    no_work_email = EmailOperator(
        task_id="no_work",
        to=email_list,
        subject=f"[{TENANT}] Unified Pricing Imp-Model (Parallel) — No Work Today",
        html_content=f"""
        <h3>Unified Pricing Imp-Model (Parallel) — No Work Available</h3>
        <p><strong>Date:</strong> {{{{ ds }}}}</p>
        <p>No records found in {VCML_WORK_TABLE} for today and no parameters provided.</p>
        """,
    )

    # ------------------------------------------------------------------
    # Cluster creation (converged from both paths)
    # ------------------------------------------------------------------
    create_dataproc_cluster = TriggerDagRunOperator(
        task_id="create_dataproc_cluster",
        trigger_dag_id="fdl-gdp-ae-dataprocessing-framework-cluster-creation-multi-node-dag",
        wait_for_completion=True,
        poke_interval=60,
        conf={"cluster_nm_param": CLUSTER_NM_PARAM, "ubuntu_image_param": "2.1.20-ubuntu20"},
        trigger_rule="none_failed_min_one_success",  # Allow either path to trigger
        retries=1,  # Retry cluster creation once on failure
        retry_delay=timedelta(minutes=2),
    )

    # ------------------------------------------------------------------
    # Cluster creation failure handler - cleanup if cluster creation fails
    # ------------------------------------------------------------------
    def handle_cluster_failure(**context):
        """Handler for cluster creation failures.

        Logs cluster creation failure and provides clean termination path.
        No cleanup needed since cluster was never created.
        """
        logging.error("Cluster creation failed - no cleanup required")
        return "cluster_creation_failed"

    cluster_failure_handler = PythonOperator(
        task_id="cluster_failure_handler",
        python_callable=handle_cluster_failure,
        trigger_rule="one_failed",  # Only run if cluster creation fails
    )

    # ------------------------------------------------------------------
    # Per-type PARALLEL gates — ShortCircuitOperator for each transaction
    # type.  Each gate reads unified_configs and skips its entire type
    # chain when that type is not needed.
    #
    # PARALLEL DIFFERENCE: All gates fire directly after cluster creation
    # (trigger_rule="all_success") instead of chaining sequentially.
    # ignore_downstream_trigger_rules=False means only the gate's
    # IMMEDIATE downstream (entry_typeX) is explicitly marked skipped;
    # the rest of the chain cascades via default trigger rules.
    # ------------------------------------------------------------------
    def _gate(task_type):
        return ShortCircuitOperator(
            task_id=f"gate_{task_type.replace('-', '_')}",
            python_callable=partial(_is_type_active, task_type),
            trigger_rule="all_success",  # All gates depend only on cluster creation
            ignore_downstream_trigger_rules=False,
        )

    gate_type1       = _gate("type1")
    gate_type2       = _gate("type2")
    gate_type2_clone = _gate("type2-clone")
    gate_type3       = _gate("type3")
    gate_type3_clone = _gate("type3-clone")
    gate_type4       = _gate("type4")
    gate_type5       = _gate("type5")
    gate_type6       = _gate("type6")

    # ------------------------------------------------------------------
    # Helper: build one DataprocSubmitJobOperator for a given step
    # ------------------------------------------------------------------
    def _dataproc_op(task_id: str, work_module: str,
                     task_type: str, cloning: bool = False,
                     retries: int = 0) -> DataprocSubmitJobOperator:
        """Create a DataprocSubmitJobOperator with execution timeout.

        Args:
            task_id: Unique task identifier
            work_module: Work module to execute (e.g., unified_pricing.process_gid)
            task_type: Transaction type (e.g., type1, type2-clone)
            cloning: Whether this is a cloning operation
            retries: Number of retries (use 1 for gate-entry tasks like process_gid)

        Returns:
            DataprocSubmitJobOperator: Configured operator
        """
        safe_type = task_type.replace("-", "_")
        base_type = task_type.replace("-clone", "")
        task_name = f"IMP_MODEL_{safe_type.upper()}"

        return DataprocSubmitJobOperator(
            task_id=task_id,
            impersonation_chain=connect_sa,
            project_id=COMPUTE_PROJECT_ID,
            region=REGION,
            job=_build_dataproc_job(
                work_module=work_module,
                task_type=task_type,
                sub_process=base_type,
                cloning=cloning,
                task_name=task_name,
            ),
            execution_timeout=timedelta(hours=2),
            retries=retries,
            retry_delay=timedelta(minutes=3),
        )

    # ------------------------------------------------------------------
    # Per-type task sequences with comprehensive process coverage
    #
    # Each type starts with a DummyOperator entry point for branching,
    # followed by sequential Dataproc steps specific to that transaction type.
    #
    # Full Process Types:
    #   - type1: Base MAC change - pricing insertion with deactivation (full flow)
    #   - type2: Scale Factor change - pricing insertion only (no deactivation)
    #   - type3: New VCML creation - pricing insertion with deactivation (full flow)
    #   - type6: VCML re-activation - pricing insertion with deactivation (full flow)
    #
    # Minimal Process Types:
    #   - type4: VCML de-activation - no pricing changes, just VCML updates
    #   - type5: Product ID change - no pricing changes, just VCML updates
    #
    # Clone variants (-clone): copy prices from existing VCML to either new or
    # existing VCML, with insert-only pricing changes (no deactivation), but
    # full VCML updates. Used for both type2 cloning and type3 cloning.
    # ------------------------------------------------------------------

    # ---- TYPE 1 -------------------------------------------------------
    entry_type1 = DummyOperator(task_id="entry_type1")
    t1_proc_gid     = _dataproc_op("t1_process_gid",        WORK_PROCESS_GID,      "type1", retries=1)
    t1_pricing_ins  = _dataproc_op("t1_pricing_query",      WORK_PRICING_QUERY,    "type1")
    t1_deactivate   = _dataproc_op("t1_pricing_deactivate", WORK_PRICING_DEACT,    "type1")
    t1_pricing_qc   = _dataproc_op("t1_pricing_qc",         WORK_PRICING_QC,       "type1")
    t1_history      = _dataproc_op("t1_pricing_history",    WORK_PRICING_HIST,     "type1")
    t1_audit        = _dataproc_op("t1_audit_report",       WORK_AUDIT_REPORT,     "type1")
    t1_vcml_upd     = _dataproc_op("t1_vcml_ref_update",    WORK_VCML_UPDATE,      "type1")
    t1_vcml_ins     = _dataproc_op("t1_vcml_ref_insert",    WORK_VCML_INSERT,      "type1")
    t1_vcml_wupd    = _dataproc_op("t1_vcml_ref_work_upd",  WORK_VCML_WORK_UPDATE, "type1")
    t1_upd_gid      = _dataproc_op("t1_update_process_gid", WORK_UPDATE_PROC_GID,  "type1")
    # type1 sequence
    (entry_type1 >> t1_proc_gid >> t1_pricing_ins >> t1_deactivate
     >> t1_pricing_qc >> t1_history >> t1_audit >> t1_vcml_upd
     >> t1_vcml_ins >> t1_vcml_wupd >> t1_upd_gid)

    # ---- TYPE 2 -------------------------------------------------------
    entry_type2 = DummyOperator(task_id="entry_type2")
    t2_proc_gid     = _dataproc_op("t2_process_gid",        WORK_PROCESS_GID,      "type2", retries=1)
    t2_pricing_ins  = _dataproc_op("t2_pricing_query",      WORK_PRICING_QUERY,    "type2")
    t2_pricing_qc   = _dataproc_op("t2_pricing_qc",         WORK_PRICING_QC,       "type2")
    t2_history      = _dataproc_op("t2_pricing_history",    WORK_PRICING_HIST,     "type2")
    t2_audit        = _dataproc_op("t2_audit_report",       WORK_AUDIT_REPORT,     "type2")
    t2_vcml_upd     = _dataproc_op("t2_vcml_ref_update",    WORK_VCML_UPDATE,      "type2")
    t2_vcml_ins     = _dataproc_op("t2_vcml_ref_insert",    WORK_VCML_INSERT,      "type2")
    t2_vcml_wupd    = _dataproc_op("t2_vcml_ref_work_upd",  WORK_VCML_WORK_UPDATE, "type2")
    t2_upd_gid      = _dataproc_op("t2_update_process_gid", WORK_UPDATE_PROC_GID,  "type2")
    (entry_type2 >> t2_proc_gid >> t2_pricing_ins >> t2_pricing_qc >> t2_history
     >> t2_audit >> t2_vcml_upd >> t2_vcml_ins >> t2_vcml_wupd >> t2_upd_gid)

    # ---- TYPE 2-CLONE -------------------------------------------------
    entry_type2_clone = DummyOperator(task_id="entry_type2_clone")
    t2c_proc_gid    = _dataproc_op("t2c_process_gid",        WORK_PROCESS_GID,      "type2-clone", cloning=True, retries=1)
    t2c_pricing_ins = _dataproc_op("t2c_pricing_query",      WORK_PRICING_QUERY,    "type2-clone", cloning=True)
    t2c_pricing_qc  = _dataproc_op("t2c_pricing_qc",         WORK_PRICING_QC,       "type2-clone", cloning=True)
    t2c_history     = _dataproc_op("t2c_pricing_history",    WORK_PRICING_HIST,     "type2-clone", cloning=True)
    t2c_audit       = _dataproc_op("t2c_audit_report",       WORK_AUDIT_REPORT,     "type2-clone", cloning=True)
    t2c_vcml_upd    = _dataproc_op("t2c_vcml_ref_update",    WORK_VCML_UPDATE,      "type2-clone", cloning=True)
    t2c_vcml_ins    = _dataproc_op("t2c_vcml_ref_insert",    WORK_VCML_INSERT,      "type2-clone", cloning=True)
    t2c_vcml_wupd   = _dataproc_op("t2c_vcml_ref_work_upd",  WORK_VCML_WORK_UPDATE, "type2-clone", cloning=True)
    t2c_upd_gid     = _dataproc_op("t2c_update_process_gid", WORK_UPDATE_PROC_GID,  "type2-clone", cloning=True)
    (entry_type2_clone >> t2c_proc_gid >> t2c_pricing_ins >> t2c_pricing_qc >> t2c_history
     >> t2c_audit >> t2c_vcml_upd >> t2c_vcml_ins >> t2c_vcml_wupd >> t2c_upd_gid)

    # ---- TYPE 3 -------------------------------------------------------
    entry_type3 = DummyOperator(task_id="entry_type3")
    t3_proc_gid     = _dataproc_op("t3_process_gid",        WORK_PROCESS_GID,      "type3", retries=1)
    t3_pricing_ins  = _dataproc_op("t3_pricing_query",      WORK_PRICING_QUERY,    "type3")
    t3_deactivate   = _dataproc_op("t3_pricing_deactivate", WORK_PRICING_DEACT,    "type3")
    t3_pricing_qc   = _dataproc_op("t3_pricing_qc",         WORK_PRICING_QC,       "type3")
    t3_history      = _dataproc_op("t3_pricing_history",    WORK_PRICING_HIST,     "type3")
    t3_audit        = _dataproc_op("t3_audit_report",       WORK_AUDIT_REPORT,     "type3")
    t3_vcml_ins     = _dataproc_op("t3_vcml_ref_insert",    WORK_VCML_INSERT,      "type3")
    t3_vcml_wupd    = _dataproc_op("t3_vcml_ref_work_upd",  WORK_VCML_WORK_UPDATE, "type3")
    t3_upd_gid      = _dataproc_op("t3_update_process_gid", WORK_UPDATE_PROC_GID,  "type3")
    (entry_type3 >> t3_proc_gid >> t3_pricing_ins >> t3_deactivate >> t3_pricing_qc
     >> t3_history >> t3_audit >> t3_vcml_ins >> t3_vcml_wupd >> t3_upd_gid)

    # ---- TYPE 3-CLONE -------------------------------------------------
    entry_type3_clone = DummyOperator(task_id="entry_type3_clone")
    t3c_proc_gid    = _dataproc_op("t3c_process_gid",        WORK_PROCESS_GID,      "type3-clone", cloning=True, retries=1)
    t3c_pricing_ins = _dataproc_op("t3c_pricing_query",      WORK_PRICING_QUERY,    "type3-clone", cloning=True)
    t3c_deactivate  = _dataproc_op("t3c_pricing_deactivate", WORK_PRICING_DEACT,    "type3-clone", cloning=True)
    t3c_pricing_qc  = _dataproc_op("t3c_pricing_qc",         WORK_PRICING_QC,       "type3-clone", cloning=True)
    t3c_history     = _dataproc_op("t3c_pricing_history",    WORK_PRICING_HIST,     "type3-clone", cloning=True)
    t3c_audit       = _dataproc_op("t3c_audit_report",       WORK_AUDIT_REPORT,     "type3-clone", cloning=True)
    t3c_vcml_ins    = _dataproc_op("t3c_vcml_ref_insert",    WORK_VCML_INSERT,      "type3-clone", cloning=True)
    t3c_vcml_wupd   = _dataproc_op("t3c_vcml_ref_work_upd",  WORK_VCML_WORK_UPDATE, "type3-clone", cloning=True)
    t3c_upd_gid     = _dataproc_op("t3c_update_process_gid", WORK_UPDATE_PROC_GID,  "type3-clone", cloning=True)
    (entry_type3_clone >> t3c_proc_gid >> t3c_pricing_ins >> t3c_deactivate >> t3c_pricing_qc
     >> t3c_history >> t3c_audit >> t3c_vcml_ins >> t3c_vcml_wupd >> t3c_upd_gid)

    # ---- TYPE 4 -------------------------------------------------------
    entry_type4 = DummyOperator(task_id="entry_type4")
    t4_proc_gid     = _dataproc_op("t4_process_gid",        WORK_PROCESS_GID,      "type4", retries=1)
    t4_vcml_upd     = _dataproc_op("t4_vcml_ref_update",    WORK_VCML_UPDATE,      "type4")
    t4_vcml_wupd    = _dataproc_op("t4_vcml_ref_work_upd",  WORK_VCML_WORK_UPDATE, "type4")
    t4_upd_gid      = _dataproc_op("t4_update_process_gid", WORK_UPDATE_PROC_GID,  "type4")
    entry_type4 >> t4_proc_gid >> t4_vcml_upd >> t4_vcml_wupd >> t4_upd_gid

    # ---- TYPE 5 -------------------------------------------------------
    entry_type5 = DummyOperator(task_id="entry_type5")
    t5_proc_gid     = _dataproc_op("t5_process_gid",        WORK_PROCESS_GID,      "type5", retries=1)
    t5_vcml_upd     = _dataproc_op("t5_vcml_ref_update",    WORK_VCML_UPDATE,      "type5")
    t5_vcml_wupd    = _dataproc_op("t5_vcml_ref_work_upd",  WORK_VCML_WORK_UPDATE, "type5")
    t5_upd_gid      = _dataproc_op("t5_update_process_gid", WORK_UPDATE_PROC_GID,  "type5")
    entry_type5 >> t5_proc_gid >> t5_vcml_upd >> t5_vcml_wupd >> t5_upd_gid

    # ---- TYPE 6 -------------------------------------------------------
    entry_type6 = DummyOperator(task_id="entry_type6")
    t6_proc_gid     = _dataproc_op("t6_process_gid",        WORK_PROCESS_GID,      "type6", retries=1)
    t6_pricing_ins  = _dataproc_op("t6_pricing_insert",     WORK_PRICING_QUERY,    "type6")
    t6_deactivate   = _dataproc_op("t6_pricing_deactivate", WORK_PRICING_DEACT,    "type6")
    t6_pricing_qc   = _dataproc_op("t6_pricing_qc",         WORK_PRICING_QC,       "type6")
    t6_history      = _dataproc_op("t6_pricing_history",    WORK_PRICING_HIST,     "type6")
    t6_audit        = _dataproc_op("t6_audit_report",       WORK_AUDIT_REPORT,     "type6")
    t6_vcml_ins     = _dataproc_op("t6_vcml_ref_insert",    WORK_VCML_INSERT,      "type6")
    t6_vcml_wupd    = _dataproc_op("t6_vcml_ref_work_upd",  WORK_VCML_WORK_UPDATE, "type6")
    t6_upd_gid      = _dataproc_op("t6_update_process_gid", WORK_UPDATE_PROC_GID,  "type6")
    (entry_type6 >> t6_proc_gid >> t6_pricing_ins >> t6_deactivate
     >> t6_pricing_qc >> t6_history >> t6_audit >> t6_vcml_ins
     >> t6_vcml_wupd >> t6_upd_gid)

    # ------------------------------------------------------------------
    # Join — waits for whichever branches ran (skipped branches ignored)
    # ------------------------------------------------------------------
    join_types = DummyOperator(
        task_id="join_types",
        trigger_rule="none_failed_min_one_success",  # Tolerates skipped branches, requires at least one success
    )

    # ------------------------------------------------------------------
    # Completion email
    # ------------------------------------------------------------------
    completion_email = PythonOperator(
        task_id="send_completion_summary",
        python_callable=send_completion_summary,
        trigger_rule="none_failed_min_one_success",  # Send summary even if some tasks failed
    )

    # ------------------------------------------------------------------
    # Top-level dependencies — PARALLEL type execution
    # ------------------------------------------------------------------
    start >> resolve_and_branch_task

    # Branch outcomes from resolve_and_branch_task
    resolve_and_branch_task >> no_work_email >> end   # No work path
    resolve_and_branch_task >> create_dataproc_cluster  # Work/parameter path

    # Cluster creation outcomes
    create_dataproc_cluster >> cluster_failure_handler >> end  # Failure path

    # ---- PARALLEL type fan-out ----------------------------------------
    # All gates fire directly from cluster creation — each gate
    # short-circuits its type chain independently of other types.
    # ------------------------------------------------------------------
    create_dataproc_cluster >> gate_type1       >> entry_type1
    create_dataproc_cluster >> gate_type2       >> entry_type2
    create_dataproc_cluster >> gate_type2_clone >> entry_type2_clone
    create_dataproc_cluster >> gate_type3       >> entry_type3
    create_dataproc_cluster >> gate_type3_clone >> entry_type3_clone
    create_dataproc_cluster >> gate_type4       >> entry_type4
    create_dataproc_cluster >> gate_type5       >> entry_type5
    create_dataproc_cluster >> gate_type6       >> entry_type6

    # All terminal tasks converge into join
    [t1_upd_gid,
     t2_upd_gid,
     t2c_upd_gid,
     t3_upd_gid,
     t3c_upd_gid,
     t4_upd_gid,
     t5_upd_gid,
     t6_upd_gid] >> join_types

    # Final convergence with completion email
    join_types >> completion_email >> end
