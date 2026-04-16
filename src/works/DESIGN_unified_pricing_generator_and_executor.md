# Unified Pricing Generator & Executor — Design Document

> **Scope**: `src/works/gms_unified_pricing_generator.py`, `src/works/gms_unified_pricing_executor.py`, and the supporting utilities in `utils/`.

---

## 1. Purpose

This system dynamically generates and executes BigQuery SQL queries for MAC pricing operations. Instead of maintaining hundreds of hand-written SQL files per client/product combination, all SQL logic is expressed as Python — parameterized once and resolved at runtime. The generator produces SQL strings; the executor submits them to BigQuery.

---

## 2. Architecture Overview

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                          INVOCATION LAYER                                    │
│   DAG Script / Work Script / Notebook / CLI invokes PricingExecutor(...)    │
└──────────────────────────────┬───────────────────────────────────────────────┘
                               │ instantiates
                               ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│   PricingExecutor   (gms_unified_pricing_executor.py)                       │
│                                                                              │
│  • Holds BigQuery + GCS clients                                              │
│  • Calls PricingGenerator.generate_*() to get a SQL string                 │
│  • Resolves {placeholder} table names via .format(**table_dict)             │
│  • Submits to BigQuery via execute_query()                                   │
│  • Manages process GID lifecycle (insert → update)                          │
│  • Generates Excel QC/Audit reports to GCS                                  │
└──────────────────────────────┬───────────────────────────────────────────────┘
                               │ owns
                               ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│   PricingGenerator  (gms_unified_pricing_generator.py)                      │
│                                                                              │
│  • Validates input combination against VALID_COMBINATIONS                   │
│  • ParameterLoader._set_all_parameters() → PricingParameters dataclass      │
│  • All generate_*() methods return SQL strings with {placeholder} names     │
└──────────────────────────────────────────────────────────────────────────────┘
                               │ used by
                 ┌─────────────┴───────────────┐
                 ▼                             ▼
┌────────────────────────┐      ┌──────────────────────────────┐
│ utils/                 │      │ generated_sqls/              │
│ generate_unified_      │      │ (pre-generated SQL templates)│
│   pricing_sqls.py      │      │ caremark/ger/imp_model/...   │
│                        │      │   *_pricing_query_default.sql│
│ pricing_generator_     │      └──────────────────────────────┘
│   change_tester.py     │
└────────────────────────┘
```

### Key design principle
SQL table names are **never hardcoded** in Python. Generator methods embed `{GMS ENR PRICING TABLE}` style placeholders. The executor resolves them at runtime:
```python
sql = generator.generate_pricing_query()        # returns SQL with {placeholders}
resolved_sql = sql.format(**table_dict)         # substitutes real table names
self.execute_query(resolved_sql, "Pricing Query")
```

---

## 3. Input Parameters

`PricingGenerator` and `PricingExecutor` share the exact same constructor signature.

| Parameter | Type | Description |
|---|---|---|
| `client_segment` | str | `all`, `caremark`, `carelon`, `aetna` |
| `product` | str | `all`, `ger`, `truecost`, `ucl` |
| `process_type` | str | `imp_model`, `tru_mac`, `algo`, `adhoc` |
| `sub_process` | str | `type1`–`type6`, `maint`, `lp_cmps`, `lp_psot`, `lp_cust`, `cp`, `sf`, `gpi_ndc` |
| `cloning` | bool | `False` (default). Only meaningful for `type2` and `type3` |
| `use_overrides` | bool | `True` (default). Apply price overrides in pricing calculation |
| `use_floors` | bool | `True` (default). Apply floor prices to final amounts |
| `use_bounds` | bool | `False` (default). Apply bounds (requires `use_floors=True`) |

### Valid combinations

Only combinations in `PricingGenerator.VALID_COMBINATIONS` are accepted. Everything else raises `ValueError` at construction time. The full matrix:

```
all / all        → imp_model: type1–type6
                 → core_data: override, floor, crosswalk, base_pricing

caremark / ger   → imp_model: type1–type4, type6, maint
                 → algo:      lp_cmps, lp_psot, lp_cust, cp
                 → adhoc:     gpi_ndc, glob_maint

caremark / truecost → imp_model: type1, type3, type4, type6, maint
                    → tru_mac:  type1, type3, type4, type6, maint
                    → algo:     lp_psot, lp_cust
                    → adhoc:    gpi_ndc

caremark / ucl   → imp_model: type1–type4, type6, maint
                 → algo:      lp_psot, lp_cust
                 → adhoc:     gpi_ndc

carelon / ger    → imp_model: type1–type6, maint
                 → algo:      lp_psot, lp_cust, sf

aetna / ger      → algo: sf
```

---

## 4. What Changes When Each Parameter Changes

### 4.1 `client_segment`

Affects:
- `params.client_segment_short` → table name fragments (`cmk`, `irx`, `aet`, `all`)
- `params.pricing_tbl_nm` / `params.pricing_qc_tbl_nm` → e.g., `{GMS ENR PRICING TABLE}_type1` vs `{GMS ENR PRICING TABLE}_cmk_type1`
- SQL `WHERE` filter: `AND lower(src.client_segment) = 'caremark'` is added for non-`all` segments
- `sql_query_header` comment line
- View names in `generate_create_table_ddl()`
- MERGE `client_segment` literal in `generate_process_gid()` — title-cased: `'Caremark'`, `'Carelon'`, `'Aetna'`, `'All'`
- `use_bounds` flag forced `True` only for `aetna/ger/algo/sf` and `caremark/ger/algo/cp`

### 4.2 `product`

Affects:
- `params.product_col` → column used in source table filter
- Product filter in `src_filter_conditions`: `AND product_col = 'GER'`
- `params.stus_cd` → `stus_cd` vs `ucl_stus_cd`
- `brnd_macprc` column: `NULL` for `ger`, non-null expression for `truecost`/`ucl` in `generate_lp_approved_pricing_query()`
- View DDL in `generate_create_table_ddl()`: for `product="all"` two views are generated (one with `LIKE 'MAC%'`, one with `NOT LIKE 'MAC%'`)
- QC query `mac_apeal_cd`: `NULL` for `ger`, `prc.mac_apeal_cd` for others
- Table/file naming: `prc_cmk_ger_drug_pricing_type1` vs `prc_cmk_tru_drug_pricing_type1`

### 4.3 `process_type`

Affects almost everything:

| Derived value | `imp_model` / `tru_mac` | `algo` | `adhoc` |
|---|---|---|---|
| `src_tbl_nm` | `{GMS ENR VCML REFERENCE WRK}` | `{GMS ENR LP PRICE QC}` or CP/SF source | `{GMS ENRV GPI NDC}` |
| `src_filter_conditions` | `WHERE process_date = TODAY AND transaction_type_cd = N AND etl_processed IS NULL` | `WHERE valid_record_ind = 'Y' AND ref.vcml_id IS NOT NULL` | same as algo |
| `customer_id` | `src.customer_id` | `ref.customer_id` | `ref.customer_id` |
| `chnl_ind` | `src.chnl_ind` | `ref.chnl_ind` | `ref.chnl_ind` |
| `scale_factor` | `src.scale_factor_new` | `src.scale_factor` (cp/sf) or `ref.scale_factor` | `ref.scale_factor` |
| `run_id` | `'IM-T1-' + timestamp` | `src.run_id` | derived |
| `process_gid` function | `GENERATE_UUID()` | `CAST(UNIX_SECONDS(...) AS STRING)` | same as algo |
| VCML reference queries | All three generated | Only for `cp`/`sf` | Not generated |
| `process_name` | `IMP_MODEL - Base MAC Change` etc. | `LP_PSOT`, `CP_ALGO` etc. | `GPI_NDC` |

`process_type` also controls which `generate_*` methods are available/meaningful (some return "not applicable" messages for wrong types).

### 4.4 `sub_process`

Affects:
- `params.transaction_type_cd` — `sub_process.replace("type", "")` → `"1"`, `"2"`, etc.
- `params.process_name` — see the mapping table below
- `run_id` suffix: `'IM-T1-'`, `'IM-T2-'`, `'IM-T2C-'` (with `cloning=True`), etc.
- `src_filter_conditions`: the `transaction_type_cd = 'N'` clause uses the derived number
- `base_mac_list_id` ref: `type1` and `type3` use `src.base_mac_list_id_new`; others use `src.base_mac_list_id_old`
- `pricing_tbl_nm` suffix and file name prefix (see section 4.4a below)
- **VCML update/insert availability**: only certain sub-processes have functional VCML queries

#### 4.4a `sub_process` → `process_name` mapping

| `process_type` | `sub_process` | `cloning` | `process_name` |
|---|---|---|---|
| `imp_model` | `type1` | - | `IMP_MODEL - Base MAC Change` |
| `imp_model` | `type2` | `False` | `IMP_MODEL - Scale Factor Change` |
| `imp_model` | `type2` | `True` | `IMP_MODEL - Scale Factor Clone` |
| `imp_model` | `type3` | `False` | `IMP_MODEL - New VCML Creation` |
| `imp_model` | `type3` | `True` | `IMP_MODEL - New VCML Clone` |
| `imp_model` | `type4` | - | `IMP_MODEL - VCML Deactivation` |
| `imp_model` | `type6` | - | `IMP_MODEL - VCML Reactivation` |
| `tru_mac` | `type1` | - | `TRU_MAC - Base MAC Change` |
| `algo` | `lp_psot` | — | `LP_PSOT` |
| `algo` | `lp_cust` | — | `LP_CUSTOM` |
| `algo` | `lp_cmps` | — | `LP_CMPS` |
| `algo` | `sf` | — | `SF_ALGO` |
| `algo` | `cp` | — | `CP_ALGO` |

#### 4.4b `sub_process` → `created_text_file_name` mapping

| `sub_process` | `cloning` | prefix |
|---|---|---|
| `type1` | - | `'{PRODUCT}_Work_Table_Option_1_Base_MAC_Change'` |
| `type2` | `False` | `'{PRODUCT}_Work_Table_Option_2_Scale_Factor_Change'` |
| `type2` | `True` | `'{PRODUCT}_Work_Table_Option_2_SF_Clone_VCML'` |
| `type3` | `False` | `'{PRODUCT}_Work_Table_Option_3_New_VCML_Creation'` |
| `type3` | `True` | `'{PRODUCT}_Work_Table_Option_3_New_Clone_VCML'` |
| `type4` | - | `'{PRODUCT}_Work_Table_Option_4_VCML_Deactivation'` |
| `type6` | - | `'{PRODUCT}_Work_Table_Option_6_VCML_Reactivation'` |
| `lp_psot`/`lp_cust`/`lp_cmps`/`cp`/`sf` | — | `customer_id || '_' || run_id || '_' || process_gid` |

### 4.5 `cloning` (bool)

Only meaningful for `sub_process` in `[type2, type3]`. Affects:
- `process_name`: changes `Scale Factor Change` → `Scale Factor Clone`, `New VCML Creation` → `New VCML Clone`
- `src_filter_conditions`: adds `AND src.clone_vcml IS NOT NULL` (vs `IS NULL`)
- `run_id`: appends `C` → `'IM-T2C-' + timestamp`
- `pricing_tbl_nm` suffix: `type2_clone` (vs `type2`)
- `created_text_file_name_prefix`
- `generate_create_table_ddl`: table name gets `_clone` suffix
- VCML reference insert: `src.clone_vcml_id` used as source in clone path

### 4.6 `use_overrides` (bool)

Controls whether override amounts are applied in final price calculation:
- `params.override_amt_cols` — populated vs empty
- `params.override_join` — `LEFT JOIN {GMS ENR PRICE OVERRIDE}` included vs excluded
- `params.calc_amt_cols` — override logic in `CASE WHEN` expressions present vs bypassed
- Only applies to `imp_model` and `tru_mac`; always `False` for `algo`/`adhoc`

### 4.7 `use_floors` (bool)

Controls whether floor prices bound the final output downward:
- `params.floor_amt_cols` — populated vs empty
- `params.floor_join` — `LEFT JOIN {GMS ENR FLOOR}` included vs excluded
- `params.final_calc_amt_cols` — `GREATEST(calc_amt, floor_amt)` expression vs `calc_amt` directly
- If `use_floors=False`, `use_bounds` has no effect (bounds require floors)

### 4.8 `use_bounds` (bool)

Controls whether cap/floor bounds constrain the price range. Requires `use_floors=True`.
- `params.floor_join` — bounds clause added to floor join
- `cap_amt` column: populated vs `NULL`
- Forced `True` for: `aetna/ger/algo/sf` and `caremark/ger/algo/cp`

---

## 5. SQL Generation Methods on `PricingGenerator`

| Method | Returns | Available for |
|---|---|---|
| `generate_process_gid(task_name)` | MERGE into process ID table | All |
| `update_process_gid(task_name, failed_reason)` | UPDATE process status | All |
| `generate_process_audit_log(process_step)` | INSERT into audit log | All |
| `update_process_audit_log(process_step, failed_reason, logfile_path)` | UPDATE audit log end_time + status | All |
| `generate_create_table_ddl(...)` | CREATE TABLE + CREATE VIEW DDL | All |
| `generate_pricing_query()` | TRUNCATE + INSERT INTO pricing table | All |
| `generate_pricing_deactivate_query()` | UPDATE pricing table to deactivate | `type1`, `type3`, `type6` |
| `generate_pricing_history_query()` | INSERT INTO pricing history | All |
| `generate_pricing_qc_query()` | INSERT INTO QC table with validation flags | All |
| `generate_pricing_qc_summary(...)` | SELECT QC pass-rate summary | All |
| `generate_pricing_qc_failures_detail(...)` | SELECT detailed QC failures | All |
| `generate_audit_report()` | INSERT into audit report | All |
| `generate_audit_report_agg_data(medd_ind)` | SELECT aggregated audit data | All |
| `generate_vcml_reference_update_query()` | UPDATE VCML ref table | `type1`, `type2`, `type4`, `type5` (imp_model) + `cp`, `sf` (algo) |
| `generate_vcml_reference_insert_query()` | INSERT into VCML ref table | `type1`, `type2`, `type3`, `type6` (imp_model) + `cp`, `sf` (algo) |
| `generate_vcml_reference_work_update_query()` | UPDATE VCML ref work table | `imp_model` only |
| `generate_lp_approved_pricing_query()` | INSERT into LP approved staging | `algo/lp_cmps`, `lp_psot`, `lp_cust` |
| `generate_cp_approved_pricing_query()` | INSERT into CP approved staging | `algo/cp`, `sf` |
| `generate_cp_approved_bounds_query()` | INSERT into CP bounds staging | `algo/cp`, `sf` |
| `generate_lp_price_qc_query()` | INSERT LP QC with overlap/term checks | `algo/lp_*` |
| `generate_cp_price_qc_query()` | INSERT CP QC | `algo/cp`, `sf` |

> **Note**: Methods called on an unsupported combination return a `-- NOT APPLICABLE` SQL comment string rather than raising an exception.

---

## 6. Execution Flow in `PricingExecutor`

### 6.1 Initialization

```python
executor = PricingExecutor(
    client_segment="caremark",
    product="ger",
    process_type="imp_model",
    sub_process="type1"
)
# Internally creates PricingGenerator with same args
# Initializes bigquery.Client() and storage.Client()
```

### 6.2 Single step execution

```python
result = executor.execute_process_step(
    step_name="PRICING_GENERATION",
    process_type="pricing_query",
    table_dict=my_table_dict,
    env="dev"
)
```

`execute_process_step` dispatches to the correct internal method via the `process_functions` dict. On failure it: prints the error, calls `update_process_gid()` with the error message, then re-raises.

### 6.3 Full workflow execution

```python
summary = executor.execute_complete_workflow(
    table_dict=my_table_dict,
    task_name_prefix="PRICING_GENERATOR"
)
```

The execution sequence is determined by `_get_execution_sequence()` using the `sub_process`:

| sub_process | Steps (in order) |
|---|---|
| `type1`, `type6` | pricing_query → pricing_deactivate → pricing_qc → pricing_qc_report → pricing_history → audit_report → vcml_ref_update → vcml_ref_insert → vcml_ref_work_update |
| `type3` | pricing_query → pricing_deactivate → pricing_qc → pricing_qc_report → pricing_history → audit_report → vcml_ref_insert → vcml_ref_work_update |
| `type2` | pricing_query → pricing_qc → pricing_qc_report → pricing_history → audit_report → vcml_ref_update → vcml_ref_insert → vcml_ref_work_update |
| `type4`, `type5` | vcml_ref_update → vcml_ref_work_update |

### 6.4 `table_dict` — the runtime table name resolver

`table_dict` maps placeholder keys to actual BigQuery fully-qualified table names:

```python
table_dict = {
    "GMS ENR PRICING TABLE": "anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_cmk_ger_drug_pricing_type1",
    "GMS ENR PROCESS ID": "anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_all_process_id",
    "GMS ENR VCML REF": "anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_all_vcml_reference",
    "GMS ENR VCML REFERENCE WRK": "anbc-dev.fdl_gdp_ae_ent_enr_dev.prc_all_vcml_reference_work",
    # ... (all {placeholder} keys used in the generated SQLs)
}
```

Every call path ends with `sql.format(**table_dict)` before submitting to BigQuery.

---

## 7. How to Invoke

### 7.1 From a DAG / work script (production path)

```python
from gms_unified_pricing_executor import PricingExecutor

executor = PricingExecutor(
    client_segment="caremark",
    product="ger",
    process_type="imp_model",
    sub_process="type1",
    use_overrides=True,
    use_floors=True,
    use_bounds=False
)

table_dict = { ... }   # environment-specific table name mappings

# Option A: run the full workflow end-to-end
summary = executor.execute_complete_workflow(table_dict, task_name_prefix="CMK_GER_IMP1")

# Option B: run a single step
executor.execute_process_step("PRICING_QUERY", "pricing_query", table_dict, env="dev")
```

### 7.2 From a Jupyter notebook (preview/debug path)

```python
from gms_unified_pricing_generator import PricingGenerator

gen = PricingGenerator(
    client_segment="caremark",
    product="ger",
    process_type="imp_model",
    sub_process="type1"
)

# Print configuration summary
print(gen.get_config_summary())

# Preview the generated SQL (still has {placeholders})
print(gen.generate_pricing_query())

# Resolve placeholders manually for debugging
sql = gen.generate_pricing_query().format(**table_dict)
print(sql)
```

### 7.3 Pre-generate all SQL files for review

```bash
cd /Users/c257346/github_emu/fdl-gdp-ae-pricing
python3 utils/generate_unified_pricing_sqls.py
```

Output is written to `generated_sqls/<client_segment>/<product>/<process_type>/<sub_process>/<flag_variant>/`.  
Run this after any change to `gms_unified_pricing_generator.py` and commit the diff for code review.

See [utils/GENERATE_UNIFIED_PRICING_SQLS_RUNBOOK.md](../utils/GENERATE_UNIFIED_PRICING_SQLS_RUNBOOK.md) for full details.

### 7.4 Test generator changes against master

```bash
# Set up .env
echo "FEATURE_BRANCH=feature/my-change" >> utils/.env
echo "FILE_LOCATION_BASE=/tmp/pricing_test_output" >> utils/.env

cd <Local_Repo_Path>/fdl-gdp-ae-pricing
python3 utils/pricing_generator_change_tester.py
```

The tester:
1. Generates SQL for all 47 production pipelines × 6 feature flag combinations on `master`
2. Switches to your feature branch, regenerates all outputs
3. Produces line-by-line diff files in `FILE_LOCATION_BASE/diff/`
4. Logs the full comparison report to `FILE_LOCATION_BASE/logs/`

See [utils/PRICING_GENERATOR_CHANGE_TESTER_RUNBOOK.md](../utils/PRICING_GENERATOR_CHANGE_TESTER_RUNBOOK.md) for full details.

---

## 8. SQL Placeholder Reference

All `{PLACEHOLDER}` keys used across generator methods:

| Placeholder | Description |
|---|---|
| `{GMS ENR PRICING TABLE}` | Main pricing staging table (suffix `_type1`, `_lp_psot`, etc. appended in Python) |
| `{GMS ENR PRICING QC TABLE}` | QC rejects staging table |
| `{GMS ENR PROCESS ID}` | Process GID tracking table |
| `{GMS ENR PROCESS AUDIT LOG}` | Per-step audit log |
| `{GMS ENR VCML REF}` | VCML Reference table |
| `{GMS ENR VCML REFERENCE WRK}` | VCML Reference Work (source for imp_model) |
| `{GMS ENR PRICING HIST}` | Pricing history table |
| `{GMS ENR PRICING AUDIT REPORT}` | Audit report table |
| `{GMS ENR PRICE OVERRIDE}` | Price override table |
| `{GMS ENR FLOOR}` | Floor price table |
| `{GMS ENR LP APPROVED}` | LP approved pricing staging |
| `{GMS ENR LP PRICE QC}` | LP QC table (source for LP algo) |
| `{GMS ENR CP APPROVED}` | CP approved pricing staging |
| `{GMS ENR CP APPROVED BOUNDS}` | CP bounds staging |
| `{GMS ENRV VCML REF}` | VCML Reference view |
| `{GMS ENRV CURRENT PRICING}` | Current pricing view |
| `{GMS ENRV HARD LOCK CLIENTS}` | Hard-locked clients view |
| `{GMS ENRV SF RECOMMENDATION}` | SF recommendation view (source for sf algo) |
| `{GMS ENRV CP FACTORS}` | CP factors view |
| `{GMS ENRV CP RUN REVIEW STATUS}` | CP run review status view |
| `{GMS ENRV CP BOUNDS}` | CP bounds view |
| `{GMS LP PRICE RECOMMENDATIONS}` | LP price recommendations source |
| `{GMS LP RUN REVIEW STATUS}` | LP run review status |
| `{GMS ENRV GPI NDC}` | GPI/NDC source for adhoc |
| `{GMS ENRV MEDD CLIENTS}` | MEDD client indicator view |

---

## 9. Error Handling Pattern

At the executor level, every `generate_and_execute_*` method follows:

```python
try:
    sql = self.pricing_generator.generate_*()
    resolved = sql.format(**table_dict)
    return self.execute_query(resolved, "description")
except Exception as e:
    raise Exception(f"✗ Failed to execute ...: {e}")
```

In `execute_process_step`, on any step failure:
1. An `error_msg` is composed: `"✗ Step '{step_name}' failed: {str(e)}"`
2. `update_process_gid(step_name, failed_reason=error_msg)` is called — this executes the UPDATE SQL on `{GMS ENR PROCESS ID}` to mark the run as `failed` (updating `process_status/updated_by/updated_ts` only; it does **not** persist `failed_reason` into `{GMS ENR PROCESS ID}`)
3. If process-audit logging is enabled, `update_process_audit_log(..., failed_reason=error_msg)` is called to record the error text in the audit log
4. The exception is re-raised to the caller (DAG / work script)

In `update_process_audit_log`, `failed_reason` is sanitized before embedding in the audit-log SQL:
- Newlines collapsed to spaces
- Single quotes doubled (`'` → `''` for SQL safety)
- `None` written as SQL `NULL` (unquoted)

---

## 10. Pre-generated SQL Files vs On-the-fly Generation

| Aspect | Pre-generated (`generated_sqls/`) | On-the-fly (`PricingExecutor`) |
|---|---|---|
| **Purpose** | Audit, code review, SQL linting, documentation | Actual DAG/pipeline execution |
| **Table names** | Still contain `{PLACEHOLDER}` | Resolved via `table_dict` |
| **Freshness** | Must re-run `generate_unified_pricing_sqls.py` after any generator change | Always current — generated from live code |
| **When to use** | PR review, onboarding, regression diffs | Production runs |
| **Edit directly?** | No — outputs only, never edit by hand | N/A |
| **Committed to git?** | Yes — diffs show SQL impact of code changes | N/A |

**Rule**: `generated_sqls/` files are outputs, not source. The single source of truth is `gms_unified_pricing_generator.py`.

---

## 11. Adding a New Combination

To add a new client/product/process/sub-process:

1. **`gms_unified_pricing_generator.py`**: Add the entry to `VALID_COMBINATIONS`
2. **`gms_unified_pricing_generator.py`**: Add any new `if sub_process == 'new_type':` branches inside `_set_all_parameters()` (for `src_tbl_nm`, `src_filter_conditions`, `run_id`, etc.)
3. **`utils/generate_unified_pricing_sqls.py`**: Add the new sub-process to `get_methods_for_process_type()` with the correct method list, and to `get_feature_flag_combinations()` with correct flag defaults
4. **`utils/pricing_generator_change_tester.py`**: Add the new pipeline dict to `self.pricing_generator_prod_pipelines`
5. **Run** `python3 utils/generate_unified_pricing_sqls.py` — new `.sql` files appear under `generated_sqls/`
6. **Run** the change tester to confirm no regressions on existing pipelines
7. **Commit** both the generator changes and the new `generated_sqls/` files together

---

## 12. What Is Not Covered Here (Gaps to Be Aware Of)

| Gap | Notes |
|---|---|
| `table_dict` construction | Not defined in either file — assembled by the calling DAG/work script per environment. A central `table_dict` registry per environment would reduce duplication. |
| `maint` sub-process SQL methods | `get_methods_for_process_type()` treats `maint` identically to `type4/type5` (VCML-only). Verify this is intentional for all client segments. |
| `core_data` process type | Listed in `VALID_COMBINATIONS` for `all/all` but no `generate_*` methods or executor steps exist for it yet. |
| `glob_maint` adhoc sub-process | In `VALID_COMBINATIONS` for `caremark/ger` but not present in `pricing_generator_prod_pipelines` in the change tester. |
| `generate_pricing_qc_query` vs `generate_lp_price_qc_query` | Two separate QC query generators — `generate_pricing_qc_query` for `imp_model`/`tru_mac`, `generate_lp_price_qc_query` for LP algo. Ensure `execute_process_step`'s `pricing_qc` key routes to the correct one per `process_type`. |
| `pricing_qc_report` in execution sequence | Currently only `generate_pricing_qc_comprehensive_report` is wired. The standalone `pricing_qc_summary` and `pricing_qc_failures_detail` process types exist in `process_functions` but are not in any `_get_execution_sequence()` sequence. |
| Environment config (`.env`) | Required only for the change tester. Production `table_dict` values are expected to come from the DAG/Airflow variables — this is not documented in either source file. |

---

## 13. File Reference

| File | Role |
|---|---|
| [src/works/gms_unified_pricing_generator.py](../src/works/gms_unified_pricing_generator.py) | Single source of truth for all SQL logic |
| [src/works/gms_unified_pricing_executor.py](../src/works/gms_unified_pricing_executor.py) | BigQuery execution wrapper; process GID management; Excel report generation |
| [utils/generate_unified_pricing_sqls.py](../utils/generate_unified_pricing_sqls.py) | Bulk pre-generation of all SQL template files |
| [utils/pricing_generator_change_tester.py](../utils/pricing_generator_change_tester.py) | Regression tester: master vs feature branch SQL diff |
| [utils/GENERATE_UNIFIED_PRICING_SQLS_RUNBOOK.md](../utils/GENERATE_UNIFIED_PRICING_SQLS_RUNBOOK.md) | Step-by-step runbook for the SQL generation script |
| [utils/PRICING_GENERATOR_CHANGE_TESTER_RUNBOOK.md](../utils/PRICING_GENERATOR_CHANGE_TESTER_RUNBOOK.md) | Step-by-step runbook for the change tester |
| [generated_sqls/](../generated_sqls/) | Auto-generated SQL template output (do not hand-edit) |
| [utils/.env](../utils/.env) | Local environment config for change tester (`FEATURE_BRANCH`, `FILE_LOCATION_BASE`) |
