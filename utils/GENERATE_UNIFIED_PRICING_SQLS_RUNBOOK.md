# Generate Unified Pricing SQLs - Runbook

## 📋 Overview

The `generate_unified_pricing_sqls.py` script is a comprehensive SQL generation tool that creates SQL files for all valid pricing generator combinations defined in the `VALID_COMBINATIONS` matrix. This script automatically generates hundreds of SQL files for different client segments, products, process types, and sub-processes with appropriate feature flag configurations.

## 🎯 Purpose

- **Bulk SQL Generation**: Creates SQL files for all valid combinations in the pricing system
- **Feature Flag Management**: Handles different feature flag configurations (overrides, floors, bounds, cloning)
- **Process Type Coverage**: Supports `imp_model`, `algo`, and `adhoc` process types
- **Clean Regeneration**: Automatically cleans up previous files before generating new ones
- **Organized Output**: Creates a well-structured directory hierarchy for easy navigation

## 🔧 Prerequisites

### Required Files
- `src/works/gms_unified_pricing_generator.py` - Contains the `PricingGenerator` class
- Python 3.x environment
- Execute permissions on the script

### Directory Structure
```
fdl-gdp-ae-pricing/
├── src/
│   └── works/
│       └── gms_unified_pricing_generator.py  # Source of PricingGenerator
├── utils/
│   ├── generate_unified_pricing_sqls.py     # This script
│   └── GENERATE_UNIFIED_PRICING_SQLS_RUNBOOK.md  # This runbook
└── generated_sqls/                           # Output directory (auto-created)
```

### Permissions
Ensure the script has execute permissions:
```bash
chmod +x utils/generate_unified_pricing_sqls.py
```

## 🚀 How to Run

### Method 1: Direct Python Execution
```bash
cd /path/to/fdl-gdp-ae-pricing
python3 utils/generate_unified_pricing_sqls.py
```

### Method 2: Script Execution
```bash
cd /path/to/fdl-gdp-ae-pricing
./utils/generate_unified_pricing_sqls.py
```

### Method 3: From Utils Directory
```bash
cd utils
python3 generate_unified_pricing_sqls.py
```

## ⚙️ What the Script Does

### 1. **Cleanup Phase**
- 🧹 Removes existing `generated_sqls/` directory
- ✅ Ensures clean regeneration without conflicts

### 2. **Import & Validation**
- 📦 Imports `PricingGenerator` class from `src/works/`
- 🔍 Validates all dependencies are available
- ❌ Exits gracefully if imports fail

### 3. **SQL Generation Process**
- 🔄 Iterates through all combinations in `VALID_COMBINATIONS`
- 🎯 Creates `PricingGenerator` instances for each combination
- 📝 Generates SQL files using appropriate methods
- 📁 Organizes output in structured directory hierarchy

### 4. **Method Selection Logic**
The script intelligently selects SQL generation methods based on process type and sub-process:

#### **imp_model Process Types:**
- **type1**: Full workflow — pricing + VCML, including deactivation
- **type2**: Full workflow — pricing + VCML, excluding `pricing_deactivate`
- **type3, type6**: Pricing + VCML workflow, excluding `vcml_ref_update`
- **type4, type5**: VCML-only — `vcml_ref_update` + `vcml_ref_work_update` (no inserts, no pricing)
- **maint**: Pricing-only workflow — `pricing_query`, `pricing_deactivate`, `pricing_history`, `audit_report` (no VCML operations)

#### **algo Process Types:**
- **LP processes (all sub_processes except `cp`/`sf`)**: List price processes — no deactivation step
- **cp, sf**: Competitive pricing & seller financing — includes VCML ref update/insert; no deactivation step

#### **adhoc Process Types:**
- Basic pricing with audit and QC

### 5. **Feature Flag Configuration**
Automatically applies appropriate feature flags:

#### **imp_model processes:**
- `use_overrides=True`, `use_floors=True`, `use_bounds=False`
- `cloning=True` only for type2 and type3 (creates both default and cloning variants)

#### **algo/adhoc processes:**
- `cloning=False`, `use_overrides=True`, `use_floors=True`
- `use_bounds=True` for specific combinations:
  - `aetna/ger/algo/sf`
  - `caremark/ger/algo/cp`

## 📂 Output Structure

### Directory Hierarchy
```
generated_sqls/
├── aetna/
│   ├── cmk/
│   │   ├── algo/
│   │   │   ├── cp/
│   │   │   │   └── default/
│   │   │   │       ├── aetna_cmk_algo_cp_create_table_ddl_default.sql
│   │   │   │       ├── aetna_cmk_algo_cp_pricing_query_default.sql
│   │   │   │       └── ... (other SQL files)
│   │   │   └── sf/
│   │   └── imp_model/
│   │       ├── type1/
│   │       ├── type2/
│   │       │   ├── default/
│   │       │   └── cloning/  # Additional variant for type2
│   │       └── type3/
│   └── ger/
├── caremark/
└── gms/
```

### File Naming Convention
```
{client_segment}_{product}_{process_type}_{sub_process}_{operation_name}_{flag_name}.sql
```

**Example:**
```
aetna_cmk_algo_cp_pricing_query_default.sql
caremark_ger_imp_model_type2_vcml_ref_update_cloning.sql
gms_irx_imp_model_maint_process_gid_default.sql
```

## 📊 Generated SQL Operations

### Base Operations (All Process Types)
- `create_table_ddl` - Table creation scripts
- `process_gid` - Process GID generation
- `updated_process_gid` - Process GID updates

### imp_model Specific Operations
- `pricing_query` - Main pricing generation query
- `pricing_deactivate` - Pricing deactivation logic (not for type2)
- `pricing_history` - Historical pricing tracking
- `audit_report` - Audit reporting queries
- `vcml_ref_update` - VCML reference updates
- `vcml_ref_insert` - VCML reference inserts
- `vcml_ref_work_update` - VCML work table updates

### algo Specific Operations

#### LP processes (all sub_processes except `cp` and `sf`)
- `lp_approved_pricing` - LP algo approved pricing
- `lp_price_qc` - LP algo approved prices quality control
- `pricing_query` - Algorithm-based pricing
- `pricing_history` - Historical pricing tracking
- `audit_report` - Audit reporting

> Note: `pricing_deactivate` is **not** included for any algo process.

#### CP/SF processes (`cp` and `sf` sub_processes)
- `cp_approved_pricing` - Composite algo approved pricing
- `cp_approved_bounds` - Composite algo approved bounds
- `cp_price_qc` - Composite algo pricing QC
- `pricing_query` - Algorithm-based pricing
- `pricing_history` - Historical pricing tracking
- `audit_report` - Audit reporting
- `vcml_ref_update` - VCML reference updates (CP/SF only)
- `vcml_ref_insert` - VCML reference inserts (CP/SF only)

> Note: `pricing_deactivate` is **not** included for any algo process.

### adhoc Specific Operations
- `lp_price_qc` - LP price quality control (runs before pricing workflow)
- `pricing_query` - Ad-hoc pricing generation
- `pricing_history` - Historical pricing tracking
- `audit_report` - Audit reporting

> Note: `pricing_deactivate` is **not** included for adhoc processes (shares the same method list as algo).

## 🔍 Understanding the Output

### SQL File Headers
Each generated SQL file contains:
```sql
-- Generated SQL for aetna/cmk/algo/cp - pricing_query
-- Feature Flags: default - {'cloning': False, 'use_overrides': True, 'use_floors': True, 'use_bounds': False}
-- Generated on: 2026-03-20 14:30:25
-- Parameters: client_segment=aetna, product=cmk, process_type=algo, sub_process=cp

-- Actual SQL content follows...
```

### Success/Error Indicators
- ✅ **Generated**: File created successfully
- ⚠️ **Method not found**: SQL generation method doesn't exist
- ❌ **Error**: Exception occurred during generation

## 🐛 Troubleshooting

### Common Issues & Solutions

#### 1. Import Error: No module named 'gms_unified_pricing_generator'
```
Error importing PricingGenerator: No module named 'gms_unified_pricing_generator'
Looked in: /path/to/src/works
```
**Solutions:**
- Verify `src/works/gms_unified_pricing_generator.py` exists
- Check Python path configuration in the script
- Ensure you're running from the correct directory

#### 2. Permission Denied
```
PermissionError: [Errno 13] Permission denied: 'generated_sqls'
```
**Solutions:**
- Check file/directory permissions
- Ensure write access to the project directory
- Run with appropriate user permissions

#### 3. Method Not Found Warnings
```
⚠️  Method generate_some_query not found, skipping some_operation
```
**Solutions:**
- Update `PricingGenerator` class to include missing methods
- Check method name mappings in `get_methods_for_process_type()`
- Verify the combination is valid for the specific method

#### 4. Generator Creation Errors
```
❌ Error creating generator for aetna/cmk/algo/cp: Invalid combination
```
**Solutions:**
- Check `VALID_COMBINATIONS` matrix in `PricingGenerator`
- Verify the combination is actually supported
- Review parameter validation logic

#### 5. Incomplete File Generation
**Symptoms:** Some files missing or partial generation
**Solutions:**
- Check console output for specific errors
- Review available disk space
- Verify all required dependencies are installed

### Debug Mode
Add debug prints by modifying the script temporarily:
```python
# Add after PricingGenerator creation
print(f"DEBUG: Created generator with params: {generator.params}")
print(f"DEBUG: Available methods: {[m for m in dir(generator) if m.startswith('generate_')]}")
```

## 📈 Performance Expectations

### Typical Generation Metrics
- **Total Files**: ~300-500 SQL files (depends on VALID_COMBINATIONS)
- **Execution Time**: 30-60 seconds
- **Disk Space**: ~50-100 MB (varies with SQL complexity)
- **Memory Usage**: ~100-200 MB peak

### Optimization Tips
- **Regular Cleanup**: The script handles this automatically
- **Monitoring**: Watch console output for progress indicators
- **Validation**: Check final file counts against expected combinations

## 🔧 Customization Options

### Adding New Process Types
1. Update `get_methods_for_process_type()` function
2. Define method mappings for the new process type
3. Update `get_feature_flag_combinations()` if special flags needed

### Adding New Operations
1. Implement method in `PricingGenerator` class
2. Add method mapping in appropriate process type section
3. Update documentation

### Modifying Feature Flags
1. Update `get_feature_flag_combinations()` function
2. Define logic for when specific flags should be applied
3. Test with representative combinations

### Changing Output Structure
1. Modify `output_dir` construction in `generate_sql_files()`
2. Update filename generation logic
3. Adjust documentation accordingly

## 📋 Validation Checklist

After running the script, verify:

- [ ] **Console Output**: No critical errors reported
- [ ] **File Count**: Matches expected number based on combinations
- [ ] **Directory Structure**: Well-organized hierarchy created
- [ ] **File Content**: SQL files contain valid headers and content
- [ ] **Completeness**: All expected combinations generated
- [ ] **Feature Flags**: Correct flag combinations applied

## 🤝 Support & Maintenance

### Regular Maintenance Tasks
- **Update VALID_COMBINATIONS**: As new combinations are supported
- **Add New Methods**: When new SQL operations are needed
- **Review Feature Flags**: Ensure logic matches business requirements
- **Performance Monitoring**: Track generation times and optimize as needed

### Getting Help
- **Console Output**: First source of debugging information
- **Method Documentation**: Check `PricingGenerator` class documentation
- **Error Logs**: Review Python stack traces for detailed error information
- **Testing**: Use smaller subsets of combinations for debugging

## 🏷️ Version History

- **v1.0**: Initial implementation with basic combination support
- **v1.1**: Added feature flag logic and improved error handling
- **v1.2**: Enhanced directory structure and file naming conventions
- **v1.3**: Added comprehensive process type support and method selection
- **Current**: Full production-ready version with complete coverage

---

**Last Updated**: April 2, 2026  
**Script Location**: `/utils/generate_unified_pricing_sqls.py`  
**Dependencies**: `src/works/gms_unified_pricing_generator.py`