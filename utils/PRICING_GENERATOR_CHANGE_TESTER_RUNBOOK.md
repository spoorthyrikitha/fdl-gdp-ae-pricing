# Pricing Generator Change Tester - Comprehensive Runbook

## 📋 Overview

The `pricing_generator_change_tester.py` is a sophisticated regression testing tool designed to validate changes to the `PricingGenerator` class by comparing SQL output between different Git branches. It automatically tests all production pipeline combinations with various feature flag configurations to ensure changes don't break existing functionality.

## 🎯 Purpose

- **Regression Testing**: Validates that code changes don't break existing PricingGenerator functionality
- **Branch Comparison**: Compares SQL outputs between master branch and feature branches
- **Comprehensive Coverage**: Tests all production pipelines with multiple feature flag combinations
- **Automated Validation**: Generates detailed reports and file comparisons
- **CI/CD Integration**: Supports automated testing workflows

## 🔧 Prerequisites

### Required Environment
- **Git Repository**: Valid Git repository with proper branch structure
- **Python 3.x**: With required modules (os, sys, subprocess, importlib, filecmp, difflib, datetime, logging, dotenv)
- **PricingGenerator Module**: `src/works/gms_unified_pricing_generator.py` must exist and be functional
- **Clean Working Directory**: No uncommitted changes (except for untracked files)

### Environment Variables (.env file)
Create a `.env` file in the project root with:
```env
FEATURE_BRANCH=your-feature-branch-name
FILE_LOCATION_BASE=/absolute/path/to/test/output/directory
```

### Directory Structure Prerequisites
```
fdl-gdp-ae-pricing/
├── .env                                      # Environment configuration
├── src/
│   └── works/
│       └── gms_unified_pricing_generator.py # Source module to test
├── utils/
│   └── pricing_generator_change_tester.py   # This script
└── [test_output_directory]/                  # Specified in FILE_LOCATION_BASE
    ├── before/                              # Auto-created: master branch outputs
    ├── after/                               # Auto-created: feature branch outputs
    ├── diff/                                # Auto-created: difference files
    └── logs/                                # Auto-created: execution logs
```

### Git Repository Requirements
- **Valid Branches**: Both `master` and your feature branch must exist
- **Clean State**: No uncommitted changes (except untracked files and the tester script itself)
- **Sync Status**: Branches should be synchronized with remote repositories
- **Access Rights**: Git commands must work without interactive prompts

## 🚀 How to Run

### Method 1: Direct Python Execution
```bash
cd /path/to/fdl-gdp-ae-pricing
python3 utils/pricing_generator_change_tester.py
```

### Method 2: Environment Variable Override
```bash
cd /path/to/fdl-gdp-ae-pricing
FEATURE_BRANCH=my-branch FILE_LOCATION_BASE=/tmp/test_output python3 utils/pricing_generator_change_tester.py
```

### Method 3: Interactive Setup
```bash
cd /path/to/fdl-gdp-ae-pricing
export FEATURE_BRANCH="feature/my-enhancement"
export FILE_LOCATION_BASE="/Users/username/pricing_tests"
python3 utils/pricing_generator_change_tester.py
```

## ⚙️ Configuration Details

### Production Pipelines Tested
The script tests all configured production pipeline combinations across:

#### **All Client Segments**
- `all/all/imp_model/type1-type6`

#### **Caremark GER**
- `caremark/ger/imp_model/type1-type6`
- `caremark/ger/algo/lp_cmps, lp_psot, lp_cust, cp`  
- `caremark/ger/adhoc/gpi_ndc`

#### **Caremark TrueCost**
- `caremark/truecost/imp_model/type1,type3,type4,type6`
- `caremark/truecost/tru_mac/type1,type3,type4,type6`
- `caremark/truecost/algo/lp_psot,lp_cust`
- `caremark/truecost/adhoc/gpi_ndc`

#### **Caremark UCL** (9 combinations)
- `caremark/ucl/imp_model/type1-type6` (6 combinations)
- `caremark/ucl/algo/lp_psot,lp_cust` (2 combinations)
- `caremark/ucl/adhoc/gpi_ndc` (1 combination)

#### **Carelon GER** (9 combinations)
- `carelon/ger/imp_model/type1-type6` (6 combinations)
- `carelon/ger/algo/lp_psot,lp_cust,sf` (3 combinations)

#### **Aetna GER** (1 combination)
- `aetna/ger/algo/sf` (1 combination)

### Feature Flag Combinations Tested
Each pipeline is tested with **5 different feature flag combinations**:

1. **Standard**: `cloning=False, use_overrides=True, use_floors=True, use_bounds=False`
2. **With Cloning**: `cloning=True, use_overrides=True, use_floors=True, use_bounds=False`
3. **No Overrides**: `cloning=False, use_overrides=False, use_floors=True, use_bounds=False`
4. **No Floors**: `cloning=False, use_overrides=True, use_floors=False, use_bounds=False`
5. **With Bounds**: `cloning=False, use_overrides=True, use_floors=True, use_bounds=True`

### Excluded Functions
The following functions are excluded from testing:
- `params` - Property, not a method
- `get_parameters` - Returns dict, not SQL
- `get_config_summary` - Returns summary, not SQL
- `preview_columns` - Returns dict, not SQL
- `_validate_inputs` - Private method
- `__init__` - Constructor
- `update_process_audit_log` - Requires process_step argument
- `generate_process_audit_log` - Requires process_step argument

## 📊 Test Execution Flow

### Phase 1: Initialization & Validation
1. **Environment Validation**: Checks `.env` file variables
2. **Directory Setup**: Creates required directory structure
3. **Git Validation**: Verifies Git is installed and branches exist
4. **Logging Setup**: Initializes file and console logging
5. **Clean State Verification**: Ensures no uncommitted changes

### Phase 2: Master Branch Testing
1. **Branch Switch**: Switches to `master` branch
2. **Remote Sync**: Pulls latest changes from `origin/master`
3. **Module Reload**: Reloads PricingGenerator module
4. **Function Discovery**: Identifies all testable methods
5. **Execution**: Tests all pipeline/flag combinations
6. **Output Save**: Saves results to `before/` directory

### Phase 3: Feature Branch Testing
1. **Branch Switch**: Switches to specified feature branch
2. **Sync Validation**: Ensures branch is synchronized with remote
3. **Module Reload**: Reloads updated PricingGenerator module
4. **Function Discovery**: Identifies all testable methods  
5. **Execution**: Tests all pipeline/flag combinations
6. **Output Save**: Saves results to `after/` directory

### Phase 4: Comparison & Reporting
1. **File Comparison**: Compares all files between `before/` and `after/`
2. **Diff Generation**: Creates detailed diffs for changed files
3. **Report Generation**: Produces comprehensive comparison report
4. **Status Summary**: Displays overall test results

## 📂 Output Structure

### File Organization
```
[FILE_LOCATION_BASE]/
├── before/                                   # Master branch outputs
│   ├── caremark_ger_imp_model_type1_generate_pricing_query_cloning_False_use_overrides_True_use_floors_True_use_bounds_False.txt
│   ├── caremark_ger_imp_model_type1_generate_pricing_query_cloning_True_use_overrides_True_use_floors_True_use_bounds_False.txt
│   └── [hundreds of other test files...]
├── after/                                    # Feature branch outputs
│   ├── [same file structure as before/]
├── diff/                                     # Difference files (only for changed outputs)
│   ├── caremark_ger_imp_model_type1_generate_pricing_query_cloning_False_use_overrides_True_use_floors_True_use_bounds_False.txt
│   └── [other diff files for changed outputs...]
└── logs/                                     # Execution logs
    └── pricing_generator_run_log_2026-03-20_14-30-25.txt
```

### File Naming Convention
```
{client_segment}_{product}_{process_type}_{sub_process}_{function_name}_{feature_flags}.txt
```

**Examples:**
```
caremark_ger_imp_model_type1_generate_pricing_query_cloning_False_use_overrides_True_use_floors_True_use_bounds_False.txt
aetna_ger_algo_sf_generate_audit_report_cloning_False_use_overrides_True_use_floors_True_use_bounds_True.txt
all_all_imp_model_type2_generate_vcml_reference_update_query_cloning_True_use_overrides_True_use_floors_True_use_bounds_False.txt
```

## 📈 Expected Performance Metrics

### Typical Execution Statistics
- **Total Test Cases**: ~410 (82 pipelines × 5 feature flags)
- **Execution Time**: 5-15 minutes (depends on PricingGenerator complexity)
- **Files Generated**: ~800-1200 files (varies by method availability)
- **Disk Space**: 100-500 MB (depends on SQL query complexity)
- **Memory Usage**: 200-500 MB peak

### Success Indicators
```
All files match exactly!
Log file saved at: /path/to/logs/pricing_generator_run_log_2026-03-20_14-30-25.txt
Branches compared: master & feature/my-enhancement
Tested 82 production pipelines
Tested 5 feature flag combinations
Total test cases: 410
```

### Warning/Error Indicators
```
warning - Discrepancies found. Please check the log file for details.
warning - Missing in after: {'file1.txt', 'file2.txt'}
Discrepancies found between /path/before/file.txt & /path/after/file.txt
```

## 🐛 Troubleshooting

### Common Issues & Solutions

#### 1. Missing Environment Variables
```
❌ Missing FEATURE_BRANCH or FILE_LOCATION_BASE in .env file.
```
**Solutions:**
- Create `.env` file in project root
- Add required environment variables with valid values
- Ensure `.env` file is in the correct directory

#### 2. Invalid Feature Branch
```
error!!! - Feature branch 'my-branch' does not exist.
```
**Solutions:**
- Verify branch name spelling in `.env` file
- Check that branch exists: `git branch -a | grep my-branch`
- Create branch if needed: `git checkout -b my-branch`
- Fetch remote branches: `git fetch origin`

#### 3. Uncommitted Changes Error
```
PLEASE COMMIT YOUR LOCAL CHANGES TO YOUR REMOTE BRANCH AND TRY AGAIN!!!
```
**Solutions:**
- Commit your changes: `git add . && git commit -m "Your message"`
- Push to remote: `git push origin your-branch`
- Or stash changes: `git stash`
- Ignore specific files if needed (script auto-ignores the tester itself)

#### 4. Branch Sync Issues
```
Branch 'feature-branch' is not in sync with remote. Ahead: 2, Behind: 0
```
**Solutions:**
- Push local commits: `git push origin your-branch`
- Pull remote changes: `git pull origin your-branch`
- Resolve merge conflicts if any
- Ensure branch is fully synchronized

#### 5. Git Not Installed
```
error!!! - Git is not installed or not available in the system PATH.
```
**Solutions:**
- Install Git: `brew install git` (macOS) or `apt install git` (Linux)
- Verify installation: `git --version`
- Add Git to PATH if needed

#### 6. Module Import Error
```
ModuleNotFoundError: No module named 'gms_unified_pricing_generator'
```
**Solutions:**
- Verify `src/works/gms_unified_pricing_generator.py` exists
- Check file path setup in the script
- Ensure Python can access the module

#### 7. Permission Denied Errors
```
PermissionError: [Errno 13] Permission denied: '/path/to/output'
```
**Solutions:**
- Check directory permissions: `ls -la /path/to/output`
- Grant write permissions: `chmod 755 /path/to/output`
- Choose different output directory with write access
- Run with appropriate user permissions

#### 8. Disk Space Issues
```
OSError: [Errno 28] No space left on device
```
**Solutions:**
- Check available disk space: `df -h`
- Clean up old test outputs
- Choose output directory with sufficient space
- Reduce test scope temporarily

#### 9. Function Execution Errors
```
error!!! - Error executing generate_some_query: [specific error]
```
**Solutions:**
- Check PricingGenerator implementation for the failing function
- Review function requirements and parameters
- Verify the pipeline combination is valid for that function
- Check logs for detailed error stack traces

#### 10. Memory Issues
```
MemoryError: Unable to allocate array
```
**Solutions:**
- Increase available memory
- Reduce concurrent executions
- Split testing into smaller batches
- Check for memory leaks in PricingGenerator

### Debug Mode
To enable more verbose debugging:

1. **Modify Logging Level** (temporary):
```python
console_handler.setLevel(logging.INFO)  # Instead of WARNING
```

2. **Add Debug Prints**:
```python
# Add after PricingGenerator instantiation
print(f"DEBUG: Testing {client_segment}/{product}/{process_type}/{sub_process}")
print(f"DEBUG: Feature flags: {kwargs}")
print(f"DEBUG: Available methods: {len(pricing_generator_functions)}")
```

3. **Single Pipeline Testing**:
```python
# Modify pricing_generator_prod_pipelines to test specific combination
self.pricing_generator_prod_pipelines = [
    {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type1'}
]
```

## 🔧 Customization Options

### Adding New Pipeline Combinations
1. **Update Pipeline List**:
```python
self.pricing_generator_prod_pipelines.append({
    'client_segment': 'new_client',
    'product': 'new_product', 
    'process_type': 'new_process',
    'sub_process': 'new_sub'
})
```

### Adding New Feature Flag Combinations
1. **Update Feature Flags**:
```python
self.feature_flag_combinations.append({
    'cloning': False,
    'use_overrides': True,
    'use_floors': True,
    'use_bounds': False,
    'new_feature': True
})
```

### Excluding Additional Functions
1. **Update Exclusion List**:
```python
self.excluded_generator_functions.extend([
    'new_function_to_exclude',
    'another_function_to_skip'
])
```

### Modifying Output Structure
1. **Custom File Naming**:
```python
# In execute_pricing_generator_function_and_save method
file_name = f"custom_{client_segment}_{function_name}.sql"
```

2. **Custom Directory Structure**:
```python
# In __init__ method  
self.file_location_custom = os.path.join(file_location_base, 'custom_output')
```

### Testing Specific Functions Only
1. **Filter Functions**:
```python
pricing_generator_functions = ['generate_pricing_query', 'generate_audit_report']
```

### Custom Comparison Logic
1. **Extend Comparison**:
```python
def custom_compare_folders(self):
    # Add custom comparison logic
    # Example: semantic comparison, ignore whitespace, etc.
```

## 📋 Validation Checklist

### Pre-Execution Validation
- [ ] **Environment Setup**: `.env` file configured with valid values
- [ ] **Git Status**: Clean working directory, no uncommitted changes
- [ ] **Branch Existence**: Both master and feature branches exist and are accessible
- [ ] **Directory Access**: Output directory writable and has sufficient space
- [ ] **Module Availability**: `gms_unified_pricing_generator.py` exists and is functional

### Post-Execution Validation
- [ ] **Execution Completion**: Script completed without critical errors
- [ ] **File Generation**: Expected number of files generated in both `before/` and `after/`
- [ ] **Log Review**: No critical errors in log file
- [ ] **Comparison Results**: Review any discrepancies found
- [ ] **Diff Analysis**: Examine diff files for unexpected changes

### Result Interpretation
- [ ] **All Match**: ✅ No regression, changes are safe
- [ ] **Expected Changes**: ✅ Known improvements, validate they're intentional
- [ ] **Unexpected Changes**: ⚠️ Potential regression, investigate further
- [ ] **Missing Files**: ❌ Functions removed or failing, fix before deployment
- [ ] **New Files**: ℹ️ New functionality added, validate implementation

## 🤝 Support & Maintenance

### Regular Maintenance Tasks
1. **Update Pipeline Matrix**: Add new production pipelines as they're introduced
2. **Review Feature Flags**: Update flag combinations as new features are added
3. **Clean Output Directories**: Periodically remove old test results
4. **Update Exclusions**: Manage excluded functions as module evolves
5. **Performance Monitoring**: Track execution times and optimize if needed

### Integration with CI/CD
1. **Automated Testing**:
```yaml
# Example GitHub Actions step
- name: Run Pricing Generator Regression Tests
  run: |
    export FEATURE_BRANCH=${{ github.head_ref }}
    export FILE_LOCATION_BASE=/tmp/pricing_tests
    python3 utils/pricing_generator_change_tester.py
```

2. **Failure Handling**:
```bash
# Exit with error code if discrepancies found
if grep -q "warning - Discrepancies found" logs/pricing_generator_run_log_*.txt; then
    exit 1
fi
```

### Best Practices
1. **Regular Testing**: Run before merging any PricingGenerator changes
2. **Baseline Updates**: Update master baseline after approved changes
3. **Documentation**: Document known acceptable differences
4. **Code Reviews**: Include test results in pull request reviews
5. **Staging Validation**: Test on staging environment before production

## 🏷️ Version History & Compatibility

### Tool Evolution
- **v1.0**: Initial implementation with basic pipeline testing
- **v1.1**: Added feature flag combination testing
- **v1.2**: Enhanced Git branch management and validation
- **v1.3**: Improved error handling and logging capabilities
- **v1.4**: Added comprehensive diff generation and reporting
- **Current**: Full production-ready regression testing framework

### Compatibility Requirements
- **Python**: 3.6+ (uses f-strings and other modern features)
- **Git**: 2.0+ (uses modern Git commands)
- **PricingGenerator**: Compatible with current module structure
- **Operating System**: Cross-platform (Windows, macOS, Linux)

---

**Last Updated**: March 20, 2026  
**Script Location**: `/utils/pricing_generator_change_tester.py`  
**Dependencies**: `gms_unified_pricing_generator.py`, `.env` configuration, Git repository  
**Test Coverage**: 82 production pipelines × 5 feature flag combinations = 410 test cases