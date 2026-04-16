import os
import sys
import subprocess
import importlib
import filecmp
import difflib
import datetime
import logging
from dotenv import load_dotenv

# Add src/works directory to Python path
script_dir = os.path.dirname(os.path.abspath(__file__))
src_works_dir = os.path.join(os.path.dirname(script_dir), 'src', 'works')
sys.path.insert(0, src_works_dir)


class PricingGeneratorBranchComparator:
    def __init__(self, feature_branch, file_location_base):
        self.feature_branch = feature_branch
        self.file_location_base = file_location_base
        if not os.path.isdir(self.file_location_base):
            raise ValueError(f"error!!! - Invalid file location base: {self.file_location_base}")
            
        self.file_location_before = os.path.join(file_location_base, 'before')
        self.file_location_after = os.path.join(file_location_base, 'after')
        self.file_location_diff = os.path.join(file_location_base, 'diff')
        self.file_location_logs = os.path.join(file_location_base, 'logs')
        os.makedirs(self.file_location_logs, exist_ok=True)
        self._validate_inputs()
        self._setup_logging()
        self._check_git_installed()
        

        self.pricing_generator_prod_pipelines = [
            # All client segment pipelines
            {'client_segment': 'all', 'product': 'all', 'process_type': 'imp_model', 'sub_process': 'type1'},
            {'client_segment': 'all', 'product': 'all', 'process_type': 'imp_model', 'sub_process': 'type2'},
            {'client_segment': 'all', 'product': 'all', 'process_type': 'imp_model', 'sub_process': 'type3'},
            {'client_segment': 'all', 'product': 'all', 'process_type': 'imp_model', 'sub_process': 'type4'},
            {'client_segment': 'all', 'product': 'all', 'process_type': 'imp_model', 'sub_process': 'type5'},
            {'client_segment': 'all', 'product': 'all', 'process_type': 'imp_model', 'sub_process': 'type6'},
            {'client_segment': 'all', 'product': 'all', 'process_type': 'imp_model', 'sub_process': 'maint'},
            
            # Caremark GER pipelines
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type1'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type2'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type3'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type4'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type5'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type6'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'maint'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'algo', 'sub_process': 'lp_cmps'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'algo', 'sub_process': 'lp_psot'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'algo', 'sub_process': 'lp_cust'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'algo', 'sub_process': 'cp'},
            {'client_segment': 'caremark', 'product': 'ger', 'process_type': 'adhoc', 'sub_process': 'gpi_ndc'},
            
            # Caremark TrueCost pipelines
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'imp_model', 'sub_process': 'type1'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'imp_model', 'sub_process': 'type3'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'imp_model', 'sub_process': 'type4'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'imp_model', 'sub_process': 'type6'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'imp_model', 'sub_process': 'maint'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'tru_mac', 'sub_process': 'type1'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'tru_mac', 'sub_process': 'type3'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'tru_mac', 'sub_process': 'type4'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'tru_mac', 'sub_process': 'type6'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'algo', 'sub_process': 'lp_psot'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'algo', 'sub_process': 'lp_cust'},
            {'client_segment': 'caremark', 'product': 'truecost', 'process_type': 'adhoc', 'sub_process': 'gpi_ndc'},
            
            # Caremark UCL pipelines
            {'client_segment': 'caremark', 'product': 'ucl', 'process_type': 'imp_model', 'sub_process': 'type1'},
            {'client_segment': 'caremark', 'product': 'ucl', 'process_type': 'imp_model', 'sub_process': 'type2'},
            {'client_segment': 'caremark', 'product': 'ucl', 'process_type': 'imp_model', 'sub_process': 'type3'},
            {'client_segment': 'caremark', 'product': 'ucl', 'process_type': 'imp_model', 'sub_process': 'type4'},
            {'client_segment': 'caremark', 'product': 'ucl', 'process_type': 'imp_model', 'sub_process': 'type5'},
            {'client_segment': 'caremark', 'product': 'ucl', 'process_type': 'imp_model', 'sub_process': 'type6'},
            {'client_segment': 'caremark', 'product': 'ucl', 'process_type': 'imp_model', 'sub_process': 'maint'},
            {'client_segment': 'caremark', 'product': 'ucl', 'process_type': 'algo', 'sub_process': 'lp_psot'},
            {'client_segment': 'caremark', 'product': 'ucl', 'process_type': 'algo', 'sub_process': 'lp_cust'},
            {'client_segment': 'caremark', 'product': 'ucl', 'process_type': 'adhoc', 'sub_process': 'gpi_ndc'},
            
            # Carelon GER pipelines
            {'client_segment': 'carelon', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type1'},
            {'client_segment': 'carelon', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type2'},
            {'client_segment': 'carelon', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type3'},
            {'client_segment': 'carelon', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type4'},
            {'client_segment': 'carelon', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type5'},
            {'client_segment': 'carelon', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'type6'},
            {'client_segment': 'carelon', 'product': 'ger', 'process_type': 'imp_model', 'sub_process': 'maint'},
            {'client_segment': 'carelon', 'product': 'ger', 'process_type': 'algo', 'sub_process': 'lp_psot'},
            {'client_segment': 'carelon', 'product': 'ger', 'process_type': 'algo', 'sub_process': 'lp_cust'},
            {'client_segment': 'carelon', 'product': 'ger', 'process_type': 'algo', 'sub_process': 'sf'},
            
            # Aetna GER pipelines
            {'client_segment': 'aetna', 'product': 'ger', 'process_type': 'algo', 'sub_process': 'sf'},
        ]

        # Feature flag combinations to test
        self.feature_flag_combinations = [
            {'cloning': False, 'use_overrides': True, 'use_floors': True, 'use_bounds': False},
            {'cloning': True, 'use_overrides': True, 'use_floors': True, 'use_bounds': False},
            {'cloning': False, 'use_overrides': False, 'use_floors': True, 'use_bounds': False},
            {'cloning': False, 'use_overrides': True, 'use_floors': False, 'use_bounds': False},
            {'cloning': False, 'use_overrides': True, 'use_floors': True, 'use_bounds': True},
        ]

        self.excluded_generator_functions = [
            'params',  # Property, not a method
            'get_parameters',  # Returns dict, not SQL
            'get_config_summary',  # Returns summary, not SQL
            'preview_columns',  # Returns dict, not SQL
            '_validate_inputs',  # Private method
            '__init__',  # Constructor
            'update_process_audit_log',  # Requires process_step argument
            'generate_process_audit_log',  # Requires process_step argument
        ]

    def _create_sub_folders(self):
        os.makedirs(self.file_location_before, exist_ok=True)
        os.makedirs(self.file_location_after, exist_ok=True)
        os.makedirs(self.file_location_diff, exist_ok=True)
        os.makedirs(self.file_location_logs, exist_ok=True)

    def _setup_logging(self):
        timestamp = datetime.datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        log_filename = f"pricing_generator_run_log_{timestamp}.txt"
        self.log_file_path = os.path.join(self.file_location_logs, log_filename)

        # File handler: logs everything
        file_handler = logging.FileHandler(self.log_file_path)
        file_handler.setLevel(logging.INFO)

        # Console handler: logs only warnings and errors
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.WARNING)

        formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
        file_handler.setFormatter(formatter)
        console_handler.setFormatter(formatter)

        self.log = logging.getLogger()
        self.log.setLevel(logging.INFO)
        self.log.handlers = []  # Clear existing handlers
        self.log.addHandler(file_handler)
        self.log.addHandler(console_handler)

        self.log.info("Pricing Generator logging initialized.")

    def _check_git_installed(self):
        try:
            result = subprocess.run(['git', '--version'], check=True, capture_output=True, text=True)
            self.log.info(f"Git is installed: {result.stdout.strip()}")
        except Exception:
            raise EnvironmentError("error!!! - Git is not installed or not available in the system PATH. Please install Git and try again.")

    def _validate_inputs(self):
        for folder in [self.file_location_before, self.file_location_after, self.file_location_diff]:
            os.makedirs(folder, exist_ok=True)

        result = subprocess.run(['git', 'branch', '--list', self.feature_branch], capture_output=True, text=True)
        if not result.stdout.strip():
            raise ValueError(f"error!!! - Feature branch '{self.feature_branch}' does not exist.")

    def switch_git_branch(self, branch_name):
        try:
            # Get current branch before switching
            current_branch_result = subprocess.run(['git', 'rev-parse', '--abbrev-ref', 'HEAD'],
                                                   check=True, capture_output=True, text=True)
            previous_branch = current_branch_result.stdout.strip()

            # Switch to the desired branch
            result = subprocess.run(['git', 'checkout', branch_name], check=True, capture_output=True, text=True)
            self.log.info(result.stdout)
            self.log.info(f"Switched to branch: {branch_name}")

            # If switching to master, pull latest from origin/master
            if branch_name == 'master':
                pull_result = subprocess.run(['git', 'pull', 'origin', 'master'], check=True, capture_output=True, text=True)
                self.log.info(pull_result.stdout)
                self.log.info("Pulled latest changes from origin/master")

            # Fetch latest remote info
            subprocess.run(['git', 'fetch', 'origin'], check=True, capture_output=True, text=True)

            # Check if local and remote branches are in sync
            sync_check = subprocess.run(['git', 'rev-list', '--left-right', '--count', 'HEAD...@{u}'],
                                        check=True, capture_output=True, text=True)
            ahead, behind = map(int, sync_check.stdout.strip().split())
            if ahead != 0 or behind != 0:
                self.log.error(f"Branch '{branch_name}' is not in sync with remote. Ahead: {ahead}, Behind: {behind}")
                subprocess.run(['git', 'checkout', previous_branch], check=True, capture_output=True, text=True)
                self.log.info(f"Switched back to previous branch: {previous_branch}")
                return False

            # Check for local changes (excluding untracked files and pricing_generator_change_tester.py)
            status_check = subprocess.run(['git', 'status', '--porcelain'], check=True, capture_output=True, text=True)
            changes = [
                line for line in status_check.stdout.strip().split('\n')
                if line and not line.startswith('??') and 'src/works/pricing_generator_change_tester.py' not in line
            ]
            if changes:
                self.log.error(f"Branch '{previous_branch}' has local changes (excluding untracked files and pricing_generator_change_tester.py):")
                for change in changes:
                    self.log.error(change)
                subprocess.run(['git', 'checkout', previous_branch], check=True, capture_output=True, text=True)
                self.log.info(f"Switched back to previous branch: {previous_branch}")
                self.log.error(f"PLEASE COMMIT YOUR LOCAL CHANGES TO YOUR REMOTE BRANCH AND TRY AGAIN!!!")
                return False

            return True

        except subprocess.CalledProcessError as e:
            self.log.error(f"error!!- Failed to switch branch: {branch_name}")
            self.log.error(e.stderr)
            return False

    def reload_pricing_generator_module(self):
        if 'gms_unified_pricing_generator' in sys.modules:
            importlib.reload(sys.modules['gms_unified_pricing_generator'])
        else:
            importlib.import_module('gms_unified_pricing_generator')
        from gms_unified_pricing_generator import PricingGenerator
        return PricingGenerator

    def list_pricing_generator_functions(self, pricing_generator_class):
        return [attr for attr in dir(pricing_generator_class) if callable(getattr(pricing_generator_class, attr)) and not attr.startswith('__')]

    def execute_pricing_generator_function(self, pricing_generator_class, client_segment, product, process_type, sub_process, function_name, **kwargs):
        pricing_generator_instance = pricing_generator_class(
            client_segment=client_segment,
            product=product, 
            process_type=process_type,
            sub_process=sub_process,
            **kwargs
        )
        if hasattr(pricing_generator_instance, function_name):
            return getattr(pricing_generator_instance, function_name)()
        else:
            raise AttributeError(f"The function '{function_name}' does not exist.")

    def execute_pricing_generator_function_and_save(self, pricing_generator_class, client_segment, product, process_type, sub_process, function_name, file_location, **kwargs):
        try:
            result = self.execute_pricing_generator_function(
                pricing_generator_class, client_segment, product, process_type, sub_process, function_name, **kwargs
            )
            
            # Create descriptive filename with feature flags
            flags_str = "_".join([f"{k}_{v}" for k, v in kwargs.items()])
            file_name = f"{client_segment}_{product}_{process_type}_{sub_process}_{function_name}_{flags_str}.txt"
            full_path = os.path.join(file_location, file_name)
            
            with open(full_path, 'w') as file:
                file.write(str(result))
            self.log.info(f"Output written to {full_path}")
        except TypeError as e:
            if "missing" in str(e) and "required positional argument" in str(e):
                self.log.warning(f"Skipping {function_name}: Method requires arguments not provided in generic test - {e}")
            else:
                self.log.error(f"error!!! - TypeError executing {function_name}: {e}")
        except Exception as e:
            self.log.error(f"error!!! - Error executing {function_name}: {e}")

    def execute_all_prod_pricing_generator_function_and_save_local(self, pricing_generator_class, location, functions):
        for pipeline in self.pricing_generator_prod_pipelines:
            for flags in self.feature_flag_combinations:
                for func in functions:
                    self.execute_pricing_generator_function_and_save(
                        pricing_generator_class,
                        pipeline['client_segment'],
                        pipeline['product'],
                        pipeline['process_type'],
                        pipeline['sub_process'],
                        func,
                        location,
                        **flags
                    )

    def generate_file_diff(self, file1_path, file2_path, output_diff_path=None):
        with open(file1_path, 'r') as f1, open(file2_path, 'r') as f2:
            lines1 = f1.readlines()
            lines2 = f2.readlines()

        diff = difflib.unified_diff(
            lines1, lines2,
            fromfile=file1_path,
            tofile=file2_path,
            lineterm=''
        )

        diff_output = '\n'.join(diff)

        if output_diff_path:
            with open(output_diff_path, 'w') as out_file:
                out_file.write(diff_output)
            self.log.warning(f"Diff saved to: {output_diff_path}")
        else:
            self.log.info(diff_output)

        return diff_output

    def compare_folders(self):
        before_files = {f for f in os.listdir(self.file_location_before) if f.endswith('.txt')}
        after_files = {f for f in os.listdir(self.file_location_after) if f.endswith('.txt')}

        missing_in_after = before_files - after_files
        missing_in_before = after_files - before_files

        if missing_in_after:
            self.log.warning(f"warning - Missing in after: {missing_in_after}")
        if missing_in_before:
            self.log.warning(f"warning - Missing in before: {missing_in_before}")

        common_files = before_files & after_files
        comparison_results = {}
        
        for file_name in common_files:
            file_before = os.path.join(self.file_location_before, file_name)
            file_after = os.path.join(self.file_location_after, file_name)
            file_diff = os.path.join(self.file_location_diff, file_name)
            files_match = filecmp.cmp(file_before, file_after, shallow=False)
            comparison_results[file_name] = files_match
            
            if not files_match:
                self.log.warning(f"Discrepancies found between {file_before} & {file_after}")
                self.generate_file_diff(file_before, file_after, file_diff)

        if not missing_in_after and not missing_in_before and all(comparison_results.values()):
            self.log.info("All files match exactly!")
            print("All files match exactly!")
        else:
            self.log.warning("warning - Discrepancies found.")
            print("warning - Discrepancies found. Please check the log file for details.")

    def delete_all_files_in_folder(self, folder_paths):
        for folder_path in folder_paths:
            if not os.path.isdir(folder_path):
                self.log.error(f"Error: '{folder_path}' is not a valid directory.")
                return

            for filename in os.listdir(folder_path):
                file_path = os.path.join(folder_path, filename)
                try:
                    if os.path.isfile(file_path):
                        os.remove(file_path)
                        self.log.info(f"Deleted: {file_path}")
                except Exception as e:
                    self.log.error(f"Error deleting {file_path}: {e}")

    def run_comparison(self):
        self.delete_all_files_in_folder([self.file_location_before, self.file_location_after, self.file_location_diff])

        if self.switch_git_branch('master'):
            pricing_generator_class = self.reload_pricing_generator_module()
            pricing_generator_functions = list(set(self.list_pricing_generator_functions(pricing_generator_class)) - set(self.excluded_generator_functions))
            self.execute_all_prod_pricing_generator_function_and_save_local(pricing_generator_class, self.file_location_before, pricing_generator_functions)
        else:
            self.log.error("error!!! - Aborting: Could not switch to master branch.")
            return

        if self.switch_git_branch(self.feature_branch):
            pricing_generator_class = self.reload_pricing_generator_module()
            pricing_generator_functions = list(set(self.list_pricing_generator_functions(pricing_generator_class)) - set(self.excluded_generator_functions))
            self.execute_all_prod_pricing_generator_function_and_save_local(pricing_generator_class, self.file_location_after, pricing_generator_functions)
        else:
            self.log.error("error!!! - Aborting: Could not switch to feature branch.")
            return

        self.compare_folders()
        print(f"Log file saved at: {self.log_file_path}")
        print(f"Branches compared: master & {self.feature_branch}")
        print(f"Tested {len(self.pricing_generator_prod_pipelines)} production pipelines")
        print(f"Tested {len(self.feature_flag_combinations)} feature flag combinations")
        print(f"Total test cases: {len(self.pricing_generator_prod_pipelines) * len(self.feature_flag_combinations)}")
        self.log.info(f"Log file saved at: {self.log_file_path}")


load_dotenv()


if __name__ == '__main__':
    feature_branch = os.getenv("FEATURE_BRANCH")
    file_location_base = os.getenv("FILE_LOCATION_BASE")

    # Validate that both are present
    if not feature_branch or not file_location_base:
        raise ValueError("❌ Missing FEATURE_BRANCH or FILE_LOCATION_BASE in .env file.")

    # Instantiate and run
    comparator = PricingGeneratorBranchComparator(
        feature_branch=feature_branch,
        file_location_base=file_location_base
    )
    comparator.run_comparison()