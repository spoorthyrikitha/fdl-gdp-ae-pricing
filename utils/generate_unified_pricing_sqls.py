#!/usr/bin/env python3
"""
Comprehensive SQL Generator for All Valid Pricing Generator Combinations
Generates SQL files for all valid combinations from VALID_COMBINATIONS
Automatically cleans up previous files before generating new ones
"""

import sys
import os
import shutil
from datetime import datetime

# Add src/works directory to Python path
script_dir = os.path.dirname(os.path.abspath(__file__))
src_works_dir = os.path.join(os.path.dirname(script_dir), 'src', 'works')
sys.path.insert(0, src_works_dir)

# Import from src/works directory
try:
    from gms_unified_pricing_generator import PricingGenerator
    print("Successfully imported PricingGenerator")
except ImportError as e:
    print(f"Error importing PricingGenerator: {e}")
    print(f"Looked in: {src_works_dir}")
    sys.exit(1)

def get_methods_for_process_type(process_type, sub_process):
    """Get appropriate SQL generation methods based on process type and sub process"""
    
    # Common methods for all process types
    base_methods = [
        ("create_table_ddl", "generate_create_table_ddl"),
        ("process_gid", "generate_process_gid"),
        ("updated_process_gid", "update_process_gid"),
    ]
    # Pricing workflow methods that are common across many types, but may have variations in which ones are included based on process_type
    pricing_workflow = [
        ("pricing_query", "generate_pricing_query"),
        ("pricing_qc", "generate_pricing_qc_query"),
        ("pricing_deactivate", "generate_pricing_deactivate_query"),
        ("pricing_history", "generate_pricing_history_query"),
        ("audit_report", "generate_audit_report"),
    ]
    # VCML reference related workflow
    vcml_workflow = [
        ("vcml_ref_update", "generate_vcml_reference_update_query"),
        ("vcml_ref_insert", "generate_vcml_reference_insert_query"),
        ("vcml_ref_work_update", "generate_vcml_reference_work_update_query"),
    ]
    # LP Algorithm-based processes
    lp_algo_methods = [
        ("lp_approved_pricing", "generate_lp_approved_pricing_query"),
        ("lp_price_qc", "generate_lp_price_qc_query"),
    ]
    # CP/SF Algorithm-based processes
    cp_sf_methods = [
        ("cp_approved_pricing", "generate_cp_approved_pricing_query"),
        ("cp_approved_bounds", "generate_cp_approved_bounds_query"),
        ("cp_price_qc", "generate_cp_price_qc_query"),
    ]
    algo_pricing_methods = [m for m in pricing_workflow if m[0] != "pricing_deactivate"]  # Most algo processes don't have deactivation
    
    if process_type == "imp_model":
        full_workflow = [*pricing_workflow, *vcml_workflow]
        
        # Different combinations for different types
        if sub_process == "type1":  # Full process with deactivation
            return base_methods + full_workflow
        elif sub_process in ["type3", "type6"]:  # No VCML reference updates
            return base_methods + [m for m in full_workflow if m[0] != "vcml_ref_update"]
        elif sub_process in "type2":  # No deactivation step
            return base_methods + [m for m in full_workflow if m[0] != "pricing_deactivate"]
        elif sub_process in ["type4", "type5"]:  # Minimal process - VCML only
            return base_methods + [m for m in vcml_workflow if m[0] != "vcml_ref_insert"]
        elif sub_process == "maint":  # Maintenance process
            return base_methods + [m for m in pricing_workflow if m[0] != "pricing_deactivate"]
    
    elif process_type == "algo":
        if sub_process not in ["cp", "sf"]:
            return base_methods + lp_algo_methods + algo_pricing_methods
        else:
            return base_methods + cp_sf_methods + algo_pricing_methods + [m for m in vcml_workflow if m[0] != "vcml_ref_work_update"]
    
    elif process_type == "adhoc":
        # Ad-hoc processes
        return base_methods + [("lp_price_qc", "generate_lp_price_qc_query")] + algo_pricing_methods
    
    # Default fallback
    return base_methods

def get_feature_flag_combinations(process_type, sub_process, client_segment="all", product="all"):
    """Get appropriate feature flag combinations based on process type, sub process, client segment, and product"""
    
    if process_type == "imp_model":
        # For imp_model: use_overrides=True, use_floors=True, use_bounds=False always
        # cloning=True only for type2 and type3
        base_flags = {"use_overrides": True, "use_floors": True, "use_bounds": False}
        
        if sub_process in ["type2", "type3"]:
            # type2 and type3 support both cloning and non-cloning
            return [
                {"name": "default", "cloning": False, **base_flags},
                {"name": "cloning", "cloning": True, **base_flags},
            ]
        else:
            # Other types (type1, type4, type5, type6, maint) only use default (no cloning)
            return [
                {"name": "default", "cloning": False, **base_flags}
            ]
    else:
        # For non-imp_model processes: cloning=False always, use_floors=True, use_overrides=True
        # use_bounds=True for aetna/ger/algo/sf and caremark/ger/algo/cp
        
        # Determine use_bounds based on specific combinations
        use_bounds = False
        if ((client_segment == "aetna" and product == "ger" and process_type == "algo" and sub_process == "sf") or
            (client_segment == "caremark" and product == "ger" and process_type == "algo" and sub_process == "cp")):
            use_bounds = True
        
        return [
            {"name": "default", "cloning": False, "use_overrides": True, "use_floors": True, "use_bounds": use_bounds}
        ]

def cleanup_previous_files():
    """Remove all previously generated SQL files and directories"""
    # Get the project root directory (one level up from this script)
    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
    
    directories_to_clean = [
        os.path.join(project_root, "generated_sqls"),
    ]
    
    for directory in directories_to_clean:
        if os.path.exists(directory):
            print(f"🧹 Cleaning up previous files in: {directory}")
            shutil.rmtree(directory)
            print(f"✅ Cleaned: {directory}")

def generate_sql_files():
    """Generate SQL files for all valid combinations"""
    
    # Clean up previous files first
    print("🔄 Starting cleanup of previous SQL files...")
    cleanup_previous_files()
    print("✅ Cleanup completed!\n")
    
    # Get VALID_COMBINATIONS from PricingGenerator
    valid_combinations = PricingGenerator.VALID_COMBINATIONS
    
    # Base output directory (project root + generated_sqls)
    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
    base_output_dir = os.path.join(project_root, "generated_sqls")
    os.makedirs(base_output_dir, exist_ok=True)
    
    total_files = 0
    
    # Iterate through all valid combinations
    for client_segment, products in valid_combinations.items():
        print(f"\n🔄 Processing client_segment: {client_segment}")
        
        for product, process_types in products.items():
            print(f"  📦 Processing product: {product}")
            
            for process_type, sub_processes in process_types.items():
                print(f"    ⚙️  Processing process_type: {process_type}")
                
                for sub_process in sub_processes:
                    print(f"      🎯 Processing sub_process: {sub_process}")
                    
                    # Get methods for this combination
                    methods = get_methods_for_process_type(process_type, sub_process)
                    
                    # Get appropriate feature flag combinations
                    feature_flag_combinations = get_feature_flag_combinations(
                        process_type, sub_process, client_segment, product
                    )
                    
                    # Generate SQLs for each feature flag combination
                    for flags in feature_flag_combinations:
                        flag_name = flags.pop("name")
                        
                        try:
                            # Create PricingGenerator instance
                            generator = PricingGenerator(
                                client_segment=client_segment,
                                product=product,
                                process_type=process_type,
                                sub_process=sub_process,
                                **flags
                            )
                            
                            # Create output directory structure
                            output_dir = os.path.join(
                                base_output_dir,
                                client_segment,
                                product,
                                process_type,
                                sub_process,
                                flag_name
                            )
                            os.makedirs(output_dir, exist_ok=True)
                            
                            # Generate SQL for each method
                            for operation_name, method_name in methods:
                                try:
                                    if hasattr(generator, method_name):
                                        method = getattr(generator, method_name)
                                        
                                        # Special handling for methods that need arguments
                                        if method_name == "generate_create_table_ddl":
                                            sql_content = method()
                                        else:
                                            sql_content = method()
                                        
                                        # Create filename with improved naming convention
                                        filename = f"{client_segment}_{product}_{process_type}_{sub_process}_{operation_name}_{flag_name}.sql"
                                        filepath = os.path.join(output_dir, filename)
                                        
                                        # Write SQL to file
                                        with open(filepath, 'w') as f:
                                            f.write(f"-- Generated SQL for {client_segment}/{product}/{process_type}/{sub_process} - {operation_name}\n")
                                            f.write(f"-- Feature Flags: {flag_name} - {flags}\n")
                                            f.write(f"-- Generated on: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
                                            f.write(f"-- Parameters: client_segment={client_segment}, product={product}, process_type={process_type}, sub_process={sub_process}\n\n")
                                            f.write(sql_content)
                                        
                                        total_files += 1
                                        print(f"        ✅ Generated: {filename}")
                                    else:
                                        print(f"        ⚠️  Method {method_name} not found, skipping {operation_name}")
                                        
                                except Exception as e:
                                    print(f"        ❌ Error generating {operation_name}: {e}")
                            
                            # Restore the name for next iteration
                            flags["name"] = flag_name
                                        
                        except Exception as e:
                            print(f"      ❌ Error creating generator for {client_segment}/{product}/{process_type}/{sub_process}: {e}")
                            # Restore the name for next iteration
                            flags["name"] = flag_name

    print(f"\n🎉 SQL generation completed!")
    print(f"📊 Total files generated: {total_files}")
    print(f"📂 Files saved to: {base_output_dir}")
    print(f"\n📁 Directory structure:")
    print(f"   {base_output_dir}/")
    print(f"   ├── client_segment/")
    print(f"   │   ├── product/")
    print(f"   │   │   ├── process_type/")
    print(f"   │   │   │   ├── sub_process/")
    print(f"   │   │   │   │   ├── default/")
    print(f"   │   │   │   │   └── cloning/")

if __name__ == "__main__":
    generate_sql_files()