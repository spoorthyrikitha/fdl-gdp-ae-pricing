# +
### ==================================================
###
### Script Name: MAC APPEALS BQ TO STAGING - CATCHUP MODE
###
### Description: Wrapper for mac_appeals_bq_to_staging that runs in catchup mode
###              Uses CLAIMS SOURCE ALL (historical) and processes only missed appeals
###
### Version: 1.0
###
### Date: 13-Mar-2026
###
### Author: Abhishek Teli
###
### ==============================================

"""
This is a wrapper module that calls mac_appeals_bq_to_staging with mode='catchup'.

Used by the DAG to run the catchup task after the fast task completes.
- Fast mode: Uses CLAIMS SOURCE DEV (6-month window), processes all new appeals
- Catchup mode: Uses CLAIMS SOURCE ALL (historical), processes only missed appeals from buffer
"""

from mac_appeal.mac_appeals_bq_to_staging import mac_appeals_bq_to_staging, processing as main_processing


class mac_appeals_bq_to_staging_catchup(mac_appeals_bq_to_staging):
    """
    Wrapper class that runs mac_appeals_bq_to_staging in catchup mode.
    Inherits from the main class and just sets mode='catchup'.
    """
    pass


def processing(sysConfName='fdl_gdp_ae_env', projConfName='algo.projConf_algo', 
               tenantName='fdl-gdp-ae', env=None, compute_mtdt_identifier='fdl-gdp-ae-ent'):
    """
    Wrapper processing function that calls main processing with mode='catchup'.
    
    This ensures:
    - Uses CLAIMS SOURCE ALL (historical claims, no 6-month filter)
    - Only processes appeals in the buffer table (claim_available = FALSE from fast run)
    """
    print("\n" + "=" * 80)
    print("MAC APPEALS BQ TO STAGING - CATCHUP MODE WRAPPER")
    print("=" * 80)
    print("This wrapper explicitly sets mode='catchup' for historical claims processing")
    print("=" * 80 + "\n")
    
    # Call main processing with mode='catchup'
    main_processing(
        sysConfName=sysConfName,
        projConfName=projConfName,
        tenantName=tenantName,
        env=env,
        compute_mtdt_identifier=compute_mtdt_identifier,
        mode='catchup'  # Explicitly set catchup mode
    )
