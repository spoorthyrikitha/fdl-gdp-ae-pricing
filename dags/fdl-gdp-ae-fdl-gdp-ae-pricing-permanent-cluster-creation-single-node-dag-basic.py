#!/usr/bin/env python
# coding: utf-8

# COMMENTS:
# While triggering this DAG, need to pass cluster_nm_param in config JSON. Example:Passing {"cluster_nm_param": "FISRTNM-LASTNM"}, 
# will create cluster 
# f"{TENANT}-{cluster_nm_param}-cluster"
# NOTE: cluster_nm_param value passed must be unique and cannot have underscore. 
# CAN BE USED FOR CODE DEVELOPMENT

from datetime import datetime
import os
import logging
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocDeleteClusterOperator,
)

from airflow.utils.dates import days_ago
from airflow.operators.bash_operator import BashOperator
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
from google.protobuf.duration_pb2 import Duration
import pendulum
import json
import requests

du = Duration()
ttl = du.FromSeconds(3600)

# tenant specific vars
TENANT = "fdl-gdp-ae"  # the tenant name # ENT LOB

# constant vars
PROJECT_ID = os.environ.get("GCP_PROJECT", "anbc-dev")
GCP_ENV = PROJECT_ID.replace("anbc-", "")
SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-dev-share"
REGION = "us-east4"
DAG_REPO = f"fdl-gdp-ae-pricing"
env = "dev"
COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"

group_name = f"gcent-{TENANT}-ontpd" 
connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com" 
resource_sa = f"gcent-{TENANT}-ontpd@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
DATAPROC_TAGS = ["dataproc-allow-internal-dev-share","zsccnpuse4"]

if PROJECT_ID == "anbc-test":
    env="test"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpq"
    resource_sa = f"gcent-{TENANT}-onppq@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com" 
    cmek_key=f"projects/cvs-key-vault-nonprod/locations/us-east4/keyRings/gkr-nonprod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4" 
    DATAPROC_TAGS = ["dataproc-allow-internal-test-share","zsccnpuse4"]
    SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-test-share"

if PROJECT_ID == "anbc-prod":
    env="prod"
    COMPUTE_PROJECT_ID = f"anbc-{env}-fdl-gdp-ae"
    group_name = f"gcent-{TENANT}-ontpp"
    resource_sa = f"gcent-{TENANT}-onppp@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com"
    connect_sa = f"{TENANT}-ent-connect@{COMPUTE_PROJECT_ID}.iam.gserviceaccount.com" 
    cmek_key=f"projects/cvs-key-vault-prod/locations/us-east4/keyRings/gkr-prod-us-east4/cryptoKeys/gk-{COMPUTE_PROJECT_ID}-us-east4"
    DATAPROC_TAGS = ["dataproc-allow-internal-prod-share","zsccproduse4"]
    SUBNET =  "projects/insurance-vpc/regions/us-east4/subnetworks/sn-aa-use4-anbc-fdl-prod-dag"

# DAG specific vars
DAG_TAGS = [f"tenant:{TENANT}", "owner:kumarim6@aetna.com"] # owner email ID needed
DAG_ID = f"{TENANT}-{DAG_REPO}-permanent-cluster-creation-single-node-dag-basic"  # same as file namepermanent-cluster-creation-single-node-dag
DAGS_FOLDER = os.environ["DAGS_FOLDER"]
log =logging.getLogger(f"{DAG_ID}")
# DAG ID: must be unique across all dags of entre composer cluster and filename should be same as DAG_ID
# Cluster specific vars
cluster_nm_param = '{{ (dag_run.conf["cluster_nm_param"] if dag_run else "test-cluster") }}' # Need to pass cluster_nm_param in config JSON while triggering dag : Ex: {"cluster_nm_param": "multi-node-temp"}
cluster_name = f"{TENANT}-{cluster_nm_param}-cluster"  # must be unique and cannot have underscore
USER= cluster_nm_param
costcenter = "295301" # fdl's cost center

# Config bucket & temp bucket
config_bucket = f"{TENANT}-ent-data-{GCP_ENV}" 
#temp_bucket = f"{TENANT}-data-{GCP_ENV}" 
DATAPROC_VERSION = "2.1.20-ubuntu20"

# Refer for more details: https://cloud.google.com/dataproc/docs/reference/rpc/google.cloud.dataproc.v1#google.cloud.dataproc.v1.ClusterConfig
CLUSTER_CONFIG = {
    "master_config": {
        "num_instances": 1,
        "machine_type_uri": "n1-standard-8",
        "disk_config": {"boot_disk_size_gb": 64},
    },
    "software_config": {
        "image_version": DATAPROC_VERSION,
        "properties": {
            "dataproc:dataproc.allow.zero.workers":"true",
            "spark:spark.yarn.maxAppAttempts": "1",
            "spark:spark.executor.instances":"1",
            "spark:spark.executor.memory":"1024m",
            "spark:spark.driver.memory":"1024m",
            "spark:spark.executor.cores":"2",
            "spark:spark.driver.maxResultSize":"1024m",
            "spark:spark.dynamicAllocation.minExecutors":"1",
            "spark:spark.dynamicAllocation.maxExecutors":"2"
        },
        "optional_components": ["HIVE_WEBHCAT", "JUPYTER"],
    },
    "gce_cluster_config": {
        #"zone_uri": "us-east4-a",
        "subnetwork_uri": SUBNET,  # specify subnet name
        "internal_ip_only": True,
        "tags": DATAPROC_TAGS,
        "service_account": resource_sa,  # specify your tenant's resource SA.
        "service_account_scopes": ["https://www.googleapis.com/auth/cloud-platform"],
        "metadata" :{'PIP_PACKAGES': 'gcsfs pysftp'}
    },
    "encryption_config":{
        "gce_pd_kms_key_name":cmek_key
    },
    #"config_bucket": config_bucket,  # specify your tenant's data bucket
    #"temp_bucket": temp_bucket,  # specify your tenant's temp bucket
    "endpoint_config": {"enable_http_port_access": True},
    #"lifecycle_config": {"idle_delete_ttl": du}, 
    "initialization_actions":[{ "executable_file": "gs://goog-dataproc-initialization-actions-us-east4/python/pip-install.sh"}],
    #"initialization_actions":[{ "executable_file": "gs://goog-dataproc-initialization-actions-us-east4/python/pip-install.sh"},{ "executable_file": f"gs://{config_bucket}/config-files/bigquery-dependency.sh"}]
 
}

default_dag_args = {
    "start_date": days_ago(1),
    "retries": 0,
    "project_id": PROJECT_ID,
    "email": ['dandibhotlav@aetna.com'],
    "email_on_failure": False,
    "depends_on_past": False,
    "email_on_retry": True,
    "params": {
        "cluster_nm_param": "firstnm-lastnm"
    }
}

def print_message(**kwargs):
    present_date = datetime.today()
    Time = (present_date - timedelta(hours=3))
    print("Current time: {time} cluster_nm_param:{cluster_nm_param}".format(time=Time,cluster_nm_param=kwargs['param']))
    
with models.DAG(
    DAG_ID,
    schedule_interval=None,
    default_args=default_dag_args,
    tags=DAG_TAGS,
) as dag: 

    create_dataproc_cluster = DataprocCreateClusterOperator(
        task_id="create_dataproc_cluster",
        project_id=COMPUTE_PROJECT_ID,
        impersonation_chain=connect_sa,  # specify your tenant's connect SA, fully qualified name.
        cluster_name=cluster_name,  # include your tenant name
        region="us-east4",
        cluster_config=CLUSTER_CONFIG,

        labels={
            "tenant": TENANT,
            "name": cluster_name,
            "created-by": USER,
            "costcenter" : costcenter,
        }, 
    )
    
    # By default you won't have access to use `gcloud dataproc jobs submit` on the cluster that you created.
    # Running this script would let you submit jobs to the cluster through gcloud.
    # Be sure to give the correct cluster-name, cluster-region and your group entity
    assign_permissions = BashOperator(
        task_id="assign_permissions",
        bash_command=f"bash {DAGS_FOLDER}/dataproc-set-iam.sh {cluster_name} us-east4 group:{group_name}@cvshealth.com anbc-{env}-fdl-gdp-ae",
    )
    assign_permissions_sa = BashOperator(
        task_id="assign_permissions_sa",
       bash_command=f"bash {DAGS_FOLDER}/dataproc-set-iam.sh {cluster_name} us-east4 serviceAccount:{resource_sa} anbc-{env}-fdl-gdp-ae",
    )
    
    print_params = PythonOperator(task_id="print_config_params",
                                python_callable=print_message,
                                provide_context=True,
                                op_kwargs={'param': "{{ dag_run.conf['cluster_nm_param'] }}"})

    (
        create_dataproc_cluster
        >> assign_permissions
        >>assign_permissions_sa
        >>print_params
    )
