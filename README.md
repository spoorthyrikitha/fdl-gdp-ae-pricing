## Step 0 - Create single node dataproc cluster once added to tenant specific AD group gcpss-de-gms-ontpd AD group
Please contact FDL team.

## Step 1 - Setup individual user home directory on Jupyter LAB in anbc-pss-dev
##### Open Jupyter Lab for the dataproc cluster that was created in step 0 for development work using link below: (Click on de-gms-{USER NAME}-cluster --> WebInterfaces --> JupyterLab) https://console.cloud.google.com/dataproc/clusters?project=anbc-pss-dev

##### Open terminal and run below as root user:
```bash
cd /home
export USER_ID=firstname_lastname
useradd -m -G dataproc $USER_ID
usermod -a -G google-sudoers $USER_ID
sudo su $USER_ID
bash
cd
```

### Step 2 - GIT ACCESS (Need to be part of abc-gcp-lab AD group)

##### Follow instructions and add confirmation code from browser to terminal to run commands using your ID. 
###### NOTE: Make sure you are part of abc-gcp-lab AD group before proceeding with this step. Without which GITHUB will not be accessible
```bash
gcloud auth list
gcloud config list
gcloud auth login --no-launch-browser
```

##### Run below to see if SSH is successful to gitproxy VM. If not please check if above steps are completed in STEP 2.
```bash
gcloud compute ssh --project=anbc-mgmt --zone=us-east4-b --tunnel-through-iap abc-git-proxy 
exit
```

##### Once successful .ssh folder should be created (/home/$USER_ID/.ssh). Run below commands to redirect traffic via proxy VM:
```bash
vi ~/.ssh/config
```

##### Add below lines to config file and save it
```bash
Host github.aetna.com
ProxyCommand gcloud compute ssh --project=anbc-mgmt --zone=us-east4-b --tunnel-through-iap abc-git-proxy 2>/dev/null --  -q nc %h %p
```

##### Run below commands and press ENTER to create a public key for $USER_ID. Add that public key to GITHUB
```bash
export USER_ID=firstname_lastname
sudo su $USER_ID
ssh-keygen
cat /home/$USER_ID/.ssh/id_rsa.pub
```

##### Add public key from above step output id_rsa.pub to github (settings --> SSH and CPG Keys --> New SSH key --> Paste public key --> Add SSH Key)
Refer: https://github.aetna.com/settings/ssh/new

##### Run below commands from terminal to copy code from GIT (enter yes for any questions)
```bash
cd
mkdir workStation
cd workStation
mkdir PyFrameWork
cd PyFrameWork
git config --global user.email "<Your Email ID>"
git config --global user.name "<FirstName.LastName>"
git clone git@github.aetna.com:de-gms/de-gms-pricing.git

mv de-gms-pricing/ pricing-development
cd pricing-development
git branch -a
git checkout <branch-to-work-on>
```

## Step 3 - Run job from terminal:
#### Run the following commands before submitting the job to avoid Python version conflicts and to set the Python version:
```bash
export PATH=/opt/conda/default/bin:${PATH}
export PYSPARK_PYTHON=/opt/conda/default/bin/python
export CLOUDSDK_PYTHON=/usr/bin/python3
```

##### ADD fdm-dataprocessing-framework dataprocessing.zip FILE TO GCS and LOCAL VM for code development.
**Example:(Code in jupyter notebook) to add the zip file to the path**
![image](https://github.aetna.com/storage/user/9629/files/7ecf47fe-bea2-493d-bdc4-afaf21f19f34)
```bash
Update below based on your USER_ID and tenant name/repo name
gsutil cp gs://fdm-code-pss-dev/fdm-dataprocessing-framework/dataprocessing.zip /home/$USER_ID/workStation/PyFrameWork/pricing-development/release/
if os.path.exists('dataprocessing.zip'):
    sc.addPyFile("dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
else:
    sc.addPyFile("/home/siddartha_d/workStation/PyFrameWork/fdm-gms-aetna-ide/release/dataprocessing.zip")
    sys.path.insert(0, 'dataprocessing.zip')
    os.chdir("/home/siddartha_d/workStation/PyFrameWork/fdm-gms-aetna-ide/src/works/gms-aetna/")
```

#### METHOD 1: SPARK-SUBMIT
###### MAKE SURE DEPLOY, DIST, .ipynb FOLDER/FILE CONTENTS ARE NOT MOVED TO GIT (Check .gitignore has below: deploy/ release/ prod/ dist/ **/individual_build.txt **/projConf_individual* **/*checkpoint.ipynb **/*.pyc **/*individual*.ipynb **/*.ipynb)

##### Refer below link for instructions on creating build and deploy for any changes made before running using spark-submit.
##### STEP 3.1: Convert all .ipynb to .py files
```bash
export USER_ID=siddartha_d
cd /home/$USER_ID/workStation/PyFrameWork/development
source startJupyter.sh
unset PYSPARK_DRIVER_PYTHON
unset PYSPARK_DRIVER_PYTHON_OPTS

--convert all notebooks to .py files--
cd /home/$USER_ID/workStation/PyFrameWork/development/src/works
jupyter nbconvert --to script  --ClearOutputPreprocessor.enabled=True –clear-output */*.ipynb
jupyter nbconvert --ClearOutputPreprocessor.enabled=True   --clear-output --inplace  */*.ipynb
cd /home/$USER_ID/workStation/PyFrameWork/development/src
jupyter nbconvert --to script  --ClearOutputPreprocessor.enabled=True –clear-output *.ipynb
jupyter nbconvert --ClearOutputPreprocessor.enabled=True   --clear-output --inplace  *.ipynb
cd /home/$USER_ID/workStation/PyFrameWork/development/src/dataprocessing/
jupyter nbconvert --to script  --ClearOutputPreprocessor.enabled=True –clear-output *.ipynb
jupyter nbconvert --ClearOutputPreprocessor.enabled=True   --clear-output --inplace  *.ipynb
```
#### STEP 3.2: Run using job.py
```bash
cd /home/$USER_ID/workStation/PyFrameWork/development/
make build
```
##### STEP 3.2.1: LOCAL MODE
```bash
#-- run on local --
cd /home/$USER_ID/workStation/PyFrameWork/development/dist
unset PYSPARK_DRIVER_PYTHON
unset PYSPARK_DRIVER_PYTHON_OPTS
export CODE_DATAPROCESSING=fdm-code-pss-dev/de-gms-dataprocessing-framework
gsutil cp gs://$CODE_DATAPROCESSING/dataprocessing.zip .

spark-submit --master local[*]  \
--name pyspark-sampleBigQueryDemo \
--py-files libs.zip,dataprocessing.zip,conf.zip,works.zip \
endToEndFDPDemo/endToEndFDPDemo.py
```

##### STEP 3.2.2: CLUSTER MODE
```bash
#-- Run on cluster - Run as python file --
cd /home/$USER_ID/workStation/PyFrameWork/development/dist
unset PYSPARK_DRIVER_PYTHON
unset PYSPARK_DRIVER_PYTHON_OPTS
export CODE_DATAPROCESSING=fdm-code-pss-dev/de-gms-dataprocessing-framework
gsutil cp gs://$CODE_DATAPROCESSING/dataprocessing.zip .

spark-submit --master yarn  \
--deploy-mode  cluster \
--name pyspark-sampleBigQueryDemo \
--py-files libs.zip,dataprocessing.zip,conf.zip,works.zip \
endToEndFDPDemo/endToEndFDPDemo.py

--- Check the job runnign status ----
Dataproc - cluster -> web Interfaces -> YarnResource manager
 ```
#### STEP 3.3: Run using job_driver.py 
###### (Make sure https://github.aetna.com/fdm/fdm-template-repo/blob/master/README.md#step-31-convert-all-ipynb-to-py-files  is completed)

```bash
cd /home/$USER_ID/workStation/PyFrameWork/development/
make deployment
 ```
 ##### STEP 3.3.1: LOCAL MODE
 ```bash
 --- Run through Local -----
cd /home/$USER_ID/workStation/PyFrameWork/development/deploy

spark-submit --master local[*]  \
--name PySpark-ETL-sample-cluster \
--py-files libs.zip,dataprocessing.zip,conf.zip,works.zip \
frw_001_fdm_driver.py --work vinoth_sample.vinoth_sample_v1 \
--sysConf=sndbx.fdp_env \
--projConf=vinoth_sample.projConf_dev_vinoth_sample
  ```
 ##### STEP 3.3.2: CLUSTER MODE
  ```bash
  --- Run through Driver -----
cd /home/$USER_ID/workStation/PyFrameWork/development/deploy

spark-submit --master yarn  \
--deploy-mode  cluster \
--name PySpark-ETL-sample-cluster \
--py-files libs.zip,dataprocessing.zip,conf.zip,works.zip \
frw_001_fdp_driver.py --work gms_spclty.gms_spclty_srxfee \
--sysConf=sndbx.fdp_env \
--projConf=gms_spclty.projConf_gms_spclty \
--env=dev \
--tenant=fdm
  ```
##### STEP 3.4 YARN logs
###### Example: yarn logs -applicationId application_1663899785425_0008 -log_files stdout
yarn logs -applicationId <applicationId> -log_files stderr
yarn logs -applicationId <applicationId> -log_files stdout

    ###### Stop long run jobs
yarn application -kill application_1647108646759_009
 
**#####  METHOD 2:GCLOUD DATAPROC COMMAND LINE**
###### Instructions for running code on ANY DATAPROC cluster(Useful for testing on MULTI-NODE where single-node does not meet requirements due to data size and memory limitations)  using dataproc API
 
##### STEP 3.5 COMMANDS TO CREATE DEPLOY FOLDER AND MOVE TO GCS DATA BUCKET (USER_ID DIRECTORY)
 ```bash
export TENANT=fdm
export USER_ID=siddartha_d #<USER_ID>
cd /home/$USER_ID/workStation/PyFrameWork/development
make deployment
gsutil rm -rf gs://de-gms-data-pss-dev/notebooks/jupyter/workspace/home/$USER_ID/workStation/PyFrameWork/development/deploy
gsutil -m cp -r deploy gs://de-gms-data-pss-dev/notebooks/jupyter/workspace/home/$USER_ID/workStation/PyFrameWork/development/deploy
gsutil ls -l gs://de-gms-data-pss-dev/notebooks/jupyter/workspace/home/$USER_ID/workStation/PyFrameWork/development/deploy
 ```
##### STEP 3.5.1 Setup cluster and job details (NOTE: always use data bucket for your local code as code bucket will be used by Jenkins) 
 ```bash
export USER_ID=siddartha_d #<USER_ID>
export CLUSTER_NM=fdm-siddartha-dasharadhi-cluster
export CODE_PATH=de-gms-data-pss-dev/notebooks/jupyter/workspace/home/$USER_ID/workStation/PyFrameWork/development/deploy
export CODE_DATAPROCESSING=fdm-code-pss-dev/fdm-dataprocessing-framework  
export TENANT=fdm
export env=dev
export sysConf=sndbx.fdp_env
export projConf=gms_spclty.projConf_egress_file_spec_pharm_bnft
export work=gms_spclty.egress_file_spec_pharm_bnft
```
##### STEP 3.5.2 RUN VIA DATAPROC API TO SEE LOGS IN CONSOLE
```bash
gcloud dataproc jobs submit pyspark  \
--cluster=$CLUSTER_NM gs://$CODE_PATH/frw_001_fdp_driver.py \
--region=us-east4 \
--py-files gs://$CODE_PATH/libs.zip,gs://$CODE_DATAPROCESSING/dataprocessing.zip,gs://$CODE_PATH/conf.zip,gs://$CODE_PATH/works.zip \
-- --work $work --sysConf=$sysConf --projConf=$projConf --env=$env --tenant=de-gms

#Waiting for job output...
```
##### STEP 3.5.3 ECHO TO PRINT AND CHECK COMMAND FOR ANY ISSUES
 ```bash
echo "gcloud dataproc jobs submit pyspark  \
--cluster=$CLUSTER_NM gs://$CODE_PATH/frw_001_fdp_driver.py \
--region=us-east4 \
--py-files gs://$CODE_PATH/libs.zip,gs://$CODE_DATAPROCESSING/dataprocessing.zip,gs://$CODE_PATH/conf.zip,gs://$CODE_PATH/works.zip \
-- --work $work --sysConf=$sysConf --projConf=$projConf --env=$env --tenant=de-gms"

#EXAMPLE COMMAND:
gcloud dataproc jobs submit pyspark  --cluster=fdm-siddartha-dasharadhi-cluster gs://fdm-data-pss-dev/notebooks/jupyter/workspace/home/siddartha_d/workStation/PyFrameWork/development/deploy/frw_001_fdp_driver.py --region=us-east4 --py-files gs://fdm-data-pss-dev/notebooks/jupyter/workspace/home/siddartha_d/workStation/PyFrameWork/development/deploy/libs.zip,gs://fdm-code-pss-dev/fdm-dataprocessing-framework/dataprocessing.zip,gs://fdm-data-pss-dev/notebooks/jupyter/workspace/home/siddartha_d/workStation/PyFrameWork/development/deploy/conf.zip,gs://fdm-data-pss-dev/notebooks/jupyter/workspace/home/siddartha_d/workStation/PyFrameWork/development/deploy/works.zip -- --work gms_spclty.egress_file_spec_pharm_bnft --sysConf=sndbx.fdp_env --projConf=gms_spclty.projConf_egress_file_spec_pharm_bnft --env=dev --tenant=fdm
```

## Step 4 - Run sample job via airflow
##### Copy deploy folder to tenant specific code bucket to run via airflow
```bash
export USER_ID=siddartha_d #<USER_ID>
export TENANT=<tenant-name> //(ex: de-gms,cct,fdm,fdm-off)
cd /home/$USER_ID/workStation/PyFrameWork/development
make deployment
gsutil -m cp -r /home/$USER_ID/workStation/PyFrameWork/development/deploy gs://de-gms-data-pss-dev/notebooks/jupyter/workspace/home/$USER_ID/workStation/PyFrameWork/development/
```

##### Sample Python Driver File needed:
```bash
gs://de-gms-data-pss-dev/notebooks/jupyter/workspace/home/{USER_ID}/workStation/PyFrameWork/development/deploy/frw_001_fdp_driver.py
```
##### Other Python Files needed
```bash
gs://de-gms-data-pss-dev/notebooks/jupyter/workspace/home/{USER_ID}/workStation/PyFrameWork/development/deploy/libs.zip
gs://de-gms-code-pss-dev/{FRAMEWORK_CODE_REPO}/dataprocessing.zip
gs://de-gms-data-pss-dev/notebooks/jupyter/workspace/home/{USER_ID}/workStation/PyFrameWork/development/deploy/conf.zip
gs://de-gms-data-pss-dev/notebooks/jupyter/workspace/home/{USER_ID}/workStation/PyFrameWork/development/deploy/works.zip
```
##### Jars needed
```bash
gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar
```
##### Sample Job Parameters needed
```bash
--work=endToEndFDPDemo.endToEndFDPDemo
--sysConf=sndbx.fdp_env
--projConf=endToEndFDPDemo.projConf_dev_endToEndFDPDemo
```

##### Sample pyspark job DAG copied to tenant folder in staging bucket

```bash
export staging_bucket=io-cloud-staging-2-pss-dev
gsutil -m cp /home/$USER_ID/workStation/PyFrameWork/development/src/works/endToEndFDPDemo/de-gms-pss-$USER_ID-dag-$DAG_ID.py  gs://$staging_bucket/dags/$TENANT-pss/
```

##### Check Staging Folder to see if file exists
```bash
gsutil ls -l gs://$staging_bucket/dags/de-gms-pss/
```

##### Check .log files in code bucket to check if DAG is copied from staging bucket to composer bucket
```bash
gsutil ls -l gs://de-gms-code-pss-dev/dag-logs/$TENANT-pss/
```

##### Verify the DAG deployment status
```bash
gsutil cat gs://de-gms-code-pss-dev/dag-logs/de-gms-pss/de-gms-pss-$USER_ID-dag-$DAG_ID.py.log
```

##### Check the AIFLOW UI or DAGs link under DAG list column in COMPOSER FOR ANY ISSUES
https://console.cloud.google.com/composer/environments?project=anbc-pss-dev 

```bash
#BELOW NOT WORKING DUE TO IAM PERMISSIONS
gsutil ls -l gs://us-east4-io-pss-dev-ff0271c5-bucket/dags/de-gms-pss
```

##### Access AIRFLOW UI for anbc-pss-dev to see dag files. Trigger the dag that was copied to start pyspark job
https://console.cloud.google.com/composer/environments?project=anbc-pss-dev
![image](https://github.aetna.com/storage/user/9629/files/60a69438-28fe-4e07-8723-867403d70ef1)
![image](https://github.aetna.com/storage/user/9629/files/99b95a80-0f38-11ed-96c8-e7122a55d0b9)

##### Check status of DAG runs 
```text
(Browse --> DAG Runs)
(Browse --> Logs --> Click on DAG ID)
```
##### Reference for sample pyspark job 
https://github.aetna.com/abc-cloud/abc-gcp-onboarding/blob/master/examples/dataproc/dataproc-job.py

## Step 5 Deployment to TEST/PROD

##### Once testing is completed, follow below steps to deploy code from DEV to TEST/PROD using JENKINS. 

##### LOCAL MACHINE:
![image](https://github.aetna.com/storage/user/9629/files/e739d5ac-f18c-4051-8950-54536f6f1bd7)

##### JENKINS DEPLOYMENT IN DEV:

In order to access Jenkins UI, make sure user is added to tenant specific JENKINS AETH group. Create request to tenant AETH group using https://aetna.tuebora.com/
Once approved, login to Jenkins UI with AETNA creds.

###### https://jenkins.mgmt.aig.aetna.com/

Tenant specific folders should already be created, integration with Jenkins to GITHUB exists, no additional work need to be done. 
There are pre-requisites for adding a repo to Jenkins see Onboarding docs for more details.

###### More details: https://github.aetna.com/abc-cloud/abc-gcp-onboarding/tree/master/production#4-deploy-code

![image](https://github.aetna.com/storage/user/9629/files/64ae3ef8-222c-494c-88e4-0ee56e286c01)

![image](https://github.aetna.com/storage/user/9629/files/f44503b3-db21-4022-a512-bd5ec8b5a71f)

Within each tenant specific root folder user should see a prod folder and a folder with tenant name. 

•	Currently DEV Jenkins AD group grants access to deploy to DEV and TEST buckets.

•	Once user is added to PROD Jenkins AD group, fdm-prod would be visible and users can deploy to PROD buckets using Jenkins.

![image](https://github.aetna.com/storage/user/9629/files/e2b8fea6-cdca-4e43-a2e0-6e48ee6fb1b3)


##### JENKINS DEPLOYMENT IN TEST/PROD:

Under each repo --> Master branch --> Build with parameters

Gives us the option to build and deploy to DEV or TEST environment. By default deployment happens to DEV. Similarly from fdm-prod gives us option to build and deploy to prod buckets.

##### TARGET DEPLOYMENT BUCEKT AND FOLDER FOR PYSPARK:
gs://{tenant}-code-{GCP-ENV}/<REPO_NAME>/

Ex: gs://fdm-code-pss-dev/fdm-dataprocessing-framework/

##### TARGET DEPLOYMENT BUCEKT AND FOLDER FOR DAGS:
gs://{COMPOSER BUCKET}/dags/{tenant name}-{LOB}/{REPO NAME}

Ex: gs://us-east4-io-pss-dev-ff0271c5-bucket/dags/fdm-pss/fdm-dataprocessing-framework

More details: https://github.aetna.com/io-cloud/groovy-pipeline
 
![image](https://github.aetna.com/storage/user/9629/files/5e5691a5-8e6f-4e0f-9f89-9cd911f8483c)

##### DEPLOYMENT TO TEST USING JENKINS:
 
 ![image](https://github.aetna.com/storage/user/9629/files/c3343876-4ab7-492d-b230-523c8d97db37)

##### DEPLOYMENT TO PROD USING JENKINS:
 ![image](https://github.aetna.com/storage/user/9629/files/59d69760-fd6a-4e50-863a-62d26dd6feb4)


### FAQ
##### import module issues when running using driver.py (spark-submit, gcloud dataproc, airflow dags)
```bash
# Make sure __init__.py file exist in the folder from which you are trying to import .py file.
# Make sure all the code in job.py file is commented out before runnning from driver.py (After Class definition only def processing should exist remaining code needs to be commented)
# For Code scanning to work, the second command line arguement should be of work parameter
 ```
 
##### How to run large work loads in DEV for code-testing without creating Airflow DAG and running it on ephemeral multi-node cluster
Refer to Method2: https://github.aetna.com/fdm/fdm-template-repo/blob/master/README.md#method-2gcloud-dataproc-command-line

##### How to check job logs that run on ephemeral clusters (Client Mode)
###### Obtain datarproc JOB ID from Airflow task (xcom return_value)
```bash
gcloud dataproc jobs wait 1cad3f0a126e4a10a636e98c1b5f606a --project anbc-pss-dev --region us-east4
```
###### Sample Output for reference
```bash
"driverControlFilesUri": "gs://cct-data-pss-dev/google-cloud-dataproc-metainfo/050481d0-6b45-4d72-aa43-f318d550959f/jobs/1cad3f0a126e4a10a636e98c1b5f606a/",
"driverOutputResourceUri": "gs://cct-data-pss-dev/google-cloud-dataproc-metainfo/050481d0-6b45-4d72-aa43-f318d550959f/jobs/1cad3f0a126e4a10a636e98c1b5f606a/driveroutput",
```

```bash
gsutil ls gs://cct-data-pss-dev/google-cloud-dataproc-metainfo/050481d0-6b45-4d72-aa43-f318d550959f/jobs/1cad3f0a126e4a10a636e98c1b5f606a/
gsutil ls gs://cct-data-pss-dev/google-cloud-dataproc-metainfo/$cluster_uuid/jobs/$JobID/
gsutil cat gs://cct-data-pss-dev/google-cloud-dataproc-metainfo/050481d0-6b45-4d72-aa43-f318d550959f/jobs/1cad3f0a126e4a10a636e98c1b5f606a/driveroutput.000000004
```

##### How to check job logs that run on ephemeral clusters (Cluster Mode):DEFAULT SETTING
###### Obtain datarproc JOB ID from Airflow task (xcom return_value)
```bash
gcloud dataproc jobs wait 8f1080be-f794-4986-8aa0-31db7e5713fe --project anbc-pss-dev --region us-east4
```
###### Sample Output for reference
```bash
23/02/20 05:40:20 INFO org.apache.hadoop.yarn.client.api.impl.YarnClientImpl: Submitted application application_1676871080425_0001
Job [8f1080be-f794-4986-8aa0-31db7e5713fe] finished successfully.
done: true
driverControlFilesUri: gs://fdm-data-pss-dev/google-cloud-dataproc-metainfo/70d33d6f-9198-41b7-b35f-a46ed26d1486/jobs/8f1080be-f794-4986-8aa0-31db7e5713fe/
driverOutputResourceUri: gs://fdm-data-pss-dev/google-cloud-dataproc-metainfo/70d33d6f-9198-41b7-b35f-a46ed26d1486/jobs/8f1080be-f794-4986-8aa0-31db7e5713fe/driveroutput
jobUuid: 8f1080be-f794-4986-8aa0-31db7e5713fe
placement:
  clusterName: fdm-multi-node-temp-cluster
  clusterUuid: 70d33d6f-9198-41b7-b35f-a46ed26d1486
 ```
 ###### Refer to cloud logging using below for YARN-LOGS (available for 30 days):https://console.cloud.google.com/logs/query?project=anbc-pss-dev
```bash
resource.type="cloud_dataproc_cluster"
resource.labels.cluster_name="fdm-multi-node-temp-cluster"
resource.labels.cluster_uuid="70d33d6f-9198-41b7-b35f-a46ed26d1486"
logName="projects/anbc-pss-dev/logs/yarn-userlogs"
jsonPayload.container_logname="stdout"
application_1676871080425_0001
```

##### Permission issues when converting .ipynb to .py or while editing. Check owner of directory/file using "ls -l" and change the owner to your userID while in root 
```bash
#ALL folders/files
sudo chown -R siddartha_d:siddartha_d *
#Specific file
chown siddartha_d:siddartha_d test_encryption.sql
```

##### PermissionError: [Errno 13] Permission denied: '/usr/local/share/jupyter/nbconvert/templates/python.tpl'
```bash
chmod -R 777 /opt/conda/anaconda/share/jupyter/nbconvert/templates
chmod -R 777 /usr/local/share/jupyter/nbconvert/templates
chmod -R 777 /usr/share/jupyter/nbconvert/templates![image](https://github.aetna.com/storage/user/9629/files/8dc69014-0552-45ac-bf05-80fbef82f373)
```

##### GIT Repo does not show up on Jenkins.
```bash
#ADD jenkinsfile.yaml to root of GIT with pipeline_template: jenkinsfile-8.9.0.groovy
#ADD pipeline folder with values.yaml file
#ADD tests folder with context.py (Unit testing)
#ADD Pipfile 
#Make sure new repository has set visibility as "Make internal" instead of PRIVATE (Under settings scroll to the bottom)
#ADD Branch protection rules to restrict developers from checking into master directly. Set CODE REVEIWERS for PULL REQUEST 
#Refer: https://wikiprod.aetna.com/display/FADP/Instructions+to+create+protected+GIT+branches+and+template+repos+in+GITHUB
```

##### Python version issue
```bash
 https://cloud.google.com/dataproc/docs/tutorials/python-configuration
python --version
export PATH=/opt/conda/default/bin:${PATH}
export PYSPARK_PYTHON=/opt/conda/default/bin/python
export CLOUDSDK_PYTHON=/usr/bin/python
python --version
```
 
##### Clone specific branch:
 ```bash
git clone git@github.aetna.com:fdm/fdm-dataprocessing-framework.git --single-branch -b master development-maste
```
 
