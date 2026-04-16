#!/bin/bash 

read -p "Enter the dataproc clustername: " CLUSTER_NAME 

if [ -z "$CLUSTER_NAME" ]; then echo "ClusterName should not be empty"; exit 143; fi 

  

declare -a arr=("hadoop-hdfs-datanode"  

                "hadoop-yarn-nodemanager"  

                "google-dataproc-agent" 

                ) 

  

  

for service in "${arr[@]}" 

do 

   echo "$service is going down" 

   systemctl stop $service 

   systemctl disable $service 

done 

  

for package in "hadoop-yarn-nodemanager" "hadoop-hdfs-datanode" 

do 

    if apt list --installed | grep $package; then 

        apt-get -yqq remove $package 

    fi 

done 

  

if apt list --installed | grep sqoop; then 

    echo "Already Installed skip installing sqoop" 

else 

    apt install -yqq sqoop 

fi 

  

rm -rf /hadoop/dfs/ /hadoop/yarn/* || true 

  

#Replace the cluster name 

SOURCE_CLUSTER_NAME=$(cat /etc/alternatives/hadoop-conf/core-site.xml | grep hdfs:// | awk -F'/' '{print $3}' | cut -f1 -d. | tail -n 1) 

if [ -z "$SOURCE_CLUSTER_NAME" ]; then echo "Unable to fetch the old cluster name please contact admin"; exit 144; fi 

sed -i -e "s|${SOURCE_CLUSTER_NAME}|${CLUSTER_NAME}-m|g" /etc/alternatives/hadoop-conf/core-site.xml 

sed -i -e "s|${SOURCE_CLUSTER_NAME}|${CLUSTER_NAME}-m|g" /etc/alternatives/hadoop-conf/hdfs-site.xml 

sed -i -e "s|${SOURCE_CLUSTER_NAME}|${CLUSTER_NAME}-m|g" /etc/alternatives/hadoop-conf/mapred-site.xml 

sed -i -e "s|${SOURCE_CLUSTER_NAME}|${CLUSTER_NAME}-m|g" /etc/alternatives/hadoop-conf/yarn-site.xml 

sed -i -e "s|${SOURCE_CLUSTER_NAME}|${CLUSTER_NAME}-m|g" /etc/alternatives/hive-conf/hive-site.xml 

sed -i -e "s|${SOURCE_CLUSTER_NAME}|${CLUSTER_NAME}-m|g" /etc/alternatives/spark-conf/spark-defaults.conf 

sed -i -e "s|${SOURCE_CLUSTER_NAME}|${CLUSTER_NAME}-m|g" /etc/alternatives/zookeeper-conf/zoo.cfg 

sed -i -e "s|${SOURCE_CLUSTER_NAME}|${CLUSTER_NAME}-m|g" /etc/krb5.conf 

cp /etc/alternatives/hive-conf/hive-site.xml /etc/alternatives/spark-conf/hive-site.xml 

cp /etc/alternatives/hive-conf/hive-site.xml /etc/alternatives/hive-hcatalog-conf/hive-site.xml 

