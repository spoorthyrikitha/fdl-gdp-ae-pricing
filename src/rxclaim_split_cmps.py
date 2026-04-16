### =============================================
###
### Script Name: rxclaim_split.py
###
### Description: This script is responsible for splitting large rxclaim files into smaller chunks
###
### Version: 1.0
###
### Date: 15-Jun-2025
###
### Author: Abhishek Teli
###
### ==============================================

from google.cloud import bigquery
import pandas as pd
client = bigquery.Client()
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat, isnan, when
from pyspark.sql.types import StructType, StructField, StringType, DateType
import os, string
from datetime import datetime
import gcsfs, time
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

spark = SparkSession.builder.appName("test").getOrCreate()


class RxclaimFileProcess:
    
    def __init__(self, path, tbl_nm, process_name, mydict, env):
        self.process_name = process_name
        self.tbl_nm = tbl_nm
        self.tables = mydict
        self.env = env

        # self.output_path = f"gs://fdl-gdp-ae-ent-cmk-{env}/{env}/caremark/egress/{path}/{datetime.now().date()}/" 
        self.output_path = f"gs://fdl-gdp-ae-ent-cmk-{env}/{env}/caremark/egress/cmps/{path}/{datetime.now().date()}/" #updated
        self.arch_output_path = f"gs://fdl-gdp-ae-ent-data-{env}/{env}/caremark/egress/{path}/archive/{datetime.now().date()}/" 
        # self.rxclaim_path = f"gs://fdl-gdp-ae-ent-cmk-{env}/{env}/rxclaim/egress/" 
        self.rxclaim_path = f"gs://fdl-gdp-ae-ent-cmk-{env}/{env}/rxclaim/egress/cmps/" #updated
    
    def rxclaim_file_split(self):
        date_str = pd.Timestamp.now().strftime('%y%m%d')

        process_key = self.process_name.upper()

        query = f"""
            select start_index, end_index, chunk_size from `{self.tables["RXCLAIM FILE SUFFIX DTLS"]}`
            where process_name = '{process_key}'
        """
        process_details = client.query(query).to_dataframe()
        chunk_size = int(process_details['chunk_size'])
        start_index = int(process_details['start_index'])
        end_index = int(process_details['end_index'])

        suffix_range = list(string.ascii_uppercase[start_index:end_index])
        total_suffixes = len(suffix_range)

        egress_df = spark.read.format("bigquery") \
            .option("table", self.tbl_nm) \
            .option("viewsEnabled", "true") \
            .load()
        
        egress_df = egress_df.orderBy('maclist', 'gpi', 'gppc', 'ndclabel', 'ndcprod', 'ndcpkg', 'fromdt')

        for c in egress_df.columns:
            egress_df = egress_df.withColumn(c, col(c).cast('string'))

        egress_df = egress_df.drop('last')

        df_concat = egress_df.select(concat(*[col(c) for c in egress_df.columns]).alias("all_columns"))

        w = Window.orderBy("all_columns")
        df_idx = df_concat.withColumn("row_num", row_number().over(w))


        total_rows = df_idx.count()
        if total_rows == 0:
            print("No data to process.")
            return
        

        total_chunks = (total_rows + chunk_size - 1) // chunk_size
        chunks_assigned = 0
        current_round = 0

        while chunks_assigned < total_chunks:
            used_query = f"""select suffix from `{self.tables["RXCLAIM FILE SUFFIX CNTRL"]}`
            where used_date = current_date() and process_name = '{process_key}' and round = {current_round}"""
            
            used_sdf = client.query(used_query).to_dataframe()

            used_suffixes = set(used_sdf['suffix'].tolist()) if not used_sdf.empty else set()

            available_suffixes = [s for s in suffix_range if s not in used_suffixes]

            if not available_suffixes:
                current_round += 1
                continue

            for suffix in available_suffixes:
                if chunks_assigned >= total_chunks:
                    break

                start = chunks_assigned * chunk_size + 1
                end = min(start + chunk_size - 1, total_rows)
                
                chunk_df = (
                    df_idx.filter((col("row_num") >= start) & (col("row_num") <= end)).select("all_columns")
                )

                if chunk_df.rdd.isEmpty():
                    break

                insert_query = f"""
                insert into `{self.tables["RXCLAIM FILE SUFFIX CNTRL"]}`
                values(current_date(), '{suffix}', {current_round}, '{process_key}')
                """

                client.query(insert_query).result()
                filename = f"GER{date_str}{suffix}" #GERYYMMDD[A-Z]
                filepath = os.path.join(self.output_path,filename)
                arch_filepath = os.path.join(self.arch_output_path,filename)
                rxclaim_filepath = os.path.join(self.rxclaim_path, filename)
                

                try :
                    chunk_df = chunk_df.toPandas()
                    chunk_df.to_csv(filepath, index=False, header=False)
                    chunk_df.to_csv(arch_filepath, index=False, header=False)
                    chunk_df.to_csv(rxclaim_filepath, index=False, header=False)
                    print(f"Chunk {chunks_assigned + 1} written to GCS at {filepath}")
                except Exception as e:
                    print(f"Error writing chunk {chunks_assigned + 1} to GCS: {e}")

                chunks_assigned += 1
