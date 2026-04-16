from google.cloud import bigquery
import pandas as pd
client = bigquery.Client()
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat, isnan, when
from pyspark.sql.types import StructType, StructField, StringType, DateType
import os, string
from datetime import datetime
import gcsfs, time

spark = SparkSession.builder.appName("test").getOrCreate()
env = 'dev'

class RxclaimFileProcess:
    
    def __init__(self, path, tbl_nm, process_name, mydict):
        self.process_name = process_name
        self.tbl_nm = tbl_nm
        self.tables = mydict
        self.output_path = f"gs://fdl-gdp-ae-ent-data-dev//{path}/"
    
    def rxclaim_file_split(self):
        date_str = pd.Timestamp.now().strftime('%y%m%d')

        process_key = self.process_name.upper()

        query = f"""
            select start_index, end_index, chunk_size from {self.tables["RXCLAIM FILE SUFFIX DTLS"]}
            where process_name = '{process_key}'
        """
        process_details = client.query(query).to_dataframe()
        chunk_size = int(process_details['chunk_size'])
        start_index = int(process_details['start_index'])
        end_index = int(process_details['end_index'])

        suffix_range = list(string.ascii_uppercase[start_index:end_index])
        total_suffixes = len(suffix_range)

        egress_df = client.query(f"select * from {self.tbl_nm}").to_dataframe()
        sdf = spark.createDataFrame(egress_df)
        sdf = sdf.withColumn('LAST', when(isnan(col('LAST')), '').otherwise(col('LAST')))

        for c in sdf.columns:
            egress_df = sdf.withColumn(c, col(c).cast('string'))

        egress_df=egress_df.withColumn('LAST', when(isnan(col('LAST')), '').otherwise(col('LAST')))
        df_concat = egress_df.select(concat(*[col(c) for c in egress_df.columns]).alias("all_columns"))
        df = df_concat.toPandas()
        total_rows = len(df)

        total_chunks = (total_rows + chunk_size - 1) // chunk_size
        chunks_assigned = 0
        current_round = 0

        while chunks_assigned < total_chunks:
            used_query = f"""select suffix from {self.tables["RXCLAIM FILE SUFFIX CNTRL"]}
            
            where used_date = current_date() and process_name = '{process_key}' and round = {current_round}"""
            used_df = client.query(used_query).to_dataframe()
            used_suffixes = set(used_df['suffix'].tolist()) if not used_df.empty else set()

            available_suffixes = [s for s in suffix_range if s not in used_suffixes]

            if not available_suffixes:
                current_round += 1
                continue

            for suffix in available_suffixes:
                if chunks_assigned >= total_rows:
                    break

                start = chunks_assigned * chunk_size
                end = min(start + chunk_size, total_rows)
                chunk_df = df.iloc[start:end]

                if chunk_df.empty:
                    break

                insert_query = f"""
                insert into {self.tables["RXCLAIM FILE SUFFIX CNTRL"]}
                values(current_date(), '{suffix}', {current_round}, '{process_key}')
                """

                client.query(insert_query).result()
                filename = f"GER{date_str}{suffix}" #GERYYMMDD[A-Z]
                filepath = os.path.join(self.output_path,filename)
                chunk_df.to_csv(filepath, index=False, header=False)

                chunks_assigned += 1