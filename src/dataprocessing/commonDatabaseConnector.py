#!/usr/bin/env python
# coding: utf-8

# In[ ]:


from sqlalchemy import create_engine
import pandas as pd
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.functions import col

class DatabaseConnector:
    """
    A class to connect to a database and retrieve data as DataFrames.
    """
    def __init__(self, analytics_instance,**kwargs):
        """
        Initializes the DatabaseConnector instance with necessary parameters.

        Args:
            analytics_instance: An instance of the analytics class.
            **kwargs: Additional parameters for database connection.
        """
        self.analytics_instance = analytics_instance
        self.server = kwargs.get('server_database')
        self.user = kwargs.get('user')
        self.password = kwargs.get('password')
        
    def Built_trgt_schema_from_source_schema(self,source_schema_list,tgrt_schema_dict):
        """
        Builds a target schema from the source schema.

        Args:
            source_schema_list (list): List of source schema column names.
            tgrt_schema_dict (dict): Dictionary mapping source columns to target columns.

        Returns:
            StructType: A PySpark StructType representing the target schema.
        """
        from pyspark.sql.types import StructType,StructField,StringType,TimestampType
        df_schema_temp_2=[]
        for src_schm in source_schema_list:
            df_schema_temp_2.append(StructField(tgrt_schema_dict[src_schm], StringType(), True))    
        df_schema = StructType(df_schema_temp_2)
        return df_schema
            
        
        
    def get_dataframe(self, query):
        """
        Executes a SQL query and retrieves the result as a PySpark DataFrame.

        Args:
            query (str): The SQL query to be executed.

        Returns:
            DataFrame: A PySpark DataFrame containing the query results.
        """
        from pyspark.sql.functions import when, col
        # Create the connection string
        connection_str = f'mssql+pymssql://{self.user}:{self.password}@{self.server}'
        
        # Create the engine
        engine = create_engine(connection_str)

        # Execute the query and get the result as a pandas DataFrame
        pandas_df = pd.read_sql_query(query, engine)
        
        
        #call the function to built target schema from source schema to maintain the order of column
        df_schema = self.Built_trgt_schema_from_source_schema(pandas_df.columns.tolist(),self.analytics_instance.jdbc_trgt_sql)
        

        # Convert pandas DataFrame to PySpark DataFrame
        spark_df = self.analytics_instance.hiveContext.createDataFrame(pandas_df,df_schema)
        
        #columns1 = spark_df.columns
        #df_temp=spark_df.select([col(src_col).cast("string").alias(trgt_col) for src_col,trgt_col in self.analytics_instance.jdbc_trgt_sql.items()])
        # List of values to replace
        #values_to_replace = ['NaN', 'nan', 'NaT', 'nat']
        
        # Replace the values in all columns
        #for column in spark_df.columns:
            #spark_df = spark_df.withColumn(column, when(col(column).isin(values_to_replace), None).otherwise(col(column)))
        pysparkdf = spark_df.replace('NaN',None).replace('NaT',None)

        return pysparkdf
    
    def get_rec_cnt_dataframe(self, query):
        """
        Executes a SQL query to get the record count and retrieves the result as a PySpark DataFrame.

        Args:
            query (str): The SQL query to be executed.

        Returns:
            DataFrame: A PySpark DataFrame containing the record count.
        """
        # Create the connection string
        connection_str = f'mssql+pymssql://{self.user}:{self.password}@{self.server}'
        
        # Create the engine
        engine = create_engine(connection_str)

        # Execute the query and get the result as a pandas DataFrame
        pandas_df = pd.read_sql_query(query, engine)

        # Convert pandas DataFrame to PySpark DataFrame
        spark_df = self.analytics_instance.hiveContext.createDataFrame(pandas_df)
        
        return spark_df
        

