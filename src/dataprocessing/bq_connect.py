
from google.cloud import bigquery


class bq_connect:
    """
    A class to handle connections and queries to Google BigQuery.
    """
    
    def bq_sql(self,sql):
        """
        Executes a SQL query on BigQuery and returns the results.

        Args:
            sql (str): The SQL query to be executed.

        Returns:
            QueryJob: The results of the executed query.
        """
        client=bigquery.Client()
        print("Running BQ Query: ",sql)
        query_results=client.query(sql).result()
        print("BQ Query was Successful")
        return query_results
        