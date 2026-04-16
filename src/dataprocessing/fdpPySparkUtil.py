#!/usr/bin/env python
# coding: utf-8

# In[ ]:


'''
=============================================
#
# Script Name: cvsPySparkUtil
#
# Syntax: import {path_to_lib}/fdpPySparkOps as ops
#         ops.{function}
#
# Description: This package has the CVS customized PySpark and Hive integrated utility functions
#
# Version: 1.1
#
# Date: 03-01-2020
#
# Author: c109510 - Yuntao Liu
#
==============================================
'''


# In[ ]:



   
class fdpPySparkConfig:
   import os
   from pyspark import SparkContext
   from pyspark.streaming import StreamingContext    
   from pyspark.sql import HiveContext
   from pyspark.sql import SparkSession
   hiveContext=None
   sc=None
   ssc=None
   log=None
   spark=None
   
   def __init__(self):    
       import os
       from pyspark import SparkContext
       from pyspark.sql import SparkSession
       from pyspark.streaming import StreamingContext   
       from pyspark.sql import HiveContext
       
       self.sc = SparkContext.getOrCreate()
       self.ssc = StreamingContext(self.sc, 5)
            
       self.spark = SparkSession.builder         .config("hive.exec.dynamic.partition", "true")         .config("hive.execution.engine", "spark")         .config("hive.exec.dynamic.partition.mode", "nonstrict")         .config("spark.sql.parquet.compression.codemv.filesc", "snappy")         .config("hive.warehouse.data.skipTrash", "true")         .config("hive.exec.max.dynamic.partitions", "50000")         .config("hive.exec.max.dynamic.partitions.pernode", "2000")         .config("spark.sql.parquet.writeLegacyFormat", "true")         .config("hive.mv.files.thread", "0")         .config("hive.warehouse.data.skipTrash", "true")         .config("spark.acls.enable", "true")         .config("spark.sql.crossJoin.enabled", "true")         .config("spark.datasource.bigquery.intermediateFormat", "orc")         .enableHiveSupport().getOrCreate()
       self.hiveContext = self.spark 
       log4jLogger = self.sc._jvm.org.apache.log4j
       self.log = log4jLogger.LogManager.getLogger("")
       self.log.warn("PySpark fdpPySparkConfig initiated ....")
       
       
         
       #self.hiveContext = HiveContext(self.sc)   
       
            
   
   
   
   def getHiveContext(self):
       return self.hiveContext
   
   def getSparkContext(self):
       return self.sc
   
   def getLogger(self):
       return self.log
   
   def getSparkStreamingContext(self):
       return self.ssc


   def stopOps(self):
       #self.hiveContext.stop()
       self.ssc.stop()
       self.sc.stop()   


# In[ ]:


class fdpPySparkOps:
    import os
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext    
    from pyspark.sql import HiveContext
    hiveContext=None
    sc=None
    ssc=None
    log=None

    
    def __init__(self):
        print("") 


    def startOps(self,config): 
        
        import os
        from pyspark import SparkContext
        from pyspark.streaming import StreamingContext   
        from pyspark.sql import HiveContext
        self.sc = config.getSparkContext()
        self.ssc = config.getSparkStreamingContext()
        self.hiveContext = config.getHiveContext()
        self.log = config.getLogger()
        self.log.info("PySpark fdpPySparkOps initiated ....")     
        
    
    def stopOps(self):
        #self.hiveContext.stop()
        self.ssc.stop()
        self.sc.stop()
        
    def calcPi(self, scale):
        import random
        num_samples = scale
        def inside(p):
          x, y = random.random(), random.random()
          return x*x + y*y < 1
        count = self.sc.parallelize(range(0, num_samples)).filter(inside).count()
        pi =float( 4 * count / float(num_samples))
        log.info(pi)
        log.warn("pi value: {}".format(pi))
        return pi;

    def getHiveContext(self):
        return self.hiveContext
    
    def getSparkContext(self):
        return self.sc
    
    def getLogger(self):
        return self.log
    
    def getSparkStreamingContext(self):
        return self.ssc
    


# In[ ]:


if __name__ == "__main__":
    ### Initiate the class ###
    y=fdpPySparkConfig()
    x=fdpPySparkOps()


# In[ ]:


if __name__ == "__main__":
    ### Start the SparkContext & HiveContext ###
    import os
    x.startOps(y)
    log.info(os.environ['PYSPARK_SUBMIT_ARGS'])


# In[ ]:


if __name__ == "__main__":
    ### Pi Function to test SparkContext ###
    pi=x.calcPi(100000)
    log.info(pi)


# In[ ]:


if __name__ == "__main__":
    ### Get HiveContext and Read Database ###
    import pandas as pd
    pd.set_option('display.max_rows', 50)
    pd.set_option('display.max_columns', 500)
    pd.set_option('display.width', 10000)
    pd.set_option('max_colwidth',5000)
    hive = x.getHiveContext()
    sc = x.getSparkContext()


# In[ ]:





# In[ ]:





# In[ ]:


if __name__ == "__main__":
    ### End SparkContext -> after querying HiveTable -> Stop will not work ###
    import os
    x.stopOps()


# In[ ]:



    
'''    def buildHiveSchemaFromPandas(self,myPDDF):
        ###### &&&& Moved to pandasUtil 
        import numpy as np
        from numpy import dtype 
        from datetime import datetime
        import pyspark.sql.types as PSType
        from collections import OrderedDict
        
        mySeries = myPDDF.dtypes
        mylist= mySeries.tolist()
        myInxlist = mySeries.index.tolist()
        myInxlist
        DF_DT = OrderedDict(zip(myInxlist, mylist)) 
        DF_DT

        tempField=[]

        dTypeDict = { dtype('datetime64[ns]'):PSType.TimestampType()
             ,  dtype('float64'): PSType.FloatType()
             ,  dtype('O'): PSType.StringType()
             , dtype('int64'): PSType.LongType()
             , dtype('bool'): PSType.BooleanType()}

        for key, value in DF_DT.items():
            if (value in dTypeDict):
                tempField.append(PSType.StructField(key, dTypeDict[value], True))
            else:
                self.log.info("Date Type {} does not exist in the Dictionary".format(value))
                tempField = []
                break
        
        DBSchema = PSType.StructType(tempField)
        return DBSchema

    
    
        ##### create Hive table from Dataframe function #####
    def DataFrameToColumeString(self,SparkDF,tempHiveTB):
        
        self.log.info ("Create Tempview in Hive....")
        SparkDF.createOrReplaceTempView("myTempTable")
        
        self.log.info ("drop tempDB: {} ....".format(tempHiveTB))
        HiveOps = self.hiveContext.sql("drop table IF EXISTS "+ tempHiveTB)
        
        self.log.info ("Create Temp tabe")
        HiveOps = self.hiveContext.sql("create table if not exists " + tempHiveTB + " as select * from myTempTable limit 10")
        
        
        SparkDumpDFCount = self.hiveContext.sql("select count (*) as count from " + tempHiveTB)
        self.log.info("Total count of data loaded into {}:".format(tempHiveTB))
        SparkDumpDFCount.show()
        
        self.log.info ("sample data in {}:".format(tempHiveTB))
        SparkDFHive = self.hiveContext.sql("select * from " + tempHiveTB)
        SparkDFHive.show(5)
        
        self.log.info ("create table string for temp table: {} .....".format(tempHiveTB))
        import re
        DumpTBDDL = self.hiveContext.sql("show create table " + tempHiveTB).toPandas()
        TargetString = DumpTBDDL['createtab_stmt'][0]
        self.log.info(TargetString)        
        myMatch = re.search('(?<=\().*?\)', TargetString)
        hiveCreateCols = '(' +myMatch.group(0)
        self.log.info ("Create table column string: ")
        self.log.info (hiveCreateCols)
        
        return hiveCreateCols
        ###############  

    def PandasColCleanup(self,pdDF):
        ### clean up Dataframe Columns ###
        ###&&& moved to pandasUtil &&&###
        self.log.info ("Trim column names and replace special chars in the column names ......")
        myPDDF = pdDF.rename(columns=lambda x: x.strip()).\
        rename(columns=lambda x: x.replace (" ", "_")).\
        rename(columns=lambda x: x.replace ("-", "_"))
        return myPDDF
        ##### 
        
    
    def xlsxToHive(self, inputDict):
        import pandas as pd 
        inputfile = inputDict["inputfile"]
        targetHiveSchema =inputDict["targetHiveSchema"]
        tempHiveTB=targetHiveSchema+'.'+inputDict["tempHiveTB"]
        targetHiveTB=targetHiveSchema+'.'+inputDict["targetHiveTB"]
        mode=inputDict["mode"]
        sheetname=inputDict["sheetname"]
        self.log.info("Input File is: {}".format(inputfile) )
        self.log.info("targetHiveSchema is: {}".format(targetHiveSchema) )
        self.log.info("tempHiveTB is: {}".format(tempHiveTB) )
        self.log.info("targetHiveTB is: {}".format(targetHiveTB) )
        self.log.info("mode is: {}".format(mode) )
        self.log.info("sheetname is: {}".format(sheetname) )
        
        self.log.info ("Reading file as Pandas dataframe: {} .....".format(inputfile))
        pdDF = pd.read_excel(inputfile,
                    index_col=None,
                    header=0,
                    sheet_name=sheetname
                    )
        
        self.log.info("Get the Data Dictionary of Pandas DF.....")
        DF_DT=pdDF.dtypes.to_dict()
        self.log.info (DF_DT)
        

        
        myPDDF = self.PandasColCleanup(pdDF)
        
        self.log.info ("Get updated Data Dictionary of Pandas DF....")
        DF_DT=myPDDF.dtypes.to_dict()
        self.log.info (DF_DT)

        self.log.info ("Build PySpark DataFrame Spec ........")
        DBSchema = self.buildHiveSchemaFromPandas(myPDDF)
        self.log.info (DBSchema)
        
        self.log.info ("Build PySpark DataFrame with the new spec .......")
        SparkDF = self.hiveContext.createDataFrame(myPDDF,DBSchema)
        SparkDF.show(5)
        
        self.log.info ("Show the PySpark DataFrame Schema ......")
        SparkDF.self.log.infoSchema()
        

        ##### & Stopped Here ##### 
        hiveCreateCols = self.DataFrameToColumeString(SparkDF,tempHiveTB)
        
        if (mode == 'overwrite'):
            self.log.info ('Mode overwrite -> Drop the the table: {}'.format(targetHiveTB))
            HiveOps = self.hiveContext.sql("drop table IF EXISTS "+ targetHiveTB)
        
        self.log.info ("Creating table: {} .....".format(targetHiveTB))
        TargetTBDDL = self.hiveContext.sql("CREATE  TABLE IF NOT EXISTS " + targetHiveTB + " " + hiveCreateCols + " \
                stored as orc ")
        
        
        
        
        self.log.info ("Write to Hive Table: {} .....".format(targetHiveTB))
        import pyspark.sql.readwriter
        SparkDF.write.mode("Append").format("HIVE").saveAsTable(targetHiveTB)
        
        SparkDFCount = self.hiveContext.sql("select count (*) from " + targetHiveTB).toPandas()
        self.log.info ("Total count of final loading: ")
        self.log.info(SparkDFCount.head())
        
        '''

