#!/usr/bin/env python
# coding: utf-8

# In[ ]:


'''
=============================================
#
# Script Name: xlsxOps
#
# Syntax: import {path_to_lib}/xlsxOps as xOps
#         xOps.{function}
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


class xlsxOps:
    import os
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext    
    from pyspark.sql import HiveContext
    
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    from pandasUtil import pandasOps
    from pysparkUtil import pysparkOps


    conf=None
    ops=None
    hiveContext=None
    sc=None
    ssc=None
    log=None
    
    pdOps=None
    pyOps=None
    

    
    def __init__(self):
        import os
        from pyspark import SparkContext
        from pyspark.streaming import StreamingContext   
        from pyspark.sql import HiveContext
        from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
        from pandasUtil import pandasOps
        from pysparkUtil import pysparkOps
    
        conf=fdpPySparkConfig()
        self.ops=fdpPySparkOps()
        self.ops.startOps(conf)
        self.hiveContext = self.ops.getHiveContext()
        self.sc = self.ops.getSparkContext()
        self.log = conf.getLogger()
        
        self.pdOps = pandasOps()  
        self.pyOps=pysparkOps()      
        self.log.info("xlsx Ops initiated ....") 

        
        
    def xlsxToDataFrame(self, inputDict):
        import pandas as pd 
        inputfile = inputDict["inputfile"]
        sheetname=inputDict["sheetname"]
        self.log.info("Input File is: {}".format(inputfile) )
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
        
        myPDDF = self.pdOps.PandasColCleanup(pdDF)
        
        self.log.info ("Get updated Data Dictionary of Pandas DF....")
        DF_DT=myPDDF.dtypes.to_dict()
        self.log.info (DF_DT)

        self.log.info ("Build PySpark DataFrame Spec ........")
        DBSchema = self.pdOps.buildHiveSchemaFromPandas(myPDDF)
        self.log.info (DBSchema)
 
        self.log.info ("Build PySpark DataFrame with the new spec .......")
        SparkDF = self.hiveContext.createDataFrame(myPDDF,DBSchema)
        SparkDF.show(5)
        
        self.log.info ("Show the PySpark DataFrame Schema ......")
        SparkDF.self.log.infoSchema()
        
        return SparkDF
        
        
    def csvToDataFrame(self, inputDict, separator=','):
        import pandas as pd 
        inputfile = inputDict["inputfile"]
        self.log.info("Input File is: {}".format(inputfile) )
        
        self.log.info ("Reading file as Pandas dataframe: {} .....".format(inputfile))
#        pdDF = pd.read_excel(inputfile,
#                    index_col=None,
#                    header=0,
#                    sheet_name=sheetname
#                    )
        
        pdDF = pd.read_csv(inputfile,
            index_col=None,
            header=0,
            sep=separator
            )
        
        
        self.log.info("Get the Data Dictionary of Pandas DF.....")
        DF_DT=pdDF.dtypes.to_dict()
        self.log.info (DF_DT)
        
        myPDDF = self.pdOps.PandasColCleanup(pdDF)
        
        self.log.info ("Get updated Data Dictionary of Pandas DF....")
        DF_DT=myPDDF.dtypes.to_dict()
        self.log.info (DF_DT)

        self.log.info ("Build PySpark DataFrame Spec ........")
        DBSchema = self.pdOps.buildHiveSchemaFromPandas(myPDDF)
        self.log.info (DBSchema)
 
        self.log.info ("Build PySpark DataFrame with the new spec .......")
        SparkDF = self.hiveContext.createDataFrame(myPDDF,DBSchema)
        SparkDF.show(5)
        
        self.log.info ("Show the PySpark DataFrame Schema ......")
        SparkDF.self.log.infoSchema()
        
        return SparkDF
              
    def csvToHive(self, inputDict, separator=','):
        import pandas as pd 
        inputfile = inputDict["inputfile"]
        targetHiveSchema =inputDict["targetHiveSchema"]
        tempHiveTB=targetHiveSchema+'.'+inputDict["tempHiveTB"]
        targetHiveTB=targetHiveSchema+'.'+inputDict["targetHiveTB"]
        mode=inputDict["mode"]
        tempViewDB=inputDict["tempViewDB"]
        self.log.info("Input File is: {}".format(inputfile) )
        self.log.info("targetHiveSchema is: {}".format(targetHiveSchema) )
        self.log.info("tempHiveTB is: {}".format(tempHiveTB) )
        self.log.info("targetHiveTB is: {}".format(targetHiveTB) )
        self.log.info("mode is: {}".format(mode) )
        self.log.info("tempViewDB is: {}".format(tempViewDB) )
        
        
        SparkDF=self.csvToDataFrame(inputDict, separator=separator)  
        

        
        
        hiveCreateCols = self.pyOps.DataFrameToColumeString(SparkDF,tempViewDB,tempHiveTB)
        self.log.info("Column List String: {} ".format(hiveCreateCols))
        
        if (mode == 'overwrite'):
            self.log.info ('Mode overwrite -> Drop the the table: {}'.format(targetHiveTB))
            HiveOps = self.hiveContext.sql("drop table IF EXISTS "+ targetHiveTB)
        
        self.log.info ("Creating table: {} .....".format(targetHiveTB))
        TargetTBDDL = self.hiveContext.sql("CREATE  TABLE IF NOT EXISTS " + targetHiveTB + " " + hiveCreateCols + "                 stored as orc ")        

        
        self.log.info ("Write to Hive Table: {} .....".format(targetHiveTB))
        import pyspark.sql.readwriter
        SparkDF.write.mode("Append").format("HIVE").saveAsTable(targetHiveTB)
        
        SparkDFCount = self.hiveContext.sql("select count (*) from " + targetHiveTB).toPandas()
        self.log.info ("Total count of final loading: ")
        self.log.info(SparkDFCount.head())    
        
        
    def xlsxToHive(self, inputDict):
        import pandas as pd 
        inputfile = inputDict["inputfile"]
        targetHiveSchema =inputDict["targetHiveSchema"]
        tempHiveTB=targetHiveSchema+'.'+inputDict["tempHiveTB"]
        targetHiveTB=targetHiveSchema+'.'+inputDict["targetHiveTB"]
        mode=inputDict["mode"]
        sheetname=inputDict["sheetname"]
        tempViewDB=inputDict["tempViewDB"]
        self.log.info("Input File is: {}".format(inputfile) )
        self.log.info("targetHiveSchema is: {}".format(targetHiveSchema) )
        self.log.info("tempHiveTB is: {}".format(tempHiveTB) )
        self.log.info("targetHiveTB is: {}".format(targetHiveTB) )
        self.log.info("mode is: {}".format(mode) )
        self.log.info("sheetname is: {}".format(sheetname) )
        self.log.info("tempViewDB is: {}".format(tempViewDB) )
        
        
        SparkDF=self.xlsxToDataFrame(inputDict)  
        

        
        
        hiveCreateCols = self.pyOps.DataFrameToColumeString(SparkDF,tempViewDB,tempHiveTB)
        self.log.info("Column List String: {} ".format(hiveCreateCols))
        
        if (mode == 'overwrite'):
            self.log.info ('Mode overwrite -> Drop the the table: {}'.format(targetHiveTB))
            HiveOps = self.hiveContext.sql("drop table IF EXISTS "+ targetHiveTB)
        
        self.log.info ("Creating table: {} .....".format(targetHiveTB))
        TargetTBDDL = self.hiveContext.sql("CREATE  TABLE IF NOT EXISTS " + targetHiveTB + " " + hiveCreateCols + "                 stored as orc ")        

        
        self.log.info ("Write to Hive Table: {} .....".format(targetHiveTB))
        import pyspark.sql.readwriter
        SparkDF.write.mode("Append").format("HIVE").saveAsTable(targetHiveTB)
        
        SparkDFCount = self.hiveContext.sql("select count (*) from " + targetHiveTB).toPandas()
        self.log.info ("Total count of final loading: ")
        self.log.info(SparkDFCount.head())


# In[ ]:


if __name__ == "__main__":
    xOps=xlsxOps()
    input = {"inputfile":"/home/c109510/workStation/PyFrameWork/data/file/input/QAData_20161120.txt",
         "targetHiveSchema":"fdp_sndbx",
         "tempViewDB":"tempViewDB",
         "tempHiveTB":"fdp_etl_temp",
         "targetHiveTB":"tmp_fdp_voice_QAData",
         "mode":"overwrite"
        }
    xOps.csvToHive(input,'|')


# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:


'''if __name__ == "__main__":
    xOps=xlsxOps()
    input = {"inputfile":"/home/c109510/workStation/PyFrameWork/data/file/input/SEQUENCE_DATA_4.csv",
         "targetHiveSchema":"fdp_sndbx",
         "tempViewDB":"tempViewDB",
         "tempHiveTB":"fdp_etl_temp",
         "targetHiveTB":"tmp_fdp_rca_SEQUENCE_DATA_4",
         "mode":"append"
        }
    xOps.csvToHive(input)'''


# In[ ]:


if __name__ == "__main__":
    xOps=xlsxOps()
    input = {"inputfile":"/home/c109510/workStation/PyFrameWork/data/file/input/SEQUENCE_DATA_3_SRTD.csv",
         "targetHiveSchema":"fdp_sndbx",
         "tempViewDB":"tempViewDB",
         "tempHiveTB":"fdp_etl_temp",
         "targetHiveTB":"tmp_fdp_rca_SEQUENCE_DATA_3_SRTD",
         "mode":"append"
        }
    xOps.csvToHive(input)


# In[ ]:


if __name__ == "__main__":
    xOps=xlsxOps()
    input = {"inputfile":"/home/c109510/workStation/PyFrameWork/data/file/input/SEQUENCE_DATA_3.csv",
         "targetHiveSchema":"fdp_sndbx",
         "tempViewDB":"tempViewDB",
         "tempHiveTB":"fdp_etl_temp",
         "targetHiveTB":"tmp_fdp_rca_SEQUENCE_DATA_3",
         "mode":"append"
        }
    xOps.csvToHive(input)


# In[ ]:


if __name__ == "__main__":
    xOps=xlsxOps()
    input = {"inputfile":"/home/c109510/workStation/PyFrameWork/data/file/input/SEQUENCE_DATA_2.csv",
         "targetHiveSchema":"fdp_sndbx",
         "tempViewDB":"tempViewDB",
         "tempHiveTB":"fdp_etl_temp",
         "targetHiveTB":"tmp_fdp_rca_SEQUENCE_DATA_2",
         "mode":"append"
        }
    xOps.csvToHive(input)


# In[ ]:


if __name__ == "__main__":
    xOps=xlsxOps()
    input = {"inputfile":"/home/c109510/workStation/data/file/input/DQI_FRMLY_CMCTNS.xlsx",
         "sheetname":"Sheet1",
        }
    sparkDF=xOps.xlsxToDataFrame(input)  
    self.log.info("Total count is: {}".format(sparkDF.count()))


# In[ ]:


if __name__ == "__main__":
    xOps=xlsxOps()
    input = {"inputfile":"/home/c109510/workStation/data/file/input/DQI_FRMLY_CMCTNS.xlsx",
         "sheetname":"Sheet1",
         "targetHiveSchema":"fdp_sndbx",
         "tempViewDB":"tempViewDB",
         "tempHiveTB":"fdp_etl_temp",
         "targetHiveTB":"yt_temp_fdp_xls",
         "mode":"append"
        }
    xOps.xlsxToHive(input)


# In[ ]:


'''        self.log.info ("Reading file as Pandas dataframe: {} .....".format(inputfile))
        pdDF = pd.read_excel(inputfile,
                    index_col=None,
                    header=0,
                    sheet_name=sheetname
                    )
        
        self.log.info("Get the Data Dictionary of Pandas DF.....")
        DF_DT=pdDF.dtypes.to_dict()
        self.log.info (DF_DT)
        
        myPDDF = self.pdOps.PandasColCleanup(pdDF)
        
        self.log.info ("Get updated Data Dictionary of Pandas DF....")
        DF_DT=myPDDF.dtypes.to_dict()
        self.log.info (DF_DT)

        self.log.info ("Build PySpark DataFrame Spec ........")
        DBSchema = self.pdOps.buildHiveSchemaFromPandas(myPDDF)
        self.log.info (DBSchema)
 
        self.log.info ("Build PySpark DataFrame with the new spec .......")
        SparkDF = self.hiveContext.createDataFrame(myPDDF,DBSchema)
        SparkDF.show(5)
        
        self.log.info ("Show the PySpark DataFrame Schema ......")
        SparkDF.self.log.infoSchema()'''


# In[ ]:




