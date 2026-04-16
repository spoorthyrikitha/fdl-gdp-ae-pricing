#!/usr/bin/env python
# coding: utf-8

# In[ ]:


'''
=============================================
#
# Script Name: pandasOps
#
# Syntax: import {path_to_lib}/pandasOps as pdOps
#         pdOps.{function}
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


class pandasOps:
    def PandasColCleanup(self,pdDF):
        ### clean up Dataframe Columns ###
        print ("Trim column names and replace special chars in the column names ......")
        myPDDF = pdDF.rename(columns=lambda x: x.strip()).        rename(columns=lambda x: x.replace (" ", "_")).        rename(columns=lambda x: x.replace ("-", "_"))
        return myPDDF
        #####     
        
    def buildHiveSchemaFromPandas(self,myPDDF):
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
                print("Date Type {} does not exist in the Dictionary".format(value))
                tempField = []
                break
        
        DBSchema = PSType.StructType(tempField)
        return DBSchema
        


# In[ ]:


if __name__ == "__main__":
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps

    import pandas as pd 
    conf=fdpPySparkConfig()
    ops=fdpPySparkOps()
    ops.startOps(conf)
    pi=ops.calcPi(100000)
    print(pi)
    pdDF = pd.read_excel('/home/c109510/workStation/data/file/input/RCA_SAMPLE_DATA.xlsx',
            index_col=None,
            header=0,
            sheet_name="Sheet1"
            )
    print("Get the Data Dictionary of Pandas DF.....")
    DF_DT=pdDF.dtypes.to_dict()
    print (DF_DT)
    
    ##### Testing the function
    
    pdOps = pandasOps()    
    myPDDF = pdOps.PandasColCleanup(pdDF)
    print(myPDDF.head())
    
    print ("Build PySpark DataFrame Spec ........")
    DBSchema = pdOps.buildHiveSchemaFromPandas(myPDDF)
    print (DBSchema)


# In[ ]:





# In[ ]:




