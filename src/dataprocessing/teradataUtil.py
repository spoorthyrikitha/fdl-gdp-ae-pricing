#!/usr/bin/env python
# coding: utf-8

# In[ ]:


'''
=============================================
#
# Script Name: teradataOps
#
# Syntax: import {path_to_lib}/teradataOps as teraOps
#         teraOps.{function}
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


from pyspark.sql.types import *
class teradataOps:
    import os
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext    
    from pyspark.sql import HiveContext
    #from pyspark.sql.types import *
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
        
        
        self.log.warn("teradata Ops initiated ....")      
        self.log.info("teradata Ops initiated ....") 
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =%s" %current_time)
        
    def getCount(self,DBProperties, ConnProperties):
        self.log.info("Getting total count \( This function will help to identify the upper bound for partitioning\)......")
        self.log.info("Start function teradataOps.getCount\(self,DBProperties, ConnProperties\)......")
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =", current_time)
        cntProperties=ConnProperties.copy()
        cntProperties["partitionColumn"]="Date"
        CountSQLQuery="(select count (*) as myCount from " + DBProperties["sourceTB"] + " " + DBProperties["myFilter"] + " ) tb"
        CountSQLDF = self.hiveContext.read.jdbc(DBProperties["TeraURL"], CountSQLQuery,properties=cntProperties).toPandas()
        self.log.info("Total count as: {}".format(CountSQLDF['myCount'][0]))
        return CountSQLDF['myCount'][0]
    
    def getFirstTeraRowDF(self,DBProperties, ConnProperties):
        self.log.info("Getting first row for setup schema \( This function can get sample data from source for analyzing \)......")
        self.log.info("Start function teradataOps.getFirstTeraRowDF\(self,DBProperties, ConnProperties\)........")
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =", current_time)
        CountSQLQuery="(select top 5 * from  " + DBProperties["sourceTB"] + " " + DBProperties["myFilter"] + " ) tb"
        CountSQLDF = self.hiveContext.read.jdbc(DBProperties["TeraURL"], CountSQLQuery,properties=ConnProperties)
        CountSQLDF.self.log.infoSchema()
        
        
        return CountSQLDF
    
    
    def getHiveTableDDLReadyDF(self,DBProperties, ConnProperties):
        self.log.info("Getting schema safe Dataframe using coalesce statements \( This function remove conflict char and nulls\)......")
        self.log.info("Loading data from Teradata could cause issue with spark since some null value will throw error on Spark ......")
        self.log.info("This function escape the null chars and invalid dates ......")
        self.log.info("Start function teradataOps.getHiveTableDDLReadyDF\(self,DBProperties, ConnProperties\):.........")
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =", current_time)
        CountSQLQuery="("  +  "select top 10 " + DBProperties["sqlstm"][10:] + " ) tb"
        CountSQLDF = self.hiveContext.read.jdbc(DBProperties["TeraURL"], CountSQLQuery,properties=ConnProperties)
        CountSQLDF.self.log.infoSchema()
        
        
        return CountSQLDF    

    
    def getRDBMStoDF(self,DBProperties, ConnProperties):
        self.log.info("Loading data from RDBMS with select statement ......")
        self.log.info("Start function teradataOps.getRDBMStoDF\(self,DBProperties, ConnProperties\)..........")
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =", current_time)
        CountSQLQuery="("  + DBProperties["sqlstm"] + " ) tb"
        CountSQLDF = self.hiveContext.read.jdbc(DBProperties["TeraURL"], CountSQLQuery,properties=ConnProperties)
        CountSQLDF.self.log.infoSchema()
        
        
        return CountSQLDF      
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =", current_time)
    
        
    def getTableSpecStringFromDF(self,SparkDF):
        self.log.info("Get Table Spec String from PySPark Dataframe ...")
        self.log.info ("Start function teradataOps.getTableSpecStringFromDF(self,SparkDF)......")
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =", current_time)
        DFSchema = str(SparkDF.schema)
        self.log.info(DFSchema)
        DFSchema = DFSchema.replace('StructType','')        .replace('(List','')        .replace('StructField(',"")        .replace(',true),',"|")        .replace(',false),',"|")        .replace('(',"")        .replace(')',"")
        #self.log.info(DFSchema)
        return DFSchema
        
        
    def tableSpecStringToSQL(self,DFSchema, teraTB, myFilter):
        colArray = DFSchema.split("|")
        self.log.info ("Create SQL statement to remove null value issue with coalesc......")
        self.log.info ("Start function teradataOps.tableSpecStringToSQL\(self,DFSchema, teraTB, myFilter\)..........")
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =", current_time)
        col = []
        for colItem in colArray:
            myItem =colItem.split(',')
            myString = myItem[1]


            if (myString[0:11] == 'DecimalType'):
                myCol = '  coalesce('+ myItem[0]+ ', 0) as ' + myItem[0] + ' '
            elif (myItem[1] == 'StringType'):
                myCol = '  coalesce('+ myItem[0]+ ', \'\') as ' + myItem[0]  + ' '


            elif (myItem[1] == 'DateType'):         
                myCol = "  case when ("+ myItem[0] +" <= date '1970-01-01' ) then cast ('1970-01-01' as date format 'YYYY-MM-DD') else "+ myItem[0] +" end  as "+ myItem[0] +" "


            elif (myItem[1] == 'TimestampType'):
                myCol = "  case when ("+ myItem[0] +" <= TIMESTAMP '1969-12-31 17:00:00' ) then cast ('1969-12-31 17:00:00' as Timestamp format 'YYYY-MM-DDBHH:MI:SS') else "+ myItem[0] +" end  as "+ myItem[0] +"  "



            else:
                myCol = "  "+ myItem[0]+ " as " + myItem[0]  + " "

            col.append(myCol)
        myString =""
        for colString in col:
            myString = myString + ", " + colString

        myString = myString[1:] + " from " + teraTB
        myString = "select " + myString + " " + myFilter

        return myString       
        
        
        
    def getTableSpecDictFromString(self, DFSchema):
        from collections import OrderedDict
        colArray = DFSchema.split("|")
        self.log.info ("Create Table Specs in Dictionary from the String -> ready to create nullable Spark Dataframe....")
        self.log.info ("Start function teradataOps.getTableSpecDictFromString\(self, DFSchema\)...........")
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =", current_time)
        colName = []
        colType = []
        for colItem in colArray:
            myItem =colItem.split(',')
            #self.log.info(myItem[1][:11])
            colName.append(myItem[0])
            #colType.append(eval(myItem[1]+"()"))
            if (myItem[1][:11] == 'DecimalType'):
                myItem[1]=myItem[1][:11] + "("+ myItem[1][11:] + "," + myItem[2] +")"
            #   # myItem[1]='DecimalType(15,2)'
            #elif (myItem[1] == 'DecimalType12'):
            #    myItem[1]='DecimalType(12,3)'
            #elif (myItem[1] == 'DecimalType18'):
            #    myItem[1]='DecimalType(18,4)'            
            else:
                myItem[1]=myItem[1]+"()"

            colType.append(myItem[1])
        colSpec=OrderedDict(zip(colName, colType))
        return colSpec

    def getTableSpecSchemaFromDict(self, DFSchemaSpec):
        self.log.info ("Create PySpark Dataframe schema from the Dictionary .......")
        self.log.info ("Start Function teradataOps.getTableSpecSchemaFromDict\(self, DFSchemaSpec\).............")
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =", current_time)
        import numpy as np
        from numpy import dtype 
        from datetime import datetime
        #from pyspark.sql.types import *

        tempField=[]
        for colName, colType in DFSchemaSpec.items():
            self.log.info (colName, colType)

            tempField.append(StructField(colName, eval(colType), True))
            #tempField.append(StructField(colName, eval(colType+"()"), True))

        DBSchema = StructType(tempField)
        return DBSchema
        
        


# In[ ]:


if __name__ == "__main__":
    from pysparkUtil import pysparkOps
    from helperUtil import helperOps
    teraOps=teradataOps()
    pyOps=pysparkOps()
    hpOps = helperOps()
    
    DBProperties={"sourceTB":'DWU_EDW.V_FRMLY_NDC_DTL_HIST',
                "myFilter":"  where FRMLY_EFF_DT > Date '2020-01-01' ",
                "TeraURL":"jdbc:teradata://prdedw1.caremarkrx.net/DATABASE=SR_AO,TMODE=TERA",
                "sqlstm":" select * from DWU_EDW.V_FRMLY_NDC_DTL_HIST where FRMLY_EFF_DT > Date '2020-01-01'"
                }

    ConnProperties={"driver": "com.teradata.jdbc.TeraDriver",
            "user": "###########",
            "useSSL":"false",
            "password": hpOps.decrypt("############="),
            "numPartitions": "10",
            "partitionColumn": "FRMLY_EFF_DT",
            "lowerBound": "0",
            "upperBound": "1500"
           }
    self.log.info (ConnProperties)
    
    self.log.info ((str(" 012 34567 89")[:30]).strip())
    sqlstm = DBProperties["sqlstm"]
    sqlstm = sqlstm.strip()
    
    import re
    m = re.search('(?<=abc)def', 'abcdef')
    self.log.info(m.group(0))
    #m = re.search ('(?<='+partitionCol+').*?\,' , colString)
    
    ### get total count
 #   count=teraOps.getCount(DBProperties,ConnProperties)
 #   upperCnt=count+1
 #   self.log.info("Count of the table: {}".format(count))
 #   self.log.info("upperCnt of the table: {}".format(upperCnt))
 #   ConnProperties["upperBound"]=str(upperCnt)
    

    


# In[ ]:


# if __name__ == "__main__":
#     from pysparkUtil import pysparkOps
#     from helpterUtil import helperOps
#     teraOps=teradataOps()
#     pyOps=pysparkOps()
#     hpOps = helperOps()
    
#     DBProperties={"sourceTB":'DWU_EDW.V_FRMLY_NDC_DTL_HIST',
#                 "myFilter":"  where FRMLY_EFF_DT > Date '2020-01-01' ",
#                 "TeraURL":"jdbc:teradata://prdedw1.caremarkrx.net/DATABASE=SR_AO,TMODE=TERA"
                  
#                 }

#     ConnProperties={"driver": "com.teradata.jdbc.TeraDriver",
#             "user": "#############",
#             "useSSL":"false",
#             "password": "########",
#             "numPartitions": "10",
#             "partitionColumn": "FRMLY_EFF_DT",
#             "lowerBound": "0",
#             "upperBound": "1500"
#            }
    
#     ### get total count
#     count=teraOps.getCount(DBProperties,ConnProperties)
#     upperCnt=count+1
#     self.log.info("Count of the table: {}".format(count))
#     self.log.info("upperCnt of the table: {}".format(upperCnt))
#     ConnProperties["upperBound"]=str(upperCnt)
    
#     ### get quick Dataframe for schema operation
#     sparkDF = teraOps.getFirstTeraRowDF(DBProperties,ConnProperties)
    
#     ### get the string for table specifications - columns
#     DFSchemaString = teraOps.getTableSpecStringFromDF(sparkDF)
#     self.log.info (DFSchemaString)
    
#     ### get sql statement with coalesce
#     sqlstm=teraOps.tableSpecStringToSQL(DFSchemaString, DBProperties["sourceTB"], DBProperties["myFilter"])
#     self.log.info ("sqlstm: {}".format(sqlstm))
#     DBProperties["sqlstm"]=sqlstm
    
    
# #######################
#     ### get table spec column dictionary from table specific string
#     DFSchemaSpec = teraOps.getTableSpecDictFromString (DFSchemaString)
#     self.log.info(DFSchemaSpec)
    
#     ### The the sampleDF with clean Schema (coalesc null for char & Default in range Datetime) ready to create Hive table
#     DBProperties["sqlstm"]
#     MySQLDB=teraOps.getHiveTableDDLReadyDF(DBProperties,ConnProperties)
#     self.log.info(MySQLDB.show(5))
    
#     ### Convert SampleDF with Schema 
#     DBSchema=teraOps.getTableSpecSchemaFromDict(DFSchemaSpec)
#     MySQLDB=teraOps.hiveContext.createDataFrame( MySQLDB.rdd, DBSchema )
#     (MySQLDB.self.log.infoSchema())
#     (MySQLDB.show(5))
# ##############################
    
#     self.log.info(DBProperties)
    
    
#     from pyspark.sql import functions as F
#     MySQLDB=MySQLDB.withColumn("last_update_dttm", F.current_timestamp())
#     MySQLDB.self.log.infoSchema()
#     MySQLDB.show(5)
    
#     ### Create the final table DDL in Hive
#     HiveDDLWithPartition=pyOps.DataFrameToHiveDDL(MySQLDB,ConnProperties["partitionColumn"],"tempViewDB","fdp_sndbx.fdp_etl_temp","fdp_sndbx.yt_temp_fdp_teraDB_test" )
#     self.log.info("Hive DDL with Partition: {}".format(HiveDDLWithPartition))
    
#     self.log.info(ConnProperties)
    
#     #### Create the Hive table
#     TargetTBDDL = teraOps.hiveContext.sql(HiveDDLWithPartition)
    
#     ### Read full scale data:
#     from datetime import datetime
#     now = datetime.now()
#     current_time = now.strftime("%H:%M:%S")
#     self.log.info("Current Time =", current_time)
#     MySQLDB=teraOps.getRDBMStoDF(DBProperties,ConnProperties)
#     self.log.info(MySQLDB.show(5))
    
#     from pyspark.sql import functions as F
#     import pyspark.sql.readwriter
#     MySQLDB.withColumn("last_update_dttm", F.current_timestamp()).write.mode("Append").partitionBy(ConnProperties["partitionColumn"]).format("HIVE").saveAsTable("fdp_sndbx.yt_temp_fdp_teraDB_test")
#     from datetime import datetime
#     now = datetime.now()
#     current_time = now.strftime("%H:%M:%S")
#     self.log.info("Current Time =", current_time)    
    


# In[ ]:


if __name__ == "__main__":
    pass


# In[ ]:





# In[ ]:




