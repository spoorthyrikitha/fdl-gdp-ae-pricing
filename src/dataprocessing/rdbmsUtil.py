#!/usr/bin/env python
# coding: utf-8

# In[ ]:


'''
=============================================
#
# Script Name: rdbmsOps
#
# Syntax: import {path_to_lib}/rdbmsOps as dbOps
#         dbOps.{function}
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
class rdbmsOps:
    import os
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext    
    from pyspark.sql import HiveContext
    #from pyspark.sql.types import *
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    from pandasUtil import pandasOps
    from pysparkUtil import pysparkOps
    from helperUtil import helperOps


    conf=None
    ops=None
    hiveContext=None
    sc=None
    ssc=None
    log=None
    
    pdOps=None
    pyOps=None
    hpOps=None
    

    
    def __init__(self):
        import os
        from pyspark import SparkContext
        from pyspark.streaming import StreamingContext   
        from pyspark.sql import HiveContext
        from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
        from pandasUtil import pandasOps
        from pysparkUtil import pysparkOps
        from helperUtil import helperOps
    
        
        conf=fdpPySparkConfig()
        self.ops=fdpPySparkOps()
        self.ops.startOps(conf)
        self.hiveContext = self.ops.getHiveContext()
        self.sc = self.ops.getSparkContext()
        self.log = conf.getLogger()
        
        self.pdOps = pandasOps()  
        self.pyOps=pysparkOps()
        self.hpOps=helperOps()
        
        
        self.log.warn("teradata Ops initiated ....")      
        self.log.info("rdbms Ops initiated ....") 
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =%s" %current_time)
        
    def getCount(self,DBProperties, ConnProperties, countString):
        self.log.info("Getting total count \( This function will help to identify the upper bound for partitioning\)......")
        self.log.info("Start function teradataOps.getCount\(self,DBProperties, ConnProperties\)......")
        
        sqlstm = DBProperties["sqlstm"]
        sqlstm = sqlstm.strip().lower()
        import re
        m = re.search('(?<=abc)def', 'abcdef')
        m.group(0)
        m = re.search('(?<=^select ).*? from ', sqlstm)
        columns = m.group(0).replace(' from ', '')
        self.log.info ("existing columns selected: {}".format(columns))
        countSQL = sqlstm.replace(columns, ' ' + countString + ' ')
        self.log.info ("created count query as: {}".format(countSQL))

        
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Start get count query: Current Time =", current_time)
        
        cntProperties=ConnProperties.copy()
        cntProperties["partitionColumn"]="Date"
        CountSQLQuery="( " + countSQL + " ) tb"
        self.log.info(CountSQLQuery)
        CountSQLDF = self.hiveContext.read.jdbc(DBProperties["DBURL"], CountSQLQuery,properties=cntProperties).toPandas()
        self.log.info("Total count as: {}".format(CountSQLDF['myCount'][0]))
        return CountSQLDF['myCount'][0]

    
    
    def getFirstRowDF(self,DBProperties, ConnProperties, firstHeadStr, firstTailStr ):
        self.log.info("Getting first row for setup schema \( This function can get sample data from source for analyzing \)......")
        self.log.info("Start function teradataOps.getFirstRowDF\(self,DBProperties, ConnProperties, firstHeadStr, firstTailStr\)........")
        
        sqlstm = DBProperties["sqlstm"]
        sqlstm = sqlstm.strip().lower()
        self.log.info (sqlstm)
        import re
        m = re.search('(?<=^select ).*? from ', sqlstm)
        self.log.info(m.group(0))
        columns = m.group(0).replace(' from ', '')
        self.log.info (columns)
        countSQL = sqlstm.replace(columns, ' '+ firstHeadStr +' '+ columns)
        countSQL = countSQL + ' '+ firstTailStr +' '
        self.log.info (countSQL)
        self.log.info (sqlstm)        
        
        
        from datetime import datetime
        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")
        self.log.info("Current Time =", current_time)
        #CountSQLQuery="(select top 5 * from  " + DBProperties["sourceTB"] + " " + DBProperties["myFilter"] + " ) tb"
        CountSQLQuery="( " + countSQL + " ) tb"
        CountSQLDF = self.hiveContext.read.jdbc(DBProperties["DBURL"], CountSQLQuery,properties=ConnProperties)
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
        CountSQLDF = self.hiveContext.read.jdbc(DBProperties["DBURL"], CountSQLQuery,properties=ConnProperties)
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
        CountSQLDF = self.hiveContext.read.jdbc(DBProperties["DBURL"], CountSQLQuery,properties=ConnProperties)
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

    
    def tableSpecStringToGenericSQL(self,DFSchema, DBProperties):
        
        sqlstm = DBProperties["sqlstm"]
        sqlstm = sqlstm.strip().lower()
        self.log.info (sqlstm)
        import re
        m = re.search('(?<=^select ).*? from ', sqlstm)
        self.log.info(m.group(0))
        columns = m.group(0).replace(' from ', '')
        self.log.info (columns)
        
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


#            if (myString[0:11] == 'DecimalType'):
#                myCol = '  coalesce('+ myItem[0]+ ', 0) as ' + myItem[0] + ' '
#            elif (myItem[1] == 'StringType'):
#                myCol = '  coalesce('+ myItem[0]+ ', \'\') as ' + myItem[0]  + ' '
#            elif (myItem[1] == 'DateType'):         
#                myCol = "  case when ("+ myItem[0] +" <= date '1970-01-01' ) then cast ('1970-01-01' as date format 'YYYY-MM-DD') else "+ myItem[0] +" end  as "+ myItem[0] +" "
#            elif (myItem[1] == 'TimestampType'):
#                myCol = "  case when ("+ myItem[0] +" <= TIMESTAMP '1969-12-31 17:00:00' ) then cast ('1969-12-31 17:00:00' as Timestamp format 'YYYY-MM-DDBHH:MI:SS') else "+ myItem[0] +" end  as "+ myItem[0] +"  "

#            else:
            myCol = "  "+ myItem[0]+ " as " + myItem[0]  + " "

            col.append(myCol)
        myString =""
        for colString in col:
            myString = myString + ", " + colString

        #myString = myString[1:] + " from " + teraTB
        #myString = "select " + myString + " " + myFilter
        
        myString = sqlstm.replace(columns, myString[1:])

        return myString   
    
    
        
    def tableSpecStringToRDBMSSQL(self,DFSchema, DBProperties):
        DBType = DBProperties["DBType"]
        sqlstm = DBProperties["sqlstm"]
        sqlstm = sqlstm.strip().lower()
        self.log.info (sqlstm)
        import re
        m = re.search('(?<=^select ).*? from ', sqlstm)
        self.log.info(m.group(0))
        columns = m.group(0).replace(' from ', '')
        self.log.info (columns)
        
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
            
            if (DBType.lower() == 'teradata'):

                if (myString[0:11] == 'DecimalType'):
                    myCol = '  coalesce('+ myItem[0]+ ', 0) as ' + myItem[0] + ' '
                elif (myItem[1] == 'StringType'):
                    myCol = '  coalesce('+ myItem[0]+ ', \'\') as ' + myItem[0]  + ' '
                elif (myItem[1] == 'DateType'):       
                    
                    myCol = "  coalesce(cast((CAST ("+ myItem[0] +" AS FORMAT 'YYYY-MM-DD')) as CHAR(10)), '')   as "+ myItem[0] +" "
                    #myCol = "  case when ("+ myItem[0] +" <= date '1970-01-01' ) then cast ('1970-01-01' as date format 'YYYY-MM-DD') else "+ myItem[0] +" end  as "+ myItem[0] +" "

                    
                elif (myItem[1] == 'TimestampType'):
                    myCol = "  coalesce(cast((CAST ("+ myItem[0] +" AS FORMAT 'YYYY-MM-DDBHH:MI:SS')) as CHAR(19)), '')   as "+ myItem[0] +" "
                    
                    #myCol = "  case when ("+ myItem[0] +" <= TIMESTAMP '1969-12-31 17:00:00' ) then cast ('1969-12-31 17:00:00' as Timestamp format 'YYYY-MM-DDBHH:MI:SS') else "+ myItem[0] +" end  as "+ myItem[0] +"  "

                else:
                    myCol = "  "+ myItem[0]+ " as " + myItem[0]  + " "
 
            elif (DBType.lower() == 'hive'):

                if (myString[0:11] == 'DecimalType'):
                    myCol = '  coalesce('+ myItem[0]+ ', 0) as ' + myItem[0] + ' '

                elif (myItem[1] == 'LongType'):
                    myCol = '  coalesce('+ myItem[0]+ ', 0) as ' + myItem[0]  + ' '
                    
                elif (myItem[1] == 'IntegerType'):
                    myCol = '  coalesce('+ myItem[0]+ ', 0) as ' + myItem[0]  + ' '
                     
                    
                elif (myItem[1] == 'StringType'):
                    myCol = '  coalesce('+ myItem[0]+ ', \'\') as ' + myItem[0]  + ' '
                elif (myItem[1] == 'DateType'):       
                    
                    myCol = "  coalesce("+ myItem[0] +" , date '1800-01-01')   as "+ myItem[0] +" "
                    #myCol = "  case when ("+ myItem[0] +" <= date '1970-01-01' ) then cast ('1970-01-01' as date format 'YYYY-MM-DD') else "+ myItem[0] +" end  as "+ myItem[0] +" "

                    
                elif (myItem[1] == 'TimestampType'):
                    myCol = "  coalesce("+ myItem[0] +" , timestamp '1800-01-01 00:00:01')   as "+ myItem[0] +" "
                    
                    #myCol = "  case when ("+ myItem[0] +" <= TIMESTAMP '1969-12-31 17:00:00' ) then cast ('1969-12-31 17:00:00' as Timestamp format 'YYYY-MM-DDBHH:MI:SS') else "+ myItem[0] +" end  as "+ myItem[0] +"  "

                else:
                    myCol = "  "+ myItem[0]+ " as " + myItem[0]  + " "
 

            elif (DBType.lower() == 'backup'):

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
            else:
                myCol = "  "+ myItem[0]+ " as " + myItem[0]  + " "
            col.append(myCol)
        myString =""
        for colString in col:
            myString = myString + ", " + colString

        #myString = myString[1:] + " from " + teraTB
        #myString = "select " + myString + " " + myFilter
        
        myString = sqlstm.replace(columns, myString[1:])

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
        
    def dateSpliteRDBMStoHiveLoading(self, DBProperties,ConnProperties, SplitProperties,HiveOpsProperties ):    
        keyCol = SplitProperties["keyCol"]
        dayInterval = SplitProperties["dayInterval"]
        endDateStr = SplitProperties["endDateStr"]
        startDateStr = SplitProperties  ["startDateStr"]
        logTB = SplitProperties["logTB"]
        partition = SplitProperties["partition"]



        myDBProperties=DBProperties.copy()    
        sqlstm = DBProperties["sqlstm"].lower()
        import re
        m = re.search('(?<= where ).*$', sqlstm)
        hasWhere = "Yes"
        if (m == None):
            condition = " where 1 = 1 "
            sqlstm=sqlstm+" "+condition
            condition
        else:
            self.log.info(m.group(0))
            condition = " where " + m.group(0)
        replaceString = condition
        self.log.info ("======== replaceString-------- {}".format(replaceString))
        self.log.info ("======== condition-------- {}".format(condition))
        self.log.info ("======== sqlstm-------- {}".format(sqlstm))


    #### The following is the Recursive loading    
        from datetime import datetime,timedelta,date



        format_str = '%Y-%m-%d'
        endDate = datetime.strptime(endDateStr, format_str).date()
        startDate = datetime.strptime(startDateStr, format_str).date()
        self.log.info (endDate)
        self.log.info (startDate)

        conditionList = []
        endDay=endDate
        startDay=endDate


        while (endDay >= (startDate )):

            addCondition=condition+  " and "+keyCol+ " < date '" + str(endDay) + "' and " + keyCol + ">= date '" + str(endDay-timedelta(days=dayInterval)) + "' "
            startDay=endDay
            endDay=endDay-timedelta(days=dayInterval)

            self.log.info (addCondition)
            conditionList.append(addCondition)



        for myCondition in conditionList:
            mySqlstm = sqlstm
            mySqlstm = mySqlstm.replace(replaceString, myCondition)

            self.log.info (mySqlstm)
            myDBProperties["sqlstm"]=mySqlstm
            self.log.info(myDBProperties)

            myCount=self.getCount(myDBProperties,ConnProperties, " count (*) as myCount ")
            now = datetime.now()
            current_time = now.strftime("%Y-%m-%d %H:%M:%S")
            myTime = current_time
            myTargetDB = HiveOpsProperties["targetHiveDB"]
            mySourceDB = DBProperties["sourceTB"]
            myInsertCondition = myCondition
            myInsertCondition = myInsertCondition.replace("'", "")
            myRecord = "INSERT INTO TABLE " + logTB +" VALUES ( '" + myTargetDB + "' ,  '" + mySourceDB + "' ,  '" + myInsertCondition + "' ,  "  + str(myCount) +  ", '" +str(myTime)+ "' )"
            self.log.info (myRecord)
            if myCount == 0:
                self.log.info("================ There is no row to insert ================")
                self.hiveContext.sql(myRecord)


            else:
                myRDBMSDF=self.getRDBMStoDF(myDBProperties,ConnProperties)
                from pyspark.sql import functions as F
                import pyspark.sql.readwriter
                self.log.info ("============= Start inserting ..... ====================")
                if (partition == 'Yes'):
                    myRDBMSDF.withColumn("last_update_dttm", F.current_timestamp()).repartition(200).write.mode("Append").partitionBy(ConnProperties["partitionColumn"]).format("HIVE").saveAsTable(HiveOpsProperties["targetHiveDB"])
                else:
                    myRDBMSDF.withColumn("last_update_dttm", F.current_timestamp()).repartition(200).write.mode("Append").format("HIVE").saveAsTable(HiveOpsProperties["targetHiveDB"])     
                self.hiveContext.sql(myRecord)
                self.log.info ("=============" + myRecord +" ====================")
                self.log.info ("============= Insert Completed ..... ====================")
        self.log.info ("==========================================")
        self.log.info ("======== Loading completed ===============")
        self.log.info ("==========================================")

    def dateSpliteRDBMStoHiveLoadingWithLoadLogKey(self, DBProperties,ConnProperties, SplitProperties,HiveOpsProperties ):    
        DBType = DBProperties["DBType"]
        keyCol = SplitProperties["keyCol"]
        dayInterval = SplitProperties["dayInterval"]
        endDateStr = SplitProperties["endDateStr"]
        startDateStr = SplitProperties  ["startDateStr"]
        logTB = HiveOpsProperties["logTB"]
        partition = HiveOpsProperties["partition"]



        myDBProperties=DBProperties.copy()    
        sqlstm = DBProperties["sqlstm"].lower()
        import re
        m = re.search('(?<= where ).*$', sqlstm)
        hasWhere = "Yes"
        if (m == None):
            condition = " where 1 = 1 "
            sqlstm=sqlstm+" "+condition
            condition
        else:
            self.log.info(m.group(0))
            condition = " where " + m.group(0)
        replaceString = condition
        self.log.info ("======== replaceString-------- {}".format(replaceString))
        self.log.info ("======== condition-------- {}".format(condition))
        self.log.info ("======== sqlstm-------- {}".format(sqlstm))


    #### The following is the Recursive loading    
        from datetime import datetime,timedelta,date



        format_str = '%Y-%m-%d'
        endDate = datetime.strptime(endDateStr, format_str).date()
        startDate = datetime.strptime(startDateStr, format_str).date()
        self.log.info (endDate)
        self.log.info (startDate)

        conditionList = []
        endDay=endDate
        startDay=endDate

        if (DBType.lower() == 'teradata'):
            while (endDay >= (startDate )):

                addCondition=condition+  " and "+keyCol+ " < date '" + str(endDay) + "' and " + keyCol + ">= date '" + str(endDay-timedelta(days=dayInterval)) + "' "
                startDay=endDay
                endDay=endDay-timedelta(days=dayInterval)

                self.log.info (addCondition)
                conditionList.append(addCondition)
        else:
            self.log.info ("===============================================================================")
            self.log.info ("============   DB type is not supported: " + str(DBType) + "   ================")
            self.log.info ("===============================================================================")
            return 

        myLoadLogKey = self.hpOps.getLoadLogKey()
        for myCondition in conditionList:
            mySqlstm = sqlstm
            mySqlstm = mySqlstm.replace(replaceString, myCondition)

            self.log.info (mySqlstm)
            myDBProperties["sqlstm"]=mySqlstm
            self.log.info(myDBProperties)

            myCount=self.getCount(myDBProperties,ConnProperties, " count (*) as myCount ")
            now = datetime.now()
            current_time = now.strftime("%Y-%m-%d %H:%M:%S")
            myStartTime = current_time
            myTargetDB = HiveOpsProperties["targetHiveDB"]
            mySourceDB = DBProperties["sourceTB"]
            myInsertCondition = myCondition
            myInsertCondition = myInsertCondition.replace("'", "")
            
            myEndTime = current_time
            noRecord = "INSERT INTO TABLE " + logTB +" VALUES ( '" + myTargetDB + "' ,  '" + mySourceDB + "' ,  '" + myInsertCondition + "' ,  "  + str(myCount) +  " , '" +str(myStartTime)+ "' ,  '" + str(myEndTime) + "' ,  "  + str(myLoadLogKey) +  "  )"    


            if myCount == 0:
                self.log.info("================ There is no row to insert ================")
                self.log.info(noRecord)
                self.hiveContext.sql(noRecord)


            else:
                myRDBMSDF=self.getRDBMStoDF(myDBProperties,ConnProperties)
                from pyspark.sql import functions as F
                import pyspark.sql.readwriter
                self.log.info ("============= Start inserting ..... ====================")
                if (partition == 'Yes'):
                    myRDBMSDF.withColumn(HiveOpsProperties["loadLogKey"], F.lit(myLoadLogKey)).withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp()).repartition(200).write.mode("Append").partitionBy(HiveOpsProperties["partitionCol"]).format("HIVE").saveAsTable(HiveOpsProperties["targetHiveDB"])
                else:
                    myRDBMSDF.withColumn(HiveOpsProperties["loadLogKey"], F.lit(myLoadLogKey)).withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp()).repartition(200).write.mode("Append").format("HIVE").saveAsTable(HiveOpsProperties["targetHiveDB"])     
                
                
                
                now = datetime.now()
                current_time = now.strftime("%Y-%m-%d %H:%M:%S")                
                myEndTime = current_time
                myRecord = "INSERT INTO TABLE " + logTB +" VALUES ( '" + myTargetDB + "' ,  '" + mySourceDB + "' ,  '" + myInsertCondition + "' ,  "  + str(myCount) +  " , '" +str(myStartTime)+ "' ,  '" + str(myEndTime) + "' ,  "  + str(myLoadLogKey) +  "  )"    
                self.log.info (myRecord)
                self.hiveContext.sql(myRecord)
                self.log.info ("=============" + myRecord +" ====================")
                self.log.info ("============= Insert Completed ..... ====================")
        self.log.info ("==========================================")
        self.log.info ("======== Loading completed ===============")
        self.log.info ("==========================================")
 


    def dateSpliteHiveToRDBMSLoadingWithLoadLogKey(self,  DBProperties,ConnProperties, SplitProperties,HiveOpsProperties ):    
        DBType = DBProperties["DBType"]
        keyCol = SplitProperties["keyCol"]
        dayInterval = SplitProperties["dayInterval"]
        endDateStr = SplitProperties["endDateStr"]
        startDateStr = SplitProperties  ["startDateStr"]
        logTB = HiveOpsProperties["logTB"]
        # partition = HiveOpsProperties["partition"]
        yarnQ=HiveOpsProperties["yarnQueue"]
        

        
        dpasswd=ConnProperties["TDCHpass"]
        user=ConnProperties["user"]
        mapNum=ConnProperties["numPartitions"]
        batchSize=ConnProperties["batchSize"]
        
        self.log.info("DBType: {}".format(DBType))
        self.log.info("keyCol: {}".format(keyCol))
        self.log.info("dayInterval: {}".format(dayInterval))
        self.log.info("endDateStr: {}".format(endDateStr))
        self.log.info("startDateStr: {}".format(startDateStr))
        self.log.info("logTB: {}".format(logTB))
        #self.log.info("partition: {}".format(partition))



        myDBProperties=HiveOpsProperties.copy()    
        sqlstm=HiveOpsProperties["sqlstm"].lower()
        import re
        m = re.search('(?<= where ).*$', sqlstm)
        hasWhere = "Yes"
        if (m == None):
            condition = " where 1 = 1 "
            sqlstm=sqlstm+" "+condition
            condition
        else:
            self.log.info(m.group(0))
            condition = " where " + m.group(0)
        replaceString = condition
        self.log.info ("======== replaceString-------- {}".format(replaceString))
        self.log.info ("======== condition-------- {}".format(condition))
        self.log.info ("======== sqlstm-------- {}".format(sqlstm))


    #### The following is the Recursive loading    
        from datetime import datetime,timedelta,date



        format_str = '%Y-%m-%d'
        endDate = datetime.strptime(endDateStr, format_str).date()
        startDate = datetime.strptime(startDateStr, format_str).date()
        self.log.info (endDate)
        self.log.info (startDate)

        conditionList = []
        endDay=endDate
        startDay=endDate

        if (DBType.lower() == 'teradata'):
            while (endDay >= (startDate )):

                addCondition=condition+  " and "+keyCol+ " < date '" + str(endDay) + "' and " + keyCol + ">= date '" + str(endDay-timedelta(days=dayInterval)) + "' "
                startDay=endDay
                endDay=endDay-timedelta(days=dayInterval)

                self.log.info (addCondition)
                conditionList.append(addCondition)
        else:
            self.log.info ("===============================================================================")
            self.log.info ("============   DB type is not supported: " + str(DBType) + "   ================")
            self.log.info ("===============================================================================")
            return 

        ####
        myLoadLogKey = self.hpOps.getLoadLogKey()
        for myCondition in conditionList:
            mySqlstm = sqlstm
            mySqlstm = mySqlstm.replace(replaceString, myCondition)

            self.log.info (mySqlstm)
            myDBProperties["sqlstm"]=mySqlstm
            self.log.info(myDBProperties)
            
            ###
            SparkDF=self.hiveContext.sql(myDBProperties["sqlstm"])

            
            myCount=SparkDF.count()
            self.log.info("Loading count: {}".format(myCount))
            now = datetime.now()
            current_time = now.strftime("%Y-%m-%d %H:%M:%S")
            myStartTime = current_time
            myTrueSourceDB = HiveOpsProperties["SourceSchemaHive"]+"."+HiveOpsProperties["SourceDataHive"]
                                                         
            mySourceDB = HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"]
                                                         
            myTargetDB = DBProperties["targetDB"]

            myInsertCondition = myCondition
            myInsertCondition = myInsertCondition.replace("'", "")

            
            myEndTime = current_time
            noRecord = "INSERT INTO TABLE " + logTB +" VALUES ( '" + myTargetDB + "' ,  '" + myTrueSourceDB + "' ,  '" + myInsertCondition + "' ,  "  + str(myCount) +  " , '" +str(myStartTime)+ "' ,  '" + str(myEndTime) + "' ,  "  + str(myLoadLogKey) +  "  )"    
            self.log.info(noRecord)

            if myCount == 0:
                self.log.info("================ There is no row to insert ================")
                self.log.info(noRecord)
                ### 
                self.hiveContext.sql(noRecord)


            else:

                from pyspark.sql import functions as F
                import pyspark.sql.readwriter
                self.log.info ("============= Start Truncate Staging table {}..... ====================".format(HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"]))
                ### 
                self.hiveContext.sql("TRUNCATE TABLE "+  HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"])
                self.log.info ("TRUNCATE TABLE "+  HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"])
                
                self.log.info ("============= Start inserting Staging table {}..... ====================".format(HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"]))
                SparkDF.withColumn(HiveOpsProperties["loadLogKey"], F.lit(myLoadLogKey)).withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp()).repartition(200).write.mode("Append").format("HIVE").saveAsTable(HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"])     

                self.log.info ("============= Start writing to target {}..... ====================".format(myTargetDB))                

                import os
                import os
                stream = os.popen("echo hadoop jar /hdpapps/common/scripts/fdp/jar/teradata-connector-1.5.4.jar com.teradata.connector.common.tool.ConnectorExportTool -Dmapreduce.job.queuename="+yarnQ+" -libjars /home/c109510/workStation/Spark_Home/conf_backup,/usr/hdp/2.6.4.0-91/hive/lib/antlr-runtime-3.4.jar,/usr/hdp/2.6.4.0-91/hive/lib/commons-dbcp-1.4.jar,/usr/hdp/2.6.4.0-91/hive/lib/commons-pool-1.5.4.jar,/usr/hdp/2.6.4.0-91/hive/lib/datanucleus-api-jdo-4.2.1.jar,/usr/hdp/2.6.4.0-91/hive/lib/datanucleus-core-4.1.6.jar,/usr/hdp/2.6.4.0-91/hive/lib/datanucleus-rdbms-4.1.7.jar,/usr/hdp/2.6.4.0-91/hive/lib/hive-cli.jar,/usr/hdp/2.6.4.0-91/hive/lib/hive-exec.jar,/usr/hdp/2.6.4.0-91/hive/lib/hive-jdbc.jar,/usr/hdp/2.6.4.0-91/hive/lib/hive-metastore.jar,/usr/hdp/2.6.4.0-91/hive/lib/jdo-api-3.0.1.jar,/usr/hdp/2.6.4.0-91/hive/lib/libfb303-0.9.3.jar,/usr/hdp/2.6.4.0-91/hive/lib/libthrift-0.9.3.jar,/usr/hdp/current/hive-webhcat/share/hcatalog/hive-hcatalog-core.jar \-url jdbc:teradata://prdedw1/database=SR_AO -username "+user+" -password "+dpasswd+" -jobtype hive -fileformat orc -sourcedatabase "+HiveOpsProperties['StgSchemaHive']+" -sourcetable "+HiveOpsProperties['StgTableHive']+" -nummappers "+mapNum+" -targettable  "+myTargetDB+" -method batch.insert -batchsize "+batchSize+" -separator '\u0001' ")
                output = stream.read()
                self.log.info(output)                    
                    
                stream = os.popen("hadoop jar /hdpapps/common/scripts/fdp/jar/teradata-connector-1.5.4.jar com.teradata.connector.common.tool.ConnectorExportTool -Dmapreduce.job.queuename="+yarnQ+" -libjars /home/c109510/workStation/Spark_Home/conf_backup,/usr/hdp/2.6.4.0-91/hive/lib/antlr-runtime-3.4.jar,/usr/hdp/2.6.4.0-91/hive/lib/commons-dbcp-1.4.jar,/usr/hdp/2.6.4.0-91/hive/lib/commons-pool-1.5.4.jar,/usr/hdp/2.6.4.0-91/hive/lib/datanucleus-api-jdo-4.2.1.jar,/usr/hdp/2.6.4.0-91/hive/lib/datanucleus-core-4.1.6.jar,/usr/hdp/2.6.4.0-91/hive/lib/datanucleus-rdbms-4.1.7.jar,/usr/hdp/2.6.4.0-91/hive/lib/hive-cli.jar,/usr/hdp/2.6.4.0-91/hive/lib/hive-exec.jar,/usr/hdp/2.6.4.0-91/hive/lib/hive-jdbc.jar,/usr/hdp/2.6.4.0-91/hive/lib/hive-metastore.jar,/usr/hdp/2.6.4.0-91/hive/lib/jdo-api-3.0.1.jar,/usr/hdp/2.6.4.0-91/hive/lib/libfb303-0.9.3.jar,/usr/hdp/2.6.4.0-91/hive/lib/libthrift-0.9.3.jar,/usr/hdp/current/hive-webhcat/share/hcatalog/hive-hcatalog-core.jar \-url jdbc:teradata://prdedw1/database=SR_AO -username "+user+" -password "+dpasswd+" -jobtype hive -fileformat orc -sourcedatabase "+HiveOpsProperties['StgSchemaHive']+" -sourcetable "+HiveOpsProperties['StgTableHive']+" -nummappers "+mapNum+" -targettable  "+myTargetDB+" -method batch.insert -batchsize "+batchSize+" -separator '\u0001' ")
                
                
                
                
                output = stream.read()
                self.log.info(output)

                


         
                
                now = datetime.now()
                current_time = now.strftime("%Y-%m-%d %H:%M:%S")                
                myEndTime = current_time
                myRecord = "INSERT INTO TABLE " + logTB +" VALUES ( '" + myTargetDB + "' ,  '" + mySourceDB + "' ,  '" + myInsertCondition + "' ,  "  + str(myCount) +  " , '" +str(myStartTime)+ "' ,  '" + str(myEndTime) + "' ,  "  + str(myLoadLogKey) +  "  )"    
                self.log.info ("============= Insert log: " + logTB +" ====================")
                self.log.info (myRecord)
                #### 
                self.hiveContext.sql(myRecord)
                self.log.info ("============= Insert Completed ..... ====================")
        self.log.info ("==========================================")
        self.log.info ("======== Loading completed ===============")
        self.log.info ("==========================================")
        
        


# In[ ]:


if __name__ == "__main__":
    from pysparkUtil import pysparkOps
    from helperUtil import helperOps
    dbOps=rdbmsOps()
    pyOps=pysparkOps()
    hpOps = helperOps()


# In[ ]:


### Test the hive sql creation function


# In[ ]:





# In[ ]:



if __name__ == "__main__":
    cntfill_dt=dbOps.hiveContext.sql("select * from fdp_PUBLISH.T_fdp_RCA_METRICS where fill_dt < date '1970-01-01' limit 100")
    cntfill_dt.self.log.infoSchema()


# In[ ]:


if __name__ == "__main__":
    DFSchemaString = dbOps.getTableSpecStringFromDF(cntfill_dt)
    self.log.info (DFSchemaString)


# In[ ]:


if __name__ == "__main__":
    DBProperties={"DBType":"hive",
                 "sqlstm": "select * from fdp_publish.T_fdp_RCA_METRICS  where evnt_dt >= '1969-12-30' and evnt_dt < '2020-04-05'   "
                }


# In[ ]:



if __name__ == "__main__":
    sqlstm=dbOps.tableSpecStringToRDBMSSQL(DFSchemaString, DBProperties)


# In[ ]:


if __name__ == "__main__":
    sqlstm


# In[ ]:





# In[ ]:


### One time Load first - for the RDBMSToHive
### OK to run any time


# In[ ]:


### One time Load first - for the RDBMSToHive
if __name__ == "__main__":
    from pysparkUtil import pysparkOps
    from helperUtil import helperOps
    dbOps=rdbmsOps()
    pyOps=pysparkOps()
    hpOps = helperOps()

    DBProperties={
                "sourceTB":'DWU_EDW.V_MBR_ACCT_DENORM',
                "DBType":"teradata",
                "DBURL":"jdbc:teradata://prdedw1.caremarkrx.net/DATABASE=SR_AO,TMODE=TERA",
                "sqlstm":"SELECT ADDR_CNTY_NM, REC_ADD_TS, BNFT_PLAN_RESET_DT, SBSCR_ACCT_ID, MBR_BRTH_DT  from DWU_EDW.V_MBR_ACCT_DENORM   where QL_BNFCY_ID  in (  '905162892',   '820583923',   '389519828',   '490066014',   '952508080',   '269054347',   '338170206',   '561117442'  )      ",  
                "insertCondition":" where QL_BNFCY_ID  in (  '905162892',   '820583923',   '389519828',   '490066014',   '952508080',   '269054347',   '338170206',   '561117442' "
                }

    ConnProperties={"driver": "com.teradata.jdbc.TeraDriver",
            "user": "#######",
            "useSSL":"false",
            "password": hpOps.decrypt("#####################"),
            "numPartitions": "1",
            "partitionColumn": "Date",
            "lowerBound": "0",
            "upperBound": "1500"
           }
    self.log.info (ConnProperties)

    HiveOpsProperties={
        "tempViewDB":"tempViewDB",
        "tempDumpDB":"fdp_sndbx.fdp_etl_temp",
        "targetHiveDB":"fdp_sndbx.yt_tmp_fdp_Test_dateStringInsert_v1",
        "TrackingCol":"last_update_dttm",
        "loadLogKey":"loadLogKey",
         'logTB' : "fdp_sndbx.tmp_fdp_teraToHive_insert_log_v1",
         'partition' : 'Yes',
        "partitionCol": "BNFT_PLAN_RESET_DT",

    }



# In[ ]:



if __name__ == "__main__":
### get total count
    count=dbOps.getCount(DBProperties,ConnProperties, " cast(count (*) as bigInt) as myCount ")
    upperCnt=count+1
    self.log.info("Count of the table: {}".format(count))
    self.log.info("upperCnt of the table: {}".format(upperCnt))
    ConnProperties["upperBound"]=str(upperCnt)
    

    ### Fix the Sql statement
    DBProperties["sqlstm"]=DBProperties["sqlstm"].upper().replace("SELECT ", "SELECT    ")
    ### get quick Dataframe for schema operation
    sparkDF = dbOps.getFirstRowDF(DBProperties,ConnProperties, ' top 5' , '' )    
    
    ### get the string for table specifications - columns
    DFSchemaString = dbOps.getTableSpecStringFromDF(sparkDF)
    self.log.info (DFSchemaString)
    
    
    
    self.log.info ("=========== what is the sql:{}".format(DBProperties["sqlstm"]))
    
    ### get table spec column dictionary from table specific string
    ############ The following is for create Table on Hive only ##############
    ########### Only need to run once #################################
    DFSchemaSpec = dbOps.getTableSpecDictFromString (DFSchemaString)
    self.log.info("==================== DFSpec:{}".format(DFSchemaSpec))
    
    
    ### The the sampleDF with clean Schema (coalesc null for char & Default in range Datetime) ready to create Hive table
    self.log.info ("=========== what is the sql:{}".format(DBProperties["sqlstm"]))
    MySQLDB=dbOps.getHiveTableDDLReadyDF(DBProperties,ConnProperties)
    self.log.info(MySQLDB.show(5))
    
    ### Convert SampleDF with Schema 
    DBSchema=dbOps.getTableSpecSchemaFromDict(DFSchemaSpec)
    MySQLDB=dbOps.hiveContext.createDataFrame( MySQLDB.rdd, DBSchema )
    (MySQLDB.self.log.infoSchema())
    (MySQLDB.show(5))    
    
    self.log.info ("=========== what is the sql:{}".format(DBProperties["sqlstm"]))
    ### get sql statement with coalesce
    sqlstm=dbOps.tableSpecStringToRDBMSSQL(DFSchemaString, DBProperties)
    #sqlstm=dbOps.tableSpecStringToGenericSQL(DFSchemaString, DBProperties)
    self.log.info ("sqlstm: {}".format(sqlstm))
    DBProperties["sqlstm"]=sqlstm          


# In[ ]:


if __name__ == "__main__":
    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)
    
    
    ### Add last_update_dttm column & Add LoadLogKey column
    from pyspark.sql import functions as F
    MySQLDB=MySQLDB.withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp()).withColumn(HiveOpsProperties["loadLogKey"], F.lit(hpOps.getLoadLogKey()))
    MySQLDB.self.log.infoSchema()
    MySQLDB.show(5)

    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)
    
    
    HiveDDL=pyOps.DataFrameToHiveDDL(MySQLDB,HiveOpsProperties["partitionCol"],HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"],HiveOpsProperties["targetHiveDB"] )

    ### Create Hive table without or without partition
    #doPartition = "Yes"
    #if (doPartition == "Yes"):
    #    HiveDDL=pyOps.DataFrameToHiveDDL(MySQLDB,HiveOpsProperties["partitionCol"],HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"],HiveOpsProperties["targetHiveDB"] )
    #    partition = 'Yes'
    #    self.log.info("Hive DDL with Partition: {}".format(HiveDDL))
    #else:
    #    HiveDDL=pyOps.DataFrameToHiveDDL(MySQLDB,"NoPartition",HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"],HiveOpsProperties["targetHiveDB"] )
    #    partition = 'No'
    #    self.log.info("Hive DDL with Partition: {}".format(HiveDDL))

    self.log.info(HiveDDL)
    needToDrop = "No"
    if (needToDrop == "Yes"):
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + HiveOpsProperties["targetHiveDB"])
    ### Drop the table if needed
    TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)


# In[ ]:


if __name__ == "__main__":

    ### Read full scale data:
    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)
    TeraSQLDB=dbOps.getRDBMStoDF(DBProperties,ConnProperties)
    self.log.info(TeraSQLDB.show(5))
    
    #### one time record to log
    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)  
    myCount=TeraSQLDB.count()
    myCount
    now = datetime.now()
    current_time = now.strftime("%Y-%m-%d %H:%M:%S")
    myTime = current_time
    myCount
    myTargetDB = HiveOpsProperties["targetHiveDB"]
    mySourceDB = DBProperties["sourceTB"]
    myInsertCondition = DBProperties["insertCondition"]
    myInsertCondition = myInsertCondition.replace("'", "")
    myLoadLogKey=hpOps.getLoadLogKey()
    myRecord = "INSERT INTO TABLE " + HiveOpsProperties["logTB"] +" VALUES ( '" + myTargetDB + "' ,  '" + mySourceDB + "' ,  '" + myInsertCondition + "' ,  "  + str(myCount) +  ", '" +str(myTime)+ "' , '" +str(myTime)+ "'  ,  "  + str(myLoadLogKey) +  " )"
    myRecord
    
    #### Actual insert to Hive
    from pyspark.sql import functions as F
    import pyspark.sql.readwriter
    if (HiveOpsProperties["partition"] == 'Yes'):
        TeraSQLDB.withColumn(HiveOpsProperties["loadLogKey"], F.lit(myLoadLogKey)).withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp()).repartition(200).write.mode("Append").partitionBy(HiveOpsProperties["partitionCol"].lower()).format("HIVE").saveAsTable(HiveOpsProperties["targetHiveDB"])
    else:
        TeraSQLDB.withColumn(HiveOpsProperties["loadLogKey"], F.lit(myLoadLogKey)).withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp()).repartition(200).write.mode("Append").format("HIVE").saveAsTable(HiveOpsProperties["targetHiveDB"])


    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)  
    
    ### Insert Logging
    TargetTBDDL = dbOps.hiveContext.sql(myRecord )


# In[ ]:


####### Done - One time loading from Teradata to Hive ##############


# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:


### Split By Date and load in batch - RDBMS to Hive
### OK To run


# In[ ]:


### Split By Date and load in batch - RDBMS to Hive

if __name__ == "__main__":
    from pysparkUtil import pysparkOps
    from helperUtil import helperOps
    dbOps=rdbmsOps()
    pyOps=pysparkOps()
    hpOps = helperOps()

    DBProperties={
                "sourceTB":'DWU_EDW.V_MBR_ACCT_DENORM',
                "DBType":"teradata",
                "DBURL":"jdbc:teradata://prdedw1.caremarkrx.net/DATABASE=SR_AO,TMODE=TERA",
                "sqlstm":"SELECT ADDR_CNTY_NM, REC_ADD_TS, BNFT_PLAN_RESET_DT, SBSCR_ACCT_ID, MBR_BRTH_DT  from DWU_EDW.V_MBR_ACCT_DENORM   where QL_BNFCY_ID  in (  '905162892',   '820583923',   '389519828',   '490066014',   '952508080',   '269054347',   '338170206',   '561117442'  )      ",  
                "insertCondition":" where QL_BNFCY_ID  in (  '905162892',   '820583923',   '389519828',   '490066014',   '952508080',   '269054347',   '338170206',   '561117442' "
                }

    ConnProperties={"driver": "com.teradata.jdbc.TeraDriver",
            "user": "#######",
            "useSSL":"false",
            "password": hpOps.decrypt("#####################"),
            "numPartitions": "1",
            "partitionColumn": "Date",
            "lowerBound": "0",
            "upperBound": "1500"
           }
    self.log.info (ConnProperties)

    HiveOpsProperties={
        "tempViewDB":"tempViewDB",
        "tempDumpDB":"fdp_sndbx.fdp_etl_temp",
        "targetHiveDB":"fdp_sndbx.yt_tmp_fdp_Test_dateStringInsert_v1",
        "TrackingCol":"last_update_dttm",
        "loadLogKey":"loadLogKey",
         'logTB' : "fdp_sndbx.tmp_fdp_teraToHive_insert_log_v1",
         'partition' : 'Yes',
        "partitionCol": "BNFT_PLAN_RESET_DT",

    }

    
    SplitProperties = {
            'keyCol' : 'MBR_BRTH_DT',
            'dayInterval' : 500,
            'endDateStr' : '1998-09-01',
            'startDateStr' : '1992-03-01'  ,

        
    }


    


# In[ ]:



if __name__ == "__main__":
### get total count
    count=dbOps.getCount(DBProperties,ConnProperties, " cast(count (*) as bigInt) as myCount ")
    upperCnt=count+1
    self.log.info("Count of the table: {}".format(count))
    self.log.info("upperCnt of the table: {}".format(upperCnt))
    ConnProperties["upperBound"]=str(upperCnt)
    

    ### Fix the Sql statement
    DBProperties["sqlstm"]=DBProperties["sqlstm"].upper().replace("SELECT ", "SELECT    ")
    ### get quick Dataframe for schema operation
    sparkDF = dbOps.getFirstRowDF(DBProperties,ConnProperties, ' top 5' , '' )    
    
    ### get the string for table specifications - columns
    DFSchemaString = dbOps.getTableSpecStringFromDF(sparkDF)
    self.log.info (DFSchemaString)
    
    
    
    self.log.info ("=========== what is the sql:{}".format(DBProperties["sqlstm"]))
    
    ### get table spec column dictionary from table specific string
    ############ The following is for create Table on Hive only ##############
    ########### Only need to run once #################################
    DFSchemaSpec = dbOps.getTableSpecDictFromString (DFSchemaString)
    self.log.info("==================== DFSpec:{}".format(DFSchemaSpec))
    
    
    ### The the sampleDF with clean Schema (coalesc null for char & Default in range Datetime) ready to create Hive table
    self.log.info ("=========== what is the sql:{}".format(DBProperties["sqlstm"]))
    MySQLDB=dbOps.getHiveTableDDLReadyDF(DBProperties,ConnProperties)
    self.log.info(MySQLDB.show(5))
    
    ### Convert SampleDF with Schema 
    DBSchema=dbOps.getTableSpecSchemaFromDict(DFSchemaSpec)
    MySQLDB=dbOps.hiveContext.createDataFrame( MySQLDB.rdd, DBSchema )
    (MySQLDB.self.log.infoSchema())
    (MySQLDB.show(5))    
    
    self.log.info ("=========== what is the sql:{}".format(DBProperties["sqlstm"]))
    ### get sql statement with coalesce
    sqlstm=dbOps.tableSpecStringToRDBMSSQL(DFSchemaString, DBProperties)
    #sqlstm=dbOps.tableSpecStringToGenericSQL(DFSchemaString, DBProperties)
    self.log.info ("sqlstm: {}".format(sqlstm))
    DBProperties["sqlstm"]=sqlstm          


# In[ ]:


if __name__ == "__main__":
    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)
    
    
    ### Add last_update_dttm column & Add LoadLogKey column
    from pyspark.sql import functions as F
    MySQLDB=MySQLDB.withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp()).withColumn(HiveOpsProperties["loadLogKey"], F.lit(hpOps.getLoadLogKey()))
    MySQLDB.self.log.infoSchema()
    MySQLDB.show(5)

    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)
    
    
    

    ### Create Hive table without or without partition
    doPartition = "Yes"
    if (doPartition == "Yes"):
        HiveDDL=pyOps.DataFrameToHiveDDL(MySQLDB,HiveOpsProperties["partitionCol"],HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"],HiveOpsProperties["targetHiveDB"] )
        partition = 'Yes'
        self.log.info("Hive DDL with Partition: {}".format(HiveDDL))
    else:
        HiveDDL=pyOps.DataFrameToHiveDDL(MySQLDB,"NoPartition",HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"],HiveOpsProperties["targetHiveDB"] )
        partition = 'No'
        self.log.info("Hive DDL with Partition: {}".format(HiveDDL))

    self.log.info(HiveDDL)
    # Do not need to recreate the table
    needToDrop = "No"
    if (needToDrop == "Yes"):
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + HiveOpsProperties["targetHiveDB"])
    ### Drop the table if needed
    TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)


# In[ ]:


if __name__ == "__main__":

    dbOps.dateSpliteRDBMStoHiveLoadingWithLoadLogKey(DBProperties,ConnProperties, SplitProperties,HiveOpsProperties )    


# In[ ]:





# In[ ]:


#### Done of split by date and load in batch #######


# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:


#### TDCH Push from Hive to Teradata in batch => split by date
### TDCH push from Hive to Teradata one full load => not in package but there is code example using !hadoop 
### To test run need to check if the target table is in use
### Delete all on the testing table before running it 
### need to create loging table if not:

'''CREATE TABLE  fdp_sndbx.tmp_fdp_hiveToTera_insert_log_v1 (
   table_name  string, 
   source_table  string, 
   insert_condition  string, 
   insert_row_count  bigint, 
   insert_start_dttm  timestamp, 
   insert_complete_dttm  timestamp, 
   loadlogkey  bigint) 
    stored as orc '''
    
### -- delete  sr_ao.tmp_l_fdp_cms_echi_v2 all    


# In[ ]:


### Run once The following is the recursive pushing to TCDH
if __name__ == "__main__":
    ### HiveOpsProperties has the source data
    HiveOpsProperties={
        "tempViewDB":"tempViewDB_v1",
        "tempDumpDB":"fdp_sndbx.tmp_fdp_etl_deleteme_v1",
        "SourceSchemaHive" : 'odst_rpl',
        "SourceDataHive" : 'l_fdp_cms_echi',
        "StgSchemaHive" : 'fdp_sndbx',
        "StgTableHive" : 'stg_l_fdp_cms_echi_v2',
        "TrackingCol":"last_update_dttm",
        "loadLogKey":"loadLogKey",
         'logTB' : "fdp_sndbx.tmp_fdp_hiveToTera_insert_log_v1",
        "yarnQueue":"fdp",
        "sqlstm": "select * from odst_rpl.l_fdp_cms_echi where segment_day < date '2020-04-15' and segment_day>= date '2020-04-08' " 
    }

    ### Set up the split parameters

    SplitProperties = {
            'keyCol' : 'segment_day',
            'dayInterval' : 2,
            'endDateStr' : '2020-04-15',
            'startDateStr' : '2020-04-08'   
    }

    ### DBProperties has the target data
    DBProperties={"targetDB":"sr_ao.yt_test_tmp_l_fdp_cms_echi_v2",
                "myFilter":"   ",
                "DBURL":"jdbc:teradata://prdedw1.caremarkrx.net/DATABASE=SR_AO,TMODE=TERA",
                 "sqlstm": "select * from sr_ao.yt_test_tmp_l_fdp_cms_echi_v2 " ,
                 "DBType":"teradata",
                 }

    ConnProperties={"driver": "com.teradata.jdbc.TeraDriver",
            "user": "#######",
            "useSSL":"false",
            "password": hpOps.decrypt("#####################"),
            "TDCHpass":hpOps.decrypt('################='),
            "numPartitions": "50",
            "partitionColumn": "Date",
            "lowerBound": "0",
            "upperBound": "1500",
            "batchSize":"1000"
           }
    self.log.info (ConnProperties)

    ### Setup parameters 

    targetTB= DBProperties["targetDB"]
    SourceTB =  HiveOpsProperties["SourceSchemaHive"] + '.'+HiveOpsProperties["SourceDataHive"]
    StgTB = HiveOpsProperties["StgSchemaHive"] + '.' + HiveOpsProperties["StgTableHive"]

    sqlstm=HiveOpsProperties["sqlstm"]
    self.log.info("SourceTB: {}".format(SourceTB))
    self.log.info("targetTB: {}".format(targetTB))
    self.log.info("StgTB: {}".format(StgTB))
    self.log.info("sqlstm: {}".format(sqlstm))


# In[ ]:


if __name__ == "__main__":
    SparkDF=pyOps.hiveContext.sql(sqlstm + " limit 100")
    from pyspark.sql import functions as F
    SparkDF=SparkDF.withColumn(HiveOpsProperties["loadLogKey"], F.lit(long(12345))).withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp())
    SparkDF.self.log.infoSchema()
    SparkDF.show(5)

    CreateCols = pyOps.DataFrameToColumeString(SparkDF,HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"])
    self.log.info("Column List String: {} ".format(CreateCols))

    SparkDF.count()

    import re
    hiveCreateCols = CreateCols
    columns = hiveCreateCols.replace('string', 'VARCHAR(500)').replace('`', '').replace('-','_')
    columns 

    ### Create staging table once 
    mode = 'overwrite'
    if (mode == 'overwrite'):
        self.log.info ('Mode overwrite -> Drop the the table: {}'.format(StgTB))
        HiveOps = pyOps.hiveContext.sql("drop table IF EXISTS "+ StgTB)

    self.log.info ("Creating table: {} .....".format(StgTB))
    TargetTBDDL = pyOps.hiveContext.sql("CREATE  TABLE IF NOT EXISTS " + StgTB + " " + columns + "             stored as orc ")        
    verifyDF = pyOps.hiveContext.sql('select * from '+ StgTB)
    verifyDF.count()

    ### Generate the DDL for Teradata
    TeraCreateDDL = "CREATE MULTISET TABLE " + targetTB + ",     NO BEFORE JOURNAL,     NO AFTER JOURNAL,     CHECKSUM = DEFAULT     " + columns + "     NO PRIMARY INDEX;"
    self.log.info("TeraCreateDDL: \n{}".format(TeraCreateDDL))



# In[ ]:


if __name__ == "__main__":
    os.environ['HADOOP_HOME'] ="/usr/hdp/2.6.4.0-91/hadoop/"
    os.environ['HIVE_HOME'] ="/hdpapps/common/config/fdp/hive"
    os.environ['HCAT_HOME'] ="/usr/hdp/current/hive-webhcat/share/hcatalog/"
    os.environ['LIB_JARS'] ="/hdpapps/common/config/fdp/hive/conf,/hdpapps/common/config/fdp/hive/lib/antlr-runtime-3.4.jar,/hdpapps/common/config/fdp/hive/lib/commons-dbcp-1.4.jar,/hdpapps/common/config/fdp/hive/lib/commons-pool-1.5.4.jar,/hdpapps/common/config/fdp/hive/lib/datanucleus-api-jdo-4.2.1.jar,/hdpapps/common/config/fdp/hive/lib/datanucleus-core-4.1.6.jar,/hdpapps/common/config/fdp/hive/lib/datanucleus-rdbms-4.1.7.jar,/hdpapps/common/config/fdp/hive/lib/hive-cli.jar,/hdpapps/common/config/fdp/hive/lib/hive-exec.jar,/hdpapps/common/config/fdp/hive/lib/hive-jdbc.jar,/hdpapps/common/config/fdp/hive/lib/hive-metastore.jar,/hdpapps/common/config/fdp/hive/lib/jdo-api-3.0.1.jar,/hdpapps/common/config/fdp/hive/lib/libfb303-0.9.3.jar,/hdpapps/common/config/fdp/hive/lib/libthrift-0.9.3.jar,/usr/hdp/current/hive-webhcat/share/hcatalog//hive-hcatalog-core.jar"
    os.environ['HADOOP_CLASSPATH'] ="/hdpapps/common/config/fdp/hive/conf:/hdpapps/common/config/fdp/hive/lib/antlr-runtime-3.4.jar:/hdpapps/common/config/fdp/hive/lib/commons-dbcp-1.4.jar:/hdpapps/common/config/fdp/hive/lib/commons-pool-1.5.4.jar:/hdpapps/common/config/fdp/hive/lib/datanucleus-api-jdo-4.2.1.jar:/hdpapps/common/config/fdp/hive/lib/datanucleus-core-4.1.6.jar:/hdpapps/common/config/fdp/hive/lib/datanucleus-rdbms-4.1.7.jar:/hdpapps/common/config/fdp/hive/lib/hive-cli.jar:/hdpapps/common/config/fdp/hive/lib/hive-exec.jar:/hdpapps/common/config/fdp/hive/lib/hive-jdbc.jar:/hdpapps/common/config/fdp/hive/lib/hive-metastore.jar:/hdpapps/common/config/fdp/hive/lib/jdo-api-3.0.1.jar:/hdpapps/common/config/fdp/hive/lib/libfb303-0.9.3.jar:/hdpapps/common/config/fdp/hive/lib/libthrift-0.9.3.jar:/usr/hdp/current/hive-webhcat/share/hcatalog//hive-hcatalog-core.jar"

    
    
    
    dbOps.dateSpliteHiveToRDBMSLoadingWithLoadLogKey( DBProperties,ConnProperties, SplitProperties,HiveOpsProperties)
    
    


# In[ ]:


#### Done of split by date and load in batch - From Hive to Teradata #######


# In[ ]:





# In[ ]:





# In[ ]:


#### TDCH Push from Hive to Teradata = One Time run
### To test run need to check if the target table is in use
### Delete all on the testing Target table before running it 
### need to create loging table if not:
### Ok to run 

'''CREATE TABLE  fdp_sndbx.tmp_fdp_hiveToTera_insert_log_v1 (
   table_name  string, 
   source_table  string, 
   insert_condition  string, 
   insert_row_count  bigint, 
   insert_start_dttm  timestamp, 
   insert_complete_dttm  timestamp, 
   loadlogkey  bigint) 
    stored as orc '''
    
    


# In[ ]:


### Run once The following TDCH push - one time
if __name__ == "__main__":
    ### HiveOpsProperties has the source data
    HiveOpsProperties={
        "tempViewDB":"tempViewDB_v1",
        "tempDumpDB":"fdp_sndbx.tmp_fdp_etl_deleteme_v1",
        "SourceSchemaHive" : 'odst_rpl',
        "SourceDataHive" : 'l_fdp_cms_echi',
        "StgSchemaHive" : 'fdp_sndbx',
        "StgTableHive" : 'stg_l_fdp_cms_echi_v2',
        "TrackingCol":"last_update_dttm",
        "loadLogKey":"loadLogKey",
         'logTB' : "fdp_sndbx.tmp_fdp_hiveToTera_insert_log_v1",
        "yarnQueue":"fdp",
        "sqlstm": "select * from odst_rpl.l_fdp_cms_echi where segment_day < date '2020-04-08' and segment_day>= date '2020-04-05' ",  
        "insertCondition":"where segment_day < date '2020-04-08' and segment_day>= date '2020-04-05'",
    }


    ### DBProperties has the target data
    DBProperties={"targetDB":"sr_ao.yt_test_tmp_l_fdp_cms_echi_v2",
                "myFilter":"   ",
                "DBURL":"jdbc:teradata://prdedw1.caremarkrx.net/DATABASE=SR_AO,TMODE=TERA",
                 "sqlstm": "select * from sr_ao.yt_test_tmp_l_fdp_cms_echi_v2 " ,
                 "DBType":"teradata",
                 }

    ConnProperties={"driver": "com.teradata.jdbc.TeraDriver",
            "user": "#######",
            "useSSL":"false",
            "password": hpOps.decrypt("#####################"),
            "TDCHpass":hpOps.decrypt('##################w=='),
            "numPartitions": "50",
            "partitionColumn": "Date",
            "lowerBound": "0",
            "upperBound": "1500",
            "batchSize":"1000"
           }
    self.log.info (ConnProperties)

    ### Setup parameters 

    targetTB= DBProperties["targetDB"]
    SourceTB =  HiveOpsProperties["SourceSchemaHive"] + '.'+HiveOpsProperties["SourceDataHive"]
    StgTB = HiveOpsProperties["StgSchemaHive"] + '.' + HiveOpsProperties["StgTableHive"]

    sqlstm=HiveOpsProperties["sqlstm"]
    self.log.info("SourceTB: {}".format(SourceTB))
    self.log.info("targetTB: {}".format(targetTB))
    self.log.info("StgTB: {}".format(StgTB))
    self.log.info("sqlstm: {}".format(sqlstm))


# In[ ]:


if __name__ == "__main__":
    SparkDF=pyOps.hiveContext.sql(sqlstm + " limit 100")
    from pyspark.sql import functions as F
    SparkDF=SparkDF.withColumn(HiveOpsProperties["loadLogKey"], F.lit(long(12345))).withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp())
    SparkDF.self.log.infoSchema()
    SparkDF.show(5)

    CreateCols = pyOps.DataFrameToColumeString(SparkDF,HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"])
    self.log.info("Column List String: {} ".format(CreateCols))

    SparkDF.count()

    import re
    hiveCreateCols = CreateCols
    columns = hiveCreateCols.replace('string', 'VARCHAR(500)').replace('`', '').replace('-','_')
    columns 

    ### Create staging table once 
    mode = 'overwrite'
    if (mode == 'overwrite'):
        self.log.info ('Mode overwrite -> Drop the the table: {}'.format(StgTB))
        HiveOps = pyOps.hiveContext.sql("drop table IF EXISTS "+ StgTB)

    self.log.info ("Creating table: {} .....".format(StgTB))
    TargetTBDDL = pyOps.hiveContext.sql("CREATE  TABLE IF NOT EXISTS " + StgTB + " " + columns + "             stored as orc ")        
    verifyDF = pyOps.hiveContext.sql('select * from '+ StgTB)
    verifyDF.count()

    ### Generate the DDL for Teradata
    TeraCreateDDL = "CREATE MULTISET TABLE " + targetTB + ",     NO BEFORE JOURNAL,     NO AFTER JOURNAL,     CHECKSUM = DEFAULT     " + columns + "     NO PRIMARY INDEX;"
    self.log.info("TeraCreateDDL: \n{}".format(TeraCreateDDL))


# In[ ]:


if __name__ == "__main__":
    os.environ['HADOOP_HOME'] ="/usr/hdp/2.6.4.0-91/hadoop/"
    os.environ['HIVE_HOME'] ="/hdpapps/common/config/fdp/hive"
    os.environ['HCAT_HOME'] ="/usr/hdp/current/hive-webhcat/share/hcatalog/"
    os.environ['LIB_JARS'] ="/hdpapps/common/config/fdp/hive/conf,/hdpapps/common/config/fdp/hive/lib/antlr-runtime-3.4.jar,/hdpapps/common/config/fdp/hive/lib/commons-dbcp-1.4.jar,/hdpapps/common/config/fdp/hive/lib/commons-pool-1.5.4.jar,/hdpapps/common/config/fdp/hive/lib/datanucleus-api-jdo-4.2.1.jar,/hdpapps/common/config/fdp/hive/lib/datanucleus-core-4.1.6.jar,/hdpapps/common/config/fdp/hive/lib/datanucleus-rdbms-4.1.7.jar,/hdpapps/common/config/fdp/hive/lib/hive-cli.jar,/hdpapps/common/config/fdp/hive/lib/hive-exec.jar,/hdpapps/common/config/fdp/hive/lib/hive-jdbc.jar,/hdpapps/common/config/fdp/hive/lib/hive-metastore.jar,/hdpapps/common/config/fdp/hive/lib/jdo-api-3.0.1.jar,/hdpapps/common/config/fdp/hive/lib/libfb303-0.9.3.jar,/hdpapps/common/config/fdp/hive/lib/libthrift-0.9.3.jar,/usr/hdp/current/hive-webhcat/share/hcatalog//hive-hcatalog-core.jar"
    os.environ['HADOOP_CLASSPATH'] ="/hdpapps/common/config/fdp/hive/conf:/hdpapps/common/config/fdp/hive/lib/antlr-runtime-3.4.jar:/hdpapps/common/config/fdp/hive/lib/commons-dbcp-1.4.jar:/hdpapps/common/config/fdp/hive/lib/commons-pool-1.5.4.jar:/hdpapps/common/config/fdp/hive/lib/datanucleus-api-jdo-4.2.1.jar:/hdpapps/common/config/fdp/hive/lib/datanucleus-core-4.1.6.jar:/hdpapps/common/config/fdp/hive/lib/datanucleus-rdbms-4.1.7.jar:/hdpapps/common/config/fdp/hive/lib/hive-cli.jar:/hdpapps/common/config/fdp/hive/lib/hive-exec.jar:/hdpapps/common/config/fdp/hive/lib/hive-jdbc.jar:/hdpapps/common/config/fdp/hive/lib/hive-metastore.jar:/hdpapps/common/config/fdp/hive/lib/jdo-api-3.0.1.jar:/hdpapps/common/config/fdp/hive/lib/libfb303-0.9.3.jar:/hdpapps/common/config/fdp/hive/lib/libthrift-0.9.3.jar:/usr/hdp/current/hive-webhcat/share/hcatalog//hive-hcatalog-core.jar"

    


# In[ ]:


if __name__ == "__main__":

    ###
    SparkDF=dbOps.hiveContext.sql(HiveOpsProperties["sqlstm"])


    myCount=SparkDF.count()
    self.log.info("Loading count: {}".format(myCount))
    now = datetime.now()
    current_time = now.strftime("%Y-%m-%d %H:%M:%S")
    myStartTime = current_time
    myTrueSourceDB = HiveOpsProperties["SourceSchemaHive"]+"."+HiveOpsProperties["SourceDataHive"]
    
    
    mySourceDB = HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"]
    
    
    myTargetDB = DBProperties["targetDB"]
    myInsertCondition = HiveOpsProperties["insertCondition"]
    myInsertCondition = myInsertCondition.replace("'", "")



    from pyspark.sql import functions as F
    import pyspark.sql.readwriter

    self.log.info ("============= Start Insert To Staging table table {}..... ====================".format(HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"]))
    #### 
    ### No Staging 
    self.log.info ("TRUNCATE TABLE "+  HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"])    
    dbOps.hiveContext.sql("TRUNCATE TABLE "+  HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"])
  
 
    SparkDF.withColumn(HiveOpsProperties["loadLogKey"], F.lit(myLoadLogKey)).withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp()).repartition(200).write.mode("Append").format("HIVE").saveAsTable(HiveOpsProperties["StgSchemaHive"]+"."+HiveOpsProperties["StgTableHive"])     

    logTB = HiveOpsProperties["logTB"]
    yarnQ=HiveOpsProperties["yarnQueue"]
    dpasswd=ConnProperties["TDCHpass"]
    user=ConnProperties["user"]
    mapNum=ConnProperties["numPartitions"]
    batchSize=ConnProperties["batchSize"]


# In[ ]:


if __name__ == "__main__":
    myTargetDB
    testCnt=dbOps.hiveContext.sql("select count (*) from "+ mySourceDB).toPandas()
    self.log.info(testCnt.head())


# In[ ]:


if __name__ == "__main__":

    get_ipython().system('echo "hadoop jar /hdpapps/common/scripts/fdp/jar/teradata-connector-1.5.4.jar com.teradata.connector.common.tool.ConnectorExportTool     -Dmapreduce.job.queuename={yarnQ}     -libjars /home/c109510/workStation/Spark_Home/conf_backup,    /usr/hdp/2.6.4.0-91/hive/lib/antlr-runtime-3.4.jar,    /usr/hdp/2.6.4.0-91/hive/lib/commons-dbcp-1.4.jar,    /usr/hdp/2.6.4.0-91/hive/lib/commons-pool-1.5.4.jar,    /usr/hdp/2.6.4.0-91/hive/lib/datanucleus-api-jdo-4.2.1.jar,    /usr/hdp/2.6.4.0-91/hive/lib/datanucleus-core-4.1.6.jar,    /usr/hdp/2.6.4.0-91/hive/lib/datanucleus-rdbms-4.1.7.jar,    /usr/hdp/2.6.4.0-91/hive/lib/hive-cli.jar,    /usr/hdp/2.6.4.0-91/hive/lib/hive-exec.jar,    /usr/hdp/2.6.4.0-91/hive/lib/hive-jdbc.jar,    /usr/hdp/2.6.4.0-91/hive/lib/hive-metastore.jar,    /usr/hdp/2.6.4.0-91/hive/lib/jdo-api-3.0.1.jar,    /usr/hdp/2.6.4.0-91/hive/lib/libfb303-0.9.3.jar,    /usr/hdp/2.6.4.0-91/hive/lib/libthrift-0.9.3.jar,    /usr/hdp/current/hive-webhcat/share/hcatalog/hive-hcatalog-core.jar \\-url jdbc:teradata://prdedw1/database=SR_AO     -username {user}     -password {dpasswd}     -jobtype hive     -fileformat orc     -sourcedatabase {HiveOpsProperties[\'StgSchemaHive\']}     -sourcetable {HiveOpsProperties[\'StgTableHive\']}     -nummappers {mapNum}     -targettable  {myTargetDB}     -method batch.insert     -batchsize {batchSize}     -separator \'\\u0001\' "')


# In[ ]:


# To run this, need to
# 1 - Move code to all the way left
# disable If Statement
if __name__ == "__main__":
    pass
'''    !hadoop jar /hdpapps/common/scripts/fdp/jar/teradata-connector-1.5.4.jar com.teradata.connector.common.tool.ConnectorExportTool     -Dmapreduce.job.queuename={yarnQ}     -libjars /home/c109510/workStation/Spark_Home/conf_backup,    /usr/hdp/2.6.4.0-91/hive/lib/antlr-runtime-3.4.jar,    /usr/hdp/2.6.4.0-91/hive/lib/commons-dbcp-1.4.jar,    /usr/hdp/2.6.4.0-91/hive/lib/commons-pool-1.5.4.jar,    /usr/hdp/2.6.4.0-91/hive/lib/datanucleus-api-jdo-4.2.1.jar,    /usr/hdp/2.6.4.0-91/hive/lib/datanucleus-core-4.1.6.jar,    /usr/hdp/2.6.4.0-91/hive/lib/datanucleus-rdbms-4.1.7.jar,    /usr/hdp/2.6.4.0-91/hive/lib/hive-cli.jar,    /usr/hdp/2.6.4.0-91/hive/lib/hive-exec.jar,    /usr/hdp/2.6.4.0-91/hive/lib/hive-jdbc.jar,    /usr/hdp/2.6.4.0-91/hive/lib/hive-metastore.jar,    /usr/hdp/2.6.4.0-91/hive/lib/jdo-api-3.0.1.jar,    /usr/hdp/2.6.4.0-91/hive/lib/libfb303-0.9.3.jar,    /usr/hdp/2.6.4.0-91/hive/lib/libthrift-0.9.3.jar,    /usr/hdp/current/hive-webhcat/share/hcatalog/hive-hcatalog-core.jar \-url jdbc:teradata://prdedw1/database=SR_AO     -username {user}     -password {dpasswd}     -jobtype hive     -fileformat orc     -sourcedatabase {HiveOpsProperties['StgSchemaHive']}     -sourcetable {HiveOpsProperties['StgTableHive']}     -nummappers {mapNum}     -targettable  {myTargetDB}     -method batch.insert     -batchsize {batchSize}     -separator '\u0001' '''


# In[ ]:





# In[ ]:


if __name__ == "__main__":
    now = datetime.now()
    current_time = now.strftime("%Y-%m-%d %H:%M:%S")                
    myEndTime = current_time
    myRecord = "INSERT INTO TABLE " + logTB +" VALUES ( '" + myTargetDB + "' ,  '" + mySourceDB + "' ,  '" + myInsertCondition + "' ,  "  + str(myCount) +  " , '" +str(myStartTime)+ "' ,  '" + str(myEndTime) + "' ,  "  + str(myLoadLogKey) +  "  )"    
    self.log.info ("============= Insert log: " + logTB +" ====================")
    self.log.info (myRecord)
    #### 
    dbOps.hiveContext.sql(myRecord)
    self.log.info ("============= Insert Completed ..... ====================")


# In[ ]:


#### Done One time from Hive to Tera Data #######


# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:


### Scalling test on RDBMS to Hive => no need to run


# In[ ]:


### Split By Date and load in batch - RDBMS to Hive


# In[ ]:


### Split By Date and load in batch - RDBMS to Hive

if __name__ == "__main__":
    from pysparkUtil import pysparkOps
    from helperUtil import helperOps
    dbOps=rdbmsOps()
    pyOps=pysparkOps()
    hpOps = helperOps()
    
    DBProperties={#"sourceTB":'DWU_EDW.V_PHMCY_CLM',
                  "sourceTB":'DWU_EDW.V_FRMLY_NDC_DTL_HIST',
                "DBType":"teradata",
                "DBURL":"jdbc:teradata://prdedw1.caremarkrx.net/DATABASE=SR_AO,TMODE=TERA",
                #"sqlstm":"select FRMLY_PROD_GID, FRMLY_DRUG_TIER_NBR_CD, DRUG_PROD_GID, DRUG_ID, FRMLY_BUILD_TYP_CD, FRMLY_CD, FRMLY_EFF_DT from DWU_EDW.V_FRMLY_NDC_DTL_HIST where FRMLY_EFF_DT > Date '2020-01-01'"
                "sqlstm":"select * from DWU_EDW.V_FRMLY_NDC_DTL_HIST where FRMLY_EFF_DT >= Date '2020-03-01' and  FRMLY_EFF_DT < Date '2020-06-01' "
                # "sqlstm": "select    coalesce(FRMLY_PROD_GID, 0) as FRMLY_PROD_GID ,   coalesce(FRMLY_DRUG_TIER_NBR_CD, '') as FRMLY_DRUG_TIER_NBR_CD ,   coalesce(DRUG_PROD_GID, 0) as DRUG_PROD_GID ,   coalesce(DRUG_ID, '') as DRUG_ID ,   coalesce(FRMLY_BUILD_TYP_CD, '') as FRMLY_BUILD_TYP_CD ,   coalesce(FRMLY_CD, '') as FRMLY_CD ,   case when (FRMLY_EFF_DT <= date '1970-01-01' ) then cast ('1970-01-01' as date format 'YYYY-MM-DD') else FRMLY_EFF_DT end  as FRMLY_EFF_DT  from dwu_edw.v_frmly_ndc_dtl_hist where frmly_eff_dt > date '2020-01-01'"  
                # "sqlstm": "select LVL1_ACCT_GID, LVL3_ACCT_GID, MBR_ACCT_GID, CLM_EVNT_GID, DRUG_PROD_GID, PHMCY_PTY_GID PRIOR_ATHZN_GID, CLM_NBR, CLM_SEQ_NBR, CLM_STUS_CD, DAY_SPLY_QTY, FILL_DT, EVNT_DT, EVNT_TM, CLNT_BILL_AMT, NEW_REFIL_CD, RX_NBR, NCPDP_RJCT1_CD, NCPDP_RJCT2_CD, NCPDP_RJCT3_CD, NCPDP_RJCT4_CD, NCPDP_RJCT5_CD, MAINT_CHOICE_CD, PGM_90_DAY_CD, MBR_PRIOR_ATHZN_RSN_CD, MAINT_CHOICE_ALWD_CNT, MAINT_CHOICE_VLNTRY_PLAN_CD, MAINT_CHOICE_ELIG_CNT, BGN_MEDD_PHSE_CD, END_MEDD_PHSE_CD, GRC_PRD_IND, TF_TYP_CD, TF_RSN_CD, MEDD_TRNS_FILL_CD, ADJD_LICS_LVL_CD, MBR_TROOP_AMT, MBR_ACMLT_INITL_CVRG_AMT, MBR_GAP_BASIC_PAID_AMT, MBR_CATRC_BASIC_AMT, MBR_NTWRK_SLCTN_AMT, MBR_BRND_PROD_SLCTN_DIFF_AMT, MBR_PROD_SLCTN_NFORM_AMT, MBR_BRND_NFORM_PROD_SLCTN_AMT, IA_INDVL_DEDTBL_AMT, INDVL_DEDTBL_AMT, ADJD_FRMLY_DRUG_TIER_CD, FRMLY_ID, MBR_LCTN_CD, PHMCY_NTWRK_ID, CLM_MEDIA_TYP_CD, PRFR_PHMCY_NTWRK_IND, PRIOR_ATHZN_TYP_CD, QL_FRMLY_GRC_PRD_IND, PRSCBR_PTY_GID, MBR_BRTH_DT, SRC_CD, HIC_NBR, DLVRY_SYSTM_CD, DSPNS_UNT_QTY, CMS_CNTRCT_ID, CMS_PLAN_ID, MBR_AGE_FILLD, GRS_CLM_AMT, LICS_LVL_CD, CLM_TYP_CD, MEDD_CLM_IND, COB_CD, CMPND_IND, MBR_PRIOR_ATHZN_NBR, CLM_COUNTER, DX_CD, MBR_APPLD_DEDTBL_AMT, MBR_FLAT_COPAY_AMT, MBR_COINS_AMT, MBR_TOT_COST_AMT from DWU_EDW.V_PHMCY_CLM    where FILL_DT <= Date '2020-05-18' and FILL_DT > Date '2020-03-01'   "
                 }

    ConnProperties={"driver": "com.teradata.jdbc.TeraDriver",
            "user": "#######",
            "useSSL":"false",
            "password": hpOps.decrypt("#####################"),
            "numPartitions": "1",
            "partitionColumn": "FRMLY_EFF_DT",
            "lowerBound": "0",
            "upperBound": "1500"
           }
    self.log.info (ConnProperties)
    
    HiveOpsProperties={
        "tempViewDB":"tempViewDB",
        "tempDumpDB":"fdp_sndbx.fdp_etl_temp",
        "targetHiveDB":"fdp_sndbx.yt_tmp_fdp_V_FRMLY_NDC_DTL_HIST_v2",
        #"targetHiveDB":"fdp_sndbx.tmp_fdp_rca_V_PHMCY_CLM_v3"
        "TrackingCol":"last_update_dttm",
        "loadLogKey":"loadLogKey",
        'logTB' : "fdp_sndbx.tmp_fdp_teraToHive_insert_log_v1",
        'partition' : 'Yes',
        "partitionCol": "FRMLY_EFF_DT",

    }
    
    SplitProperties = {
            'keyCol' : 'FRMLY_EFF_DT',
            'dayInterval' : 1,
            'endDateStr' : '2020-06-01',
            'startDateStr' : '2020-03-01'  ,

                    "user": "############",
            "useSSL":"false",
            "password": hpOps.decrypt("Hd###############="),
    }
    
    

    


# In[ ]:



if __name__ == "__main__":
### get total count
    count=dbOps.getCount(DBProperties,ConnProperties, " cast(count (*) as bigInt) as myCount ")
    upperCnt=count+1
    self.log.info("Count of the table: {}".format(count))
    self.log.info("upperCnt of the table: {}".format(upperCnt))
    ConnProperties["upperBound"]=str(upperCnt)
    

    ### Fix the Sql statement
    DBProperties["sqlstm"]=DBProperties["sqlstm"].upper().replace("SELECT ", "SELECT    ")
    ### get quick Dataframe for schema operation
    sparkDF = dbOps.getFirstRowDF(DBProperties,ConnProperties, ' top 5' , '' )    
    
    ### get the string for table specifications - columns
    DFSchemaString = dbOps.getTableSpecStringFromDF(sparkDF)
    self.log.info (DFSchemaString)
    
    
    
    self.log.info ("=========== what is the sql:{}".format(DBProperties["sqlstm"]))
    
    ### get table spec column dictionary from table specific string
    ############ The following is for create Table on Hive only ##############
    ########### Only need to run once #################################
    DFSchemaSpec = dbOps.getTableSpecDictFromString (DFSchemaString)
    self.log.info("==================== DFSpec:{}".format(DFSchemaSpec))
    
    
    ### The the sampleDF with clean Schema (coalesc null for char & Default in range Datetime) ready to create Hive table
    self.log.info ("=========== what is the sql:{}".format(DBProperties["sqlstm"]))
    MySQLDB=dbOps.getHiveTableDDLReadyDF(DBProperties,ConnProperties)
    self.log.info(MySQLDB.show(5))
    
    ### Convert SampleDF with Schema 
    DBSchema=dbOps.getTableSpecSchemaFromDict(DFSchemaSpec)
    MySQLDB=dbOps.hiveContext.createDataFrame( MySQLDB.rdd, DBSchema )
    (MySQLDB.self.log.infoSchema())
    (MySQLDB.show(5))    
    
    self.log.info ("=========== what is the sql:{}".format(DBProperties["sqlstm"]))
    ### get sql statement with coalesce
    sqlstm=dbOps.tableSpecStringToRDBMSSQL(DFSchemaString, DBProperties)
    #sqlstm=dbOps.tableSpecStringToGenericSQL(DFSchemaString, DBProperties)
    self.log.info ("sqlstm: {}".format(sqlstm))
    DBProperties["sqlstm"]=sqlstm          


# In[ ]:


if __name__ == "__main__":
    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)
    
    
    ### Add last_update_dttm column & Add LoadLogKey column
    from pyspark.sql import functions as F
    MySQLDB=MySQLDB.withColumn(HiveOpsProperties["TrackingCol"], F.current_timestamp()).withColumn(HiveOpsProperties["loadLogKey"], F.lit(hpOps.getLoadLogKey()))
    MySQLDB.self.log.infoSchema()
    MySQLDB.show(5)

    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)
    
    
    

    ### Create Hive table without or without partition
    doPartition = "Yes"
    if (doPartition == "Yes"):
        HiveDDL=pyOps.DataFrameToHiveDDL(MySQLDB,HiveOpsProperties["partitionCol"],HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"],HiveOpsProperties["targetHiveDB"] )
        partition = 'Yes'
        self.log.info("Hive DDL with Partition: {}".format(HiveDDL))
    else:
        HiveDDL=pyOps.DataFrameToHiveDDL(MySQLDB,"NoPartition",HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"],HiveOpsProperties["targetHiveDB"] )
        partition = 'No'
        self.log.info("Hive DDL with Partition: {}".format(HiveDDL))

    self.log.info(HiveDDL)
    needToDrop = "Yes"
    if (needToDrop == "Yes"):
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + HiveOpsProperties["targetHiveDB"])
    ### Drop the table if needed
    TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)


# In[ ]:


if __name__ == "__main__":

    dbOps.dateSpliteRDBMStoHiveLoadingWithLoadLogKey(DBProperties,ConnProperties, SplitProperties,HiveOpsProperties )    


# In[ ]:


#### Done of split by date and load in batch #######


# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:


###### The following for reference only


# In[ ]:





# In[ ]:


if __name__ == "__main__":
### get total count
    count=dbOps.getCount(DBProperties,ConnProperties, " cast(count (*) as bigInt) as myCount ")
    upperCnt=count+1
    self.log.info("Count of the table: {}".format(count))
    self.log.info("upperCnt of the table: {}".format(upperCnt))
    ConnProperties["upperBound"]=str(upperCnt)
    



    ### get quick Dataframe for schema operation
    sparkDF = dbOps.getFirstRowDF(DBProperties,ConnProperties, ' top 5' , '' )    
    
    ### get the string for table specifications - columns
    DFSchemaString = dbOps.getTableSpecStringFromDF(sparkDF)
    self.log.info (DFSchemaString)
    
    ### get sql statement with coalesce
    sqlstm=dbOps.tableSpecStringToRDBMSSQL(DFSchemaString, DBProperties)
    #sqlstm=dbOps.tableSpecStringToGenericSQL(DFSchemaString, DBProperties)
    self.log.info ("sqlstm: {}".format(sqlstm))
    DBProperties["sqlstm"]=sqlstm
    
    ### get table spec column dictionary from table specific string
    ############ The following is for create Table on Hive only ##############
    ########### Only need to run once #################################
    DFSchemaSpec = dbOps.getTableSpecDictFromString (DFSchemaString)
    self.log.info(DFSchemaSpec)
    
    
    ### The the sampleDF with clean Schema (coalesc null for char & Default in range Datetime) ready to create Hive table
    DBProperties["sqlstm"]
    MySQLDB=dbOps.getHiveTableDDLReadyDF(DBProperties,ConnProperties)
    self.log.info(MySQLDB.show(5))
    
    ### Convert SampleDF with Schema 
    DBSchema=dbOps.getTableSpecSchemaFromDict(DFSchemaSpec)
    MySQLDB=dbOps.hiveContext.createDataFrame( MySQLDB.rdd, DBSchema )
    (MySQLDB.self.log.infoSchema())
    (MySQLDB.show(5))    
    


# In[ ]:





# In[ ]:


if __name__ == "__main__":
    from pysparkUtil import pysparkOps
    from helperUtil import helperOps
    dbOps=rdbmsOps()
    pyOps=pysparkOps()
    hpOps = helperOps()
    
    DBProperties={"sourceTB":'DWU_EDW.V_PHMCY_CLM',
                 # "sourceTB":'DWU_EDW.V_FRMLY_NDC_DTL_HIST',
                #"myFilter":"  where FRMLY_EFF_DT > Date '2020-01-01' ",
                "DBURL":"jdbc:teradata://prdedw1.caremarkrx.net/DATABASE=SR_AO,TMODE=TERA",
                #"sqlstm":"select FRMLY_PROD_GID, FRMLY_DRUG_TIER_NBR_CD, DRUG_PROD_GID, DRUG_ID, FRMLY_BUILD_TYP_CD, FRMLY_CD, FRMLY_EFF_DT from DWU_EDW.V_FRMLY_NDC_DTL_HIST where FRMLY_EFF_DT > Date '2020-01-01'"
                #"sqlstm":"select * from DWU_EDW.V_FRMLY_NDC_DTL_HIST where FRMLY_EFF_DT > Date '2020-01-01'"
                # "sqlstm": "select    coalesce(FRMLY_PROD_GID, 0) as FRMLY_PROD_GID ,   coalesce(FRMLY_DRUG_TIER_NBR_CD, '') as FRMLY_DRUG_TIER_NBR_CD ,   coalesce(DRUG_PROD_GID, 0) as DRUG_PROD_GID ,   coalesce(DRUG_ID, '') as DRUG_ID ,   coalesce(FRMLY_BUILD_TYP_CD, '') as FRMLY_BUILD_TYP_CD ,   coalesce(FRMLY_CD, '') as FRMLY_CD ,   case when (FRMLY_EFF_DT <= date '1970-01-01' ) then cast ('1970-01-01' as date format 'YYYY-MM-DD') else FRMLY_EFF_DT end  as FRMLY_EFF_DT  from dwu_edw.v_frmly_ndc_dtl_hist where frmly_eff_dt > date '2020-01-01'"  
                 "sqlstm": "select LVL1_ACCT_GID, LVL3_ACCT_GID, MBR_ACCT_GID, CLM_EVNT_GID, DRUG_PROD_GID, PHMCY_PTY_GID PRIOR_ATHZN_GID, CLM_NBR, CLM_SEQ_NBR, CLM_STUS_CD, DAY_SPLY_QTY, FILL_DT, EVNT_DT, EVNT_TM, CLNT_BILL_AMT, NEW_REFIL_CD, RX_NBR, NCPDP_RJCT1_CD, NCPDP_RJCT2_CD, NCPDP_RJCT3_CD, NCPDP_RJCT4_CD, NCPDP_RJCT5_CD, MAINT_CHOICE_CD, PGM_90_DAY_CD, MBR_PRIOR_ATHZN_RSN_CD, MAINT_CHOICE_ALWD_CNT, MAINT_CHOICE_VLNTRY_PLAN_CD, MAINT_CHOICE_ELIG_CNT, BGN_MEDD_PHSE_CD, END_MEDD_PHSE_CD, GRC_PRD_IND, TF_TYP_CD, TF_RSN_CD, MEDD_TRNS_FILL_CD, ADJD_LICS_LVL_CD, MBR_TROOP_AMT, MBR_ACMLT_INITL_CVRG_AMT, MBR_GAP_BASIC_PAID_AMT, MBR_CATRC_BASIC_AMT, MBR_NTWRK_SLCTN_AMT, MBR_BRND_PROD_SLCTN_DIFF_AMT, MBR_PROD_SLCTN_NFORM_AMT, MBR_BRND_NFORM_PROD_SLCTN_AMT, IA_INDVL_DEDTBL_AMT, INDVL_DEDTBL_AMT, ADJD_FRMLY_DRUG_TIER_CD, FRMLY_ID, MBR_LCTN_CD, PHMCY_NTWRK_ID, CLM_MEDIA_TYP_CD, PRFR_PHMCY_NTWRK_IND, PRIOR_ATHZN_TYP_CD, QL_FRMLY_GRC_PRD_IND, PRSCBR_PTY_GID, MBR_BRTH_DT, SRC_CD, HIC_NBR, DLVRY_SYSTM_CD, DSPNS_UNT_QTY, CMS_CNTRCT_ID, CMS_PLAN_ID, MBR_AGE_FILLD, GRS_CLM_AMT, LICS_LVL_CD, CLM_TYP_CD, MEDD_CLM_IND, COB_CD, CMPND_IND, MBR_PRIOR_ATHZN_NBR, CLM_COUNTER, DX_CD, MBR_APPLD_DEDTBL_AMT, MBR_FLAT_COPAY_AMT, MBR_COINS_AMT, MBR_TOT_COST_AMT from DWU_EDW.V_PHMCY_CLM    where FILL_DT <= Date '2020-05-18' and FILL_DT > Date '2020-03-01'   "
                 }

    ConnProperties={"driver": "com.teradata.jdbc.TeraDriver",
            "user": "#######",
            "useSSL":"false",
            "password": hpOps.decrypt("#####################"),
            "numPartitions": "1",
            "partitionColumn": "FILL_DT",
            "lowerBound": "0",
            "upperBound": "1500"
           }
    self.log.info (ConnProperties)
    
    HiveOpsProperties={
        "tempViewDB":"tempViewDB",
        "tempDumpDB":"fdp_sndbx.fdp_etl_temp",
        #"targetHiveDB":"fdp_sndbx.yt_tmp_fdp_V_FRMLY_NDC_DTL_HIST_v1"
        "targetHiveDB":"fdp_sndbx.tmp_fdp_rca_V_PHMCY_CLM_v3"

    }
    
    
    ### get total count
    count=dbOps.getCount(DBProperties,ConnProperties, " cast(count (*) as bigInt) as myCount ")
    upperCnt=count+1
    self.log.info("Count of the table: {}".format(count))
    self.log.info("upperCnt of the table: {}".format(upperCnt))
    ConnProperties["upperBound"]=str(upperCnt)
    
    
    #firstHeadStr = ' top 5 '
    #firstTailStr = ' limit 5 '
    
    
    #sqlstm = DBProperties["sqlstm"]
    #sqlstm = sqlstm.strip().lower()
    #self.log.info (sqlstm)
    #import re
    #m = re.search('(?<=^select ).*? from ', sqlstm)
    #self.log.info(m.group(0))
    #columns = m.group(0).replace(' from ', '')
    #self.log.info (columns)
    
    
    
    #countSQL = sqlstm.replace(columns, ' '+ firstHeadStr +' '+ columns)
    #countSQL = countSQL + ' '+ firstTailStr +' '
    #self.log.info (countSQL)
    #self.log.info (sqlstm)
    
    


    ### get quick Dataframe for schema operation
    sparkDF = dbOps.getFirstRowDF(DBProperties,ConnProperties, ' top 5' , '' )    
    
    ### get the string for table specifications - columns
    DFSchemaString = dbOps.getTableSpecStringFromDF(sparkDF)
    self.log.info (DFSchemaString)
    
    ### get sql statement with coalesce
    sqlstm=dbOps.tableSpecStringToRDBMSSQL(DFSchemaString, DBProperties, 'TeraData')
    #sqlstm=dbOps.tableSpecStringToGenericSQL(DFSchemaString, DBProperties)
    self.log.info ("sqlstm: {}".format(sqlstm))
    DBProperties["sqlstm"]=sqlstm
    
    ### get table spec column dictionary from table specific string
    DFSchemaSpec = dbOps.getTableSpecDictFromString (DFSchemaString)
    self.log.info(DFSchemaSpec)
    
    
    ### The the sampleDF with clean Schema (coalesc null for char & Default in range Datetime) ready to create Hive table
    DBProperties["sqlstm"]
    MySQLDB=dbOps.getHiveTableDDLReadyDF(DBProperties,ConnProperties)
    self.log.info(MySQLDB.show(5))
    
    ### Convert SampleDF with Schema 
    DBSchema=dbOps.getTableSpecSchemaFromDict(DFSchemaSpec)
    MySQLDB=dbOps.hiveContext.createDataFrame( MySQLDB.rdd, DBSchema )
    (MySQLDB.self.log.infoSchema())
    (MySQLDB.show(5))    
    
    
    

    
    
    


# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:


if __name__ == "__main__":
    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)
    
    from pyspark.sql import functions as F
    MySQLDB=MySQLDB.withColumn("last_update_dttm", F.current_timestamp())
    MySQLDB.self.log.infoSchema()
    MySQLDB.show(5)

    from datetime import datetime
    now = datetime.now()
    current_time = now.strftime("%H:%M:%S")
    self.log.info("Current Time =", current_time)
    
    
    

    ### Create Hive table without or without partition
    doPartition = "Yes"
    if (doPartition == "Yes"):
        HiveDDL=pyOps.DataFrameToHiveDDL(MySQLDB,ConnProperties["partitionColumn"],HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"],HiveOpsProperties["targetHiveDB"] )
        partition = 'Yes'
        self.log.info("Hive DDL with Partition: {}".format(HiveDDL))
    else:
        HiveDDL=pyOps.DataFrameToHiveDDL(MySQLDB,"NoPartition",HiveOpsProperties["tempViewDB"],HiveOpsProperties["tempDumpDB"],HiveOpsProperties["targetHiveDB"] )
        partition = 'No'
        self.log.info("Hive DDL with Partition: {}".format(HiveDDL))

    needToDrop = "No"
    if (needToDrop == "Yes"):
        ### Drop the table if needed
        TargetTBDDL = dbOps.hiveContext.sql("drop table if exists " + HiveOpsProperties["targetHiveDB"])
    ### Drop the table if needed
    TargetTBDDL = dbOps.hiveContext.sql(HiveDDL)


# In[ ]:





# In[ ]:





# In[ ]:


if __name__ == "__main__":
    
    self.log.info(DBProperties)
    self.log.info (ConnProperties)
    
    # include lower start, exclude higher end
    SplitProperties = {
            'keyCol' : 'fill_dt',
            'dayInterval' : 1,
            'endDateStr' : '2020-03-21',
            'startDateStr' : '2020-03-19'  ,
            'logTB' : "fdp_sndbx.tmp_fdp_teraToHive_insert_log",
            'partition' : 'Yes',
        
    }
    

    dbOps.dateSpliteRDBMStoHiveLoading(DBProperties,ConnProperties, SplitProperties,HiveOpsProperties )    

    
    
    
    

    
    
    


# In[ ]:




                                   


# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:


if __name__ == "__main__":
    pass

