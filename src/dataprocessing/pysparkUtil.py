#!/usr/bin/env python
# coding: utf-8

# In[ ]:


'''
=============================================
#
# Script Name: pysparkOps
#
# Syntax: import {path_to_lib}/pysparkOps as pyOps
#         pyOps.{function}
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


class pysparkOps:
    import os
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext    
    from pyspark.sql import HiveContext
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    
    conf=None
    ops=None
    hiveContext=None
    sc=None
    ssc=None
    log=None

    
    def __init__(self):
        import os
        from pyspark import SparkContext
        from pyspark.streaming import StreamingContext   
        from pyspark.sql import HiveContext
        from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
        
        conf=fdpPySparkConfig()
        self.ops=fdpPySparkOps()
        self.ops.startOps(conf)
        self.hiveContext = self.ops.getHiveContext()
        self.sc = self.ops.getSparkContext()
        self.log = conf.getLogger()
        self.log.info("PySpark pysparkOps initiated ....")      
         

    def DataFrameToHiveDDL(self, SparkDF, partitionCol,tempViewDB,tempHiveTB, targetFinalTB):
        colString=self.DataFrameToColumeString(SparkDF,tempViewDB,tempHiveTB).lower()
        partitionCol=partitionCol.lower()
        
        import re
        m = re.search('(?<=abc)def', 'abcdef')
        m.group(0)
        m = re.search ('(?<='+partitionCol+').*?\,' , colString)
        
        if ( m == None):
            self.log.info("Partition column: \'{}\' does not exist! Use the default partition".format(partitionCol))
            myCreate=colString.lower()
            myCreate = "CREATE  TABLE IF NOT EXISTS " + targetFinalTB + " " + myCreate +              " stored as orc "
        else:
            removeString = '`'+partitionCol+m.group(0)
            tempString = 'PARTITIONED BY (`'+partitionCol+m.group(0)
            partitionString = tempString[:-1]+ ')'
            partitionString = partitionString.lower()
            removeString=removeString.lower()
            mycolString=colString.lower()
            partitionString
            removeString
            partitionCol = partitionCol.lower()
            self.log.info ("partitionCol: {}".format(partitionCol))
            self.log.info ("removeString: {}".format(removeString))
            self.log.info ("partitionString: {}".format(partitionString))

            myCreate = "CREATE  TABLE IF NOT EXISTS " + targetFinalTB + " " + mycolString +              " " + partitionString +            " stored as orc "
            myCreate=myCreate.lower().replace(removeString, '')

        return myCreate
        
 




    def DataFrameToColumeString(self,SparkDF,tempViewDB,tempHiveTB):
        
        self.log.info ("Create Tempview in Hive....")
        SparkDF.createOrReplaceTempView(tempViewDB)
        
        self.log.info ("drop tempDB: {} ....".format(tempHiveTB))
        HiveOps = self.hiveContext.sql("drop table IF EXISTS "+ tempHiveTB)
        
        self.log.info ("Create Temp tabe")
        HiveOps = self.hiveContext.sql("create table if not exists " + tempHiveTB + " as select * from "+tempViewDB+" limit 10")
        
        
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
        #myMatch = re.search('(?<=\().*?\)', TargetString)
        myMatch = re.search('(?<=\().*?\)\n', TargetString)
        hiveCreateCols = '(' +myMatch.group(0)
        
        self.log.info ("drop tempDB: {} ....".format(tempHiveTB))
        HiveOps = self.hiveContext.sql("drop table IF EXISTS "+ tempHiveTB)
        
        self.log.info ("Create table column string: ")
        self.log.info (hiveCreateCols)
        
        return hiveCreateCols
        ###############  
    
    def maskDataFrame(self, SparkDF, tempViewDB,tempHiveTB, excludeList):
        
        exclude=True
        excludeSet={}
        
        if len(excludeList)==0:
            exclude=False 
            self.log.info ("================ there is no exclusion ============")
        else:
            excludeSet=set(excludeList)
            self.log.info ("================ there is exclusion ============")

        
        
        mySparkDF = SparkDF.take(5)
        myCols=self.DataFrameToColumeString(SparkDF, tempViewDB, tempHiveTB)
        
        self.log.info(myCols)
        import re     
        myMatch = re.search('(?<=\().*?\)\n', myCols)
        self.log.info(myMatch.group(0)[:-2])
        allCols=myMatch.group(0)[:-2]
        colList = allCols.split(",")
        myencList=[]
        for colStr in colList:
            colSpec = colStr.split("` ")
            colName=colSpec[0].replace("`","").strip()
            colType=colSpec[1]
            if (colType.lower()=='string'):
                myencList.append(colName)
        self.log.info ("================== encryption list Before exclude ============================")
        self.log.info(myencList)
        self.log.info ("===============================================================")
        encList=[]
        if exclude:
            encList = [x for x in myencList if x not in excludeSet]
        else:
            encList=myencList
        self.log.info ("================== encryption list After exclude ============================")
        self.log.info(encList)
        self.log.info ("===============================================================")        
        BeforeChangeDF=SparkDF
        for colName in encList:       
            BeforeChangeDF=BeforeChangeDF.withColumnRenamed(colName, colName+"_OriginalToBeDrop")
        BeforeChangeDF.show(5)
        
        def maskString(privateInfoStr):
            def encrypt(privateInfo):
                from Crypto.Cipher import AES
                import base64
                import random
                import os
                BLOCK_SIZE = 16
                PADDING = '{'
                pad = lambda s: s + (BLOCK_SIZE - len(s) % BLOCK_SIZE) * PADDING
                EncodeAES = lambda c, s: base64.b64encode(c.encrypt(pad(s)))
                #secret = "6138494849484556"
                secret = random.randint(10000000, 99999999)
                cipher = AES.new(secret)
                encoded = EncodeAES(cipher, privateInfo)
                return encoded
            if privateInfoStr==None:
                privateInfoStr=""
            privateInfo=privateInfoStr.encode("utf8")
            myLen=len(privateInfo)
            mymaskString=encrypt(privateInfo)
            if (len(mymaskString) >myLen):
                mymaskString=mymaskString[:myLen]
            elif (len(mymaskString) <myLen):
                difString = int(myLen -len(mymaskString) )*'}'
                mymaskString = mymaskString+difString
            return mymaskString
        from pyspark.sql.functions import udf,lit
        import pyspark.sql.types as PyType
        spark_udf = udf(maskString, PyType.StringType())
        AfterChangeDF=BeforeChangeDF
        for colName in encList: 
            AfterChangeDF=AfterChangeDF.withColumn(colName,spark_udf(colName+"_OriginalToBeDrop")).drop(colName+"_OriginalToBeDrop")
        AfterChangeDF.show()   
        return AfterChangeDF

    
    def DataFrameToHiveTBWithPartition(self, myWriteDB,myWriteTB,needToDrop, partition,tempViewDB,tempDumpDB):
        if (needToDrop == "Yes"):
            HiveDDL=self.DataFrameToHiveDDL(myWriteDB,partition,tempViewDB,tempDumpDB,myWriteTB )
            # Do not need to recreate the table
            self.log.info(HiveDDL)
            ### Drop the table if needed
            TargetTBDDL = self.hiveContext.sql("drop table if exists " + myWriteTB)
            ### Drop the table if needed
            TargetTBDDL = self.hiveContext.sql(HiveDDL)
        self.log.info ("=============================Start to write to the table ==================================")
        myWriteDB.write.mode("Append").partitionBy(partition).format("HIVE").saveAsTable(myWriteTB)

    def DataFrameToHiveTB(self, myWriteDB,myWriteTB,needToDrop,tempViewDB, tempDumpDB):
        if (needToDrop == "Yes"):
            HiveDDL=self.DataFrameToHiveDDL(myWriteDB,"NoPartition",tempViewDB,tempDumpDB,myWriteTB )
            # Do not need to recreate the table
            self.log.info(HiveDDL)
            ### Drop the table if needed
            TargetTBDDL = self.hiveContext.sql("drop table if exists " + myWriteTB)
            ### Drop the table if needed
            TargetTBDDL = self.ops.hiveContext.sql(HiveDDL)
        self.log.info ("=============================Start to write to the table ==================================")
        myWriteDB.write.mode("Append").format("HIVE").saveAsTable(myWriteTB)
    def DataFrameToHiveTBWithPartitionRepartition(self, myWriteDB,myWriteTB,needToDrop, partition,tempViewDB,tempDumpDB, repart):
        if (needToDrop == "Yes"):
            HiveDDL=self.DataFrameToHiveDDL(myWriteDB,partition,tempViewDB,tempDumpDB,myWriteTB )
            # Do not need to recreate the table
            self.log.info(HiveDDL)
            ### Drop the table if needed
            TargetTBDDL = self.hiveContext.sql("drop table if exists " + myWriteTB)
            ### Drop the table if needed
            TargetTBDDL = self.hiveContext.sql(HiveDDL)
        self.log.info ("=============================Start to write to the table ==================================")
        myWriteDB.repartition(repart).write.mode("Append").partitionBy(partition).format("HIVE").saveAsTable(myWriteTB)


# In[ ]:



### Test Function mask data
if __name__ == "__main__":
    pyOps=pysparkOps()
    
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    from helperUtil  import helperOps 
    #hpOps=helperOps()
    conf=fdpPySparkConfig()
    ops=fdpPySparkOps()
    ops.startOps(conf)
    hiveContext = ops.getHiveContext()
    from pandasUtil import pandasOps
    pdOps = pandasOps()
    import pandas as pd
    pd.set_option('display.max_rows', 50)
    pd.set_option('display.max_columns', 500)
    pd.set_option('display.width', 10000)
    pd.set_option('max_colwidth',5000)
    import pyspark.sql.functions as F  
    icm=pyOps.hiveContext.sql("select * from odst_rpl.l_fdp_icm_term_call_dtl")
    rtkCnt=icm.groupBy(F.col("routercallkeyday"),F.col("routercallkey")).agg(F.count(F.col("recoverykey")).alias("cnt")).orderBy(F.col("cnt").desc())
    pyOps.DataFrameToHiveTB(rtkCnt,"fdp_sndbx.yt_fdp_frw_icm_test_v1"    ,"Yes","tempViewDB_frwICMTest_v1","fdp_sndbx.tempDumpDB_frwICMTest_v1")


# In[ ]:


if __name__ == "__main__":
    SparkDF = hiveContext.sql("select * from fdp_sndbx.yt_fdp_grv_partition limit 10 ")
    AfterChangeDF= pyOps.maskDataFrame(SparkDF, "tempViewDB_v1", "fdp_sndbx.tmp_fdp_etl_v1", ["sub_category", "category"])


# In[ ]:


if __name__ == "__main__":
    pdAfterChange=AfterChangeDF.toPandas()
    pdAfterChange.head()


# In[ ]:


#self.log.info(pdAfterChange.head())


# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:


if __name__ == "__main__":
    SparkDF = hiveContext.sql("select * from fdp_sndbx.yt_fdp_grv_partition limit 10 ")
    #SparkDF = hiveContext.sql("show create table fdp_sndbx.tmp_t_fdp_psv_auto_doc_call_intnt_v1 ").toPandas()
    #self.log.info(SparkDF["createtab_stmt"][0])
    myCols=pyOps.DataFrameToColumeString(SparkDF, "tempViewDB_v1", "fdp_sndbx.tmp_fdp_etl_v1")


# In[ ]:


if __name__ == "__main__":
    self.log.info(myCols)
    import re     
    myMatch = re.search('(?<=\().*?\)\n', myCols)
    #SparkDF = hiveContext.sql("show create table fdp_sndbx.tmp_t_fdp_psv_auto_doc_call_intnt_v1 ").toPandas()
    #SparkDF = hiveContext.sql("show create table fdp_sndbx.tmp_fdp_rca_v_phmcy_clm ").toPandas()
    #self.log.info(SparkDF["createtab_stmt"][0])
    self.log.info(myMatch.group(0)[:-2])
    allCols=myMatch.group(0)[:-2]
    colList = allCols.split(",")
    #self.log.info(colList)
    encList=[]
    for colStr in colList:
        colSpec = colStr.split("` ")
        #self.log.info (colSpec[0]+"#"+colSpec[1])
        colName=colSpec[0].replace("`","").strip()
        colType=colSpec[1]
        #self.log.info("name: {}, type: {}".format(colName,colType))
        if (colType.lower()=='string'):
            encList.append(colName)
    self.log.info(encList[0])
    
    


# In[ ]:


if __name__ == "__main__":
    BeforeChangeDF=SparkDF
    for colName in encList:       
        BeforeChangeDF=BeforeChangeDF.withColumnRenamed(colName, colName+"_OriginalToBeDrop")
    BeforeChangeDF.show(5)


# In[ ]:


if __name__ == "__main__":
    def maskString(privateInfoStr):
        def encrypt(privateInfo):
            from Crypto.Cipher import AES
            import base64
            import os
            import random
            BLOCK_SIZE = 16
            PADDING = '{'
            pad = lambda s: s + (BLOCK_SIZE - len(s) % BLOCK_SIZE) * PADDING
            EncodeAES = lambda c, s: base64.b64encode(c.encrypt(pad(s)))
            #secret = "6138494849484556"
            secret = random.randint(10000000, 99999999)
            cipher = AES.new(secret)
            encoded = EncodeAES(cipher, privateInfo)
            return encoded
        if privateInfoStr==None:
            privateInfoStr=""
        privateInfo=privateInfoStr.encode("utf8")
        myLen=len(privateInfo)
        mymaskString=encrypt(privateInfo)
        if (len(mymaskString) >myLen):
            mymaskString=mymaskString[:myLen]
        elif (len(mymaskString) <myLen):
            difString = int(myLen -len(mymaskString) )*'}'
            mymaskString = mymaskString+difString
        return mymaskString
    from pyspark.sql.functions import udf,lit
    import pyspark.sql.types as PyType
    spark_udf = udf(maskString, PyType.StringType())
    AfterChangeDF=BeforeChangeDF
    for colName in encList: 
        AfterChangeDF=AfterChangeDF.withColumn(colName,spark_udf(colName+"_OriginalToBeDrop")).drop(colName+"_OriginalToBeDrop")
    AfterChangeDF.show()


# In[ ]:


#self.log.info(maskString(None))


# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:


if __name__ == "__main__":
    pd=AfterChangeDF.toPandas()
    self.log.info(pd)


# In[ ]:


if __name__ == "__main__":
    self.log.info(pd.head())


# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:





# In[ ]:



### Test Function DataFrameToHiveDDL
if __name__ == "__main__":
    pyOps=pysparkOps()
    
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    conf=fdpPySparkConfig()
    ops=fdpPySparkOps()
    ops.startOps(conf)
    hiveContext = ops.getHiveContext()
    from pandasUtil import pandasOps
    pdOps = pandasOps()
    import pandas as pd
    pd.set_option('display.max_rows', 50)
    pd.set_option('display.max_columns', 500)
    pd.set_option('display.width', 10000)
    pd.set_option('max_colwidth',5000)
    
    
    
    pdDF = pd.read_excel('/home/c109510/workStation/data/file/input/DQI_FRMLY_CMCTNS.xlsx',
            index_col=None,
            header=0,
            sheet_name="Sheet1"
            )
    self.log.info("Get the Data Dictionary of Pandas DF.....")
    DF_DT=pdDF.dtypes.to_dict()
    DF_DT
    myPDDF = pdOps.PandasColCleanup(pdDF)
    self.log.info(myPDDF.head())
    DBSchema = pdOps.buildHiveSchemaFromPandas(myPDDF)
    self.log.info(DBSchema)
    SparkDF = hiveContext.createDataFrame(myPDDF,DBSchema)
    self.log.info(SparkDF.show())
    
    #HiveDDLWithPartition=pyOps.DataFrameToHiveDDL(SparkDF,"Template_Type","tempViewDB","fdp_sndbx.fdp_etl_temp","fdp_sndbx.yt_temp_fdp_xls" )

    HiveDDLWithPartition=pyOps.DataFrameToHiveDDL(SparkDF,"Template_Type_1","tempViewDB","fdp_sndbx.fdp_etl_temp","fdp_sndbx.yt_temp_fdp_xls" )
    self.log.info("Hive DDL with Partition: {}".format(HiveDDLWithPartition))
    
    #hiveCreateCols = pyOps.DataFrameToColumeString(SparkDF,"tempViewDB","fdp_sndbx.fdp_etl_temp")
    #self.log.info("Column List String: {} ".format(hiveCreateCols))
    
    #self.log.info ('Mode overwrite -> Drop the the table: {}'.format("fdp_sndbx.yt_temp_fdp_xls"))
    #HiveOps = hiveContext.sql("drop table IF EXISTS "+ "fdp_sndbx.yt_temp_fdp_xls")
    
    #self.log.info ("Creating table: {} .....".format("fdp_sndbx.yt_temp_fdp_xls"))
    #TargetTBDDL = hiveContext.sql("CREATE  TABLE IF NOT EXISTS " + "fdp_sndbx.yt_temp_fdp_xls" + " " + hiveCreateCols + " \
    #        stored as orc ")
    
    


# In[ ]:



### Test Function DataFrameToColumeString
if __name__ == "__main__":
    pyOps=pysparkOps()
    
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    conf=fdpPySparkConfig()
    ops=fdpPySparkOps()
    ops.startOps(conf)
    hiveContext = ops.getHiveContext()
    from pandasUtil import pandasOps
    pdOps = pandasOps()
    import pandas as pd
    pd.set_option('display.max_rows', 50)
    pd.set_option('display.max_columns', 500)
    pd.set_option('display.width', 10000)
    pd.set_option('max_colwidth',5000)
    
    
    
    pdDF = pd.read_excel('/home/c109510/workStation/data/file/input/DQI_FRMLY_CMCTNS.xlsx',
            index_col=None,
            header=0,
            sheet_name="Sheet1"
            )
    self.log.info("Get the Data Dictionary of Pandas DF.....")
    DF_DT=pdDF.dtypes.to_dict()
    DF_DT
    myPDDF = pdOps.PandasColCleanup(pdDF)
    self.log.info(myPDDF.head())
    DBSchema = pdOps.buildHiveSchemaFromPandas(myPDDF)
    self.log.info(DBSchema)
    SparkDF = hiveContext.createDataFrame(myPDDF,DBSchema)
    self.log.info(SparkDF.show())
    
    
    hiveCreateCols = pyOps.DataFrameToColumeString(SparkDF,"tempViewDB","fdp_sndbx.fdp_etl_temp")
    self.log.info("Column List String: {} ".format(hiveCreateCols))
    
    self.log.info ('Mode overwrite -> Drop the the table: {}'.format("fdp_sndbx.yt_temp_fdp_xls"))
    HiveOps = hiveContext.sql("drop table IF EXISTS "+ "fdp_sndbx.yt_temp_fdp_xls")
    
    self.log.info ("Creating table: {} .....".format("fdp_sndbx.yt_temp_fdp_xls"))
    TargetTBDDL = hiveContext.sql("CREATE  TABLE IF NOT EXISTS " + "fdp_sndbx.yt_temp_fdp_xls" + " " + hiveCreateCols + "             stored as orc ")
    
    


# In[ ]:


if __name__ == "__main__":
    pass
    additionColString = ', `last_modify_dttm` timestamp '
    additionCol = 'last_modify_dttm'

