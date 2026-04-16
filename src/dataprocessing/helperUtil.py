#!/usr/bin/env python
# coding: utf-8

# In[ ]:


'''
=============================================
#
# Script Name: helperOps
#
# Syntax: import {path_to_lib}/helperOps as hpOps
#         hpOps.{function}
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


class helperOps:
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
    keyStr=None

    
    def __init__(self):
        import os
        from pyspark import SparkContext
        from pyspark.streaming import StreamingContext   
        from pyspark.sql import HiveContext
        from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
        from keyStore import keyString
        
        self.keyStr=keyString()
        conf=fdpPySparkConfig()
        self.ops=fdpPySparkOps()
        self.ops.startOps(conf)
        self.hiveContext = self.ops.getHiveContext()
        self.sc = self.ops.getSparkContext()
        self.log = conf.getLogger()
        self.log.info("PySpark helperOps initiated ....")      
         

    def encrypt(self, privateInfo):
        #self.log.info(privateInfo)
        # Handle Special Char
        privateInfo=privateInfo.replace('–','-')
        privateInfo=privateInfo.replace(' ',' ')
        #self.log.info(privateInfo)
        from Crypto.Cipher import AES
        import base64
        import os
        #32 bytes = 256 bits
        #16 = 128 bits
        # the block size for cipher obj, can be 16 24 or 32. 16 matches 128 bit.
        BLOCK_SIZE = 16
        # the character used for padding
        # used to ensure that your value is always a multiple of BLOCK_SIZE
        PADDING = '{'
        # function to pad the functions. Lambda
        # is used for abstraction of functions.
        # basically, its a function, and you define it, followed by the param
        # followed by a colon,
        # ex = lambda x: x+5
        pad = lambda s: s + (BLOCK_SIZE - len(s) % BLOCK_SIZE) * PADDING
        # encrypt with AES, encode with base64
        EncodeAES = lambda c, s: base64.b64encode(c.encrypt(pad(s).encode("utf8", errors='replace')))
        # generate a randomized secret key with urandom
        #secret = os.urandom(BLOCK_SIZE)

        secret = self.keyStr.getSecret()
        #self.log.info 'encryption key:',secret
        # creates the cipher obj using the key
        cipher = AES.new(secret.encode("utf8"),AES.MODE_CBC , secret.encode("utf8"))
        # encodes you private info!
        encoded = EncodeAES(cipher, privateInfo)
        #self.log.info 'Encrypted string:', encoded
        return encoded.decode("utf8")
        
    def decrypt(self, encryptedString):
        from Crypto.Cipher import AES
        import base64
        import os
        PADDING = '{'.encode("utf8")
        DecodeAES = lambda c, e: c.decrypt(base64.b64decode(e)).rstrip(PADDING)
        #Key is FROM the self.log.infoout of 'secret' in encryption
        #below is the encryption.
        encryption = encryptedString

        key = self.keyStr.getSecret()
        cipher = AES.new(key.encode("utf8"),AES.MODE_CBC , key.encode("utf8"))
        
        #mode = AES.MODE_CBC
        #iv = uuid.uuid4().bytes
    
        decoded = DecodeAES(cipher, encryption.encode("utf8"))
        #self.log.info decoded      
        return decoded.decode("utf8")
    
    def getLoadLogKey(self):
        from datetime import datetime,timedelta,date
        import random
        now = datetime.now()
        rnd=(random.randint(0, 100))
        timeLong = int(now.strftime("%Y%m%d%H%M%S"))+rnd
        self.log.info(timeLong)
        self.log.info(rnd)
        return timeLong
    
    def maskString(self, privateInfo):
        myLen=len(privateInfo)
        mymaskString=self.encrypt(privateInfo)
        if (len(mymaskString) >myLen):
            #self.log.info ("long")
            mymaskString=mymaskString[:myLen]
        elif (len(mymaskString) <myLen):
            #self.log.info ("short")
            difString = int(myLen -len(mymaskString) )*'}'
            mymaskString = mymaskString+difString
        return mymaskString
    


# In[ ]:


if __name__ == "__main__":
    hpOps=helperOps()
    self.log.info(hpOps.encrypt("ABc\$561de"))
    self.log.info(hpOps.decrypt("u39Olm5NNLmGfXv7witmJw=="))


# In[ ]:


if __name__ == "__main__":
    hpOps=helperOps()
    self.log.info(hpOps.encrypt("ABc\$561de"))
    self.log.info(hpOps.decrypt("u39Olm5NNLmGfXv7witmJw=="))


# In[ ]:


if __name__ == "__main__":
    hpOps=helperOps()
    hpOps.getLoadLogKey()


# In[ ]:


if __name__ == "__main__":
    self.log.info(hpOps.maskString("        "))


# In[ ]:



### Test Function DataFrameToHiveDDL
if __name__ == "__main__":
    hpOps=helperOps()
    
    from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
    conf=fdpPySparkConfig()
    ops=fdpPySparkOps()
    ops.startOps(conf)
    hiveContext = ops.getHiveContext()
    from pandasUtil import pandasOps
    pdOps = pandasOps()
    from pysparkUtil import pysparkOps
    pyOps = pysparkOps()
    import pandas as pd
    pd.set_option('display.max_rows', 50)
    pd.set_option('display.max_columns', 500)
    pd.set_option('display.width', 10000)
    pd.set_option('max_colwidth',5000)
    
    encoded = hpOps.encrypt("Healthcare$2")
    self.log.info ("encoded value: {}".format(encoded))
    
    decoded = hpOps.decrypt("3SnU9pliMM+p3FAvBi9Hvg==")
    self.log.info ("decoded value: {}".format(decoded))
 

    encoded = hpOps.encrypt("******") # YT password 
    self.log.info ("encoded value: {}".format(encoded))
    
    decoded = hpOps.decrypt("*******")
    self.log.info ("decoded value: {}".format(decoded))
    
    
    #decoded = hpOps.decrypt("E=")
    #self.log.info ("decoded value: {}".format(decoded))


# In[ ]:


if __name__ == "__main__":
    pass
    additionColString = ', `last_modify_dttm` timestamp '
    additionCol = 'last_modify_dttm'

