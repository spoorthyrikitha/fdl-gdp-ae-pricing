#!/usr/bin/env python
# coding: utf-8

# In[ ]:


'''
=============================================
#
# Script Name: keyStore
#
# Syntax: import {path_to_lib}/keyString as keyStr
#         keyStr.{function}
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


class keyString:
    import random
    #keySecret="6666666666666666"
    keySecret= random.randint(10000000, 99999999)
    def getSecret(self):
        return self.keySecret
    


# In[ ]:


if __name__ == "__main__":
    keyStr = keyString()
    print (keyStr.getSecret())


# In[ ]:




