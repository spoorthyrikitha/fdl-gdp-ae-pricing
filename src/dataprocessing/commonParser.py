import pandas as pd
import numpy as np
from google.cloud import bigquery,storage
import json
from pandas import json_normalize
import subprocess
import traceback
import re
import xml.dom.minidom
import os
import gcsfs
from collections import defaultdict

def replace_empty_list(val):
    if isinstance(val, list) and len(val) == 0:
        return np.nan
    return val

# Apply the function to the entire DataFrame


def nested_join(df1,df2):
    #This function to join two df with repeatative column from df1
    repeated_df1 = pd.DataFrame(df1.values.repeat(len(df2) // len(df1) + 1, axis=0)[:len(df2)], columns=df1.columns)
    result = pd.concat([repeated_df1.reset_index(drop=True), df2.reset_index(drop=True)], axis=1)
    return result

def process_data_dynamic(df_list,r_pattern,r_sub_pattern):     
    df_appended=pd.DataFrame()
    df_rt=pd.DataFrame()
    df_list = df_list.applymap(replace_empty_list)
    df_list_pos=df_list[df_list[r_pattern].notnull()]    
    df_list_neg= df_list[df_list[r_pattern].isnull()] 
    

    for i in range(len(df_list_pos)):
        row_df = df_list_pos.iloc[[i]]
        list_of_dicts = row_df.iloc[0][r_pattern]
        df_con = pd.DataFrame(list_of_dicts)
        result = nested_join(row_df,df_con)
        
        key_col=r_pattern[:3]
        if r_sub_pattern is not None and len(r_sub_pattern) > 0:            
            df_rt=json_normalize(result[r_sub_pattern], sep='_')
            r_sub_col=r_sub_pattern[:3]
            df_rt.columns = [key_col +'_'+r_sub_col+'_'+ col for col in df_rt.columns]
            df_combined=pd.concat([result,df_rt], axis=1) 
            df_combined = df_combined.drop(columns=[r_sub_pattern])
        else:
            df_combined=result
        
        df_appended = df_appended.append(df_combined, ignore_index=True)
    df_union = pd.concat([df_appended, df_list_neg], ignore_index=True, join='outer') 
    df_union=df_union.drop(columns=[r_pattern])

    return df_union

def nested_json_to_df(output_json,row_pattern,s_row_pattern,rows_to_skip=0):
    print('Function name : commonParser.nested_json_to_df')
    nested_json = json.loads(output_json)
    df = pd.DataFrame(nested_json)
    row_pattern_list = row_pattern.split(',')
    rskp=rows_to_skip

    if rskp>0:
        skip_element=row_pattern_list.pop(0)  

        #creating the list of element from the content 
    df = pd.DataFrame(df[skip_element].tolist())
    if len(row_pattern_list)>0: #If Nested further
        r_sub_pattern=s_row_pattern
        for r_pattern in row_pattern_list:
            df=process_data_dynamic(df,r_pattern,s_row_pattern)
    

#     df = df.fillna('')
    df=df.astype(str).replace('nan','')

    return df
