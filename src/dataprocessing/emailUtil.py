#!/usr/bin/env python
# coding: utf-8

# In[ ]:




class emailutil:
    import os
    import sys
    sys.dont_write_bytecode=True
    #import ConfigParser
    import datetime
    import logging
    from google.cloud import bigquery
    from collections import OrderedDict
    import time
    import ast
    import socket
    from email.mime.text import MIMEText
    from email.mime.multipart import MIMEMultipart
    from email.mime.base import MIMEBase
    import smtplib
    from google.cloud import bigquery
    import subprocess
    import time
    
    
    # publishing messages to a topic
    #!pip install --upgrade google-cloud-pubsub
#     def createHtmlTable(col_list,row_list,colval_bgcolor=[],colname_bgcolor="#9CD8FC"):
#                                     col_list=list()
#                                     row_list=list()
#                                     html_tbl='<table border="2" cellpadding="3"><thead>'
#                                     if len(col_list) > 0:

#                                         for i in range(len(col_list)):
#                                                 html_tbl=html_tbl +'<th bgcolor={}><b>'.format(colname_bgcolor) +str(col_list[i]).upper() + ' <b></th>'

#                                     html_tbl =html_tbl + '</thead><tbody>'

#                                     for row_inc in range(len(row_list)):
#                                         html_tbl=html_tbl +  '<tr>'
#                                         for col_inc in range(len(row_list[0])):
#                                                 if len(colval_bgcolor) > 0:
#                                                         bgcolor=colval_bgcolor[col_inc]
#                                                 else:
#                                                         bgcolor ="azure"

#                                                 html_tbl=html_tbl + '<td bgcolor={}>'.format(bgcolor) +str(row_list[row_inc][col_inc]) + '</td>'

#                                         html_tbl =html_tbl + '</tr>'

#                                     html_tbl =html_tbl + '</tr>'
#                                     return html_tbl
    def email_send(self,projConf,yarn_app_id,job_status,program_name,err_msg,job_start,job_end,email_type):
#         from pretty_html_table import build_table
        from email.mime.text import MIMEText
        from email.mime.multipart import MIMEMultipart
        from email.mime.base import MIMEBase
        from fdpPySparkUtil import fdpPySparkConfig,fdpPySparkOps
        from emailUtil import emailutil
        from google.cloud import pubsub_v1
        import smtplib
        import json
        log=None        
        conf=fdpPySparkConfig()
        projconf=projConf
        print("in email send in emailUtil - 1")
       
        self.log = conf.getLogger()
        # projConf.email is returning a tuple instead of dict. Corrected it now
        project_id= projconf.email['project_id']
        topic_id = projconf.email['topic_id']

        from_email = projconf.email['from_email']
        to_email = projconf.email['to_email']
        cc_email = projconf.email['cc_email']


        publisher = pubsub_v1.PublisherClient()
        topic_path = publisher.topic_path(project_id, topic_id)
        self.job_status=job_status
        self.job_name=program_name
        self.error=err_msg
        self.job_start=job_start
        self.job_end=job_end
        self.yarn_app_id=yarn_app_id.strip()
        print(f"email_type----->>>>>: {email_type}")
        if email_type == '':
            print('define email type in process file to enable email functionality')
            
        if email_type == 'job_status':
            
            if self.job_status == 'Completed':

                data_dict = {
                    "send_from": from_email,
                    "send_to": to_email,
                    "send_cc": cc_email,
                    "subject": f"""FDP ABC Table Entry Job Status COMPLETED for {self.job_name}, process ID: {self.yarn_app_id}""",
                    "body": f"""
                    This message is to notify you that the FDP ABC table entry job {self.job_name} has SUCCEEDED. Below are the job details:
                        
                        - Process Name: {self.job_name}
                        - Process ID: {self.yarn_app_id}
                        - Job Status: {self.job_status}
                        - Error Message: {self.error}
                        - Time Job Started: {self.job_start}
                        - Time Job Ended: {self.job_end}
                    
                    Thank you,
                    FDP Team
                    """                                     
                }
            else:
                data_dict = {
                    "send_from": from_email,
                    "send_to": to_email,
                    "send_cc": cc_email,
                    "subject": f"""FDP ABC Table Entry Job Status FAILED for {self.job_name}, process ID: {self.yarn_app_id}""",
                    "body": f"""
                    This message is to notify you that the FDP ABC table entry job {self.job_name} has FAILED. Below are the job details:
                        
                        - Process Name: {self.job_name}
                        - Process ID: {self.yarn_app_id}
                        - Job Status: {self.job_status}
                        - Error Message: {self.error}
                        - Time Job Started: {self.job_start}
                        - Time Job Ended: {self.job_end}
                    
                    Thank you,
                    FDP Team
                    """                                     
                }
        if email_type == 'egress':
            egress_bucket_name = projconf.email['egress_bucket_name']
            egress_message = projConf.email['egress_message']
#             full_file_path = projConf.egress_params['full_file_path'] #COMMENTED BY SID: NOT NEEDED FOR GMS SPECIALTY; UPDATE ABC TABLE IF NEEDED
            if self.job_status == 'Completed':
                if projconf.projString_sc["fdpProjectName"] =="anbc-pss-prod" and self.error =="NA":
                    cc_email=projconf.email['business_users_list']
                    print("Sending email to Business Users list on egress success:-->>>>>>>>>>>>>>>>>>>>>>>>>>>>>>"+str(projconf.email['business_users_list']))                
                data_dict = {
                    "send_from": from_email,
                    "send_to": to_email,
                    "send_cc": cc_email,
                    "subject": f"""File Egress Completed for {self.job_name}, Job ID: {self.yarn_app_id}""",
                    "body": f"""
                    Hello,        
                        {egress_message}
                        - Egress Bucket path: {egress_bucket_name}
                        - Process Name: {self.job_name}
                        - Process ID: {self.yarn_app_id}
                        - Job Status: {self.job_status}
                        - Error Message: {self.error}
                        - Time Job Started: {self.job_start}
                        - Time Job Ended: {self.job_end}

                    Thank you,
                    FDP Team
                    """                                     
                }

            else:
                data_dict = {
                    "send_from": from_email,
                    "send_to": to_email,
                    "send_cc": cc_email,
                    "subject": f"""File Egress Failed for {self.job_name}, Job ID: {self.yarn_app_id}""",
                    "body": f"""
                    This message is to notify you that file egress for {self.job_name} has FAILED. Below are the job details:
                        
                        - Process Name: {self.job_name}
                        - Process ID: {self.yarn_app_id}
                        - Job Status: {self.job_status}
                        - Error Message: {self.error}
                        - Time Job Started: {self.job_start}
                        - Time Job Ended: {self.job_end}
                    
                    Thank you,
                    FDP Team
                    """                                     
                }            
        print("defined data dict")        
        print(data_dict)
        data = str(json.dumps(data_dict)).encode("utf-8")   
        publish_email = publisher.publish(topic_path, data)
        print(f"PubSub AcknowledgementID: {publish_email.result()}" )
        print(f"topic_path: {topic_path}")
        print("email sent!")
#         self.log.info(publish_email.result())
#         self.log.info(f"Published messages to {topic_path}.")
#        
        
#         body_email = """
# <html>
# <head>
# </head>

# <body>
#         {0}
# </body>

# </html>
# """.format(build_table(df, 'blue_light'))
 
        
#         body_email = """
# <html>
# <head>
# </head>

# <body>
#         {0}
# </body>

# </html>
# """.format(build_table(df, 'blue_light'))
        
        
#         body_email = """
# <html>
# <head>
# </head>

# <body>
#         {0}
# </body>

# </html>
# """.format(build_table(df, 'blue_light'))
 
#      
        
        


# In[ ]:


#               def sendEmailHtmlFormat(col_list,row_list,**email_config):

#                                 def createHtmlTable(col_list,row_list,colval_bgcolor=[],colname_bgcolor="#9CD8FC"):

#                                     html_tbl='<table border="2" cellpadding="3"><thead>'
#                                     if len(col_list) > 0:

#                                         for i in range(len(col_list)):
#                                                 html_tbl=html_tbl +'<th bgcolor={}><b>'.format(colname_bgcolor) +str(col_list[i]).upper() + ' <b></th>'

#                                     html_tbl =html_tbl + '</thead><tbody>'

#                                     for row_inc in range(len(row_list)):
#                                         html_tbl=html_tbl +  '<tr>'
#                                         for col_inc in range(len(row_list[0])):
#                                                 if len(colval_bgcolor) > 0:
#                                                         bgcolor=colval_bgcolor[col_inc]
#                                                 else:
#                                                         bgcolor ="azure"

#                                                 html_tbl=html_tbl + '<td bgcolor={}>'.format(bgcolor) +str(row_list[row_inc][col_inc]) + '</td>'

#                                         html_tbl =html_tbl + '</tr>'

#                                     html_tbl =html_tbl + '</tr>'
#                                     return html_tbl
                                
                                
# 				htmltop ='<html><head></head><body><h2 style="color:#9CD8FC line-height 1:margin-top:1px; margin-bottom:lpx;"> {} </h2>'.format(email_config['html_body_text'])
# 				html_job_tbl=createHtmlTable(col_list,row_list)
# 				html=htmltop +html_job_tbl
# 				final_html= html + '</body></html>'
# 				message_subject_text =email_config['message_subject_text']
# 				from_address= email_config['from_address']
# 				to_address=email_config['to_address']
#                                 to_address=to_address.split(",")  #split function added to handle multiple email recipients
# 				message=MIMEMultipart('alternative')
# 				message['Subject']= message_subject_text
# 				message['From']=from_address
# 				message['To']=", ".join(to_address)  #Added  join to send email to  multiple recipients
# 				html_part=MIMEText(final_html,'html')
# 				message.attach(html_part)
# 				smtpObj=smtplib.SMTP(email_config['smptp_server'],email_config['smtp_port'])
# 				smtpObj.sendmail(from_address,to_address,message.as_string())
# 				smtpObj.quit()
                
#                 """ Added below Method to send plain emails without html tags"""
#                 @staticmethod
#                 def sendEmailPlainFormat(**email_config):
#                     message_subject_text =email_config['message_subject_text']
#                     from_address= email_config['from_address']
#                     to_address=email_config['to_address']
#                     to_address=to_address.split(",")  #split function added to handle multiple email recipients
#                     message=MIMEMultipart('alternative')
#                     message['Subject']= message_subject_text
#                     message['From']=from_address
#                     message['To']=", ".join(to_address)  #Added  join to send email to  multiple recipients
#                     smtpObj=smtplib.SMTP(email_config['smptp_server'],email_config['smtp_port'])
#                     smtpObj.sendmail(from_address,to_address,message.as_string())
#                     smtpObj.quit()


#         self.job_status=status
#         self.job_name=program_name
#         self.error=error_message
#         self.job_start=job_start
#         self.job_end=job_end

#         self.log.info("job_status:%s"%self.job_status)
#         self.log.info("program_name:%s"%self.job_name)
#         self.log.info("err_msg:%s"%self.error)
#         self.log.info("job_start:%s"%self.job_start)
# #       self.log.info("job_end:%s"%self.job_end)
#             status:{self.job_status}
#             program_name:{self.job_name}
#             Error_message:{self.error}
#             job_start:{self.job_start}
#             job_end:{self.job_end}
#         htmltop ='<html><head></head><body><h2 style="color:#9CD8FC line-height 1:margin-top:1px; margin-bottom:lpx;"> {} </h2>'.format("Job Completed Successfully")
#         html_job_tbl=self.createHtmlTable(col_list,row_list)
#         html=htmltop +html_job_tbl
#         final_html=html + '</body></html>'
#  message_subject_text ="V_Tag_CLM table loading job status"
#         from_address="mansi.malvaniya@cvshealth.com"
#         to_address="mansi.malvaniya@cvshealth.com"
#         to_address=to_address.split(",")  #split function added to handle multiple email recipients
#         message=MIMEMultipart('alternative')
#         message['Subject']= message_subject_text
#         message['From']=from_address
#         message['To']=", ".join(to_address)  #Added  join to send email to  multiple recipients
#         html_part=MIMEText(body_email,'html')
#         message.attach(html_part)
#         smtpObj=smtplib.SMTP("smtpri.corp.cvscaremark.com",587)
#         smtpObj.sendmail(from_address,to_address,message.as_string())
#         smtpObj.quit()



# In[ ]:





# In[ ]:




