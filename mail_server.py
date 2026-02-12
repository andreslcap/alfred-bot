import smtplib
import logging
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from config_center import ConfigCenter
import traceback

class MailServer():

    srv = None
    mail_host = None
    mail_port = None
    mail_user = None
    mail_psw = None

    def __init__(self):

        self.mail_host = ConfigCenter.get_config_value('mail','mail_host')
        self.mail_port = ConfigCenter.get_config_value('mail','mail_port')
        self.mail_user = ConfigCenter.get_config_value('mail','mail_user')
        self.mail_psw = ConfigCenter.get_config_value('mail','mail_psw')

    def send_email(self, to, cc, _from, subject, body):

        self.srv = smtplib.SMTP(host=self.mail_host, port=self.mail_port)
        self.srv.starttls()
        self.srv.login(self.mail_user, self.mail_psw)

        msg = MIMEMultipart() 
        msg['From']=_from
        msg['To']=to
        msg['CC']=cc
        msg['Subject']=subject
        
        # add in the message body
        msg.attach(MIMEText(body, 'html'))

        try:
            self.srv.send_message(msg)
            del msg
        except Exception as e:
            traceback.print_exc()
        finally:
            self.srv.quit()