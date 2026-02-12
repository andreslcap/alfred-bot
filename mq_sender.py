import threading
import time
import websocket
import _thread
import time
import rel
import configparser
import json
import logging
import pika, sys, os
from config_center import ConfigCenter

class MQSender:

    connection = None
    channel = None
    queue_name = ""

    def __init__(self, queue_name):
        self.queue_name = queue_name

    def send_message(self, message_obj):
        self.connection = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
        self.channel = self.connection.channel()
        self.channel.queue_declare(queue=self.queue_name)
        self.channel.basic_publish(exchange='', routing_key=self.queue_name, body=json.dumps(message_obj))
        logging.debug("Sent message '' to MQ '"+self.queue_name+"'")
        self.connection.close()
