import threading
import time
import websocket
import _thread
import time
import rel
import configparser
import json
import logging
import requests
import traceback
import pika, sys, os
from config_center import ConfigCenter
from db_facade import DBFacade

class StatisticsNode:

    symbols = {}
    is_running = True
    wait_entrypoint_seconds = 10
    dbFacade = None

    def fetch_last_price(self, symbol):
        last_price_uri = ConfigCenter.get_config_value('config','last_price_uri')
        r = requests.get(last_price_uri+"?symbol="+symbol.upper())
        last_price = r.json()
        lastPrice = float(last_price["lastPrice"])
        logging.debug("Last price of symbol "+str(symbol)+" is:: "+str(lastPrice))
        return lastPrice

    def update_entrystatus(self, hit, status):
        entrypoint_id = hit["entrypoint_id"]
        self.dbFacade.update_entrystatus(entrypoint_id, status)

    def write_pricemonitor(self, last_price, hit, status, write_pricemonitor=0):
        entrypoint_id = hit["entrypoint_id"]
        self.dbFacade.write_pricemonitor(entrypoint_id, last_price, 0, 0, status, write_pricemonitor)

    def get_elapsed_seconds(self, delta_seconds, cycles_counter):
        return time.thread_time()+(delta_seconds*cycles_counter)

    def process_long(self, msg_obj):
        hit = msg_obj["hit"]
        symbol = hit["symbol"]
        last_price = self.fetch_last_price(symbol)
        hit_price = hit["hit_price"]

        if last_price > hit_price:
            #Op has not entered yet
            #Wait until price reaches entry point
            cycles_counter = 1
            while(last_price > hit_price):
                elapsed_hours = (self.get_elapsed_seconds(self.wait_entrypoint_seconds, cycles_counter)/60)/60
                if elapsed_hours > 12:
                    logging.debug("LONG OP on symbol "+str(symbol)+" never entered. Returning")
                    self.update_entrystatus(hit, "finished")
                    self.write_pricemonitor(last_price, hit, "long_op_timeout")
                    return 0
                
                time.sleep(self.wait_entrypoint_seconds)
                cycles_counter = cycles_counter+1
                last_price = self.fetch_last_price(symbol)
            
            
            #Check if price is between op range
            max_highest_bid = hit["max_highest_bid"]
            y2 = hit["y2"]
            stoploss = max_highest_bid - max_highest_bid*(y2/400)
            one_to_one = hit_price + hit_price*(y2/100)

            logging.debug("LONG OP on symbol "+str(symbol)+" entered!!")
            self.write_pricemonitor(last_price, hit, "long_op_entered", stoploss)

            while(last_price >= stoploss and last_price <= one_to_one):
                    logging.debug("Last price minor to stoploss on LONG, symbol "+str(symbol)+", keep pushing")
                    time.sleep(self.wait_entrypoint_seconds)
                    last_price = self.fetch_last_price(symbol)
            
            if last_price < stoploss:
                self.write_pricemonitor(last_price, hit, "long_op_failure", stoploss)
                self.update_entrystatus(hit, "finished")
            else:
                #TBD Trailing stop: Secure 1to1 but keep pursuing for more reward
                self.write_pricemonitor(last_price, hit, "long_op_success", stoploss)
                self.update_entrystatus(hit, "finished")
                return 1

    def process_short(self, msg_obj):
        hit = msg_obj["hit"]
        symbol = hit["symbol"]
        last_price = self.fetch_last_price(symbol)
        hit_price = hit["hit_price"]

        if last_price < hit_price:
            #Op has not entered yet
            logging.debug("Last price of SHORT minor to HIT Price, checking now that it bounces")
            #Wait until price reaches entry point
            cycles_counter = 1
            while(last_price < hit_price):
                elapsed_hours = (self.get_elapsed_seconds(self.wait_entrypoint_seconds, cycles_counter)/60)/60
                if elapsed_hours > 12:
                    logging.debug("SHORT OP on symbol "+str(symbol)+" never entered. Returning")
                    self.update_entrystatus(hit, "finished")
                    self.write_pricemonitor(last_price, hit, "short_op_timeout")
                    return 0
                logging.debug("Last price < to hit price. Waiting "+str(self.wait_entrypoint_seconds)+" seconds to check again")
                time.sleep(self.wait_entrypoint_seconds)
                cycles_counter = cycles_counter+1
                last_price = self.fetch_last_price(symbol)
            
            max_highest_ask = hit["max_highest_ask"]
            y1 = hit["y1"]
            stoploss = max_highest_ask + max_highest_ask*(y1/400)
            one_to_one = hit_price - hit_price*(y1/100)

            #Check if price is between op range
            logging.debug("SHORT OP on symbol "+str(symbol)+" entered!!")
            self.write_pricemonitor(last_price, hit, "short_op_entered", stoploss)
            while(last_price <= stoploss and last_price >= one_to_one):
                    logging.debug("Last price minor to stoploss on SHORT, symbol "+str(symbol)+", keep pushing")
                    time.sleep(self.wait_entrypoint_seconds)
                    last_price = self.fetch_last_price(symbol)
            
            if last_price > stoploss:
                self.write_pricemonitor(last_price, hit, "short_op_failure", stoploss)
                self.update_entrystatus(hit, "finished")
            else:
                #TBD Trailing stop: Secure 1to1 but keep pursuing for more reward
                self.write_pricemonitor(last_price, hit, "short_op_success", stoploss)
                self.update_entrystatus(hit, "finished")
                return 1

    def process_message(self, msg_obj):
        try:
            logging.debug("Message received:: "+str(msg_obj))
            self.dbFacade = DBFacade()

            if msg_obj["type"]=="trade_op":
                hit = msg_obj["hit"]
                symbol = hit["symbol"]
                self.update_entrystatus(hit, "in_progress")
                if msg_obj["op_type"]=="short":
                    short_thread = threading.Thread(target=self.process_short, args=(msg_obj,))
                    short_thread.start()
                elif msg_obj["op_type"]=="long":
                    long_thread = threading.Thread(target=self.process_long, args=(msg_obj,))
                    long_thread.start()

        except Exception as e:
            traceback.print_exc()
            logging.error("Error at process_message:: {0}".format(e))

    def callback_2a1(self, ch, method, properties, body):
        msg_obj = json.loads(body)
        self.process_message(msg_obj)

    def connect_to_queue(self):
        connection = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
        channel = connection.channel()
        channel.queue_declare(queue='2a1')
        channel.basic_consume(queue='2a1', on_message_callback=self.callback_2a1, auto_ack=True)

        logging.debug("2a1 consumer listening for events")
        channel.start_consuming()

    def statistics_task(self):
        logging.debug("Statistics thread started")

        #Connect to RabbitMQ
        self.connect_to_queue()

    def start(self):

        logging.debug("Starting statistics node")
        statistics_thread = threading.Thread(target=self.statistics_task)
        statistics_thread.start()
        