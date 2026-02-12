import threading
import time
import websocket
import _thread
import time
import rel
import configparser
import os
import json
import logging
from db_facade import DBFacade
from events_processor import EventsProcessor
from config_center import ConfigCenter

class EventsDispatcher:
    events_processor = None
    running = True
    ws = None
    currency = ""
    currency_index = 0

    def on_message(self, ws, message):
        #Acquire the lock of the events processor to dump events
        #logging.debug("Received message from socket. Symbol "+str(self.currency))
        self.events_processor.lock.acquire()
        json_msg = json.loads(message)["data"]
        self.events_processor.events_queue.append(json_msg)
        #logging.debug("Added "+str(len(json_msg))+" to processing queue")
        self.events_processor.lock.release()

        #TODO: Close socket if the events_processor has calculated an entry strategy

    def on_error(self, ws, error):
        print(error)

    def on_close(self, ws, close_status_code, close_msg):
        logging.debug("### closed ###")

    def on_open(self, ws):
        logging.debug("Opened connection to streams")
    
    def ordersbook_task(self, currency):

        #Init class that will process all events from socket
        self.events_processor = EventsProcessor()
        self.events_processor.start(currency)
        
        logging.debug("Opening connection to socket for order book with socket uri:: "+str(self.socket_uri))
        #websocket.enableTrace(True)
        
        self.ws = websocket.WebSocketApp(self.socket_uri,
                                on_open=self.on_open,
                                on_message=self.on_message,
                                on_error=self.on_error,
                                on_close=self.on_close)

        self.ws.run_forever()

    def run(self, currency):

        #In case we receive several currencies into one string
        currencies = currency.split(",")
        dbFacade = DBFacade()
        while self.running:
            current_currency = currencies[self.currency_index%len(currencies)]
            logging.debug("Starting events dispatcher for symbol "+str(current_currency))
            self.currency=current_currency.lower()

            #If the symbol is not finished yet, then skip it
            currency_status = dbFacade.recover_symbol_state(self.currency)
            if currency_status=="in_progress":
                self.currency_index = self.currency_index+1
                continue

            self.socket_uri = ConfigCenter.get_config_value('config','socket_uri')
            self.socket_uri = self.socket_uri.replace("<symbol>",self.currency)
            logging.debug("About to start thread for currency:: "+str(self.currency))
            ordersbook_thread = threading.Thread(target=self.ordersbook_task, args=(self.currency,))
            ordersbook_thread.start()

            #Kill the thread in a predetermined amount of time and start again
            ordersbook_period_seconds = ConfigCenter.get_config_value('config','ordersbook_period_seconds')
            logging.debug("Will restart thread in "+str(ordersbook_period_seconds)+"s")
            time.sleep(int(ordersbook_period_seconds))
            logging.debug("Closing socket and events processor")
            self.ws.close()
            self.events_processor.safe_stop()
            time.sleep(5) #Cool off
            logging.debug("Socket and events procesor closed, here we should start everything again")

            self.currency_index = self.currency_index+1
            
        
    def safe_stop(self):
        self.running = False
        self.events_processor.safe_stop()
        self.ws.close()
        logging.debug("Order book runner for currency ("+str(self.currency)+") STOPPED");