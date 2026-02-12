import threading
from threading import Lock
from data_utils import DataUtils
import numpy as np
import requests
import json
import time
import logging
from config_center import ConfigCenter
from db_facade import DBFacade
from mail_server import MailServer
import traceback
from mq_sender import MQSender

class EventsProcessor:

    events_thread = None
    lock = Lock()
    mailServer = MailServer()
    events_queue = []
    is_running = True
    snapshot_uri = ""
    utils = DataUtils()
    time_running = 0
    periods_ran = 1
    strategy_met = False
    entry_data = None
    entrypoint_id = 0
    entrypoint_lastprice = 0
    symbol = ""

    #Price and book order properties
    current_max_bid=0
    current_max_ask=0
    current_min_bid=0
    current_min_ask=0
    log=[]
    bids=[]
    asks=[]
    bids_price_levels={}
    asks_price_levels={}
    scales_catalog=[]
    grouped_bids={}
    grouped_asks={}
    lastUpdateId = 0
    last_price = 0
    mark_price = 0
    events_pre_buffer = []
    snapshot = {"bids":[],"asks":[], "read": False, "taken": False}
    previous_event_u = 0

    def __init__(self):
        self.events_thread = None
        self.lock = Lock()
        self.mailServer = MailServer()
        self.events_queue = []
        self.is_running = True
        self.snapshot_uri = ""
        self.utils = DataUtils()
        self.time_running = 0
        self.periods_ran = 1
        self.strategy_met = False
        self.entry_data = None
        self.entrypoint_id = 0
        self.entrypoint_lastprice = 0
        self.symbol = ""

        self.current_max_bid=0
        self.current_max_ask=0
        self.current_min_bid=0
        self.current_min_ask=0
        self.log=[]
        self.bids=[]
        self.asks=[]
        self.bids_price_levels={}
        self.asks_price_levels={}
        self.scales_catalog=[]
        self.grouped_bids={}
        self.grouped_asks={}
        self.lastUpdateId = 0
        self.last_price = 0
        self.mark_price = 0
        self.events_pre_buffer = []
        self.snapshot = {"bids":[],"asks":[], "read": False, "taken": False}
        self.previous_event_u = 0

    def setupScales(self,symbol):

        scales = ConfigCenter.get_config_value(symbol.lower(),'scales')
        scales = scales.split(",")
        for s in scales:
            self.scales_catalog.append(float(s))

        logging.debug("Scales for symbol ["+symbol+"]::"+str(self.scales_catalog))

        for scale in self.scales_catalog:
            self.grouped_bids[scale]={}
        
        for scale in self.scales_catalog:
            self.grouped_asks[scale]={}

    def updateScales(self, new_bids, new_asks):
        #Bids
        if self.current_min_bid>0 and self.current_max_bid>0 and len(new_bids)>0:
            for scale in self.scales_catalog:
                base_scale =  np.floor(self.current_min_bid/scale)*scale
                max_scale =  np.floor(self.current_max_bid/scale)*scale
                bids_map = self.grouped_bids[scale]
                
                sc=base_scale
                while(sc<=max_scale):
                    
                    val = self.utils.sumIfInRange(new_bids,sc,sc+scale)
                    if not sc in bids_map or not bids_map[sc]:
                        bids_map[sc]=0
                    
                    bids_map[sc]=bids_map[sc]+val
                    if bids_map[sc]==0:
                        del bids_map[sc]

                    sc=sc+scale

        #Asks
        if self.current_min_ask>0 and self.current_max_ask>0 and len(new_asks)>0:
            for scale in self.scales_catalog:
                base_scale =  np.floor(self.current_min_ask/scale)*scale
                max_scale =  np.floor(self.current_max_ask/scale)*scale
                asks_map = self.grouped_asks[scale]

                sc=base_scale
                while(sc<=max_scale):
                    val = self.utils.sumIfInRange(new_asks,sc,sc+scale)
                    next_scale = sc+scale
                    if not next_scale in asks_map or not asks_map[next_scale]:
                        asks_map[next_scale]=0
                    
                    asks_map[next_scale]=asks_map[next_scale]+val
                    if asks_map[next_scale]==0:
                        del asks_map[next_scale]
                    
                    sc=sc+scale

    def getKeys(self,map):
        keys = map.keys()
        return list(keys)
    
    def addMessages(self, rcvd_bids, rcvd_asks):
        #logging.debug("["+str(self.symbol)+"] Adding messages to grouped_scales. "+str(len(rcvd_bids))+" bids and "+str(len(rcvd_asks))+" asks")
        new_bids = []
        new_bids_only = []
        for bid_tuple in rcvd_bids:
            
            price = float(bid_tuple[0])
            qty = float(bid_tuple[1])
            new_bids_only.append(price)
            if not price in self.bids_price_levels:
                #It's new, include in the new_bids for sure
                bid = {"current_value_price":price, "current_value_qty":qty}
                new_bids.append(bid)
                self.bids_price_levels[price]=bid
            else:
                #We already had it, just add to the new_bids if the qty changed
                previous_bid = self.bids_price_levels[price]
                if previous_bid["current_value_qty"]!=qty:
                    previous_bid["old_value_qty"]=previous_bid["current_value_qty"]
                    previous_bid["current_value_qty"]=qty
                    new_bids.append(previous_bid)
            
                if qty==0:
                    #If by any chance the price to be removed was the max or the min, we recalculate
                    if price>=self.current_max_bid:
                        self.current_max_bid = np.max(self.getKeys(self.bids_price_levels))
                    
                    if price<=self.current_min_bid:
                        self.current_min_bid = np.min(self.getKeys(self.bids_price_levels))
                    
                    #Remove the price level completely
                    del self.bids_price_levels[price]
      
        new_asks = []
        new_asks_only = []
        for ask_tuple in rcvd_asks:
            price = float(ask_tuple[0])
            qty = float(ask_tuple[1])
            new_asks_only.append(price)
            if not price in self.asks_price_levels:
                #It's new, include in the new_bids for sure
                ask = {"current_value_price":price, "current_value_qty":qty}
                new_asks.append(ask)
                self.asks_price_levels[price]=ask
            else:
                previous_ask = self.asks_price_levels[price]
                if previous_ask["current_value_qty"]!=qty:
                    previous_ask["old_value_qty"]=previous_ask["current_value_qty"]
                    previous_ask["current_value_qty"]=qty
                    new_asks.append(previous_ask)

            if qty==0:
                #If by any chance the price to be removed was the max or the min, we recalculate
                if price>=self.current_max_ask:
                    self.current_max_ask = np.max(self.getKeys(self.asks_price_levels))
                
                if price<=self.current_min_ask:
                    self.current_min_ask = np.min(self.getKeys(self.asks_price_levels))
                
                #Remove the price level completely
                del self.asks_price_levels[price]
        #logging.debug(str(self.symbol)+":: About to calculate maxs and mins")
        #Calculate maxs and mins
        #logging.debug("Obtaining max for new_bids_only: "+str(new_bids_only))
        if len(new_bids_only)>0:
            self.current_max_bid = self.utils.obtainMax(new_bids_only, self.current_max_bid)
        
        if len(new_asks_only)>0:
            self.current_max_ask = self.utils.obtainMax(new_asks_only, self.current_max_ask)
        
        if len(new_bids_only)>0:
            self.current_min_bid = self.utils.obtainMin(new_bids_only, self.current_min_bid)
        
        if len(new_asks_only)>0:
            self.current_min_ask = self.utils.obtainMin(new_asks_only, self.current_min_ask)
    
        #Update groups
        #logging.debug(str(self.symbol)+":: About to update scales")
        self.updateScales(new_bids, new_asks)

        #logging.debug(str(self.symbol)+":: Messages added to grouped_scales")

    def calculate_orderbook(self, msg):
        if self.lastUpdateId==0:
            self.events_pre_buffer.append(msg)
        else:
            #Add snapshot to messages  
            if self.snapshot["read"]==True:
                if self.snapshot["taken"]==False:
                    self.addMessages(self.snapshot["bids"], self.snapshot["asks"])
                    self.snapshot["taken"]=True
            
            if len(self.events_pre_buffer)>0:
                for buffered_event in self.events_pre_buffer:
                    logging.debug("Buffered event u:: "+buffered_event["u"])
                    logging.debug("lastUpdateId:: "+self.lastUpdateId)
                    if buffered_event["u"]>self.lastUpdateId:
                        self.addMessages(buffered_event["b"], buffered_event["a"])

            self.events_pre_buffer=[]
            
            #Validate sequence
            if self.previous_event_u==0:
                self.previous_event_u=msg["u"]
            else:
                if msg["pu"]!=self.previous_event_u:
                    logging.debug("MISSED A BEAT!!: previous u is: "+str(self.previous_event_u)+", and current pu is:: "+str(msg["pu"]));
                
                self.previous_event_u=msg["u"]
            
            self.addMessages(msg["b"], msg["a"])

    def process_events(self, events):
        
        for event in events:
            if event["e"]=="24hrTicker":
                self.last_price = event["c"]
                #logging.debug("PRICE for symbol "+self.symbol+" RCVD:: "+str(self.last_price))
            elif event["e"]=="markPriceUpdate":
                self.mark_price = event["p"]
            elif event["e"]=="depthUpdate":
                self.calculate_orderbook(event)

    def events_processor_task(self, symbol):
        self.symbol = symbol
        logging.debug("Spawned events processor task")
        seconds_to_start_entry_strategy = ConfigCenter.get_config_value(symbol,'seconds_to_start_entry_strategy')
        self.snapshot_uri = ConfigCenter.get_config_value('config','snapshot_uri')
        self.snapshot_uri = self.snapshot_uri+"&symbol="+str(symbol).upper()
        self.setupScales(symbol)
        self.dbFacade = DBFacade()
        logging.debug("About to get snapshot")
        self.getDepthSnapshot()
        
        while self.is_running:
            try:
                #logging.debug("Running events processor for symbol {0}. Strategy met {1}".format(symbol, self.strategy_met))
                events = []
                self.lock.acquire()
                #logging.debug("Lock at events_processor acquired, processing")
                for event in self.events_queue:
                    events.append(event)
                self.events_queue = []
                #logging.debug("Events Queue at events_processor acquired emptied")
                self.lock.release()
                #logging.debug("Lock released at events_processor")

                if len(events)>0:
                    #logging.debug("About to process "+str(len(events))+" event(s) in events_processor")
                    self.process_events(events)
                    #logging.debug("Events processed!!")
                    
                
                #Debug thread
                '''if int(time.thread_time())%600==0:
                    logging.debug("Running events on symbol "+str(symbol))'''

                #Calculate elapsed time within a config-defined period
                self.time_running = time.thread_time()/(int(seconds_to_start_entry_strategy)*self.periods_ran)
                #logging.debug("Time running:: "+str(self.time_running)+" for symbol: "+str(self.symbol))

                #If we've been running for the assigned time, calculate the provided strategy
                strategy_met_data = {}
                if int(self.time_running) >= 1 and self.strategy_met==False:
                    logging.debug("Checking strategy met for symbol "+str(self.symbol))
                    self.periods_ran = self.periods_ran+1
                    self.time_running = 0
                    self.strategy_met,strategy_met_data  = self.calculate_entry_strategy(symbol)
                    if self.strategy_met==True:
                        mensaje = "Hello humans<br/>I've found a new '2 a 1' on the symbol <b>{0}</b>.<br/><br/>As of right now, the price is: <b>{1}</b>. <br/><br/> The data of the entrypoint is:: <b>{2}</b>. <br/>I'll be monitoring price for 24hrs.<br/><br/>Att.: Alfred bot".format(symbol, str(self.last_price), str(json.dumps(strategy_met_data)))
                        mail_notificaciones = ConfigCenter.get_config_value('mail','mail_notificaciones')
                        mail_cc = ConfigCenter.get_config_value('mail','mail_cc')
                        self.mailServer.send_email(mail_notificaciones,mail_cc,"notificaciones@alfredbot.co","Nuevo 2 a 1",mensaje)

                if self.strategy_met==True:
                    logging.debug("Saving price to database. Symbol "+str(symbol))
                    #We note down the price, first time
                    self.dbFacade.write_pricemonitor(self.entrypoint_id, self.last_price, self.mark_price, self.entrypoint_lastprice)
                    #Send message so that statistics node process the 2a1
                    self.send_mq_message_for_statistics(strategy_met_data)
                    #Since the statistics node will take care of monitoring price, we finish this
                    self.is_running = False
                    return 0

            except Exception as e:
                traceback.print_exc()
                logging.error("Error at events_processor thread for symbol {0}:: {1}".format(symbol, e))

    def send_mq_message_for_statistics(self, strategy_met_data):
        mq_msg = {   
            "type": "trade_op",
            "op_type": strategy_met_data["op_type"],
            "hit":
                {
                    "entrypoint_id": self.entrypoint_id,
                    "symbol": self.symbol,
                    "hit_price": strategy_met_data["hit_price"],
                    "last_price": self.last_price,
                    "highest_scale": strategy_met_data["highest_scale"],
                    "higher_scale": strategy_met_data["higher_scale"],
                    "max_highest_ask": strategy_met_data["max_highest_ask"],
                    "max_higher_ask": strategy_met_data["max_higher_ask"],
                    "max_highest_bid": strategy_met_data["max_highest_bid"],
                    "max_higher_bid": strategy_met_data["max_higher_bid"],
                    "y1": strategy_met_data["y1"],
                    "y2": strategy_met_data["y2"],
                    "x": strategy_met_data["x"]
                }
        }

        mq = MQSender('2a1')
        mq.send_message(mq_msg)

    def calculate_entry_strategy(self,symbol):
        strategy = ConfigCenter.get_config_value(symbol,'entry_strategy')
        if strategy=="2a1":

            #Get the two highest scales of the symbol
            highest_scale = self.scales_catalog[len(self.scales_catalog)-1]
            higher_scale = self.scales_catalog[len(self.scales_catalog)-2]
            logging.debug("Highest scale is: "+str(highest_scale))
            logging.debug("Higher scale is: "+str(higher_scale))

            #Get the max bid of both scales - ASKS (Ventas)
            max_highest_ask = np.max(list(self.grouped_asks[highest_scale].values()))
            for ask_key in self.grouped_asks[highest_scale].keys():
                val = self.grouped_asks[highest_scale][ask_key]
                if val == max_highest_ask:
                    max_highest_ask = float(ask_key)
                    break

            #Now get the max ask that is "below" the maxest ask
            higher_ask_keys = list(self.grouped_asks[higher_scale].keys())
            higher_ask_keys.sort()
            higher_ask_sub_values = []
            for ask_key in higher_ask_keys:
                if ask_key<max_highest_ask:
                    higher_ask_sub_values.append(self.grouped_asks[higher_scale][ask_key])

            if len(higher_ask_sub_values)<=0: return False, {}

            max_higher_ask = np.max(higher_ask_sub_values)
            for ask_key in self.grouped_asks[higher_scale].keys():
                val = self.grouped_asks[higher_scale][ask_key]
                if val == max_higher_ask:
                    max_higher_ask = float(ask_key)
                    break

            logging.debug("MAX HIGHEST ASK: "+str(max_highest_ask))
            logging.debug("MAX HIGHER ASK: "+str(max_higher_ask))

            #Get the max bid of both scales - BIDS (Compras)
            max_highest_bid = np.max(list(self.grouped_bids[highest_scale].values()))
            for bid_key in self.grouped_bids[highest_scale].keys():
                val = self.grouped_bids[highest_scale][bid_key]
                if val == max_highest_bid:
                    max_highest_bid = float(bid_key)
                    break

            #Now get the max ask that is "below" the maxest ask
            higher_bid_keys = list(self.grouped_bids[higher_scale].keys())
            higher_bid_keys.sort()
            higher_bid_sub_values = []
            for bid_key in higher_bid_keys:
                if bid_key>max_highest_bid:
                    higher_bid_sub_values.append(self.grouped_bids[higher_scale][bid_key])

            if len(higher_bid_sub_values)<=0: return False, {}
            max_higher_bid = np.max(higher_bid_sub_values)
            for bid_key in self.grouped_bids[higher_scale].keys():
                val = self.grouped_bids[higher_scale][bid_key]
                if val == max_higher_bid:
                    max_higher_bid = float(bid_key)
                    break

            logging.debug("MAX HIGHEST BID: "+str(max_highest_bid))
            logging.debug("MAX HIGHER BID: "+str(max_higher_bid))

            if max_highest_ask<=0 or max_higher_bid<=0: return False, {}

            #Get distance between max values of asks and bids (y1 and y2)
            max_asks_distance = abs(100*((max_highest_ask-max_higher_ask)/max_highest_ask))
            max_bids_distance = abs(100*((max_highest_bid-max_higher_bid)/max_highest_bid))
            logging.debug("Distance between asks:: "+str(max_asks_distance))
            logging.debug("Distance between bids:: "+str(max_bids_distance))

            #The ask closer to price is the min of the two scales
            ask_closer_to_price = np.minimum(max_highest_ask,max_higher_ask)
            #The bid closer to price is the max of the two scales
            bid_closer_to_price = np.maximum(max_highest_bid,max_higher_bid)

            #Distance between closer-to-price amounts (x)
            max_askvsbid_distance = abs(100*((ask_closer_to_price-bid_closer_to_price)/ask_closer_to_price))

            logging.debug("2a1 variables:: y1("+str(max_asks_distance)+"), y2("+str(max_bids_distance)+"), x("+str(max_askvsbid_distance)+")")
            data = {
                    "symbol": symbol,
                    "highest_scale": highest_scale,
                    "higher_scale": higher_scale,
                    "max_highest_ask": max_highest_ask,
                    "max_higher_ask": max_higher_ask,
                    "max_highest_bid": max_highest_bid,
                    "max_higher_bid": max_higher_bid,
                    "y1": max_asks_distance,
                    "y2": max_bids_distance,
                    "x": max_askvsbid_distance
                }

            #Determine if there is a 2 to 1 ratio
            entrypoint_found = False
            if max_askvsbid_distance>=2*max_asks_distance:
                #We have a SHORT, on the price 'ask_closer_to_price'
                logging.debug("SHORT 2 a 1 STRATEGY FOUND")
                #Save to database and start monitoring price
                data["is_short"]=True
                data["op_type"]="short"
                data["short_description"]="SHORT ON PRICE "+str(ask_closer_to_price)
                data["hit_price"]=ask_closer_to_price
                entrypoint_found = True

            if max_askvsbid_distance>=2*max_bids_distance:
                #We have a LONG, on the price 'bid_closer_to_price'
                logging.debug("LONG 2 a 1 STRATEGY FOUND")
                #Save to database and start monitoring price
                data["is_long"]=True
                data["op_type"]="long"
                data["long_description"]="LONG ON PRICE "+str(bid_closer_to_price)
                data["hit_price"]=bid_closer_to_price
                entrypoint_found = True
            
            if entrypoint_found:
                self.entrypoint_lastprice = self.last_price
                self.entrypoint_id = self.dbFacade.write_entrypoint(symbol, data, '2a1', self.last_price, self.mark_price)
                return True, data

        return False, {}

    def start(self, symbol):
        
        self.events_thread = threading.Thread(target=self.events_processor_task, args=(symbol,))
        self.events_thread.start()

    def getDepthSnapshot(self):
        try:
            logging.debug("Invoking:: "+str(self.snapshot_uri))
            snapshot_data = requests.get(
                self.snapshot_uri
                ).json()
            self.snapshot["bids"] = snapshot_data["bids"]
            self.snapshot["asks"] = snapshot_data["asks"]
            self.snapshot["read"] = True
            self.lastUpdateId=snapshot_data["lastUpdateId"]
            logging.debug("--Snapshot RCVD--")
            #logging.debug("Snapshot:: "+str(self.snapshot))

        except Exception as e:
            print (e)
            pass

    def safe_stop(self):
        
        self.is_running = False

        #Release the lock so everything dies
        try:

            self.lock.release()
        except Exception as e:
            traceback.print_exc()

        self.events_thread.join()
        logging.error("Events processor thread safely stopped for symbol:: {0}".format(self.symbol))