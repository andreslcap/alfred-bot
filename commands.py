from flask import Blueprint
from events_dispatcher import EventsDispatcher
from statistics_node import StatisticsNode
import click
import signal
import sys
import time
import threading
import logging
import logging.handlers
import os
from datetime import datetime
from flask import current_app as app
from mail_server import MailServer
from config_center import ConfigCenter
from mq_sender import MQSender
from db_facade import DBFacade
import requests

trader = Blueprint('trader', __name__)
statistics = Blueprint('statistics', __name__)
tests = Blueprint('tests', __name__)
events_dispatchers = []

def stop(signal, frame):
    print('Trader process stopped!')
    for dispatcher in events_dispatchers:
        dispatcher.safe_stop()
    sys.exit(0)

def configure_logging(symbol):
    handler = logging.handlers.WatchedFileHandler(
    os.environ.get("LOGFILE", "debug_"+str(symbol)+".log"))
    formatter = logging.Formatter("[%(asctime)s] %(levelname)s [%(processName)s %(threadName)s - %(name)s.%(funcName)s:%(lineno)d] %(message)s")
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.setLevel(os.environ.get("LOGLEVEL", "DEBUG"))
    root.addHandler(handler)

@trader.cli.command('start')
@click.argument('symbol')
def start(symbol):
    configure_logging(symbol)
    """ Starts trading """
    events_dispatcher_runner = EventsDispatcher()
    events_dispatcher_runner.run(symbol)
    events_dispatchers.append(events_dispatcher_runner)

    logging.debug("All dispatchers started")

    signal.signal(signal.SIGINT, stop)
    print('Press Ctrl+C to STOP')
    forever = threading.Event()
    forever.wait()

def oxxo_register(mail):
    
    print(str(datetime.now())+":: Sending a registration request for "+str(mail)+".")
    url = "https://conventio-center-api.wl.r.appspot.com/usuarios/registro/gamersunite-oxxobattlesboletos-2023"
    #url = "http://127.0.0.1:8000/usuarios/registro/gamersunite-oxxobattlesboletos-2023"
    payload = {
        "nombre": "Alex Test",
        "apellido": "Valdes Test",
        "email": mail,
        "username": mail,
        "perfil_contexto_json": "[{}]"
    }
    try:
        res = requests.post(url, payload)
        res.raise_for_status()
        print(str(datetime.now())+":: OK Response obtained:: "+str(res.json()))
    except requests.exceptions.HTTPError as err:
        print(str(datetime.now())+":: BAD Response obtained:: "+str(err))


@tests.cli.command('test_oxxo')
@click.argument('mail_domain')
def test_oxxo(mail_domain):
    logging.debug("Starting Oxxo Test")
    now = datetime.now()
    for i in range(60):
        seed = str(now).replace(" ","_")
        test_mail = str(i)+"_"+seed+mail_domain
        thread = threading.Thread(target=oxxo_register, args=(test_mail,))
        thread.start()
        time.sleep(0.05)
    logging.debug("Ended Oxxo Test")
    time.sleep(60)

@tests.cli.command('send_email')
@click.argument('address')
def email(address):
    logging.debug("Starting email send test")
    mensaje="Hello Human<br/>I am testing <b>outbound emails</b>, you can go about your day and apologies for the interruption.<br/>Att. AlfredBot"
    mailServer = MailServer()
    mailServer.send_email(address,"notificaciones@alfredbot.co","notificaciones@alfredbot.co","[TEST] Notificación AlfredBot",mensaje)
    logging.debug("Sent email test")

@tests.cli.command('send_mq_test_message')
@click.argument('message')
def send_mq_test_message(message):
    mq = MQSender('2a1')
    message = {   
            "type": "trade_op",
            "op_type": "short",
            "hit":
                {
                    "entrypoint_id": 1,
                    "symbol": "BTCUSDT",
                    "hit_price": 30000.89,
                    "last_price": 27899.90,
                    "highest_scale": 100,
                    "higher_scale": 50,
                    "max_highest_ask": 27000,
                    "max_higher_ask": 26000,
                    "max_highest_bid": 25000,
                    "max_higher_bid": 24000,
                    "y1": 1,
                    "y2": 2,
                    "x": 3
                }
        }
    mq.send_message(message)
    logging.debug("Message sent to queue")

@tests.cli.command('query_symbol_test')
@click.argument('symbol')
def query_symbol_test(symbol):

    dbFacade = DBFacade()
    status = dbFacade.recover_symbol_state(symbol)
    print("Status recovered:: "+str(status))


@statistics.cli.command('start_statistics')
def start_statistics():
    configure_logging("statistics")
    logging.debug("Starting statistics node")

    statistics_node = StatisticsNode()
    statistics_node.start()

    signal.signal(signal.SIGINT, stop)
    print('Press Ctrl+C to STOP')
    forever = threading.Event()
    forever.wait()

