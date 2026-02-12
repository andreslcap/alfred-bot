import mysql.connector
from mysql.connector import Error
from config_center import ConfigCenter
import logging
import json

class DBFacade():

    connection = None
    mysql = None
    
    def __init__(self):
        try:
            self.connection = mysql.connector.connect(host=ConfigCenter.get_config_value('db','MYSQL_HOST'),
                                         database=ConfigCenter.get_config_value('db','MYSQL_DB'),
                                         user=ConfigCenter.get_config_value('db','MYSQL_USER'),
                                         password=ConfigCenter.get_config_value('db','MYSQL_PASSWORD'))
            logging.debug("Connected to DB")
        except mysql.connector.Error as error:
            logging.debug("Failed to connect to DB {}".format(error))

    def recover_symbol_state(self, symbol):
        
        status = None
        symbol = symbol.lower()
        cursor = self.connection.cursor(buffered=True)
        cursor.execute(''' SELECT status FROM entrypoints WHERE symbol=%s ORDER BY id DESC ''',[symbol])
        data_fetched = cursor.fetchone()
        if data_fetched:
            status = data_fetched[0]
        cursor.close()

        return status

    def update_entrystatus(self, id_entrypoint, status):
        cursor = self.connection.cursor()
        cursor.execute(''' UPDATE entrypoints SET status=%s WHERE id=%s ''',(status, id_entrypoint))
        self.connection.commit()
        cursor.close()

        return 0

    def write_entrypoint(self, symbol, entry_data, entry_type, last_price, mark_price):
        entry_data_str = json.dumps(entry_data)
        cursor = self.connection.cursor()
        cursor.execute(''' INSERT INTO entrypoints(symbol,entry_data, entry_type,last_price,mark_price) 
                        VALUES(%s,%s, %s,%s,%s) ''',
                        (symbol, entry_data_str, entry_type, last_price, mark_price))
        
        self.connection.commit()

        cursor.execute(''' SELECT MAX(id) AS last_id FROM entrypoints ''')
        last_id = cursor.fetchone()[0]
        cursor.close()

        logging.debug("Wrote entrypoint to DB with id: "+str(last_id))
        return last_id

    def write_pricemonitor(self, entrypoint_id, last_price, mark_price, entrypoint_lastprice, status="entry", stoploss=0):

        cursor = self.connection.cursor()
        cursor.execute(''' INSERT INTO price_monitor(last_price, mark_price, delta_vs_entrypoint, id_entrypoint, status, stoploss) 
                        VALUES(%s,%s,%s,%s,%s,%s) ''',
                        (last_price, mark_price, float(entrypoint_lastprice)-float(last_price), entrypoint_id, status,stoploss))
        logging.debug("Wrote price monitor to DB")
        self.connection.commit()
        cursor.close()
