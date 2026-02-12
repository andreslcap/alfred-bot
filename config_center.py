import configparser
import os
class ConfigCenter:

    @staticmethod
    def get_config_value(section, key):
        current_path = os.path.dirname(os.path.abspath(__file__))
        config = configparser.ConfigParser()
        config.read(current_path+'/config.ini')
        try:
            return config.get(section,key)
        except:
            return None