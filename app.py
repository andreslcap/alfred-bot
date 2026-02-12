from flask import Flask, jsonify
from commands import trader
from commands import tests
from commands import statistics
import psutil

app = Flask(__name__)
# CLI commands blueprint
app.register_blueprint(trader)
app.register_blueprint(tests)
app.register_blueprint(statistics)


@app.route("/monitor/<symbol>")
def check_process(symbol):
    process_runnning = checkIfProcessRunning(symbol)
    response = jsonify({"symbol": symbol, "running": process_runnning})
    response.headers.add('Access-Control-Allow-Origin', '*')
    return response

def checkIfProcessRunning(processName):
    '''
    Check if there is any running process that contains the given name processName.
    '''
    #Iterate over the all the running process
    for proc in psutil.process_iter():
        try:
            # Check if process name contains the given name string.
            
            if processName.lower() in str(proc.cmdline()).lower():
                return True
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            pass
    return False;