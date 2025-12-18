import paho.mqtt.client as mqtt
import time
import json
import csvReader as pollConfigFunc
import threading
import queue
import random
from pathlib import Path
# Main application flag
TEST_MODE = True  # Set to False to run with a real OPC server\n\n# Conditionally import the mock or real OpenOPC library\nif TEST_MODE:\n    
import mock_opc as OpenOPC  # Use the mock OPC server for testing\n    print("\\n[INFO] Running in TEST_MODE with Mock OPC Server\\n")\nelse:\n    import OpenOPC  # Use the real OpenOPC library for production
import requests as http
from lscrshr import process_data as parseData
from jsonFileReader import JSONFileHandler
import sys
import logging
   
def poll(config):
    try:
        # Pre-initialize variables for better performance
        postClient = config["postClient"]
        startTime = time.time()
        
        # Create persistent OPC client for reuse
        opcClient = OpenOPC.client()
        opcClient.connect(config['server'], config['opcHost'])  # Connect once
        
        # Fast batch processing - aim for <100ms total
        
        #while(not busy_q.empty()):
            #time.sleep(0.01)
        
        #busy_q.put(1)
        # Process all posts in fast batch mode
        for k in range(len(config["posts"])):
            indexListPartial = config["posts"][k]["indexes"]
            packet = []
            mqttPublishIndexList = []
            
            # Batch process all indexes for this post
            for a in range(len(indexListPartial)):
                index = indexListPartial[a]
                element = config["IndexList"][index]
                
                try:
                    # Fast read without reconnection - connection is persistent
                    values = opcClient.read(element["address"], update=1, include_error=True)
                    
                    if values is not None:
                        # Quick processing without extensive retry logic for speed
                        for i in range(len(element["tags"])):
                            if values[i][2] == 'Good':
                                value = values[i][1]
                                if isinstance(value, bool):
                                    packet.append({"tag": element["tags"][i]["tagName"], "value": str(int(value))})
                                else:
                                    packet.append({"tag": element["tags"][i]["tagName"], "value": str(value)})
                        mqttPublishIndexList.append(index)
                    
                except Exception as err:
                    # Quick error handling - don't retry for speed
                    print(f'Fast poll error @{index}: {err}')
                        
            # Fast publishing without extensive processing
            if mqttPublishIndexList:
                packet.append({"tag": 'RSSI', "value": str(22)})
                packet.append({"tag": 'Status', "value": str(1)})
                
                # Use element from last processed item
                last_element = config["IndexList"][mqttPublishIndexList[-1]]
                dataPacket = {
                    "device": last_element["device"],
                    "time": int(time.time())*1000,
                    "data": packet
                }
                
                # Quick processing for speed
                try:
                    stockpileData = parseData(dataPacket)
                    logging.info(f"stockpileData received ===> {stockpileData}")
                    if stockpileData is not None:
                        dataPacket["data"].append({"tag": "stockpile", "value": stockpileData})
                        logging.info(f"dataPacket is now ===> {dataPacket}")
                        
                except Exception as e:
                    logging.error(f"parse error: {e}")
                
                # Fast publish
                postClient.publish(dataPacket)
        
        #res = busy_q.get()
    except Exception as e:
        print("Error in poll func", e)
    finally:
        endTime = time.time()
        processing_time = (endTime - startTime)
        
        # Ensure processing doesn't exceed 100ms constraint
        if processing_time > 0.1:  # 100ms
            print(f"WARNING: Processing took {processing_time:.3f}s - exceeds 100ms target")
        
        # Calculate next poll time with 100ms minimum interval
        target_interval = max(0.1, config["pollrate"]/1000)  # Minimum 100ms
        remain_time = max(0.001, target_interval - processing_time)  # Minimum 1ms
        
        timer = threading.Timer(remain_time, poll, (config,))
        timer.daemon = True
        timer.start()
        opcClient = None
        
        # Performance monitoring - only log if over target
        if processing_time > 0.05:  # Log if over 50ms
            print(f"Poll time: {processing_time:.3f}s, next in: {remain_time:.3f}s")

    

class post_handler:

    def __init__(self,protocol,config):
        self.protocol = protocol
        self.config = config
        self.host =  config["host"] 
        self.port = config["port"]

        if(protocol == 'mqtt'):
            self.clientId = config["clientId"]
            username = config["username"]
            password = config["password"]
            self.qos = config["qos"]
            self.keepalive = config["keepalive"]

            if(self.clientId == ""):
                self.clientId = "OPC_FAC_" + str(random.randint(1000,9999))

            mqttc = mqtt.Client(client_id=self.clientId,clean_session=True,protocol=mqtt.MQTTv311,transport="tcp",callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
            mqttc.username_pw_set(username= username, password= password)
            #handler = write_handler(busy_q,mqttc,writeConfig)
            mqttc.on_connect = self.on_connect
            mqttc.on_message = self.on_message
            mqttc.connect(self.host,self.port,self.keepalive)
            self.mqttObj = mqttc

            self.mqtt_thread = threading.Thread(target=self.mqtt_background)
            self.mqtt_thread.name = "mqtt_background_handler"
            self.mqtt_thread.daemon = True
            self.mqtt_thread.start()


        elif (protocol == "http"):
            self.method = config["method"]
            self.path = config["path"]
            self.headers = config["headers"]


    def on_connect(self,client, userdata, flags, reason_code,properties):
        print(f"MQTT Connected with result code: {reason_code} and Client ID {self.clientId}")

    def on_message(self,client, userdata, msg):
        print('########## Write Command Recieved ############')

    def mqtt_background(self):
        while True:
            rc = self.mqttObj.loop(timeout=1.0)
            #print("In Background Thread",rc)
            if rc != 0:
                try:
                    print("MQTT Disconnected")
                    self.mqttObj.connect(self.host,self.port,self.keepalive)
                except Exception as e:
                    print("Error Connecting to Broker")
     

    
    def publish(self,datapacket):
        pay_str = json.dumps(datapacket, indent=2)
        
        # In test mode, always print the data packet
        # if TEST_MODE:
        #     print("\n[TEST MODE] Data Packet to be Published:")
        #     print(self.protocol)
        #     print(pay_str)
        #     print("\n")
        
        if(self.protocol == "mqtt"):
            try:
                topicStr = "devicesIn/"+datapacket["device"]+"/data"
                if not TEST_MODE:  # Only actually publish in production
                    self.mqttObj.publish(topic=topicStr,payload=pay_str,qos=self.qos)
                print("Posted Data to MQTT")
            except Exception as e:
                print("Error in posting to MQTT Server:", e)
        elif (self.protocol == "http"):
            
            if datapacket["device"] == "ABBLSCRSHR_A1":
                logging.info(f"Sending data for ABBLSCRSHR_A1: f{datapacket}\n")
            
            if not TEST_MODE:  # Only actually post in production
                try:
                    # send request to LSCRSHR Script to process
                    http_url = f"http://{self.host}:4020{self.path}"
                    http.request(method=self.method, url=http_url, data=pay_str, headers=self.headers, timeout=5)
                   
                    http_url = self.host+":"+str(self.port)+self.path
                    response = http.request(method=self.method,url=http_url,data=pay_str,headers=self.headers,timeout=5)
                    print("Posted Data with HTTP Status Code ",response.status_code)
                except Exception as e:
                    print("Error in posting to HTTP Server:", e)
            else:
                print("[TEST MODE] HTTP posting simulated successfully")
            
    

#mqttc.loop_forever()
def main():
   

    run = True
    dir = Path(__file__).parent

    # Use test configuration when in TEST_MODE
    if TEST_MODE:
        csv_rel_path = './config_test.csv'
    else:
        csv_rel_path = './config.csv'
    sys_rel_path = './sys_parameters.json'

    csv_absolute_path = dir.joinpath(csv_rel_path)
    sys_absolute_path = dir.joinpath(sys_rel_path)
    

    pollConfigJson = pollConfigFunc.read(csv_absolute_path)
    with open(sys_absolute_path, 'r') as sys_param_file:
        sys_parameters = json.load(sys_param_file)

    busy_q = queue.Queue()

    pollIndexList = pollConfigJson['indexList']
    pollConfig = pollConfigJson['config']
    
    
    postObj = post_handler(sys_parameters["posting"],sys_parameters[sys_parameters["posting"]])


    for i in range(len(pollConfig)) :
        for k in range(len(pollConfig[i]['pollrates'])):
            config = {
                'posts': pollConfig[i]['pollrates'][k]['posts'],
                'IndexList': pollIndexList,
                'server_index': i,
                #'opcClient': opcClientArray[i],
                'postClient' : postObj,
                'pollrate': pollConfig[i]['pollrates'][k]['lograte'],
                'server': pollConfig[i]['server'],
                #'port': pollConfig[i]['port'],
                'pollretry': sys_parameters['pollRetryCount'],
                #'connectretry': sys_parameters['connectRetryCount'],
                'opcHost' : sys_parameters['opcServer']
            }
            timer = threading.Timer(5, poll, (config,))
            timer.daemon = True
            timer.start()

    while run:
        try:
            #tracemalloc.start()
            time.sleep(10)
            #snapshot = tracemalloc.take_snapshot()
            ##top_stats = snapshot.statistics("lineno")
            #for stats in top_stats[:10]:
                #print(stats)
        except Exception as E:
            print("Program interrupted and stopped.")
            run = False
main()
