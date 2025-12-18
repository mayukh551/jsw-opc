import json
import time
import traceback
# from redis import Redis
import asyncio
from typing import Final
from bson import ObjectId
import paho.mqtt.client as mqtt
import logging
from datetime import datetime
from jsonFileReader import JSONFileHandler

# Configure logging
logging.basicConfig(
    filename='pile_transactions.log',
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

tranx_no = 0

DISCONNECT = 'Disconnected'
inputSensorTags = ['D0', 'D3']
# redis_client = Redis(db = 7, decode_responses=True)
fileName = 'ABBLSCRSHR_A1_cache.json'

devices = ['ABBLSCRSHR_A1']  

def timestamp_diff_minutes(timestamp1_ms: int, timestamp2_ms: int) -> int:
    diff_ms = abs(timestamp1_ms - timestamp2_ms)
    diff_minutes = diff_ms / (1000 * 60)
    return diff_minutes

def handlePileTransaction(data) -> dict:
    
    global tranx_no
    
    try:
    
        # Log the received data
        try:
            # Convert ObjectId to string for JSON serialization if present
            log_data = {}
            for key, value in data.items():
                if key == 'new':
                    tranx_no = tranx_no + 1
                
                log_data[key] = value
            
            log_data['key'] = tranx_no
            logging.info(f"Received data: {json.dumps(log_data)}")
        except Exception as e:
            logging.error(f"Error logging data: {str(e)} - Raw data: {data}")
            
        # creating new transaction
        if data.get('new'): 
            return dict(
                _id=ObjectId(),
                pile_id=data['pileID'],
                status=data['status'],
                start_time=data['time']
            )
            
        # close current pile transaction
            
        # if disconnect, we need docID and status to be disconnected
        if data['pileID'] == DISCONNECT:
            return dict(
                _id=data['docID'],
                pile_id=data['pileID'],
                status=DISCONNECT,
                end_time=data['time']
            )
            
        # if normal pile, we need just the end Time, and updated status
        return dict(
            pile_id=data['pileID'],
            status="Completed",
            end_time=data['time']
        )
            
    except Exception as e:
        error_info = traceback.format_exc()
        print(f"Error occurred at {datetime.now()}")
        print(f"Error type: {type(e).__name__}")
        print(f"Error message: {str(e)}")
        print("Full traceback:")
        print(error_info)
    

def create_id(D0: int, D3: int) -> str:
   
    pile1_counter_value = JSONFileHandler.read(filename='pile_s1_counter.json')
    pile2_counter_value = JSONFileHandler.read(filename='pile_s2_counter.json')

    pile1_counter = int(pile1_counter_value["count"]) + 1 if pile1_counter_value is not None else 1
    pile2_counter = int(pile2_counter_value["count"]) + 1 if pile2_counter_value is not None else 1
    
    if D0 == 1 and D3 == 0:
        JSONFileHandler.write('pile_s1_counter.json', { "count": pile1_counter }, indent=2)
    else:
        JSONFileHandler.write('pile_s2_counter.json', { "count": pile2_counter }, indent=2)
    
    return f"Pile_S1_{pile1_counter}" if D0 == 1 and D3 == 0 else f"Pile_S2_{pile2_counter}"

def process_data(message) -> dict | None:
    try:

        data_packet = json.loads(message)

        if data_packet.get('processed'):
            return

        device = data_packet['device']

        if device not in devices:
            return
        
        cached_data_packet = JSONFileHandler.read(fileName)
        print('get Cache ===>', cached_data_packet)
        window = []
        
        if cached_data_packet:
            window = cached_data_packet['window']
        
        for item in data_packet['data']:
            if item['tag'] in inputSensorTags:
                item['value'] = int(item['value']) if item['value'] else 0

        print("ABBLSCRSHR_A1 Data packet received ====>", data_packet)

        pile_id = None
        has_pile_changed = False
        new_stockpile = close_stockpile = None

        redis_payload = {}

        D0_tag = next((item for item in data_packet['data'] if item['tag'] == 'D0'), None)
        D3_tag = next((item for item in data_packet['data'] if item['tag'] == 'D3'), None)
        print(D0_tag, D3_tag)
        if not D0_tag or not D3_tag:
            return None

        D0 = D0_tag['value']
        D3 = D3_tag['value']
        
        print(f'D0: {D0}, D3: {D3}')

        if not cached_data_packet:
            redis_payload = {
                'time': data_packet['time'],
                'window': json.dumps([{'time': data_packet['time'], 'D0': D0, 'D3': D3}]),
                'D0': D0,
                'D3': D3
            }
        elif cached_data_packet and 'pileID' not in cached_data_packet:
            window = json.loads(cached_data_packet['window'])
            window.append({'time': data_packet['time'], 'D0': D0, 'D3': D3})

            redis_payload = {
                'time': data_packet['time'],
                'window': json.dumps(window),
                'D0': D0,
                'D3': D3,
            }

            if len(window) == 15:
                print('first pile created')
                pile_id = create_id(D0, D3)
                new_stockpile = handlePileTransaction({'pileID': pile_id, 'new': True, 'status': 'Running', 'time': window[6]['time']})
                redis_payload['pileID'] = pile_id
                redis_payload['status'] = 'Running'
                has_pile_changed = True

        elif cached_data_packet and 'pileID' in cached_data_packet:
            redis_payload = dict(cached_data_packet)
            window = json.loads(cached_data_packet['window'])
            status = cached_data_packet['status']
            pile_id = cached_data_packet['pileID']

            window.pop(0)
            window.append({'time': data_packet['time'], 'D0': D0, 'D3': D3})

            dp7_time = window[6]['time']
            dp8_time = window[7]['time']

            if timestamp_diff_minutes(dp7_time, dp8_time) >= 30:
                close_stockpile = handlePileTransaction({'pileID': cached_data_packet['pileID'], 'close': True, 'time': dp7_time})

                pile_id = DISCONNECT
                status = DISCONNECT

                new_stockpile = handlePileTransaction({'pileID': pile_id, 'new': True, 'status': status, 'time': dp7_time})

                redis_payload.update({
                    'time': data_packet['time'],
                    'window': json.dumps(window),
                    'D0': D0,
                    'D3': D3,
                    'pileID': pile_id,
                    'status': status,
                    'disconnect': str(new_stockpile['_id'])
                })

                has_pile_changed = True

            else:
                D0_map = [dp['D0'] for dp in window]
                D3_map = [dp['D3'] for dp in window]

                is_prev_same_as_now = float(cached_data_packet['D0']) == D0 and float(cached_data_packet['D3']) == D3

                do_check = cached_data_packet['pileID'] == DISCONNECT

                if (not is_prev_same_as_now or do_check) and all(val == 1 for val in D0_map) and all(val == 0 for val in D3_map):
                    pile_id = create_id(1, 0)
                    status = 'Running'
                    has_pile_changed = True

                elif (not is_prev_same_as_now or do_check) and all(val == 0 for val in D0_map) and all(val == 1 for val in D3_map):
                    pile_id = create_id(0, 1)
                    status = 'Running'
                    has_pile_changed = True

                if has_pile_changed:
                    payload = {'pileID': cached_data_packet['pileID'], 'close': True, 'time': dp7_time}

                    if cached_data_packet['pileID'] == DISCONNECT:
                        payload['docID'] = cached_data_packet['disconnect']
                        redis_payload.pop('disconnect', None)

                    close_stockpile = handlePileTransaction(payload)
                    logging.info(f"close_stockpile value ===> {close_stockpile}")

                    new_stockpile = handlePileTransaction({'pileID': pile_id, 'new': True, 'status': status, 'time': dp7_time})
                    logging.info(f"new_stockpile value ===> {new_stockpile}")

                    redis_payload.update({
                        'pileID': pile_id,
                        'status': status,
                        'D0': D0,
                        'D3': D3,
                        'time': data_packet['time'],
                        'window': json.dumps(window),
                        'pileChange': {
                            "hasPileChanged": True,
                            "pileStartTime": dp7_time
                        }
                    })

                else:
                    redis_payload['window'] = json.dumps(window)


        isCacheSaved = JSONFileHandler.write(filename=fileName, data=redis_payload, indent=2)
        
        if isCacheSaved is False:
            raise Exception("Cache not saved!")
        
        # return this
        if new_stockpile is not None or close_stockpile is not None:
            logging.info(f"Result ===> {json.dumps(dict( new_stockpile=new_stockpile, close_stockpile=close_stockpile ))}")
            logging.info("\n************************\n")
            
        return None if new_stockpile is None and close_stockpile is None else dict(
            new_stockpile=new_stockpile,
            close_stockpile=close_stockpile
        )

    except Exception as e:
        error_info = traceback.format_exc()
        print(f"Error occurred at {datetime.now()}")
        print(f"Error type: {type(e).__name__}")
        print(f"Error message: {str(e)}")
        print("Full traceback:")
        print(error_info)

def on_connect(client, userdata, flags, rc):
    print("Connected to MQTT!")
    for device in devices:
        data_topic = f"devicesIn/{device}/data"
        client.subscribe(data_topic)
        print(f"Subscribed to {data_topic}")

def on_message(client, userdata, msg):
    # asyncio.run(process_data(msg.payload.decode('utf-8')))
    process_data(msg.payload.decode('utf-8'))

mqtt_config = {
    'client_id': f'JSW_Stockpile_Parser_{int(time.time())}',
    'host': 'localhost',
    'port': 1883
    # more config options as needed
}

client = mqtt.Client(client_id=mqtt_config['client_id'])
client.on_connect = on_connect
client.on_message = on_message

client.connect(mqtt_config['host'], mqtt_config['port'], 60)

client.loop_forever()