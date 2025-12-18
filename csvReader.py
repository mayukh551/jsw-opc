import csv
import json

def read(csvFilePath):
    csvJson = []

    with open(csvFilePath, 'r') as file:
        reader = csv.DictReader(file)
        csvJson = list(reader)

    finalJson = convert(csvJson)
    return finalJson

def convert(inputJson):
    package1 = []
    package2 = []

    noOfIps = 0
    noOfPosts = 0
    noOfPollRates = 0
    finalJson = {}
    k = 0
    package2.append({
        "server": inputJson[0]["server"],
        "port": inputJson[0]["port"],
        "pollrates": [{
            "lograte": int(inputJson[0]["lograte"]),
            "posts": [{
                "devId": inputJson[0]["device"],
                "slaveId" : 0,
                "indexes": [0]
            }]
        }]
    })

    package1.append({
        "device": inputJson[0]["device"],
        "sid": 0,
        "address": [inputJson[0]["address"]],
        "len": 0,
        "server_index": 0,
        "fncode": inputJson[0]["fcode"],
        "lograte": int(inputJson[0]["lograte"]),
        "index": k,
        "tags": [{
            "leng": 0,
            "tagName": inputJson[0]["tag"],
            "byteOrder": inputJson[0]["byteorder"],
            "dataType": inputJson[0]["datatype"],
            "resolution": int(inputJson[0]["resolution"])
        }]
    })

    nextAddr = 0
    currIndexLen = 0

    for i in range(1, len(inputJson)):
        newIndexFlag = 0
        currIndexLen =0

        if inputJson[i]["server"] != package2[noOfIps]["server"]:
            k += 1
            noOfIps += 1
            noOfPosts = 0
            noOfPollRates = 0
            newIndexFlag = 1
            currIndexLen = 0
            package2.append({
                "server": inputJson[i]["server"],
                "port": inputJson[i]["port"],
                "pollrates": [{
                    "lograte": int(inputJson[i]["lograte"]),
                    "posts": [{
                        "devId": inputJson[i]["device"],
                        "slaveId" : 0,
                        "indexes": [k]
                    }]
                }]
            })
        elif int(inputJson[i]["lograte"]) != package1[k]["lograte"]:
            k += 1
            noOfPosts = 0
            newIndexFlag = 1
            currIndexLen = 0
            package2[noOfIps]["pollrates"].append({
                "lograte": int(inputJson[i]["lograte"]),
                "posts": [{
                    "devId": inputJson[i]["device"],
                    "slaveId" : 0,
                    "indexes": [k]
                }]
            })
            noOfPollRates += 1
        elif inputJson[i]["device"] != package1[k]["device"]:
            k += 1
            newIndexFlag = 1
            currIndexLen = 0
            package2[noOfIps]["pollrates"][noOfPollRates]["posts"].append({
                "devId": inputJson[i]["device"],
                "slaveId" : 0,
                "indexes": [k]
            })
            noOfPosts += 1
        elif currIndexLen > 125:
            k += 1
            currIndexLen = 0
            newIndexFlag = 1
            package2[noOfIps]["pollrates"][noOfPollRates]["posts"][noOfPosts]["indexes"].append(k)

        if newIndexFlag == 1:
            package1.append({
                "device": inputJson[i]["device"],
                "sid": 0,
                "address": [inputJson[i]["address"]],
                "len": 0,
                "server_index": noOfIps,
                "fncode": inputJson[i]["fcode"],
                "lograte": int(inputJson[i]["lograte"]),
                "index": k,
                "tags": [{
                    "leng": 0,
                    "tagName": inputJson[i]["tag"],
                    "byteOrder": inputJson[i]["byteorder"],
                    "dataType": inputJson[i]["datatype"],
                    "resolution": int(inputJson[i]["resolution"])
                }]
            })
        else:
            package1[k]["address"].append(inputJson[i]["address"])
            package1[k]["tags"].append({
                "leng": 0,
                "tagName": inputJson[i]["tag"],
                "byteOrder": inputJson[i]["byteorder"],
                "dataType": inputJson[i]["datatype"],
                "resolution": int(inputJson[i]["resolution"])
            })


    finalJson = {"config": package2, "indexList": package1}
    
    with open("OPC_config.json", "w") as file:
        json.dump(finalJson, file)

    return finalJson

read("./config.csv")

# Usage
# finalJson = read('config_test.csv')
