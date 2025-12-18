import os, time

def ObjectId():
    # 4 bytes timestamp + 8 random bytes = 12-byte ID, hex-encoded
    return (int(time.time()).to_bytes(4, 'big') + os.urandom(8)).hex()

print(ObjectId())