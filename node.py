import os
import sys
import io
import time
import threading
import argparse
import grpc
from concurrent import futures

from flask import Flask, render_template, request, send_file, redirect, url_for, jsonify

import storage_pb2
import storage_pb2_grpc

CHUNK_SIZE = 1024 * 1024  # 1 MB

lock = threading.Lock()
peers: set[str] = set()                    # direcciones "host:grpc_port"
file_index: dict[str, dict] = {}           # {filename: {"node": addr, "file_size": int}}

MY_GRPC_ADDR = ""
MY_WEB_PORT = 0
NODE_NAME = ""
STORAGE_DIR = ""
STORAGE_LIMIT_BYTES = 0

def make_stub(address: str):
    channel = grpc.insecure_channel(address)
    return storage_pb2_grpc.StorageServiceStub(channel)

def peer_alive(address: str)-> bool:
    try:
        stub = make_stub(address)
        resp = stub.Ping(storage_pb2.Empty(), timeout=2)
        return resp.alive 
    except Exception:
        return False
    
def get_alive_peers() -> list[str]:
    with lock:
        peer_list =  list(peers)
    return [p for p in peer_list if peer_alive(p)]

def get_used_space() -> int:
    total = 0
    if os.path.exists(STORAGE_DIR):
        for f in os.listdir(STORAGE_DIR):
            filepath =  os.path.join(STORAGE_DIR,f)
            if os.path.isfile(filepath):
                total += os.path.getsize(filepath)
    return total 

def get_free_space() -> int:
    return STORAGE_LIMIT_BYTES - get_used_space()

#lógica p2p
