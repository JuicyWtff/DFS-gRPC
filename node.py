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

def broadcast_file_entry(filename: str, node: str, file_size: int):
    entry = storage_pb2.FileEntry(filename=filename, node=node, file_size=file_size)
    with lock:
        peer_list =  list(peers)
    for p in peer_list:
        try:
            stub = make_stub(p)
            stub.SyncFileEntry(entry, timeout=3)
        except Exception:
            pass


def find_best_node(file_size: int) -> str | None:
    candidates = []

    with lock:
        peer_list = list(peers)

    results ={}
    result_lock = threading.Lock()

    def check_peer(addr):
        try: 
            stub =  make_stub(addr)
            resp = stub.CheckCapacity(storage_pb2.CapacityRequest(file_size_bytes=file_size), timeout=3)
            
            if resp.available:
                with result_lock:
                    results[addr] = resp.free_space_bytes
        except Exception:
            pass
    
    threads=[]
    for p in peer_list:
        t = threading.Thread(target=check_peer, args=(p,))
        t.start()
        threads.append(t)

    for t in threads:
        t.join(timeout=5)
    
    if not results:
        return None
    
    best = max(results, key=results.get)
    return best


def upload_to_peer(address: str, filename: str, file_bytes: bytes) -> bool:
    try:
        stub = make_stub(address)
        def chunk_generator():
            first = True
            for i in range(0, len(file_bytes), CHUNK_SIZE):
                chunk = storage_pb2.FileChunk(filename=filename if first else "", content=file_bytes[i:i + CHUNK_SIZE])
                yield chunk
                first = False

        resp = stub.Upload(chunk_generator(), timeout=30)
        return resp.success
    except Exception as e:
        print(f"[ERROR] Fallo subiendo a {address}: {e}")
        return False
    
def join_network(seed_address: str):
    try:
        stub = make_stub(seed_address)

        resp = stub.RegisterPeer(storage_pb2.PeerInfo(address = MY_GRPC_ADDR), timeout=3)

        with lock:
            for addr in resp.addresses:
                if addr and addr != MY_GRPC_ADDR:
                    peers.add(addr)
            peers.add(seed_address)

        print(f"Conectado via {seed_address}")
        with lock:
            print(f"Peers conocidos: {peers}")

        with lock:
            peer_list = list(peers)

        for p in peer_list:
            if p == seed_address:
                continue
            try:
                s = make_stub(p)
                s.RegisterPeer(storage_pb2.PeerInfo(address=MY_GRPC_ADDR), timeout=2)
                print(f"Anunciado a {p}")
            except Exception:
                print(f"No se pudo anunciar a {p}")


        idx = stub.GetIndex(storage_pb2.Empty(), timeout=3)
        with lock:
            for entry in idx.entries:
                file_index[entry.filename] = {
                    "node": entry.node,
                    "file_size": entry.file_size
                }

        print(f"ÍNDICE Sincronizado: {list(file_index.keys())}")
    
    except Exception as e:
        print(f"ERROR No se pudo conectar al seed {seed_address}: {e}")

