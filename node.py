import os
import sys
import io
import time
import threading
import grpc
from concurrent import futures

from flask import Flask, render_template, request, send_file, redirect, url_for, jsonify

import storage_pb2
import storage_pb2_grpc

import socket 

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

def get_my_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


#SERVIDOR GRPC

class StorageServicer (storage_pb2_grpc.StorageServiceServicer):

    def Ping(self, request, context):
        return storage_pb2.HealthCheck(alive=True, node_id=NODE_NAME)

    def RegisterPeer(self, request, context):
        addr = request.address
        if addr and addr != MY_GRPC_ADDR:
            with lock:
                peers.add(addr)
            print(f"Peer registrado: {addr}")
        with lock:
            known = list(peers | {MY_GRPC_ADDR})
        return storage_pb2.PeerList(addresses=known)
    
    def GetIndex(self, request, context):
        with lock:
            entries = [
                storage_pb2.FileEntry(
                    filename=fn,
                    node=info["node"],
                    file_size=info["file_size"]
                )
                for fn, info in file_index.items()
            ]
        return storage_pb2.FileIndex(entries=entries)
    
    def SyncFileEntry(self, request, context):
        with lock:
            file_index[request.filename] = {
                "node": request.node,
                "file_size": request.file_size
            }
        print(f"ÍNDICE Sincronizado: {request.filename} → {request.node}")
        return storage_pb2.SyncAck(ok=True)
    
    def CheckCapacity(self, request, context):
        free = get_free_space()
        available = free >= request.file_size_bytes
        return storage_pb2.CapacityResponse(
            available=available,
            free_space_bytes=free
        )
    
    def Upload(self, request_iterator, context):
        data = bytearray()
        filename =""
        
        for chunk in request_iterator:
            if chunk.filename:
                filename = chunk.filename
            if chunk.content:
                data.extend(chunk.content)

        if not filename:
            return storage_pb2.UploadStatus(
                message="No filename provided", success=False
            )
        if len(data) > get_free_space():
            return storage_pb2.UploadStatus(message="Not enough space", success=False)

        path = os.path.join(STORAGE_DIR, filename)
        with open(path, "wb") as f:
            f.write(data)
        print(f"ARCHIVO Guardado: {filename} ({len(data)} bytes)")
        return storage_pb2.UploadStatus(message="OK", success=True)
    
    def Download(self, request, context):
        path = os.path.join(STORAGE_DIR, request.filename)
        if not os.path.exists(path):
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details(f"{request.filename} not found")
            return
        
        with open(path, "rb") as f:
            while True:
                piece = f.read(CHUNK_SIZE)
                if not piece:
                    break
                yield storage_pb2.FileChunk(content= piece)


#INTERFAZ WEB
app = Flask(__name__)

@app.route("/")
def index():
    with lock:
        files = dict(file_index)
        node_list = [MY_GRPC_ADDR] + [p for p in peers if p != MY_GRPC_ADDR]
    return render_template("index.html", files=files, nodes=node_list)

@app.route("/status")
def status():
    with lock:
        node_list = [MY_GRPC_ADDR] + list(peers)
    result = {}
    for node in node_list:
        if node == MY_GRPC_ADDR:
            result[node] = {"alive": True, "free_space": get_free_space()}
        else:
            alive = peer_alive(node)
            free = 0
            if alive:
                try:
                    stub = make_stub(node)
                    resp = stub.CheckCapacity(
                        storage_pb2.CapacityRequest(file_size_bytes=0), timeout=2)
                    free = resp.free_space_bytes
                except Exception:
                    pass
            result[node] = {"alive": alive, "free_space": free}
    return jsonify(result)

@app.route("/upload", methods=["POST"])
def upload():
    if "file" not in request.files:
        return jsonify({"error": "No file part"}), 400

    file = request.files["file"]
    if file.filename == "":
        return jsonify({"error": "No selected file"}), 400

    file_bytes = file.read()
    filename = file.filename
    file_size = len(file_bytes)
    print(f"SUBIDA Archivo: {filename} ({file_size} bytes)")
    print(f"Buscando nodo con espacio...(debug)")

    target_node = find_best_node(file_size)

    if target_node is None:
        print(f"Ningún nodo tiene espacio suficiente(debug)")
        return jsonify({"error": "Ningún nodo tiene espacio suficiente(debug)"}), 507
    
    print(f"Nodo elegido: {target_node} (debug)")

    success = upload_to_peer(target_node, filename, file_bytes)

    if not success:
        return jsonify({"error": f"Fallo al subir"}), 500
    
    with lock:
        file_index[filename] = {"node": target_node, "file_size": file_size}

    broadcast_file_entry(filename, target_node, file_size)

    print(f"Subida con éxito")
    return redirect(url_for("index"))


@app.route("/download/<filename>")
def download(filename):
    with lock:
        info = file_index.get(filename)
    
    if not info:
        return jsonify({"error": "Archivo no encontrado en el índice"}), 404
    
    target_node = info["node"]

    if target_node == MY_GRPC_ADDR:
        local_path = os.path.join(STORAGE_DIR, filename)
        if os.path.exists(local_path):
            return send_file(local_path, as_attachment=True, download_name=filename)
        else:
            return jsonify({"error": "Archivo en índice pero no en disco"}), 500
        
    try:
        stub = make_stub(target_node)
        stream = stub.Download(storage_pb2.DownloadRequest(filename=filename), timeout=30)
        buf = io.BytesIO()
        for chunk in stream:
            buf.write(chunk.content)
        buf.seek(0)
        return send_file(buf, as_attachment=True, download_name=filename)
    except Exception as e:
        print(f"Descarga fallida:{e}")
        return jsonify({
            "error": f"Nodo {target_node} no disponible"
        }),503
    
#ARRANQUE DEL NODO
def start_grpc_server(port: int):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=20))
    storage_pb2_grpc.add_StorageServiceServicer_to_server(StorageServicer(), server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    print(f"[gRPC] Servidor escuchando en puerto {port}")
    return server

if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("Ejemplo: python node.py 50050 8001 50 localhost:50051")
        sys.exit(1)
    
    grpc_port = int(sys.argv[1])
    web_port = int(sys.argv[2])
    storage_mb = int(sys.argv[3])
    seed = sys.argv[4] if len(sys.argv) > 4 else None

    MY_GRPC_ADDR = f"{get_my_ip()}:{grpc_port}"
    MY_WEB_PORT = web_port
    NODE_NAME = f"Nodo_{grpc_port}"
    STORAGE_DIR = f"nodefiles_{grpc_port}"
    STORAGE_LIMIT_BYTES = storage_mb * 1024 * 1024

    os.makedirs(STORAGE_DIR, exist_ok=True)

    grpc_server = start_grpc_server(grpc_port)
    time.sleep(0.5)

    if seed:
        join_network(seed)
    else:
        print("Arrancando como primer nodo de la red")

    app.run(host="0.0.0.0", port=MY_WEB_PORT, debug=False, threaded=True)
