"""
Mini AnyDesk - Relay Server (Render.com compatible)
Mr. Dhaliwal Creation v2.1
"""

import asyncio
import json
import struct
import time
import logging
import random
import string
import os
from http.server import HTTPServer, BaseHTTPRequestHandler
import threading

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("relay")

HTTP_PORT  = int(os.environ.get("PORT", 8080))
RELAY_PORT = 7070
sessions = {}

def gen_id():
    while True:
        raw = "".join(random.choices(string.digits, k=9))
        rid = f"{raw[:3]}-{raw[3:6]}-{raw[6:]}"
        if rid not in sessions:
            return rid

class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"Mini AnyDesk Relay OK")
    def log_message(self, *args):
        pass

def start_http():
    server = HTTPServer(("0.0.0.0", HTTP_PORT), HealthHandler)
    log.info(f"Health check HTTP on port {HTTP_PORT}")
    server.serve_forever()

async def read_msg(reader):
    header = await reader.readexactly(4)
    length = struct.unpack(">I", header)[0]
    if length > 10 * 1024 * 1024:
        raise ValueError(f"Too large: {length}")
    return await reader.readexactly(length)

async def write_msg(writer, data: bytes):
    writer.write(struct.pack(">I", len(data)) + data)
    await writer.drain()

async def handle_client(reader, writer):
    addr = writer.get_extra_info("peername")
    client_id = None
    role = None
    try:
        raw = await asyncio.wait_for(read_msg(reader), timeout=15)
        hello = json.loads(raw.decode())
        role = hello.get("role")

        if role == "host":
            client_id = gen_id()
            sessions[client_id] = {"host_reader": reader, "host_writer": writer, "viewer_reader": None, "viewer_writer": None, "created": time.time(), "connected": False}
            log.info(f"[HOST] {addr[0]} -> ID: {client_id}")
            await write_msg(writer, json.dumps({"status": "registered", "id": client_id}).encode())
            await host_loop(client_id, reader, writer)

        elif role == "viewer":
            target_id = hello.get("id", "").strip()
            if target_id not in sessions:
                await write_msg(writer, json.dumps({"status": "error", "msg": "ID not found. Make sure host is online."}).encode())
                return
            sess = sessions[target_id]
            if sess["connected"]:
                await write_msg(writer, json.dumps({"status": "error", "msg": "Session busy."}).encode())
                return
            sess["viewer_reader"] = reader
            sess["viewer_writer"] = writer
            sess["connected"] = True
            client_id = target_id
            log.info(f"[VIEWER] {addr[0]} joined {target_id}")
            await write_msg(writer, json.dumps({"status": "ok"}).encode())
            await write_msg(sess["host_writer"], json.dumps({"type": "viewer_joined", "viewer_ip": addr[0]}).encode())
            await relay_loop(target_id)
        else:
            await write_msg(writer, json.dumps({"status": "error", "msg": "Invalid role"}).encode())

    except asyncio.IncompleteReadError:
        pass
    except asyncio.TimeoutError:
        log.warning(f"Timeout: {addr}")
    except Exception as e:
        log.error(f"Error {addr}: {e}")
    finally:
        if client_id and client_id in sessions:
            sess = sessions[client_id]
            try:
                if role == "host" and sess.get("viewer_writer"):
                    await write_msg(sess["viewer_writer"], json.dumps({"type": "disconnect"}).encode())
                elif role == "viewer" and sess.get("host_writer"):
                    await write_msg(sess["host_writer"], json.dumps({"type": "viewer_left"}).encode())
            except Exception:
                pass
            del sessions[client_id]
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

async def host_loop(session_id, reader, writer):
    while session_id in sessions:
        try:
            raw = await asyncio.wait_for(read_msg(reader), timeout=3600)
            sess = sessions.get(session_id)
            if sess and sess.get("viewer_writer"):
                await write_msg(sess["viewer_writer"], raw)
        except Exception:
            break

async def relay_loop(session_id):
    sess = sessions.get(session_id)
    if not sess:
        return
    async def pipe(src, dst, label):
        try:
            while session_id in sessions:
                data = await asyncio.wait_for(read_msg(src), timeout=60)
                if not data:
                    break
                await write_msg(dst, data)
        except Exception as e:
            log.debug(f"Pipe {label}: {e}")
    await asyncio.gather(pipe(sess["host_reader"], sess["viewer_writer"], "H->V"), pipe(sess["viewer_reader"], sess["host_writer"], "V->H"), return_exceptions=True)

async def cleanup():
    while True:
        await asyncio.sleep(60)
        now = time.time()
        stale = [k for k, v in sessions.items() if now - v["created"] > 3600]
        for k in stale:
            del sessions[k]

async def main():
    threading.Thread(target=start_http, daemon=True).start()
    server = await asyncio.start_server(handle_client, "0.0.0.0", RELAY_PORT)
    log.info(f"Relay TCP:{RELAY_PORT}  Health HTTP:{HTTP_PORT}")
    asyncio.create_task(cleanup())
    async with server:
        await server.serve_forever()

if __name__ == "__main__":
    asyncio.run(main())
