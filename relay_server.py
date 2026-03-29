"""
Mini AnyDesk - Internet Relay Server
Mr. Dhaliwal Creation v2.0

Run this on a VPS / cloud server (e.g. AWS, DigitalOcean, Railway, Render)
This server acts as a broker + data relay between Host and Viewer.

PORT: 7070 (open this in your VPS firewall)

Commands to run on server:
    pip install -r requirements_server.txt
    python relay_server.py
"""

import asyncio
import json
import struct
import time
import logging
import random
import string
import sys

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger("relay")

RELAY_PORT = 7070
MAX_SESSIONS = 100
SESSION_TIMEOUT = 3600   # 1 hour idle timeout

# id -> session_info
sessions = {}

def gen_id():
    """Generate a unique 9-digit ID like 123-456-789"""
    while True:
        raw = "".join(random.choices(string.digits, k=9))
        rid = f"{raw[:3]}-{raw[3:6]}-{raw[6:]}"
        if rid not in sessions:
            return rid


async def read_msg(reader: asyncio.StreamReader) -> bytes:
    header = await reader.readexactly(4)
    length = struct.unpack(">I", header)[0]
    if length > 10 * 1024 * 1024:   # 10MB safety limit
        raise ValueError(f"Packet too large: {length}")
    return await reader.readexactly(length)


async def write_msg(writer: asyncio.StreamWriter, data: bytes):
    writer.write(struct.pack(">I", len(data)) + data)
    await writer.drain()


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    addr = writer.get_extra_info("peername")
    client_id = None

    try:
        # Step 1: Receive hello
        raw = await asyncio.wait_for(read_msg(reader), timeout=15)
        hello = json.loads(raw.decode())
        role = hello.get("role")   # "host" or "viewer"

        if role == "host":
            # Host registers and gets an ID
            client_id = gen_id()
            sessions[client_id] = {
                "host_reader": reader,
                "host_writer": writer,
                "viewer_reader": None,
                "viewer_writer": None,
                "created": time.time(),
                "connected": False,
                "host_addr": addr[0],
            }
            log.info(f"[HOST] {addr[0]} registered as {client_id}")
            await write_msg(writer, json.dumps({
                "status": "registered",
                "id": client_id
            }).encode())

            # Wait for a viewer to join, then relay
            await host_wait_loop(client_id, reader, writer)

        elif role == "viewer":
            target_id = hello.get("id", "").strip()
            if target_id not in sessions:
                await write_msg(writer, json.dumps({
                    "status": "error",
                    "msg": "ID not found. Make sure the host is online."
                }).encode())
                return

            sess = sessions[target_id]
            if sess["connected"]:
                await write_msg(writer, json.dumps({
                    "status": "error",
                    "msg": "Session already has a viewer."
                }).encode())
                return

            sess["viewer_reader"] = reader
            sess["viewer_writer"] = writer
            sess["connected"] = True
            client_id = target_id
            log.info(f"[VIEWER] {addr[0]} joined session {target_id}")

            # Tell viewer: ok
            await write_msg(writer, json.dumps({"status": "ok"}).encode())

            # Tell host: viewer joined
            await write_msg(sess["host_writer"], json.dumps({
                "type": "viewer_joined",
                "viewer_ip": addr[0]
            }).encode())

            # Start bidirectional relay
            await relay_loop(target_id)

        else:
            await write_msg(writer, json.dumps({"status": "error", "msg": "Invalid role"}).encode())

    except asyncio.IncompleteReadError:
        pass
    except asyncio.TimeoutError:
        log.warning(f"Timeout from {addr}")
    except Exception as e:
        log.error(f"Error from {addr}: {e}")
    finally:
        if client_id and client_id in sessions:
            sess = sessions[client_id]
            # Notify other party
            try:
                if role == "host" and sess.get("viewer_writer"):
                    await write_msg(sess["viewer_writer"],
                                    json.dumps({"type": "disconnect", "reason": "Host disconnected"}).encode())
                elif role == "viewer" and sess.get("host_writer"):
                    await write_msg(sess["host_writer"],
                                    json.dumps({"type": "viewer_left"}).encode())
            except Exception:
                pass
            del sessions[client_id]
            log.info(f"Session {client_id} removed")
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def host_wait_loop(session_id, reader, writer):
    """Host stays connected, waiting for commands or viewer to join."""
    while session_id in sessions:
        try:
            raw = await asyncio.wait_for(read_msg(reader), timeout=SESSION_TIMEOUT)
            pkt = json.loads(raw.decode())
            # Pass to viewer if connected
            sess = sessions.get(session_id)
            if sess and sess.get("viewer_writer"):
                await write_msg(sess["viewer_writer"], raw)
        except asyncio.TimeoutError:
            break
        except Exception:
            break


async def relay_loop(session_id):
    """Bidirectional relay between host and viewer."""
    sess = sessions.get(session_id)
    if not sess:
        return

    host_r = sess["host_reader"]
    host_w = sess["host_writer"]
    viewer_r = sess["viewer_reader"]
    viewer_w = sess["viewer_writer"]

    async def pipe(src_reader, dst_writer, label):
        try:
            while session_id in sessions:
                data = await asyncio.wait_for(read_msg(src_reader), timeout=60)
                if not data:
                    break
                await write_msg(dst_writer, data)
        except Exception as e:
            log.debug(f"Pipe {label} ended: {e}")

    # Run both directions concurrently
    await asyncio.gather(
        pipe(host_r, viewer_w, "host→viewer"),
        pipe(viewer_r, host_w, "viewer→host"),
        return_exceptions=True
    )


async def cleanup_stale():
    """Remove sessions older than SESSION_TIMEOUT."""
    while True:
        await asyncio.sleep(60)
        now = time.time()
        stale = [k for k, v in sessions.items()
                 if now - v["created"] > SESSION_TIMEOUT]
        for k in stale:
            del sessions[k]
            log.info(f"Cleaned stale session {k}")


async def main():
    server = await asyncio.start_server(handle_client, "0.0.0.0", RELAY_PORT)
    addrs = ", ".join(str(s.getsockname()) for s in server.sockets)
    log.info("=" * 50)
    log.info("  Mini AnyDesk Relay Server - Mr. Dhaliwal Creation")
    log.info(f"  Listening on {addrs}")
    log.info(f"  Max sessions: {MAX_SESSIONS}")
    log.info("=" * 50)

    asyncio.create_task(cleanup_stale())

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Server stopped.")
