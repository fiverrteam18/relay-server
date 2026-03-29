"""
Mini AnyDesk - Relay Server v2.2 (Render Free Tier compatible)
Mr. Dhaliwal Creation
WebSocket-based relay — works on Render free tier (HTTP only)
"""
import asyncio, json, time, logging, random, string, os, struct
import websockets
from websockets.server import serve

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("relay")

PORT = int(os.environ.get("PORT", 8080))
sessions = {}

def gen_id():
    while True:
        raw = "".join(random.choices(string.digits, k=9))
        rid = f"{raw[:3]}-{raw[3:6]}-{raw[6:]}"
        if rid not in sessions:
            return rid

async def handler(ws):
    addr = ws.remote_address
    client_id = None
    role = None
    try:
        raw = await asyncio.wait_for(ws.recv(), timeout=15)
        hello = json.loads(raw)
        role = hello.get("role")

        if role == "host":
            client_id = gen_id()
            sessions[client_id] = {"host": ws, "viewer": None, "created": time.time()}
            log.info(f"[HOST] {addr} -> ID: {client_id}")
            await ws.send(json.dumps({"status": "registered", "id": client_id}))
            # Keep host alive
            async for msg in ws:
                sess = sessions.get(client_id)
                if sess and sess.get("viewer"):
                    try:
                        await sess["viewer"].send(msg)
                    except Exception:
                        pass

        elif role == "viewer":
            target = hello.get("id", "").strip()
            if target not in sessions:
                await ws.send(json.dumps({"status": "error", "msg": "ID not found. Make sure host is online."}))
                return
            sess = sessions[target]
            if sess.get("viewer"):
                await ws.send(json.dumps({"status": "error", "msg": "Session busy."}))
                return
            sess["viewer"] = ws
            client_id = target
            log.info(f"[VIEWER] {addr} joined {target}")
            await ws.send(json.dumps({"status": "ok"}))
            await sess["host"].send(json.dumps({"type": "viewer_joined", "viewer_ip": str(addr[0])}))
            # Relay viewer->host
            async for msg in ws:
                try:
                    await sess["host"].send(msg)
                except Exception:
                    break
        else:
            await ws.send(json.dumps({"status": "error", "msg": "Invalid role"}))

    except asyncio.TimeoutError:
        log.warning(f"Timeout {addr}")
    except Exception as e:
        log.error(f"Error {addr}: {e}")
    finally:
        if client_id and client_id in sessions:
            sess = sessions[client_id]
            try:
                if role == "host" and sess.get("viewer"):
                    await sess["viewer"].send(json.dumps({"type": "disconnect"}))
                elif role == "viewer" and sess.get("host"):
                    await sess["host"].send(json.dumps({"type": "viewer_left"}))
            except Exception:
                pass
            del sessions[client_id]
            log.info(f"Session {client_id} removed")

async def main():
    log.info(f"Mini AnyDesk Relay v2.2 — WebSocket port {PORT}")
    async with serve(handler, "0.0.0.0", PORT):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
