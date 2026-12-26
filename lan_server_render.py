"""
M€ANNING — Zero-dependency LAN/Online WebSocket Relay Server (Python 3.8+)
Run:  python lan_server.py
Then connect players to: ws://<HOST_IP>:8765
"""
import asyncio
import base64
import hashlib
import json
import os
import socket
import struct

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "8765"))
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

rooms = {}  # room_code -> list of {"writer": writer, "charId": str}


def get_local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def ws_frame(text: str) -> bytes:
    payload = text.encode("utf-8")
    length = len(payload)
    header = bytearray([0x81])  # FIN + text frame
    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header.extend(struct.pack("!H", length))
    else:
        header.append(127)
        header.extend(struct.pack("!Q", length))
    return bytes(header) + payload


async def send_json(writer, obj):
    writer.write(ws_frame(json.dumps(obj)))
    await writer.drain()


async def broadcast(room_code, obj):
    for member in list(rooms.get(room_code, [])):
        try:
            await send_json(member["writer"], obj)
        except Exception:
            pass


async def read_ws_frame(reader):
    b1 = await reader.readexactly(2)
    opcode = b1[0] & 0x0F
    masked = (b1[1] & 0x80) != 0
    length = b1[1] & 0x7F
    if length == 126:
        length = struct.unpack("!H", await reader.readexactly(2))[0]
    elif length == 127:
        length = struct.unpack("!Q", await reader.readexactly(8))[0]
    mask = await reader.readexactly(4) if masked else b"\x00\x00\x00\x00"
    data = bytearray(await reader.readexactly(length))
    if masked:
        for i in range(length):
            data[i] ^= mask[i % 4]
    if opcode == 0x8:  # close
        return None
    if opcode == 0x1:  # text
        return data.decode("utf-8", errors="replace")
    return ""


async def handle_client(reader, writer):
    room_code = None
    try:
        # HTTP Upgrade handshake
        req = b""
        while b"\r\n\r\n" not in req:
            chunk = await reader.read(4096)
            if not chunk:
                return
            req += chunk
        headers = {}
        for line in req.decode("utf-8", errors="ignore").split("\r\n")[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        key = headers.get("sec-websocket-key")
        if not key:
            writer.close()
            return
        accept = base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()
        resp = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
        )
        writer.write(resp.encode())
        await writer.drain()

        while True:
            raw = await read_ws_frame(reader)
            if raw is None:
                break
            if not raw:
                continue
            try:
                msg = json.loads(raw)
            except Exception:
                continue

            mtype = msg.get("type")
            if mtype == "create_room":
                code = str(msg.get("room", "MINE1")).upper()[:10]
                room_code = code
                rooms[code] = [{"writer": writer, "charId": msg.get("charId", "red")}]
                await send_json(writer, {"type": "room_joined", "room": code, "slot": 0, "count": 1, "isHost": True})
                print(f"[ROOM] Created {code}")

            elif mtype == "join_room":
                code = str(msg.get("room", "MINE1")).upper()[:10]
                if code not in rooms:
                    await send_json(writer, {"type": "error", "message": f"Room {code} tidak ditemukan."})
                    continue
                if len(rooms[code]) >= 4:
                    await send_json(writer, {"type": "error", "message": "Room sudah penuh (4/4)."})
                    continue
                room_code = code
                slot = len(rooms[code])
                rooms[code].append({"writer": writer, "charId": msg.get("charId", "blue")})
                await send_json(writer, {"type": "room_joined", "room": code, "slot": slot, "count": len(rooms[code]), "isHost": False})
                await broadcast(code, {"type": "room_update", "room": code, "count": len(rooms[code])})
                print(f"[ROOM] {code} -> {len(rooms[code])} players")

            elif mtype == "start_match" and room_code in rooms:
                payload = msg.get("payload", {})
                # Fill selected characters from joined players if available
                chars = payload.get("selectedChars", [])
                members = rooms[room_code]
                for i, m in enumerate(members):
                    if i < len(chars):
                        chars[i] = m["charId"]
                payload["selectedChars"] = chars
                await broadcast(room_code, {"type": "match_start", "payload": payload})
                print(f"[MATCH] Started in {room_code}")

            elif mtype in ("action_walk", "action_dig") and room_code in rooms:
                for m in list(rooms[room_code]):
                    if m["writer"] is not writer:
                        await send_json(m["writer"], msg)

    except Exception:
        pass
    finally:
        if room_code and room_code in rooms:
            rooms[room_code] = [m for m in rooms[room_code] if m["writer"] is not writer]
            if not rooms[room_code]:
                del rooms[room_code]
            else:
                await broadcast(room_code, {"type": "room_update", "room": room_code, "count": len(rooms[room_code])})
        try:
            writer.close()
        except Exception:
            pass


async def main():
    ip = get_local_ip()
    print("=" * 48)
    print("  M€ANNING LAN WebSocket Relay Server")
    print(f"  Listening on: 0.0.0.0:{PORT}")
    print(f"  Local test  : ws://localhost:{PORT}")
    print("  Render: connect using wss://<your-service>.onrender.com")
    print("=" * 48)
    server = await asyncio.start_server(handle_client, HOST, PORT)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
