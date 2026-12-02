"""Watch Along relay — North Node.

A tiny meeting point on the internet for hosts that cannot open a port (work, school,
shared networks). Host and guests both connect OUT to this relay over HTTPS/WebSocket,
and the relay passes the bytes between them. It never stores anything.

  /host?room=R&token=T            the host's control line; the relay sends {"open": sid}
  /hostdata?room=R&token=T&sid=S  the host's side of one tunnel
  /guest?room=R                   a guest's side of one tunnel (paired with the host's)

What goes through a tunnel is Watch Along's own room protocol, which still needs the room
secret: knowing a room id alone gets you nothing.
"""
import asyncio
import json
import os
import secrets
import time
from urllib.parse import parse_qs, urlsplit

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

MAX_ROOMS = int(os.environ.get('MAX_ROOMS', 300))
MAX_STREAMS_PER_ROOM = int(os.environ.get('MAX_STREAMS_PER_ROOM', 96))
PAIR_TIMEOUT = 15


class Room:
    def __init__(self, token, control):
        self.token = token
        self.control = control
        self.pending = {}          # sid -> Future(host data websocket)
        self.streams = 0
        self.since = time.time()


ROOMS = {}
STATS = {'started': time.time(), 'tunnels': 0, 'bytes': 0}


def _q(ws):
    parts = urlsplit(ws.request.path)
    q = {k: v[0] for k, v in parse_qs(parts.query).items()}
    return parts.path.rstrip('/'), q


async def _pipe(a, b):
    async def one(src, dst):
        try:
            async for msg in src:
                if isinstance(msg, (bytes, bytearray)):
                    STATS['bytes'] += len(msg)
                await dst.send(msg)
        except ConnectionClosed:
            pass
        finally:
            await dst.close()
    await asyncio.gather(one(a, b), one(b, a), return_exceptions=True)


async def handle_host(ws, q):
    room_id, token = q.get('room', ''), q.get('token', '')
    if not (16 <= len(room_id) <= 64 and 16 <= len(token) <= 128):
        await ws.close(4000, 'bad request')
        return
    room = ROOMS.get(room_id)
    if room and room.token != token:
        await ws.close(4001, 'room taken')
        return
    if not room and len(ROOMS) >= MAX_ROOMS:
        await ws.close(4003, 'relay full')
        return
    if room:                       # the same host reconnecting: take over
        old = room.control
        room.control = ws
        try:
            await old.close(4002, 'replaced')
        except Exception:
            pass
    else:
        room = ROOMS[room_id] = Room(token, ws)
    await ws.send(json.dumps({'hello': 'watch-along-relay', 'room': room_id}))
    try:
        async for _ in ws:         # the host only sends keep-alives on this line
            pass
    except ConnectionClosed:
        pass
    finally:
        if ROOMS.get(room_id) is room and room.control is ws:
            del ROOMS[room_id]
            for fut in room.pending.values():
                if not fut.done():
                    fut.cancel()


async def handle_hostdata(ws, q):
    room = ROOMS.get(q.get('room', ''))
    if not room or room.token != q.get('token'):
        await ws.close(4004, 'no such room')
        return
    fut = room.pending.pop(q.get('sid', ''), None)
    if not fut or fut.done():
        await ws.close(4005, 'no such tunnel')
        return
    done = asyncio.get_running_loop().create_future()
    fut.set_result((ws, done))
    await done                     # keep this handler alive until the pipe ends


async def handle_guest(ws, q):
    room = ROOMS.get(q.get('room', ''))
    if not room:
        await ws.close(4004, 'room offline')
        return
    if room.streams + len(room.pending) >= MAX_STREAMS_PER_ROOM:
        await ws.close(4006, 'too many tunnels')
        return
    sid = secrets.token_hex(8)
    fut = asyncio.get_running_loop().create_future()
    room.pending[sid] = fut
    try:
        await room.control.send(json.dumps({'open': sid}))
        host_ws, done = await asyncio.wait_for(fut, PAIR_TIMEOUT)
    except (asyncio.TimeoutError, asyncio.CancelledError, ConnectionClosed):
        room.pending.pop(sid, None)
        await ws.close(4007, 'host did not answer')
        return
    room.streams += 1
    STATS['tunnels'] += 1
    try:
        await _pipe(ws, host_ws)
    finally:
        room.streams -= 1
        if not done.done():
            done.set_result(True)


async def handler(ws):
    path, q = _q(ws)
    if path == '/host':
        await handle_host(ws, q)
    elif path == '/hostdata':
        await handle_hostdata(ws, q)
    elif path == '/guest':
        await handle_guest(ws, q)
    else:
        await ws.close(4000, 'unknown path')


def health(connection, request):
    """Plain HTTP (no WebSocket upgrade): answer health checks."""
    if (request.headers.get('Upgrade') or '').lower() != 'websocket':
        body = (f"Watch Along relay — North Node\nrooms: {len(ROOMS)}\n"
                f"tunnels served: {STATS['tunnels']}\nup: {int(time.time() - STATS['started'])} s\n")
        return connection.respond(200, body)
    return None


async def main():
    port = int(os.environ.get('PORT', 10000))
    async with serve(handler, '0.0.0.0', port, process_request=health, max_size=2 ** 21,
                     ping_interval=20, ping_timeout=40, compression=None) as server:
        print(f'Watch Along relay listening on :{port}', flush=True)
        await server.serve_forever()


if __name__ == '__main__':
    asyncio.run(main())
