# -*- coding: utf-8 -*-
"""Сервер дуэлей: комнаты по коду, Цепочка и Лестница на двоих."""
import asyncio, json, random, time, os
from aiohttp import web

ROOT = os.path.dirname(os.path.abspath(__file__))
nouns = {int(k): set(v) for k, v in json.load(open(os.path.join(ROOT, "build/nouns.json"))).items()}
ALL = set().union(*nouns.values())
data = json.load(open(os.path.join(ROOT, "build/data.json")))
PAIRS = {3: [], 4: [], 5: []}
for l in data["levels"]:
    if not l.get("boss"):
        PAIRS[len(l["start"])].append((l["start"], l["end"]))
for l in data["daily"]:
    PAIRS[len(l["start"])].append((l["start"], l["end"]))

SOFT = set("ЬЫЙ")
def eff(w):
    for c in reversed(w):
        if c not in SOFT:
            return c
    return w[-1]

def now_ms():
    return int(time.time() * 1000)

CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
rooms = {}

def clean_name(value, fallback):
    value = "".join(ch for ch in str(value or "") if ch.isalnum() or ch in " _-").strip()[:14]
    return value or fallback

def new_code():
    while True:
        c = "".join(random.choice(CODE_ALPHABET) for _ in range(4))
        if c not in rooms:
            return c

async def send(ws, obj):
    try:
        if not ws.closed:
            await ws.send_json(obj)
    except Exception:
        pass

async def broadcast(room, obj):
    for ws in room["players"]:
        if ws is not None:
            await send(ws, obj)

def cancel_timer(room):
    t = room.get("timer")
    if t:
        t.cancel()
        room["timer"] = None

def arm_chain_timer(room):
    cancel_timer(room)
    delay = max(0.05, (room["state"]["deadline"] - now_ms()) / 1000)
    room["timer"] = asyncio.ensure_future(chain_timeout(room, delay))

async def chain_timeout(room, delay):
    await asyncio.sleep(delay)
    st = room["state"]
    if room.get("winner") is not None or st.get("turn") is None:
        return
    room["winner"] = 1 - st["turn"]
    await broadcast(room, {"t": "result", "winner": room["winner"], "reason": "timeout", "state": st})

def start_chain(room):
    room["winner"] = None
    room["state"] = {"last": None, "need": None, "used": [], "turn": 0,
                     "deadline": now_ms() + 30000, "counts": [0, 0]}
    arm_chain_timer(room)

def start_ladder(room):
    room["winner"] = None
    a, b = random.choice(PAIRS[room["len"]])
    room["state"] = {"start": a, "end": b, "chains": [[a], [a]], "moves": [0, 0]}

async def handle_move(room, idx, word):
    st = room["state"]
    word = (word or "").upper().replace("Ё", "Е").strip()
    if room["game"] == "chain":
        if room.get("winner") is not None:
            return
        if idx != st["turn"]:
            await send(room["players"][idx], {"t": "error", "msg": "Сейчас не твой ход"})
            return
        if len(word) < 3 or word not in ALL:
            await send(room["players"][idx], {"t": "error", "msg": word + " — нет такого слова"})
            return
        if st["need"] and word[0] != st["need"]:
            await send(room["players"][idx], {"t": "error", "msg": "Нужна буква " + st["need"]})
            return
        if word in st["used"]:
            await send(room["players"][idx], {"t": "error", "msg": "Уже было"})
            return
        st["used"].append(word)
        st["last"] = word
        st["need"] = eff(word)
        st["counts"][idx] += 1
        st["turn"] = 1 - idx
        st["deadline"] = now_ms() + 30000
        arm_chain_timer(room)
        await broadcast(room, {"t": "state", "state": st})
    else:
        if room.get("winner") is not None:
            return
        chain = st["chains"][idx]
        cur = chain[-1]
        L = len(cur)
        if len(word) != L or word not in nouns[L]:
            await send(room["players"][idx], {"t": "error", "msg": word + " — нет такого слова"})
            return
        if sum(1 for x, y in zip(cur, word) if x != y) != 1:
            await send(room["players"][idx], {"t": "error", "msg": "Меняй ровно одну букву"})
            return
        if word in chain:
            await send(room["players"][idx], {"t": "error", "msg": "Уже было в твоей цепочке"})
            return
        chain.append(word)
        st["moves"][idx] += 1
        if word == st["end"]:
            room["winner"] = idx
            await broadcast(room, {"t": "state", "state": st})
            await broadcast(room, {"t": "result", "winner": idx, "reason": "finish", "state": st})
        else:
            await broadcast(room, {"t": "state", "state": st})

async def ws_handler(request):
    ws = web.WebSocketResponse(heartbeat=20)
    await ws.prepare(request)
    room = None
    idx = None
    async for msg in ws:
        if msg.type != web.WSMsgType.TEXT:
            continue
        try:
            m = json.loads(msg.data)
        except Exception:
            continue
        t = m.get("t")
        if t == "create":
            game = m.get("game") if m.get("game") in ("chain", "ladder") else "chain"
            ln = m.get("len") if m.get("len") in (3, 4, 5) else 4
            code = new_code()
            room = {"game": game, "len": ln, "players": [ws, None],
                    "names": [clean_name(m.get("name"), "Игрок 1"), "Игрок 2"],
                    "state": None, "winner": None, "timer": None, "rematch_ready": set()}
            rooms[code] = room
            idx = 0
            await send(ws, {"t": "created", "code": code, "you": 0, "game": game, "len": ln})
        elif t == "join":
            code = (m.get("code") or "").upper().strip()
            r = rooms.get(code)
            if not r or r["players"][1] is not None:
                await send(ws, {"t": "error", "msg": "Комната не найдена или занята"})
                continue
            room = r
            idx = 1
            room["players"][1] = ws
            room["names"][1] = clean_name(m.get("name"), "Игрок 2")
            if room["game"] == "chain":
                start_chain(room)
            else:
                start_ladder(room)
            for i, p in enumerate(room["players"]):
                await send(p, {"t": "welcome", "you": i, "game": room["game"], "len": room["len"],
                               "names": room["names"], "state": room["state"]})
        elif t == "move" and room:
            await handle_move(room, idx, m.get("word"))
        elif t == "undo" and room and room["game"] == "ladder":
            st = room["state"]
            if room.get("winner") is None and len(st["chains"][idx]) > 1:
                st["chains"][idx].pop()
                st["moves"][idx] = max(0, st["moves"][idx] - 1)
                await broadcast(room, {"t": "state", "state": st})
        elif t == "rematch" and room and idx is not None:
            room["rematch_ready"].add(idx)
            if room["rematch_ready"] == {0, 1}:
                room["rematch_ready"].clear()
                if room["game"] == "chain":
                    start_chain(room)
                else:
                    start_ladder(room)
                await broadcast(room, {"t": "state", "state": room["state"], "rematch": True})
            else:
                await send(ws, {"t": "waiting_rematch"})
        elif t == "leave":
            break
    # disconnect
    if room and idx is not None:
        cancel_timer(room)
        other = room["players"][1 - idx]
        if other is not None:
            await send(other, {"t": "peer_left"})
        # Close disconnected rooms to avoid orphaned sessions and stale timers.
        for c, r in list(rooms.items()):
            if r is room:
                del rooms[c]
    return ws

async def index(request):
    return web.FileResponse(os.path.join(ROOT, "index.html"))

app = web.Application()
app.router.add_get("/", index)
app.router.add_get("/index.html", index)
app.router.add_get("/ws", ws_handler)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=8000, print=lambda *a: None)
