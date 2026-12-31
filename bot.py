import asyncio, os, re, shutil, subprocess, time
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from dotenv import load_dotenv
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ReturnDocument
from pyrogram import Client, enums, filters, idle
from pyrogram.errors import FloodWait, MessageNotModified, QueryIdInvalid
from pyrogram.types import InlineKeyboardMarkup as Markup, InlineKeyboardButton as Btn
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

load_dotenv()
LOG_GROUP = int(os.environ["LOG_GROUP"])
OWNER = int(os.environ["OWNER_ID"])
SUDO = [OWNER] + [int(x) for x in os.getenv("SUDO_USERS", "").split()]
PRIVACY = os.getenv("PRIVACY", "public")
TZ = ZoneInfo(os.getenv("TIMEZONE", "Asia/Kolkata"))
IG_ID = os.getenv("IG_USER_ID")
IG_TOKEN = os.getenv("IG_ACCESS_TOKEN")
IG_VER = os.getenv("IG_API_VERSION", "v25.0")
SHORT_MAX = 180  # seconds: videos up to this length get the "upload or cut?" question
INTERVALS = [(30, "30 min"), (45, "45 min"), (60, "1 h"), (90, "1.5 h"),
             (120, "2 h"), (180, "3 h"), (1440, "1 day")]
PLAT = {"yt": "YouTube", "ig": "Instagram"}

app = Client("clipbot", api_id=int(os.environ["API_ID"]), api_hash=os.environ["API_HASH"],
             bot_token=os.environ["BOT_TOKEN"], parse_mode=enums.ParseMode.DISABLED)
allowed = filters.user(SUDO)
cut_lock = asyncio.Lock()
flow = {}      # chat -> caption flow for freshly cut clips
pending = {}   # chat -> clip id whose caption is being edited
cutting = set()
tasks = set()

mongo = AsyncIOMotorClient(os.environ["MONGO_URI"])
db = mongo[os.getenv("MONGO_DB", "clipbot")]
clips, state = db.clips, db.state


# ---------- helpers ----------
def spawn(coro):
    t = asyncio.create_task(coro)
    tasks.add(t)
    t.add_done_callback(tasks.discard)


async def tg(fn, *a, **k):
    while True:
        try:
            return await fn(*a, **k)
        except FloodWait as e:
            await asyncio.sleep(e.value + 1)


async def ack(q, *a, **k):
    # Telegram rejects answers to old/duplicate button taps; that must not stop the flow
    try:
        await q.answer(*a, **k)
    except QueryIdInvalid:
        pass


async def show(msg, text, kb=None):
    try:
        await msg.edit_text(text, reply_markup=kb)
    except MessageNotModified:
        pass


def available():
    out = []
    if os.path.exists("token.json"):
        out.append("yt")
    if IG_ID and IG_TOKEN:
        out.append("ig")
    return out or ["yt"]


def fmt_min(m):
    if m % 1440 == 0:
        return f"{m // 1440} day"
    return f"{m / 60:g} h" if m >= 60 else f"{m} min"


def when(ts):
    return datetime.fromtimestamp(ts, TZ).strftime("%d %b %H:%M")


def plat_text(ps):
    return "+".join("YT" if p == "yt" else "IG" for p in ps)


def default_title(c):
    return f"Part {c['part']}" if c["parts"] > 1 else "New video"


def short_title(c, n=45):
    t = (c.get("title") or default_title(c)).splitlines()[0]
    return t if len(t) <= n else t[:n - 1] + "…"


def parse_id(m):
    digits = re.sub(r"\D", "", m.command[1]) if len(m.command) > 1 else ""
    return int(digits) if digits else None


async def get_state():
    return await state.find_one({"_id": "main"}) or {}


async def set_state(**kw):
    await state.update_one({"_id": "main"}, {"$set": kw}, upsert=True)


async def new_id():
    d = await state.find_one_and_update({"_id": "main"}, {"$inc": {"next_id": 1}},
                                        upsert=True, return_document=ReturnDocument.AFTER)
    return d["next_id"]


async def drop(c):
    await clips.delete_one({"_id": c["_id"]})
    try:
        os.remove(c["path"])
    except OSError:
        pass
    folder = os.path.dirname(c["path"])
    if os.path.isdir(folder) and not any(f.endswith(".mp4") for f in os.listdir(folder)):
        shutil.rmtree(folder, ignore_errors=True)


async def queue_clips(ids):
    base = time.time()
    for n, i in enumerate(ids):
        c = await clips.find_one({"_id": i})
        if c and c["status"] == "draft":
            await clips.update_one({"_id": i}, {"$set": {
                "status": "queued", "title": c.get("title") or default_title(c),
                "seq": base + n * 0.001}})


async def eta_map():
    st = await get_state()
    t = max(time.time(), st.get("last_at", 0) + st.get("last_interval", 0) * 60)
    out = {}
    async for c in clips.find({"status": {"$in": ["uploading", "queued"]}}).sort("seq", 1):
        out[c["_id"]] = t
        t += c["interval"] * 60
    return out


# ---------- ffmpeg ----------
def ff(*args):
    try:
        return subprocess.run(args, check=True, capture_output=True, text=True).stdout
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"{args[0]} failed: {(e.stderr or '')[-300:]}")


def cut(src, folder, length, vertical):
    total = float(ff("ffprobe", "-v", "error", "-show_entries", "format=duration",
                     "-of", "csv=p=0", src))
    paths, start = [], 0
    while total - start >= 1:
        out = f"{folder}/part{len(paths) + 1:03}.mp4"
        cmd = ["ffmpeg", "-y", "-ss", str(start), "-i", src, "-t", str(length)]
        if vertical:
            cmd += ["-vf", "scale=1080:1920:force_original_aspect_ratio=decrease,"
                    "pad=1080:1920:(ow-iw)/2:(oh-ih)/2"]
        cmd += ["-c:v", "libx264", "-preset", "veryfast", "-crf", "22", "-pix_fmt", "yuv420p",
                "-c:a", "aac", "-movflags", "+faststart", out]
        ff(*cmd)
        if not os.path.exists(out) or os.path.getsize(out) == 0:
            raise RuntimeError("ffmpeg produced an empty clip")
        paths.append(out)
        start += length
    return paths


# ---------- step 1-3: choose mode, platform, gap ----------
def length_kb(mid):
    rows = [[Btn(f"{s}s {name}", callback_data=f"m:{mid}:{s}{v}") for s in (30, 45, 60)]
            for v, name in (("v", "vertical"), ("o", "original"))]
    rows.append([Btn("⬆️ Upload as it is", callback_data=f"m:{mid}:asis")])
    return Markup(rows)


@app.on_message(filters.private & allowed & (filters.video | filters.document))
async def got_video(_, m):
    if m.document and not (m.document.mime_type or "").startswith("video/"):
        return await m.reply("Send a video file.")
    if m.chat.id in flow or m.chat.id in cutting:
        return await m.reply("Finish the current video first (captions or cutting still running).")
    dur = getattr(m.video, "duration", 0) or 0
    if 0 < dur <= SHORT_MAX:
        kb = Markup([[Btn("⬆️ Upload as it is", callback_data=f"m:{m.id}:asis"),
                      Btn("✂️ Cut into clips", callback_data=f"m:{m.id}:menu")]])
        return await m.reply("Short video. What should I do?", reply_markup=kb, quote=True)
    await m.reply("Choose clip length:", reply_markup=length_kb(m.id), quote=True)


@app.on_callback_query(filters.regex(r"^m:") & allowed)
async def pick_mode(_, q):
    _, mid, mode = q.data.split(":")
    await ack(q, )
    if mode == "menu":
        return await show(q.message, "Choose clip length:", length_kb(mid))
    av = available()
    if len(av) == 1:
        return await gap_screen(q.message, mid, mode, av[0])
    rows = [[Btn(PLAT[p], callback_data=f"p:{mid}:{mode}:{p}") for p in av]]
    rows.append([Btn("Both", callback_data=f"p:{mid}:{mode}:both")])
    await show(q.message, "Upload to:", Markup(rows))


async def gap_screen(msg, mid, mode, plat):
    btns = [Btn(label, callback_data=f"i:{mid}:{mode}:{plat}:{m}") for m, label in INTERVALS]
    rows = [btns[i:i + 3] for i in range(0, len(btns), 3)]
    await show(msg, "Gap between uploads (one video every...):", Markup(rows))


@app.on_callback_query(filters.regex(r"^p:") & allowed)
async def pick_platform(_, q):
    _, mid, mode, plat = q.data.split(":")
    await ack(q, )
    await gap_screen(q.message, mid, mode, plat)


@app.on_callback_query(filters.regex(r"^i:") & allowed)
async def pick_gap(_, q):
    _, mid, mode, plat, minutes = q.data.split(":")
    await ack(q, )
    chat = q.message.chat.id
    if chat in flow or chat in cutting:
        return
    cutting.add(chat)
    status = await q.message.edit_text("Waiting in line...")
    spawn(run_job(chat, status, int(mid), mode, plat, int(minutes)))


# ---------- step 4: cut / download, then ask captions ----------
async def fetch(chat, mid, dest, status):
    last = [0.0]

    async def progress(cur, total):
        if time.time() - last[0] > 3:
            last[0] = time.time()
            pct = f" {cur * 100 // total}%" if total else ""
            try:
                await status.edit_text(f"Downloading...{pct}")
            except Exception:
                pass

    for _ in range(3):
        msg = await app.get_messages(chat, mid)
        try:
            path = await asyncio.wait_for(
                tg(app.download_media, msg, file_name=dest, progress=progress), 180)
        except asyncio.TimeoutError:
            path = None
        if path and os.path.exists(path) and os.path.getsize(path) > 0:
            return path
        await asyncio.sleep(3)
    raise RuntimeError("Telegram download failed or timed out. Send the video again.")


async def run_job(chat, status, mid, mode, plat, minutes):
    platforms = ["yt", "ig"] if plat == "both" else [plat]
    try:
        async with cut_lock:
            job = int(time.time())
            folder = os.path.abspath(f"work/{job}")
            os.makedirs(folder, exist_ok=True)
            await status.edit_text("Downloading...")
            src = await fetch(chat, mid, os.path.join(folder, "source.mp4"), status)
            if mode == "asis":
                paths = [src]
            else:
                await status.edit_text("Cutting clips...")
                paths = await asyncio.to_thread(cut, src, folder, int(mode[:-1]), mode[-1] == "v")
                os.remove(src)
        ids = []
        for n, path in enumerate(paths, 1):
            cid = await new_id()
            ids.append(cid)
            await clips.insert_one({
                "_id": cid, "job": job, "part": n, "parts": len(paths), "path": path,
                "title": None, "platforms": platforms, "done": [], "tries": {},
                "interval": minutes, "status": "draft", "chat": chat})
        flow[chat] = {"ids": ids, "i": 0, "mode": "each", "base": None}
        await status.edit_text(f"Ready: {len(ids)} clip(s), uploading to "
                               f"{' + '.join(PLAT[p] for p in platforms)}, one every {fmt_min(minutes)}.\n"
                               "Now send a caption for each one.")
        await ask_next(chat)
    except Exception as e:
        await status.edit_text(f"Failed: {str(e)[:500]}")
    finally:
        cutting.discard(chat)


def cur_id(chat):
    f = flow.get(chat)
    return f["ids"][f["i"]] if f and f["i"] < len(f["ids"]) else None


async def ask_next(chat):
    f = flow.get(chat)
    while f and f["i"] < len(f["ids"]):
        c = await clips.find_one({"_id": f["ids"][f["i"]]})
        if not c:
            f["i"] += 1
            continue
        if f["mode"] == "all":
            lines = f["base"].split("\n", 1)
            if c["parts"] > 1:
                lines[0] += f" - Part {c['part']}"
            await clips.update_one({"_id": c["_id"]}, {"$set": {"title": "\n".join(lines)[:2200]}})
            f["i"] += 1
            continue
        label = f"#{c['_id']}" + (f" · Part {c['part']}/{c['parts']}" if c["parts"] > 1 else "")
        row = [Btn("⏭ Skip", callback_data=f"fs:{c['_id']}")]
        if len(f["ids"]) - f["i"] > 1:
            row.append(Btn("📝 Same for all", callback_data=f"fa:{c['_id']}"))
        kb = Markup([row, [Btn("❌ Cancel job", callback_data=f"fx:{c['_id']}")]])
        return await tg(app.send_video, chat, c["path"], reply_markup=kb,
                        caption=f"{label}\nSend the caption. The first line becomes the title.")
    if f:
        await finish_flow(chat)


async def finish_flow(chat):
    f = flow.pop(chat, None)
    if not f:
        return
    await queue_clips(f["ids"])
    etas = await eta_map()
    first = etas.get(f["ids"][0])
    await tg(app.send_message, chat,
             f"✅ Queued {len(f['ids'])} clip(s): #{f['ids'][0]} to #{f['ids'][-1]}\n"
             f"First upload: {when(first) if first else 'soon'}\n"
             "/queue to see the list, /edit #id to change one.")


@app.on_callback_query(filters.regex(r"^f[sax]:") & allowed)
async def flow_buttons(_, q):
    kind, cid = q.data.split(":")
    chat = q.message.chat.id
    cid = int(cid)
    if cur_id(chat) != cid:
        return await ack(q, "Already handled.", show_alert=True)
    f = flow[chat]
    await ack(q, )
    if kind == "fs":
        f["i"] += 1
        await ask_next(chat)
    elif kind == "fa":
        f["mode"] = "allwait"
        await tg(app.send_message, chat, "Send one caption for all remaining clips. "
                 "I'll add '- Part N' to each title.")
    else:
        for i in f["ids"]:
            c = await clips.find_one({"_id": i})
            if c and c["status"] == "draft":
                await drop(c)
        flow.pop(chat, None)
        await tg(app.send_message, chat, "Job cancelled and clips deleted.")


@app.on_message(filters.private & allowed & filters.text & ~filters.regex(r"^/"))
async def on_text(_, m):
    chat = m.chat.id
    text = m.text.strip()[:2200]
    cid = pending.pop(chat, None)
    if cid:
        c = await clips.find_one({"_id": cid})
        if not c:
            return await m.reply("That clip no longer exists.")
        await clips.update_one({"_id": cid}, {"$set": {"title": text}})
        await m.reply(f"✅ Caption updated for #{cid}",
                      reply_markup=Markup([[Btn("✏️ Edit", callback_data=f"e:{cid}:back")]]))
        return await ask_next(chat)
    f = flow.get(chat)
    if not f:
        return
    if f["mode"] == "allwait":
        f["base"], f["mode"] = text, "all"
    else:
        c = await clips.find_one({"_id": cur_id(chat)})
        if not c:
            f["i"] += 1
            return await ask_next(chat)
        await clips.update_one({"_id": c["_id"]}, {"$set": {"title": text}})
        await m.reply(f"✅ Caption saved for #{c['_id']}",
                      reply_markup=Markup([[Btn("✏️ Edit", callback_data=f"e:{c['_id']}:back")]]))
        f["i"] += 1
    await ask_next(chat)


# ---------- edit screen ----------
def card_text(c):
    st = {"draft": "📝 draft (not queued yet)", "queued": "⏳ queued",
          "uploading": "⬆️ uploading now", "failed": "❌ failed"}[c["status"]]
    part = f" · Part {c['part']}/{c['parts']}" if c["parts"] > 1 else ""
    done = f" (done: {plat_text(c['done'])})" if c["done"] else ""
    return (f"#{c['_id']}{part}\nStatus: {st}\n"
            f"Platforms: {' + '.join(PLAT[p] for p in c['platforms'])}{done}\n"
            f"Gap after this upload: {fmt_min(c['interval'])}\n\n"
            f"Caption:\n{c.get('title') or '(none yet)'}")


def card_kb(c):
    i = c["_id"]
    rows = [[Btn("✏️ Caption", callback_data=f"e:{i}:cap"), Btn("📍 Platforms", callback_data=f"e:{i}:plat")],
            [Btn("⏱ Gap", callback_data=f"e:{i}:int"), Btn("👁 Preview", callback_data=f"e:{i}:prev")],
            [Btn("⬆️ Move to top", callback_data=f"e:{i}:top"), Btn("🗑 Delete", callback_data=f"e:{i}:del")]]
    if c["status"] == "draft":
        rows.append([Btn("✅ Queue it", callback_data=f"e:{i}:q")])
    if c["status"] == "failed":
        rows.append([Btn("🔁 Retry", callback_data=f"e:{i}:retry")])
    return Markup(rows)


async def show_card(msg, cid):
    c = await clips.find_one({"_id": cid})
    if not c:
        return await show(msg, f"#{cid} not found. It may already be uploaded.")
    await show(msg, card_text(c), card_kb(c))


@app.on_message(filters.command("edit") & allowed)
async def edit_cmd(_, m):
    cid = parse_id(m)
    if not cid:
        return await m.reply("Use: /edit #12")
    c = await clips.find_one({"_id": cid})
    if not c:
        return await m.reply(f"#{cid} not found. It may already be uploaded.")
    await m.reply(card_text(c), reply_markup=card_kb(c))


@app.on_callback_query(filters.regex(r"^e:") & allowed)
async def edit_buttons(_, q):
    _, cid, act = q.data.split(":")
    cid = int(cid)
    chat = q.message.chat.id
    c = await clips.find_one({"_id": cid})
    if not c:
        await ack(q, "Gone (already uploaded or deleted).", show_alert=True)
        return await show(q.message, f"#{cid} no longer exists.")
    if c["status"] == "uploading" and act != "back":
        return await ack(q, "Uploading right now, try again in a minute.", show_alert=True)
    if act == "top" and c["status"] != "queued":
        return await ack(q, "Only queued clips can be moved.", show_alert=True)
    await ack(q, )
    if act == "back":
        await show_card(q.message, cid)
    elif act == "cap":
        pending[chat] = cid
        await tg(app.send_message, chat, f"Send the new caption for #{cid}. /cancel to abort.")
    elif act == "plat":
        av = available()
        rows = [[Btn(PLAT[p], callback_data=f"sp:{cid}:{p}") for p in av]]
        if len(av) > 1:
            rows.append([Btn("Both", callback_data=f"sp:{cid}:both")])
        rows.append([Btn("« Back", callback_data=f"e:{cid}:back")])
        await show(q.message, f"#{cid}: upload to:", Markup(rows))
    elif act == "int":
        btns = [Btn(label, callback_data=f"si:{cid}:{m}") for m, label in INTERVALS]
        rows = [btns[i:i + 3] for i in range(0, len(btns), 3)] + [[Btn("« Back", callback_data=f"e:{cid}:back")]]
        await show(q.message, f"#{cid}: gap after this upload:", Markup(rows))
    elif act == "prev":
        await tg(app.send_video, chat, c["path"], caption=f"#{cid} preview")
    elif act == "top":
        first = await clips.find_one({"status": "queued"}, sort=[("seq", 1)])
        await clips.update_one({"_id": cid}, {"$set": {"seq": first["seq"] - 1}})
        await tg(app.send_message, chat, f"⬆️ #{cid} moved to the top of the queue.")
    elif act == "del":
        kb = Markup([[Btn("Yes, delete", callback_data=f"dd:{cid}"), Btn("No", callback_data=f"e:{cid}:back")]])
        await show(q.message, f"Delete #{cid}? This removes the file too.", kb)
    elif act == "q":
        await queue_clips([cid])
        await show_card(q.message, cid)
    elif act == "retry":
        await clips.update_one({"_id": cid}, {"$set": {"status": "queued", "tries": {}, "seq": time.time()}})
        await show_card(q.message, cid)


@app.on_callback_query(filters.regex(r"^(sp|si|dd):") & allowed)
async def edit_apply(_, q):
    kind, cid, *rest = q.data.split(":")
    cid = int(cid)
    c = await clips.find_one({"_id": cid})
    if not c or c["status"] == "uploading":
        return await ack(q, "Not available right now.", show_alert=True)
    await ack(q, )
    if kind == "dd":
        await drop(c)
        return await show(q.message, f"🗑 #{cid} deleted.")
    if kind == "sp":
        ps = ["yt", "ig"] if rest[0] == "both" else [rest[0]]
        await clips.update_one({"_id": cid}, {"$set": {
            "platforms": ps, "done": [p for p in c["done"] if p in ps]}})
    else:
        await clips.update_one({"_id": cid}, {"$set": {"interval": int(rest[0])}})
    await show_card(q.message, cid)


# ---------- commands ----------
HELP = ("Send me a video to start.\n\n"
        "/queue - list what is waiting to upload\n"
        "/edit #12 - edit a clip (caption, platforms, gap, delete...)\n"
        "/delete #12 - delete a clip\n"
        "/pause and /resume - stop or restart uploading\n"
        "/go - queue unfinished drafts\n"
        "/cancel - stop what I'm asking you")


@app.on_message(filters.command(["start", "help"]) & allowed)
async def help_cmd(_, m):
    await m.reply(HELP)


@app.on_message(filters.command("id"))
async def chat_id(_, m):
    await m.reply(f"Chat ID: {m.chat.id}")


@app.on_message(filters.command("queue") & allowed)
async def queue_cmd(_, m):
    etas = await eta_map()
    st = await get_state()
    lines, drafts = [], []
    async for c in clips.find({"status": {"$in": ["queued", "uploading", "failed", "draft"]}}).sort("seq", 1):
        if c["status"] == "draft":
            drafts.append(f"#{c['_id']} · {short_title(c)}")
        elif c["status"] == "failed":
            lines.append(f"#{c['_id']} · {short_title(c)} · {plat_text(c['platforms'])} · ❌ failed")
        else:
            lines.append(f"#{c['_id']} · {short_title(c)} · {plat_text(c['platforms'])} · "
                         f"{when(etas.get(c['_id'], time.time()))}")
    head = "⏸ Paused\n" if st.get("paused") else ""
    out = head + (f"📋 Queue ({len(lines)}):\n" + "\n".join(lines) if lines else "Queue is empty.")
    if drafts:
        out += "\n\n📝 Drafts (use /go to queue):\n" + "\n".join(drafts)
    for i in range(0, len(out), 3500):
        await m.reply(out[i:i + 3500])


@app.on_message(filters.command("delete") & allowed)
async def delete_cmd(_, m):
    cid = parse_id(m)
    c = cid and await clips.find_one({"_id": cid})
    if not c:
        return await m.reply("Use: /delete #12 (clip not found otherwise)")
    if c["status"] == "uploading":
        return await m.reply("It is uploading right now.")
    await drop(c)
    await m.reply(f"🗑 #{cid} deleted.")


@app.on_message(filters.command("pause") & allowed)
async def pause_cmd(_, m):
    await set_state(paused=True)
    await m.reply("⏸ Uploading paused. /resume to continue.")


@app.on_message(filters.command("resume") & allowed)
async def resume_cmd(_, m):
    await set_state(paused=False)
    await m.reply("▶️ Uploading resumed.")


@app.on_message(filters.command("go") & allowed)
async def go_cmd(_, m):
    busy = {i for f in flow.values() for i in f["ids"]}
    ids = [c["_id"] async for c in clips.find({"status": "draft"}).sort("_id", 1) if c["_id"] not in busy]
    await queue_clips(ids)
    await m.reply(f"✅ {len(ids)} draft(s) queued." if ids else "No drafts waiting.")


@app.on_message(filters.command("cancel") & allowed)
async def cancel_cmd(_, m):
    pending.pop(m.chat.id, None)
    await m.reply("Okay, cancelled.")


# ---------- uploading ----------
def api_json(r):
    try:
        j = r.json()
    except ValueError:
        j = {}
    if r.status_code >= 400 or "error" in j:
        err = j.get("error", {})
        raise RuntimeError(err.get("message") if isinstance(err, dict) else str(err) or r.text[:200])
    return j


def yt_upload(c):
    creds = Credentials.from_authorized_user_file("token.json")
    yt = build("youtube", "v3", credentials=creds, cache_discovery=False)
    text = c["title"].replace("<", "").replace(">", "")
    title = (text.splitlines() or ["New video"])[0][:100] or "New video"
    body = {"snippet": {"title": title, "description": text[:4500], "categoryId": "22"},
            "status": {"privacyStatus": PRIVACY, "selfDeclaredMadeForKids": False}}
    req = yt.videos().insert(part="snippet,status", body=body,
                             media_body=MediaFileUpload(c["path"], chunksize=-1, resumable=True))
    res = None
    while res is None:
        _, res = req.next_chunk(num_retries=3)
    return f"https://youtu.be/{res['id']}"


def ig_upload(c):
    base = f"https://graph.facebook.com/{IG_VER}"
    r = requests.post(f"{base}/{IG_ID}/media", timeout=60, data={
        "media_type": "REELS", "upload_type": "resumable",
        "caption": c["title"][:2200], "access_token": IG_TOKEN})
    j = api_json(r)
    container, uri = j["id"], j["uri"]
    size = os.path.getsize(c["path"])
    with open(c["path"], "rb") as f:
        r = requests.post(uri, data=f, timeout=900, headers={
            "Authorization": f"OAuth {IG_TOKEN}", "offset": "0", "file_size": str(size)})
    api_json(r)
    for _ in range(60):
        j = api_json(requests.get(f"{base}/{container}", timeout=60, params={
            "fields": "status_code,status", "access_token": IG_TOKEN}))
        code = j.get("status_code")
        if code == "FINISHED":
            break
        if code in ("ERROR", "EXPIRED"):
            raise RuntimeError(f"Instagram processing failed: {j.get('status')}")
        time.sleep(10)
    else:
        raise RuntimeError("Instagram processing timed out")
    media = api_json(requests.post(f"{base}/{IG_ID}/media_publish", timeout=60, data={
        "creation_id": container, "access_token": IG_TOKEN}))["id"]
    try:
        link = api_json(requests.get(f"{base}/{media}", timeout=60, params={
            "fields": "permalink", "access_token": IG_TOKEN})).get("permalink")
    except Exception:
        link = None
    return link or f"published (media {media})"


UPLOAD = {"yt": yt_upload, "ig": ig_upload}


async def note(text):
    try:
        await app.send_message(LOG_GROUP, text)
    except Exception as e:
        print(text, e)


async def uploader():
    while True:
        st = await get_state()
        wait = st.get("last_at", 0) + st.get("last_interval", 0) * 60 - time.time()
        c = None if st.get("paused") or wait > 0 else \
            await clips.find_one({"status": "queued"}, sort=[("seq", 1)])
        if not c:
            await asyncio.sleep(max(5, min(20, wait)) if wait > 0 else 20)
            continue
        await clips.update_one({"_id": c["_id"]}, {"$set": {"status": "uploading"}})
        done, tries, links, errors = list(c["done"]), dict(c["tries"]), [], []
        for p in c["platforms"]:
            if p in done:
                continue
            try:
                link = await asyncio.to_thread(UPLOAD[p], c)
                done.append(p)
                links.append(f"{PLAT[p]}: {link}")
                await clips.update_one({"_id": c["_id"]}, {"$addToSet": {"done": p}})
            except Exception as e:
                tries[p] = tries.get(p, 0) + 1
                errors.append(f"{PLAT[p]}: {str(e)[:300]}")
        if not errors:
            await drop(c)
            await note(f"✅ #{c['_id']} uploaded · {short_title(c)}\n" + "\n".join(links))
            await set_state(last_at=time.time(), last_interval=c["interval"])
        else:
            final = any(n >= 3 for p, n in tries.items() if p not in done)
            await clips.update_one({"_id": c["_id"]}, {"$set": {
                "status": "failed" if final else "queued", "tries": tries}})
            await note(f"⚠️ #{c['_id']} {short_title(c)}\n" + "\n".join(links + errors) +
                       ("\nGave up. Use /edit to retry." if final else "\nWill retry in 10 min."))
            await set_state(last_at=time.time(), last_interval=c["interval"] if final else 10)


async def main():
    await clips.update_many({"status": "uploading"}, {"$set": {"status": "queued"}})
    await app.start()
    task = asyncio.create_task(uploader())
    await idle()
    task.cancel()
    await app.stop()


if __name__ == "__main__":
    app.run(main())
