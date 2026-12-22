#!/usr/bin/env python3
"""GC Forwarder web panel - control the forward/copy loop from a browser.

Env vars: PANEL_PASSWORD (required), SECRET_KEY (recommended),
          IG_SESSIONID (optional auto-connect), PORT (set by Railway).
"""
import hmac
import json
import os
import random
import re
import secrets
import threading
import time
from collections import deque
from datetime import datetime
from functools import wraps

from flask import Flask, jsonify, redirect, render_template_string, request, session
from instagrapi import Client

try:
    from igrapiweb import make_ig_web_socket
    from igrapiweb.graphql import build_text_send_variables, web_graphql_call
    IGW = True
except Exception:
    IGW = False

PANEL_PASSWORD = os.environ.get("PANEL_PASSWORD", "")
if not PANEL_PASSWORD:
    raise SystemExit("Set the PANEL_PASSWORD environment variable.")

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
app.config.update(SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SAMESITE="Lax",
                  SESSION_COOKIE_SECURE=bool(os.environ.get("RAILWAY_ENVIRONMENT")))

MAX_RETRIES, MIN_INTERVAL = 3, 0.1
CUTOUT_RE = re.compile(r"cutout_photo_(\d+)")


class State:
    def __init__(self):
        self.lock = threading.RLock()      # guards fields below
        self.cl_lock = threading.Lock()    # serialises instagrapi calls
        self.cl = None
        self.sid = ""
        self.user_id = ""
        self.msgs = {}                     # id -> message dict
        self.source = ""
        self.job = None                    # worker thread
        self.stop = threading.Event()
        self.running = False
        self.sent = 0
        self.max_count = None
        self.desc = ""
        self.log = deque(maxlen=300)


S = State()


def log(msg):
    with S.lock:
        S.log.append(f"[{datetime.now():%H:%M:%S}] {msg}")


# ---------------------------------------------------------------- IG helpers
def _fmt_time(ts):
    try:
        ts = float(ts)
        return datetime.fromtimestamp(ts / 1_000_000 if ts > 1e14 else ts).strftime("%d %b %H:%M")
    except Exception:
        return ""


def find_cutout_pk(item):
    m = CUTOUT_RE.search(json.dumps(item, default=str))
    return m.group(1) if m else None


def looks_like_sticker(item):
    t = str(item.get("item_type", ""))
    return bool(find_cutout_pk(item)) or t in ("animated_media", "sticker", "placeholder") \
        or "sticker" in t or '"is_sticker": true' in json.dumps(item, default=str).lower()


def fetch_messages(cl, thread_id, limit=25):
    params = {"visual_message_return_type": "unseen", "direction": "older",
              "seq_id": "40065", "limit": str(max(limit, 20))}
    items = cl.private_request(f"direct_v2/threads/{thread_id}/", params=params)["thread"]["items"]
    me, out = str(cl.user_id or ""), []
    for it in items:
        mtype = str(it.get("item_type") or "text")
        base = {"id": str(it.get("item_id")), "is_me": str(it.get("user_id") or "") == me,
                "time": _fmt_time(it.get("timestamp"))}
        text = (it.get("text") or "").strip()
        if mtype == "text" and text:
            out.append({**base, "kind": "text", "text": text})
        elif looks_like_sticker(it):
            out.append({**base, "kind": "sticker", "text": "", "pk": find_cutout_pk(it), "type": mtype})
        if len(out) >= limit:
            break
    return out


def send_native_forward(sock, to_tid, text, from_tid, from_own):
    to_short = sock._short_thread_id(to_tid)
    variables = build_text_send_variables(to_short, text)
    variables["forwarded_from_thread_id"] = str(sock._short_thread_id(from_tid))
    variables["is_forwarded_from_own_message"] = bool(from_own)
    last = None
    for force in (False, True):
        last = web_graphql_call(sock.cookies, "text_send", variables, proxy=sock.proxy,
                                referer=f"https://www.instagram.com/direct/t/{to_tid}/",
                                tokens=sock._gql_token_bundle(force=force))
        if isinstance(last, dict) and last.get("data") and not last.get("errors"):
            return
    errs = last.get("errors") if isinstance(last, dict) else None
    detail = str(errs[0].get("message")) if errs and isinstance(errs[0], dict) else "no data"
    raise RuntimeError(f"Instagram rejected the forward ({detail[:70]})")


def connect(sid):
    sid = sid.strip().strip('"\'')
    if sid.startswith("sessionid="):
        sid = sid[len("sessionid="):]
    cl = Client()
    cl.login_by_sessionid(sid)
    with S.lock:
        S.cl, S.sid, S.user_id = cl, sid, str(cl.user_id)
        S.msgs.clear()
    log(f"Connected (user_id={cl.user_id})")


# -------------------------------------------------------------------- worker
def worker(msg, source, targets, mode, interval, max_count):
    verb = "Sent sticker" if msg["kind"] == "sticker" else ("Forwarded" if mode == "forward" else "Copied")
    sock = None
    if mode == "forward" and msg["kind"] == "text":
        try:
            sock = make_ig_web_socket(sessionid=S.sid)
        except Exception as exc:
            mode = "copy"
            log(f"Native forward unavailable ({exc}); using copy mode.")
    log(f"Started: {verb} every ~{interval:g}s into {len(targets)} chat(s).")
    sent = 0
    try:
        while not S.stop.is_set() and (max_count is None or sent < max_count):
            for tid in targets:
                if S.stop.is_set() or (max_count is not None and sent >= max_count):
                    break
                ok, err = False, ""
                for attempt in range(1, MAX_RETRIES + 1):
                    try:
                        with S.cl_lock:
                            if msg["kind"] == "sticker":
                                S.cl.direct_send_cutout_sticker(msg["pk"], thread_ids=[int(tid)])
                            elif sock:
                                send_native_forward(sock, tid, msg["text"], source, msg["is_me"])
                            else:
                                S.cl.direct_send(msg["text"], thread_ids=[int(tid)])
                        ok = True
                        break
                    except Exception as exc:
                        err = str(exc)[:80]
                        wait = min(30 * attempt, 120)
                        log(f"retry {attempt}/{MAX_RETRIES} for {tid} ({err}); waiting {wait}s")
                        if S.stop.wait(wait):
                            break
                if ok:
                    sent += 1
                    with S.lock:
                        S.sent = sent
                    log(f"{verb} to {tid} ({sent}{'/' + str(max_count) if max_count else ''})")
                elif not S.stop.is_set():
                    log(f"Skipped {tid}: {err}")
            S.stop.wait(max(MIN_INTERVAL, interval * random.uniform(0.9, 1.15)))
    finally:
        with S.lock:
            S.running = False
        log(f"Stopped. {sent} message(s) sent.")


# ---------------------------------------------------------------------- auth
_fails = {}


def client_ip():
    return (request.headers.get("X-Forwarded-For", request.remote_addr or "") or "").split(",")[0].strip()


def need_login(fn):
    @wraps(fn)
    def inner(*a, **k):
        if not session.get("ok"):
            if request.path.startswith("/api/"):
                return jsonify(error="Not logged in"), 401
            return redirect("/login")
        if request.method == "POST" and request.path.startswith("/api/") and not request.is_json:
            return jsonify(error="JSON required"), 400
        return fn(*a, **k)
    return inner


@app.route("/login", methods=["GET", "POST"])
def login():
    err = ""
    if request.method == "POST":
        ip = client_ip()
        count, until = _fails.get(ip, (0, 0))
        if until > time.time():
            err = "Too many attempts. Wait a minute."
        elif hmac.compare_digest(request.form.get("password", "").encode(), PANEL_PASSWORD.encode()):
            _fails.pop(ip, None)
            session["ok"] = True
            return redirect("/")
        else:
            count += 1
            _fails[ip] = (count, time.time() + 60 if count >= 5 else 0)
            time.sleep(1)
            err = "Wrong password."
    return render_template_string(LOGIN, err=err)


@app.route("/logout", methods=["POST"])
def logout():
    session.clear()
    return redirect("/login")


# ----------------------------------------------------------------------- api
@app.route("/")
@need_login
def index():
    return render_template_string(PAGE)


@app.route("/api/status")
@need_login
def status():
    with S.lock:
        return jsonify(connected=bool(S.cl), user_id=S.user_id, running=S.running, sent=S.sent,
                       max=S.max_count, desc=S.desc, igw=IGW, log=list(S.log)[-120:])


@app.route("/api/connect", methods=["POST"])
@need_login
def api_connect():
    try:
        connect((request.json or {}).get("sessionid", ""))
    except Exception as exc:
        return jsonify(error=f"Login failed: {str(exc)[:160]}"), 400
    return jsonify(ok=True)


@app.route("/api/disconnect", methods=["POST"])
@need_login
def api_disconnect():
    S.stop.set()
    with S.lock:
        S.cl, S.sid, S.user_id = None, "", ""
        S.msgs.clear()
    log("Disconnected.")
    return jsonify(ok=True)


@app.route("/api/messages", methods=["POST"])
@need_login
def api_messages():
    tid = str((request.json or {}).get("thread_id", "")).strip()
    if not tid.isdigit():
        return jsonify(error="Thread ID must be numeric."), 400
    if not S.cl:
        return jsonify(error="Connect an account first."), 400
    try:
        with S.cl_lock:
            msgs = fetch_messages(S.cl, int(tid))
    except Exception as exc:
        return jsonify(error=f"Could not fetch messages: {str(exc)[:160]}"), 400
    with S.lock:
        S.msgs = {m["id"]: m for m in msgs}
        S.source = tid
    return jsonify(messages=msgs)


@app.route("/api/start", methods=["POST"])
@need_login
def api_start():
    d = request.json or {}
    with S.lock:
        if S.running:
            return jsonify(error="A job is already running. Stop it first."), 400
        msg = S.msgs.get(str(d.get("message_id")))
        if not S.cl:
            return jsonify(error="Connect an account first."), 400
        if not msg:
            return jsonify(error="Load messages and pick one."), 400
        if msg["kind"] == "sticker" and not msg.get("pk"):
            return jsonify(error="That sticker type can't be re-sent yet."), 400
        targets = [t.strip() for t in re.split(r"[,\s]+", str(d.get("targets", ""))) if t.strip().isdigit()]
        if not targets:
            return jsonify(error="Add at least one numeric target thread ID."), 400
        try:
            interval = max(MIN_INTERVAL, float(d.get("interval") or 10))
        except ValueError:
            return jsonify(error="Delay must be a number."), 400
        mc = str(d.get("max") or "").strip()
        max_count = int(mc) if mc.isdigit() and int(mc) > 0 else None
        mode = "forward" if d.get("mode") == "forward" and IGW else "copy"
        S.stop = threading.Event()
        S.running, S.sent, S.max_count = True, 0, max_count
        S.desc = "cutout sticker" if msg["kind"] == "sticker" else msg["text"][:60]
        S.job = threading.Thread(target=worker, daemon=True,
                                 args=(msg, S.source, targets, mode, interval, max_count))
        S.job.start()
    return jsonify(ok=True)


@app.route("/api/stop", methods=["POST"])
@need_login
def api_stop():
    S.stop.set()
    return jsonify(ok=True)


# ------------------------------------------------------------------ templates
LOGIN = """<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>Forwarder login</title>
<style>body{margin:0;min-height:100vh;display:grid;place-items:center;background:#e8edf0;font:16px system-ui,sans-serif;color:#14202b}
form{background:#fff;padding:28px;width:min(320px,86vw);border:1px solid #c5d0d8;border-radius:6px;display:grid;gap:12px}
h1{font-size:19px;margin:0}input,button{font:inherit;padding:10px;border-radius:4px;border:1px solid #9fb0bc}
button{background:#0f6b8a;color:#fff;border-color:#0f6b8a;cursor:pointer}input:focus,button:focus-visible{outline:2px solid #0f6b8a;outline-offset:2px}
.e{color:#b3261e;font-size:14px;margin:0}</style>
<form method=post><h1>Forwarder panel</h1>
<input type=password name=password placeholder=Password autofocus required>
{% if err %}<p class=e>{{err}}</p>{% endif %}<button>Log in</button></form>"""

PAGE = """<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>GC Forwarder</title>
<style>
:root{--bg:#e8edf0;--card:#fff;--ink:#14202b;--mut:#5c6d7a;--line:#c5d0d8;--acc:#0f6b8a;--bad:#b3261e;--ok:#1b7a43}
@media(prefers-color-scheme:dark){:root{--bg:#10171c;--card:#182229;--ink:#e3ebf0;--mut:#8ea0ad;--line:#2b3a44;--acc:#4fb3d3;--bad:#ff8a80;--ok:#6fd49a}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.45 system-ui,sans-serif}
main{max-width:760px;margin:0 auto;padding:18px 14px 60px;display:grid;gap:14px}
header{display:flex;justify-content:space-between;align-items:center;gap:10px}h1{font-size:20px;margin:0}
section{background:var(--card);border:1px solid var(--line);border-radius:6px;padding:14px;display:grid;gap:10px}
h2{font-size:15px;margin:0}label{display:grid;gap:4px;color:var(--mut);font-size:13px}
input,select,textarea,button{font:inherit;color:var(--ink);background:var(--card);border:1px solid var(--line);border-radius:4px;padding:9px}
textarea{min-height:64px;resize:vertical}button{cursor:pointer}button.p{background:var(--acc);border-color:var(--acc);color:#fff}
button.d{border-color:var(--bad);color:var(--bad)}button:disabled{opacity:.5;cursor:not-allowed}
:focus-visible{outline:2px solid var(--acc);outline-offset:2px}.row{display:flex;gap:8px;flex-wrap:wrap}.row>*{flex:1 1 140px}
.msgs{display:grid;gap:6px;max-height:260px;overflow:auto}.msg{display:flex;gap:8px;align-items:flex-start;padding:8px;border:1px solid var(--line);border-radius:4px;cursor:pointer}
.msg.dis{opacity:.5;cursor:not-allowed}.msg small{color:var(--mut)}.msg span{overflow-wrap:anywhere}
#st{font-size:13px;padding:4px 9px;border-radius:99px;border:1px solid var(--line)}#st.run{color:var(--ok);border-color:var(--ok)}
#err{color:var(--bad);min-height:1.2em;margin:0;font-size:14px}
pre{margin:0;background:#0d1419;color:#cfe1ea;padding:10px;border-radius:4px;height:240px;overflow:auto;font:12.5px/1.5 ui-monospace,Menlo,monospace;white-space:pre-wrap}
</style>
<main>
<header><h1>GC Forwarder</h1><div class=row style="flex:0 0 auto;align-items:center"><span id=st>idle</span>
<form method=post action=/logout style=margin:0><button>Log out</button></form></div></header>
<p id=err role=alert></p>

<section id=acc><h2>1. Account</h2>
<div id=accOut class=row><label>Session ID<input id=sid type=password autocomplete=off placeholder="Paste sessionid"></label>
<button class=p id=conBtn style="flex:0 0 120px;align-self:end">Connect</button></div>
<div id=accIn class=row hidden><span id=who></span><button class=d id=disBtn style="flex:0 0 120px">Disconnect</button></div></section>

<section><h2>2. Message</h2>
<div class=row><label>Source GC thread ID<input id=src inputmode=numeric></label>
<button id=loadBtn style="flex:0 0 140px;align-self:end">Load messages</button></div>
<div class=msgs id=msgs><small>Load a thread to pick a text or cutout sticker.</small></div></section>

<section><h2>3. Send</h2>
<label>Target GC thread IDs (comma or space separated)<textarea id=tg></textarea></label>
<div class=row><label>Mode<select id=mode><option value=forward>Forward (Forwarded label)</option><option value=copy>Copy (plain)</option></select></label>
<label>Delay (seconds)<input id=iv value=10 inputmode=decimal></label>
<label>Stop after (blank = until stopped)<input id=mx inputmode=numeric></label></div>
<div class=row><button class=p id=goBtn>Start</button><button class=d id=stopBtn disabled>Stop</button></div></section>

<section><h2>Log</h2><pre id=log></pre></section>
</main>
<script>
const $=id=>document.getElementById(id);let picked=null,running=false,connected=false;
async function api(p,b){const r=await fetch('/api/'+p,b===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)});
 if(r.status==401){location='/login';throw 0}const j=await r.json();if(!r.ok)throw new Error(j.error||'Request failed');return j}
const fail=e=>{if(e)$('err').textContent=e.message};const clr=()=>$('err').textContent='';
function esc(s){return s.replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]))}
async function poll(){try{const s=await api('status');connected=s.connected;running=s.running;
 $('accOut').hidden=connected;$('accIn').hidden=!connected;$('who').textContent='Connected as user '+s.user_id;
 const st=$('st');st.className=running?'run':'';st.textContent=running?('running · '+s.sent+(s.max?'/'+s.max:'')+' sent'):'idle';
 $('goBtn').disabled=running;$('stopBtn').disabled=!running;
 if(!s.igw){$('mode').value='copy';$('mode').querySelector('[value=forward]').disabled=true}
 const L=$('log'),atEnd=L.scrollTop+L.clientHeight>=L.scrollHeight-20;L.textContent=s.log.join('\\n');if(atEnd)L.scrollTop=L.scrollHeight}catch(e){}}
$('conBtn').onclick=async()=>{clr();try{await api('connect',{sessionid:$('sid').value});$('sid').value='';poll()}catch(e){fail(e)}};
$('disBtn').onclick=async()=>{clr();await api('disconnect',{});picked=null;$('msgs').innerHTML='';poll()};
$('loadBtn').onclick=async()=>{clr();try{const j=await api('messages',{thread_id:$('src').value});picked=null;const box=$('msgs');box.innerHTML='';
 if(!j.messages.length){box.innerHTML='<small>No text or sticker messages found.</small>';return}
 j.messages.forEach(m=>{const bad=m.kind=='sticker'&&!m.pk;const d=document.createElement('label');d.className='msg'+(bad?' dis':'');
  const label=m.kind=='sticker'?(m.pk?'[cutout sticker]':'[sticker: '+m.type+' - not re-sendable yet]'):esc(m.text.slice(0,200));
  d.innerHTML='<input type=radio name=m '+(bad?'disabled':'')+'><span>'+label+'<br><small>'+(m.is_me?'You':'Them')+' · '+m.time+'</small></span>';
  d.querySelector('input').onchange=()=>picked=m.id;box.appendChild(d)})}catch(e){fail(e)}};
$('goBtn').onclick=async()=>{clr();try{await api('start',{message_id:picked,targets:$('tg').value,mode:$('mode').value,interval:$('iv').value,max:$('mx').value});poll()}catch(e){fail(e)}};
$('stopBtn').onclick=async()=>{clr();await api('stop',{});poll()};
poll();setInterval(poll,2000);
</script>"""

# Optional auto-connect after restarts
if os.environ.get("IG_SESSIONID"):
    try:
        connect(os.environ["IG_SESSIONID"])
    except Exception as _exc:
        log(f"Auto-connect failed: {str(_exc)[:100]}")

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
