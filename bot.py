# ══════════════════════════════════════════════════════════════
#  Booru bot — GitHub Actions build
# ══════════════════════════════════════════════════════════════
import io, os, re, glob, json, math, random, shutil, asyncio, tempfile, threading, time, traceback, subprocess, itertools, uuid, hashlib
import discord
from discord import app_commands
from discord.ext import commands
from curl_cffi import requests as cffi

TOKEN       = os.environ["TOKEN"]

# ══════════════════════════════════════════════════════════════
#  CONFIG — the only numbers worth touching
# ══════════════════════════════════════════════════════════════
MAX_ATTACH  = 10     # max files in one reply
POOL        = 200    # candidates pulled from a source before picking
DEFAULT_N   = 5      # default result count
TAG_PAGES   = 3      # tag index depth, higher = slower startup
SEM_N       = 4      # parallel media downloads
DEAD_TTL    = 60     # seconds a failing source stays benched
BUDGET      = 70     # seconds before a search gives up
CLIP_TRIM   = 60     # seconds kept from long videos
FEED_CHANNEL = int(os.environ.get("FEED_CHANNEL") or 0)
FEED_TAGS    = [t.strip() for t in (os.environ.get("FEED_TAGS") or "").split(",") if t.strip()]
FEED_EVERY   = 900
FEED_COUNT   = 3
# ══════════════════════════════════════════════════════════════

IMPERSONATE = "chrome"
UA_BOT      = "PersonalBooruBot/1.0"
FFMPEG      = shutil.which("ffmpeg")
FFPROBE     = shutil.which("ffprobe")

_tls = threading.local()
def _sess():
    s = getattr(_tls, "s", None)
    if s is None:
        s = cffi.Session(impersonate=IMPERSONATE, timeout=25)
        _tls.s = s
    return s

def _sync_get(url, params, headers, binary, timeout):
    r = _sess().get(url, params=params, headers=headers, timeout=timeout)
    return r.status_code, (r.content if binary else r.text)

async def api(url, params=None, headers=None, timeout=15):
    return await asyncio.to_thread(_sync_get, url, params, headers, False, timeout)

async def api_r(url, params=None, headers=None, timeout=15, tries=2):
    st, txt = 0, ""
    for i in range(tries):
        try:
            st, txt = await api(url, params, headers, timeout)
        except Exception:
            if i == tries - 1: raise
            await asyncio.sleep(0.4)
            continue
        if st in (429, 500, 502, 503, 504) and i < tries - 1:
            await asyncio.sleep(0.8)
            continue
        return st, txt
    return st, txt

async def get_bytes(url, referer=None, timeout=12):
    h = {"Accept": "image/*,video/*,*/*"}
    if referer: h["Referer"] = referer
    return await asyncio.to_thread(_sync_get, url, None, h, True, timeout)

def _sync_head(url, nbytes, referer, timeout):
    h = {"Accept": "*/*", "Range": f"bytes=0-{nbytes}"}
    if referer: h["Referer"] = referer
    r = _sess().get(url, headers=h, timeout=timeout, stream=True)
    if r.status_code not in (200, 206): return r.status_code, b""
    buf = bytearray()
    for chunk in r.iter_content(262144):
        if chunk: buf.extend(chunk)
        if len(buf) >= nbytes: break
    return r.status_code, bytes(buf)

async def head_get(url, nbytes, referer=None, timeout=25):
    return await asyncio.to_thread(_sync_head, url, nbytes, referer, timeout)

_SEM = asyncio.Semaphore(SEM_N)
_RG_SEM = asyncio.Semaphore(2)
DEAD = {}
SOFT = {"redgifs", "eporner", "reddit"}

# ───────── media encode ─────────
def _probe(path):
    try:
        r = subprocess.run([FFPROBE, "-v", "error", "-show_entries", "format=duration",
                            "-of", "default=nw=1:nk=1", path],
                           capture_output=True, text=True, timeout=25)
        return float(r.stdout.strip())
    except Exception: return 0.0

def _prep_media(data, ext, limit, trim=None):
    if not FFMPEG or not FFPROBE or not data: return [(data, ext)]
    with tempfile.TemporaryDirectory() as td:
        src = os.path.join(td, "in." + (ext or "webm"))
        try:
            with open(src, "wb") as f: f.write(data)
            dur = _probe(src)
            if dur <= 0: dur = 30.0
            if trim: dur = min(dur, float(trim))
            parts = max(1, min(MAX_ATTACH, math.ceil(dur / 90.0)))
            seg = dur / parts
            total = limit * parts * 0.80
            kbps = max(150, int((total * 8 / dur) / 1000) - 48)
            kbps = min(kbps, 2000)
            pat = os.path.join(td, "p_%02d.mp4")
            subprocess.run(
                [FFMPEG, "-y", "-loglevel", "error", "-i", src,
                 "-map", "0:v:0", "-map", "0:a:0?",
                 "-c:v", "libx264", "-preset", "ultrafast",
                 "-b:v", f"{kbps}k", "-maxrate", f"{int(kbps*1.4)}k", "-bufsize", f"{kbps*2}k",
                 "-pix_fmt", "yuv420p", "-vf", "scale='min(640,iw)':-2",
                 "-c:a", "aac", "-b:a", "48k", "-ac", "2",
                 "-t", str(int(dur) + 1),
                 "-f", "segment", "-segment_time", f"{seg:.2f}",
                 "-reset_timestamps", "1", pat],
                check=True, timeout=600, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            outs = sorted(glob.glob(os.path.join(td, "p_*.mp4")))[:MAX_ATTACH]
            res = []
            for p in outs:
                with open(p, "rb") as f: b = f.read()
                if b: res.append((b, "mp4"))
            return res or [(data, ext)]
        except Exception: return [(data, ext)]

def is_mkv(b): return b[:4] == b"\x1a\x45\xdf\xa3"

def _ep_video(data, limit):
    out = _prep_media(data, "mp4", limit, CLIP_TRIM)
    if not out: return None
    if len(out) == 1 and len(out[0][0]) == len(data):
        return None
    return out

def _prep_url(url, limit, trim, referer):
    if not FFMPEG: return None
    with tempfile.TemporaryDirectory() as td:
        pat = os.path.join(td, "p_%02d.mp4")
        hdr = f"Referer: {referer}\r\n" if referer else ""
        kbps = 900
        try:
            subprocess.run(
                [FFMPEG, "-y", "-loglevel", "error",
                 "-user_agent", "Mozilla/5.0",
                 "-headers", hdr,
                 "-i", url,
                 "-map", "0:v:0", "-map", "0:a:0?",
                 "-c:v", "libx264", "-preset", "ultrafast",
                 "-b:v", f"{kbps}k", "-maxrate", f"{int(kbps*1.4)}k", "-bufsize", f"{kbps*2}k",
                 "-pix_fmt", "yuv420p", "-vf", "scale='min(640,iw)':-2",
                 "-c:a", "aac", "-b:a", "48k", "-ac", "2",
                 "-t", str(trim),
                 "-f", "segment", "-segment_time", str(trim),
                 "-reset_timestamps", "1", pat],
                check=True, timeout=70, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except Exception:
            return None
        res = []
        for p in sorted(glob.glob(os.path.join(td, "p_*.mp4"))):
            with open(p, "rb") as f: b = f.read()
            if b and len(b) <= limit: res.append((b, "mp4"))
        return res or None

EP_XHR = "https://www.eporner.com/xhr/video/{vid}"

def _find_src(node):
    if isinstance(node, str): return node if node.startswith("http") else None
    if isinstance(node, dict):
        for v in node.values():
            r = _find_src(v)
            if r: return r
    if isinstance(node, list):
        for v in node:
            r = _find_src(v)
            if r: return r
    return None

def _cands(payload):
    out = []
    srcs = payload.get("sources") or {}
    for key in ("mp4", "h264", "webm"):
        node = srcs.get(key)
        items = node if isinstance(node, list) else ([node] if isinstance(node, dict) else [])
        for it in items:
            if not isinstance(it, dict): continue
            u = it.get("src") or it.get("url")
            if not u: continue
            try: r = int(it.get("res") or 0)
            except Exception: r = 0
            out.append((r, u))
    if not out:
        u = _find_src(srcs)
        if u: out.append((0, u))
    out.sort(key=lambda x: (x[0] if x[0] >= 240 else 10000, x[0]))
    return out[:3]

def _ep_grab(vid, max_bytes):
    s = cffi.Session(impersonate=IMPERSONATE, timeout=25)
    h = {"Referer": "https://www.eporner.com/", "Accept": "*/*"}
    emb = s.get(f"https://www.eporner.com/embed/{vid}/", headers=h)
    if emb.status_code != 200: return emb.status_code, b"", f"embed {emb.status_code}"
    m = re.search(r"player\.hash\s*=\s*'([0-9a-f]+)'", emb.text)
    if not m: return 200, b"", "no hash on page"
    hsh = m.group(1)
    variants = [{"hash": hsh, "domain": "www.eporner.com", "fallback": "true", "res": "480"},
                {"hash": hsh, "domain": "eporner.com", "fallback": "true"},
                {"hash": hsh, "fallback": "true"}]
    x, src, last = None, None, ""
    for q in variants:
        x = s.get(EP_XHR.format(vid=vid), params=q, headers=h)
        if x.status_code != 200:
            last = f"xhr {x.status_code}"; continue
        try: src = _find_src(json.loads(x.text))
        except Exception: src = None
        if src: break
        last = f"no src: {x.text[:200]}"
    if not src: return (x.status_code if x else 0), b"", (last or "no src")
    r = s.get(src, headers={**h, "Range": f"bytes=0-{max_bytes}"}, stream=True)
    if r.status_code not in (200, 206): return r.status_code, b"", f"mp4 {r.status_code}"
    buf = bytearray()
    for chunk in r.iter_content(262144):
        buf.extend(chunk)
        if len(buf) >= max_bytes: break
    return r.status_code, bytes(buf), "ok"

def _prep_path(src, limit, trim):
    if not FFMPEG: return None
    with tempfile.TemporaryDirectory() as td:
        pat = os.path.join(td, "p_%02d.mp4")
        try:
            subprocess.run(
                [FFMPEG, "-y", "-loglevel", "error", "-i", src,
                 "-map", "0:v:0", "-map", "0:a:0?",
                 "-c:v", "libx264", "-preset", "ultrafast", "-crf", "26",
                 "-pix_fmt", "yuv420p", "-vf", "scale='min(640,iw)':-2",
                 "-c:a", "aac", "-b:a", "48k", "-ac", "2",
                 "-t", str(trim),
                 "-f", "segment", "-segment_time", str(trim),
                 "-reset_timestamps", "1", pat],
                check=True, timeout=180, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except Exception:
            return None
        res = []
        for p in sorted(glob.glob(os.path.join(td, "p_*.mp4"))):
            with open(p, "rb") as fh: b = fh.read()
            if b and len(b) <= limit: res.append((b, "mp4"))
        return res or None

def _ep_make(vid, limit, trim):
    s = cffi.Session(impersonate=IMPERSONATE, timeout=45)
    h = {"Referer": "https://www.eporner.com/", "Accept": "*/*"}
    emb = s.get(f"https://www.eporner.com/embed/{vid}/", headers=h)
    if emb.status_code != 200: return None, f"embed {emb.status_code}"
    m = re.search(r"player\.hash\s*=\s*'([0-9a-f]+)'", emb.text)
    if not m: return None, "no hash"
    hsh = m.group(1)
    payload = {}
    for q in ({"hash": hsh, "domain": "www.eporner.com", "fallback": "true", "res": "240"},
              {"hash": hsh, "domain": "www.eporner.com", "fallback": "true", "res": "360"},
              {"hash": hsh, "fallback": "true"}):
        x = s.get(EP_XHR.format(vid=vid), params=q, headers=h)
        if x.status_code != 200: continue
        try: payload = json.loads(x.text)
        except Exception: payload = {}
        if _cands(payload): break
    try: want = float((payload.get("video") or {}).get("duration") or 0)
    except Exception: want = 0.0
    cands = _cands(payload)
    if not want: cands = list(reversed(cands))
    if not cands: return None, f"no src · keys={sorted(payload)[:8]}"

    with tempfile.TemporaryDirectory() as td:
        f = os.path.join(td, "in.mp4")
        for res, src in cands:
            try:
                r = s.get(src, headers=h, stream=True)
                if r.status_code not in (200, 206): continue
                with open(f, "wb") as out:
                    for chunk in r.iter_content(262144):
                        out.write(chunk)
            except Exception:
                continue
            size = os.path.getsize(f)
            got = _probe(f)
            if want and got and got < want * 0.5:
                continue
            if size < 50_000: continue
            if size > 400_000_000: return None, f"huge {size}"
            out = _prep_path(f, limit, trim)
            if out: return out, f"ok {size}b res={res} dur={got:.0f}/{want:.0f}"
        return None, f"all {len(cands)} candidates rejected (want {want:.0f}s)"

# ───────── parsing ─────────
URL_RE    = re.compile(r'(?:file_url|large_file_url|file_url_large)"\s*[:=]\s*"(https?:[\\/]+[^"]+)"')
SAMPLE_RE = re.compile(r'"sample_url"\s*:\s*"(https?:[\\/]+[^"]+)"')
TAGBLOCK  = re.compile(r'<tag\b([^>]*)/?>')

def extract(text):
    urls = [m.group(1) for m in URL_RE.finditer(text)]
    if not urls: urls = [m.group(1) for m in SAMPLE_RE.finditer(text)]
    seen, out = set(), []
    for u in urls:
        u = u.replace("\\/", "/")
        if u not in seen: seen.add(u); out.append(u)
    return out

def parse_tag_rows(text):
    out = {}
    try:
        d = json.loads(text)
        rows = d.get("tag", d) if isinstance(d, dict) else d
        if isinstance(rows, dict): rows = [rows]
        for t in rows:
            if isinstance(t, dict) and t.get("name"):
                try: c = int(t.get("count") or 0)
                except Exception: c = 0
                if c: out[str(t["name"])] = max(out.get(str(t["name"]), 0), c)
    except Exception: pass
    if not out:
        for m in TAGBLOCK.finditer(text):
            a = dict(re.findall(r'(\w+)="([^"]*)"', m.group(1)))
            n, c = a.get("name"), a.get("count")
            if n and c and c.isdigit(): out[n] = max(out.get(n, 0), int(c))
    return out

# ───────── sites ─────────
DAPI = {
    "xbooru": "https://xbooru.com/index.php",
    "safebooru": "https://safebooru.org/index.php",
}
REFERERS = {k: v.rsplit("/", 1)[0] + "/" for k, v in DAPI.items()}
REFERERS.update({"redgifs": "https://www.redgifs.com/", "reddit": "https://www.reddit.com/",
                 "eporner": "https://www.eporner.com/", "pornpics": "https://www.pornpics.com/",
                 "coomer": "https://coomer.su/", "danbooru": "https://danbooru.donmai.us/",
                 "e621": "https://e621.net/", "r34": "https://rule34.xxx/",
                 "realbooru": "https://realbooru.com/",
                 "tw": "https://twitter.com/",
                 "paheal": "https://rule34.paheal.net/"})

async def _dapi(name, tags, limit):
    st, txt = 0, ""
    for extra in ({"json": 1}, {}):
        p = {"page": "dapi", "s": "post", "q": "index", "limit": limit, "tags": tags, **extra}
        st, txt = await api(DAPI[name], p, {"Referer": REFERERS[name]})
        urls = extract(txt)
        if urls: return urls, st, txt[:400]
    return [], st, txt[:400]

async def fetch_xbooru(t, l):    return await _dapi("xbooru", t, l)
async def fetch_safebooru(t, l): return await _dapi("safebooru", t, l)

async def fetch_danbooru(tags, limit):
    limit = min(limit, 200)
    st, txt = await api("https://danbooru.donmai.us/posts.json",
                        {"tags": tags, "limit": limit}, {"Referer": REFERERS["danbooru"]})
    urls = extract(txt)
    if not urls and st == 400:
        st, txt = await api("https://danbooru.donmai.us/posts.json",
                            {"tags": " ".join(tags.split()[:2]), "limit": limit},
                            {"Referer": REFERERS["danbooru"]})
        urls = extract(txt)
    return urls, st, txt[:400]

async def fetch_e621(tags, limit):
    limit = min(limit, 320)
    st, txt = await api("https://e621.net/posts.json", {"tags": tags, "limit": limit},
                        {"Referer": REFERERS["e621"], "User-Agent": UA_BOT})
    try:
        urls = [p["file"]["url"] for p in json.loads(txt).get("posts", [])
                if p.get("file", {}).get("url")]
    except Exception: urls = extract(txt)
    return urls, st, txt[:400]

# ───────── r34 wrapper (keyless, covers rule34.xxx + siblings) ─────────
WRAP = "https://api.r34.app/booru/{site}/posts"
WRAP_REF = "https://r34.app/"

async def _wrap(site, tags, limit):
    st, txt = 0, ""
    for extra in ({"order": "random"}, {}):
        p = {"baseEndpoint": site, "tags": tags, "limit": min(limit, 100), **extra}
        st, txt = await api_r(WRAP.format(site=site), p,
                              {"Referer": WRAP_REF, "Accept": "application/json"})
        urls = []
        try:
            for post in json.loads(txt).get("data", []):
                for f in ("high_res_file", "low_res_file"):
                    u = (post.get(f) or {}).get("url")
                    if u and kind(u) in ("image", "video", "animated"):
                        urls.append(u)
                        break
                else:
                    u = post.get("file_url") or post.get("sample_url") or post.get("preview_url")
                    if u and kind(u) in ("image", "video", "animated"):
                        urls.append(u)
        except Exception:
            pass
        if urls:
            return urls, st, txt[:400]
    return [], st, txt[:400]

async def fetch_r34(t, l):       return await _wrap("rule34.xxx", t, l)
async def fetch_realbooru(t, l): return await _wrap("realbooru.com", t, l)

PAHEAL = "https://rule34.paheal.net/api/danbooru/find_posts"
PAHEAL_RE = re.compile(r'file_url="(https?://[^"]+)"')

async def fetch_paheal(tags, limit):
    st, txt = await api_r(PAHEAL, {"tags": tags, "limit": min(limit, 100)},
                          {"Referer": "https://rule34.paheal.net/", "User-Agent": UA_BOT})
    urls = [m.group(1) for m in PAHEAL_RE.finditer(txt)]
    return urls, st, txt[:400]

# ───────── redgifs ─────────
_rg = {"t": None, "exp": 0.0}
RG_DEVICE = str(uuid.uuid4())
RG_DROP = {"1girl", "1boy", "2girls", "2boys", "multiple_girls", "solo_focus",
           "rating:explicit", "rating:questionable", "rating:safe",
           "sort:score", "order:random", "sort:random", "order:score"}

async def _rg_token():
    if _rg["t"] and time.time() < _rg["exp"]:
        return _rg["t"]
    st, txt = await api("https://api.redgifs.com/v2/auth/temporary",
                        {"device_id": RG_DEVICE},
                        {"User-Agent": UA_BOT, "Referer": REFERERS["redgifs"]})
    tok = json.loads(txt).get("token")
    if not tok: raise RuntimeError("redgifs token refused")
    _rg.update(t=token if (token := tok) else tok, exp=time.time() + 3000)
    return tok

RG_SYN = {
    "milf": {"milf", "mature", "cougar", "mom", "stepmom"},
    "petite": {"petite", "tiny"},
    "cellulite": {"cellulite", "thick", "bbw"},
    "joi": {"joi"},
    "teacher": {"teacher", "professor"},
    "neighbor": {"neighbor", "neighbour"},
    "big-ass": {"big-ass", "big-booty"},
    "big-tits": {"big-tits", "big-boobs", "busty"},
    "bimbo": {"bimbo", "bimbofication"},
    "indian": {"indian", "desi", "india", "indian-girl", "desi-girl", "indian-woman", "south-asian"},
    "asian": {"asian", "asian-girl", "japanese", "korean", "thai", "chinese", "filipina", "vietnamese"},
    "ebony": {"ebony", "black", "african", "african-american"},
    "black": {"ebony", "black", "african"},
    "latina": {"latina", "latin", "mexican", "colombian", "brazilian"},
    "arab": {"arab", "arabian", "middle-eastern"},
    "white": {"caucasian", "white"},
    "caucasian": {"caucasian", "white", "european"},
}

# ethnicity needs canonical tag names — "black" is hair/clothing on RedGifs
RG_CANON = {
    "black": ["ebony"], "african": ["ebony"], "ebony": ["ebony"],
    "asian": ["asian"], "indian": ["indian", "desi"], "desi": ["indian", "desi"],
    "latina": ["latina", "latin"], "arab": ["arab"],
    "white": ["caucasian"], "caucasian": ["caucasian"],
}

async def fetch_redgifs(tags, limit):
    if any(w.lower().startswith("r/") for w in tags.split()):
        return [], 200, "r/ -> reddit"
    tok = await _rg_token()
    words = [w for w in tags.split() if w not in RG_DROP]
    if not words: return [], 200, "needs a tag"

    primary, wanted, qparts = None, set(), []
    for w in words:
        wl = w.replace("_", "-").lower()
        if wl in RG_CANON:
            canon = RG_CANON[wl]
            wanted |= set(canon); qparts += canon
            if primary is None: primary = set(canon)
        else:
            wanted.add(wl); wanted |= RG_SYN.get(wl, set()); qparts.append(wl)

    hdr = {"Authorization": f"Bearer {tok}", "User-Agent": UA_BOT,
           "Referer": REFERERS["redgifs"]}

    async def sweep(q, order, pages):
        strong, loose = [], []
        for page in pages:
            try:
                async with _RG_SEM:
                    st, txt = await api_r("https://api.redgifs.com/v2/gifs/search",
                                          {"search_text": q, "count": 60, "device_id": RG_DEVICE,
                                           "order": order, "page": page},
                                          hdr, timeout=20)
            except Exception:
                continue
            try:
                for g in json.loads(txt).get("gifs", []):
                    u = (g.get("urls") or {}).get("sd") or (g.get("urls") or {}).get("hd")
                    if not u: continue
                    gt = {str(x).lower() for x in (g.get("tags") or [])}
                    hit = gt & wanted
                    if hit:
                        strong.append((len(hit), u))
                    elif any(w in t for w in wanted for t in gt):
                        loose.append(u)
            except Exception:
                pass
        return strong, loose

    terms = list(dict.fromkeys(qparts))[:2]
    jobs = [sweep(t, o, random.sample(range(1, 31), 2))
            for t in terms for o in ("latest", "trending")]
    strong, loose = [], []
    for res in await asyncio.gather(*jobs, return_exceptions=True):
        if isinstance(res, tuple):
            strong.extend(res[0]); loose.extend(res[1])
    if not strong and primary:
        s2, l2 = await sweep(" ".join(sorted(primary)), "top", [1, 2, 3, 4])
        strong.extend(s2); loose.extend(l2)
    if not strong and not loose:
        return [], 200, "no exact tag match (redgifs)"

    strong.sort(key=lambda x: -x[0])
    picked = [u for _, u in strong]
    note = f"exact {len(picked)}"
    if len(picked) < 12 and loose:
        add = loose[:36 - len(picked)]
        picked += add
        note += f" +{len(add)} near"
    if not strong:
        note = "off-tag match · " + note

    random.shuffle(loose)
    seen, out = set(), []
    for u in picked + loose:
        if u in seen: continue
        seen.add(u); out.append(u)
    return out[:limit], 200, note

def _ep_src(x):
    if isinstance(x, str): return x or None
    if isinstance(x, dict): return x.get("src") or None
    return None

def _ep_thumb(v):
    for k in ("default_thumb", "image", "thumb"):
        s = _ep_src(v.get(k))
        if s: return s
    th = v.get("thumbs")
    if isinstance(th, list):
        for d in th:
            if isinstance(d, dict) and d.get("size") == "big" and d.get("src"): return d["src"]
        for d in th:
            s = _ep_src(d)
            if s: return s
    elif isinstance(th, dict):
        for k in ("big", "large", "medium", "small"):
            s = _ep_src(th.get(k))
            if s: return s
    return None

async def fetch_eporner(tags, limit):
    words = [w.replace("r/", "").replace("_", " ") for w in tags.split() if w not in RG_DROP]
    q = " ".join(words).strip() or "porn"
    st, txt = await api("https://www.eporner.com/api/v2/video/search/",
                        {"query": q, "per_page": min(limit, 20), "page": random.randint(1, 5),
                         "thumbsize": "big", "order": "top-weekly", "format": "json"},
                        {"Referer": REFERERS["eporner"], "Accept": "application/json"})
    urls = []
    want_vid = MEDIA_MODE == "video"
    try:
        for v in json.loads(txt).get("videos", []):
            if want_vid:
                m = re.search(r"video-([A-Za-z0-9]+)", v.get("url") or "")
                if not m:
                    m = re.search(r"embed/([A-Za-z0-9]+)", v.get("embed") or "")
                if m:
                    h = m.group(1)
                    urls.append(f"https://gvideo.eporner.com/{h}/{h}.mp4")
                continue
            u = _ep_thumb(v)
            if u: urls.append(u)
    except Exception: pass
    return urls, st, txt[:400]

# ───────── reddit ─────────
UA_REDDIT = "python:PersonalBooruBot:v1.0 (by /u/boorubot)"
REDDIT_HOSTS = ["https://api.reddit.com", "https://old.reddit.com", "https://www.reddit.com"]

async def fetch_reddit(tags, limit):
    words = [w for w in tags.split() if w not in RG_DROP]
    sub, rest = None, []
    for w in words:
        if w.lower().startswith("r/"): sub = w[2:]
        else: rest.append(w.replace("_", " "))
    q = " ".join(rest)
    if sub:
        path = f"/r/{sub}/top.json"
        p = {"t": "month", "limit": min(limit, 100), "raw_json": 1, "include_over_18": "on"}
    else:
        path = "/search.json"
        p = {"q": q or "nsfw", "sort": "top", "t": "month",
             "limit": min(limit, 100), "include_over_18": "on", "raw_json": 1}

    st, txt, err = 0, "", ""
    for host in REDDIT_HOSTS:
        try:
            st, txt = await api(host + path, p,
                                {"Accept": "application/json", "User-Agent": UA_REDDIT,
                                 "Referer": "https://www.reddit.com/"}, timeout=7)
        except Exception as e:
            err = f"{type(e).__name__}: {e}"; continue
        if st == 200 and txt.lstrip().startswith(("{", "[")): break
    urls = []
    try:
        for c in json.loads(txt).get("data", {}).get("children", []):
            d = c.get("data") or {}
            imgs = (d.get("preview") or {}).get("images") or []
            if imgs:
                src = (imgs[0].get("source") or {}).get("url")
                if src: urls.append(src.replace("&amp;", "&"))
    except Exception: pass
    return urls, st, (txt[:400] if txt else f"all hosts failed: {err}")

# ───────── redgifs user (specific creator) ─────────
async def fetch_rguser(tags, limit):
    words = [w for w in tags.split() if w not in RG_DROP]
    if not words: return [], 200, "needs a username"
    name = words[0].replace("_", "-").lower()
    n = min(limit, 60)
    try:
        tok = await _rg_token()
    except Exception as e:
        return [], 0, f"token failed: {e}"
    hdr = {"Authorization": f"Bearer {tok}", "User-Agent": UA_BOT,
           "Referer": REFERERS["redgifs"]}

    def pick(payload):
        out = []
        for g in payload.get("gifs", []):
            if str(g.get("userName", "")).lower() != name: continue
            u = (g.get("urls") or {}).get("sd") or (g.get("urls") or {}).get("hd")
            if u: out.append(u)
        return out

    st, txt, urls = 0, "", []
    for order in (random.choice(["top", "latest", "trending"]), "top"):
        try:
            st, txt = await api(f"https://api.redgifs.com/v2/users/{name}/search",
                            {"count": n, "order": order, "page": 1, "device_id": RG_DEVICE},
                            hdr, timeout=20)
        except Exception as e:
            txt = f"failed: {type(e).__name__}"; continue
        try: urls = pick(json.loads(txt))
        except Exception: urls = []
        if urls: break

    if not urls:
        try:
            st, txt = await api("https://api.redgifs.com/v2/gifs/search",
                                {"search_text": name, "count": 100, "order": "top", "page": 1,
                                 "device_id": RG_DEVICE},
                                hdr, timeout=20)
            urls = pick(json.loads(txt))
        except Exception: pass
    if not urls:
        return [], st, f"no clips by `{name}`"

    random.shuffle(urls)
    return urls, st, f"user `{name}` ({len(urls)})"

async def fetch_rgfeed(tags, limit):
    try: tok = await _rg_token()
    except Exception as e: return [], 0, f"token failed: {e}"
    hdr = {"Authorization": f"Bearer {tok}", "User-Agent": UA_BOT,
           "Referer": REFERERS["redgifs"]}

    async def one(order, page):
        try:
            async with _RG_SEM:
                    st, txt = await api_r("https://api.redgifs.com/v2/gifs/search",
                                          {"count": 80, "order": order, "page": page,
                                           "device_id": RG_DEVICE},
                                          hdr, timeout=20)
        except Exception:
            return []
        got = []
        try:
            for g in json.loads(txt).get("gifs", []):
                u = (g.get("urls") or {}).get("sd") or (g.get("urls") or {}).get("hd")
                if u: got.append(u)
        except Exception:
            pass
        return got

    jobs = [one(o, random.randint(1, 40)) for o in ("latest", "trending", "latest")]
    out, seen = [], set()
    for chunk in await asyncio.gather(*jobs, return_exceptions=True):
        if isinstance(chunk, list):
            for u in chunk:
                if u not in seen:
                    seen.add(u); out.append(u)
    if not out: return [], 200, "feed empty"
    random.shuffle(out)
    return out[:limit], 200, f"feed ({len(out)})"

TW_HOSTS = ["https://syndication.twitter.com/srv/timeline-profile/screen-name/{u}",
            "https://cdn.syndication.twimg.com/timeline/profile?screen_name={u}"]
TW_MEDIA = re.compile(r'https://pbs\.twimg\.com/(?:media|ext_tw_video_thumb)/[A-Za-z0-9_\-]+\.(?:jpg|png|webp)')
TW_VID = re.compile(r'https://video\.twimg\.com/[^"\\ ]+?\.mp4')

async def fetch_tw(tags, limit):
    name = (tags.split() or [""])[0].lstrip("@").strip()
    if not name: return [], 200, "needs a username"
    hdr = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                         "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
           "Referer": "https://twitter.com/"}
    st, txt, err = 0, "", ""
    for host in TW_HOSTS:
        url = host.format(u=name) if "{u}" in host else host + name
        try:
            st, txt = await api_r(url, None, hdr, timeout=20)
        except Exception as e:
            err = type(e).__name__; continue
        if st == 200 and len(txt) > 2000: break
    urls, seen = [], set()
    for rx in (TW_VID, TW_MEDIA):
        for m in rx.finditer(txt):
            u = re.sub(r"\?name=\w+$", "?name=orig", m.group(0).replace("\\/", "/"))
            if u not in seen:
                seen.add(u); urls.append(u)
    if not urls:
        return [], st, (txt[:300] if txt else f"all hosts failed: {err}")
    random.shuffle(urls)
    return urls[:limit], 200, f"tw {name}"

# ───────── pornpics (galleries by keyword) ─────────
async def fetch_pornpics(tags, limit):
    q = " ".join(w.replace("_", " ") for w in tags.split() if w not in RG_DROP).strip()
    st, txt = await api("https://www.pornpics.com/search/srch.php",
                        {"q": q or "porn", "lang": "en", "limit": min(limit, 40),
                         "offset": random.randint(0, 200)},
                        {"Referer": "https://www.pornpics.com/", "User-Agent": UA_BOT})
    urls = []
    try:
        for g in json.loads(txt):
            u = g.get("t_url")
            if u: urls.append(u.replace("/460/", "/1280/"))
    except Exception: pass
    return urls, st, txt[:400]

# ───────── coomer (OnlyFans archive, by username) ─────────
COOMER_HOSTS = ["https://coomer.st", "https://coomer.party", "https://coomer.su"]

async def fetch_coomer(tags, limit):
    name = "-".join(w for w in tags.split() if w not in RG_DROP).strip().lower()
    if not name: return [], 200, "needs a username"
    st, txt, err = 0, "", ""
    for host in COOMER_HOSTS:
        try:
            st, txt = await api(f"{host}/api/v1/onlyfans/user/{name}", {"o": 0},
                                {"User-Agent": UA_BOT, "Referer": host + "/",
                                 "Accept": "text/css"})
        except Exception as e:
            err = f"{type(e).__name__}: {e}"; continue
        if st == 200 and txt.lstrip().startswith(("[", "{")): break
    urls = []
    try:
        for p in json.loads(txt):
            f = p.get("file") or {}
            path = f.get("path")
            if path:
                ext = (f.get("name") or "").rsplit(".", 1)[-1].lower()
                if ext in ("jpg", "jpeg", "png", "gif", "webp", "mp4", "webm"):
                    urls.append(COOMER_HOSTS[0] + "/data" + path)
            for a in (p.get("attachments") or []):
                ap = a.get("path")
                if ap: urls.append(COOMER_HOSTS[0] + "/data" + ap)
    except Exception: pass
    return urls, st, (txt[:400] if txt else f"all hosts failed: {err}")

MEDIA_MODE = "any"
SOURCES = {"xbooru": fetch_xbooru, "danbooru": fetch_danbooru, "safebooru": fetch_safebooru,
           "e621": fetch_e621, "r34": fetch_r34, "paheal": fetch_paheal,
           "realbooru": fetch_realbooru, "redgifs": fetch_redgifs,
           "rgfeed": fetch_rgfeed, "rguser": fetch_rguser, "eporner": fetch_eporner,
           "pornpics": fetch_pornpics, "coomer": fetch_coomer, "reddit": fetch_reddit}

# Chains are tried top to bottom. Move a name up to favour it,
# delete a name to drop it, add a name to extend the catalogue.
AUTO_ORDER  = ["r34", "xbooru", "danbooru", "e621", "safebooru", "redgifs"]
ANIME_ORDER = ["danbooru", "r34", "xbooru", "safebooru", "e621", "paheal"]
WEST_ORDER  = ["danbooru", "r34", "xbooru"]

PLAN = {
    "auto":  [(n, "") for n in AUTO_ORDER],
    "anime": [(n, "") for n in ANIME_ORDER],
    "west":  [(n, "") for n in WEST_ORDER],
    "real":  [("redgifs", ""), ("realbooru", ""), ("eporner", ""),
              ("pornpics", ""), ("coomer", ""), ("reddit", "")],
    "feed":  [("rgfeed", "")],
    "artist": [("tw", ""), ("rguser", ""), ("r34", "artist:{name}"),
               ("paheal", "artist:{name}"), ("coomer", "")],
}
REAL_SITES = {"realbooru", "redgifs", "rgfeed", "eporner", "pornpics", "coomer", "rguser", "reddit"}

IMG = (".jpg", ".jpeg", ".png", ".webp")
ANIM = (".gif",)
VID = (".mp4", ".webm", ".mov", ".mkv")

def kind(u):
    u = u.lower().split("?")[0]
    if u.endswith(VID): return "video"
    if u.endswith(ANIM): return "animated"
    if u.endswith(IMG): return "image"
    return "other"

def diag(status, snippet):
    s = snippet.strip()
    if "Just a moment" in s or "challenge-platform" in s: return "Cloudflare challenge"
    if status == 401: return "HTTP 401 (needs key)"
    if status != 200: return f"HTTP {status}"
    if s[:1] == "<" and "file_url" not in s: return "HTML/XML, no posts"
    if not s or s == "[]": return "HTTP 200, empty"
    return f"HTTP {status}"

# ───────── tag index ─────────
TAG_INDEX, TAG_STATUS = [], "not started"
LIVE_CACHE = {}
PSEUDO = [("rating:explicit", 0), ("rating:questionable", 0), ("rating:safe", 0),
          ("sort:score", 0), ("order:random", 0)]
PSEUDO_NAMES = {n for n, _ in PSEUDO}

SEED = """1girl 1boy 2girls 3girls multiple_girls solo solo_focus male_focus female
blue_eyes brown_hair blonde_hair black_hair red_hair white_hair long_hair short_hair
twintails ponytail blush smile open_mouth breasts large_breasts small_breasts huge_breasts
cleavage navel thighs ass big_ass pussy nipples penis large_penis huge_penis hyper_penis
nude naked topless bottomless lingerie panties bra bikini swimsuit dress skirt
thighhighs stockings boots glasses hat ribbon bow headphones sword gun outdoors sky
tree water bed sitting standing lying kneeling looking_at_viewer from_behind close-up
looking_to_the_side looking_at_penis half-closed_eyes smirk smug biting_lip wide_eyes
covering_mouth sweatdrop nervous 3d 3dcg blender_(medium) pale_skin
futanari yuri yaoi tentacles monster_girl catgirl elf demon angel
heart sweat cum sex vaginal anal oral paizuri masturbation
thick_thighs wide_hips curvy slim petite muscular tomboy milf
mature_female age_difference shotacon onee-shota ara_ara gyaru bimbo
brother_and_sister incest siblings twincest imouto brocon siscon hetero
helen_parr elastigirl violet_parr dash_parr the_incredibles edna_mode
hand_holding headpat hugging kiss forehead_kiss lap_pillow leaning_forward
whispering hand_on_shoulder arm_around_waist tall_female short_male size_difference
teacher student naked_apron massage drunk cooking question_mark heart-shaped_pupils
makeup lipstick long_nails tube_top miniskirt high_heels scan artbook_scan
halftone screentone sepia monochrome greyscale retro retro_artstyle vintage
comic multiple_panels speech_bubble 4koma oekaki pin-up film_grain
asian indian caucasian ebony latina arab desi dark_skin tanned_skin real photo cosplay
pornstar amateur spread_legs doggystyle missionary cowgirl animated
hatsune_miku vocaloid pokemon touhou original fate_(series) genshin_impact
artist:unknown highres absurdres wallpaper""".split()

async def _tag_api(name, pid):
    for extra in ({"json": 1}, {}):
        try:
            st, txt = await api(DAPI[name],
                {"page": "dapi", "s": "tag", "q": "index", "limit": 1000, "pid": pid, **extra},
                {"Referer": REFERERS[name]})
            rows = parse_tag_rows(txt)
            if rows: return rows
        except Exception: pass
    return {}

async def load_tags():
    global TAG_INDEX, TAG_STATUS
    TAG_STATUS = "loading"; counts = {}
    for name in ("xbooru", "danbooru"):
        got = {}
        for pid in range(TAG_PAGES):
            rows = await _tag_api(name, pid)
            if not rows: break
            got.update(rows)
            await asyncio.sleep(1.5)
        for k, v in got.items(): counts[k] = max(counts.get(k, 0), v)
    for t in SEED: counts.setdefault(t, 1)
    TAG_INDEX = sorted(counts.items(), key=lambda kv: -kv[1])[:400000]
    TAG_STATUS = f"ready ({len(TAG_INDEX):,} tags)"
    print("TAG INDEX:", TAG_STATUS)

async def live_tag_lookup(frag):
    if len(frag) < 3: return []
    if frag in LIVE_CACHE: return LIVE_CACHE[frag]
    out = {}
    for name in ("xbooru",):
        try:
            if name == "danbooru":
                st, txt = await api("https://danbooru.donmai.us/tags.json",
                                    {"search[name_matches]": f"*{frag}*", "limit": 60},
                                    {"Referer": REFERERS["danbooru"]})
                for t in json.loads(txt):
                    if t.get("name"): out[t["name"]] = int(t.get("post_count") or 0)
            else:
                st, txt = await api(DAPI[name],
                    {"page": "dapi", "s": "tag", "q": "index", "json": 1,
                     "limit": 100, "name_pattern": f"%{frag}%"}, {"Referer": REFERERS[name]})
                out.update(parse_tag_rows(txt))
        except Exception: continue
        if len(out) > 30: break 
    try: out.update(await r34_tags(frag))
    except Exception: pass
    res = sorted(out.items(), key=lambda kv: -kv[1])[:30]
    LIVE_CACHE[frag] = res
    return res

async def r34_tags(frag, limit=30):
    st, txt = await api_r("https://api.r34.app/booru/rule34.xxx/tags",
                          {"baseEndpoint": "rule34.xxx", "tag": frag, "limit": limit},
                          {"Referer": WRAP_REF, "Accept": "application/json"})
    out = {}
    try:
        for t in json.loads(txt).get("data", []):
            if t.get("name"): out[t["name"]] = int(t.get("count") or 0)
    except Exception: pass
    return out

def mk_choice(n, c, neg, prefix):
    label = f"{n} · filter" if n in PSEUDO_NAMES else f"{n} · {c:,}"
    return app_commands.Choice(name=label[:100],
        value=(prefix + " " + ("-" if neg else "") + n).strip()[:100])

async def tags_ac(interaction: discord.Interaction, current: str):
    if not TAG_INDEX:
        return [app_commands.Choice(name=f"index {TAG_STATUS}", value=current or "1girl")]
    raw = current.replace("_", " "); parts = raw.split(" ")
    prefix = " ".join(parts[:-1]); frag = parts[-1].lower()
    neg = frag.startswith("-"); frag = frag[1:] if neg else frag
    if not frag:
        return [mk_choice(n, c, neg, prefix) for n, c in (PSEUDO + TAG_INDEX)[:25]]
    starts, contains = [], []
    for n, c in TAG_INDEX:
        if n.startswith(frag): starts.append((n, c))
        elif frag in n: contains.append((n, c))
        if len(starts) >= 20: break
    out = (starts + contains)[:25]
    if len(out) < 5 and len(frag) >= 2:
        try: live = await asyncio.wait_for(live_tag_lookup(frag), 2.0)
        except Exception: live = []
        have = {n for n, _ in out}
        out = (out + [(n, c) for n, c in live if n not in have])[:25]
    if not out: out = list(TAG_INDEX[:25])
    return [mk_choice(n, c, neg, prefix) for n, c in out]

# ───────── search ─────────
async def total_count(source, tags):
    try:
        if source in DAPI:
            st, txt = await api(DAPI[source],
                {"page": "dapi", "s": "post", "q": "index", "json": 1, "limit": 1, "tags": tags},
                {"Referer": REFERERS[source]})
            d = json.loads(txt)
            if isinstance(d, dict):
                return int(d.get("@attributes", {}).get("count") or 0)
        elif source in ("e621", "danbooru"):
            host = "https://e621.net" if source == "e621" else "https://danbooru.donmai.us"
            st, txt = await api(host + "/counts/posts.json", {"tags": tags},
                                {"Referer": REFERERS[source], "User-Agent": UA_BOT})
            return int(json.loads(txt).get("counts", {}).get("posts") or 0)
    except Exception: pass
    return None

async def _fetch_media(name, u, limit):
    for ref in (REFERERS.get(name), None):
        if name == "eporner" and kind(u) == "video":
            vid = u.rsplit("/", 1)[-1].split(".")[0]
            out, why = await asyncio.to_thread(_ep_make, vid, limit, CLIP_TRIM)
            if out: return out
            continue
        try: code, data = await get_bytes(u, ref)
        except Exception: continue
        if code != 200 or not data or len(data) > 200_000_000: continue
        ext = (u.split("?")[0].rsplit(".", 1)[-1].lower() or "jpg")[:4]
        k = kind(u)
        if k == "animated":
            return ([(data, "gif")] if len(data) <= limit
                    else await asyncio.to_thread(_prep_media, data, "gif", limit))
        if k == "video" or is_mkv(data):
            if ext == "mp4" and len(data) <= limit:
                return [(data, "mp4")]
            return await asyncio.to_thread(_prep_media, data, ext, limit)
        return [(data, ext)] if len(data) <= limit else []
    return []

async def _guarded(name, u, limit):
    async with _SEM:
        return await _fetch_media(name, u, limit)

async def collect(source, tags, count, media, limit, links=False):
    plan = PLAN.get(source) or [(source, "")]
    last = ("", 0, 0, 0, "")
    has_r = any(w.lower().startswith("r/") for w in tags.split())
    for name, extra in plan:
        if has_r and name == "redgifs": continue
        if name == "eporner" and media == "video" and source != "eporner": continue
        if DEAD.get(name, 0) > time.time(): continue
        q = extra.format(name=tags) if extra else tags
        try: urls, st, snip = await SOURCES[name](q, POOL)
        except Exception as e:
            DEAD[name] = time.time() + DEAD_TTL
            last = (name, 0, 0, 0, f"exception: {e}"); continue
        if media == "image":  urls = [u for u in urls if kind(u) == "image"]
        elif media == "video": urls = [u for u in urls if kind(u) in ("video", "animated")]
        elif media == "animated": urls = [u for u in urls if kind(u) == "animated"]
        if not urls:
            if st != 200:
                DEAD[name] = time.time() + DEAD_TTL
            last = (name, 0, 0, st, snip)
            continue
        DEAD.pop(name, None)
        head = urls[:max(count * 3, 6)]
        random.shuffle(head)
        urls = head + urls[len(head):]
        if links:
            return [], urls[:count], len(urls), 0, st, snip, name
        picks = urls[:max(count, 1)]
        results = await asyncio.gather(*[_guarded(name, u, limit) for u in picks])
        files, link_out = [], []
        for u, pieces in zip(picks, results):
            if not pieces:
                link_out.append(u); continue
            for pd, pe in pieces:
                if len(files) >= MAX_ATTACH: break
                files.append(discord.File(io.BytesIO(pd), filename=f"{len(files)}.{pe}"))
            if len(files) >= MAX_ATTACH: break
        if files or link_out:
            return files, link_out, len(urls), len(picks), st, snip, name
        last = (name, len(urls), len(picks), st, snip)
    return [], [], last[1], last[2], last[3], last[4], last[0]

def fallback_note(source, used):
    if source == "real" and used and used not in REAL_SITES:
        return f"\n⚠ fell back to `{used}` (drawn)"
    return ""

async def safe_send(interaction, content, files=None, ephemeral=False):
    kwargs = {}
    if files:
        kwargs["files"] = files
    if ephemeral:
        kwargs["ephemeral"] = True
    try:
        await interaction.followup.send(str(content)[:1900], **kwargs)
        return
    except Exception as e:
        traceback.print_exc()
        try:
            await interaction.followup.send(
                str(content)[:1400] + f"\n(send failed: `{type(e).__name__}`)", ephemeral=True)
        except Exception:
            traceback.print_exc()

async def deliver(interaction, tags, source, count, media, links):
    global MEDIA_MODE
    MEDIA_MODE = media
    await interaction.response.defer()
    limit = (interaction.guild.filesize_limit if interaction.guild else 10_485_760) - 1_000_000
    n = max(1, min(count, MAX_ATTACH))
    try:
        files, link_out, found, tried, st, snip, used = await asyncio.wait_for(
            collect(source, tags, n, media, limit, links), timeout=BUDGET)
    except asyncio.TimeoutError:
        return await safe_send(interaction,
            f"`{tags}` — timed out after {BUDGET}s. Try a specific `source`.", ephemeral=True)
    except Exception as e:
        return await safe_send(interaction,
            f"`{tags}` — `{type(e).__name__}: {e}`", ephemeral=True)

    if not files and not link_out and "r/" in tags:
        stripped = " ".join(str(w) for w in tags.split() if not str(w).lower().startswith("r/"))
        if stripped:
            try:
                files, link_out, found, tried, st, snip, used = await asyncio.wait_for(
                    collect(source, stripped, n, media, limit, links), timeout=BUDGET)
            except Exception:
                pass

    if not files and not link_out:
        return await safe_send(interaction,
            f"**{used or source}** `{tags}` — nothing.\n"
            f"{diag(st, snip)} · {found} · {tried} tried\n```{snip[:250]}```", ephemeral=True)

    try:
        total = await asyncio.wait_for(total_count(used, tags), timeout=6)
    except Exception:
        total = None

    head = f"`{tags}` · {used} · {len(files) + len(link_out)}"
    if total is not None: head += f" of ~{total:,}"
    if snip.startswith("off-tag"): head += " ⚠ off-tag"
    if link_out: head += "\n" + "\n".join(str(x) for x in link_out[:5])
    if used == "eporner" and media == "video" and link_out:
        head += "\n⚠ video fetch failed"
    await safe_send(interaction, head, files or None)

FEED_SEEN, FEED_ORDER, _FEED_STARTED, _FEED_RR = set(), [], False, {"i": 0}

def _feed_src(tag):
    low = tag.lower()
    for p, s in (("tw:", "tw"), ("r34:", "r34"), ("rg:", "rguser"), ("coomer:", "coomer")):
        if low.startswith(p): return s, tag[len(p):]
    return "artist", tag

def _feed_key(b):
    k = hashlib.md5(b[:65536]).hexdigest()
    if k in FEED_SEEN: return None
    FEED_SEEN.add(k); FEED_ORDER.append(k)
    if len(FEED_ORDER) > 600: FEED_SEEN.discard(FEED_ORDER.pop(0))
    return k

async def _feed_once(ch):
    if not FEED_TAGS:
        src, q = "feed", "random"
    else:
        _FEED_RR["i"] = (_FEED_RR["i"] + 1) % len(FEED_TAGS)
        src, q = _feed_src(FEED_TAGS[_FEED_RR["i"]])
    files, links, found, tried, st, snip, used = await asyncio.wait_for(
        collect(src, q, FEED_COUNT, "any", 10_485_760), timeout=BUDGET)
    fresh = [f for f in files if _feed_key(f.fp.getvalue())]
    if fresh:
        await ch.send(f"`{q}` · {used}", files=fresh)
    elif links:
        await ch.send(f"`{q}` · {used}\n" + "\n".join(links[:FEED_COUNT]))

async def feed_loop():
    await bot.wait_until_ready()
    ch = bot.get_channel(FEED_CHANNEL)
    if ch is None:
        print("feed: channel not found"); return
    print(f"feed: -> #{ch.name} every {FEED_EVERY}s")
    while not bot.is_closed():
        try: await _feed_once(ch)
        except Exception as e: print("feed error:", type(e).__name__, e)
        await asyncio.sleep(FEED_EVERY)

HELP_FIELDS = [
("1. Core idea", "Tags are exact labels. Space = AND. 3-4 tags is the sweet spot."),
("2. Syntax", "`tag tag` all match · `-tag` exclude · `namespace:value` metatag"),
("3. Structural", "`solo` = exactly one · `1girl` = at least one · `1boy` `2girls`"),
("4. Ratings", "`rating:safe` / `rating:questionable` / `rating:explicit`"),
("5. Real people",
 "`/real` is real-only. RealBooru (images, best tags), RedGifs (video), Eporner:\n"
 "`indian` `desi` `asian` `big-ass` `milf`. One tag at a time.\n"
 "`/booru` never touches these — it is anime-only. `source: r34` for the r34 catalogue."),
("6. Video / gifs",
 "`/video` is anime by default, `source: real` for real clips. Splits long ones inline."),
("7. Archetypes",
 "Dumb blonde: `blonde_hair` `big_breasts` `question_mark`\nCougar: `milf` `mature_female` `age_difference`"),
("8. Retro", "`halftone` `screentone` `sepia` `monochrome` `comic` `scan`"),
]

# ───────── bot ─────────
intents = discord.Intents.default()
intents.message_content = True

class BooruBot(commands.Bot):
    def __init__(self):
        super().__init__(command_prefix="!", intents=intents, help_command=None)
        self.synced = set()

bot = BooruBot()

@bot.tree.error
async def on_app_error(interaction, error):
    try:
        traceback.print_exc()
        msg = f"error: `{type(error).__name__}: {str(error)[:200]}`"
        if interaction.response.is_done():
            await interaction.followup.send(msg, ephemeral=True)
        else:
            await interaction.response.send_message(msg, ephemeral=True)
    except Exception:
        pass

@bot.event
async def on_ready():
    print(f"ONLINE as {bot.user}")
    for g in bot.guilds:
        if g.id in bot.synced: continue
        try:
            bot.tree.copy_global_to(guild=g)
            await bot.tree.sync(guild=g)
            print(f"  {g.name}: {[c.name for c in await bot.tree.fetch_commands(guild=g)]}")
            bot.synced.add(g.id)
        except Exception as e: print(f"  sync FAILED: {e}")
    if len(TAG_INDEX) < 500: asyncio.create_task(load_tags())
    global _FEED_STARTED
    if FEED_CHANNEL and not _FEED_STARTED:
        _FEED_STARTED = True
        asyncio.create_task(feed_loop())

SOURCE_CHOICES = [
    app_commands.Choice(name="auto", value="auto"),
    app_commands.Choice(name="real people", value="real"),
    app_commands.Choice(name="anime / drawn", value="anime"),
] + [app_commands.Choice(name=k, value=k) for k in SOURCES]

MEDIA_CHOICES = [app_commands.Choice(name="any", value="any"),
                 app_commands.Choice(name="image", value="image"),
                 app_commands.Choice(name="video", value="video"),
                 app_commands.Choice(name="animated / gif", value="animated")]

ETHNICITY = {"any": [], "indian": ["indian"], "desi": ["desi"], "asian": ["asian"],
             "caucasian": ["caucasian"], "white": ["white"], "ebony": ["ebony"],
             "black": ["black"], "latina": ["latina"], "arab": ["arab"]}
BUILD = {"any": [], "big ass": ["big-ass"], "thick": ["thick"], "busty": ["big-tits"],
         "slim": ["slim"], "bimbo": ["bimbo"]}

@bot.tree.command(name="booru", description="Anime / drawn search")
@app_commands.autocomplete(tags=tags_ac)
@app_commands.describe(tags="space separated tags", source="anime (default) / real / auto / site",
                       count="how many (1-10)", media="image, video, gif, or any")
@app_commands.choices(source=SOURCE_CHOICES, media=MEDIA_CHOICES)
async def slash_booru(interaction, tags: str, source: str = "anime",
                      count: int = DEFAULT_N, media: str = "any"):
    await deliver(interaction, tags, source, count, media, False)

@bot.tree.command(name="real", description="Real people — pick a tag (one works best)")
@app_commands.describe(ethnicity="heritage — pick 'any' to skip", build="body type",
                       count="how many (1-10)", extra="extra tags", media="image, video, gif, or any")
@app_commands.choices(ethnicity=[app_commands.Choice(name=k, value=k) for k in ETHNICITY],
                      build=[app_commands.Choice(name=k, value=k) for k in BUILD],
                      media=MEDIA_CHOICES)
async def slash_real(interaction, ethnicity: str, build: str = "any",
                     count: int = DEFAULT_N, extra: str = "", media: str = "any"):
    eth, bld = ETHNICITY.get(ethnicity, []), BUILD.get(build, [])
    tags = eth + bld + ([extra.strip()] if extra.strip() else [])
    if not tags: tags = ["solo"]
    await deliver(interaction, " ".join(tags), "real", count, media, False)

@bot.tree.command(name="rgtags", description="Search RedGifs tags")
async def slash_rgtags(interaction, fragment: str):
    await interaction.response.defer()
    try:
        tok = await _rg_token()
        st, txt = await api("https://api.redgifs.com/v2/tags/suggest", {"search": fragment},
                            {"Authorization": f"Bearer {tok}", "User-Agent": UA_BOT,
                             "Referer": REFERERS["redgifs"]})
        names = [t.get("name") for t in (json.loads(txt).get("tags") or []) if t.get("name")]
    except Exception as e:
        return await interaction.followup.send(f"lookup failed: `{type(e).__name__}`")
    if not names:
        return await interaction.followup.send(f"no RedGifs tag matching `{fragment}`", ephemeral=True)
    await interaction.followup.send("**RedGifs tags:** " + ", ".join(f"`{n}`" for n in names[:30]))

@bot.tree.command(name="video", description="Anime video / gif results — encoded inline")
@app_commands.autocomplete(tags=tags_ac)
@app_commands.describe(tags="tags", source="anime (default) / real / auto / site",
                       count="how many (1-10)")
@app_commands.choices(source=SOURCE_CHOICES)
async def slash_video(interaction, tags: str, source: str = "anime", count: int = 2):
    await deliver(interaction, tags, source, count, "video", False)

@bot.tree.command(name="vidtest", description="Diagnose the video pipeline on a tag or URL")
async def slash_vidtest(interaction, target: str):
    await interaction.response.defer()
    global MEDIA_MODE
    MEDIA_MODE = "video"
    DEAD.pop("eporner", None)
    urls = [target] if target.startswith("http") else []
    if not urls:
        try: urls, _, _ = await fetch_eporner(target, 2)
        except Exception as e:
            return await interaction.followup.send(f"search failed: `{type(e).__name__}`")
    if not urls:
        return await interaction.followup.send("no url found", ephemeral=True)
    u = urls[0]
    vid = u.rsplit("/", 1)[-1].split(".")[0]
    out, why = await asyncio.to_thread(_ep_make, vid, 24_000_000, 20)
    if out:
        await interaction.followup.send(f"`{vid}` · {why} · sizes {[len(b) for b, _ in out]}")
    else:
        await interaction.followup.send(f"`{vid}` · failed: {why}")

@bot.tree.command(name="random", description="Random real clips — no tag needed")
@app_commands.describe(count="how many (1-10)", media="image, video, gif, or any")
@app_commands.choices(media=MEDIA_CHOICES)
async def slash_random(interaction, count: int = DEFAULT_N, media: str = "video"):
    await deliver(interaction, "random", "feed", count, media, False)

@bot.tree.command(name="artist", description="Find one creator by name")
@app_commands.describe(name="creator or artist name", count="how many (1-10)",
                       media="image, video, gif, or any")
@app_commands.choices(media=MEDIA_CHOICES)
async def slash_artist(interaction, name: str, count: int = DEFAULT_N, media: str = "any"):
    await deliver(interaction, name.strip().replace(" ", "_"), "artist", count, media, False)

@bot.tree.command(name="sources", description="Health-check every source in parallel")
async def slash_sources(interaction):
    await interaction.response.defer()
    TEST = {"redgifs": "solo", "reddit": "milf", "eporner": "indian",
            "pornpics": "milf", "coomer": "mia-khalifa", "rguser": "mia",
            "r34": "1girl", "realbooru": "blonde", "paheal": "1girl"}
    async def one(name):
        try:
            urls, st, snip = await SOURCES[name](TEST.get(name, "1girl"), 3)
            return f"{name:<10} {st:<4} {'OK' if urls else diag(st, snip)} ({len(urls)})"
        except Exception as e:
            return f"{name:<10} ERR  {type(e).__name__}"
    lines = await asyncio.gather(*[one(n) for n in SOURCES])
    lines.append("--- indian ---")
    async def two(name):
        try:
            urls, st, snip = await SOURCES[name]("indian", 3)
            return f"{name:<10} {st:<4} {'HAS INDIAN' if urls else diag(st, snip)} ({len(urls)})"
        except Exception as e:
            return f"{name:<10} ERR  {type(e).__name__}"
    lines += await asyncio.gather(*[two(n) for n in ("redgifs", "eporner")])
    await interaction.followup.send("```\n" + "\n".join(lines) + "```")

@bot.tree.command(name="dbg", description="Raw API response for a source")
async def slash_dbg(interaction, source: str, tags: str = "1girl"):
    await interaction.response.defer()
    DEAD.pop(source, None)
    if source not in SOURCES:
        return await interaction.followup.send(f"pick: {', '.join(SOURCES)}", ephemeral=True)
    try: urls, st, snip = await SOURCES[source](tags, 5)
    except Exception as e:
        return await interaction.followup.send(f"`{source}` raised: `{type(e).__name__}: {e}`")
    await interaction.followup.send(f"**{source}** · `{tags}`\nHTTP {st} · {len(urls)}\n```{snip[:500]}```")

@bot.tree.command(name="tags", description="Look up a tag and its post count")
async def slash_tags(interaction, fragment: str = ""):
    await interaction.response.defer()
    DEAD.clear()
    f = fragment.replace("_", " ").lower().strip()
    hits = [x for x in TAG_INDEX if f in x[0]][:40] if f else TAG_INDEX[:40]
    if len(hits) < 5 and len(f) >= 2:
        try: hits += [x for x in await live_tag_lookup(f) if x not in hits]
        except Exception: pass
    if not hits:
        return await interaction.followup.send(f"no tag matching `{fragment}`", ephemeral=True)
    await interaction.followup.send(f"**`{fragment}`**\n```" +
        "\n".join(f"{n} — {c:,}" for n, c in hits[:40]) + "```")

@bot.tree.command(name="nsfwhelp", description="Tag guide")
async def slash_help(interaction):
    await interaction.response.defer()
    e = discord.Embed(title="Booru tag guide", colour=0xE91E63)
    for n, v in HELP_FIELDS: e.add_field(name=n, value=v, inline=False)
    await interaction.followup.send(embed=e)

print("Bot launching.")
bot.run(TOKEN)
