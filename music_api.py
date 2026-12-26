#!/usr/bin/env python3
"""HomeHub 音乐页后端（盒子侧 HTTP 服务，端口 8766）。

板子不直连音乐平台，只连这里：
  GET  /ping
  GET  /tabs
  GET  /list?cat=<key>&limit=24        搜索并返回曲目（含已缓存标记）
  GET  /search?q=<词>&limit=6          自由关键词搜索（语音点歌）
  GET  /play?s=<source>&i=<song_id>     解析直链 → 下载缓存到外接盘 → 落 /now
  GET  /audio?key=<key>[&t=<ms>]        读缓存 mp3（支持 Range；t 从指定毫秒起播）
  GET  /now
  GET  /lyric?key=<key>
  GET  /cover?key=<key>
  GET  /fav?key=<key>&on=0|1            收藏/取消收藏（落盘 fav.json）
  GET  /cache                           返回缓存占用

缓存落外接硬盘（不占盒子 /data）：默认 /storage/BE4AECA54AEC5C21/HomeHubMusic
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))

from music_mcp.models import Song  # noqa: E402
from music_mcp.sources import manager  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("music_api")

CACHE = Path(os.getenv("MUSIC_CACHE_DIR", "/storage/BE4AECA54AEC5C21/HomeHubMusic"))
AUDIO_DIR = CACHE / "audio"
COVER_DIR = CACHE / "covers"
LYRIC_DIR = CACHE / "lyrics"
NOW_FILE = CACHE / "now.json"
FAV_FILE = CACHE / "fav.json"
RECENT_FILE = CACHE / "recent.json"
META_DIR = CACHE / "meta"
PORT = int(os.getenv("MUSIC_API_PORT", "8766"))
UA = ("Mozilla/5.0 (Linux; Android 10; SM-A505F) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0 Mobile Safari/537.36")

for d in (AUDIO_DIR, COVER_DIR, LYRIC_DIR, META_DIR):
    d.mkdir(parents=True, exist_ok=True)

# (key, 显示名, 搜索词)。设备端按 key 拉取；顺序与界面 tab 一致。
TABS = [
    ("all", "全部", "轻音乐 钢琴曲"),
    ("light", "轻音乐", "轻音乐 纯音乐"),
    ("piano", "钢琴曲", "钢琴曲"),
    ("sleep", "助眠", "助眠 白噪音"),
    ("classical", "古典", "古典音乐 钢琴"),
    ("pop", "流行", "流行歌曲 热门"),
    ("ost", "影视原声", "影视原声 久石让"),
    ("douyin", "抖音热曲", ""),
    ("fav", "收藏", ""),
    ("recent", "最近", ""),
]
TAB_Q = {k: q for k, _, q in TABS if k not in ("fav", "recent", "douyin")}

# 抖音热曲 = 网易云音乐官方「网络热歌榜」歌单（创作者: 网易云音乐，每天更新，
# 榜单主体就是当下抖音/短视频在刷的歌）。整表落盘缓存 6 小时。
DOUYIN_PLAYLIST_ID = 6723173524
DOUYIN_TTL_SEC = 6 * 3600
DOUYIN_CACHE = CACHE / "douyin.json"
_douyin_alock: Optional[asyncio.Lock] = None

_meta: Dict[str, Dict[str, Any]] = {}
_meta_lock = threading.Lock()

# 收藏：fav.json 是持久化的曲目元数据快照（title/artist/cover_url 等），
# 独立于 meta 目录 —— 收藏的曲子即使还没点播过也能显示完整信息。
_fav_lock = threading.Lock()


def load_favs() -> List[Dict[str, Any]]:
    try:
        data = json.loads(FAV_FILE.read_text("utf-8"))
        return data if isinstance(data, list) else []
    except Exception:
        return []


def save_favs(items: List[Dict[str, Any]]) -> None:
    tmp = FAV_FILE.with_suffix(".part")
    tmp.write_text(json.dumps(items, ensure_ascii=False), "utf-8")
    os.replace(tmp, FAV_FILE)


def fav_meta(key: str) -> Optional[Dict[str, Any]]:
    """取一首歌的元数据：内存 _meta → 落盘 meta 文件，都没有返回 None。"""
    with _meta_lock:
        meta = dict(_meta.get(key) or {})
    if not meta:
        try:
            meta = json.loads(meta_path(key).read_text("utf-8"))
        except Exception:
            meta = {}
    return meta or None


def load_recent() -> List[str]:
    try:
        data = json.loads(RECENT_FILE.read_text("utf-8"))
        return [str(x) for x in data] if isinstance(data, list) else []
    except Exception:
        return []


def push_recent(key: str) -> None:
    """记录最近播放（含语音点歌），最多留 60 首，最新的在最前。"""
    if not key:
        return
    try:
        items = [k for k in load_recent() if k != key]
        items.insert(0, key)
        tmp = RECENT_FILE.with_suffix(".part")
        tmp.write_text(json.dumps(items[:60], ensure_ascii=False), "utf-8")
        os.replace(tmp, RECENT_FILE)
    except OSError:
        pass


def song_key(s: Song) -> str:
    return f"{s.source}_{re.sub(r'[^A-Za-z0-9_.-]', '_', s.song_id)}"


def audio_path(key: str) -> Path:
    return AUDIO_DIR / f"{key}.mp3"


def cover_path(key: str) -> Path:
    return COVER_DIR / f"{key}.jpg"


def lyric_path(key: str) -> Path:
    return LYRIC_DIR / f"{key}.json"


def meta_path(key: str) -> Path:
    return META_DIR / f"{key}.json"


_loop = asyncio.new_event_loop()
_thread = threading.Thread(target=_loop.run_forever, daemon=True)
_thread.start()


def run(coro, timeout: float = 90):
    return asyncio.run_coroutine_threadsafe(coro, _loop).result(timeout=timeout)


# ---------------------------------------------------------------- LRC 解析
_TS = re.compile(r"\[(\d{1,3}):(\d{1,2})(?:[.:](\d{1,3}))?\]")


def parse_lrc(text: str) -> List[List[Any]]:
    out: List[List[Any]] = []
    for raw in (text or "").splitlines():
        times = _TS.findall(raw)
        if not times:
            continue
        body = _TS.sub("", raw).strip()
        if not body:
            continue
        for mm, ss, frac in times:
            t = int(mm) * 60 + int(ss)
            if frac:
                t += int(frac) / (10 ** len(frac))
            out.append([round(float(t), 2), body])
    out.sort(key=lambda x: x[0])
    return out


def _clean(s: Any) -> str:
    return re.sub(r"\s+", " ", str(s or "")).strip()


def _lyric_fits(lines: List[List[Any]], song: Song) -> bool:
    """歌词时间轴必须装得进音频：至少 4 行、末行时间 <= 音频时长 + 10 s。
    换错版本（比如 257 s 原曲配 261 s 合唱版、或配到 live 版）时行数/末行会跑偏。"""
    if len(lines) < 4:
        return False
    if song.duration:
        try:
            last = float(lines[-1][0])
        except (TypeError, ValueError):
            return False
        if last > float(song.duration) + 10:
            return False
    return True


_QQ_HEADERS = {"User-Agent": UA, "Referer": "https://y.qq.com/"}


async def _qq_find_song(song: Song) -> Optional[Song]:
    """在 QQ 音乐找同一个录音（同曲名 + 歌手有交集 + 时长差 <=15 s）。
    网易云歌词是网友上传，部分条目时间轴偏移（《你那么爱她》对唱版 114604 偏早
    2.5 s，实听对不上）；QQ 的 LRC 与音频对得准。"""
    async with httpx.AsyncClient(timeout=10, follow_redirects=True, headers=_QQ_HEADERS) as c:
        for q in _alt_queries(song):
            try:
                r = await c.get("https://c.y.qq.com/soso/fcgi-bin/client_search_cp",
                                params={"p": 1, "n": 10, "w": q, "format": "json", "cr": 1})
                lst = (((r.json().get("data") or {}).get("song") or {}).get("list")) or []
            except Exception as exc:
                log.warning("qq search failed: %s", exc)
                continue
            cands: List[Song] = []
            for it in lst:
                mid = str(it.get("songmid") or "")
                title = str(it.get("songname") or "").strip()
                singers = " / ".join(str(x.get("name") or "") for x in (it.get("singer") or []) if x)
                if not mid or not title:
                    continue
                cand = Song(source="qq", source_name="qq", song_id=mid, title=title,
                            artist=singers or "未知歌手", duration=int(it.get("interval") or 0))
                if _strict_ok(song, cand):
                    cands.append(cand)
            if cands:
                cands.sort(key=lambda h: _alt_rank(song, h))
                return cands[0]
    return None


async def _qq_lyric(song: Song) -> Optional[List[List[Any]]]:
    cand = await _qq_find_song(song)
    if cand is None:
        return None
    try:
        async with httpx.AsyncClient(timeout=10, follow_redirects=True, headers=_QQ_HEADERS) as c:
            r = await c.get("https://c.y.qq.com/lyric/fcgi-bin/fcg_query_lyric_new.fcg",
                            params={"songmid": cand.song_id, "format": "json",
                                    "nobase64": 1, "g_tk": 5381})
            text = r.text.strip()
            if text.startswith("callback"):
                text = text[text.index("(") + 1:-2]
            lrc = (json.loads(text).get("lyric") or "").replace("\r", "")
        lines = parse_lrc(lrc)
        if _lyric_fits(lines, song):
            log.info("lyric %s from qq %s (%d lines, first %.2f)", song_key(song),
                     cand.song_id, len(lines), float(lines[0][0]))
            return lines
    except Exception as exc:
        log.warning("qq lyric failed (%s): %s", cand.song_id, exc)
    return None


async def _fetch_lyric(song: Song) -> List[List[Any]]:
    """歌词必须与正音频是同一版本。先试 QQ 音乐（时间轴更准），找不到再回网易云：
    网易源按 id 取；酷我源（含换源成酷我的）按歌名+歌手搜网易候选，候选也要过
    _strict_ok（同标题/歌手有交集/时长差 <=15 s）并校验时间轴后才取词。
    宁可返回空（界面「暂无歌词」），也不拿别版歌词。"""
    qq_lines = await _qq_lyric(song)
    if qq_lines:
        return qq_lines
    async with httpx.AsyncClient(timeout=15, follow_redirects=True, headers={"User-Agent": UA}) as c:
        if song.source == "netease":
            cands = [song]
        else:
            cands = []
            seen = set()
            for q in _alt_queries(song):
                hits = await _src_search("netease", q, 8)
                for h in hits:
                    hk = f"{h.source}_{h.song_id}"
                    if hk in seen or not _strict_ok(song, h):
                        continue
                    seen.add(hk)
                    cands.append(h)
            cands.sort(key=lambda h: _alt_rank(song, h))
            cands = cands[:3]
        for cand in cands:
            try:
                r = await c.get(
                    "https://music.163.com/api/song/lyric",
                    params={"id": cand.song_id, "lv": -1, "kv": -1, "tv": -1},
                    headers={"Referer": "https://music.163.com/"},
                )
                data = r.json()
                lrc = (data.get("lrc") or {}).get("lyric", "") or ""
                lines = parse_lrc(lrc)
                if _lyric_fits(lines, song):
                    return lines
                if lines:
                    log.info("lyric %s_%s rejected: timeline %.1f s vs audio %d s",
                             cand.source, cand.song_id, float(lines[-1][0]), int(song.duration or 0))
            except Exception as exc:
                log.warning("lyric fetch failed (%s %s): %s", cand.source, cand.song_id, exc)
    return []


# ---------------------------------------------------------------- 下载缓存
async def download_audio(url: str, dst: Path) -> int:
    part = dst.with_suffix(".part")
    n = 0
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(25, connect=10), follow_redirects=True,
                                     headers={"User-Agent": UA, "Referer": "https://www.kuwo.cn/"}) as c:
            async with c.stream("GET", url) as r:
                r.raise_for_status()
                ct = (r.headers.get("content-type") or "").lower()
                if "text/html" in ct or "json" in ct:
                    raise RuntimeError(f"not audio: {ct}")
                with open(part, "wb") as f:
                    async for chunk in r.aiter_bytes(65536):
                        f.write(chunk)
                        n += len(chunk)
                        if n > 60 * 1024 * 1024:
                            raise RuntimeError("audio too large")
        if n < 1024:
            raise RuntimeError(f"audio too small: {n}")
        os.replace(part, dst)
        return n
    except Exception:
        try:
            part.unlink()
        except OSError:
            pass
        raise


def is_jpeg(data: bytes) -> bool:
    return len(data) >= 3 and data[0] == 0xFF and data[1] == 0xD8 and data[2] == 0xFF


async def _netease_cover_urls(song: Song) -> List[str]:
    """网易云 cloudsearch 取专辑图（.jpg）。酷我不少封面本身是 PNG，板子硬解只认 JPEG。"""
    queries = [f"{song.title} {song.artist}".strip(),
               re.sub(r"[（(].*?[)）]", "", song.title or "").strip()]
    urls: List[str] = []
    headers = {"User-Agent": UA, "Referer": "https://music.163.com/"}
    async with httpx.AsyncClient(timeout=10, follow_redirects=True, headers=headers) as c:
        for q in queries:
            if not q:
                continue
            try:
                r = await c.post("https://music.163.com/api/cloudsearch/pc",
                                 data={"s": q, "type": 1, "limit": 5, "offset": 0})
                songs = (r.json().get("result") or {}).get("songs") or []
            except Exception:
                continue
            for s in songs:
                pic = str((s.get("al") or {}).get("picUrl") or "").strip()
                if not pic:
                    continue
                if pic.startswith("//"):
                    pic = "https:" + pic
                if not pic.startswith("http"):
                    continue
                if "?" not in pic:
                    pic += "?param=500y500"
                if pic not in urls:
                    urls.append(pic)
            if urls:
                break
    return urls


async def fetch_cover(song: Song, key: str) -> bool:
    dst = cover_path(key)
    if dst.exists() and dst.stat().st_size > 512:
        try:
            with open(dst, "rb") as f:
                head = f.read(3)
        except OSError:
            head = b""
        if is_jpeg(head):
            return True
        # 旧缓存把酷我的 PNG 原样存成了 .jpg，板子硬解只认 JPEG：删掉重拉
        log.info("cover %s is not jpeg, refetch", key)
        try:
            dst.unlink()
        except OSError:
            pass
    cu = (song.cover_url or "").strip()
    if not cu and song.title:
        # 网易云搜索结果不带封面；用歌名+歌手去酷我找一张（酷我返回的是相对路径）。
        # 先带歌手搜，搜不到再只搜歌名（去掉「（钢琴版）」这类后缀），
        # 否则日文/括号标题一首封面都拿不到。
        queries = [f"{song.title} {song.artist}".strip(), re.sub(r"[（(].*?[)）]", "", song.title).strip()]
        for q in queries:
            if not q:
                continue
            try:
                hits = await manager.search(q, limit=3, source="kuwo")
            except Exception:
                continue
            for h in hits:
                if h.cover_url:
                    cu = h.cover_url.strip()
                    break
            if cu:
                break
    candidates: List[str] = []
    if cu:
        if not cu.startswith("http"):
            # 酷我给的相对路径带尺寸前缀（如 "120/s4s41/68/xxx.jpg"）：
            # 直接拼到 /albumcover/500/ 下实测全部 404；必须去掉这一层尺寸目录。
            rel = re.sub(r"^[0-9]+/", "", cu.lstrip("/"))
            cu = "https://img4.kuwo.cn/star/albumcover/500/" + rel
        candidates.append(cu)
    try:
        async with httpx.AsyncClient(timeout=12, follow_redirects=True, headers={"User-Agent": UA}) as c:
            async def save_if_jpeg(url: str) -> bool:
                try:
                    r = await c.get(url)
                except Exception as exc:
                    log.warning("cover dl failed: %s (%s)", exc, url)
                    return False
                if r.status_code != 200 or len(r.content) < 512:
                    return False
                if not is_jpeg(r.content):
                    log.info("cover url not jpeg (%s): %s", r.content[:4].hex(), url)
                    return False
                tmp = dst.with_suffix(".part")
                tmp.write_bytes(r.content)
                os.replace(tmp, dst)
                return True
            for u in candidates:
                if await save_if_jpeg(u):
                    return True
            # 酷我源不少封面是 PNG（用户上传图），换网易云 cloudsearch 的 .jpg 专辑图
            for u in await _netease_cover_urls(song):
                if await save_if_jpeg(u):
                    log.info("cover %s via netease cloudsearch", key)
                    return True
    except Exception as exc:
        log.warning("cover fetch failed: %s", exc)
    return False


def _load_douyin_cache() -> Dict[str, Any]:
    try:
        data = json.loads(DOUYIN_CACHE.read_text("utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


async def _fetch_douyin(limit: int = 30) -> List[Dict[str, Any]]:
    """拉榜单曲目：v6 详情只回前 10 首但带全部 trackIds，再按 id 批量取 song/detail。"""
    headers = {"User-Agent": UA, "Referer": "https://music.163.com/"}
    async with httpx.AsyncClient(timeout=15, follow_redirects=True, headers=headers) as c:
        r = await c.get("https://music.163.com/api/v6/playlist/detail",
                        params={"id": DOUYIN_PLAYLIST_ID, "n": limit})
        r.raise_for_status()
        pl = (r.json().get("playlist") or {})
        ids = [int(t["id"]) for t in (pl.get("trackIds") or []) if t.get("id")][:limit]
        if not ids:
            raise RuntimeError("playlist trackIds empty")
        r2 = await c.get("https://music.163.com/api/song/detail",
                         params={"ids": json.dumps(ids)})
        r2.raise_for_status()
        songs = r2.json().get("songs") or []
    by_id = {int(s["id"]): s for s in songs if s.get("id") is not None}
    out: List[Dict[str, Any]] = []
    for sid in ids:
        s = by_id.get(sid)
        if not s or not s.get("name"):
            continue
        artist = " / ".join(str(a.get("name") or "") for a in (s.get("artists") or []) if a)
        out.append({
            "id": str(sid), "title": str(s["name"]), "artist": artist or "未知歌手",
            "duration": int((s.get("duration") or 0) / 1000),
            "cover_url": str((s.get("album") or {}).get("picUrl") or ""),
        })
    if not out:
        raise RuntimeError("playlist detail empty")
    return out


async def load_douyin(limit: int = 30) -> List[Dict[str, Any]]:
    """读抖音热曲榜单：缓存新鲜直接用；过期重拉，失败退回旧缓存（宁可旧不可空）。"""
    global _douyin_alock
    if _douyin_alock is None:
        _douyin_alock = asyncio.Lock()

    def _cached() -> List[Dict[str, Any]]:
        data = _load_douyin_cache()
        tr = data.get("tracks")
        if not isinstance(tr, list) or not tr:
            return []
        if time.time() - float(data.get("ts") or 0) >= DOUYIN_TTL_SEC:
            return []
        return tr

    hit = _cached()
    if len(hit) >= limit:
        return hit
    async with _douyin_alock:
        hit = _cached()
        if len(hit) >= limit:
            return hit
        try:
            fetched = await _fetch_douyin(max(limit, 30))
            tmp = DOUYIN_CACHE.with_suffix(".part")
            tmp.write_text(json.dumps({"ts": time.time(), "tracks": fetched}, ensure_ascii=False),
                           "utf-8")
            os.replace(tmp, DOUYIN_CACHE)
            log.info("douyin chart refreshed: %d tracks", len(fetched))
            return fetched
        except Exception as exc:
            log.warning("douyin chart fetch failed: %s", exc)
        stale = _load_douyin_cache().get("tracks")
        return stale if isinstance(stale, list) else []


async def do_list(cat: str, limit: int) -> List[Dict[str, Any]]:
    if cat == "douyin":
        tracks = await load_douyin(limit)
        out: List[Dict[str, Any]] = []
        for t in tracks[:limit]:
            s = Song(source="netease", source_name="netease", song_id=str(t["id"]),
                     title=str(t.get("title") or ""), artist=str(t.get("artist") or ""),
                     duration=int(t.get("duration") or 0),
                     cover_url=str(t.get("cover_url") or ""))
            if not s.title or not s.song_id:
                continue
            key = remember(s)
            out.append({
                "key": key, "source": s.source, "title": _clean(s.title),
                "artist": _clean(s.artist), "duration": int(s.duration or 0),
                "cached": audio_path(key).exists(),
            })
        return out
    if cat == "recent":
        keys = load_recent()
        if not keys:
            # 老数据没有 recent.json：按缓存文件 mtime 倒序兜底
            try:
                files = sorted(AUDIO_DIR.glob("*.mp3"), key=lambda f: f.stat().st_mtime, reverse=True)
                keys = [f.stem for f in files]
            except OSError:
                keys = []
        out: List[Dict[str, Any]] = []
        for key in keys:
            if len(out) >= limit:
                break
            if not audio_path(key).exists():
                continue
            meta = fav_meta(key)
            if not meta:
                continue
            out.append({
                "key": key, "source": meta.get("source", ""),
                "title": _clean(meta.get("title")), "artist": _clean(meta.get("artist")),
                "duration": int(meta.get("duration") or 0),
                "cached": True,
            })
        return out
    if cat == "fav":
        with _fav_lock:
            favs = load_favs()
        out: List[Dict[str, Any]] = []
        for f in favs[:limit]:
            key = str(f.get("key") or "")
            if not key:
                continue
            out.append({
                "key": key, "source": f.get("source", ""),
                "title": _clean(f.get("title")), "artist": _clean(f.get("artist")),
                "duration": int(f.get("duration") or 0),
                "cached": audio_path(key).exists(),
            })
        return out
    q = TAB_Q.get(cat, TAB_Q["all"])
    songs = await manager.search(q, limit=limit)
    out: List[Dict[str, Any]] = []
    seen = set()
    for s in songs:
        if not s.title or not s.song_id:
            continue
        # 咪咕/酷狗实测要会员/签名，留下只会占位且解析必失败
        if s.source not in ("kuwo", "netease"):
            continue
        key = song_key(s)
        if key in seen:
            continue
        seen.add(key)
        with _meta_lock:
            _meta[key] = {
                "source": s.source, "id": s.song_id, "title": s.title,
                "artist": s.artist, "duration": int(s.duration or 0),
                "cover_url": s.cover_url or "",
            }
        out.append({
            "key": key, "source": s.source, "title": _clean(s.title),
            "artist": _clean(s.artist), "duration": int(s.duration or 0),
            "cached": audio_path(key).exists(),
        })
    return out


def remember(song: Song) -> str:
    """把搜到的曲目元数据写进内存并落盘 meta（服务重启后 /play 仍能取到封面歌词）。"""
    key = song_key(song)
    meta = {
        "source": song.source, "id": song.song_id, "title": song.title,
        "artist": song.artist, "duration": int(song.duration or 0),
        "cover_url": song.cover_url or "",
    }
    with _meta_lock:
        _meta[key] = meta
    try:
        mp = meta_path(key)
        tmp = mp.with_suffix(".part")
        tmp.write_text(json.dumps(meta, ensure_ascii=False), "utf-8")
        os.replace(tmp, mp)
    except OSError:
        pass
    return key


async def do_search(q: str, limit: int) -> List[Dict[str, Any]]:
    """自由关键词搜索（语音点歌 / 不在分类列表里的歌）。"""
    q = _clean(q)
    if not q:
        return []
    try:
        songs = await manager.search(q, limit=max(limit * 2, 8))
    except Exception as exc:
        log.warning("search %s failed: %s", q, exc)
        return []
    out: List[Dict[str, Any]] = []
    seen = set()
    for s in songs:
        if len(out) >= limit:
            break
        if not s.title or not s.song_id:
            continue
        # 与 /list 同样的过滤：咪咕/酷狗要会员/签名，解析必失败
        if s.source not in ("kuwo", "netease"):
            continue
        key = remember(s)
        if key in seen:
            continue
        seen.add(key)
        out.append({
            "key": key, "source": s.source, "title": _clean(s.title),
            "artist": _clean(s.artist), "duration": int(s.duration or 0),
            "cached": audio_path(key).exists(),
        })
    return out


_ALT_HARD_BAD = ("伴奏", "remix", "dj", "karaoke", "ktv", "铃声", "片段", "试听",
                 "串烧", "联唱", "medley", "演唱会", "加速", "减速", "降调", "升调",
                 "慢速", "变速", "0.8x", "0.9x", "1.2x", "1.5x")
_ALT_COVER_TAGS = ("cover", "翻唱", "翻自", "原唱")
_ALT_PIANO_TAGS = ("钢琴", "piano")
_ALT_LIVE_TAGS = ("live", "现场")
_ALT_INSTR_TAGS = ("纯音乐", "轻音乐", "instrumental")


def _norm_name(s: str) -> str:
    s = re.sub(r"[（(【\[].*?[)）】\]]", "", s or "")
    s = re.sub(r"[\s·・,，.。!！?？'\"~\-_/&+、]+", "", s)
    return s.lower()


def _artist_tokens(s: str) -> set:
    return {p.strip().lower() for p in re.split(r"[/、,&，和\s]+", s or "") if p.strip()}


async def _src_search(src: str, q: str, limit: int = 10) -> List[Song]:
    """直接调指定音源搜索。不用 manager.search：它把音源异常吞成空列表，
    拿不到网易云 code=405（短时高频限流）信号做退避重试。"""
    s = manager.sources.get(src)
    if s is None or not q.strip():
        return []
    for attempt in range(2):
        try:
            return await s.search(q, limit=limit)
        except Exception as exc:
            if attempt == 0 and ("405" in str(exc) or "406" in str(exc)):
                await asyncio.sleep(1.5)
                continue
            log.warning("search %s failed: %s", src, exc)
            return []
    return []


def _title_flags(title: str) -> set:
    t = (title or "").lower()
    out = set()
    if any(k in t for k in _ALT_PIANO_TAGS):
        out.add("piano")
    if any(k in t for k in _ALT_LIVE_TAGS):
        out.add("live")
    if any(k in t for k in _ALT_INSTR_TAGS):
        out.add("instr")
    return out


def _alt_ok(base: Song, cand: Song) -> bool:
    """换源候选接受规则（宁缺勿错，但别让能播的播不了）：
    1) 去括号后主标题必须同曲（茉莉花钢琴曲不能换成阿里郎茉莉花）；
    2) 原曲带「钢琴版/Live/纯音乐」时候选必须同类型版本，反之候选也不能擅自加
       （曾经 Live 换成钢琴版、钢琴版换成 DJ 混音）；纯音乐/钢琴曲允许换演奏者；
    3) 硬坏标签（伴奏/DJ/变速/片段）出现即拒；
    4) 歌手不同可以（钢琴曲/纯音乐/翻唱本来就是别人演奏）；时长差 <=30%。
    没原版只有翻唱版时也能播出来，歌词由 _fetch_lyric 严格按同版本取，取不到就是空。"""
    bt, ct = _norm_name(base.title), _norm_name(cand.title)
    # 只认「相等」或「候选以原名开头」（十年原唱陈奕迅 / 天空之城_椿chun丶），
    # 不能用包含：曾经「十年」命中「时光倒流二十年」。
    if not bt or not ct or not (ct == bt or ct.startswith(bt)):
        return False
    blow, clow = (base.title or "").lower(), (cand.title or "").lower()
    for tag in _ALT_HARD_BAD:
        if tag in clow and tag not in blow:
            return False
    bf, cf = _title_flags(base.title), _title_flags(cand.title)
    # 候选标题点名原唱歌手（天空之城 cover: 蒋敦豪）= 冲着同一版来的
    names = [n for n in _artist_tokens(base.artist) if len(n) >= 2]
    mentions = any(n in clow for n in names)
    if ("piano" in bf) != ("piano" in cf):
        return False
    if ("live" in bf) != ("live" in cf) and not (mentions and "live" in bf):
        return False
    if ("instr" in cf) and ("instr" not in bf) and ("piano" not in cf):
        return False
    if base.duration and cand.duration:
        bd, cd = int(base.duration), int(cand.duration)
        if abs(bd - cd) > max(30, int(bd * 0.3)):
            return False
    return True


def _strict_ok(base: Song, cand: Song) -> bool:
    """歌词候选必须与音频同一版本：主标题同曲 + 歌手有交集 + 时长差 <=15 s。
    不满足宁可返回空歌词，也不拿别版歌词硬配。"""
    bt, ct = _norm_name(base.title), _norm_name(cand.title)
    if not bt or not ct or not (ct == bt or ct.startswith(bt)):
        return False
    b_art, c_art = _artist_tokens(base.artist), _artist_tokens(cand.artist)
    if b_art and c_art and not (b_art & c_art):
        return False
    if base.duration and cand.duration and abs(int(base.duration) - int(cand.duration)) > 15:
        return False
    return True


def _alt_rank(base: Song, cand: Song):
    b_art, c_art = _artist_tokens(base.artist), _artist_tokens(cand.artist)
    overlap = len(b_art & c_art)
    exact = 1 if (b_art and b_art == c_art) else 0
    dd = (abs(int(cand.duration or 0) - int(base.duration or 0))
          if (base.duration and cand.duration) else 999)
    clow = (cand.title or "").lower()
    cover = 1 if any(t in clow for t in _ALT_COVER_TAGS) else 0
    # 候选标题点名原唱歌手（「翻自 蒋敦豪」「cover: 陈奕迅」）说明冲着同一版来的
    mentions = 1 if any(n in clow for n in _artist_tokens(base.artist) if len(n) >= 2) else 0
    # 原唱歌手一致（独唱原版）> 歌手有交集 > 非翻唱 > 点名原唱 > 时长最接近
    return (-exact, -overlap, cover, -mentions, dd)


def _strip_parens(s: str) -> str:
    s = re.sub(r"[（(【\[].*?[)）】\]]", " ", s or "")
    return re.sub(r"\s+", " ", s).strip()


def _alt_queries(song: Song) -> List[str]:
    """换源/歌词搜索的多组查询：原句 → 去括号版。括号里「原唱: 周杰伦」「钢琴版」
    这类后缀会把搜索结果带偏，纯歌名+歌手更能命中原版本。"""
    t_all = (song.title or "").strip()
    a_all = (song.artist or "").strip()
    t_bare = _strip_parens(t_all)
    a_bare = _strip_parens(a_all)
    cands = [f"{t_all} {a_all}".strip()]
    if t_bare and t_bare != t_all:
        cands.append(f"{t_bare} {a_all}".strip())
    if a_bare and a_bare != a_all:
        cands.append(f"{t_bare or t_all} {a_bare}".strip())
    if t_bare and not a_all:
        cands.append(t_bare)
    # 版本关键词单独成词：括号里的「原唱: 周杰伦」会把搜索带偏，
    # 「晴天 钢琴」「茉莉花 钢琴」「天空之城 Live」才搜得到别的演奏版
    low = t_all.lower()
    ver = ""
    if any(k in low for k in ("钢琴", "piano")):
        ver = "钢琴"
    elif any(k in low for k in ("live", "现场")):
        ver = "Live"
    elif any(k in low for k in ("纯音乐", "轻音乐", "instrumental")):
        ver = "纯音乐"
    if ver and t_bare:
        cands.append(f"{t_bare} {ver}".strip())
        if a_all:
            cands.append(f"{t_bare} {ver} {a_all}".strip())
    out: List[str] = []
    for q in cands:
        q = _clean(q)
        if q and q not in out:
            out.append(q)
    return out or [t_all]


async def do_play(key: str) -> Dict[str, Any]:
    with _meta_lock:
        meta = dict(_meta.get(key) or {})
    if not meta:
        # 服务重启后内存 _meta 丢了：先读落盘的 meta 文件（含标题/歌手/封面地址），
        # 否则拿 key 里的数字 id 当歌名去搜封面/歌词必然全 404 / 空。
        try:
            meta = json.loads(meta_path(key).read_text("utf-8"))
        except Exception:
            meta = {}
    if not meta:
        # 更早的缓存没有 meta 文件：只能从 key 还原 source/id 兜底
        src, _, sid = key.partition("_")
        if src not in manager.sources or not sid:
            raise RuntimeError("unknown song key")
        meta = {"source": src, "id": sid, "title": sid, "artist": "", "duration": 0, "cover_url": ""}
    song = Song(
        source=meta["source"], source_name=meta["source"], song_id=meta["id"],
        title=meta["title"], artist=meta["artist"], duration=int(meta.get("duration") or 0),
        cover_url=meta.get("cover_url") or "",
    )
    def _save_meta() -> None:
        try:
            mp = meta_path(key)
            tmp_meta = mp.with_suffix(".part")
            tmp_meta.write_text(json.dumps(meta, ensure_ascii=False), "utf-8")
            os.replace(tmp_meta, mp)
        except OSError:
            pass

    # meta.alt = 实际播放的版本（原曲无版权换源成功后的候选）。/list 或 /search
    # 写入的 _meta 内存版不含 alt，要从磁盘补回来，否则再次搜到同一首 alt 就丢了，
    # 歌词又会按原曲取 → 对不上实际音频。
    try:
        disk_alt = json.loads(meta_path(key).read_text("utf-8")).get("alt")
    except Exception:
        disk_alt = None
    if disk_alt and not meta.get("alt"):
        meta["alt"] = disk_alt
    # 只要这次 meta 带真实标题（来自 /list 或磁盘），就写回磁盘供重启后复用
    if song.title and song.title != song.song_id:
        _save_meta()
    dst = audio_path(key)
    fresh = False
    played = song
    cached_audio = dst.exists() and dst.stat().st_size > 1024
    if cached_audio:
        alt = meta.get("alt")
        if isinstance(alt, dict) and alt.get("id"):
            played = Song(
                source=str(alt.get("source") or song.source),
                source_name=str(alt.get("source") or song.source),
                song_id=str(alt["id"]),
                title=str(alt.get("title") or song.title),
                artist=str(alt.get("artist") or song.artist),
                duration=int(alt.get("duration") or 0),
                cover_url="",
            )
    if not cached_audio:
        size = 0
        try:
            res = await manager.resolve(song)
            if not res or not res.url:
                raise RuntimeError("resolve failed")
            size = await download_audio(res.url, dst)
            log.info("cached %s (%d bytes) from %s", key, size, res.url[:70])
            if meta.pop("alt", None) is not None:
                _save_meta()
        except Exception as exc:
            # 网易云会员/下架歌的 outer/url 会 302 到 HTML 页面（not audio）；
            # 按「歌名+歌手」换别的音源/版本再试，避免整首 /play 直接 500。
            log.warning("play %s primary failed (%s); trying alternates", key, exc)
            alts = 0
            success = False
            hits = []
            seen_h = set()
            # 逐源放大 limit：聚合搜索按源均分（4 源 limit 8 每源只有 2 条），
            # 网易云里同曲的冷门条目（如《十年》66608/409931814）排在后面会被漏掉。
            for q in _alt_queries(song):
                for src in ("netease", "kuwo"):
                    part = await _src_search(src, q, 10)
                    for h in part:
                        hk = f"{h.source}_{h.song_id}"
                        if hk not in seen_h:
                            seen_h.add(hk)
                            hits.append(h)
            hits = [h for h in hits if _alt_ok(song, h)]
            hits.sort(key=lambda h: _alt_rank(song, h))
            for h in hits:
                if alts >= 8:
                    break
                if not h.title or not h.song_id or h.source not in ("kuwo", "netease"):
                    continue
                if song_key(h) == key:
                    continue
                alts += 1
                try:
                    res2 = await manager.resolve(h)
                    if not res2 or not res2.url:
                        continue
                    size = await download_audio(res2.url, dst)
                    log.info("cached %s via alternate %s_%s (%d bytes)", key, h.source, h.song_id, size)
                    played = h
                    meta["alt"] = {"source": h.source, "id": h.song_id, "title": h.title,
                                   "artist": h.artist, "duration": int(h.duration or 0)}
                    _save_meta()
                    success = True
                    break
                except Exception as exc2:
                    log.warning("alternate %s_%s failed: %s", h.source, h.song_id, exc2)
            if not success:
                raise RuntimeError(f"no playable audio: {exc}")
        fresh = True
    try:
        await fetch_cover(song, key)
    except Exception:
        pass
    # 歌词必须跟「实际播放的版本」走：原 key 没版权被换源时，按原曲 id 取来的
    # 歌词是另一个版本的时间轴（你那么爱她 114389 vs 114604 首句差 1.6 s、断句
    # 也不同，越唱越错位）。lyric 文件带 src=<实际源_id>，与本次实际版本不符就重取，
    # 旧文件没 src 也会自动重取一次。优先用 alt 里的歌名/歌手搜自己的歌词。
    lyric_src = f"{played.source}_{played.song_id}"
    lp = lyric_path(key)
    lines: Optional[List[Any]] = None
    if lp.exists():
        try:
            cached = json.loads(lp.read_text("utf-8"))
            # v=2 起歌词优先取 QQ 音乐（时间轴准）；老缓存（网易云词）作废重取
            if cached.get("src") == lyric_src and cached.get("v") == 2:
                lines = cached.get("lines") or []
        except Exception:
            lines = None
    if lines is None:
        try:
            lines = await _fetch_lyric(played)
        except Exception as exc:
            log.warning("lyric fetch failed: %s", exc)
            lines = []
        try:
            lp.write_text(json.dumps({"v": 2, "src": lyric_src, "lines": lines}, ensure_ascii=False),
                          "utf-8")
        except OSError as exc:
            log.warning("lyric save failed: %s", exc)
        if lyric_src != f"{song.source}_{song.song_id}":
            log.info("lyric for %s fetched from alternate %s (%d lines)", key, lyric_src, len(lines))
    with _fav_lock:
        fav = any(str(f.get("key") or "") == key for f in load_favs())
    now = {
        "key": key, "source": song.source, "id": song.song_id,
        "title": song.title, "artist": song.artist,
        "duration": int(played.duration or 0) or int(song.duration or 0), "cached": True,
        "fresh": fresh, "lyrics": len(lines), "fav": fav, "ts": int(time.time()),
    }
    tmp = NOW_FILE.with_suffix(".part")
    tmp.write_text(json.dumps(now, ensure_ascii=False), "utf-8")
    os.replace(tmp, NOW_FILE)
    push_recent(key)
    return now


def do_fav(key: str, on: bool) -> Dict[str, Any]:
    """收藏/取消收藏。收藏时把元数据快照写进 fav.json（并落 meta 文件），
    这样盒子重启 / 还没点播过的收藏曲目也能在列表里显示完整歌名歌手。"""
    with _fav_lock:
        items = load_favs()
        items = [it for it in items if str(it.get("key") or "") != key]
        if on:
            meta = fav_meta(key)
            if not meta:
                raise RuntimeError("unknown song key")
            try:
                mp = meta_path(key)
                tmp_meta = mp.with_suffix(".part")
                tmp_meta.write_text(json.dumps(meta, ensure_ascii=False), "utf-8")
                os.replace(tmp_meta, mp)
            except OSError:
                pass
            items.insert(0, {
                "key": key, "source": meta.get("source", ""),
                "id": meta.get("id", ""), "title": meta.get("title", ""),
                "artist": meta.get("artist", ""),
                "duration": int(meta.get("duration") or 0),
                "cover_url": meta.get("cover_url", ""),
                "ts": int(time.time()),
            })
        save_favs(items)
        n = len(items)
    log.info("fav %s %s -> %d fav(s)", key, "on" if on else "off", n)
    return {"ok": True, "key": key, "fav": on, "count": n}


def mp3_offset_for_ms(key: str, ms: int) -> int:
    """按「时长比例 × 文件大小」估字节偏移，再对齐到下一个 MP3 帧头 0xFFEx。"""
    p = audio_path(key)
    if ms <= 0 or not p.exists():
        return 0
    try:
        size = p.stat().st_size
    except OSError:
        return 0
    meta = fav_meta(key) or {}
    dur = int(meta.get("duration") or 0)
    if size <= 0 or dur <= 0:
        return 0
    dur_ms = dur * 1000
    ms = max(0, min(int(ms), dur_ms - 1000))
    off = int(size * ms / dur_ms)
    with open(p, "rb") as f:
        start = max(0, off - 2)
        f.seek(start)
        data = f.read(min(16384, max(0, size - start)))
    for i in range(len(data) - 1):
        if data[i] == 0xFF and (data[i + 1] & 0xE0) == 0xE0:
            return start + i
    return max(0, off)


# ---------------------------------------------------------------- HTTP 服务
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # noqa: D401
        log.info("%s %s", self.address_string(), fmt % args)

    def _json(self, obj: Any, code: int = 200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _err(self, msg: str, code: int = 500):
        self._json({"ok": False, "error": msg}, code)

    def _file(self, path: Path, ctype: str, start_at: int = 0):
        if not path.exists() or path.stat().st_size == 0:
            self._err("not found", 404)
            return
        size = path.stat().st_size
        if start_at < 0:
            start_at = 0
        if start_at >= size:
            start_at = 0
        start, end = start_at, size - 1
        rng = self.headers.get("Range")
        partial = False
        if rng and rng.startswith("bytes="):
            try:
                a, b = rng[6:].split("-", 1)
                if a.strip():
                    start = int(a)
                    if b.strip():
                        end = min(int(b), size - 1)
                elif b.strip():
                    start = max(0, size - int(b))
                if start > end or start >= size:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{size}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                partial = True
            except ValueError:
                pass
        length = end - start + 1
        self.send_response(206 if partial else 200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(length))
        self.send_header("Accept-Ranges", "bytes")
        if partial:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.send_header("Connection", "close")
        self.end_headers()
        with open(path, "rb") as f:
            f.seek(start)
            left = length
            try:
                while left > 0:
                    buf = f.read(min(65536, left))
                    if not buf:
                        break
                    self.wfile.write(buf)
                    left -= len(buf)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def _base(self) -> str:
        host = self.headers.get("Host") or f"192.168.0.122:{PORT}"
        return f"http://{host}"

    def do_GET(self):  # noqa: N802
        u = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(u.query)
        p = u.path
        try:
            if p == "/ping":
                self._json({"ok": True, "service": "homehub-music", "port": PORT})
            elif p == "/tabs":
                self._json({"ok": True, "tabs": [{"key": k, "name": n} for k, n, _ in TABS]})
            elif p == "/list":
                cat = (qs.get("cat") or ["all"])[0]
                limit = max(4, min(30, int((qs.get("limit") or ["24"])[0])))
                songs = run(do_list(cat, limit), timeout=40)
                self._json({"ok": True, "cat": cat, "songs": songs})
            elif p == "/search":
                q = (qs.get("q") or [""])[0]
                limit = max(1, min(10, int((qs.get("limit") or ["6"])[0])))
                songs = run(do_search(q, limit), timeout=40)
                self._json({"ok": True, "q": q, "songs": songs})
            elif p == "/play":
                key = (qs.get("key") or [""])[0]
                if not key and qs.get("s") and qs.get("i"):
                    key = song_key(Song(source=qs["s"][0], source_name="", song_id=qs["i"][0], title="", artist=""))
                if not key:
                    self._err("missing key", 400)
                    return
                info = run(do_play(key), timeout=80)
                info["ok"] = True
                info["url"] = f"{self._base()}/audio?key={urllib.parse.quote(key)}"
                info["cover"] = f"{self._base()}/cover?key={urllib.parse.quote(key)}"
                info["lyric_url"] = f"{self._base()}/lyric?key={urllib.parse.quote(key)}"
                self._json(info)
            elif p == "/audio":
                key = (qs.get("key") or [""])[0]
                if not re.fullmatch(r"[A-Za-z0-9_.-]+", key or ""):
                    self._err("bad key", 400)
                    return
                start_at = 0
                t_raw = (qs.get("t") or [""])[0]
                if t_raw:
                    try:
                        start_at = mp3_offset_for_ms(key, int(t_raw))
                    except Exception:
                        start_at = 0
                self._file(audio_path(key), "audio/mpeg", start_at)
            elif p == "/cover":
                key = (qs.get("key") or [""])[0]
                if not re.fullmatch(r"[A-Za-z0-9_.-]+", key or ""):
                    self._err("bad key", 400)
                    return
                self._file(cover_path(key), "image/jpeg")
            elif p == "/lyric":
                key = (qs.get("key") or [""])[0]
                if not re.fullmatch(r"[A-Za-z0-9_.-]+", key or ""):
                    self._err("bad key", 400)
                    return
                lp = lyric_path(key)
                if lp.exists():
                    self._json({"ok": True, "lines": json.loads(lp.read_text("utf-8")).get("lines") or []})
                else:
                    self._json({"ok": True, "lines": []})
            elif p == "/fav":
                key = (qs.get("key") or [""])[0]
                if not re.fullmatch(r"[A-Za-z0-9_.-]+", key or ""):
                    self._err("bad key", 400)
                    return
                on = (qs.get("on") or ["1"])[0] not in ("0", "false", "no")
                try:
                    info = do_fav(key, on)
                except RuntimeError as exc:
                    self._err(str(exc), 404)
                    return
                self._json(info)
            elif p == "/now":
                if NOW_FILE.exists():
                    data = json.loads(NOW_FILE.read_text("utf-8"))
                    data["ok"] = True
                    self._json(data)
                else:
                    self._json({"ok": True, "key": None})
            elif p == "/cache":
                n = sum(1 for _ in AUDIO_DIR.glob("*.mp3"))
                used = sum(f.stat().st_size for f in AUDIO_DIR.glob("*.mp3"))
                self._json({"ok": True, "songs": n, "bytes": used, "dir": str(CACHE)})
            else:
                self._err("unknown path", 404)
        except Exception as exc:  # noqa: BLE001
            log.exception("handle %s failed", self.path)
            try:
                self._err(str(exc)[:200], 500)
            except Exception:
                pass


def main():
    log.info("HomeHub music API on :%d, cache=%s", PORT, CACHE)
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    srv.daemon_threads = True
    srv.serve_forever()


if __name__ == "__main__":
    main()
