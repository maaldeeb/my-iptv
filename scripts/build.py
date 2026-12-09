#!/usr/bin/env python3
"""Build personal IPTV playlists from free public sources.

Steps:
  1. Load channel metadata and streams from the iptv-org API plus extra M3U lists.
  2. Check every stream (HLS aware) with retries tracked across runs.
  3. Pick the best working stream per channel and write Arabic-labelled playlists.
  4. Write an EPG channel list for the iptv-org grabber and a health report.
"""
from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
import os
import re
import sys
from collections import defaultdict
from pathlib import Path
from urllib.parse import urljoin

import aiohttp
import yaml

sys.path.insert(0, str(Path(__file__).parent))
from labels import (ARAB_COUNTRY_ORDER, CATEGORY_ORDER, category_ar,  # noqa: E402
                    country_ar, flag)

QUALITY_RANK = {"2160p": 6, "1440p": 5, "1080p": 4, "720p": 3, "576p": 2, "480p": 2, "360p": 1}
DEFAULT_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")


# ---------------------------------------------------------------- helpers
def quality_rank(q: str | None) -> int:
    if not q:
        return 0
    q = q.lower().strip()
    if q in QUALITY_RANK:
        return QUALITY_RANK[q]
    m = re.match(r"(\d+)", q)
    if m:
        h = int(m.group(1))
        return 6 if h >= 2160 else 4 if h >= 1080 else 3 if h >= 720 else 2 if h >= 480 else 1
    return 0


def quality_badge(q: str | None) -> str:
    r = quality_rank(q)
    return {6: " 4K", 5: " QHD", 4: " FHD", 3: " HD"}.get(r, "")


def esc(v: str) -> str:
    return (v or "").replace('"', "'").replace("\n", " ").replace(",", " ").strip()


async def fetch_json(session: aiohttp.ClientSession, url: str):
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=120)) as r:
        r.raise_for_status()
        return await r.json(content_type=None)


async def fetch_text(session: aiohttp.ClientSession, url: str) -> str:
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=120)) as r:
        r.raise_for_status()
        return await r.text(errors="replace")


ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')


def parse_m3u(text: str, source: str) -> list[dict]:
    items, cur, opts = [], None, {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#EXTINF"):
            attrs = dict(ATTR_RE.findall(line))
            name = line.rsplit(",", 1)[-1].strip() if "," in line else attrs.get("tvg-name", "")
            cur = {"attrs": attrs, "name": name}
            opts = {}
        elif line.startswith("#EXTVLCOPT:"):
            k, _, v = line[11:].partition("=")
            opts[k.strip().lower()] = v.strip()
        elif line.startswith("#"):
            continue
        elif cur is not None:
            a = cur["attrs"]
            items.append({
                "id": a.get("tvg-id") or None,
                "name": cur["name"] or a.get("tvg-name") or "Unknown",
                "logo": a.get("tvg-logo") or None,
                "group": a.get("group-title") or "",
                "url": line,
                "referrer": opts.get("http-referrer") or a.get("http-referrer"),
                "user_agent": opts.get("http-user-agent") or a.get("http-user-agent"),
                "quality": None,
                "country": (a.get("tvg-country") or "").split(";")[0].upper() or None,
                "source": source,
            })
            cur, opts = None, {}
    return items


# ---------------------------------------------------------------- checking
class Checker:
    def __init__(self, concurrency: int, timeout: int):
        self.sem = asyncio.Semaphore(concurrency)
        self.timeout = aiohttp.ClientTimeout(total=timeout, sock_connect=min(8, timeout))

    async def _get(self, session, url, headers, limit=65536):
        async with session.get(url, headers=headers, timeout=self.timeout,
                               allow_redirects=True, ssl=False) as r:
            body = b""
            if r.status < 400:
                async for chunk in r.content.iter_chunked(8192):
                    body += chunk
                    if len(body) >= limit:
                        break
            return r.status, str(r.url), body

    async def check(self, session, s: dict) -> tuple[str, str]:
        """Return (status, detail). status: ok | geo | dead."""
        url = s["url"]
        if not url.lower().startswith(("http://", "https://")):
            return "dead", "unsupported-protocol"
        headers = {"User-Agent": s.get("user_agent") or DEFAULT_UA}
        if s.get("referrer"):
            headers["Referer"] = s["referrer"]
        async with self.sem:
            try:
                status, final, body = await self._get(session, url, headers)
                if status in (401, 403, 451):
                    return "geo", f"http-{status}"
                if status >= 400:
                    return "dead", f"http-{status}"
                text = body[:4096].decode("utf-8", "replace")
                if "#EXTM3U" not in text:
                    # Plain TS / MP4 / other progressive stream
                    return ("ok", "progressive") if len(body) > 1024 else ("dead", "empty")
                # HLS: follow first variant or first segment
                nxt = None
                for ln in text.splitlines():
                    ln = ln.strip()
                    if ln and not ln.startswith("#"):
                        nxt = urljoin(final, ln)
                        break
                if not nxt:
                    return "dead", "empty-playlist"
                status2, final2, body2 = await self._get(session, nxt, headers, limit=4096)
                if status2 in (401, 403, 451):
                    return "geo", f"variant-http-{status2}"
                if status2 >= 400 or not body2:
                    return "dead", f"variant-http-{status2}"
                return "ok", "hls"
            except asyncio.TimeoutError:
                return "dead", "timeout"
            except Exception as e:  # noqa: BLE001
                return "dead", type(e).__name__


# ---------------------------------------------------------------- ffprobe
async def probe(c: dict, sem: asyncio.Semaphore, cache: dict) -> dict:
    """Open the stream with ffprobe and confirm it carries real video.

    Returns {"video": codec or None, "w", "h", "audio"}. A recent positive
    result is reused so each run stays fast.
    """
    hit = cache.get(c["url"])
    if hit and hit.get("video") and hit.get("at"):
        try:
            age = dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(hit["at"])
            if age < dt.timedelta(days=3):
                return {k: hit.get(k) for k in ("video", "w", "h", "audio")}
        except ValueError:
            pass
    args = ["ffprobe", "-v", "error", "-rw_timeout", "15000000", "-probesize", "3000000",
            "-analyzeduration", "4000000", "-user_agent", c.get("user_agent") or DEFAULT_UA]
    if c.get("referrer"):
        args += ["-headers", f"Referer: {c['referrer']}\r\n"]
    args += ["-show_entries", "stream=codec_type,codec_name,width,height", "-of", "json", c["url"]]
    async with sem:
        try:
            proc = await asyncio.create_subprocess_exec(*args, stdout=asyncio.subprocess.PIPE,
                                                        stderr=asyncio.subprocess.DEVNULL)
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=30)
            streams = json.loads(out or b"{}").get("streams", [])
        except (asyncio.TimeoutError, json.JSONDecodeError, OSError):
            try:
                proc.kill()
            except Exception:  # noqa: BLE001
                pass
            return {"video": None, "w": 0, "h": 0, "audio": None}
    vids = [s for s in streams if s.get("codec_type") == "video" and (s.get("width") or 0) > 0]
    auds = [s for s in streams if s.get("codec_type") == "audio"]
    v = max(vids, key=lambda s: s.get("height") or 0) if vids else None
    return {"video": v["codec_name"] if v else None, "w": (v or {}).get("width", 0),
            "h": (v or {}).get("height", 0), "audio": auds[0]["codec_name"] if auds else None}


def tv_safe(c: dict) -> bool:
    """Plays on simple smart-TV apps: H.264 video and no special HTTP headers."""
    p = c.get("probe") or {}
    return p.get("video") == "h264" and not c.get("referrer") and not c.get("user_agent")


# ---------------------------------------------------------------- main build
async def build(cfg: dict, out: Path, repo: str, skip_check: bool) -> None:
    api = cfg["sources"]["iptv_org_api"].rstrip("/")
    arabic_langs = set(cfg["arabic_languages"])
    arab_countries = set(cfg["arab_countries"])
    excluded = set(cfg.get("excluded_categories", []))
    base = cfg["publish_base"].format(repo=repo)

    conn = aiohttp.TCPConnector(limit=0, ttl_dns_cache=600)
    async with aiohttp.ClientSession(connector=conn, headers={"User-Agent": DEFAULT_UA}) as session:
        names = ["channels", "feeds", "streams", "logos", "guides", "countries", "categories"]
        data = dict(zip(names, await asyncio.gather(*(fetch_json(session, f"{api}/{n}.json") for n in names))))
        extra = []
        for src in cfg["sources"].get("extra_m3u", []):
            try:
                extra += parse_m3u(await fetch_text(session, src["url"]), src["name"])
            except Exception as e:  # noqa: BLE001
                print(f"[warn] extra source {src['name']} failed: {e}")

        channels = {c["id"]: c for c in data["channels"]}
        country_names = {c["code"]: c["name"] for c in data["countries"]}
        feeds = {(f["channel"], f["id"]): f for f in data["feeds"]}
        main_feed = {f["channel"]: f for f in data["feeds"] if f.get("is_main")}
        logos = {}
        for lg in data["logos"]:
            key = (lg.get("channel"), lg.get("feed"))
            if key not in logos or (lg.get("in_use") and not logos[key].get("in_use")):
                logos[key] = lg
        guide_channels = defaultdict(list)
        for g in data["guides"]:
            if g.get("channel"):
                guide_channels[g["channel"]].append(g)

        # ---- build candidate stream list
        candidates = []
        for st in data["streams"]:
            ch = channels.get(st.get("channel") or "")
            if not ch or ch.get("is_nsfw") or ch.get("closed"):
                continue
            cats = [c for c in (ch.get("categories") or []) if c not in excluded] or ["undefined"]
            if set(ch.get("categories") or []) & excluded:
                continue
            feed = feeds.get((ch["id"], st.get("feed"))) or main_feed.get(ch["id"]) or {}
            langs = set(feed.get("languages") or [])
            labels = st.get("labels") or ([st["label"]] if st.get("label") else [])
            logo = (logos.get((ch["id"], st.get("feed"))) or logos.get((ch["id"], None)) or {}).get("url")
            candidates.append({
                "key": ch["id"],
                "tvg_id": ch["id"],
                "name": ch["name"],
                "country": ch.get("country") or "INT",
                "categories": cats,
                "languages": sorted(langs),
                "arabic": bool(langs & arabic_langs) or ch.get("country") in arab_countries,
                "logo": logo,
                "url": st["url"],
                "referrer": st.get("referrer"),
                "user_agent": st.get("user_agent"),
                "quality": st.get("quality"),
                "labels": labels,
                "is_main": bool(feed.get("is_main", True)),
                "source": "iptv-org",
            })
        known_urls = {c["url"] for c in candidates}
        for it in extra:
            if it["url"] in known_urls:
                continue
            tid = (it["id"] or "").split("@")[0]
            ch = channels.get(tid)
            group = it["group"].lower()
            if ch and set(ch.get("categories") or []) & excluded:
                continue
            ch_cats = [c for c in ((ch or {}).get("categories") or [])]
            cat = "sports" if "sport" in group else "movies" if ("movie" in group or group.startswith("vod")) else \
                "news" if "news" in group else "kids" if "kid" in group else ch_cats[0] if ch_cats else "undefined"
            country = ((ch or {}).get("country") or it.get("country") or
                       (tid.rsplit(".", 1)[-1].upper() if "." in tid else "") or "INT")
            labels = ["Geo-blocked"] if "Ⓖ" in it["name"] else []
            clean_name = re.sub(r"\s*[ⓈⒼⓎⓉ]+\s*$", "", it["name"]).strip()
            candidates.append({
                "key": ch["id"] if ch else f"x:{clean_name.lower()}",
                "tvg_id": ch["id"] if ch else (it["id"] or ""),
                "name": ch["name"] if ch else clean_name,
                "country": country,
                "categories": [cat] + [c for c in ch_cats if c != cat],
                "languages": [],
                "arabic": country in arab_countries or "(ar)" in group,
                "logo": it["logo"],
                "url": it["url"],
                "referrer": it["referrer"],
                "user_agent": it["user_agent"],
                "quality": None,
                "labels": labels,
                "is_main": True,
                "source": it["source"],
            })
        print(f"[info] candidate streams: {len(candidates)}")

        # ---- health check with memory across runs
        state_file = out / "state" / "health.json"
        prev = json.loads(state_file.read_text()) if state_file.exists() else {}
        max_fail = int(cfg["check"].get("max_failures", 2))
        if skip_check:
            results = [("ok", "skipped")] * len(candidates)
        else:
            checker = Checker(int(cfg["check"]["concurrency"]), int(cfg["check"]["timeout_seconds"]))
            results = await asyncio.gather(*(checker.check(session, c) for c in candidates))

    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    health = {}
    for c, (status, detail) in zip(candidates, results):
        p = prev.get(c["url"], {})
        fails = 0 if status == "ok" else int(p.get("fails", 0)) + 1
        last_ok = now if status == "ok" else p.get("last_ok")
        health[c["url"]] = {"status": status, "detail": detail, "fails": fails, "last_ok": last_ok}
        # Grace period: a stream that worked recently survives a short outage
        c["status"] = status if status == "ok" or fails >= max_fail or not last_ok else "ok"
        c["detail"] = detail

    # ---- pick best stream per channel (others kept as backups)
    by_key = defaultdict(list)
    for c in candidates:
        by_key[c["key"]].append(c)
    best, geo = [], []
    probe_sem = asyncio.Semaphore(int(cfg["check"].get("probe_concurrency", 40)))
    probe_cache = (json.loads((out / "state" / "probe.json").read_text())
                   if (out / "state" / "probe.json").exists() and not skip_check else {})
    new_cache = {}

    async def pick(lst):
        lst.sort(key=lambda c: (c["status"] == "ok", c["is_main"], quality_rank(c["quality"]),
                                "Not 24/7" not in c["labels"]), reverse=True)
        oks = [c for c in lst if c["status"] == "ok"]
        chosen = None
        for c in oks[:3]:
            if skip_check:
                c["probe"] = {"video": "h264", "w": 0, "h": 0, "audio": "aac"}
            else:
                c["probe"] = await probe(c, probe_sem, probe_cache)
            new_cache[c["url"]] = {**c["probe"], "at": now}
            if c["probe"].get("video"):
                chosen = c
                break
        if chosen:
            chosen["backups"] = [c["url"] for c in oks if c is not chosen][:3]
            # Real resolution beats the label from the source list
            h = chosen["probe"].get("h") or 0
            if h:
                chosen["quality"] = f"{h}p"
            return "best", chosen
        geo_c = next((c for c in lst if c["status"] == "geo" or "Geo-blocked" in c["labels"]), None)
        if geo_c:
            geo_c["backups"] = []
            return "geo", geo_c
        return None, None

    for kind, c in await asyncio.gather(*(pick(lst) for lst in by_key.values())):
        if kind == "best":
            best.append(c)
        elif kind == "geo":
            geo.append(c)
    (out / "state").mkdir(parents=True, exist_ok=True)
    (out / "state" / "probe.json").write_text(json.dumps(new_cache), encoding="utf-8")
    print(f"[info] channels with verified video: {len(best)}")

    write_outputs(out, base, best, geo, country_names, guide_channels, health, now, len(candidates))


# ---------------------------------------------------------------- writers
def entry(c: dict, group: str) -> str:
    name = f"{c['name']}{quality_badge(c['quality'])}"
    attrs = [f'tvg-id="{esc(c["tvg_id"])}"', f'tvg-name="{esc(c["name"])}"']
    if c.get("logo"):
        attrs.append(f'tvg-logo="{esc(c["logo"])}"')
    if c.get("user_agent"):
        attrs.append(f'http-user-agent="{esc(c["user_agent"])}"')
    if c.get("referrer"):
        attrs.append(f'http-referrer="{esc(c["referrer"])}"')
    attrs.append(f'group-title="{esc(group)}"')
    lines = [f"#EXTINF:-1 {' '.join(attrs)},{esc(name)}"]
    if c.get("referrer"):
        lines.append(f"#EXTVLCOPT:http-referrer={c['referrer']}")
    if c.get("user_agent"):
        lines.append(f"#EXTVLCOPT:http-user-agent={c['user_agent']}")
    lines.append(c["url"])
    return "\n".join(lines)


def write_playlist(path: Path, items: list[tuple[str, dict]], epg_url: str) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    body = [f'#EXTM3U x-tvg-url="{epg_url}" url-tvg="{epg_url}"']
    body += [entry(c, g) for g, c in items]
    path.write_text("\n".join(body) + "\n", encoding="utf-8")
    return len(items)


def cat_sort(cat: str) -> int:
    return CATEGORY_ORDER.index(cat) if cat in CATEGORY_ORDER else len(CATEGORY_ORDER)


def country_sort(code: str) -> tuple:
    return (ARAB_COUNTRY_ORDER.index(code) if code in ARAB_COUNTRY_ORDER else 99, code)


def write_outputs(out, base, best, geo, country_names, guide_channels, health, now, total):
    epg_url = f"{base}/epg/guide.xml.gz"
    pl = out / "playlists"
    if pl.exists():
        for f in pl.rglob("*.m3u"):
            f.unlink()

    def cname(code):
        return f"{flag(code)} {country_ar(code, country_names.get(code, code))}"

    def primary(c):
        return min(c["categories"], key=cat_sort)

    stats = {}

    def sorted_items(items, group_fn, sort_fn):
        rows = [(group_fn(c), c) for c in items]
        return sorted(rows, key=lambda r: (sort_fn(r[1]), r[1]["name"].lower()))

    def emit(d, items, key_prefix=""):
        arabic_i = [c for c in items if c["arabic"]]
        world_i = [c for c in items if not c["arabic"]]
        stats[key_prefix + "arabic_by_category"] = write_playlist(
            d / "arabic.m3u",
            sorted_items(arabic_i, lambda c: category_ar(primary(c)),
                         lambda c: (cat_sort(primary(c)), country_sort(c["country"]))), epg_url)
        stats[key_prefix + "arabic_by_country"] = write_playlist(
            d / "arabic_by_country.m3u",
            sorted_items(arabic_i, lambda c: cname(c["country"]),
                         lambda c: (country_sort(c["country"]), cat_sort(primary(c)))), epg_url)
        rows = sorted_items(arabic_i, lambda c: f"عربي | {category_ar(primary(c))}", lambda c: (0, cat_sort(primary(c))))
        rows += sorted_items(world_i, lambda c: f"عالمي | {category_ar(primary(c))}", lambda c: (1, cat_sort(primary(c))))
        stats[key_prefix + "all"] = write_playlist(d / "all.m3u", rows, epg_url)
        stats[key_prefix + "world_by_country"] = write_playlist(
            d / "world_by_country.m3u",
            sorted_items(world_i, lambda c: cname(c["country"]),
                         lambda c: (country_names.get(c["country"], c["country"]), cat_sort(primary(c)))), epg_url)
        themes = {"sports": {"sports"}, "movies": {"movies"}, "series": {"series"}, "kids": {"kids", "animation"},
                  "news": {"news"}, "documentary": {"documentary"}, "religious": {"religious"}}
        for fname, cats in themes.items():
            sel = [c for c in items if cats & set(c["categories"])]
            r = sorted_items(sel, lambda c: ("📺 عربي" if c["arabic"] else cname(c["country"])),
                             lambda c: (0 if c["arabic"] else 1, country_sort(c["country"])))
            stats[f"{key_prefix}category_{fname}"] = write_playlist(d / "categories" / f"{fname}.m3u", r, epg_url)

    arabic = [c for c in best if c["arabic"]]
    world = [c for c in best if not c["arabic"]]
    emit(pl, best)
    # Smart-TV safe set (LG / Samsung apps): H.264 only and no special headers
    tv = [c for c in best if tv_safe(c)]
    emit(pl / "tv", tv, "tv_")
    stats["tv_arabic_geo"] = write_playlist(
        pl / "tv" / "arabic_geo.m3u",
        sorted_items([c for c in geo if c["arabic"] and not c.get("referrer") and not c.get("user_agent")],
                     lambda c: f"قد تعمل من السعودية | {cname(c['country'])}", lambda c: country_sort(c["country"])),
        epg_url)

    # One file per country
    by_country = defaultdict(list)
    for c in best:
        by_country[c["country"]].append(c)
    for code, items in by_country.items():
        write_playlist(pl / "countries" / f"{code.lower()}.m3u",
                       sorted_items(items, lambda c: category_ar(primary(c)), lambda c: cat_sort(primary(c))), epg_url)

    # Geo-blocked Arabic channels: may work from inside Saudi Arabia
    stats["arabic_geo"] = write_playlist(
        pl / "arabic_geo.m3u",
        sorted_items([c for c in geo if c["arabic"]], lambda c: f"قد تعمل من السعودية | {cname(c['country'])}",
                     lambda c: country_sort(c["country"])),
        epg_url)

    # Backups list for a future Dispatcharr server (multiple URLs per channel)
    (out / "data").mkdir(parents=True, exist_ok=True)
    (out / "data" / "channels.json").write_text(json.dumps([
        {k: c[k] for k in ("tvg_id", "name", "country", "categories", "languages", "arabic", "logo", "url",
                           "backups", "quality", "referrer", "user_agent", "source")}
        for c in best], ensure_ascii=False, indent=1), encoding="utf-8")

    # EPG channel list for iptv-org/epg grabber (Arabic channels first)
    epg_lines, seen = [], set()
    for c in sorted(best, key=lambda c: (not c["arabic"], country_sort(c["country"]))):
        gl = guide_channels.get(c["tvg_id"])
        if not gl or c["tvg_id"] in seen:
            continue
        if not c["arabic"]:
            continue  # keep the guide small and fast: Arabic channels only
        g = sorted(gl, key=lambda g: (g.get("lang") != "ar", g.get("feed") is not None))[0]
        seen.add(c["tvg_id"])
        epg_lines.append(
            f'  <channel site="{esc(g["site"])}" lang="{esc(g.get("lang") or "ar")}" '
            f'xmltv_id="{esc(c["tvg_id"])}" site_id="{esc(g["site_id"])}">{esc(c["name"]).replace("&", "&amp;")}</channel>')
    (out / "epg").mkdir(parents=True, exist_ok=True)
    (out / "epg" / "channels.xml").write_text(
        '<?xml version="1.0" encoding="UTF-8"?>\n<channels>\n' + "\n".join(epg_lines) + "\n</channels>\n",
        encoding="utf-8")
    stats["epg_channels"] = len(epg_lines)

    # Health state and report
    (out / "state").mkdir(parents=True, exist_ok=True)
    (out / "state" / "health.json").write_text(json.dumps(health), encoding="utf-8")
    counts = defaultdict(int)
    for h in health.values():
        counts[h["status"]] += 1
    report = {"updated_utc": now, "candidate_streams": total, "checked": dict(counts),
              "channels_working": len(best), "arabic_working": len(arabic), "world_working": len(world),
              "arabic_geo_blocked": stats["arabic_geo"], "playlists": stats}
    (out / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    riyadh = (dt.datetime.fromisoformat(now) + dt.timedelta(hours=3)).strftime("%Y-%m-%d %H:%M")
    links = [
        ("كل القنوات (عربي أولًا ثم عالمي)", "all.m3u", stats["all"]),
        ("القنوات العربية حسب الفئة", "arabic.m3u", stats["arabic_by_category"]),
        ("القنوات العربية حسب الدولة", "arabic_by_country.m3u", stats["arabic_by_country"]),
        ("القنوات العالمية حسب الدولة", "world_by_country.m3u", stats["world_by_country"]),
        ("رياضة", "categories/sports.m3u", stats["category_sports"]),
        ("أفلام", "categories/movies.m3u", stats["category_movies"]),
        ("مسلسلات", "categories/series.m3u", stats["category_series"]),
        ("أطفال", "categories/kids.m3u", stats["category_kids"]),
        ("أخبار", "categories/news.m3u", stats["category_news"]),
        ("وثائقي", "categories/documentary.m3u", stats["category_documentary"]),
        ("ديني", "categories/religious.m3u", stats["category_religious"]),
        ("قنوات عربية محجوبة جغرافيًا (قد تعمل من السعودية)", "arabic_geo.m3u", stats["arabic_geo"]),
        ("📺 للشاشات الذكية: العربية", "tv/arabic.m3u", stats["tv_arabic_by_category"]),
        ("📺 للشاشات الذكية: العالمية حسب الدولة", "tv/world_by_country.m3u", stats["tv_world_by_country"]),
        ("📺 للشاشات الذكية: رياضة", "tv/categories/sports.m3u", stats["tv_category_sports"]),
        ("📺 للشاشات الذكية: أفلام", "tv/categories/movies.m3u", stats["tv_category_movies"]),
        ("📺 للشاشات الذكية: أطفال", "tv/categories/kids.m3u", stats["tv_category_kids"]),
    ]
    md = [
        "# قوائم IPTV الشخصية", "",
        f"آخر تحديث: {riyadh} بتوقيت الرياض", "",
        f"القنوات العاملة: **{len(best)}** منها **{len(arabic)}** عربية", "",
        "| القائمة | عدد القنوات | الرابط |", "|---|---|---|",
    ] + [f"| {t} | {n} | `{base}/playlists/{p}` |" for t, p, n in links] + [
        "", f"دليل البرامج EPG: `{epg_url}`", "",
        "قوائم مجلد `tv` مخصصة لتطبيقات الشاشات مثل SS IPTV على LG: كل قناة فيها تم التحقق بـ ffprobe من وجود فيديو H.264 فعلي ولا تحتاج إعدادات خاصة.", "",
        "قوائم لكل دولة موجودة في المجلد `playlists/countries` باسم رمز الدولة مثل `sa.m3u`.",
    ]
    (out / "README.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config.yml")
    ap.add_argument("--out", default="out")
    ap.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", "owner/repo"))
    ap.add_argument("--skip-check", action="store_true")
    a = ap.parse_args()
    cfg = yaml.safe_load(Path(a.config).read_text(encoding="utf-8"))
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    asyncio.run(build(cfg, out, a.repo, a.skip_check))


if __name__ == "__main__":
    main()
