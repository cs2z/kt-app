#!/usr/bin/env python3
"""KT közbenső FUTÁR/GTFS-RT proxy + flotta-gyorsítótár.

A BKK_API_KEY csak folyamat-környezetből olvasódik; soha nem kerül
naplóba, válaszba, fájlba vagy hibauzenetbe.
"""
from __future__ import annotations

import json
import math
import os
import re
import secrets
import sqlite3
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import depot as ktdepot  # KKMD-4: tárolók (server/depot.py)
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional
import gzip  # v2.88 KKMD-255
import hashlib  # v2.89
from collections import OrderedDict  # v2.88 KKMD-255
from concurrent.futures import ThreadPoolExecutor  # v2.88 KKMD-255

ROOT = Path(__file__).resolve().parent

def _env_path(name: str, default: Path) -> Path:
    v = (os.environ.get(name) or "").strip()
    return Path(v) if v else default

DATA_DIR = _env_path("KT_DATA_DIR", ROOT / "data")
LOG_DIR = _env_path("KT_LOG_DIR", ROOT / "logs")
VAR_DIR = _env_path("KT_VAR_DIR", ROOT / "var")
TOKEN_PATH = _env_path("KT_CLIENT_TOKEN_FILE", ROOT / "client-token.txt")
DB_PATH = DATA_DIR / "fleet.sqlite"
SYNC_DB_PATH = DATA_DIR / "sync.sqlite"

FUTAR_BASE = "https://futar.bkk.hu/api/query/v1/ws/otp/api/where/"
GTFSRT_BASE = "https://go.bkk.hu/api/query/v1/ws/gtfs-rt/full/"
CENTER_LAT = 47.49700
CENTER_LON = 19.04000
FLEET_RADIUS_PREFIX = 100000  # m, Volán előtagok
FLEET_RADIUS_CITY = 20000     # m, szűretlen (ennél nagyobb LIMIT_EXCEEDED)
PREFIXES = ("STZ", "AAGL", "RVY", "MOS")

POLL_ACTIVE_SEC = int(os.environ.get("KT_POLL_ACTIVE", "10"))
POLL_IDLE_SEC = int(os.environ.get("KT_POLL_IDLE", "45"))
IDLE_AFTER_SEC = int(os.environ.get("KT_IDLE_AFTER", "120"))
MIN_GAP_SEC = 5
HISTORY_DAYS = int(os.environ.get("KT_HISTORY_DAYS", "7"))
PORT = int(os.environ.get("KT_PORT", "8787"))
BIND = os.environ.get("KT_BIND", "127.0.0.1")
UA = "kt-server/0.1 (VOLAN Agglo KT cache-proxy)"

TTL_DEFAULT = 20
TTL_BY_ENDPOINT = {
    "trip-details.json": 300,
    "arrivals-and-departures-for-stop.json": 15,
    "vehicles-for-location.json": 10,
    "vehicles-for-route.json": 15,
    "route-details.json": 300,
    "alert-search.json": 60,
    "references.json": 3600,
    "search.json": 60,
    "stops-for-location.json": 60,
    "vehicles.json": 10,
    "gtfs-rt": 60,
}
# v2.88 KKMD-255 (Zoltán jóváhagyása, 2026-12-15 16:38): a BKK adat minden felhasználóhoz a KT-szerveren át jut (a kliens server módban
# minden FUTÁR-hívást ide küld; közvetlen FUTÁR csak visszaesésként). A schedule-for-stop (napi menetrend) NEM a közös 4000 elemes
# tárba kerül (ott TTL_DEFAULT = 20 mp volt), hanem külön, gzip-pel tömörített, bájtra korlátos LRU tárba, helyi éjfélig (Europe/Budapest).
# Az élő indulások (arrivals-and-departures-for-stop) maradnak 15 mp-en a közös tárban.
SCHED_EP = "schedule-for-stop.json"
SCHED_CACHE_MAX_BYTES = max(4, int(os.environ.get("KT_SCHED_CACHE_MB", "64"))) * 1024 * 1024
STOPDAY_MAX = 80          # egy /api/bkk/stopday kérésben legfeljebb ennyi (megálló, nap) pár (v2.89: 40 -> 80, hogy a mai + másnapi ablak párok egy kötegben elférjenek)
STOPDAY_WIN_MAX_H = 12    # v2.89: STOPID:NAP~H – a nap első H órája (Europe/Budapest), 1..12
STOPDAY_WIN_RE = re.compile(r"^\d{1,2}$")
STOPDAY_WORKERS = 6       # egyszerre ennyi FUTÁR-lekérés (csak a tárban nem lévőkhöz)
STOPDAY_ID_RE = re.compile(r"^[A-Za-z0-9_.\-]{1,64}$")
STOPDAY_DATE_RE = re.compile(r"^20\d{6}$")
# a kliens sehol nem olvassa ezeket, ezért a tömör válaszból kimaradnak
STOPDAY_ST_DROP = {"groupIds", "alertIds", "wheelchairAccessible", "mayRequireBooking", "pickupAllowed", "dropOffAllowed", "requiresFirstDoorBoarding"}
# élő előrejelzés-mezők: a schedule-for-stop válaszba a FUTÁR az aznapi becsült időket is beleteszi; a tárba (helyi éjfélig) csak a statikus menetrend kerül,
# különben elavult „becsült” idő maradna benne (a kliens sehol nem olvassa; az élő idő az arrivals-and-departures-for-stop-ból jön, 15 mp)
SCHED_LIVE_KEYS = ("predictedArrivalTime", "predictedDepartureTime", "uncertain")
STOPDAY_ST_KEYS = ("departureTime", "arrivalTime", "tripId", "stopHeadsign", "serviceDate", "canceled", "stopSequence")

# Eszközszinkron (bejelentkezés nélkül): a kliens véletlen szinkron-azonosítója + a kliens token.
SYNC_ID_RE = re.compile(r"^[A-Za-z0-9_-]{16,64}$")
SYNC_KEY_RE = re.compile(r"^[a-z0-9_]{1,40}$")
SYNC_PATH_RE = re.compile(r"/sync/[^/?#\s]+")
SYNC_MAX_BYTES = int(os.environ.get("KT_SYNC_MAX_BYTES", "2097152"))   # egy dokumentum, JSON
SYNC_MAX_VALUE = int(os.environ.get("KT_SYNC_MAX_VALUE", "1048576"))    # egy kulcs értéke
SYNC_MAX_KEYS = int(os.environ.get("KT_SYNC_MAX_KEYS", "80"))
SYNC_MAX_DOCS = int(os.environ.get("KT_SYNC_MAX_DOCS", "200"))
SYNC_MIN_GAP_SEC = float(os.environ.get("KT_SYNC_MIN_GAP", "1.0"))    # írás / azonosító
SERVER_FEATURES = ["futar", "gtfs-rt", "fleet", "history", "auth", "sync", "lastknown", "offline", "volan-gtfs", "mavinform", "depot", "volan-extra", "volan-tt", "volan-trip", "mav-gtfs", "volan-line", "utinform", "bkk-stopday", "bkk-stopday-win", "utinform-geo", "accounts", "acct-password", "acct-delete", "login-gate", "forda-log"]

# v1.22: utolsó ismert hely rendszámonként (plate_last – soha nem törlődik; a teljes nyomvonal fleet_history marad HISTORY_DAYS napig)
LASTKNOWN_R_DEFAULT = 1500
LASTKNOWN_R_MAX = 5000
OFFLINE_DEPOT_R = 800
OFFLINE_MINAGE_DEFAULT = 3600
DEPOTS = [
    ("Hunyadi", 47.4306299, 19.0423898),
    ("Mogyoródi", 47.5069959, 19.112158),
    ("Etele", 47.464017, 19.0224192),
    ("Pevdi", 47.5969396, 18.9527357),
    ("Szigethalom", 47.3317937, 19.0025362),
    ("javító FÓT", 47.5892031, 19.1497629),  # v1.64: MÁV Személyszállítási Zrt. Fót Autóbuszos Műszaki Telephely (app: „javító FÓT telephely”)
]

SECRET_PARAM_RE = re.compile(r"(?i)(key|token|apikey|api_key)=[^&\s]*")
SAFE_EP_RE = re.compile(r"^[a-z0-9_\-]+\.(json|pb)$")
SAFE_RT_RE = re.compile(r"^[A-Za-z0-9_\-]+(?:\.pb)?$")


def now() -> float:
    return time.time()


def now_ms() -> int:
    return int(time.time() * 1000)


def redact(s: str) -> str:
    if not s:
        return s
    key = os.environ.get("BKK_API_KEY") or ""
    token = STATE.token if STATE else ""
    if key:
        s = s.replace(key, "[redacted]")
        s = s.replace(urllib.parse.quote(key, safe=""), "[redacted]")
    if token:
        s = s.replace(token, "[redacted]")
        s = s.replace(urllib.parse.quote(token, safe=""), "[redacted]")
    mpw = os.environ.get("MAV_GTFS_PASSWORD") or ""
    if mpw:
        s = s.replace(mpw, "[redacted]")
        s = s.replace(urllib.parse.quote(mpw, safe=""), "[redacted]")
    s = SECRET_PARAM_RE.sub(r"\1=[redacted]", s)
    s = SYNC_PATH_RE.sub("/sync/[id]", s)
    return s


def log(msg: str) -> None:
    line = time.strftime("%Y-%m-%d %H:%M:%S") + " " + redact(str(msg))
    try:
        sys.stderr.write(line + "\n")
        sys.stderr.flush()
    except Exception:
        pass
    try:
        with open(LOG_DIR / "server.log", "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def norm_plate(p: Optional[str]) -> str:
    return re.sub(r"[^A-Z0-9]", "", (p or "").upper())


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(min(1.0, a)))


def ensure_dirs() -> None:
    for d in (DATA_DIR, LOG_DIR, VAR_DIR):
        try:
            d.mkdir(parents=True, exist_ok=True)
        except OSError:
            pass


def is_mock() -> bool:
    if (os.environ.get("KT_MOCK") or "").strip().lower() in {"1", "true", "yes"}:
        return True
    k = os.environ.get("BKK_API_KEY") or ""
    return k.startswith("KTMOCK")


def load_or_create_token() -> str:
    env_tok = (os.environ.get("KT_CLIENT_TOKEN") or "").strip()
    if env_tok:
        return env_tok
    if TOKEN_PATH.exists():
        tok = TOKEN_PATH.read_text(encoding="utf-8").strip()
        if tok:
            return tok
    if (os.environ.get("KT_TOKEN_REQUIRED") or "").strip().lower() in {"1", "true", "yes"}:
        raise RuntimeError("missing client token")
    tok = secrets.token_urlsafe(32)
    try:
        TOKEN_PATH.parent.mkdir(parents=True, exist_ok=True)
        TOKEN_PATH.write_text(tok + "\n", encoding="utf-8")
        TOKEN_PATH.chmod(0o600)
    except OSError:
        pass
    return tok


def mock_futar_json(endpoint: str, params: dict[str, list[str]]) -> dict:
    """KTMOCK: helyi ál-FUTÁR válasz, nincs kimenő BKK-hívás."""
    now_i = now_ms()
    prefixes = list(PREFIXES)
    vehicles = []
    trips: dict[str, Any] = {}
    routes: dict[str, Any] = {}
    stops: dict[str, Any] = {}
    for i, px in enumerate(prefixes):
        plate = "%s%03d" % (px, 100 + i)
        tid = "BKK_MOCKTRIP_%s" % px
        rid = "BKK_0%d20" % (i + 1)
        lat = CENTER_LAT + 0.01 * i
        lon = CENTER_LON + 0.01 * i
        vehicles.append(
            {
                "vehicleId": "mock:%s" % plate,
                "licensePlate": plate,
                "label": plate,
                "location": {"lat": lat, "lon": lon},
                "bearing": 45 * i,
                "tripId": tid,
                "routeId": rid,
                "stopId": "BKK_MOCKSTOP_%s" % px,
                "stopSequence": 1,
                "lastUpdateTime": now_i,
                "status": "IN_TRANSIT_TO",
            }
        )
        trips[tid] = {
            "id": tid,
            "routeId": rid,
            "tripHeadsign": "Mock végállomás %s" % px,
            "blockId": "D20900_02%02d_1_3" % (i + 1),
            "serviceId": "S1",
        }
        routes[rid] = {
            "id": rid,
            "shortName": ["22", "22A", "116", "188"][i % 4],
            "type": "BUS",
            "color": "3D8BFF",
            "textColor": "FFFFFF",
        }
        sid = "BKK_MOCKSTOP_%s" % px
        stops[sid] = {"id": sid, "name": "Mock megálló %s" % px, "lat": lat, "lon": lon}
    q = (first(params, "query") or "").strip()
    agencies: dict[str, Any] = {}
    if q:
        qn = norm_plate(q)
        vehicles = [v for v in vehicles if norm_plate(v.get("licensePlate")).startswith(qn) or norm_plate(v.get("licensePlate")) == qn]
    else:
        # Szűretlen 20 km (éjszakai Volán-gyűjtés tesztje): prefix buszok + idegen rendszámú Volán + nem-Volán.
        # Az előtagos hívások query-vel jönnek, ezt az ágat nem érintik.
        vehicles[0]["vehicleId"] = "volan_mock:%s" % vehicles[0]["licensePlate"]
        extras = [
            {
                "vehicleId": "volan_pig001",
                "licensePlate": "PIG001",
                "label": "PIG001",
                "location": {"lat": CENTER_LAT + 0.02, "lon": CENTER_LON + 0.02},
                "bearing": 10,
                "lastUpdateTime": now_i,
                "status": "STOPPED_AT",
            },
            {
                "vehicleId": "bkk:rdb001",
                "licensePlate": "RDB001",
                "label": "RDB001",
                "location": {"lat": CENTER_LAT + 0.021, "lon": CENTER_LON + 0.021},
                "bearing": 20,
                "tripId": "volan_MOCKTRIP_RDB",
                "routeId": "volan_1000",
                "lastUpdateTime": now_i,
                "status": "IN_TRANSIT_TO",
            },
            {
                "vehicleId": "bkk:nkv001",
                "licensePlate": "NKV001",
                "label": "NKV001",
                "location": {"lat": CENTER_LAT + 0.022, "lon": CENTER_LON + 0.022},
                "bearing": 30,
                "tripId": "BKK_MOCKTRIP_NKV",
                "routeId": "BKK_VOLANTEST",
                "lastUpdateTime": now_i,
                "status": "IN_TRANSIT_TO",
            },
            {
                "vehicleId": "bkk:bkv001",
                "licensePlate": "BKV001",
                "label": "BKV001",
                "location": {"lat": CENTER_LAT + 0.03, "lon": CENTER_LON + 0.03},
                "bearing": 40,
                "tripId": "BKK_MOCKTRIP_BKV",
                "routeId": "BKK_0090",
                "lastUpdateTime": now_i,
                "status": "IN_TRANSIT_TO",
            },
            {
                "vehicleId": "bkk:hev001",
                "licensePlate": "HEV001",
                "label": "HEV001",
                "location": {"lat": CENTER_LAT + 0.031, "lon": CENTER_LON + 0.031},
                "bearing": 50,
                "tripId": "BKK_MOCKTRIP_HEV",
                "routeId": "BKK_H8",
                "lastUpdateTime": now_i,
                "status": "IN_TRANSIT_TO",
            },
        ]
        vehicles.extend(extras)
        trips["volan_MOCKTRIP_RDB"] = {"id": "volan_MOCKTRIP_RDB", "routeId": "volan_1000", "tripHeadsign": "Mock Volán RDB"}
        trips["BKK_MOCKTRIP_NKV"] = {"id": "BKK_MOCKTRIP_NKV", "routeId": "BKK_VOLANTEST", "tripHeadsign": "Mock Volán NKV"}
        trips["BKK_MOCKTRIP_BKV"] = {"id": "BKK_MOCKTRIP_BKV", "routeId": "BKK_0090", "tripHeadsign": "Mock BKV"}
        trips["BKK_MOCKTRIP_HEV"] = {"id": "BKK_MOCKTRIP_HEV", "routeId": "BKK_H8", "tripHeadsign": "Mock HÉV"}
        routes["volan_1000"] = {"id": "volan_1000", "shortName": "1000", "type": "BUS", "agencyId": "volan_volan"}
        routes["BKK_VOLANTEST"] = {"id": "BKK_VOLANTEST", "shortName": "VT", "type": "BUS", "agencyId": "volan_volan"}
        routes["BKK_0090"] = {"id": "BKK_0090", "shortName": "9", "type": "BUS", "agencyId": "BKK_BKV"}
        routes["BKK_H8"] = {"id": "BKK_H8", "shortName": "H8", "type": "RAIL", "agencyId": "BKK_HEV"}
        agencies["volan_volan"] = {"id": "volan_volan", "name": "Volánbusz"}
        agencies["BKK_BKV"] = {"id": "BKK_BKV", "name": "BKV Zrt."}
        agencies["BKK_HEV"] = {"id": "BKK_HEV", "name": "MÁV Személyszállítási"}
    refs_body: dict[str, Any] = {"trips": trips, "routes": routes, "stops": stops}
    if agencies:
        refs_body["agencies"] = agencies
    body: dict[str, Any] = {
        "currentTime": now_i,
        "version": 3,
        "status": "OK",
        "code": 200,
        "text": "OK",
        "data": {"limitExceeded": False, "list": vehicles, "references": refs_body},
    }
    if endpoint == "trip-details.json":
        tid = first(params, "tripId") or "BKK_MOCKTRIP_AAGL"
        st = []
        for k in range(4):
            sid = "BKK_MOCKSTOP_%d" % k
            stops[sid] = {"id": sid, "name": "Mock megálló %d" % k, "lat": CENTER_LAT, "lon": CENTER_LON}
            t = int(now()) + k * 300
            st.append({"stopId": sid, "arrivalTime": t, "departureTime": t, "stopSequence": k})
        body["data"] = {
            "entry": {"tripId": tid, "serviceDate": time.strftime("%Y%m%d"), "stopTimes": st, "vehicle": None},
            "references": {"stops": stops, "trips": trips, "routes": routes},
        }
    elif endpoint == "arrivals-and-departures-for-stop.json":
        body["data"] = {
            "entry": {"stopId": first(params, "stopId"), "arrivalsAndDepartures": []},
            "limitExceeded": False,
            "references": {"trips": trips, "routes": routes, "stops": stops},
        }
    return body


def cache_key(kind: str, endpoint: str, params: dict[str, list[str]]) -> str:
    items = []
    for k in sorted(params):
        if k.lower() in {"key", "token", "apikey", "api_key", "_", "cachebust"}:
            continue
        vals = sorted(params[k])
        items.append(k + "=" + ",".join(vals))
    return kind + "|" + endpoint + "|" + "&".join(items)


def parse_qs_multi(qs: str) -> dict[str, list[str]]:
    raw = urllib.parse.parse_qs(qs, keep_blank_values=True)
    return {k: [str(x) for x in v] for k, v in raw.items()}


def first(params: dict[str, list[str]], name: str, default: Optional[str] = None) -> Optional[str]:
    v = params.get(name)
    return v[0] if v else default


class Stats:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.bkk: dict[str, int] = defaultdict(int)
        self.client: dict[str, int] = defaultdict(int)
        self.cache_hit = 0
        self.cache_stale = 0
        self.cache_miss = 0
        self.inflight_join = 0
        self.limit_exceeded = 0
        self.clients: dict[str, float] = {}
        self.minute_log: deque[dict[str, Any]] = deque(maxlen=180)

    def add_bkk(self, endpoint: str) -> None:
        with self.lock:
            self.bkk[endpoint] += 1

    def add_client(self, path: str, client_id: str) -> None:
        with self.lock:
            self.client[path] += 1
            self.clients[client_id] = now()

    def add_cache(self, kind: str) -> None:
        with self.lock:
            if kind == "hit":
                self.cache_hit += 1
            elif kind == "stale":
                self.cache_stale += 1
            elif kind == "inflight":
                self.inflight_join += 1
            else:
                self.cache_miss += 1

    def add_limit(self) -> None:
        with self.lock:
            self.limit_exceeded += 1

    def snapshot_and_reset(self) -> dict[str, Any]:
        with self.lock:
            bkk = dict(self.bkk)
            client = dict(self.client)
            hit = self.cache_hit
            stale = self.cache_stale
            miss = self.cache_miss
            infl = self.inflight_join
            lim = self.limit_exceeded
            unique = sum(1 for t in self.clients.values() if now() - t < 60)
            unique_2m = sum(1 for t in self.clients.values() if now() - t < 120)
            self.bkk = defaultdict(int)
            self.client = defaultdict(int)
            self.cache_hit = self.cache_stale = self.cache_miss = 0
            self.inflight_join = 0
            self.limit_exceeded = 0
        bkk_n = sum(bkk.values())
        client_n = sum(client.values())
        looked = hit + stale + miss
        rec = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "bkk_per_min": bkk_n,
            "bkk_by_endpoint": bkk,
            "client_per_min": client_n,
            "client_by_path": client,
            "cache_hit": hit,
            "cache_stale": stale,
            "cache_miss": miss,
            "inflight_join": infl,
            "cache_hit_ratio": (round((hit + stale) / looked, 3) if looked else None),
            "unique_clients_60s": unique,
            "unique_clients_120s": unique_2m,
            "limit_exceeded": lim,
        }
        with self.lock:
            self.minute_log.append(rec)
        return rec

    def recent(self, n: int = 30) -> list[dict[str, Any]]:
        with self.lock:
            return list(self.minute_log)[-n:]


class Backoff:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.until = 0.0
        self.level = 0
        self.events = 0
        self.last_event: Optional[str] = None

    def hit(self, why: str = "LIMIT_EXCEEDED") -> float:
        with self.lock:
            delay = min(900, 30 * (2 ** self.level))
            self.level = min(self.level + 1, 5)
            self.until = now() + delay
            self.events += 1
            self.last_event = time.strftime("%Y-%m-%dT%H:%M:%S") + " " + why
            return delay

    def success(self) -> None:
        with self.lock:
            self.level = 0
            self.until = 0.0

    def remaining(self) -> float:
        with self.lock:
            return max(0.0, self.until - now())

    def active(self) -> bool:
        return self.remaining() > 0

    def info(self) -> dict[str, Any]:
        with self.lock:
            return {
                "active": self.until > now(),
                "remaining_sec": max(0, int(self.until - now())),
                "level": self.level,
                "events": self.events,
                "last_event": self.last_event,
            }


class CacheEntry:
    __slots__ = ("kind", "payload", "content_type", "fetched_at", "ttl", "status")

    def __init__(
        self,
        kind: str,
        payload: Any,
        content_type: str,
        fetched_at: float,
        ttl: float,
        status: int = 200,
    ) -> None:
        self.kind = kind
        self.payload = payload
        self.content_type = content_type
        self.fetched_at = fetched_at
        self.ttl = ttl
        self.status = status

    def age(self) -> float:
        return now() - self.fetched_at

    def fresh(self) -> bool:
        return self.age() <= self.ttl


class FleetCache:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.list: list[dict[str, Any]] = []
        self.refs: dict[str, Any] = {"trips": {}, "routes": {}, "stops": {}}
        self.fetched_at: float = 0.0
        self.current_time: Optional[int] = None
        self.ok = False
        self.notes: list[str] = []
        self.mode: str = ""
        self.bkk_calls: int = 0
        # KKMD-18: idegen rendszámú Volán buszok (az éjszakai 20 km-es hívásból), rendszám → (jármű, gyűjtés ideje ms)
        self.extra: dict[str, tuple[dict[str, Any], int]] = {}
        self.extra_refs: dict[str, Any] = {"trips": {}, "routes": {}}

    def set_extra(self, lst: list[dict[str, Any]], refs: dict[str, Any], t_ms: int) -> None:
        """Az éjszakai hívás teljes Volán-extra készlete felváltja az előzőt (ami nincs benne, az már nincs a 20 km-en belül)."""
        ex: dict[str, tuple[dict[str, Any], int]] = {}
        for v in lst:
            p = norm_plate(v.get("licensePlate"))
            if p:
                w = dict(v)
                w["ktVolanExtra"] = True
                ex[p] = (w, int(t_ms))
        tr = {k: x for k, x in ((refs or {}).get("trips") or {}).items() if any(e[0].get("tripId") == k for e in ex.values())}
        ro = {k: x for k, x in ((refs or {}).get("routes") or {}).items() if any(e[0].get("routeId") == k for e in ex.values())}
        with self.lock:
            self.extra = ex
            self.extra_refs = {"trips": tr, "routes": ro}

    def _extra_live(self, base_plates: set[str]) -> list[dict[str, Any]]:
        t = now_ms()
        return [
            v for p, (v, ts) in sorted(self.extra.items())
            if p not in base_plates and t - ts <= VOLAN_EXTRA_TTL_SEC * 1000
        ]

    def set(
        self,
        lst: list[dict[str, Any]],
        refs: dict[str, Any],
        current_time: Optional[int],
        mode: str,
        notes: list[str],
        bkk_calls: int,
    ) -> None:
        with self.lock:
            self.list = lst
            self.refs = refs
            self.current_time = current_time
            self.fetched_at = now()
            self.ok = True
            self.mode = mode
            self.notes = notes
            self.bkk_calls = bkk_calls

    def snapshot(self, include_extra: bool = True, only_extra: bool = False) -> dict[str, Any]:
        with self.lock:
            lst, refs = self.list, self.refs
            if include_extra or only_extra:
                base = {norm_plate(v.get("licensePlate")) for v in self.list}
                ex = self._extra_live(base)
                if only_extra:
                    lst = ex
                    refs = {"trips": dict(self.extra_refs.get("trips") or {}), "routes": dict(self.extra_refs.get("routes") or {})}
                elif ex:
                    lst = list(self.list) + ex
                    refs = dict(self.refs)
                    for k in ("trips", "routes"):
                        d = dict(refs.get(k) or {})
                        d.update(self.extra_refs.get(k) or {})
                        refs[k] = d
            return {
                "list": lst,
                "refs": refs,
                "fetched_at": self.fetched_at,
                "current_time": self.current_time,
                "ok": self.ok,
                "mode": self.mode,
                "notes": list(self.notes),
                "age": (now() - self.fetched_at) if self.fetched_at else None,
            }


class State:
    def __init__(self) -> None:
        self.token = load_or_create_token()
        self.api_key = os.environ.get("BKK_API_KEY") or ""
        self.stats = Stats()
        self.backoff = Backoff()
        self.fleet = FleetCache()
        self.cache: dict[str, CacheEntry] = {}
        self.cache_lock = threading.Lock()
        self.inflight: dict[str, threading.Event] = {}
        self.inflight_box: dict[str, Any] = {}
        self.inflight_lock = threading.Lock()
        self.last_bkk: dict[str, float] = {}
        self.sched = SchedStore(SCHED_CACHE_MAX_BYTES, sched_pick_dir())  # v2.88 KKMD-255; v2.89: lemezre mentve
        self.last_client_at = 0.0
        self.client_lock = threading.Lock()
        self.db_lock = threading.Lock()
        self.stop = threading.Event()
        self.poll_interval = POLL_IDLE_SEC
        self.started_at = now()
        self.db = self._open_db()

    def _open_db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(DB_PATH, check_same_thread=False, timeout=10)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS fleet_history (
              plate TEXT NOT NULL,
              ts INTEGER NOT NULL,
              lat REAL,
              lon REAL,
              route TEXT,
              trip TEXT,
              heading REAL,
              vehicle_id TEXT,
              PRIMARY KEY (plate, ts)
            )
            """
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_hist_plate_ts ON fleet_history(plate, ts)")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS plate_last (
              plate TEXT PRIMARY KEY,
              ts INTEGER NOT NULL,
              lat REAL,
              lon REAL,
              route TEXT,
              trip TEXT,
              vehicle_id TEXT,
              first_seen INTEGER
            )
            """
        )
        # v1.37: plate_last.sig – 1: a ts a busz saját utolsó jele (FUTÁR lastUpdateTime), 0: régi sor (a ts a gyűjtés ideje volt)
        if "sig" not in [r[1] for r in conn.execute("PRAGMA table_info(plate_last)").fetchall()]:
            conn.execute("ALTER TABLE plate_last ADD COLUMN sig INTEGER NOT NULL DEFAULT 0")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_plate_last_lat_lon ON plate_last(lat, lon)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_plate_last_ts ON plate_last(ts)")
        # KKMD-18: az éjszakai 20 km-es hívásban látott idegen rendszámú Volán buszok (a kliens ezeket az előtag-szabálytól függetlenül mutatja)
        conn.execute(
            "CREATE TABLE IF NOT EXISTS volan_extra (plate TEXT PRIMARY KEY, first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL)"
        )
        ktdepot.init_db(conn)  # KKMD-4: night_pos, depot_candidate, depot, plate_depot, depot_meta
        # indulási feltöltés a meglévő fleet_history-ból (rendszámonként a legutolsó sor; az első látás = legkorábbi sor)
        conn.execute(
            """
            INSERT INTO plate_last(plate, ts, lat, lon, route, trip, vehicle_id, first_seen)
            SELECT h.plate, h.ts, h.lat, h.lon, h.route, h.trip, h.vehicle_id, m.mn
            FROM fleet_history h
            JOIN (SELECT plate, MAX(ts) AS mx, MIN(ts) AS mn FROM fleet_history GROUP BY plate) m
              ON h.plate = m.plate AND h.ts = m.mx
            WHERE 1
            ON CONFLICT(plate) DO UPDATE SET
              ts = excluded.ts, lat = excluded.lat, lon = excluded.lon, route = excluded.route,
              trip = excluded.trip, vehicle_id = excluded.vehicle_id,
              first_seen = MIN(COALESCE(plate_last.first_seen, excluded.first_seen), excluded.first_seen)
            WHERE excluded.ts > plate_last.ts
            """
        )
        conn.commit()
        return conn

    def mark_client(self) -> None:
        with self.client_lock:
            self.last_client_at = now()

    def last_client_age(self) -> float:
        with self.client_lock:
            if not self.last_client_at:
                return 1e9
            return now() - self.last_client_at

    def desired_poll(self) -> int:
        return POLL_ACTIVE_SEC if self.last_client_age() <= IDLE_AFTER_SEC else POLL_IDLE_SEC


class SyncError(Exception):
    def __init__(self, code: int, status: str, text: str) -> None:
        super().__init__(text)
        self.code = code
        self.status = status
        self.text = text


class SyncStore:
    """Kulcsonkénti last-write-wins tár: {kulcs: {"v": str|None, "ts": ms}}. Külön SQLite-fájl."""

    def __init__(self, path: Path) -> None:
        self.lock = threading.Lock()
        self.last_put: dict[str, float] = {}
        self.conn = sqlite3.connect(path, check_same_thread=False, timeout=10)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS sync_doc (id TEXT PRIMARY KEY, data TEXT NOT NULL, rev INTEGER NOT NULL, "
            "updated INTEGER NOT NULL, size INTEGER NOT NULL)"
        )
        self.conn.commit()

    def _load(self, sid: str) -> tuple[int, dict[str, Any], int]:
        row = self.conn.execute("SELECT data, rev, updated FROM sync_doc WHERE id=?", (sid,)).fetchone()
        if not row:
            return 0, {}, 0
        try:
            data = json.loads(row[0])
        except Exception:
            data = {}
        return int(row[1]), data if isinstance(data, dict) else {}, int(row[2])

    def get(self, sid: str) -> tuple[int, dict[str, Any], int]:
        with self.lock:
            return self._load(sid)

    def merge(self, sid: str, incoming: Any) -> tuple[int, dict[str, Any], list[str]]:
        if not isinstance(incoming, dict):
            raise SyncError(400, "ERROR", "data must be an object")
        t_now = now_ms()
        with self.lock:
            last = self.last_put.get(sid, 0.0)
            if now() - last < SYNC_MIN_GAP_SEC:
                raise SyncError(429, "RATE_LIMIT", "too many writes")
            rev, data, _ = self._load(sid)
            if rev == 0:
                n = self.conn.execute("SELECT COUNT(*) FROM sync_doc").fetchone()[0]
                if n >= SYNC_MAX_DOCS:
                    raise SyncError(507, "FULL", "too many sync documents")
            changed: list[str] = []
            for k, e in incoming.items():
                if not isinstance(k, str) or not SYNC_KEY_RE.match(k):
                    raise SyncError(400, "ERROR", "invalid key")
                if not isinstance(e, dict):
                    raise SyncError(400, "ERROR", "invalid entry")
                v = e.get("v")
                ts = e.get("ts")
                if v is not None and not isinstance(v, str):
                    raise SyncError(400, "ERROR", "value must be string or null")
                if isinstance(ts, bool) or not isinstance(ts, (int, float)):
                    raise SyncError(400, "ERROR", "ts must be a number")
                if v is not None and len(v.encode("utf-8")) > SYNC_MAX_VALUE:
                    raise SyncError(413, "TOO_LARGE", "value too large")
                ts = int(min(ts, t_now + 5000))  # jövőbeli időbélyeg nem zárhatja le a kulcsot
                cur = data.get(k)
                cur_ts = int(cur.get("ts") or 0) if isinstance(cur, dict) else -1
                if ts > cur_ts:
                    if isinstance(cur, dict) and cur.get("v") == v:
                        data[k] = {"v": v, "ts": ts}
                        continue
                    data[k] = {"v": v, "ts": ts}
                    changed.append(k)
            if len(data) > SYNC_MAX_KEYS:
                raise SyncError(413, "TOO_LARGE", "too many keys")
            raw = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
            if len(raw.encode("utf-8")) > SYNC_MAX_BYTES:
                raise SyncError(413, "TOO_LARGE", "document too large")
            self.last_put[sid] = now()
            if len(self.last_put) > 2000:
                for x in sorted(self.last_put, key=self.last_put.get)[:1000]:
                    self.last_put.pop(x, None)
            if changed or rev == 0:
                rev += 1
            self.conn.execute(
                "INSERT INTO sync_doc(id,data,rev,updated,size) VALUES(?,?,?,?,?) "
                "ON CONFLICT(id) DO UPDATE SET data=excluded.data, rev=excluded.rev, updated=excluded.updated, size=excluded.size",
                (sid, raw, rev, t_now, len(raw)),
            )
            self.conn.commit()
            return rev, data, changed


STATE: Optional[State] = None
SYNC: Optional[SyncStore] = None


def bkk_get_json(endpoint: str, params: dict[str, list[str]]) -> tuple[int, Any]:
    """Call FUTÁR. Never logs the URL with the key."""
    assert STATE is not None
    if not STATE.api_key:
        raise RuntimeError("missing BKK_API_KEY")
    if is_mock():
        STATE.stats.add_bkk(endpoint)
        with STATE.cache_lock:
            STATE.last_bkk[cache_key("futar", endpoint, params)] = now()
        return 200, mock_futar_json(endpoint, params)
    if STATE.backoff.active():
        raise RuntimeError("backoff")
    q: list[tuple[str, str]] = []
    for k, vals in params.items():
        if k.lower() in {"key", "token", "apikey", "api_key"}:
            continue
        for v in vals:
            q.append((k, v))
    q.append(("key", STATE.api_key))
    url = FUTAR_BASE + endpoint + "?" + urllib.parse.urlencode(q)
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    STATE.stats.add_bkk(endpoint)
    with STATE.cache_lock:
        STATE.last_bkk[cache_key("futar", endpoint, params)] = now()
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
            http = getattr(resp, "status", 200)
    except urllib.error.HTTPError as e:
        raw = e.read() or b""
        http = e.code
        try:
            body = json.loads(raw)
        except Exception:
            body = {"status": "HTTP_ERROR", "code": http, "text": "non-json error"}
        if is_limit_exceeded(http, body):
            delay = STATE.backoff.hit("LIMIT_EXCEEDED %s %s" % (endpoint, http))
            STATE.stats.add_limit()
            log("LIMIT_EXCEEDED endpoint=%s http=%s backoff=%ss" % (endpoint, http, int(delay)))
        else:
            log("bkk_http_error endpoint=%s http=%s status=%s" % (endpoint, http, (body or {}).get("status")))
        return http, body
    except Exception as e:
        log("bkk_error endpoint=%s err=%s" % (endpoint, type(e).__name__))
        raise
    try:
        body = json.loads(raw)
    except Exception:
        raise RuntimeError("bkk_non_json endpoint=%s" % endpoint)
    if is_limit_exceeded(http, body):
        delay = STATE.backoff.hit("LIMIT_EXCEEDED %s body" % endpoint)
        STATE.stats.add_limit()
        log("LIMIT_EXCEEDED endpoint=%s http=%s status=%s backoff=%ss" % (endpoint, http, body.get("status"), int(delay)))
    else:
        if body.get("status") == "OK":
            STATE.backoff.success()
    return http, body


def bkk_get_bytes(url_base: str, name: str) -> tuple[int, bytes, str]:
    assert STATE is not None
    if not STATE.api_key:
        raise RuntimeError("missing BKK_API_KEY")
    filename = name if name.endswith(".pb") else name + ".pb"
    if is_mock():
        STATE.stats.add_bkk("gtfs-rt:" + filename)
        with STATE.cache_lock:
            STATE.last_bkk[cache_key("gtfs-rt", filename, {})] = now()
        return 200, b"", "application/octet-stream"
    if STATE.backoff.active():
        raise RuntimeError("backoff")
    url = url_base + filename + "?" + urllib.parse.urlencode({"key": STATE.api_key})
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/octet-stream"})
    ep = "gtfs-rt:" + filename
    STATE.stats.add_bkk(ep)
    with STATE.cache_lock:
        STATE.last_bkk[cache_key("gtfs-rt", filename, {})] = now()
    try:
        with urllib.request.urlopen(req, timeout=45) as resp:
            raw = resp.read()
            http = getattr(resp, "status", 200)
            ctype = resp.headers.get("Content-Type") or "application/octet-stream"
            STATE.backoff.success()
            return http, raw, ctype
    except urllib.error.HTTPError as e:
        raw = e.read() or b""
        if e.code in (400, 429) or b"LIMIT_EXCEEDED" in raw:
            delay = STATE.backoff.hit("LIMIT_EXCEEDED gtfs-rt %s" % e.code)
            STATE.stats.add_limit()
            log("LIMIT_EXCEEDED gtfs-rt http=%s backoff=%ss" % (e.code, int(delay)))
        else:
            log("bkk_gtfsrt_http endpoint=%s http=%s" % (filename, e.code))
        return e.code, raw, "application/octet-stream"


def is_limit_exceeded(http: int, body: Any) -> bool:
    if http == 429:
        return True
    if isinstance(body, dict):
        st = str(body.get("status") or "")
        tx = str(body.get("text") or "")
        if "LIMIT_EXCEEDED" in st.upper() or "limit exceeded" in tx.lower():
            return True
    return False


def respect_min_gap(ck: str) -> None:
    assert STATE is not None
    with STATE.cache_lock:
        last = STATE.last_bkk.get(ck, 0.0)
    wait = MIN_GAP_SEC - (now() - last)
    if wait > 0:
        time.sleep(wait)


def cache_get(ck: str) -> Optional[CacheEntry]:
    assert STATE is not None
    with STATE.cache_lock:
        return STATE.cache.get(ck)


def cache_put(ck: str, entry: CacheEntry) -> None:
    assert STATE is not None
    with STATE.cache_lock:
        STATE.cache[ck] = entry
        if len(STATE.cache) > 4000:
            # drop oldest half
            items = sorted(STATE.cache.items(), key=lambda kv: kv[1].fetched_at)
            for k, _ in items[: len(items) // 2]:
                STATE.cache.pop(k, None)


def inflight_join_or_begin(ck: str) -> Optional[threading.Event]:
    """Return existing Event to wait on, or None if this caller should fetch."""
    assert STATE is not None
    with STATE.inflight_lock:
        ev = STATE.inflight.get(ck)
        if ev is not None:
            return ev
        ev = threading.Event()
        STATE.inflight[ck] = ev
        return None


def inflight_finish(ck: str, result: Any) -> None:
    assert STATE is not None
    with STATE.inflight_lock:
        STATE.inflight_box[ck] = result
        ev = STATE.inflight.pop(ck, None)
    if ev is not None:
        ev.set()
    def _cleanup() -> None:
        time.sleep(1)
        with STATE.inflight_lock:
            STATE.inflight_box.pop(ck, None)
    threading.Thread(target=_cleanup, daemon=True).start()


def inflight_wait(ev: threading.Event, ck: str, timeout: float = 35.0) -> Any:
    ev.wait(timeout)
    assert STATE is not None
    with STATE.inflight_lock:
        return STATE.inflight_box.get(ck)


# ---------------- v2.88 KKMD-255: menetrend-tár (schedule-for-stop) ----------------
def next_local_midnight(t: Optional[float] = None) -> float:
    """A következő helyi éjfél (Europe/Budapest) unix időben."""
    import datetime as _dt
    from zoneinfo import ZoneInfo
    tz = ZoneInfo("Europe/Budapest")
    d = _dt.datetime.fromtimestamp(time.time() if t is None else t, tz)
    nd = d.date() + _dt.timedelta(days=1)
    return _dt.datetime(nd.year, nd.month, nd.day, tzinfo=tz).timestamp()


def sched_pick_dir() -> Optional[Path]:
    """v2.89: a menetrend-tár lemezes könyvtára. KT_SCHED_CACHE_DIR (ha meg van adva; „off” = kikapcsolva), különben DATA_DIR/sched-cache,
    VAR_DIR/sched-cache, ROOT/sched-cache – az első, amelyik létrehozható és írható. Ha egyik sem: csak memória (a szolgáltatás így is fut)."""
    env = (os.environ.get("KT_SCHED_CACHE_DIR") or "").strip()
    if env.lower() in {"off", "0", "none", "false"}:
        log("sched_cache persistence off (KT_SCHED_CACHE_DIR=off)")
        return None
    cands: list[Path] = []
    if env:
        cands.append(Path(env))
    cands += [DATA_DIR / "sched-cache", VAR_DIR / "sched-cache", ROOT / "sched-cache"]
    for c in cands:
        try:
            c.mkdir(parents=True, exist_ok=True, mode=0o700)
            try:
                os.chmod(str(c), 0o700)
            except OSError:
                pass
            probe = c / (".probe-%d" % os.getpid())
            probe.write_bytes(b"x")
            probe.unlink()
            log("sched_cache dir=%s" % c)
            return c
        except OSError:
            continue
    log("sched_cache persistence off (no writable dir)")
    return None


class SchedStore:
    """gzip-pel tárolt FUTÁR schedule-for-stop válaszok, bájtra korlátos LRU; egy elem helyi éjfélig friss.
    v2.89: ha van könyvtár, minden elem egy fájl (fejléc-sor JSON + gzip törzs; sha256-tal ellenőrzött, atomi írással: tmp + fsync + rename);
    induláskor a lejárt, sérült, részleges vagy idegen alakú fájlok kimaradnak (és törlődnek), a többi betöltődik a bájtkorlátig (a legfrissebbek)."""

    EXT = ".kts"

    def __init__(self, max_bytes: int, persist_dir: Optional[Path] = None) -> None:
        self.max_bytes = int(max_bytes)
        self.lock = threading.Lock()
        self.d: "OrderedDict[str, tuple[bytes, int, float, float, int]]" = OrderedDict()  # gz, http, fetched_at, expires_at, raw_len
        self.bytes = 0
        self.hits = 0
        self.misses = 0
        self.evicted = 0
        self.dir = persist_dir
        self.p_loaded = 0
        self.p_bad = 0
        self.p_expired = 0
        self.p_writes = 0
        self.p_werr = 0
        self.last_purge = time.time()
        if self.dir is not None:
            try:
                self._load()
            except Exception as e:  # a betöltés hibája soha nem akadályozhatja a szerver indulását
                log("sched_cache load_failed err=%s" % type(e).__name__)

    # ---- lemez ----
    def _fname(self, ck: str) -> str:
        return hashlib.sha256(ck.encode("utf-8")).hexdigest()[:40] + self.EXT

    def _write_file(self, ck: str, it: tuple[bytes, int, float, float, int]) -> None:
        if self.dir is None:
            return
        tmp = None
        try:
            gz, http, t, x, rawn = it
            hdr = (json.dumps({"v": 1, "ck": ck, "http": http, "t": t, "x": x, "raw": rawn, "n": len(gz), "h": hashlib.sha256(gz).hexdigest()},
                              separators=(",", ":")) + "\n").encode("utf-8")
            data = hdr + gz
            tmp = self.dir / (".tmp-%d-%d" % (os.getpid(), threading.get_ident()))
            fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                mv = memoryview(data)
                while mv:
                    k = os.write(fd, mv)
                    mv = mv[k:]
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(str(tmp), str(self.dir / self._fname(ck)))
            tmp = None
            with self.lock:
                self.p_writes += 1
        except Exception as e:
            with self.lock:
                self.p_werr += 1
                n = self.p_werr
            if n <= 3:
                log("sched_cache write_failed err=%s" % type(e).__name__)
            if tmp is not None:
                try:
                    os.unlink(str(tmp))
                except OSError:
                    pass

    def _remove_file(self, ck: str) -> None:
        if self.dir is None:
            return
        try:
            os.unlink(str(self.dir / self._fname(ck)))
        except OSError:
            pass

    def _read_file(self, path: Path, now: float) -> Any:
        """(ck, item) vagy „bad” / „expired”."""
        try:
            if path.stat().st_size > self.max_bytes + 8192:
                return "bad"
            data = path.read_bytes()
        except OSError:
            return "bad"
        k = data.find(b"\n", 0, 4097)
        if k < 0:
            return "bad"
        try:
            h = json.loads(data[:k].decode("utf-8"))
            ck, http, t, x, rawn, n, sh = h["ck"], h["http"], h["t"], h["x"], h["raw"], h["n"], h["h"]
            if h.get("v") != 1 or not isinstance(ck, str) or not ck.startswith("sched|" + SCHED_EP + "|") or len(ck) > 2000:
                return "bad"
            if isinstance(http, bool) or not isinstance(http, int) or http != 200:
                return "bad"
            for v in (t, x):
                if isinstance(v, bool) or not isinstance(v, (int, float)):
                    return "bad"
            for v in (rawn, n):
                if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                    return "bad"
            if not isinstance(sh, str) or path.name != self._fname(ck):
                return "bad"
        except Exception:
            return "bad"
        payload = data[k + 1:]
        if len(payload) != n or hashlib.sha256(payload).hexdigest() != sh:
            return "bad"
        if t > now + 300 or x < t or x - t > 3 * 86400:
            return "bad"
        if x <= now:
            return "expired"
        return ck, (payload, 200, float(t), float(x), int(rawn))

    def _load(self) -> None:
        assert self.dir is not None
        now = time.time()
        found = []
        for nm in os.listdir(str(self.dir)):
            p = self.dir / nm
            if nm.startswith(".tmp-") or nm.startswith(".probe-"):
                try:
                    os.unlink(str(p))
                except OSError:
                    pass
                continue
            if not nm.endswith(self.EXT):
                continue  # idegen fájlhoz nem nyúlunk
            r = self._read_file(p, now)
            if r == "bad" or r == "expired":
                if r == "bad":
                    self.p_bad += 1
                else:
                    self.p_expired += 1
                try:
                    os.unlink(str(p))
                except OSError:
                    pass
                continue
            found.append(r)
        found.sort(key=lambda r: r[1][2])  # legrégebbi elöl: a LRU-sorrend
        for ck, it in found:
            if ck in self.d:
                continue
            self.d[ck] = it
            self.bytes += len(it[0])
        while self.bytes > self.max_bytes and self.d:
            ck, o = self.d.popitem(last=False)
            self.bytes -= len(o[0])
            self.evicted += 1
            self._remove_file(ck)
        self.p_loaded = len(self.d)
        log("sched_cache loaded n=%d bytes=%d bad=%d expired=%d" % (self.p_loaded, self.bytes, self.p_bad, self.p_expired))

    # ---- tár ----
    def get(self, ck: str) -> Optional[tuple[bytes, int, float, float, int]]:
        with self.lock:
            it = self.d.get(ck)
            if it is not None:
                self.d.move_to_end(ck)
            return it

    def drop(self, ck: str) -> None:
        with self.lock:
            o = self.d.pop(ck, None)
            if o is not None:
                self.bytes -= len(o[0])
        self._remove_file(ck)

    def put(self, ck: str, http: int, body: Any) -> None:
        raw = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        gz = gzip.compress(raw, 6)
        t = time.time()
        it = (gz, int(http), t, next_local_midnight(t), len(raw))
        gone: list[str] = []
        stored = False
        with self.lock:
            old = self.d.pop(ck, None)
            if old is not None:
                self.bytes -= len(old[0])
            if len(gz) <= self.max_bytes:
                self.d[ck] = it
                self.bytes += len(gz)
                stored = True
                while self.bytes > self.max_bytes and self.d:
                    k, o = self.d.popitem(last=False)
                    self.bytes -= len(o[0])
                    self.evicted += 1
                    gone.append(k)
        if stored and ck not in gone:
            self._write_file(ck, it)
        for k in gone:
            if k != ck:
                self._remove_file(k)
        if not stored:
            self._remove_file(ck)
        if t - self.last_purge > 3600:
            self.purge_expired()

    def purge_expired(self, grace: float = 7200.0) -> int:
        """A lejárat (helyi éjfél) után grace másodperccel az elem (és a fájlja) törlődik; addig tartalék (backoff alatt) maradhat."""
        now = time.time()
        with self.lock:
            self.last_purge = now
            dead = [ck for ck, it in self.d.items() if it[3] < now - grace]
            for ck in dead:
                o = self.d.pop(ck)
                self.bytes -= len(o[0])
        for ck in dead:
            self._remove_file(ck)
        return len(dead)

    def count(self, hit: bool) -> None:
        with self.lock:
            if hit:
                self.hits += 1
            else:
                self.misses += 1

    def info(self) -> dict[str, Any]:
        with self.lock:
            return {"n": len(self.d), "bytes": self.bytes, "max_bytes": self.max_bytes, "raw_bytes": sum(x[4] for x in self.d.values()),
                    "hits": self.hits, "misses": self.misses, "evicted": self.evicted,
                    "persist": {"on": self.dir is not None, "loaded": self.p_loaded, "bad": self.p_bad, "expired": self.p_expired,
                                "writes": self.p_writes, "write_errors": self.p_werr}}


def sched_strip_live(body: Any) -> Any:
    """A schedule-for-stop válaszból az élő előrejelzés-mezők törlése (helyben)."""
    try:
        for sc in ((body.get("data") or {}).get("entry") or {}).get("schedules") or []:
            for dd in sc.get("directions") or []:
                for x in dd.get("stopTimes") or []:
                    for k in SCHED_LIVE_KEYS:
                        x.pop(k, None)
    except Exception:
        pass
    return body


def sched_fresh(it: tuple[bytes, int, float, float, int]) -> bool:
    return time.time() < it[3]


def sched_body(it: tuple[bytes, int, float, float, int]) -> Any:
    return json.loads(gzip.decompress(it[0]))


def fetch_sched_cached(params: dict[str, list[str]]) -> tuple[int, Any, str, bool]:
    """schedule-for-stop a menetrend-tárból (helyi éjfélig friss); különben FUTÁR (közös in-flight összevonással, 5 mp-es réssel, backoff-fal)."""
    assert STATE is not None
    st = STATE.sched
    ck = cache_key("sched", SCHED_EP, params)
    fk = cache_key("futar", SCHED_EP, params)
    it = st.get(ck)
    if it and sched_fresh(it):
        try:
            body0 = sched_body(it)
        except Exception:  # v2.89: sérült elem (pl. lemezről betöltött) – eldobjuk, és újra lekérjük
            st.drop(ck)
            it = None
            body0 = None
        if it is not None:
            st.count(True)
            STATE.stats.add_cache("hit")
            return it[1], body0, "hit", False
    if STATE.backoff.active() and it:
        STATE.stats.add_cache("stale")
        return it[1], sched_body(it), "stale", True
    ev = inflight_join_or_begin(ck)
    if ev is not None:
        STATE.stats.add_cache("inflight")
        boxed = inflight_wait(ev, ck)
        if boxed is not None:
            http, body, cs, stale = boxed
            return http, body, cs if cs == "miss" else "inflight", stale
        if it:
            STATE.stats.add_cache("stale")
            return it[1], sched_body(it), "stale", True
        return 503, {"status": "ERROR", "text": "in-flight timeout"}, "miss", True
    try:
        respect_min_gap(fk)
        if STATE.backoff.active():
            if it:
                STATE.stats.add_cache("stale")
                res = (it[1], sched_body(it), "stale", True)
                inflight_finish(ck, res)
                return res
            res = (503, {"status": "BACKOFF", "text": "BKK LIMIT_EXCEEDED backoff"}, "miss", True)
            inflight_finish(ck, res)
            return res
        st.count(False)
        STATE.stats.add_cache("miss")
        http, body = bkk_get_json(SCHED_EP, params)
        stale = is_limit_exceeded(http, body)
        if not stale and http == 200 and isinstance(body, dict) and body.get("status") == "OK":
            sched_strip_live(body)
            st.put(ck, http, body)
        elif it:
            res = (it[1], sched_body(it), "stale", True)
            inflight_finish(ck, res)
            return res
        inflight_finish(ck, (http, body, "miss", stale))
        return http, body, "miss", stale
    except Exception as e:
        log("fetch_sched_failed err=%s" % type(e).__name__)
        if it:
            STATE.stats.add_cache("stale")
            res = (it[1], sched_body(it), "stale", True)
            inflight_finish(ck, res)
            return res
        body = {"status": "ERROR", "text": "upstream error"}
        inflight_finish(ck, (502, body, "miss", True))
        return 502, body, "miss", True


def stopday_win_limit(d: str, h: int) -> float:
    """v2.89: a DATE nap (Europe/Budapest) h. órájának unix ideje (a kliens new Date(y, m, d, h) megfelelője)."""
    import datetime as _dt
    from zoneinfo import ZoneInfo
    return _dt.datetime(int(d[:4]), int(d[4:6]), int(d[6:8]), h, tzinfo=ZoneInfo("Europe/Budapest")).timestamp()


def stopday_compact(items: list[tuple[str, str, int, Any, str, bool, int]]) -> dict[str, Any]:
    """Több schedule-for-stop válasz egy tömör, összevont válaszba: közös route/trip referenciák, közös célállomás-szótár,
    a stopTime-ok tömbként [dep, arr, tripId, célIdx, serviceDate, canceled, stopSequence, {egyéb}]. A kliens (k288Build) visszabontja.
    v2.89: ha a pár ablakos (wh > 0), csak a DATE nap wh. óráját megelőző indulások maradnak (departureTime < limit); a menetrend nélkül maradt
    schedule-ok, a nem használt route-ok és a trips elmarad, a bejegyzés „w”: wh jelzést kap. Ablak nélkül (wh = 0) a válasz bájtra a v2.88-é."""
    hs: list[str] = []
    hsi: dict[str, int] = {}
    routes: dict[str, Any] = {}
    trips: dict[str, Any] = {}
    out: list[dict[str, Any]] = []

    def H(x: Any) -> Optional[int]:
        if x is None:
            return None
        x = str(x)
        i = hsi.get(x)
        if i is None:
            i = hsi[x] = len(hs)
            hs.append(x)
        return i

    for sid, d, http, body, cs, stale, wh in items:
        if http != 200 or not isinstance(body, dict) or body.get("status") != "OK":
            out.append({"id": sid, "d": d, "err": "%s %s" % (http, (body or {}).get("status") if isinstance(body, dict) else "?")})
            continue
        D = body.get("data") or {}
        e = D.get("entry") or {}
        refs = D.get("references") or {}
        rr = refs.get("routes") or {}
        tt = refs.get("trips") or {}
        lim = stopday_win_limit(d, wh) if wh else None
        if not wh:
            routes.update(rr)
            trips.update(tt)
        sc = []
        for s in e.get("schedules") or []:
            dirs = []
            for dd in s.get("directions") or []:
                rows = []
                for x in dd.get("stopTimes") or []:
                    if lim is not None:
                        dt = x.get("departureTime")
                        if dt is None or dt >= lim:
                            continue
                    row: list[Any] = [x.get("departureTime"), x.get("arrivalTime"), x.get("tripId"),
                                      H(x["stopHeadsign"]) if "stopHeadsign" in x else None, x.get("serviceDate"),
                                      (1 if x["canceled"] else 0) if "canceled" in x else None, x.get("stopSequence")]
                    ex = {k: v for k, v in x.items() if k not in STOPDAY_ST_KEYS and k not in STOPDAY_ST_DROP}
                    if ex:
                        row.append(ex)
                    rows.append(row)
                if lim is not None and not rows:
                    continue
                dx = {k: v for k, v in dd.items() if k not in ("directionId", "groups", "stopTimes")}
                dirs.append([dd.get("directionId"), rows] + ([dx] if dx else []))
            if lim is not None and not dirs:
                continue
            sx = {k: v for k, v in s.items() if k not in ("routeId", "alertIds", "directions")}
            sc.append([s.get("routeId"), dirs] + ([sx] if sx else []))
        E = {k: v for k, v in e.items() if k not in ("schedules", "nearbyStopIds", "alertIds")}
        if lim is None:
            o = {"id": sid, "d": d, "e": E, "r": sorted(rr), "t": sorted(tt), "sc": sc}
        else:
            used = sorted({x[0] for x in sc if x[0] in rr})
            for k in used:
                routes[k] = rr[k]
            if isinstance(E.get("routeIds"), list):
                E["routeIds"] = [x for x in E["routeIds"] if x in used]
            o = {"id": sid, "d": d, "e": E, "r": used, "t": [], "sc": sc, "w": wh}
        if stale:
            o["stale"] = True
        out.append(o)
    return {"status": "OK", "v": 1, "now": now_ms(), "hs": hs, "routes": routes, "trips": trips, "stops": out}


def fetch_futar_cached(endpoint: str, params: dict[str, list[str]]) -> tuple[int, Any, str, bool]:
    """Return (http, body, cache_status, stale). cache_status in hit/stale/miss/inflight."""
    assert STATE is not None
    if endpoint == SCHED_EP:  # v2.88 KKMD-255: menetrend-tár, helyi éjfélig
        return fetch_sched_cached(params)
    ttl = TTL_BY_ENDPOINT.get(endpoint, TTL_DEFAULT)
    ck = cache_key("futar", endpoint, params)
    ent = cache_get(ck)
    if ent and ent.fresh():
        STATE.stats.add_cache("hit")
        return ent.status, ent.payload, "hit", False
    if STATE.backoff.active() and ent:
        STATE.stats.add_cache("stale")
        return ent.status, ent.payload, "stale", True
    ev = inflight_join_or_begin(ck)
    if ev is not None:
        STATE.stats.add_cache("inflight")
        boxed = inflight_wait(ev, ck)
        if boxed is not None:
            http, body, st, stale = boxed
            return http, body, st if st == "miss" else "inflight", stale
        if ent:
            STATE.stats.add_cache("stale")
            return ent.status, ent.payload, "stale", True
        return 503, {"status": "ERROR", "text": "in-flight timeout"}, "miss", True
    try:
        if ent and not ent.fresh():
            # TTL lejárt, de 5 mp-es rés: a régi adat mehet, ha a résen belül vagyunk
            with STATE.cache_lock:
                last = STATE.last_bkk.get(ck, 0.0)
            if last and now() - last < MIN_GAP_SEC:
                STATE.stats.add_cache("hit")
                inflight_finish(ck, (ent.status, ent.payload, "hit", False))
                return ent.status, ent.payload, "hit", False
        respect_min_gap(ck)
        if STATE.backoff.active():
            if ent:
                STATE.stats.add_cache("stale")
                inflight_finish(ck, (ent.status, ent.payload, "stale", True))
                return ent.status, ent.payload, "stale", True
            inflight_finish(ck, (503, {"status": "BACKOFF", "text": "BKK LIMIT_EXCEEDED backoff"}, "miss", True))
            return 503, {"status": "BACKOFF", "text": "BKK LIMIT_EXCEEDED backoff"}, "miss", True
        STATE.stats.add_cache("miss")
        http, body = bkk_get_json(endpoint, params)
        stale = is_limit_exceeded(http, body)
        if not stale and http < 500:
            cache_put(ck, CacheEntry("json", body, "application/json", now(), ttl, http))
        elif ent and stale:
            inflight_finish(ck, (ent.status, ent.payload, "stale", True))
            return ent.status, ent.payload, "stale", True
        inflight_finish(ck, (http, body, "miss", stale))
        return http, body, "miss", stale
    except Exception as e:
        log("fetch_futar_failed endpoint=%s err=%s" % (endpoint, type(e).__name__))
        if ent:
            STATE.stats.add_cache("stale")
            inflight_finish(ck, (ent.status, ent.payload, "stale", True))
            return ent.status, ent.payload, "stale", True
        body = {"status": "ERROR", "text": "upstream error"}
        inflight_finish(ck, (502, body, "miss", True))
        return 502, body, "miss", True


def merge_refs(dst: dict[str, Any], src: Optional[dict[str, Any]]) -> None:
    if not src:
        return
    for group in ("trips", "routes", "stops", "agencies"):
        if group in src and isinstance(src[group], dict):
            dst.setdefault(group, {}).update(src[group])


def uniq_vehicles(lst: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for v in lst:
        p = norm_plate(v.get("licensePlate"))
        key = p or str(v.get("vehicleId") or "")
        if not key:
            key = "anon-%s" % id(v)
        prev = seen.get(key)
        if prev is None:
            seen[key] = v
            order.append(key)
            continue
        better = False
        if bool(v.get("tripId")) and not bool(prev.get("tripId")):
            better = True
        elif bool(v.get("tripId")) == bool(prev.get("tripId")) and (v.get("lastUpdateTime") or 0) > (prev.get("lastUpdateTime") or 0):
            better = True
        if better:
            seen[key] = v
    return [seen[k] for k in order]


VOLAN_ID_PREFIX = "volan_"
VOLAN_AGENCY_ID = "volan_volan"
NIGHT_VOLAN_EVERY_SEC = 10 * 60  # éjszakai szűretlen 20 km-es hívás, legfeljebb ennyinként
NIGHT_VOLAN_INCLUDE = "trips,routes,agencies"
# KKMD-18: az extra buszok ennyi ideig maradnak az élő flotta-tárban a legutóbbi éjszakai hívás után (2 hívásnyi idő)
VOLAN_EXTRA_TTL_SEC = 2 * NIGHT_VOLAN_EVERY_SEC
_last_night_volan = 0.0


def is_volan_vehicle(v: dict[str, Any], refs: Optional[dict[str, Any]] = None) -> bool:
    """BKK-irányítású Volán: vehicleId/routeId 'volan_' előtag, vagy a járat ügynöksége volan_volan.

    A 'MÁV Személyszállítási' ügynökségnevet nem használjuk (HÉV/vonat is az).
    Éjszaka leállított busznak gyakran nincs routeId-ja: akkor a vehicleId dönt.
    """
    vid = str(v.get("vehicleId") or "")
    if vid.lower().startswith(VOLAN_ID_PREFIX):
        return True
    rid = str(v.get("routeId") or "")
    if rid.lower().startswith(VOLAN_ID_PREFIX):
        return True
    aids: list[str] = []
    if v.get("agencyId"):
        aids.append(str(v.get("agencyId") or ""))
    routes = (refs or {}).get("routes") or {}
    r = routes.get(rid) if rid else None
    if isinstance(r, dict) and r.get("agencyId"):
        aids.append(str(r.get("agencyId") or ""))
    return any(a.lower() == VOLAN_AGENCY_ID for a in aids)


def night_volan_params() -> dict[str, list[str]]:
    return {
        "lat": [str(CENTER_LAT)],
        "lon": [str(CENTER_LON)],
        "radius": [str(FLEET_RADIUS_CITY)],
        "includeReferences": [NIGHT_VOLAN_INCLUDE],
    }


def prefix_fleet_plates() -> set[str]:
    assert STATE is not None
    snap = STATE.fleet.snapshot(include_extra=False)
    out: set[str] = set()
    for v in snap["list"] or []:
        p = norm_plate(v.get("licensePlate"))
        if p:
            out.add(p)
    return out


def maybe_fetch_night_volan(now_ms_val: Optional[int] = None, force: bool = False) -> bool:
    """23:00–03:00 (Europe/Budapest): egy szűretlen 20 km-es vehicles-for-location, max. 10 percenként.

    Csak a Volán járműveket tartja meg, az előtagos flotta rendszámaival deduplikálja,
    és a night_pos-ba írja (record_live). KKMD-18: ezek az idegen rendszámú Volán buszok
    az élő flotta-tárba (ktVolanExtra jelöléssel, VOLAN_EXTRA_TTL_SEC-ig), a fleet_history-ba
    és a plate_last-ba is bekerülnek, mint az előtagos buszok. Nem-Volán jármű sehova nem kerül.
    """
    global _last_night_volan
    assert STATE is not None
    t_ms = now_ms() if now_ms_val is None else now_ms_val
    if not ktdepot.night_of(t_ms):
        return False
    if not force and _last_night_volan and (t_ms / 1000.0 - _last_night_volan) < NIGHT_VOLAN_EVERY_SEC:
        return False
    if STATE.backoff.active():
        log("night_volan_skip backoff remaining=%ss" % int(STATE.backoff.remaining()))
        return False
    params = night_volan_params()
    ck = cache_key("futar", "vehicles-for-location.json", params)
    respect_min_gap(ck)
    try:
        http, body = bkk_get_json("vehicles-for-location.json", params)
    except Exception as e:
        log("night_volan_error err=%s" % type(e).__name__)
        return False
    # A hívás megtörtént: a 10 perces ritkítás ettől számít, sikertelen választ se ismételjük azonnal.
    _last_night_volan = t_ms / 1000.0
    if not isinstance(body, dict):
        log("night_volan_error err=invalid_body")
        return False
    if is_limit_exceeded(http, body):
        log("night_volan_error err=%s" % (body.get("status") or http))
        return False
    if http != 200 or body.get("status") not in (None, "OK"):
        log("night_volan_error err=http=%s status=%s" % (http, body.get("status")))
        return False
    cache_put(ck, CacheEntry("json", body, "application/json", now(), TTL_BY_ENDPOINT["vehicles-for-location.json"], http))
    data = body.get("data") or {}
    if data.get("limitExceeded"):
        log("night_volan note=data.limitExceeded (truncated)")
    refs = data.get("references") or {}
    lst = data.get("list") or []
    volan = [v for v in lst if is_volan_vehicle(v, refs)]
    uniq = uniq_vehicles(volan)
    have = prefix_fleet_plates()
    extra: list[dict[str, Any]] = []
    for v in uniq:
        p = norm_plate(v.get("licensePlate"))
        if not p or p in have:
            continue
        extra.append(v)
    try:
        n = ktdepot.record_live(STATE.db, STATE.db_lock, extra, t_ms, norm_plate, signal_ms)
    except Exception as e:
        log("night_volan_record_error err=%s" % type(e).__name__)
        return False
    try:
        volan_extra_store(extra, refs, t_ms)
        if FORDA_LOG is not None:
            FORDA_LOG.record_vehicles(extra, refs, t_ms)
    except Exception as e:
        log("night_volan_extra_error err=%s" % type(e).__name__)
    log("night_volan ok n=%s extra=%s recorded=%s" % (len(volan), len(extra), n))
    return True


_VOLAN_EXTRA_SET: Optional[set[str]] = None


def volan_extra_plates() -> set[str]:
    """KKMD-18: az eddig látott idegen rendszámú Volán buszok (volan_extra tábla), memóriában tartva."""
    global _VOLAN_EXTRA_SET
    assert STATE is not None
    if _VOLAN_EXTRA_SET is None:
        with STATE.db_lock:
            _VOLAN_EXTRA_SET = {r[0] for r in STATE.db.execute("SELECT plate FROM volan_extra")}
    return _VOLAN_EXTRA_SET


def volan_extra_store(extra: list[dict[str, Any]], refs: dict[str, Any], t_ms: int) -> None:
    """KKMD-18: az éjszakai hívás idegen rendszámú Volán buszai → élő flotta-tár, fleet_history, plate_last, volan_extra.
    A night_pos-t a hívó már írta (record_live), ezért a store_history itt nem írja újra."""
    assert STATE is not None
    STATE.fleet.set_extra(extra, refs, t_ms)
    if not extra:
        return
    store_history(extra, refs, depot=False, poll_ms=t_ms)
    ps = sorted({norm_plate(v.get("licensePlate")) for v in extra if norm_plate(v.get("licensePlate"))})
    with STATE.db_lock:
        STATE.db.executemany(
            "INSERT INTO volan_extra(plate, first_seen, last_seen) VALUES (?,?,?) "
            "ON CONFLICT(plate) DO UPDATE SET last_seen=MAX(volan_extra.last_seen, excluded.last_seen)",
            [(p, int(t_ms), int(t_ms)) for p in ps],
        )
        STATE.db.commit()
    volan_extra_plates().update(ps)


def fetch_fleet_once() -> bool:
    """Minimális számú kéréssel frissíti a flotta-gyorsítótárat. 4 előtag × 100 km.

    Közvetlenül a BKK-t hívja (a 10 mp-es HTTP-tárat kihagyja), de a választ
    berakja a tárba, hogy a kliens ugyanarra a prefix-kérésre ne hívjon újra.
    """
    assert STATE is not None
    if STATE.backoff.active():
        log("fleet_skip backoff remaining=%ss" % int(STATE.backoff.remaining()))
        return False
    notes: list[str] = []
    merged: list[dict[str, Any]] = []
    refs: dict[str, Any] = {"trips": {}, "routes": {}, "stops": {}}
    current_time = None
    calls = 0
    ok_any = False
    ttl = TTL_BY_ENDPOINT["vehicles-for-location.json"]
    for px in PREFIXES:
        if STATE.backoff.active():
            notes.append("%s: skipped backoff" % px)
            break
        params = {
            "lat": [str(CENTER_LAT)],
            "lon": [str(CENTER_LON)],
            "radius": [str(FLEET_RADIUS_PREFIX)],
            "query": [px],
            "includeReferences": ["trips,routes"],
        }
        ck = cache_key("futar", "vehicles-for-location.json", params)
        respect_min_gap(ck)
        try:
            http, body = bkk_get_json("vehicles-for-location.json", params)
            calls += 1
        except Exception as e:
            notes.append("%s: %s" % (px, type(e).__name__))
            if STATE.backoff.active():
                break
            continue
        if not isinstance(body, dict):
            notes.append("%s: invalid body" % px)
            continue
        if is_limit_exceeded(http, body):
            notes.append("%s: %s" % (px, body.get("status") or http))
            # utolsó jó tárat nem írjuk felül hibával
            break
        if http != 200 or body.get("status") not in (None, "OK"):
            notes.append("%s: http=%s status=%s" % (px, http, body.get("status")))
            continue
        cache_put(ck, CacheEntry("json", body, "application/json", now(), ttl, http))
        data = body.get("data") or {}
        if data.get("limitExceeded"):
            notes.append("%s: data.limitExceeded (truncated)" % px)
        lst = data.get("list") or []
        for v in lst:
            p = norm_plate(v.get("licensePlate"))
            if p and p.startswith(px):
                merged.append(v)
            elif not p:
                merged.append(v)
        merge_refs(refs, data.get("references"))
        if body.get("currentTime"):
            current_time = body.get("currentTime")
        ok_any = True
    if not ok_any:
        log("fleet_refresh failed notes=%s" % ";".join(notes)[:200])
        return False
    uniq = uniq_vehicles(merged)
    STATE.fleet.set(uniq, refs, current_time, "prefixes-100km", notes, calls)
    store_history(uniq, refs)
    if FORDA_LOG is not None:
        try:
            FORDA_LOG.record_vehicles(uniq, refs)
        except Exception as e:
            log("forda_log_fleet_error err=%s" % type(e).__name__)
    log(
        "fleet_refresh ok n=%s bkk_calls=%s notes=%s"
        % (len(uniq), calls, ";".join(notes)[:160] or "-")
    )
    return True



# =============================================================================
# v3.17 (KKMD-318): Egész napos forda <-> rendszám napló (03:00 szolgáltatási nap)
# =============================================================================
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

FORDA_TZ = ZoneInfo("Europe/Budapest")
FORDA_LOG_DIR = DATA_DIR / "forda_log"
FORDA_LOG_RETENTION_DAYS = int(os.environ.get("KT_FORDA_LOG_DAYS", "7"))
FORDA_COLLECT_SEC = int(os.environ.get("KT_FORDA_COLLECT_SEC", "120"))
FORDA_BLOCK_RE = re.compile(r"^([^_]+_(\w+?)_(\d+))_(\d+)$")
FORDA_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
FORDA_MAX_POST_ITEMS = 500
FORDA_MAX_SWAPS = 24


def forda_service_day(ts_sec: Optional[float] = None) -> str:
    """Szolgáltatási nap YYYY-MM-DD (Europe/Budapest, 03:00-kor vált)."""
    dt = datetime.fromtimestamp(time.time() if ts_sec is None else float(ts_sec), tz=FORDA_TZ)
    if dt.hour < 3:
        dt = dt - timedelta(days=1)
    return dt.strftime("%Y-%m-%d")


def parse_block_id(block_id: Optional[str]) -> Optional[tuple[str, str, str, int]]:
    """D25147_0400_2_23 -> ('D25147_0400_2', '0400', '2', 23)."""
    s = str(block_id or "").strip()
    if not s:
        return None
    m = FORDA_BLOCK_RE.match(s)
    if not m:
        return None
    return (m.group(1), m.group(2), m.group(3), int(m.group(4)))


class FordaLogStore:
    """Tartós, napi bontású JSON tár a forda <-> rendszám megfeleltetésekhez."""

    def __init__(self, directory: Path, retention_days: int = FORDA_LOG_RETENTION_DAYS) -> None:
        self.dir = Path(directory)
        self.retention_days = max(1, int(retention_days))
        self.lock = threading.Lock()
        self._days: dict[str, dict[str, Any]] = {}
        self.dir.mkdir(parents=True, exist_ok=True)
        self._prune_old_locked(forda_service_day())

    def _file_for(self, day: str) -> Path:
        return self.dir / f"{day}.json"

    def _empty_day(self, day: str) -> dict[str, Any]:
        return {"date": day, "updatedAt": 0, "byPrefix": {}, "byTrip": {}}

    def _load_day_locked(self, day: str) -> dict[str, Any]:
        if day in self._days:
            return self._days[day]
        fp = self._file_for(day)
        data = self._empty_day(day)
        if fp.exists():
            try:
                raw = json.loads(fp.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    data = {
                        "date": str(raw.get("date") or day),
                        "updatedAt": int(raw.get("updatedAt") or 0),
                        "byPrefix": raw.get("byPrefix") if isinstance(raw.get("byPrefix"), dict) else {},
                        "byTrip": raw.get("byTrip") if isinstance(raw.get("byTrip"), dict) else {},
                    }
            except Exception as e:
                log("forda_log_load_error day=%s err=%s" % (day, type(e).__name__))
        self._days[day] = data
        return data

    def _save_day_locked(self, day: str, data: dict[str, Any]) -> None:
        self.dir.mkdir(parents=True, exist_ok=True)
        fp = self._file_for(day)
        tmp = self.dir / f".{day}.json.tmp.{os.getpid()}.{threading.get_ident()}"
        payload = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, fp)
        self._prune_old_locked(day)

    def _prune_old_locked(self, ref_day: str) -> None:
        try:
            ref_dt = datetime.strptime(ref_day, "%Y-%m-%d").date()
        except Exception:
            return
        cutoff = ref_dt - timedelta(days=self.retention_days)
        for p in list(self.dir.glob("*.json")):
            stem = p.stem
            if not FORDA_DATE_RE.match(stem):
                continue
            try:
                d = datetime.strptime(stem, "%Y-%m-%d").date()
            except Exception:
                continue
            if d < cutoff:
                try:
                    p.unlink(missing_ok=True)
                except Exception:
                    pass
                self._days.pop(stem, None)

    def _upsert_one_locked(self, day_data: dict[str, Any], item: dict[str, Any], default_ms: int) -> bool:
        plate = norm_plate(item.get("plate") or item.get("licensePlate"))
        if not plate:
            return False
        block_id = str(item.get("blockId") or "").strip()
        parsed = parse_block_id(block_id) if block_id else None
        prefix = str(item.get("blockPrefix") or (parsed[0] if parsed else "")).strip()
        forda = str(item.get("forda") or (parsed[2] if parsed else "")).strip()
        seq_raw = item.get("tripSeq")
        if seq_raw is None and parsed is not None:
            trip_seq = parsed[3]
        else:
            try:
                trip_seq = int(seq_raw) if seq_raw is not None and str(seq_raw) != "" else None
            except (TypeError, ValueError):
                trip_seq = None
        trip_id = str(item.get("tripId") or "").strip()
        route = str(item.get("route") or "").strip()[:32]
        if not prefix and not trip_id:
            return False
        try:
            seen_ms = int(item.get("ts") or item.get("seenMs") or default_ms)
            if seen_ms < 1_000_000_000_000:
                seen_ms = seen_ms * 1000
        except (TypeError, ValueError):
            seen_ms = default_ms
        # Ne engedjünk extrém jövőbeli időbélyeget
        if seen_ms > default_ms + 300_000:
            seen_ms = default_ms

        changed = False
        if prefix:
            bp = day_data["byPrefix"]
            cur = bp.get(prefix)
            if not isinstance(cur, dict):
                bp[prefix] = {
                    "blockPrefix": prefix,
                    "route": route,
                    "forda": forda,
                    "plate": plate,
                    "tripId": trip_id,
                    "tripSeq": trip_seq,
                    "firstSeen": seen_ms,
                    "lastSeen": seen_ms,
                    "swaps": [{"plate": plate, "firstSeen": seen_ms, "lastSeen": seen_ms}],
                }
                changed = True
            else:
                if seen_ms < cur.get("firstSeen", seen_ms):
                    cur["firstSeen"] = seen_ms
                    changed = True
                prev_last = int(cur.get("lastSeen") or 0)
                if seen_ms > prev_last:
                    cur["lastSeen"] = seen_ms
                    changed = True
                if route and not cur.get("route"):
                    cur["route"] = route
                    changed = True
                if forda and not cur.get("forda"):
                    cur["forda"] = forda
                    changed = True
                prev_seq = cur.get("tripSeq")
                is_newer = (
                    (trip_seq is not None and (prev_seq is None or trip_seq > prev_seq))
                    or (seen_ms >= prev_last and (trip_seq is None or prev_seq is None or trip_seq >= prev_seq))
                )
                if is_newer:
                    if cur.get("plate") != plate:
                        cur["plate"] = plate
                        changed = True
                    if trip_id and cur.get("tripId") != trip_id:
                        cur["tripId"] = trip_id
                        changed = True
                    if trip_seq is not None and cur.get("tripSeq") != trip_seq:
                        cur["tripSeq"] = trip_seq
                        changed = True
                    if route and cur.get("route") != route:
                        cur["route"] = route
                        changed = True
                swaps = cur.get("swaps")
                if not isinstance(swaps, list) or not swaps:
                    cur["swaps"] = [{"plate": plate, "firstSeen": seen_ms, "lastSeen": seen_ms}]
                    changed = True
                else:
                    last_sw = swaps[-1]
                    if last_sw.get("plate") == plate:
                        if seen_ms > int(last_sw.get("lastSeen") or 0):
                            last_sw["lastSeen"] = seen_ms
                            changed = True
                        if seen_ms < int(last_sw.get("firstSeen") or seen_ms):
                            last_sw["firstSeen"] = seen_ms
                            changed = True
                    else:
                        if seen_ms >= int(last_sw.get("lastSeen") or 0) and len(swaps) < FORDA_MAX_SWAPS:
                            swaps.append({"plate": plate, "firstSeen": seen_ms, "lastSeen": seen_ms})
                            changed = True

        if trip_id:
            bt = day_data["byTrip"]
            tcur = bt.get(trip_id)
            if not isinstance(tcur, dict):
                bt[trip_id] = {
                    "tripId": trip_id,
                    "plate": plate,
                    "blockPrefix": prefix,
                    "forda": forda,
                    "tripSeq": trip_seq,
                    "route": route,
                    "firstSeen": seen_ms,
                    "lastSeen": seen_ms,
                }
                changed = True
            else:
                if seen_ms >= int(tcur.get("lastSeen") or 0):
                    if tcur.get("plate") != plate:
                        tcur["plate"] = plate
                        changed = True
                    if seen_ms > int(tcur.get("lastSeen") or 0):
                        tcur["lastSeen"] = seen_ms
                        changed = True
                if seen_ms < int(tcur.get("firstSeen") or seen_ms):
                    tcur["firstSeen"] = seen_ms
                    changed = True
                if prefix and not tcur.get("blockPrefix"):
                    tcur["blockPrefix"] = prefix
                    changed = True
                if forda and not tcur.get("forda"):
                    tcur["forda"] = forda
                    changed = True
                if trip_seq is not None and tcur.get("tripSeq") is None:
                    tcur["tripSeq"] = trip_seq
                    changed = True
                if route and not tcur.get("route"):
                    tcur["route"] = route
                    changed = True
        return changed

    def record_batch(self, items: list[dict[str, Any]], date: Optional[str] = None, ts_ms: Optional[int] = None) -> tuple[str, int, int]:
        default_ms = now_ms() if ts_ms is None else int(ts_ms)
        day = date if (date and FORDA_DATE_RE.match(date)) else forda_service_day(default_ms / 1000.0)
        if not items:
            with self.lock:
                d = self._load_day_locked(day)
                return (day, 0, int(d.get("updatedAt") or 0))
        accepted = 0
        with self.lock:
            day_data = self._load_day_locked(day)
            changed = False
            for raw in items[:FORDA_MAX_POST_ITEMS]:
                if isinstance(raw, dict) and self._upsert_one_locked(day_data, raw, default_ms):
                    accepted += 1
                    changed = True
            if changed:
                day_data["updatedAt"] = default_ms
                try:
                    self._save_day_locked(day, day_data)
                except Exception as e:
                    log("forda_log_save_error day=%s err=%s" % (day, type(e).__name__))
            return (day, accepted, int(day_data.get("updatedAt") or 0))

    def record_vehicles(self, lst: list[dict[str, Any]], refs: dict[str, Any], ts_ms: Optional[int] = None) -> int:
        if not lst:
            return 0
        trips = (refs or {}).get("trips") or {}
        items: list[dict[str, Any]] = []
        default_ms = now_ms() if ts_ms is None else int(ts_ms)
        for v in lst:
            if not isinstance(v, dict):
                continue
            plate = norm_plate(v.get("licensePlate"))
            if not plate:
                continue
            tid = str(v.get("tripId") or "").strip()
            tr = trips.get(tid) if tid else None
            blk = str((tr or {}).get("blockId") or v.get("blockId") or "").strip()
            if not blk and not tid:
                continue
            items.append({
                "blockId": blk,
                "plate": plate,
                "tripId": tid,
                "route": route_name(v, refs),
                "ts": default_ms,
            })
        if not items:
            return 0
        _, accepted, _ = self.record_batch(items, ts_ms=default_ms)
        return accepted

    def get_day(self, date: Optional[str] = None) -> dict[str, Any]:
        day = date if (date and FORDA_DATE_RE.match(date)) else forda_service_day()
        with self.lock:
            d = self._load_day_locked(day)
            return {
                "status": "OK",
                "date": d["date"],
                "updatedAt": int(d.get("updatedAt") or 0),
                "byPrefix": json.loads(json.dumps(d.get("byPrefix") or {})),
                "byTrip": json.loads(json.dumps(d.get("byTrip") or {})),
            }


FORDA_LOG: Optional[FordaLogStore] = None


def forda_collector_worker() -> None:
    """Háttérgyűjtő (120 mp): ha van BKK_API_KEY, frissen tartja a napi forda-naplót."""
    while True:
        try:
            time.sleep(max(30, FORDA_COLLECT_SEC))
            if STATE is None or FORDA_LOG is None:
                continue
            if not STATE.api_key or is_mock():
                continue
            snap = STATE.fleet.snapshot()
            lst = snap.get("list") or []
            refs = snap.get("refs") or {}
            if lst:
                FORDA_LOG.record_vehicles(lst, refs)
        except Exception as e:
            log("forda_collector_error err=%s" % type(e).__name__)

def route_name(v: dict[str, Any], refs: dict[str, Any]) -> str:
    rid = v.get("routeId")
    routes = (refs or {}).get("routes") or {}
    r = routes.get(rid) if rid else None
    if isinstance(r, dict):
        return r.get("shortName") or rid or ""
    return rid or ""


def store_history(lst: list[dict[str, Any]], refs: dict[str, Any], depot: bool = True, poll_ms: Optional[int] = None) -> None:
    assert STATE is not None
    if depot:
        try:  # KKMD-4: éjszakai helyek (23:00–03:00) a már lekért flottából – nincs külön BKK-hívás
            ktdepot.record_live(STATE.db, STATE.db_lock, lst, now_ms(), norm_plate, signal_ms)
        except Exception as e:
            log("depot_record_error err=%s" % type(e).__name__)
    ts = now_ms() if poll_ms is None else int(poll_ms)
    rows = []
    sigs: dict[str, tuple[int, int]] = {}  # v1.37: rendszám → (a busz saját jelének ideje ms, sig)
    for v in lst:
        plate = norm_plate(v.get("licensePlate"))
        if not plate:
            continue
        loc = v.get("location") or {}
        try:
            lat = float(loc.get("lat"))
            lon = float(loc.get("lon"))
        except (TypeError, ValueError):
            continue
        sigs[plate] = signal_ms(v, ts)
        rows.append(
            (
                plate,
                ts,
                lat,
                lon,
                route_name(v, refs),
                v.get("tripId") or "",
                v.get("bearing"),
                v.get("vehicleId") or "",
            )
        )
    if not rows:
        return
    try:
        with STATE.db_lock:
            # v1.37: plate_last.ts = a busz SAJÁT utolsó jele (FUTÁR lastUpdateTime; ha nincs: a gyűjtés ideje), nem a gyűjtés ideje.
            # Így a FUTÁR-ban még szereplő, de régóta jel nélküli busz is „régóta nem látott” lesz; friss jelnél (menet vagy ASP) azonnal frissül.
            # A régi (sig=0, gyűjtési idős) sor az első gyűjtéskor felülíródik akkor is, ha a valódi jel régebbi.
            STATE.db.executemany(
                "INSERT INTO plate_last(plate,ts,lat,lon,route,trip,vehicle_id,first_seen,sig) VALUES (?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(plate) DO UPDATE SET ts=excluded.ts, lat=excluded.lat, lon=excluded.lon, route=excluded.route, "
                "trip=excluded.trip, vehicle_id=excluded.vehicle_id, sig=excluded.sig "
                "WHERE excluded.ts >= plate_last.ts OR plate_last.sig = 0",
                [(r[0], sigs[r[0]][0], r[2], r[3], r[4], r[5], r[7], sigs[r[0]][0], sigs[r[0]][1]) for r in rows],
            )
            # skip if last point for plate is essentially identical
            last = {
                r[0]: r
                for r in STATE.db.execute(
                    "SELECT plate, ts, lat, lon, trip FROM fleet_history "
                    "WHERE ts=(SELECT MAX(ts) FROM fleet_history h2 WHERE h2.plate=fleet_history.plate)"
                ).fetchall()
            } if False else None
            # cheaper: per-plate last via a small query in loop would be slow;
            # use a temp map from a single query of latest ts per plate among this batch
            plates = [r[0] for r in rows]
            qmarks = ",".join("?" * len(plates))
            latest = {}
            if plates:
                cur = STATE.db.execute(
                    "SELECT plate, MAX(ts) FROM fleet_history WHERE plate IN (%s) GROUP BY plate" % qmarks,
                    plates,
                )
                mx = dict(cur.fetchall())
                if mx:
                    # fetch those rows
                    cond = " OR ".join(["(plate=? AND ts=?)"] * len(mx))
                    args: list[Any] = []
                    for p, t in mx.items():
                        args.extend([p, t])
                    for r in STATE.db.execute(
                        "SELECT plate, ts, lat, lon, trip FROM fleet_history WHERE " + cond, args
                    ):
                        latest[r[0]] = r
            to_ins = []
            for r in rows:
                prev = latest.get(r[0])
                if prev:
                    try:
                        if abs(prev[2] - r[2]) < 1e-5 and abs(prev[3] - r[3]) < 1e-5 and (prev[4] or "") == (r[5] or ""):
                            continue
                    except Exception:
                        pass
                to_ins.append(r)
            if to_ins:
                STATE.db.executemany(
                    "INSERT OR IGNORE INTO fleet_history(plate,ts,lat,lon,route,trip,heading,vehicle_id) "
                    "VALUES (?,?,?,?,?,?,?,?)",
                    to_ins,
                )
                STATE.db.commit()
    except Exception as e:
        log("history_write_error err=%s" % type(e).__name__)


def prune_history() -> None:
    assert STATE is not None
    cutoff = now_ms() - HISTORY_DAYS * 24 * 3600 * 1000
    try:
        with STATE.db_lock:
            cur = STATE.db.execute("DELETE FROM fleet_history WHERE ts < ?", (cutoff,))
            STATE.db.commit()
            if cur.rowcount:
                log("history_prune deleted=%s" % cur.rowcount)
    except Exception as e:
        log("history_prune_error err=%s" % type(e).__name__)


def signal_ms(v: dict[str, Any], poll_ms: int) -> tuple[int, int]:
    """v1.37: a busz saját utolsó jelének ideje (ms) a FUTÁR lastUpdateTime-ból (mp vagy ms), legfeljebb a gyűjtés ideje.
    Ha hiányzik / hibás: a gyűjtés ideje. Visszatér: (ts_ms, sig) – sig=1, ha a busz saját jeléből jön."""
    try:
        lu = float(v.get("lastUpdateTime") or 0)
    except (TypeError, ValueError):
        lu = 0
    if lu <= 0:
        return poll_ms, 0
    ms = int(lu if lu > 1e11 else lu * 1000)
    return min(ms, poll_ms), 1


def live_fresh_plates(max_age_s: int = OFFLINE_MINAGE_DEFAULT) -> set[str]:
    """v1.37: a FUTÁR-ban most szereplő rendszámok, amelyek saját jele max_age_s-nél frissebb (menetben vagy ASP)."""
    assert STATE is not None
    snap = STATE.fleet.snapshot()
    t = now_ms()
    out: set[str] = set()
    for v in snap["list"] or []:
        p = norm_plate(v.get("licensePlate"))
        if not p:
            continue
        ts, _sig = signal_ms(v, t)
        if t - ts < max_age_s * 1000:
            out.add(p)
    return out


def nearest_depot(lat: Optional[float], lon: Optional[float], rmax: float = OFFLINE_DEPOT_R) -> tuple[Optional[str], Optional[int]]:
    if lat is None or lon is None:
        return None, None
    best, bd = None, None
    for n, dlat, dlon in DEPOTS:
        d = haversine_m(lat, lon, dlat, dlon)
        if d <= rmax and (bd is None or d < bd):
            best, bd = n, d
    return best, (int(round(bd)) if bd is not None else None)


def live_plates() -> set[str]:
    assert STATE is not None
    snap = STATE.fleet.snapshot()
    out: set[str] = set()
    for v in snap["list"] or []:
        p = norm_plate(v.get("licensePlate"))
        if p:
            out.add(p)
    return out


def _pl_row(r: Any, t_now: int, lat0: Optional[float] = None, lon0: Optional[float] = None) -> dict[str, Any]:
    dep, dd = nearest_depot(r[2], r[3])
    o = {
        "plate": r[0],
        "ts": r[1],
        "lat": r[2],
        "lon": r[3],
        "route": r[4] or "",
        "trip": r[5] or "",
        "vehicleId": r[6] or "",
        "firstSeen": r[7],
        "ageSec": max(0, int((t_now - r[1]) / 1000)),
        "depot": dep,
        "depotDist": dd,
    }
    if r[0] in volan_extra_plates():
        o["volanExtra"] = True  # KKMD-18: idegen rendszámú Volán busz (nem előtagos)
    if lat0 is not None and lon0 is not None and r[2] is not None and r[3] is not None:
        o["dist"] = int(round(haversine_m(lat0, lon0, r[2], r[3])))
    return o


def lastknown_query(lat: float, lon: float, r: float, maxage: Optional[int] = None, limit: int = 300) -> list[dict[str, Any]]:
    """Rendszámonként a legutolsó hely (plate_last) a körön belül; az élő flottában lévő rendszámok nélkül.
    Bounding-box előszűrés indexen (lat, lon), utána pontos távolság."""
    assert STATE is not None
    r = max(10.0, min(float(r), float(LASTKNOWN_R_MAX)))
    dlat = r / 111320.0
    dlon = r / (111320.0 * max(0.2, math.cos(math.radians(lat))))
    t_now = now_ms()
    args: list[Any] = [lat - dlat, lat + dlat, lon - dlon, lon + dlon]
    cond = ""
    if maxage:
        cond = " AND ts >= ?"
        args.append(t_now - int(maxage) * 1000)
    with STATE.db_lock:
        rows = STATE.db.execute(
            "SELECT plate, ts, lat, lon, route, trip, vehicle_id, first_seen FROM plate_last "
            "WHERE lat BETWEEN ? AND ? AND lon BETWEEN ? AND ?" + cond,
            args,
        ).fetchall()
    live = live_plates()
    out = [_pl_row(x, t_now, lat, lon) for x in rows if x[0] not in live]
    out = [o for o in out if o.get("dist", 1e9) <= r]
    out.sort(key=lambda o: o["dist"])
    return out[: max(1, min(int(limit), 2000))]


def lastknown_plate(plate: str) -> Optional[dict[str, Any]]:
    assert STATE is not None
    p = norm_plate(plate)
    with STATE.db_lock:
        r = STATE.db.execute(
            "SELECT plate, ts, lat, lon, route, trip, vehicle_id, first_seen FROM plate_last WHERE plate=?", (p,)
        ).fetchone()
    if not r:
        return None
    o = _pl_row(r, now_ms())
    o["live"] = p in live_plates()
    return o


def offline_query(minage: int = OFFLINE_MINAGE_DEFAULT) -> list[dict[str, Any]]:
    assert STATE is not None
    t_now = now_ms()
    with STATE.db_lock:
        rows = STATE.db.execute(
            "SELECT plate, ts, lat, lon, route, trip, vehicle_id, first_seen FROM plate_last WHERE ts <= ? ORDER BY ts ASC",
            (t_now - max(0, int(minage)) * 1000,),
        ).fetchall()
    # v1.37: csak a FUTÁR-ban friss (minage-nél újabb) saját jellel szereplő busz marad ki; a listában lévő, de régóta jel nélküli nem
    live = live_fresh_plates(max(1, int(minage)))
    return [_pl_row(x, t_now) for x in rows if x[0] not in live]


def history_query(plate: str, t_from: Optional[int], t_to: Optional[int], limit: int = 5000) -> list[dict[str, Any]]:
    assert STATE is not None
    p = norm_plate(plate)
    t_from = t_from or (now_ms() - 24 * 3600 * 1000)
    t_to = t_to or now_ms()
    limit = max(1, min(int(limit), 20000))
    with STATE.db_lock:
        rows = STATE.db.execute(
            "SELECT plate, ts, lat, lon, route, trip, heading, vehicle_id "
            "FROM fleet_history WHERE plate=? AND ts>=? AND ts<=? ORDER BY ts ASC LIMIT ?",
            (p, t_from, t_to, limit),
        ).fetchall()
    return [
        {
            "plate": r[0],
            "ts": r[1],
            "lat": r[2],
            "lon": r[3],
            "route": r[4],
            "trip": r[5],
            "heading": r[6],
            "vehicleId": r[7],
        }
        for r in rows
    ]


def vehicle_in_radius(v: dict[str, Any], lat: float, lon: float, radius: float) -> bool:
    loc = v.get("location") or {}
    try:
        return haversine_m(float(loc["lat"]), float(loc["lon"]), lat, lon) <= radius
    except Exception:
        return False


def filter_refs_for(lst: list[dict[str, Any]], refs: dict[str, Any], include: str) -> dict[str, Any]:
    inc = {x.strip() for x in (include or "").split(",") if x.strip() and x.strip() != "false"}
    if not inc or inc == {"true"}:
        inc = {"trips", "routes", "stops"}
    out: dict[str, Any] = {}
    trip_ids = {v.get("tripId") for v in lst if v.get("tripId")}
    route_ids = {v.get("routeId") for v in lst if v.get("routeId")}
    stop_ids = {v.get("stopId") for v in lst if v.get("stopId")}
    if "trips" in inc:
        src = refs.get("trips") or {}
        out["trips"] = {k: src[k] for k in trip_ids if k in src}
    if "routes" in inc:
        src = refs.get("routes") or {}
        out["routes"] = {k: src[k] for k in route_ids if k in src}
    if "stops" in inc:
        src = refs.get("stops") or {}
        out["stops"] = {k: src[k] for k in stop_ids if k in src}
    return out


def serve_from_fleet(params: dict[str, list[str]]) -> Optional[tuple[dict[str, Any], bool, float]]:
    assert STATE is not None
    snap = STATE.fleet.snapshot()
    if not snap["ok"] or not snap["fetched_at"]:
        return None
    age = snap["age"] or 0.0
    stale = age > max(POLL_ACTIVE_SEC * 2, 20) or STATE.backoff.active()
    lst: list[dict[str, Any]] = list(snap["list"])
    query = first(params, "query")
    lat_s, lon_s, rad_s = first(params, "lat"), first(params, "lon"), first(params, "radius")
    has_circle = lat_s is not None and lon_s is not None and rad_s is not None

    if not query:
        # Szűretlen körzet: a prefix-tár csak Volán, a kliens az összes
        # járművet várhatja — ne szolgáljuk ki innen.
        return None

    qn = norm_plate(query)
    if qn in PREFIXES:
        lst = [v for v in lst if norm_plate(v.get("licensePlate")).startswith(qn)]
    else:
        hit = [v for v in lst if norm_plate(v.get("licensePlate")) == qn]
        if not hit:
            return None
        lst = hit

    if has_circle:
        try:
            lat, lon, rad = float(lat_s), float(lon_s), float(rad_s)
            lst = [v for v in lst if vehicle_in_radius(v, lat, lon, rad)]
        except ValueError:
            pass

    inc = first(params, "includeReferences") or "false"
    refs = filter_refs_for(lst, snap["refs"], inc) if inc and inc != "false" else {}
    body = {
        "currentTime": snap["current_time"] or now_ms(),
        "version": 3,
        "status": "OK",
        "code": 200,
        "text": "OK",
        "data": {"limitExceeded": False, "list": lst, "references": refs},
        "ktMeta": {
            "stale": bool(stale),
            "ageSec": int(age),
            "source": "fleet-cache",
            "fetchedAt": int(snap["fetched_at"] * 1000),
            "mode": snap["mode"],
        },
    }
    return body, stale, age


def attach_meta(body: Any, stale: bool, source: str, age: Optional[float] = None) -> Any:
    if not isinstance(body, dict):
        return body
    meta = dict(body.get("ktMeta") or {})
    meta.update({"stale": bool(stale), "source": source})
    if age is not None:
        meta["ageSec"] = int(age)
    body = dict(body)
    body["ktMeta"] = meta
    return body


def scheduler() -> None:
    assert STATE is not None
    last_prune = 0.0
    # első kör azonnal, de ha backoff, vár
    while not STATE.stop.is_set():
        t0 = now()
        try:
            try:  # KKMD-4: éjszakai OFF-pillanatkép + 03:15-ös klaszterezés (naponta egyszer)
                ktdepot.tick(STATE.db, STATE.db_lock, now_ms(), log)
            except Exception as e:
                log("depot_tick_error err=%s" % type(e).__name__)
            if now() - last_prune > 3600:
                prune_history()
                try:
                    ktdepot.prune(STATE.db, STATE.db_lock, now_ms())
                except Exception:
                    pass
                last_prune = now()
            interval = STATE.desired_poll()
            STATE.poll_interval = interval
            if STATE.backoff.active():
                rem = STATE.backoff.remaining()
                log("scheduler backoff sleep=%ss poll=%s" % (int(rem), interval))
                STATE.stop.wait(min(interval, max(1.0, rem)))
                continue
            fetch_fleet_once()
            maybe_fetch_night_volan()
        except Exception:
            log("scheduler_error " + redact(traceback.format_exc().splitlines()[-1] if traceback.format_exc() else "err"))
        elapsed = now() - t0
        interval = STATE.desired_poll()
        STATE.poll_interval = interval
        STATE.stop.wait(max(0.2, interval - elapsed))


def stats_logger() -> None:
    assert STATE is not None
    # igazítás a perc határához
    while not STATE.stop.is_set():
        sl = 60 - (time.time() % 60)
        if STATE.stop.wait(sl):
            break
        rec = STATE.stats.snapshot_and_reset()
        snap = STATE.fleet.snapshot()
        rec["fleet_n"] = len(snap["list"]) if snap["ok"] else 0
        rec["fleet_age_sec"] = int(snap["age"] or -1) if snap["ok"] else None
        rec["poll_interval_sec"] = STATE.poll_interval
        rec["backoff"] = STATE.backoff.info()
        rec["last_client_age_sec"] = None if STATE.last_client_age() > 1e8 else int(STATE.last_client_age())
        line = json.dumps(rec, ensure_ascii=False, separators=(",", ":"))
        log(
            "stats bkk/min=%s client/min=%s hit_ratio=%s unique=%s limit=%s fleet_n=%s poll=%s"
            % (
                rec["bkk_per_min"],
                rec["client_per_min"],
                rec["cache_hit_ratio"],
                rec["unique_clients_60s"],
                rec["limit_exceeded"],
                rec["fleet_n"],
                rec["poll_interval_sec"],
            )
        )
        try:
            day = time.strftime("%Y-%m-%d")
            with open(LOG_DIR / ("stats-%s.jsonl" % day), "a", encoding="utf-8") as f:
                f.write(line + "\n")
        except Exception as e:
            log("stats_write_error err=%s" % type(e).__name__)


# ---------------------------------------------------------------------------
# srv-volan1: országos Volánbusz statikus GTFS (KTI, nyilvános) + MÁVINFORM RSS
# Kulcs nélküli, nyilvános források; a BKK-kulcshoz nem nyúl. Csak stdlib.
# ---------------------------------------------------------------------------
VOLAN_DIR = DATA_DIR / "volan"
VOLAN_GTFS_URL = (os.environ.get("KT_VOLAN_GTFS_URL") or "https://gtfs.kti.hu/public-gtfs/volanbusz_gtfs.zip").strip()
MAVINFORM_URL = (os.environ.get("KT_MAVINFORM_URL") or "https://www.mavcsoport.hu/mavinform/rss.xml").strip()
VOLAN_GTFS_ZIP = VOLAN_DIR / "volanbusz_gtfs.zip"
VOLAN_GTFS_META = VOLAN_DIR / "gtfs_meta.json"
VOLAN_GTFS_DB = VOLAN_DIR / "gtfs_index.sqlite"
VOLAN_ROUTES_GZ = VOLAN_DIR / "routes.json.gz"
VOLAN_STOPS_GZ = VOLAN_DIR / "stops.json.gz"
MAVINFORM_STORE = VOLAN_DIR / "mavinform.json"
VOLAN_GTFS_AT = os.environ.get("KT_VOLAN_GTFS_AT", "03:30")         # Budapest idő, napi letöltés
VOLAN_GTFS_MAX_AGE = 24 * 3600                                       # induláskor: ha nincs / ennél régebbi
VOLAN_GTFS_MAX_BYTES = int(os.environ.get("KT_VOLAN_GTFS_MAX_BYTES", str(400 * 1024 * 1024)))
VOLAN_MIN_FREE_BYTES = int(os.environ.get("KT_VOLAN_MIN_FREE", str(350 * 1024 * 1024)))
MAVINFORM_EVERY = int(os.environ.get("KT_MAVINFORM_EVERY", "300"))
MAVINFORM_MAX_ITEMS = 500
MAVINFORM_MAX_DAYS = 30
MAVINFORM_MAX_BYTES = 2 * 1024 * 1024
VOLAN_UA = "kt-server/0.2 (KT app, VOLAN Agglo tartalek-szolgalat; +https://cs2z.github.io/kt-app/)"
MAVINFORM_CATS: list[tuple[str, str]] = [   # ékezet- és kisbetű-független regexek (fold() után)
    ("potlas", r"potlobusz|vonatpotl|\bpotlo\b|\bpotlas|\bpotol(?:ja|jak|juk)\b"),
    ("vaganyzar", r"vaganyzar"),
    ("kimarad", r"kimarad|elmarad|nem kozlekedik|nem kozlekednek|\btorol|\btorli"),
    ("volan", r"volan"),
    ("autobusz", r"busz"),
    ("keses", r"\bkeses|\bkesik\b|\bkesnek\b|\bkesve\b|\bkeso\b"),
    ("korlatozas", r"forgalomkorlatoz|korlatoz|akadaly|elakad|tereles|lezar|baleset|muszaki hiba|fennakad|zavar|szunetel|egy vaganyon"),
    ("sztrajk", r"sztrajk|munkabeszuntet"),
    ("hev", r"\bhev\b|\bh[5-9]\b"),
    ("helyreallt", r"helyreall|\bvege a\b|vege a tereles|ujra kozlekedik|ujra kozlekednek|megszunt"),
]
_MAVINFORM_RE = [(c, re.compile(rx)) for c, rx in MAVINFORM_CATS]
_VOLAN_LOCK = threading.Lock()   # GTFS-csere / RSS-tár írás


def fold(s: Optional[str]) -> str:
    """Kis- és ékezet-független alak (keresés, kulcsszó)."""
    import unicodedata
    s = unicodedata.normalize("NFKD", (s or "").lower())
    return "".join(ch for ch in s if not unicodedata.combining(ch))


def bud_now() -> time.struct_time:
    try:
        from zoneinfo import ZoneInfo
        import datetime as _dt
        return _dt.datetime.now(ZoneInfo("Europe/Budapest")).timetuple()
    except Exception:
        return time.localtime()


def _json_write_atomic(path: Path, obj: Any) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)


def _json_read(path: Path, default: Any) -> Any:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def volan_net_enabled(what: str = "any") -> bool:
    """what: gtfs / rss / any. KTMOCK: nincs kimenő hívás, csak ha a teszt helyi forrást (KT_VOLAN_GTFS_URL / KT_MAVINFORM_URL) ad."""
    if (os.environ.get("KT_VOLAN_DISABLE") or "").strip().lower() in {"1", "true", "yes"}:
        return False
    if not is_mock():
        return True
    g = bool(os.environ.get("KT_VOLAN_GTFS_URL"))
    r = bool(os.environ.get("KT_MAVINFORM_URL"))
    return g if what == "gtfs" else r if what == "rss" else (g or r)


def gtfs_meta() -> dict[str, Any]:
    return _json_read(VOLAN_GTFS_META, {})


def _gtfs_build_index(zpath: Path, db_tmp: Path) -> dict[str, Any]:
    """Könnyű, folyamos feldolgozás: routes/stops/agency/feed_info + számlálók. stop_times / shapes nem kerül memóriába."""
    import csv
    import gzip
    import io
    import zipfile
    info: dict[str, Any] = {}
    with zipfile.ZipFile(zpath) as zf:
        names = set(zf.namelist())
        for req in ("agency.txt", "routes.txt", "stops.txt", "trips.txt"):
            if req not in names:
                raise RuntimeError("gtfs_missing_%s" % req)

        def rows(name: str):
            with zf.open(name) as raw:
                yield from csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))

        agencies = {r.get("agency_id") or "": (r.get("agency_name") or "").strip() for r in rows("agency.txt")}
        fi: dict[str, str] = {}
        if "feed_info.txt" in names:
            for r in rows("feed_info.txt"):
                fi = {k: (v or "") for k, v in r.items() if k}
                break
        trips_by_route: dict[str, int] = defaultdict(int)
        n_trips = 0
        for r in rows("trips.txt"):
            trips_by_route[r.get("route_id") or ""] += 1
            n_trips += 1
        n_st = None
        if "stop_times.txt" in names:
            n_st = -1  # fejléc
            with zf.open("stop_times.txt") as raw:
                while True:
                    b = raw.read(1 << 20)
                    if not b:
                        break
                    n_st += b.count(b"\n")
        if db_tmp.exists():
            db_tmp.unlink()
        conn = sqlite3.connect(db_tmp)
        try:
            conn.execute("PRAGMA journal_mode=OFF")
            conn.execute("PRAGMA synchronous=OFF")
            conn.execute("CREATE TABLE agency(id TEXT PRIMARY KEY, name TEXT)")
            conn.execute("CREATE TABLE routes(id TEXT PRIMARY KEY, short TEXT, long TEXT, type INTEGER, agency TEXT, network TEXT, color TEXT, ntrips INTEGER, fold TEXT)")
            conn.execute("CREATE TABLE stops(id TEXT PRIMARY KEY, name TEXT, lat REAL, lon REAL, loc INTEGER, parent TEXT, platform TEXT, fold TEXT)")
            conn.executemany("INSERT INTO agency VALUES(?,?)", list(agencies.items()))
            rgz = gzip.open(str(VOLAN_ROUTES_GZ) + ".tmp", "wt", encoding="utf-8")
            rgz.write('{"fields":["id","short","long","type","agency","network","ntrips"],"rows":[')
            batch: list[tuple] = []
            n_routes = 0
            for r in rows("routes.txt"):
                rid = r.get("route_id") or ""
                if not rid:
                    continue
                try:
                    rt = int(r.get("route_type") or 3)
                except ValueError:
                    rt = 3
                short = (r.get("route_short_name") or "").strip()
                long_ = (r.get("route_long_name") or "").strip()
                ag = r.get("agency_id") or ""
                net = (r.get("route_network") or "").strip()
                nt = trips_by_route.get(rid, 0)
                batch.append((rid, short, long_, rt, ag, net, (r.get("route_color") or ""), nt, fold(short + " " + long_)))
                rgz.write(("," if n_routes else "") + json.dumps([rid, short, long_, rt, ag, net, nt], ensure_ascii=False, separators=(",", ":")))
                n_routes += 1
            conn.executemany("INSERT OR REPLACE INTO routes VALUES(?,?,?,?,?,?,?,?,?)", batch)
            rgz.write('],"agency":' + json.dumps(agencies, ensure_ascii=False, separators=(",", ":")) + "}")
            rgz.close()
            del batch
            sgz = gzip.open(str(VOLAN_STOPS_GZ) + ".tmp", "wt", encoding="utf-8")
            sgz.write('{"fields":["id","name","lat","lon","loc","parent"],"rows":[')
            n_stops = 0
            sb: list[tuple] = []
            for r in rows("stops.txt"):
                sid = r.get("stop_id") or ""
                if not sid:
                    continue
                try:
                    lat = round(float(r.get("stop_lat") or "nan"), 6)
                    lon = round(float(r.get("stop_lon") or "nan"), 6)
                except ValueError:
                    continue
                if not (math.isfinite(lat) and math.isfinite(lon)):
                    continue
                try:
                    loc = int(r.get("location_type") or 0)
                except ValueError:
                    loc = 0
                name = (r.get("stop_name") or "").strip()
                par = r.get("parent_station") or ""
                sb.append((sid, name, lat, lon, loc, par, r.get("platform_code") or "", fold(name)))
                sgz.write(("," if n_stops else "") + json.dumps([sid, name, lat, lon, loc, par], ensure_ascii=False, separators=(",", ":")))
                n_stops += 1
                if len(sb) >= 5000:
                    conn.executemany("INSERT OR REPLACE INTO stops VALUES(?,?,?,?,?,?,?,?)", sb)
                    sb = []
            if sb:
                conn.executemany("INSERT OR REPLACE INTO stops VALUES(?,?,?,?,?,?,?,?)", sb)
            sgz.write("]}")
            sgz.close()
            conn.execute("CREATE INDEX idx_stops_lat ON stops(lat, lon)")
            conn.commit()
            tt = _gtfs_build_tt(zf, rows, names, conn) if "stop_times.txt" in names else {}
            conn.commit()
        finally:
            conn.close()
    info.update(
        {
            "feed_info": fi,
            "valid_from": fi.get("feed_start_date") or None,
            "valid_to": fi.get("feed_end_date") or None,
            "feed_version": fi.get("feed_version") or None,
            "counts": {"agency": len(agencies), "routes": n_routes, "stops": n_stops, "trips": n_trips, "stop_times": n_st},
            "timetable": tt,
            "agencies": [{"id": k, "name": v} for k, v in sorted(agencies.items())],
            "files": sorted(names),
        }
    )
    return info


# ===== srv-volan3 (KKMD-34): országos Volán végállomások + vonali megállók + végállomási indulások =====
# Csak a helyközi (route_network != local) járatok; végállomás = egy menet első vagy utolsó megállójának állomása (parent_station).
# A végállomás indulásai: minden menet, amely ott (nem utolsó megállóként, felszállással) indul – az átmenők is, mint a BKK-ablakban.
VOLAN_TT_LOCAL = (os.environ.get("KT_VOLAN_TT_LOCAL") or "").strip().lower() in {"1", "true", "yes"}


def _volan_tt_ready() -> bool:
    if not VOLAN_GTFS_DB.exists():
        return False
    try:
        c = sqlite3.connect("file:%s?mode=ro" % urllib.parse.quote(str(VOLAN_GTFS_DB)), uri=True, timeout=5)
        try:
            return _volan_has_v4(c)
        finally:
            c.close()
    except Exception:
        return False


def _volan_has_v4(c: sqlite3.Connection) -> bool:
    """srv-volan4: menet-megállók (vtst) + útvonalak (vshape) + kocsiállás (vdep.plat) is kell."""
    n = c.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('vstop','vtst','vshape')").fetchone()[0]
    return n == 3


# ---- srv-volan4: Google-polyline kódolás (1e-5 fok) + Douglas–Peucker egyszerűsítés (méterben) ----
VOLAN_SHAPE_TOL_M = float(os.environ.get("KT_VOLAN_SHAPE_TOL_M") or "10")


def _poly_enc(pts: list) -> str:
    out = []
    pa = pb = 0
    for a, b in pts:
        ia, ib = int(round(a * 1e5)), int(round(b * 1e5))
        for v in (ia - pa, ib - pb):
            v = ~(v << 1) if v < 0 else (v << 1)
            while v >= 0x20:
                out.append(chr((0x20 | (v & 0x1f)) + 63))
                v >>= 5
            out.append(chr(v + 63))
        pa, pb = ia, ib
    return "".join(out)


def _poly_dec(s: str) -> list:
    pts = []
    i = a = b = 0
    n = len(s)
    while i < n:
        vals = []
        for _ in range(2):
            sh = r = 0
            while True:
                c = ord(s[i]) - 63
                i += 1
                r |= (c & 0x1f) << sh
                sh += 5
                if c < 0x20:
                    break
            vals.append(~(r >> 1) if r & 1 else (r >> 1))
        a += vals[0]
        b += vals[1]
        pts.append([a / 1e5, b / 1e5])
    return pts


def _dp_simplify(pts: list, tol: float) -> list:
    n = len(pts)
    if n < 3 or tol <= 0:
        return pts
    kx = 111320.0 * math.cos(math.radians(pts[0][0]))
    ky = 110540.0
    xy = [(q[1] * kx, q[0] * ky) for q in pts]
    keep = [False] * n
    keep[0] = keep[-1] = True
    st = [(0, n - 1)]
    t2 = tol * tol
    while st:
        a, b = st.pop()
        if b <= a + 1:
            continue
        ax, ay = xy[a]
        bx, by = xy[b]
        dx, dy = bx - ax, by - ay
        ll = dx * dx + dy * dy
        mi, md = -1, t2
        for i in range(a + 1, b):
            px, py = xy[i]
            if ll == 0:
                d = (px - ax) ** 2 + (py - ay) ** 2
            else:
                t = ((px - ax) * dx + (py - ay) * dy) / ll
                t = 0.0 if t < 0 else (1.0 if t > 1 else t)
                qx, qy = ax + t * dx - px, ay + t * dy - py
                d = qx * qx + qy * qy
            if d > md:
                md, mi = d, i
        if mi >= 0:
            keep[mi] = True
            st.append((a, mi))
            st.append((mi, b))
    return [q for q, k in zip(pts, keep) if k]


def _gtfs_secs(t: str) -> Optional[int]:
    try:
        h, m, x = (t or "").strip().split(":")
        return int(h) * 3600 + int(m) * 60 + int(x)
    except ValueError:
        return None


def _gtfs_build_tt(zf: Any, rows: Any, names: set, conn: sqlite3.Connection) -> dict[str, Any]:
    """Két folyamos menet a stop_times-on (memóriában csak menetenként 4 érték + a megállók szülő-állomása)."""
    par: dict[str, str] = {}
    plat: dict[str, str] = {}
    for sid, pa, pc in conn.execute("SELECT id, parent, platform FROM stops"):
        par[sid] = pa or sid
        if pc:
            plat[sid] = pc
    rinfo: dict[str, tuple] = {}
    for rid, short, net in conn.execute("SELECT id, short, network FROM routes"):
        if VOLAN_TT_LOCAL or (net or "") != "local":
            rinfo[rid] = (short or "")
    trips: dict[str, list] = {}
    for r in rows("trips.txt"):
        rid = r.get("route_id") or ""
        if rid in rinfo:
            trips[r.get("trip_id") or ""] = [rid, r.get("service_id") or "", (r.get("trip_headsign") or "").strip(), (r.get("shape_id") or "").strip()]
    ends: dict[str, list] = {}
    served: set = set()
    for r in rows("stop_times.txt"):
        tid = r.get("trip_id") or ""
        if tid not in trips:
            continue
        try:
            sq = int(r.get("stop_sequence") or 0)
        except ValueError:
            continue
        st = r.get("stop_id") or ""
        pst = par.get(st, st)
        served.add(pst)
        e = ends.get(tid)
        if e is None:
            ends[tid] = [sq, pst, sq, pst]
        else:
            if sq < e[0]:
                e[0], e[1] = sq, pst
            if sq > e[2]:
                e[2], e[3] = sq, pst
    terms: set = set()
    for e in ends.values():
        terms.add(e[1]); terms.add(e[3])
    conn.execute("CREATE TABLE vtrip(ix INTEGER PRIMARY KEY, id TEXT, route TEXT, short TEXT, service TEXT, hs TEXT, dest TEXT, shape TEXT)")
    names_by: dict[str, str] = dict(conn.execute("SELECT id, name FROM stops"))
    tix: dict[str, int] = {}
    tb = []
    shapes_used: set = set()
    for i, (tid, (rid, svc, hs, shp)) in enumerate(trips.items()):
        if tid not in ends:
            continue
        tix[tid] = i
        if shp:
            shapes_used.add(shp)
        tb.append((i, tid, rid, rinfo[rid], svc, hs, names_by.get(ends[tid][3], ""), shp))
    conn.executemany("INSERT INTO vtrip VALUES(?,?,?,?,?,?,?,?)", tb)
    conn.execute("CREATE INDEX idx_vtrip_id ON vtrip(id)")
    del tb
    conn.execute("CREATE TABLE vdep(term TEXT, dep INTEGER, trip INTEGER, plat TEXT)")
    # srv-volan4: menetenként a teljes megállósor (zlib: "sorszám|stop_id|érk|ind|fel|le" sorok, stop_sequence szerint)
    conn.execute("CREATE TABLE vtst(ix INTEGER PRIMARY KEY, z BLOB)")
    import zlib
    tsb: list = []
    cur_ix = None
    cur_rows: list = []
    done_ix: set = set()
    extra: dict[int, list] = {}
    n_tst = 0

    def _tst_flush() -> None:
        nonlocal n_tst
        if cur_ix is None or not cur_rows:
            return
        if cur_ix in done_ix:            # nem folytonos stop_times: utólag összefésüljük
            extra.setdefault(cur_ix, []).extend(cur_rows)
            return
        done_ix.add(cur_ix)
        cur_rows.sort(key=lambda x: x[0])
        tsb.append((cur_ix, zlib.compress("\n".join(x[1] for x in cur_rows).encode("utf-8"), 6)))
        n_tst += 1
        if len(tsb) >= 2000:
            conn.executemany("INSERT INTO vtst VALUES(?,?)", tsb)
            tsb.clear()

    db: list = []
    nd: dict[str, int] = defaultdict(int)
    for r in rows("stop_times.txt"):
        tid = r.get("trip_id") or ""
        ix = tix.get(tid)
        if ix is None:
            continue
        st = r.get("stop_id") or ""
        pst = par.get(st, st)
        if ix != cur_ix:
            _tst_flush()
            cur_ix, cur_rows = ix, []
        try:
            sq0 = int(r.get("stop_sequence") or 0)
        except ValueError:
            sq0 = None
        if sq0 is not None:
            a0 = _gtfs_secs(r.get("arrival_time") or "")
            d0 = _gtfs_secs(r.get("departure_time") or "")
            cur_rows.append((sq0, "%s|%s|%s|%s|%s|%s" % (sq0, st, "" if a0 is None else a0, "" if d0 is None else d0,
                                                     (r.get("pickup_type") or "").strip(), (r.get("drop_off_type") or "").strip())))
        if pst not in terms or (r.get("pickup_type") or "").strip() == "1":
            continue
        try:
            sq = int(r.get("stop_sequence") or 0)
        except ValueError:
            continue
        if sq == ends[tid][2]:
            continue
        d = _gtfs_secs(r.get("departure_time") or r.get("arrival_time") or "")
        if d is None:
            continue
        db.append((pst, d, ix, plat.get(st, ""))); nd[pst] += 1
        if len(db) >= 20000:
            conn.executemany("INSERT INTO vdep VALUES(?,?,?,?)", db); db = []
    _tst_flush()
    if tsb:
        conn.executemany("INSERT INTO vtst VALUES(?,?)", tsb)
        tsb.clear()
    for ix, more in extra.items():   # nem folytonos stop_times: a teljes sor újrarendezése sorszám szerint
        old = conn.execute("SELECT z FROM vtst WHERE ix = ?", (ix,)).fetchone()
        allr = [(int(x.split("|", 1)[0]), x) for x in (zlib.decompress(old[0]).decode("utf-8").split("\n") if old else []) if x] + more
        allr.sort(key=lambda x: x[0])
        conn.execute("INSERT OR REPLACE INTO vtst VALUES(?,?)", (ix, zlib.compress("\n".join(x[1] for x in allr).encode("utf-8"), 6)))
    del extra, done_ix, cur_rows
    if db:
        conn.executemany("INSERT INTO vdep VALUES(?,?,?,?)", db)
    conn.execute("CREATE INDEX idx_vdep ON vdep(term, dep)")
    # srv-volan4: útvonalak (csak a felhasznált shape-ek), Douglas–Peucker egyszerűsítve, polyline szövegként
    conn.execute("CREATE TABLE vshape(id TEXT PRIMARY KEY, poly TEXT)")
    n_shp = n_pts = n_pts_raw = 0
    if "shapes.txt" in names and shapes_used:
        import csv as _csv
        import io as _io
        shb: list = []
        sdone: set = set()
        with zf.open("shapes.txt") as raw:
            rd = _csv.reader(_io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
            hdr = next(rd, None) or []
            try:
                I, A, B, S = (hdr.index(k) for k in ("shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"))
            except ValueError:
                I = -1
            if I >= 0:
                cur_s, buf = None, []

                def _shp_flush() -> None:
                    nonlocal n_shp, n_pts, n_pts_raw
                    if cur_s is None or not buf or cur_s in sdone:
                        return
                    sdone.add(cur_s)
                    buf.sort()
                    pts = [(a, b) for _, a, b in buf]
                    sp = _dp_simplify(pts, VOLAN_SHAPE_TOL_M)
                    n_pts_raw += len(pts); n_pts += len(sp); n_shp += 1
                    shb.append((cur_s, _poly_enc(sp)))
                    if len(shb) >= 1000:
                        conn.executemany("INSERT OR REPLACE INTO vshape VALUES(?,?)", shb)
                        shb.clear()

                for r in rd:
                    if len(r) <= max(I, A, B, S):
                        continue
                    if r[I] != cur_s:
                        _shp_flush()
                        cur_s, buf = r[I], []
                    if cur_s in shapes_used:
                        try:
                            buf.append((int(r[S]), float(r[A]), float(r[B])))
                        except ValueError:
                            pass
                _shp_flush()
        if shb:
            conn.executemany("INSERT OR REPLACE INTO vshape VALUES(?,?)", shb)
    conn.execute("CREATE TABLE vstop(id TEXT PRIMARY KEY, name TEXT, lat REAL, lon REAL, term INTEGER, ndep INTEGER)")
    sb = []
    for sid in served:
        sb.append((sid, 1 if sid in terms else 0, nd.get(sid, 0), sid))
    conn.executemany("INSERT INTO vstop SELECT id, name, lat, lon, ?, ? FROM stops WHERE id = ?", [(a, b, c) for _, a, b, c in sb])
    conn.execute("CREATE INDEX idx_vstop_lat ON vstop(lat, lon)")
    conn.execute("CREATE TABLE vcal(service TEXT PRIMARY KEY, mask INTEGER, start TEXT, end TEXT)")
    conn.execute("CREATE TABLE vcald(service TEXT, date TEXT, exc INTEGER)")
    if "calendar.txt" in names:
        cb = []
        for r in rows("calendar.txt"):
            mask = 0
            for i, k in enumerate(("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")):
                if (r.get(k) or "0").strip() == "1":
                    mask |= 1 << i
            cb.append((r.get("service_id") or "", mask, (r.get("start_date") or "").strip(), (r.get("end_date") or "").strip()))
        conn.executemany("INSERT OR REPLACE INTO vcal VALUES(?,?,?,?)", cb)
    if "calendar_dates.txt" in names:
        cb = []
        for r in rows("calendar_dates.txt"):
            try:
                cb.append((r.get("service_id") or "", (r.get("date") or "").strip(), int(r.get("exception_type") or 0)))
            except ValueError:
                pass
            if len(cb) >= 20000:
                conn.executemany("INSERT INTO vcald VALUES(?,?,?)", cb); cb = []
        conn.executemany("INSERT INTO vcald VALUES(?,?,?)", cb)
    conn.execute("CREATE INDEX idx_vcald ON vcald(date)")
    n_t = conn.execute("SELECT COUNT(*) FROM vstop WHERE term=1").fetchone()[0]
    n_s = conn.execute("SELECT COUNT(*) FROM vstop").fetchone()[0]
    n_d = conn.execute("SELECT COUNT(*) FROM vdep").fetchone()[0]
    return {"terminals": n_t, "stops": n_s, "departures": n_d, "trips": len(tix), "local_included": VOLAN_TT_LOCAL,
            "trip_stops": n_tst, "shapes": n_shp, "shape_points": n_pts, "shape_points_raw": n_pts_raw}


def gtfs_update(force: bool = False) -> bool:
    """Napi letöltés: feltételes kérés (ETag/Last-Modified, ha van), lemezre folyamosan, ellenőrzés után atomi csere."""
    import hashlib
    import shutil
    VOLAN_DIR.mkdir(parents=True, exist_ok=True)
    old = gtfs_meta()
    try:
        free = shutil.disk_usage(VOLAN_DIR).free
        if free < VOLAN_MIN_FREE_BYTES:
            log("volan_gtfs_skip low_disk free_mb=%s" % (free // (1 << 20)))
            _gtfs_note(old, "low_disk")
            return False
    except Exception:
        pass
    part = VOLAN_DIR / "volanbusz_gtfs.zip.part"
    t0 = now()
    hdr = {"User-Agent": VOLAN_UA, "Accept": "application/zip"}
    if not force and VOLAN_GTFS_ZIP.exists():
        if old.get("etag"):
            hdr["If-None-Match"] = old["etag"]
        if old.get("last_modified"):
            hdr["If-Modified-Since"] = old["last_modified"]
    try:
        req = urllib.request.Request(VOLAN_GTFS_URL, headers=hdr)
        h = hashlib.sha256()
        size = 0
        try:
            resp = urllib.request.urlopen(req, timeout=60)
        except urllib.error.HTTPError as e:
            if e.code == 304 and (e.geturl() or VOLAN_GTFS_URL) == VOLAN_GTFS_URL:   # átirányítás utáni 304-et nem fogadunk el
                old["checked_at"] = now_ms()
                old["last_result"] = "not_modified"
                _json_write_atomic(VOLAN_GTFS_META, old)
                log("volan_gtfs not_modified")
                return True
            raise
        with resp, open(part, "wb") as f:
            etag = resp.headers.get("ETag") or ""
            lastmod = resp.headers.get("Last-Modified") or ""
            while True:
                b = resp.read(1 << 20)
                if not b:
                    break
                size += len(b)
                if size > VOLAN_GTFS_MAX_BYTES:
                    raise RuntimeError("gtfs_too_large")
                h.update(b)
                f.write(b)
        sha = h.hexdigest()
        dl_sec = round(now() - t0, 1)
        if sha == old.get("sha256") and VOLAN_GTFS_ZIP.exists() and VOLAN_GTFS_DB.exists() and _volan_tt_ready():
            part.unlink()
            old.update({"checked_at": now_ms(), "last_result": "unchanged", "etag": etag, "last_modified": lastmod})
            _json_write_atomic(VOLAN_GTFS_META, old)
            log("volan_gtfs unchanged size=%s sec=%s" % (size, dl_sec))
            return True
        db_tmp = VOLAN_DIR / "gtfs_index.sqlite.tmp"
        info = _gtfs_build_index(part, db_tmp)   # hibás zip esetén itt elszáll → a régi marad
        with _VOLAN_LOCK:
            os.replace(part, VOLAN_GTFS_ZIP)
            os.replace(db_tmp, VOLAN_GTFS_DB)
            os.replace(str(VOLAN_ROUTES_GZ) + ".tmp", VOLAN_ROUTES_GZ)
            os.replace(str(VOLAN_STOPS_GZ) + ".tmp", VOLAN_STOPS_GZ)
            meta = {
                "source": VOLAN_GTFS_URL if VOLAN_GTFS_URL.startswith("http") else "local",
                "downloaded_at": now_ms(),
                "checked_at": now_ms(),
                "last_result": "updated",
                "last_error": None,
                "size": size,
                "sha256": sha,
                "etag": etag,
                "last_modified": lastmod,
                "download_sec": dl_sec,
                "index_sec": round(now() - t0 - dl_sec, 1),
            }
            meta.update(info)
            _json_write_atomic(VOLAN_GTFS_META, meta)
        c = info["counts"]
        log("volan_gtfs updated size=%s routes=%s stops=%s trips=%s valid=%s..%s sec=%s"
            % (size, c["routes"], c["stops"], c["trips"], info.get("valid_from"), info.get("valid_to"), round(now() - t0, 1)))
        return True
    except Exception as e:
        log("volan_gtfs_error err=%s %s" % (type(e).__name__, redact(str(e))[:120]))
        _gtfs_note(old, type(e).__name__)
        return False
    finally:
        for p in (part, VOLAN_DIR / "gtfs_index.sqlite.tmp", Path(str(VOLAN_ROUTES_GZ) + ".tmp"), Path(str(VOLAN_STOPS_GZ) + ".tmp")):
            try:
                if p.exists():
                    p.unlink()
            except Exception:
                pass


def _gtfs_note(meta: dict[str, Any], err: str) -> None:
    try:
        meta = dict(meta)
        meta["checked_at"] = now_ms()
        meta["last_result"] = "error"
        meta["last_error"] = err
        _json_write_atomic(VOLAN_GTFS_META, meta)
    except Exception:
        pass


def _rss_text(el: Any, tag: str) -> str:
    x = el.find(tag)
    return (x.text or "").strip() if x is not None and x.text else ""


def mavinform_cats(text: str) -> list[str]:
    t = " " + re.sub(r"[^a-z0-9]+", " ", fold(text)) + " "
    return [c for c, rx in _MAVINFORM_RE if rx.search(t)]


def mavinform_parse(raw: bytes) -> list[dict[str, Any]]:
    import xml.etree.ElementTree as ET
    from email.utils import parsedate_to_datetime
    if b"<!ENTITY" in raw[:4096].upper():
        raise RuntimeError("rss_entity_refused")
    root = ET.fromstring(raw)
    items = []
    for it in root.iter("item"):
        title = _rss_text(it, "title")
        link = _rss_text(it, "link")
        guid = _rss_text(it, "guid") or link
        desc_raw = _rss_text(it, "description")
        desc = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", desc_raw)).strip()[:2000]
        pub = _rss_text(it, "pubDate")
        ts = None
        try:
            ts = int(parsedate_to_datetime(pub).timestamp() * 1000) if pub else None
        except Exception:
            ts = None
        if not (guid or title):
            continue
        items.append({"id": guid or link or title, "title": title, "link": link, "pubDate": pub, "ts": ts,
                      "description": desc, "cats": mavinform_cats(title + " " + desc)})
    return items


def mavinform_poll() -> bool:
    VOLAN_DIR.mkdir(parents=True, exist_ok=True)
    store = _json_read(MAVINFORM_STORE, {})
    hdr = {"User-Agent": VOLAN_UA, "Accept": "application/rss+xml, application/xml;q=0.9"}
    if store.get("etag"):
        hdr["If-None-Match"] = store["etag"]
    if store.get("last_modified"):
        hdr["If-Modified-Since"] = store["last_modified"]
    try:
        try:
            with urllib.request.urlopen(urllib.request.Request(MAVINFORM_URL, headers=hdr), timeout=30) as resp:
                raw = resp.read(MAVINFORM_MAX_BYTES + 1)
                etag = resp.headers.get("ETag") or ""
                lastmod = resp.headers.get("Last-Modified") or ""
        except urllib.error.HTTPError as e:
            if e.code == 304 and (e.geturl() or MAVINFORM_URL) == MAVINFORM_URL:
                store["checked_at"] = now_ms()
                store["last_error"] = None
                with _VOLAN_LOCK:
                    _json_write_atomic(MAVINFORM_STORE, store)
                return True
            raise
        if len(raw) > MAVINFORM_MAX_BYTES:
            raise RuntimeError("rss_too_large")
        fresh = mavinform_parse(raw)
        with _VOLAN_LOCK:
            store = _json_read(MAVINFORM_STORE, {})
            items = {x["id"]: x for x in (store.get("items") or []) if isinstance(x, dict) and x.get("id")}
            t_now = now_ms()
            added = 0
            for x in fresh:
                if x["id"] in items:
                    prev = items[x["id"]]
                    if prev.get("title") != x["title"] or prev.get("description") != x["description"]:
                        x["first_seen"] = prev.get("first_seen") or t_now
                        x["updated_seen"] = t_now
                        items[x["id"]] = x
                    continue
                x["first_seen"] = t_now
                items[x["id"]] = x
                added += 1
            cutoff = t_now - MAVINFORM_MAX_DAYS * 86400 * 1000
            lst = [x for x in items.values() if (x.get("ts") or x.get("first_seen") or t_now) >= cutoff]
            lst.sort(key=lambda x: x.get("ts") or x.get("first_seen") or 0, reverse=True)
            lst = lst[:MAVINFORM_MAX_ITEMS]
            store = {"items": lst, "checked_at": t_now, "last_ok": t_now, "last_error": None,
                     "etag": etag, "last_modified": lastmod, "feed_items": len(fresh)}
            _json_write_atomic(MAVINFORM_STORE, store)
        if added:
            log("mavinform new=%s total=%s" % (added, len(lst)))
        return True
    except Exception as e:
        log("mavinform_error err=%s" % type(e).__name__)
        try:
            with _VOLAN_LOCK:
                st = _json_read(MAVINFORM_STORE, {})
                st["checked_at"] = now_ms()
                st["last_error"] = type(e).__name__
                _json_write_atomic(MAVINFORM_STORE, st)
        except Exception:
            pass
        return False


def volan_worker() -> None:
    """Saját szál: MÁVINFORM 5 percenként, Volán GTFS naponta (KT_VOLAN_GTFS_AT, Budapest) + induláskor, ha hiányzik / >24 óra."""
    assert STATE is not None
    if not volan_net_enabled():
        log("volan_worker off (mock or KT_VOLAN_DISABLE)")
        return
    if STATE.stop.wait(20):   # induláskor ne a flotta-lekéréssel versenyezzen
        return
    last_rss = 0.0
    last_gtfs_day = ""
    try:
        hh, mm = [int(x) for x in VOLAN_GTFS_AT.split(":", 1)]
    except Exception:
        hh, mm = 3, 30
    do_gtfs = volan_net_enabled("gtfs")
    do_rss = volan_net_enabled("rss")
    gtfs_th: Optional[threading.Thread] = None
    m = gtfs_meta()
    if do_gtfs and (not VOLAN_GTFS_ZIP.exists() or not VOLAN_GTFS_DB.exists() or not _volan_tt_ready()
                    or now_ms() - int(m.get("downloaded_at") or 0) > VOLAN_GTFS_MAX_AGE * 1000):
        # srv-volan3: a régi (menetrend nélküli) index egyszeri, feltétel nélküli újraépítése
        gtfs_th = threading.Thread(target=gtfs_update, kwargs={"force": not _volan_tt_ready()}, name="kt-volan-gtfs", daemon=True)
        gtfs_th.start()
    bt = bud_now()
    if bt.tm_hour * 60 + bt.tm_min >= hh * 60 + mm:
        # a mai időpont már elmúlt: ma nincs újabb ütemezett letöltés (induláskor a fenti 24 órás szabály dönt)
        last_gtfs_day = time.strftime("%Y-%m-%d", bt)
    while not STATE.stop.is_set():
        try:
            if do_rss and now() - last_rss >= MAVINFORM_EVERY:
                last_rss = now()
                mavinform_poll()
            bt = bud_now()
            day = time.strftime("%Y-%m-%d", bt)
            if do_gtfs and day != last_gtfs_day and bt.tm_hour * 60 + bt.tm_min >= hh * 60 + mm:
                last_gtfs_day = day
                if gtfs_th is None or not gtfs_th.is_alive():
                    gtfs_th = threading.Thread(target=gtfs_update, name="kt-volan-gtfs", daemon=True)
                    gtfs_th.start()
        except Exception:
            log("volan_worker_error " + redact(traceback.format_exc().splitlines()[-1]))
        STATE.stop.wait(15)


def _volan_db() -> Optional[sqlite3.Connection]:
    if not VOLAN_GTFS_DB.exists():
        return None
    conn = sqlite3.connect("file:%s?mode=ro" % urllib.parse.quote(str(VOLAN_GTFS_DB)), uri=True, timeout=5)
    return conn


def _int_param(params: dict[str, list[str]], name: str, default: int, lo: int, hi: int) -> int:
    try:
        v = int(float(first(params, name) or default))
    except ValueError:
        v = default
    return max(lo, min(hi, v))


def volan_status() -> dict[str, Any]:
    m = gtfs_meta()
    st = _json_read(MAVINFORM_STORE, {})
    keep = ("source", "downloaded_at", "checked_at", "last_result", "last_error", "size", "sha256", "download_sec",
            "index_sec", "valid_from", "valid_to", "feed_version", "feed_info", "counts", "agencies")
    return {
        "status": "OK",
        "now": now_ms(),
        "enabled": {"gtfs": volan_net_enabled("gtfs"), "mavinform": volan_net_enabled("rss")},
        "schedule": {"gtfs_daily_at": VOLAN_GTFS_AT + " Europe/Budapest", "mavinform_every_sec": MAVINFORM_EVERY},
        "gtfs": ({k: m.get(k) for k in keep} if m else None),
        "gtfs_ready": VOLAN_GTFS_DB.exists(),
        "mavinform": {"n": len(st.get("items") or []), "checked_at": st.get("checked_at"), "last_ok": st.get("last_ok"),
                      "last_error": st.get("last_error")},
    }


def volan_routes(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    conn = _volan_db()
    if conn is None:
        return 503, {"status": "NO_DATA", "text": "volan gtfs not downloaded yet"}
    try:
        limit = _int_param(params, "limit", 5000, 1, 5000)
        where, args = [], []
        words = re.findall(r"[a-z0-9]+", fold(first(params, "q") or ""))[:6]
        if words:
            where.append("((" + " AND ".join(["fold LIKE ?"] * len(words)) + ") OR short = ?)")
            args += ["%" + w + "%" for w in words] + [(first(params, "q") or "").strip()]
        ag = (first(params, "agency") or "").strip()
        if ag:
            where.append("agency = ?")
            args.append(ag)
        net = (first(params, "network") or "").strip()
        if net:
            where.append("network = ?")
            args.append(net)
        sql = "SELECT id, short, long, type, agency, network, ntrips FROM routes" + (" WHERE " + " AND ".join(where) if where else "")
        total = conn.execute("SELECT COUNT(*) FROM (" + sql + ")", args).fetchone()[0]
        rows = conn.execute(sql + " ORDER BY short, id LIMIT ?", args + [limit]).fetchall()
        agn = dict(conn.execute("SELECT id, name FROM agency").fetchall())
    finally:
        conn.close()
    lst = [{"id": r[0], "short": r[1], "long": r[2], "type": r[3], "agency": r[4], "agencyName": agn.get(r[4], ""),
            "network": r[5], "ntrips": r[6]} for r in rows]
    m = gtfs_meta()
    return 200, {"status": "OK", "now": now_ms(), "feed_version": m.get("feed_version"), "valid_to": m.get("valid_to"),
                 "total": total, "n": len(lst), "list": lst}


def volan_stops(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    conn = _volan_db()
    if conn is None:
        return 503, {"status": "NO_DATA", "text": "volan gtfs not downloaded yet"}
    try:
        limit = _int_param(params, "limit", 2000, 1, 5000)
        where, args = [], []
        bbox = (first(params, "bbox") or "").strip()
        if bbox:
            try:
                a = [float(x) for x in bbox.split(",")]
                if len(a) != 4 or not all(math.isfinite(x) for x in a):
                    raise ValueError
            except ValueError:
                return 400, {"status": "ERROR", "text": "bbox=minLon,minLat,maxLon,maxLat"}
            where.append("lat BETWEEN ? AND ? AND lon BETWEEN ? AND ?")
            args += [min(a[1], a[3]), max(a[1], a[3]), min(a[0], a[2]), max(a[0], a[2])]
        for w in re.findall(r"[a-z0-9]+", fold(first(params, "q") or ""))[:6]:
            where.append("fold LIKE ?")
            args.append("%" + w + "%")
        if (first(params, "stations") or "") in ("1", "true"):
            where.append("loc = 1")
        sql = "SELECT id, name, lat, lon, loc, parent, platform FROM stops" + (" WHERE " + " AND ".join(where) if where else "")
        total = conn.execute("SELECT COUNT(*) FROM (" + sql + ")", args).fetchone()[0]
        rows = conn.execute(sql + " ORDER BY name, id LIMIT ?", args + [limit]).fetchall()
    finally:
        conn.close()
    lst = [{"id": r[0], "name": r[1], "lat": r[2], "lon": r[3], "loc": r[4], "parent": r[5] or None, "platform": r[6] or None} for r in rows]
    return 200, {"status": "OK", "now": now_ms(), "total": total, "n": len(lst), "truncated": total > len(lst), "list": lst}


def _volan_has_tt(conn: sqlite3.Connection) -> bool:
    return bool(conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='vstop'").fetchone())


def volan_map(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    """Térkép: végállomások (ndep szerint csökkenő) és/vagy vonali megállók egy bbox-ban. what=terms|stops|both"""
    conn = _volan_db()
    if conn is None:
        return 503, {"status": "NO_DATA", "text": "volan gtfs not downloaded yet"}
    try:
        if not _volan_has_tt(conn):
            return 503, {"status": "NO_DATA", "text": "volan timetable index not built yet"}
        try:
            a = [float(x) for x in (first(params, "bbox") or "").split(",")]
            if len(a) != 4 or not all(math.isfinite(x) for x in a):
                raise ValueError
        except ValueError:
            return 400, {"status": "ERROR", "text": "bbox=minLon,minLat,maxLon,maxLat"}
        bb = [min(a[1], a[3]), max(a[1], a[3]), min(a[0], a[2]), max(a[0], a[2])]
        limit = _int_param(params, "limit", 1500, 1, 5000)
        what = (first(params, "what") or "both").strip()
        out: dict[str, Any] = {"status": "OK", "now": now_ms(), "bbox": [bb[2], bb[0], bb[3], bb[1]]}
        w = "lat BETWEEN ? AND ? AND lon BETWEEN ? AND ?"
        if what in ("terms", "both"):
            r = conn.execute("SELECT id, name, lat, lon, ndep FROM vstop WHERE term=1 AND " + w + " ORDER BY ndep DESC, id LIMIT ?", bb + [limit + 1]).fetchall()
            out["terms"] = [list(x) for x in r[:limit]]
            out["terms_truncated"] = len(r) > limit
        if what in ("stops", "both"):
            r = conn.execute("SELECT id, name, lat, lon, term FROM vstop WHERE " + w + " ORDER BY term DESC, id LIMIT ?", bb + [limit + 1]).fetchall()
            out["stops"] = [list(x) for x in r[:limit]]
            out["stops_truncated"] = len(r) > limit
    finally:
        conn.close()
    m = gtfs_meta()
    out["feed_version"] = m.get("feed_version")
    return 200, out


def _volan_active(conn: sqlite3.Connection, ymd: str) -> set:
    import datetime as _dt
    d = _dt.date(int(ymd[:4]), int(ymd[4:6]), int(ymd[6:8]))
    bit = 1 << d.weekday()
    act = {r[0] for r in conn.execute("SELECT service FROM vcal WHERE (mask & ?) != 0 AND start <= ? AND end >= ?", (bit, ymd, ymd))}
    for svc, exc in conn.execute("SELECT service, exc FROM vcald WHERE date = ?", (ymd,)):
        if exc == 1:
            act.add(svc)
        elif exc == 2:
            act.discard(svc)
    return act


def volan_departures(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    """Egy végállomás (állomás-id) indulásai a megadott (alapból a mai, 03:00-s határú) szolgáltatási napon:
    [D 00:00, D+1 04:00) Budapest idő; az előző nap 24 óra feletti és a következő nap hajnali menetei is benne."""
    import datetime as _dt
    from zoneinfo import ZoneInfo
    tz = ZoneInfo("Europe/Budapest")
    sid = (first(params, "stop") or "").strip()
    if not sid or len(sid) > 80:
        return 400, {"status": "ERROR", "text": "stop=<station id>"}
    ymd = (first(params, "date") or "").strip()
    if not re.fullmatch(r"\d{8}", ymd or ""):
        n = _dt.datetime.fromtimestamp(now_ms() / 1000, tz)
        if n.hour < 3:
            n -= _dt.timedelta(days=1)
        ymd = n.strftime("%Y%m%d")
    conn = _volan_db()
    if conn is None:
        return 503, {"status": "NO_DATA", "text": "volan gtfs not downloaded yet"}
    try:
        if not _volan_has_tt(conn):
            return 503, {"status": "NO_DATA", "text": "volan timetable index not built yet"}
        st = conn.execute("SELECT id, name, lat, lon, term FROM vstop WHERE id = ?", (sid,)).fetchone()
        if not st:
            return 404, {"status": "NOT_FOUND", "text": "unknown stop"}
        d0 = _dt.date(int(ymd[:4]), int(ymd[4:6]), int(ymd[6:8]))
        t0 = int(_dt.datetime(d0.year, d0.month, d0.day, tzinfo=tz).timestamp())
        t1 = int((_dt.datetime(d0.year, d0.month, d0.day, tzinfo=tz) + _dt.timedelta(days=1, hours=4)).timestamp())
        lst = []
        pcol = "d.plat" if _volan_has_v4(conn) else "''"
        for k in (-1, 0, 1):
            dd = d0 + _dt.timedelta(days=k)
            act = _volan_active(conn, dd.strftime("%Y%m%d"))
            if not act:
                continue
            base = int((_dt.datetime(dd.year, dd.month, dd.day, 12, tzinfo=tz)).timestamp()) - 12 * 3600   # GTFS: dél − 12 óra
            lo, hi = t0 - base, t1 - base
            sd = dd.strftime("%Y%m%d")
            for dep, tid, rid, short, svc, hs, dest, pl in conn.execute(
                    "SELECT d.dep, t.id, t.route, t.short, t.service, t.hs, t.dest, " + pcol + " FROM vdep d JOIN vtrip t ON t.ix = d.trip "
                    "WHERE d.term = ? AND d.dep >= ? AND d.dep < ?", (sid, lo, hi)):
                if svc in act:
                    lst.append([base + dep, short, dest or hs, tid, rid, pl or "", sd])
    finally:
        conn.close()
    lst.sort(key=lambda x: (x[0], x[1]))
    m = gtfs_meta()
    return 200, {"status": "OK", "now": now_ms(), "date": ymd, "stop": {"id": st[0], "name": st[1], "lat": st[2], "lon": st[3], "term": bool(st[4])},
                 "feed_version": m.get("feed_version"), "fields": ["t", "ln", "dest", "trip", "route", "plat", "sd"], "n": len(lst[:3000]), "list": lst[:3000]}


def volan_trip(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    """srv-volan4: egy menet menetrend szerinti megállósora (kocsiállással) és útvonala egy szolgáltatási napon."""
    import datetime as _dt
    import zlib
    from zoneinfo import ZoneInfo
    tz = ZoneInfo("Europe/Budapest")
    tid = (first(params, "trip") or "").strip()
    if not tid or len(tid) > 120:
        return 400, {"status": "ERROR", "text": "trip=<trip id>"}
    ymd = (first(params, "date") or "").strip()
    if not re.fullmatch(r"\d{8}", ymd or ""):
        n = _dt.datetime.fromtimestamp(now_ms() / 1000, tz)
        if n.hour < 3:
            n -= _dt.timedelta(days=1)
        ymd = n.strftime("%Y%m%d")
    try:
        d0 = _dt.date(int(ymd[:4]), int(ymd[4:6]), int(ymd[6:8]))
    except ValueError:
        return 400, {"status": "ERROR", "text": "date=YYYYMMDD"}
    conn = _volan_db()
    if conn is None:
        return 503, {"status": "NO_DATA", "text": "volan gtfs not downloaded yet"}
    try:
        if not _volan_has_v4(conn):
            return 503, {"status": "NO_DATA", "text": "volan trip index not built yet"}
        t = conn.execute("SELECT ix, id, route, short, service, hs, dest, shape FROM vtrip WHERE id = ?", (tid,)).fetchone()
        if not t:
            return 404, {"status": "NOT_FOUND", "text": "unknown trip"}
        z = conn.execute("SELECT z FROM vtst WHERE ix = ?", (t[0],)).fetchone()
        raw = zlib.decompress(z[0]).decode("utf-8").split("\n") if z else []
        recs = []
        for ln in raw:
            q = ln.split("|")
            if len(q) == 6:
                recs.append(q[1:])
        ids = sorted({q[0] for q in recs})
        info: dict[str, tuple] = {}
        for i in range(0, len(ids), 400):
            ch = ids[i:i + 400]
            for row in conn.execute("SELECT id, name, lat, lon, parent, platform FROM stops WHERE id IN (%s)" % ",".join("?" * len(ch)), ch):
                info[row[0]] = row[1:]
        pids = sorted({(info.get(q[0]) or ("", 0, 0, ""))[3] for q in recs} - {""})
        pinfo: dict[str, tuple] = {}
        for i in range(0, len(pids), 400):
            ch = pids[i:i + 400]
            for row in conn.execute("SELECT id, name, lat, lon FROM stops WHERE id IN (%s)" % ",".join("?" * len(ch)), ch):
                pinfo[row[0]] = row[1:]
        base = int(_dt.datetime(d0.year, d0.month, d0.day, 12, tzinfo=tz).timestamp()) - 12 * 3600
        stops = []
        for sid, a, d, pu, do in recs:
            nm, la, lo, pa, pc = info.get(sid) or ("", None, None, "", "")
            ta = base + int(a) if a else None
            td = base + int(d) if d else None
            stops.append([sid, pa or sid, nm, la, lo, pc or "", ta, td, pu, do])
        shape = []
        if t[7]:
            sh = conn.execute("SELECT poly FROM vshape WHERE id = ?", (t[7],)).fetchone()
            if sh and sh[0]:
                shape = _poly_dec(sh[0])
        act = _volan_active(conn, ymd)

        def term(pid: str) -> Optional[dict]:
            if not pid:
                return None
            x = pinfo.get(pid)
            if x:
                return {"id": pid, "name": x[0], "lat": x[1], "lon": x[2]}
            y = next((s for s in stops if s[1] == pid), None)
            return {"id": pid, "name": y[2], "lat": y[3], "lon": y[4]} if y else None
    finally:
        conn.close()
    m = gtfs_meta()
    return 200, {"status": "OK", "now": now_ms(), "date": ymd, "feed_version": m.get("feed_version"),
                 "trip": {"id": t[1], "route": t[2], "ln": t[3], "hs": t[5], "dest": t[6] or t[5], "runs": t[4] in act,
                          "from": term(stops[0][1]) if stops else None, "to": term(stops[-1][1]) if stops else None},
                 "fields": ["stop", "station", "name", "lat", "lon", "plat", "arr", "dep", "pickup", "dropoff"],
                 "stops": stops, "shape": shape}


# ---- srv-line1 (v2.04, KKMD-67): egy viszonylat mai menetrendje mindkét irányban + útvonal/megállók ----
_VLINE_CACHE: dict = {}


def volan_line(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    """GET /api/volan/line?route=<route_id>[&date=YYYYMMDD]
    A szolgáltatási nap (03:00-s határ, mint a /departures) MINDEN menete – a már elindultak is – irányonként,
    az első megállós indulási idővel és célfelirattal; irányonként a leggyakoribb útvonal (shape) és megállósor.
    Irány: a GTFS-index nem tárolja a direction_id-t, ezért a menet első/utolsó megállójának helye dönt
    (a leggyakoribb végpont-pár = 0. irány, a fordított végű menetek = 1. irány)."""
    import datetime as _dt
    import zlib
    from collections import Counter
    from zoneinfo import ZoneInfo
    tz = ZoneInfo("Europe/Budapest")
    rid = (first(params, "route") or "").strip()
    if not rid or len(rid) > 120:
        return 400, {"status": "ERROR", "text": "route=<route id>"}
    ymd = (first(params, "date") or "").strip()
    if not re.fullmatch(r"\d{8}", ymd or ""):
        n = _dt.datetime.fromtimestamp(now_ms() / 1000, tz)
        if n.hour < 3:
            n -= _dt.timedelta(days=1)
        ymd = n.strftime("%Y%m%d")
    try:
        d0 = _dt.date(int(ymd[:4]), int(ymd[4:6]), int(ymd[6:8]))
    except ValueError:
        return 400, {"status": "ERROR", "text": "date=YYYYMMDD"}
    m = gtfs_meta()
    ck = (rid, ymd, m.get("sha256") or m.get("feed_version") or "")
    hit = _VLINE_CACHE.get(ck)
    if hit is not None:
        out = dict(hit)
        out["now"] = now_ms()
        return 200, out
    conn = _volan_db()
    if conn is None:
        return 503, {"status": "NO_DATA", "text": "volan gtfs not downloaded yet"}
    try:
        if not _volan_has_v4(conn):
            return 503, {"status": "NO_DATA", "text": "volan trip index not built yet"}
        r = conn.execute("SELECT id, short, long FROM routes WHERE id = ?", (rid,)).fetchone()
        if not r:
            return 404, {"status": "NOT_FOUND", "text": "unknown route"}
        act = _volan_active(conn, ymd)
        base = int(_dt.datetime(d0.year, d0.month, d0.day, 12, tzinfo=tz).timestamp()) - 12 * 3600
        trips = []   # [t, hs, tid, plat, first_sid, last_sid, shape, ix]
        for ix, tid, svc, hs, dest, shp in conn.execute(
                "SELECT ix, id, service, hs, dest, shape FROM vtrip WHERE route = ?", (rid,)):
            if svc not in act:
                continue
            z = conn.execute("SELECT z FROM vtst WHERE ix = ?", (ix,)).fetchone()
            raw = [q.split("|") for q in (zlib.decompress(z[0]).decode("utf-8").split("\n") if z else []) if q]
            raw = [q for q in raw if len(q) == 6]
            if not raw:
                continue
            q0, q1 = raw[0], raw[-1]
            t = q0[3] or q0[2]
            if not t:
                continue
            trips.append([base + int(t), dest or hs or "", tid, "", q0[1], q1[1], shp or "", ix])
        sids = sorted({x[4] for x in trips} | {x[5] for x in trips})
        info: dict[str, tuple] = {}
        for i in range(0, len(sids), 400):
            ch = sids[i:i + 400]
            for row in conn.execute("SELECT id, name, lat, lon, parent, platform FROM stops WHERE id IN (%s)" % ",".join("?" * len(ch)), ch):
                info[row[0]] = row[1:]
        for x in trips:
            x[3] = (info.get(x[4]) or ("", 0, 0, "", ""))[4] or ""

        def ll(sid: str) -> Optional[tuple]:
            q = info.get(sid)
            return (q[1], q[2]) if q and q[1] is not None else None

        def par(sid: str) -> str:
            q = info.get(sid)
            return (q[3] or sid) if q else sid

        dirs: list = [[], []]
        if trips:
            ref = Counter((par(x[4]), par(x[5])) for x in trips).most_common(1)[0][0]
            refa = next((ll(x[4]) for x in trips if par(x[4]) == ref[0] and ll(x[4])), None)
            refb = next((ll(x[5]) for x in trips if par(x[5]) == ref[1] and ll(x[5])), None)
            for x in trips:
                a, b = ll(x[4]), ll(x[5])
                k = 0
                if refa and refb and a and b:
                    same = haversine_m(a[0], a[1], refa[0], refa[1]) + haversine_m(b[0], b[1], refb[0], refb[1])
                    rev = haversine_m(a[0], a[1], refb[0], refb[1]) + haversine_m(b[0], b[1], refa[0], refa[1])
                    k = 0 if same <= rev else 1
                elif (par(x[4]), par(x[5])) != ref:
                    k = 1
                dirs[k].append(x)
        out_dirs = []
        for k, L in enumerate(dirs):
            if not L:
                continue
            L.sort(key=lambda x: (x[0], x[2]))
            hs = Counter(x[1] for x in L if x[1]).most_common(1)
            shp = Counter(x[6] for x in L if x[6]).most_common(1)
            rep = next((x for x in L if shp and x[6] == shp[0][0]), L[0])
            shape: list = []
            if rep[6]:
                sh = conn.execute("SELECT poly FROM vshape WHERE id = ?", (rep[6],)).fetchone()
                if sh and sh[0]:
                    shape = _poly_dec(sh[0])
            z = conn.execute("SELECT z FROM vtst WHERE ix = ?", (rep[7],)).fetchone()
            rs = [q.split("|")[1] for q in (zlib.decompress(z[0]).decode("utf-8").split("\n") if z else []) if q.count("|") == 5]
            st_info: dict[str, tuple] = {}
            for i in range(0, len(rs), 400):
                ch = rs[i:i + 400]
                for row in conn.execute("SELECT id, name, lat, lon, parent FROM stops WHERE id IN (%s)" % ",".join("?" * len(ch)), ch):
                    st_info[row[0]] = row[1:]
            stops = []
            for sid in rs:
                q = st_info.get(sid)
                if q and q[1] is not None:
                    stops.append([q[3] or sid, q[0], q[1], q[2]])
            fa = info.get(rep[4]) or ("",)
            fb = info.get(rep[5]) or ("",)
            out_dirs.append({"d": k, "hs": hs[0][0] if hs else "", "from": fa[0], "to": fb[0],
                             "fields": ["t", "hs", "trip", "plat"], "list": [x[:4] for x in L],
                             "shape": shape, "stops": stops, "rep": rep[2]})
    finally:
        conn.close()
    out = {"status": "OK", "now": now_ms(), "date": ymd, "feed_version": m.get("feed_version"),
           "route": {"id": r[0], "short": r[1], "long": r[2]}, "dirs": out_dirs}
    if len(_VLINE_CACHE) > 128:
        _VLINE_CACHE.clear()
    _VLINE_CACHE[ck] = out
    return 200, out


def mavinform_query(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    st = _json_read(MAVINFORM_STORE, {})
    items = list(st.get("items") or [])
    since_s = (first(params, "since") or "").strip()
    if since_s:
        since = None
        try:
            v = float(since_s)
            since = int(v * 1000) if v < 1e11 else int(v)   # mp vagy ms
        except ValueError:
            try:
                import datetime as _dt
                d = _dt.datetime.fromisoformat(since_s.replace("Z", "+00:00"))
                if d.tzinfo is None:
                    try:
                        from zoneinfo import ZoneInfo
                        d = d.replace(tzinfo=ZoneInfo("Europe/Budapest"))
                    except Exception:
                        pass
                since = int(d.timestamp() * 1000)
            except ValueError:
                return 400, {"status": "ERROR", "text": "since: epoch s/ms or ISO date"}
        items = [x for x in items if (x.get("ts") or x.get("first_seen") or 0) >= since]
    cats = [c.strip() for c in (first(params, "cat") or "").split(",") if c.strip()]
    if cats:
        items = [x for x in items if set(cats) & set(x.get("cats") or [])]
    limit = _int_param(params, "limit", 200, 1, MAVINFORM_MAX_ITEMS)
    return 200, {"status": "OK", "now": now_ms(), "checked_at": st.get("checked_at"), "last_error": st.get("last_error"),
                 "categories": [c for c, _ in MAVINFORM_CATS], "n": min(len(items), limit), "total": len(items), "list": items[:limit]}


# ===================== srv-utinform1 (KT v2.86): Magyar Közút NAP – Útinform DATEX II útesemények =====================
# Forrás: NAP (napportal.kozut.hu) „Útinform datex – Pest megye” előfizetés, DATEX II v2.3 SituationPublication XML, sima GET.
# A titkos előfizetési link (benne a GUID) SOHA nincs a kódban / repóban / naplóban / válaszban. Honnan olvassuk (ebben a sorrendben):
#   1) NAP_UTINFORM_URL környezeti változó (pl. az /etc/kt-server/env egy sora; újraindítás kell),
#   2) a NAP_UTINFORM_URL_FILE (alap: /etc/kt-server/nap_utinform_url) fájl első nem üres sora – ezt minden körben újraolvassuk, újraindítás nem kell.
# Ha nincs beállítva: a /api/utinform üres listát ad "configured": false jelzéssel, semmi nem áll le.
# 5 percenként letölt (csak ha be van állítva), xml.etree-vel elemez, a kész JSON-t memóriában tartja; hibánál az utolsó jót adja "stale": true jelzéssel.
UTINFORM_URL_FILE = Path((os.environ.get("NAP_UTINFORM_URL_FILE") or "/etc/kt-server/nap_utinform_url").strip())
UTINFORM_EVERY = int(os.environ.get("KT_UTINFORM_EVERY", "300"))
UTINFORM_MAX_BYTES = int(os.environ.get("KT_UTINFORM_MAX_BYTES", str(40 * 1024 * 1024)))
UTINFORM_STALE_SEC = 3 * UTINFORM_EVERY
_UTI_NS = "{http://datex2.eu/schema/2/2_0}"
_UTI_XSI = "{http://www.w3.org/2001/XMLSchema-instance}type"
_UTI_LOCK = threading.Lock()
UTINFORM: dict[str, Any] = {"list": [], "fetched_at": None, "last_ok": None, "last_try": None, "last_error": None,
                            "configured": False, "pub_time": None, "feed_situations": 0, "feed_records": 0, "bytes": 0}

# kategóriák (a kliens ikon / szín ezek szerint): acc baleset · obs akadály · cls lezárás / sávkorlátozás · wrk útépítés / karbantartás
# spd sebességkorlátozás / forgalomszabályozás · evt rendezvény · oth egyéb
UTI_CAT_HU = {"acc": "Baleset", "obs": "Akadály", "cls": "Lezárás / sávkorlátozás", "wrk": "Útépítés / karbantartás",
              "spd": "Sebességkorlátozás / forgalomszabályozás", "evt": "Rendezvény", "oth": "Egyéb"}
_UTI_TYPE_CAT = {
    "Accident": "acc",
    "VehicleObstruction": "obs", "GeneralObstruction": "obs", "EnvironmentalObstruction": "obs", "AnimalPresenceObstruction": "obs",
    "InfrastructureDamageObstruction": "obs", "AbnormalTraffic": "obs", "PoorEnvironmentConditions": "obs", "NonWeatherRelatedRoadConditions": "obs",
    "WeatherRelatedRoadConditions": "obs", "EquipmentOrSystemFault": "obs",
    "RoadOrCarriagewayOrLaneManagement": "cls",
    "ConstructionWorks": "wrk", "MaintenanceWorks": "wrk", "Roadworks": "wrk",
    "SpeedManagement": "spd", "GeneralNetworkManagement": "spd", "ReroutingManagement": "spd", "WinterDrivingManagement": "spd",
    "NetworkManagement": "spd",
    "PublicEvent": "evt", "DisturbanceActivity": "evt",
}
_UTI_TYPE_HU = {
    "Accident": "baleset", "VehicleObstruction": "járműakadály", "GeneralObstruction": "akadály", "EnvironmentalObstruction": "környezeti akadály",
    "AnimalPresenceObstruction": "állat az úton", "InfrastructureDamageObstruction": "útkárosodás", "AbnormalTraffic": "rendellenes forgalom",
    "RoadOrCarriagewayOrLaneManagement": "forgalomkorlátozás", "ConstructionWorks": "útépítés", "MaintenanceWorks": "karbantartás",
    "SpeedManagement": "sebességkorlátozás", "GeneralNetworkManagement": "forgalomszabályozás", "ReroutingManagement": "terelés",
    "PublicEvent": "rendezvény", "PoorEnvironmentConditions": "rossz időjárási viszonyok", "NonWeatherRelatedRoadConditions": "útviszonyok",
    "WeatherRelatedRoadConditions": "időjárás okozta útviszonyok", "DisturbanceActivity": "rendkívüli esemény", "EquipmentOrSystemFault": "berendezés hibája",
}
# alt-típus kódok magyarul (DATEX II v2.3 felsorolások; ami nincs itt, az a típus magyar neve marad)
_UTI_SUB_HU = {
    "constructionWork": "útépítés", "roadImprovement": "útfelújítás", "roadWidening": "útszélesítés", "blastingWork": "robbantás",
    "demolitionWork": "bontás", "constructionWorkType": "útépítés",
    "roadsideWork": "útmenti munka", "treeAndVegetationCuttingWork": "fa- és növényzetvágás", "repairWork": "javítás", "resurfacingWork": "burkolatfelújítás",
    "grassCuttingWork": "fűnyírás", "litterClearance": "hulladékszedés", "roadMarkingWork": "útburkolati jel festése", "maintenanceWork": "karbantartás",
    "installationWork": "szerelési munka", "overheadWorks": "felső munkavégzés", "roadworksClearance": "munkaterület bontása", "cleaningWork": "takarítás",
    "salting": "sózás", "snowploughsInUse": "hóeke", "winterServiceWork": "téli üzemeltetés",
    "narrowLanes": "szűkített forgalmi sávok", "laneClosures": "sávlezárás", "contraflow": "forgalom átterelve a másik pályára",
    "lanesDeviated": "sávok elterelve", "roadClosed": "útlezárás", "carriagewayClosures": "pályalezárás",
    "singleAlternateLineTraffic": "váltakozó irányú forgalom egy sávon", "hardShoulderRunningInOperation": "leállósáv forgalomnak megnyitva",
    "intermittentShortTermClosures": "időszakos rövid lezárások", "useOfSpecifiedLanesOrCarriagewaysAllowed": "kijelölt sávok használata",
    "keepToTheRight": "jobbra tartás", "keepToTheLeft": "balra tartás", "overtakingProhibited": "előzési tilalom",
    "obstacleSignalling": "akadály jelzése", "trafficBeingManuallyDirected": "kézi forgalomirányítás", "temporaryTrafficLights": "ideiglenes jelzőlámpa",
    "trafficHeld": "forgalom feltartva", "convoyServiceInOperation": "konvojkísérés", "trafficHeldUpUntilFurtherNotice": "forgalom további intézkedésig feltartva",
    "speedRestrictionInOperation": "sebességkorlátozás",
    "brokenDownVehicle": "lerobbant jármű", "vehicleOnFire": "égő jármű", "abandonedVehicle": "elhagyott jármű", "vehicleStuck": "elakadt jármű",
    "vehicleOnWrongCarriageway": "szembe közlekedő jármű", "slowVehicle": "lassú jármű", "unlitVehicleOnTheRoad": "kivilágítatlan jármű",
    "obstructionOnTheRoad": "akadály az úton", "objectOnTheRoad": "tárgy az úton", "spillageOnTheRoad": "kiömlött anyag az úton",
    "fallenTrees": "kidőlt fa", "flooding": "elöntött út", "rockfalls": "kőomlás", "landslips": "földcsuszamlás", "mudSlide": "sárfolyás",
    "slowTraffic": "lassú forgalom", "stationaryTraffic": "álló forgalom", "queuingTraffic": "torlódás", "heavyTraffic": "erős forgalom",
    "majorEvent": "nagyrendezvény", "culturalEvent": "kulturális rendezvény", "sportsMeeting": "sportesemény", "market": "vásár",
    "parade": "felvonulás", "procession": "körmenet", "demonstration": "tüntetés", "exhibition": "kiállítás", "concert": "koncert", "fair": "vásár",
    "accident": "baleset", "accidentInvolvingHeavyLorries": "kamionbaleset", "collision": "ütközés", "multivehicleAccident": "tömeges baleset",
}
_UTI_LANE_HU = {"hardShoulder": "leállósáv", "rightHandTurningLane": "jobbra kanyarodó sáv", "leftHandTurningLane": "balra kanyarodó sáv",
                "busLane": "buszsáv", "busStop": "buszmegálló", "allLanesCompleteCarriageway": "a teljes pálya", "emergencyLane": "leállósáv",
                "middleLane": "középső sáv", "rightLane": "jobb sáv", "leftLane": "bal sáv", "overtakingLane": "előzősáv", "lane1": "1. sáv",
                "lane2": "2. sáv", "lane3": "3. sáv", "lane4": "4. sáv"}
_UTI_CONSTR_HU = {"lanesBlocked": "sáv elzárva", "roadPartiallyObstructed": "út részben elzárva", "carriagewayPartiallyObstructed": "pálya részben elzárva",
                  "roadBlocked": "út elzárva", "carriagewayBlocked": "pálya elzárva", "lanesPartiallyObstructed": "sáv részben elzárva"}
_UTI_DIR_HU = {"aligned": "a szelvényezés irányában", "opposite": "a szelvényezéssel szemben", "both": "mindkét irányban"}
# ikon-elsőbbség egy helyzeten belül (több rekord): teljes lezárás a lánc elején, mert a buszforgalmat az akasztja meg leginkább
_UTI_FULL_CLOSE = {"roadClosed", "carriagewayClosures"}


def _uti_t(el: Any, path: str) -> str:
    x = el.find(path)
    return (x.text or "").strip() if x is not None and x.text else ""


def _uti_ts(s: str) -> Optional[int]:
    if not s:
        return None
    try:
        import datetime as _dt
        d = _dt.datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
        if d.tzinfo is None:
            from zoneinfo import ZoneInfo
            d = d.replace(tzinfo=ZoneInfo("Europe/Budapest"))
        return int(d.timestamp() * 1000)
    except Exception:
        return None


def _uti_pt(el: Any) -> Optional[list]:
    if el is None:
        return None
    pc = el.find(".//" + _UTI_NS + "pointCoordinates")
    if pc is None:
        return None
    try:
        la = float(_uti_t(pc, _UTI_NS + "latitude"))
        lo = float(_uti_t(pc, _UTI_NS + "longitude"))
    except ValueError:
        return None
    if not (-90 <= la <= 90 and -180 <= lo <= 180) or (la == 0 and lo == 0):
        return None
    return [round(la, 6), round(lo, 6)]


def _uti_km(el: Any) -> str:
    """fromPoint / toPoint: referenciapont (km-szelvény) + távolság méterben → „17+100”."""
    if el is None:
        return ""
    ref = _uti_t(el, ".//" + _UTI_NS + "referentIdentifier")
    dist = _uti_t(el, _UTI_NS + "distanceAlong")
    if not ref:
        return ""
    try:
        m = int(round(float(dist or 0)))
        return "%s+%03d" % (ref, m) if m < 1000 else "%s+%d" % (ref, m)
    except ValueError:
        return ref


def _uti_record(rec: Any) -> dict[str, Any]:
    t = (rec.get(_UTI_XSI) or "").split(":")[-1]
    cat = _UTI_TYPE_CAT.get(t, "oth")
    subs: list[str] = []
    for tag in ("constructionWorkType", "roadMaintenanceType", "roadOrCarriagewayOrLaneManagementType", "generalNetworkManagementType",
                "speedManagementType", "vehicleObstructionType", "obstructionType", "environmentalObstructionType", "abnormalTrafficType",
                "publicEventType", "accidentType", "animalPresenceType", "reroutingManagementType"):
        for e in rec.findall(_UTI_NS + tag):
            if e.text and e.text.strip():
                subs.append(e.text.strip())
    parts: list[str] = []
    seen: set = set()
    for s in subs:
        hu = _UTI_SUB_HU.get(s) or (_UTI_TYPE_HU.get(t, "") if s == "other" else s)
        if hu and hu not in seen:
            seen.add(hu)
            parts.append(hu)
    if not parts and _UTI_TYPE_HU.get(t):
        parts.append(_UTI_TYPE_HU[t])
    txt = ", ".join(parts)
    lim = _uti_t(rec, _UTI_NS + "temporarySpeedLimit")
    if lim:
        try:
            txt += (": " if txt else "") + "%d km/h" % int(round(float(lim)))
        except ValueError:
            pass
    md = _uti_t(rec, _UTI_NS + "trafficManuallyDirectedBy")
    if md == "policeman":
        txt += " (rendőr)"
    elif md:
        txt += " (" + md + ")"
    imp = rec.find(_UTI_NS + "impact")
    extra: list[str] = []
    if imp is not None:
        c = _uti_t(imp, _UTI_NS + "trafficConstrictionType")
        if c:
            extra.append(_UTI_CONSTR_HU.get(c, c))
        op = _uti_t(imp, _UTI_NS + "numberOfOperationalLanes")
        orig = _uti_t(imp, _UTI_NS + "originalNumberOfLanes")
        rs = _uti_t(imp, _UTI_NS + "numberOfLanesRestricted")
        try:
            if orig and op and int(op) < int(orig):
                extra.append("járható sáv: %d / %d" % (int(op), int(orig)))
            elif rs and int(rs) > 0 and orig:
                extra.append("korlátozott sáv: %d / %d" % (int(rs), int(orig)))
        except ValueError:
            pass
    lanes = []
    for e in rec.iter(_UTI_NS + "lane"):
        if e.text and e.text.strip():
            v = _UTI_LANE_HU.get(e.text.strip(), e.text.strip())
            if v not in lanes:
                lanes.append(v)
    if lanes:
        extra.append("érintett: " + ", ".join(lanes))
    if extra:
        txt += " – " + "; ".join(extra)
    full = any(s in _UTI_FULL_CLOSE for s in subs)
    com = ""
    for gc in rec.findall(_UTI_NS + "generalPublicComment"):
        for v in gc.iter(_UTI_NS + "value"):
            if v.text and v.text.strip():
                com = (com + " " + v.text.strip()).strip()
    return {"type": t, "cat": cat, "full": full, "txt": txt, "comment": com[:1500]}


def utinform_parse(raw: bytes) -> dict[str, Any]:
    """DATEX II SituationPublication → kompakt eseménylista (helyzetenként egy esemény, a rekordok szövege összefűzve)."""
    import xml.etree.ElementTree as ET
    if b"<!ENTITY" in raw[:8192].upper() or b"<!DOCTYPE" in raw[:8192].upper():
        raise RuntimeError("datex_dtd_refused")
    root = ET.fromstring(raw)
    pub = None
    pp = root.find(_UTI_NS + "payloadPublication")
    if pp is not None:
        pub = _uti_ts(_uti_t(pp, _UTI_NS + "publicationTime"))
    out: list[dict[str, Any]] = []
    n_rec = 0
    n_sit = 0
    prio = ["acc", "obs", "cls!", "wrk", "evt", "cls", "spd", "oth"]
    for sit in root.iter(_UTI_NS + "situation"):
        n_sit += 1
        recs = sit.findall(_UTI_NS + "situationRecord")
        n_rec += len(recs)
        if not recs:
            continue
        items = []
        cats: list[str] = []
        a = b = None
        road = road_name = dirc = km_a = km_b = src = ""
        t_from: Optional[int] = None
        t_to: Optional[int] = None
        upd = _uti_ts(_uti_t(sit, _UTI_NS + "situationVersionTime"))
        coms: list[str] = []
        ranks: list[str] = []
        for rec in recs:
            r = _uti_record(rec)
            items.append(r)
            if r["cat"] not in cats:
                cats.append(r["cat"])
            ranks.append("cls!" if (r["cat"] == "cls" and r["full"]) else r["cat"])
            if r["comment"] and r["comment"] not in coms:
                coms.append(r["comment"])
            vts = rec.find(_UTI_NS + "validity/" + _UTI_NS + "validityTimeSpecification")
            if vts is not None:
                f = _uti_ts(_uti_t(vts, _UTI_NS + "overallStartTime"))
                e = _uti_ts(_uti_t(vts, _UTI_NS + "overallEndTime"))
                if f is not None and (t_from is None or f < t_from):
                    t_from = f
                if e is not None and (t_to is None or e > t_to):
                    t_to = e
            u = _uti_ts(_uti_t(rec, _UTI_NS + "situationRecordVersionTime"))
            if u is not None and (upd is None or u > upd):
                upd = u
            if not src:
                src = _uti_t(rec, _UTI_NS + "source/" + _UTI_NS + "sourceName//" + _UTI_NS + "value")
            loc = rec.find(_UTI_NS + "groupOfLocations")
            if loc is None or a is not None:
                continue
            le = loc.find(".//" + _UTI_NS + "linearElement")
            if le is not None:
                road = _uti_t(le, _UTI_NS + "roadNumber")
                road_name = _uti_t(le, _UTI_NS + "roadName//" + _UTI_NS + "value")
            dirc = _uti_t(loc, ".//" + _UTI_NS + "directionRelativeOnLinearSection") or _uti_t(loc, ".//" + _UTI_NS + "tpegDirection")
            fp = loc.find(".//" + _UTI_NS + "fromPoint")
            tp = loc.find(".//" + _UTI_NS + "toPoint")
            pa = _uti_pt(fp)
            pb = _uti_pt(tp)
            if pa is None and le is not None:
                pa = _uti_pt(le.find(_UTI_NS + "startPointOfLinearElement"))
            if pb is None and le is not None:
                pb = _uti_pt(le.find(_UTI_NS + "endPointOfLinearElement"))
            if pa is None:
                pa = _uti_pt(loc)   # pont-hely (Point / pointByCoordinates)
            if pa is not None:
                a = pa
                b = pb if (pb is not None and pb != pa) else None
                km_a = _uti_km(fp)
                km_b = _uti_km(tp)
        if a is None:
            continue
        top = min(ranks, key=lambda c: prio.index(c) if c in prio else len(prio))
        cat = "cls" if top == "cls!" else top
        lines = [x["txt"] for x in items if x["txt"]]
        uniq: list[str] = []
        for x in lines:
            if x not in uniq:
                uniq.append(x)
        desc = "; ".join(uniq)
        km = (km_a + (" – " + km_b if km_b and km_b != km_a else "")) if km_a else ""
        out.append({
            "id": sit.get("id") or "", "ver": sit.get("version") or "", "cat": cat, "cat_hu": UTI_CAT_HU.get(cat, ""),
            "cats": cats, "full": any(x["full"] for x in items), "road": road, "road_name": road_name if road_name != road else "",
            "dir": _UTI_DIR_HU.get(dirc, dirc), "km": km, "a": a, "b": b, "pts": [a, b] if b else [a],
            "desc": desc, "comment": " | ".join(coms)[:2000], "src": src, "from": t_from, "to": t_to, "upd": upd,
        })
    out.sort(key=lambda x: (x["road"], x["id"]))
    return {"list": out, "pub_time": pub, "situations": n_sit, "records": n_rec}


def utinform_url() -> str:
    """A titkos link: környezeti változó, különben a fájl első nem üres sora. Soha ne írjuk ki / naplózzuk."""
    u = (os.environ.get("NAP_UTINFORM_URL") or "").strip()
    if not u:
        try:
            for ln in UTINFORM_URL_FILE.read_text(encoding="utf-8").splitlines():
                ln = ln.strip()
                if ln and not ln.startswith("#"):
                    u = ln
                    break
        except Exception:
            u = ""
    return u if re.match(r"^https?://[^\s]+$", u) else ""


def utinform_poll() -> bool:
    url = utinform_url()
    t_now = now_ms()
    with _UTI_LOCK:
        UTINFORM["configured"] = bool(url)
        UTINFORM["last_try"] = t_now
    if not url:
        return False
    try:
        import gzip as _gz
        req = urllib.request.Request(url, headers={"User-Agent": VOLAN_UA, "Accept": "application/xml, text/xml;q=0.9", "Accept-Encoding": "gzip"})
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read(UTINFORM_MAX_BYTES + 1)
            enc = (resp.headers.get("Content-Encoding") or "").lower()
        if len(raw) > UTINFORM_MAX_BYTES:
            raise RuntimeError("datex_too_large")
        if "gzip" in enc or raw[:2] == b"\x1f\x8b":
            raw = _gz.decompress(raw)
            if len(raw) > UTINFORM_MAX_BYTES:
                raise RuntimeError("datex_too_large")
        res = utinform_parse(raw)
        with _UTI_LOCK:
            UTINFORM.update({"list": res["list"], "fetched_at": t_now, "last_ok": t_now, "last_error": None, "pub_time": res["pub_time"],
                             "feed_situations": res["situations"], "feed_records": res["records"], "bytes": len(raw)})
        log("utinform ok events=%s situations=%s records=%s bytes=%s" % (len(res["list"]), res["situations"], res["records"], len(raw)))
        return True
    except Exception as e:
        code = getattr(e, "code", None)
        err = type(e).__name__ + (" %s" % code if isinstance(code, int) else "")
        with _UTI_LOCK:
            UTINFORM["last_error"] = err
        log("utinform_error err=%s" % err)   # a link (GUID) soha nem kerül naplóba
        return False


def utinform_worker() -> None:
    assert STATE is not None
    while not STATE.stop.is_set():
        ok = False
        try:
            ok = utinform_poll()
        except Exception as e:
            log("utinform_worker_error err=%s" % type(e).__name__)
        # beállítva: 5 percenként; nincs beállítva: percenként csak a fájlt nézzük meg (hálózati hívás nincs)
        wait = UTINFORM_EVERY if (ok or UTINFORM.get("configured")) else 60
        STATE.stop.wait(wait)


def utinform_health() -> str:
    with _UTI_LOCK:
        if not UTINFORM.get("configured"):
            return "not-configured"
        if UTINFORM.get("last_ok") is None:
            return "error:" + str(UTINFORM.get("last_error")) if UTINFORM.get("last_error") else "starting"
        stale = bool(UTINFORM.get("last_error")) or (now_ms() - int(UTINFORM["last_ok"])) > UTINFORM_STALE_SEC * 1000
        return "stale" if stale else "ok"


def utinform_query(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    with _UTI_LOCK:
        st = dict(UTINFORM)
        lst = list(st.get("list") or [])
    t_now = now_ms()
    stale = bool(st.get("last_ok")) and (bool(st.get("last_error")) or (t_now - int(st["last_ok"])) > UTINFORM_STALE_SEC * 1000)
    if not st.get("configured") and not st.get("last_ok"):
        return 200, {"status": "OK", "configured": False, "stale": False, "now": t_now, "text": "Útinform nincs beállítva a szerveren",
                     "n": 0, "list": [], "categories": UTI_CAT_HU}
    return 200, {"status": "OK", "configured": bool(st.get("configured")), "stale": stale, "now": t_now, "fetched_at": st.get("fetched_at"),
                 "last_ok": st.get("last_ok"), "last_try": st.get("last_try"), "last_error": st.get("last_error"), "pub_time": st.get("pub_time"),
                 "every_sec": UTINFORM_EVERY, "feed_situations": st.get("feed_situations"), "feed_records": st.get("feed_records"),
                 "categories": UTI_CAT_HU, "n": len(lst), "list": uti_geo_annotate(lst)}


# ===================== v2.91 KKMD-241: Útinform út menti geometria (szerver, automatikus) =====================
# A DATEX II feed (NAP Útinform) csak pontokat ad (fromPoint / toPoint km-szelvény + koordináta, LinearElementByPoints);
# vonal-geometria (gml posList, OpenLR, linearCoordinates) nincs benne (ellenőrizve a 2026-12-14-i mintán, v2.91).
# Ezért minden új vonalas eseményre (a != b) a szerver útvonalat kér a kezdő- és végpont között (OSRM, mindkét irányban, a rövidebb),
# és lemezen gyorsítótárazza (kulcs: esemény-azonosító + a két pont). Ha a tervezés nem sikerül, vagy az út sokkal hosszabb a
# légvonalnál (rossz út, pl. 1-es főút az M1 helyett, vagy visszafordulás a másik pályán), az esemény csak a két ponttal jelenik meg.
UTI_GEO_URL = (os.environ.get("KT_UTI_ROUTE_URL") or "https://router.project-osrm.org/route/v1/driving/").strip()
UTI_GEO_ON = (os.environ.get("KT_UTI_ROUTE") or "1").strip() not in {"0", "off", "no", "false"}
UTI_GEO_RATIO = float(os.environ.get("KT_UTI_ROUTE_RATIO", "1.6"))     # útvonal / légvonal felső korlát
UTI_GEO_SLACK = float(os.environ.get("KT_UTI_ROUTE_SLACK", "150"))     # m, rövid szakaszok ráhagyása
UTI_GEO_GAP = float(os.environ.get("KT_UTI_ROUTE_GAP", "1.1"))         # mp két kérés között (OSRM demo: max 1 kérés / mp)
UTI_GEO_PER_LOOP = int(os.environ.get("KT_UTI_ROUTE_PER_LOOP", "25"))
UTI_GEO_RETRY_SEC = int(os.environ.get("KT_UTI_ROUTE_RETRY", "21600"))  # hálózati hiba után 6 óra múlva újra
UTI_GEO_REFMIN = float(os.environ.get("KT_UTI_ROUTE_REFMIN", "0.5"))   # (Zoltán 18:49, 1.) az útvonal legalább ekkora hossz-aránya az esemény útszámán
UTI_GEO_VER = 2   # 2: útszám-ellenőrzés (OSM ref az OSRM lépésekből); a régebbi gyorsítótár-bejegyzések újratervezve
UTI_GEO_PATH = DATA_DIR / "utinform_geo.json"
_UTI_GEO_LOCK = threading.Lock()
_UTI_GEO: dict[str, Any] = {}
_UTI_GEO_STAT: dict[str, Any] = {"routed": 0, "fallback": 0, "errors": 0, "last_error": None}


def uti_geo_key(ev: dict[str, Any]) -> str:
    a = ev.get("a") or []
    b = ev.get("b") or []
    return "%s|%s,%s|%s,%s" % (ev.get("id") or "", a[0] if a else "", a[1] if a else "", b[0] if b else "", b[1] if b else "")


def uti_geo_load() -> None:
    d = _json_read(UTI_GEO_PATH, {})
    with _UTI_GEO_LOCK:
        _UTI_GEO.clear()
        if isinstance(d, dict):
            for k, v in d.items():
                if isinstance(v, dict) and v.get("st") in ("ok", "pts") and v.get("v") == UTI_GEO_VER:
                    _UTI_GEO[k] = v


def uti_geo_save() -> None:
    with _UTI_GEO_LOCK:
        snap = dict(_UTI_GEO)
    try:
        _json_write_atomic(UTI_GEO_PATH, snap)
    except Exception as e:
        log("utinform_geo_save_error err=%s" % type(e).__name__)


def uti_road_norm(s: Any) -> str:
    return re.sub(r"\s+", "", str(s or "")).upper()


def uti_ref_share(road: str, steps: list) -> float:
    """Az útvonal hosszának mekkora része megy az esemény útszámán (OSM ref, pl. "M1;E60;E75" → M1, E60, E75)."""
    tot = sum(float(d) for _, d in steps) or 0.0
    if tot <= 0:
        return 1.0   # nulla hosszú útvonal: nincs mit ellenőrizni
    m = sum(float(d) for ref, d in steps if road in [uti_road_norm(x) for x in str(ref or "").split(";") if x.strip()])
    return m / tot


def _uti_osrm(p: list, q: list) -> Optional[tuple[float, list, list]]:
    u = UTI_GEO_URL + "%.6f,%.6f;%.6f,%.6f?overview=full&geometries=geojson&alternatives=false&steps=true" % (p[1], p[0], q[1], q[0])
    req = urllib.request.Request(u, headers={"User-Agent": VOLAN_UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        j = json.loads(resp.read(4 * 1024 * 1024).decode("utf-8"))
    if not isinstance(j, dict) or j.get("code") != "Ok" or not j.get("routes"):
        return None
    r0 = j["routes"][0]
    co = ((r0.get("geometry") or {}).get("coordinates")) or []
    pts = [[float(c[1]), float(c[0])] for c in co if isinstance(c, list) and len(c) >= 2]
    if len(pts) < 2:
        return None
    steps = [(str(st.get("ref") or ""), float(st.get("distance") or 0)) for lg in (r0.get("legs") or []) for st in (lg.get("steps") or []) if isinstance(st, dict)]
    return float(r0.get("distance") or 0), pts, steps


def uti_geo_route(a: list, b: list, road: str = "") -> dict[str, Any]:
    """Egy vonalas esemény útvonala. Eredmény: {"st": "ok", "g": [[lat,lon],...], "len", "straight"} vagy {"st": "pts", "why": ...}.
    Útszám-ellenőrzés (v2.91, Zoltán 18:49): ha az eseménynek van útszáma (roadNumber), az útvonal hosszának legalább UTI_GEO_REFMIN része
    ezen az úton (OSM ref, az OSRM lépések "ref" mezője) kell menjen – különben rossz úton jár (pl. 1-es főút az M1 helyett): csak a két pont."""
    straight = haversine_m(a[0], a[1], b[0], b[1])
    road = uti_road_norm(road)
    cands: list[tuple[float, list, bool, float]] = []
    errs = 0
    for k, (p, q) in enumerate(((a, b), (b, a))):
        if k:
            time.sleep(UTI_GEO_GAP)
        try:
            r = _uti_osrm(p, q)
        except Exception:
            r = None
            errs += 1
        if r is not None:
            cands.append((r[0], r[1], k == 1, uti_ref_share(road, r[2]) if road else 1.0))
    t = now_ms()
    if not cands:
        return {"st": "pts", "why": "hiba" if errs else "nincs útvonal", "straight": int(straight), "t": t, "err": errs > 0, "v": UTI_GEO_VER}
    lim = straight * UTI_GEO_RATIO + UTI_GEO_SLACK
    short = [c for c in cands if c[0] <= lim]
    if not short:
        return {"st": "pts", "why": "hosszú útvonal", "len": int(min(c[0] for c in cands)), "straight": int(straight), "t": t, "v": UTI_GEO_VER}
    good = [c for c in short if c[3] >= UTI_GEO_REFMIN]
    if not good:
        bs = max(c[3] for c in short)
        return {"st": "pts", "why": "más úton menne (útszám: %s)" % road, "road": road, "ref_share": round(bs, 2),
                "len": int(min(c[0] for c in short)), "straight": int(straight), "t": t, "v": UTI_GEO_VER}
    L, pts, rev, share = min(good, key=lambda c: c[0])
    if rev:
        pts = pts[::-1]
    pts = _dp_simplify(pts, 8.0)
    pts = [[round(x[0], 5), round(x[1], 5)] for x in pts]
    out = {"st": "ok", "g": pts, "len": int(L), "straight": int(straight), "t": t, "v": UTI_GEO_VER}
    if road:
        out["road"] = road
        out["ref_share"] = round(share, 2)
    return out


def uti_geo_pass() -> int:
    """Az aktuális esemény-lista még nem tervezett vonalas eseményei (legfeljebb UTI_GEO_PER_LOOP / kör)."""
    if not UTI_GEO_ON or not UTI_GEO_URL:
        return 0
    with _UTI_LOCK:
        lst = list(UTINFORM.get("list") or [])
    t_now = now_ms()
    todo = []
    with _UTI_GEO_LOCK:
        for ev in lst:
            if not ev.get("b") or not ev.get("a"):
                continue
            k = uti_geo_key(ev)
            g = _UTI_GEO.get(k)
            if g is not None:
                g["seen"] = t_now
                if not (g.get("err") and t_now - int(g.get("t") or 0) > UTI_GEO_RETRY_SEC * 1000):
                    continue
            todo.append((k, ev["a"], ev["b"], ev.get("road") or ""))
    n = 0
    for k, a, b, road in todo[:UTI_GEO_PER_LOOP]:
        if STATE is not None and STATE.stop.is_set():
            break
        g = uti_geo_route(a, b, road)
        g["seen"] = t_now
        with _UTI_GEO_LOCK:
            _UTI_GEO[k] = g
            if g["st"] == "ok":
                _UTI_GEO_STAT["routed"] += 1
            else:
                _UTI_GEO_STAT["fallback"] += 1
                if g.get("err"):
                    _UTI_GEO_STAT["errors"] += 1
        n += 1
        time.sleep(UTI_GEO_GAP)
    # takarítás: 7 napja nem látott események
    with _UTI_GEO_LOCK:
        for k in [k for k, v in _UTI_GEO.items() if t_now - int(v.get("seen") or v.get("t") or 0) > 7 * 86400 * 1000]:
            _UTI_GEO.pop(k, None)
    if n:
        uti_geo_save()
        log("utinform_geo routed=%s pending=%s" % (n, max(0, len(todo) - n)))
    return n


def uti_geo_worker() -> None:
    assert STATE is not None
    uti_geo_load()
    while not STATE.stop.is_set():
        n = 0
        try:
            n = uti_geo_pass()
        except Exception as e:
            log("utinform_geo_worker_error err=%s" % type(e).__name__)
        STATE.stop.wait(2 if n >= UTI_GEO_PER_LOOP else 15)


def uti_geo_annotate(lst: list) -> list:
    """Az /api/utinform válasz eseményei kiegészítve: geo_st = "ok" (geo: út menti vonal) | "pts" (csak a két pont) |
    "wait" (még nincs tervezve: csak a két pont) | "pt" (pont-esemény). A régi "pts" mező változatlan (a régi kliensekért)."""
    out = []
    with _UTI_GEO_LOCK:
        for ev in lst:
            e = dict(ev)
            if not ev.get("b"):
                e["geo_st"] = "pt"
            else:
                g = _UTI_GEO.get(uti_geo_key(ev))
                if g is None or not UTI_GEO_ON:
                    e["geo_st"] = "wait" if UTI_GEO_ON else "pts"
                elif g.get("st") == "ok":
                    e["geo_st"] = "ok"
                    e["geo"] = g.get("g")
                    e["geo_len"] = g.get("len")
                else:
                    e["geo_st"] = "pts"
                    e["geo_why"] = g.get("why")
            out.append(e)
    return out


# ===================== v2.91 KKMD-250 1. szakasz: felhasználói fiókok (meghívásos regisztráció) =====================
# Külön SQLite-fájl (accounts.sqlite). Jelszó: scrypt (só + hash), a meghívó-, munkamenet- és visszaállító kódokból csak SHA-256 hash
# tárolódik. Kódok, jelszavak, tokenek soha nem kerülnek naplóba. A meglévő végpontok (és az éles oldalak) változatlanok:
# a /acct/* végpontok is kérik a meglévő KT kliens-tokent, a munkamenetet az X-KT-Session fejléc hordozza.
# Fiókonkénti szinkron: minden fiókhoz egy véletlen szinkron-azonosító tartozik, a kliens ezzel a meglévő /sync/<id> tárat használja.
ACCT_DB_PATH = DATA_DIR / "accounts.sqlite"
ACCT_SESSION_DAYS = int(os.environ.get("KT_ACCT_SESSION_DAYS", "30"))
ACCT_INVITE_HOURS = int(os.environ.get("KT_ACCT_INVITE_HOURS", "72"))
ACCT_CONSENT_VER = "2026-12-16"
ACCT_USER_RE = re.compile(r"^[a-z0-9._-]{3,32}$")
# jelszó (Zoltán 18:49, 3.): legalább 8 karakter, felső korlát csak technikai (1024); bármilyen karakter (speciális, ékezetes, unicode),
# nincs levágás (trim). Unicode NFC-normalizálás, hogy ugyanaz az ékezetes jelszó minden eszközön ugyanaz legyen.
ACCT_PW_MIN = 8
ACCT_PW_MAX = 1024
ACCT_LOGIN_REQUIRED = (os.environ.get("KT_REQUIRE_LOGIN") or "0").strip().lower() in {"1", "on", "yes", "true"}   # (Zoltán 18:49, 2.) alapból KI


def acct_pw_norm(pw: Any) -> Optional[str]:
    if not isinstance(pw, str):
        return None
    import unicodedata
    return unicodedata.normalize("NFC", pw)


def acct_pw_valid(pw: Any) -> str:
    p = acct_pw_norm(pw)
    if p is None or not (ACCT_PW_MIN <= len(p) <= ACCT_PW_MAX):
        raise AcctError(400, "BAD_PASSWORD", "a jelszó legalább %d karakter (legfeljebb %d)" % (ACCT_PW_MIN, ACCT_PW_MAX))
    return p
_ACCT_B32 = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"   # összetéveszthető karakterek nélkül (0/O, 1/I)


def acct_code(groups: int, prefix: str = "") -> str:
    s = "".join(secrets.choice(_ACCT_B32) for _ in range(groups * 4))
    return prefix + "-".join(s[i:i + 4] for i in range(0, len(s), 4))


def acct_norm_code(s: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(s or "").upper())


def acct_h(s: str) -> str:
    return hashlib.sha256(("kt-acct:" + s).encode("utf-8")).hexdigest()


def acct_pw_hash(pw: str) -> str:
    salt = secrets.token_bytes(16)
    d = hashlib.scrypt(pw.encode("utf-8"), salt=salt, n=2 ** 14, r=8, p=1, dklen=32)
    return "s1$%s$%s" % (salt.hex(), d.hex())


def acct_pw_ok(pw: str, stored: str) -> bool:
    try:
        tag, salt, dh = stored.split("$")
        if tag != "s1":
            return False
        d = hashlib.scrypt(pw.encode("utf-8"), salt=bytes.fromhex(salt), n=2 ** 14, r=8, p=1, dklen=32)
        return secrets.compare_digest(d.hex(), dh)
    except Exception:
        return False


class AcctError(Exception):
    def __init__(self, code: int, status: str, text: str) -> None:
        super().__init__(text)
        self.code = code
        self.status = status
        self.text = text


class AcctStore:
    def __init__(self, path: Path) -> None:
        self.lock = threading.Lock()
        self.fails: dict[str, list[float]] = {}
        self.conn = sqlite3.connect(path, check_same_thread=False, timeout=10)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(
            "CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE NOT NULL, pw TEXT NOT NULL, rc TEXT NOT NULL,"
            " role TEXT NOT NULL DEFAULT 'user', sync_id TEXT NOT NULL, created INTEGER NOT NULL, consent INTEGER NOT NULL, consent_ver TEXT NOT NULL,"
            " disabled INTEGER NOT NULL DEFAULT 0, last_login INTEGER);"
            "CREATE TABLE IF NOT EXISTS invites (h TEXT PRIMARY KEY, role TEXT NOT NULL, created INTEGER NOT NULL, expires INTEGER NOT NULL,"
            " created_by TEXT NOT NULL, used_by TEXT, used_at INTEGER);"
            "CREATE TABLE IF NOT EXISTS sessions (h TEXT PRIMARY KEY, uid INTEGER NOT NULL, created INTEGER NOT NULL, seen INTEGER NOT NULL, expires INTEGER NOT NULL);"
        )
        self.conn.commit()

    # --- túl sok hibás próbálkozás (felhasználónév és IP szerint): 5 hiba / 15 perc → 15 perc tiltás ---
    def _limited(self, keys: list[str]) -> bool:
        t = now()
        for k in keys:
            lst = [x for x in self.fails.get(k, []) if t - x < 900]
            self.fails[k] = lst
            if len(lst) >= 5:
                return True
        return False

    def _fail(self, keys: list[str]) -> None:
        t = now()
        for k in keys:
            self.fails.setdefault(k, []).append(t)
        if len(self.fails) > 5000:
            self.fails.clear()

    def has_admin(self) -> bool:
        with self.lock:
            return self.conn.execute("SELECT COUNT(*) FROM users WHERE role='admin' AND disabled=0").fetchone()[0] > 0

    def make_invite(self, role: str, by: str, hours: int = ACCT_INVITE_HOURS) -> tuple[str, int]:
        if role not in ("user", "admin"):
            raise AcctError(400, "ERROR", "invalid role")
        code = acct_code(4, "KT-")
        t = now_ms()
        exp = t + hours * 3600 * 1000
        with self.lock:
            self.conn.execute("INSERT INTO invites(h,role,created,expires,created_by) VALUES(?,?,?,?,?)", (acct_h(acct_norm_code(code)), role, t, exp, by))
            self.conn.commit()
        return code, exp

    def _new_session(self, uid: int) -> str:
        tok = secrets.token_urlsafe(32)
        t = now_ms()
        self.conn.execute("INSERT INTO sessions(h,uid,created,seen,expires) VALUES(?,?,?,?,?)", (acct_h(tok), uid, t, t, t + ACCT_SESSION_DAYS * 86400 * 1000))
        self.conn.execute("DELETE FROM sessions WHERE expires<?", (t,))
        return tok

    def _user_obj(self, row: Any) -> dict[str, Any]:
        return {"name": row[1], "role": row[2], "created": row[3], "consent_ver": row[4]}

    def register(self, body: dict[str, Any], ip: str) -> dict[str, Any]:
        name = str(body.get("username") or "").strip().lower()
        pw = body.get("password")
        inv = acct_norm_code(body.get("invite"))
        if body.get("consent") is not True:
            raise AcctError(400, "CONSENT", "a hozzájárulás kötelező")
        if not ACCT_USER_RE.match(name):
            raise AcctError(400, "BAD_USERNAME", "felhasználónév: 3–32 karakter (a–z, 0–9, pont, kötőjel, aláhúzás)")
        pw = acct_pw_valid(pw)
        keys = ["ip:" + ip, "reg"]
        with self.lock:
            if self._limited(["ip:" + ip]):
                raise AcctError(429, "LIMIT", "túl sok próbálkozás, próbáld 15 perc múlva")
            t = now_ms()
            row = self.conn.execute("SELECT role, expires, used_by FROM invites WHERE h=?", (acct_h(inv),)).fetchone() if inv else None
            if not row or row[2] or int(row[1]) < t:
                self._fail(keys[:1])
                raise AcctError(403, "BAD_INVITE", "érvénytelen vagy lejárt meghívó")
            if self.conn.execute("SELECT 1 FROM users WHERE name=?", (name,)).fetchone():
                raise AcctError(409, "TAKEN", "ez a felhasználónév foglalt")
            rc = acct_code(5)
            sid = secrets.token_urlsafe(18)
            cur = self.conn.execute(
                "INSERT INTO users(name,pw,rc,role,sync_id,created,consent,consent_ver) VALUES(?,?,?,?,?,?,?,?)",
                (name, acct_pw_hash(pw), acct_h(acct_norm_code(rc)), row[0], sid, t, t, ACCT_CONSENT_VER))
            uid = int(cur.lastrowid)
            self.conn.execute("UPDATE invites SET used_by=?, used_at=? WHERE h=?", (name, t, acct_h(inv)))
            tok = self._new_session(uid)
            self.conn.execute("UPDATE users SET last_login=? WHERE id=?", (t, uid))
            self.conn.commit()
        log("acct_register role=%s" % row[0])
        return {"session": tok, "recovery": rc, "sync_id": sid, "user": {"name": name, "role": row[0], "created": t, "consent_ver": ACCT_CONSENT_VER}}

    def login(self, body: dict[str, Any], ip: str) -> dict[str, Any]:
        name = str(body.get("username") or "").strip().lower()
        pw = acct_pw_norm(body.get("password"))
        if pw is not None and len(pw) > ACCT_PW_MAX:
            pw = None
        keys = ["ip:" + ip, "u:" + name]
        with self.lock:
            if self._limited(keys):
                raise AcctError(429, "LIMIT", "túl sok próbálkozás, próbáld 15 perc múlva")
            row = self.conn.execute("SELECT id,name,role,created,consent_ver,pw,disabled,sync_id FROM users WHERE name=?", (name,)).fetchone()
        ok = bool(row) and isinstance(pw, str) and acct_pw_ok(pw, row[5])
        with self.lock:
            if not ok:
                self._fail(keys)
                raise AcctError(401, "BAD_LOGIN", "hibás felhasználónév vagy jelszó")
            if row[6]:
                raise AcctError(403, "DISABLED", "a fiók le van tiltva")
            tok = self._new_session(int(row[0]))
            self.conn.execute("UPDATE users SET last_login=? WHERE id=?", (now_ms(), row[0]))
            self.conn.commit()
        return {"session": tok, "sync_id": row[7], "user": self._user_obj(row)}

    def reset(self, body: dict[str, Any], ip: str) -> dict[str, Any]:
        name = str(body.get("username") or "").strip().lower()
        rc = acct_norm_code(body.get("recovery"))
        pw = body.get("password")
        pw = acct_pw_valid(pw)
        keys = ["ip:" + ip, "u:" + name]
        with self.lock:
            if self._limited(keys):
                raise AcctError(429, "LIMIT", "túl sok próbálkozás, próbáld 15 perc múlva")
            row = self.conn.execute("SELECT id,name,role,created,consent_ver,rc,disabled,sync_id FROM users WHERE name=?", (name,)).fetchone()
            if not row or not rc or not secrets.compare_digest(acct_h(rc), row[5]):
                self._fail(keys)
                raise AcctError(401, "BAD_RECOVERY", "hibás felhasználónév vagy visszaállító kód")
            if row[6]:
                raise AcctError(403, "DISABLED", "a fiók le van tiltva")
            nrc = acct_code(5)
            self.conn.execute("UPDATE users SET pw=?, rc=? WHERE id=?", (acct_pw_hash(pw), acct_h(acct_norm_code(nrc)), row[0]))
            self.conn.execute("DELETE FROM sessions WHERE uid=?", (row[0],))
            tok = self._new_session(int(row[0]))
            self.conn.commit()
        log("acct_reset")
        return {"session": tok, "recovery": nrc, "sync_id": row[7], "user": self._user_obj(row)}

    def session_user(self, tok: str) -> Optional[dict[str, Any]]:
        if not tok or len(tok) > 200:
            return None
        t = now_ms()
        with self.lock:
            row = self.conn.execute(
                "SELECT u.id,u.name,u.role,u.created,u.consent_ver,u.disabled,u.sync_id,s.seen FROM sessions s JOIN users u ON u.id=s.uid "
                "WHERE s.h=? AND s.expires>?", (acct_h(tok), t)).fetchone()
            if not row or row[5]:
                return None
            if t - int(row[7]) > 3600 * 1000:   # csúszó lejárat, óránként legfeljebb egy írás
                self.conn.execute("UPDATE sessions SET seen=?, expires=? WHERE h=?", (t, t + ACCT_SESSION_DAYS * 86400 * 1000, acct_h(tok)))
                self.conn.commit()
        return {"id": row[0], "user": self._user_obj(row), "sync_id": row[6]}

    def change_password(self, uid: int, tok: str, body: dict[str, Any], ip: str) -> None:
        """Saját jelszó módosítása (bejelentkezve): jelenlegi + új jelszó. A többi munkamenet megszűnik, ez marad."""
        cur = acct_pw_norm(body.get("current"))
        new = acct_pw_valid(body.get("password"))
        keys = ["ip:" + ip, "uid:%d" % uid]
        with self.lock:
            if self._limited(keys):
                raise AcctError(429, "LIMIT", "túl sok próbálkozás, próbáld 15 perc múlva")
            row = self.conn.execute("SELECT pw FROM users WHERE id=?", (uid,)).fetchone()
        if not row or cur is None or len(cur) > ACCT_PW_MAX or not acct_pw_ok(cur, row[0]):
            with self.lock:
                self._fail(keys)
            raise AcctError(403, "BAD_PASSWORD_CURRENT", "a jelenlegi jelszó hibás")
        with self.lock:
            self.conn.execute("UPDATE users SET pw=? WHERE id=?", (acct_pw_hash(new), uid))
            self.conn.execute("DELETE FROM sessions WHERE uid=? AND h<>?", (uid, acct_h(tok)))
            self.conn.commit()
        log("acct_password_change")

    def delete_self(self, uid: int, body: dict[str, Any], ip: str) -> str:
        """Saját fiók törlése jelszó-megerősítéssel: a felhasználó, a munkamenetei és (a hívó által) a fiókhoz tartozó szinkron-adat.
        Az utolsó (engedélyezett) rendszergazda nem törölheti magát. Visszaad: a törölt fiók szinkron-azonosítója."""
        pw = acct_pw_norm(body.get("password"))
        keys = ["ip:" + ip, "uid:%d" % uid]
        with self.lock:
            if self._limited(keys):
                raise AcctError(429, "LIMIT", "túl sok próbálkozás, próbáld 15 perc múlva")
            row = self.conn.execute("SELECT pw, role, sync_id, name FROM users WHERE id=?", (uid,)).fetchone()
        if not row or pw is None or len(pw) > ACCT_PW_MAX or not acct_pw_ok(pw, row[0]):
            with self.lock:
                self._fail(keys)
            raise AcctError(403, "BAD_PASSWORD_CURRENT", "a jelszó hibás")
        with self.lock:
            if row[1] == "admin":
                others = self.conn.execute("SELECT COUNT(*) FROM users WHERE role='admin' AND disabled=0 AND id<>?", (uid,)).fetchone()[0]
                if others == 0:
                    raise AcctError(409, "LAST_ADMIN", "Te vagy az egyetlen rendszergazda, ezért a fiókod nem törölhető. "
                                    "Előbb legyen másik rendszergazda (a szerveren: acct invite --admin), utána törölheted.")
            self.conn.execute("DELETE FROM sessions WHERE uid=?", (uid,))
            self.conn.execute("DELETE FROM users WHERE id=?", (uid,))
            self.conn.execute("UPDATE invites SET used_by='(törölt)' WHERE used_by=?", (row[3],))
            self.conn.execute("UPDATE invites SET created_by='(törölt)' WHERE created_by=?", (row[3],))
            self.conn.commit()
        log("acct_delete_self role=%s" % row[1])
        return str(row[2])

    def logout(self, tok: str) -> None:
        with self.lock:
            self.conn.execute("DELETE FROM sessions WHERE h=?", (acct_h(tok),))
            self.conn.commit()

    def users(self) -> list[dict[str, Any]]:
        with self.lock:
            rows = self.conn.execute("SELECT name,role,created,last_login,disabled FROM users ORDER BY name").fetchall()
        return [{"name": r[0], "role": r[1], "created": r[2], "last_login": r[3], "disabled": bool(r[4])} for r in rows]

    def set_disabled(self, name: str, dis: bool, me: str) -> None:
        name = str(name or "").strip().lower()
        if name == me:
            raise AcctError(400, "ERROR", "saját fiók nem tiltható")
        with self.lock:
            cur = self.conn.execute("UPDATE users SET disabled=? WHERE name=?", (1 if dis else 0, name))
            if dis:
                self.conn.execute("DELETE FROM sessions WHERE uid IN (SELECT id FROM users WHERE name=?)", (name,))
            self.conn.commit()
        if not cur.rowcount:
            raise AcctError(404, "NOT_FOUND", "nincs ilyen felhasználó")


ACCT: Optional[AcctStore] = None


def acct_session_ok(handler: Any) -> bool:
    """KT_REQUIRE_LOGIN=1 esetén: érvényes X-KT-Session munkamenet van-e a kérésben (alapból a kényszer KI)."""
    if ACCT is None:
        return False
    try:
        return ACCT.session_user((handler.headers.get("X-KT-Session") or "").strip()) is not None
    except Exception:
        return False


def acct_cli(argv: list[str]) -> int:
    """Szerveren (VPS) futtatandó parancs, a szolgáltatás felhasználójaként. A kód csak a terminálon jelenik meg, sehol nem tárolódik nyíltan.
      server.py acct invite [--admin] [--hours N]   meghívó kód (első rendszergazda: --admin)
      server.py acct list                             felhasználók listája (kódok, jelszavak nélkül)"""
    ensure_dirs()
    st = AcctStore(ACCT_DB_PATH)
    if len(argv) >= 1 and argv[0] == "invite":
        role = "admin" if "--admin" in argv else "user"
        hours = 24 if role == "admin" else ACCT_INVITE_HOURS
        if "--hours" in argv:
            try:
                hours = max(1, min(720, int(argv[argv.index("--hours") + 1])))
            except Exception:
                sys.stderr.write("hibás --hours\n")
                return 2
        code, exp = st.make_invite(role, "cli", hours)
        import datetime as _dt
        from zoneinfo import ZoneInfo
        until = _dt.datetime.fromtimestamp(exp / 1000, ZoneInfo("Europe/Budapest")).strftime("%Y-%m-%d %H:%M")
        sys.stdout.write("KT meghívó (%s), egyszer használható, érvényes: %s (Budapest):\n\n    %s\n\n"
                         "Írd be a KT teszt oldalon: Regisztráció → Meghívó kód. Ne küldd el chatben.\n" % (
                             "rendszergazda" if role == "admin" else "felhasználó", until, code))
        log("acct_invite_cli role=%s" % role)
        return 0
    if len(argv) >= 1 and argv[0] == "list":
        for u in st.users():
            sys.stdout.write("%-24s %-6s %s\n" % (u["name"], u["role"], "TILTVA" if u["disabled"] else ""))
        return 0
    sys.stdout.write(acct_cli.__doc__ or "")
    return 2


def extract_token(handler: BaseHTTPRequestHandler, params: dict[str, list[str]]) -> str:
    h = handler.headers
    tok = h.get("X-KT-Token") or ""
    if not tok:
        auth = h.get("Authorization") or ""
        if auth.lower().startswith("bearer "):
            tok = auth[7:].strip()
    if not tok:
        tok = first(params, "token") or ""
    return tok


def client_id_of(handler: BaseHTTPRequestHandler) -> str:
    cid = handler.headers.get("X-KT-Client") or ""
    if cid:
        return cid[:80]
    ip = handler.client_address[0] if handler.client_address else "?"
    ua = (handler.headers.get("User-Agent") or "")[:80]
    return ip + "|" + ua


def authorized(tok: str) -> bool:
    assert STATE is not None
    if not tok or not STATE.token:
        return False
    if len(tok) != len(STATE.token):
        # compare_digest requires same length; still do a dummy compare
        secrets.compare_digest(STATE.token, STATE.token)
        return False
    return secrets.compare_digest(tok, STATE.token)


# ===================== srv-mav1: MAV vasúti GTFS (napi letöltés + kompakt API) =====================
# Forrás: KT_MAV_GTFS_URL (alap: a MAV-csoport GTFS-e), HTTP basic auth a VPS környezetéből: MAV_GTFS_USER + MAV_GTFS_PASSWORD.
# A jelszó SEHOL nem kerül a kódba, naplóba, meta-fájlba, /health-be. Hiányzó változónál /health "mav-gtfs": "no-credentials".
MAV_DIR = DATA_DIR / "mav"
MAV_GTFS_URL = (os.environ.get("KT_MAV_GTFS_URL") or "https://www.mavcsoport.hu/gtfs/gtfsMavMenetrend.zip").strip()
MAV_GTFS_ZIP = MAV_DIR / "gtfsMavMenetrend.zip"
MAV_GTFS_META = MAV_DIR / "mav_meta.json"
MAV_GTFS_DB = MAV_DIR / "mav_index.sqlite"
MAV_GTFS_AT = os.environ.get("KT_MAV_GTFS_AT", "04:30")          # Budapest idő, napi letöltés (a feed ~04:02-kor készül)
MAV_GTFS_MAX_AGE = 24 * 3600
MAV_GTFS_MAX_BYTES = int(os.environ.get("KT_MAV_GTFS_MAX_BYTES", str(200 * 1024 * 1024)))
MAV_MIN_FREE_BYTES = int(os.environ.get("KT_MAV_MIN_FREE", str(300 * 1024 * 1024)))
MAV_SHAPE_TOL_M = float(os.environ.get("KT_MAV_SHAPE_TOL_M") or "15")
MAV_DB_VER = "mav1"
_MAV_LOCK = threading.Lock()
_MAV_RUN = {"busy": False}
_MAV_NUM_RE = re.compile(r"^\s*(?:([^\W\d_][\w.]*)\s+)?(\d{1,6})\b\s*(.*)$", re.UNICODE)


def mav_creds() -> tuple[str, str]:
    return ((os.environ.get("MAV_GTFS_USER") or "").strip(), os.environ.get("MAV_GTFS_PASSWORD") or "")


def mav_net_enabled() -> bool:
    if (os.environ.get("KT_MAV_DISABLE") or "").strip().lower() in {"1", "true", "yes"}:
        return False
    if not is_mock():
        return True
    return bool(os.environ.get("KT_MAV_GTFS_URL"))   # KTMOCK: csak helyi / teszt forrással


def mav_meta() -> dict[str, Any]:
    return _json_read(MAV_GTFS_META, {})


def _mav_ready() -> bool:
    if not MAV_GTFS_DB.exists():
        return False
    try:
        c = sqlite3.connect("file:%s?mode=ro" % urllib.parse.quote(str(MAV_GTFS_DB)), uri=True, timeout=5)
        try:
            r = c.execute("SELECT v FROM mmeta WHERE k='ver'").fetchone()
            return bool(r and r[0] == MAV_DB_VER)
        finally:
            c.close()
    except Exception:
        return False


def _mav_has_tsn() -> bool:
    """srv-mav5: az index tartalmazza-e a trip_short_name táblát (mtsn). Régi indexnél False → a napi frissítés újraindexel."""
    if not MAV_GTFS_DB.exists():
        return False
    try:
        c = sqlite3.connect("file:%s?mode=ro" % urllib.parse.quote(str(MAV_GTFS_DB)), uri=True, timeout=5)
        try:
            return c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='mtsn'").fetchone() is not None
        finally:
            c.close()
    except Exception:
        return False


def mav_health() -> str:
    """ok / no-credentials / downloading / no-data / disabled / error:<Típus> / auth-failed"""
    m = mav_meta()
    ready = _mav_ready()
    u, pw = mav_creds()
    need_creds = not MAV_GTFS_URL.startswith("file:")
    if ready and not (m.get("last_error")):
        return "ok"
    if not mav_net_enabled():
        return "ok" if ready else "disabled"
    if need_creds and not (u and pw):
        return "no-credentials" if not ready else "ok-stale:no-credentials"
    if _MAV_RUN["busy"] and not ready:
        return "downloading"
    err = m.get("last_error")
    if err:
        return ("ok-stale:" if ready else "") + ("auth-failed" if err == "auth_failed" else "error:" + str(err))
    return "ok" if ready else "no-data"


def _mav_fold(s: Optional[str]) -> str:
    return fold(s or "")


def _mav_parse_route(short: str, long_: str) -> tuple[str, str, str]:
    """(kind, num, name): 'IC 935 SAVARIA' → ('IC','935','SAVARIA'); 'Sz 30127' → ('Sz','30127',''); '1343' → ('','1343',''); 'MÁTRA' → ('','','MÁTRA')."""
    t = (long_ or "").strip()
    m = _MAV_NUM_RE.match(t) if t else None
    if m:
        return (m.group(1) or "", m.group(2), (m.group(3) or "").strip())
    return ("", "", t)


def _mav_build_index(zpath: Path, db_tmp: Path) -> dict[str, Any]:
    import csv
    import io
    import zipfile
    if db_tmp.exists():
        db_tmp.unlink()
    conn = sqlite3.connect(str(db_tmp))
    try:
        c = conn.cursor()
        c.executescript("""
            PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
            CREATE TABLE mmeta(k TEXT PRIMARY KEY, v TEXT);
            CREATE TABLE magency(id TEXT PRIMARY KEY, name TEXT);
            CREATE TABLE mroute(id TEXT PRIMARY KEY, ag TEXT, short TEXT, long TEXT, kind TEXT, num TEXT, name TEXT, nf TEXT, typ INT, color TEXT);
            CREATE TABLE mcal(sid TEXT PRIMARY KEY, days INT, d0 TEXT, d1 TEXT);
            CREATE TABLE mstop(id TEXT PRIMARY KEY, name TEXT, lat REAL, lon REAL);
            CREATE TABLE mtrip(id TEXT PRIMARY KEY, rid TEXT, sid TEXT, hs TEXT, shape TEXT, dep INT, arr INT, s0 TEXT, s1 TEXT, n INT);
            CREATE TABLE mst(tid TEXT, seq INT, stop TEXT, arr INT, dep INT);
            CREATE TABLE mshape(id TEXT PRIMARY KEY, p TEXT, n INT);
            CREATE TABLE mtsn(tid TEXT PRIMARY KEY, tsn TEXT);
        """)
        with zipfile.ZipFile(str(zpath)) as zf:
            names = set(zf.namelist())
            for need in ("routes.txt", "trips.txt", "stops.txt", "stop_times.txt", "calendar.txt"):
                if need not in names:
                    raise RuntimeError("missing_" + need.split(".")[0])

            def rows(name: str):
                with zf.open(name) as fh:
                    yield from csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", newline=""))
            if "agency.txt" in names:
                c.executemany("INSERT OR REPLACE INTO magency VALUES (?,?)", [(r.get("agency_id") or "", r.get("agency_name") or "") for r in rows("agency.txt")])
            rr = []
            for r in rows("routes.txt"):
                short = (r.get("route_short_name") or "").strip()
                long_ = (r.get("route_long_name") or "").strip()
                kind, num, name = _mav_parse_route(short, long_)
                nf = _mav_fold(" ".join(x for x in (short, kind, num, name) if x))
                try:
                    typ = int(r.get("route_type") or 2)
                except ValueError:
                    typ = 2
                rr.append((r["route_id"], r.get("agency_id") or "", short, long_, kind, num, name, nf, typ, (r.get("route_color") or "").strip()))
            c.executemany("INSERT OR REPLACE INTO mroute VALUES (?,?,?,?,?,?,?,?,?,?)", rr)
            cal = []
            for r in rows("calendar.txt"):
                d = 0
                for i, k in enumerate(("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")):
                    if (r.get(k) or "0").strip() == "1":
                        d |= 1 << i
                cal.append((r["service_id"], d, (r.get("start_date") or "").strip(), (r.get("end_date") or "").strip()))
            c.executemany("INSERT OR REPLACE INTO mcal VALUES (?,?,?,?)", cal)
            c.executemany("INSERT OR REPLACE INTO mstop VALUES (?,?,?,?)",
                          [(r["stop_id"], (r.get("stop_name") or "").strip(), float(r.get("stop_lat") or 0), float(r.get("stop_lon") or 0)) for r in rows("stops.txt")])
            tr, tsn = [], []
            for r in rows("trips.txt"):
                tr.append((r["trip_id"], r["route_id"], r.get("service_id") or "", (r.get("trip_headsign") or "").strip(), (r.get("shape_id") or "").strip()))
                ts = (r.get("trip_short_name") or "").strip()
                if ts:
                    tsn.append((r["trip_id"], ts[:20]))
            c.executemany("INSERT OR REPLACE INTO mtrip(id,rid,sid,hs,shape) VALUES (?,?,?,?,?)", tr)
            c.executemany("INSERT OR REPLACE INTO mtsn VALUES (?,?)", tsn)  # srv-mav5: vonatszám (trip_short_name), ha a feed adja
            buf = []
            for r in rows("stop_times.txt"):
                try:
                    seq = int(r.get("stop_sequence") or 0)
                except ValueError:
                    continue
                a = _gtfs_secs(r.get("arrival_time") or "")
                dd = _gtfs_secs(r.get("departure_time") or "")
                buf.append((r["trip_id"], seq, r.get("stop_id") or "", a if a is not None else dd, dd if dd is not None else a))
                if len(buf) >= 20000:
                    c.executemany("INSERT INTO mst VALUES (?,?,?,?,?)", buf)
                    buf = []
            if buf:
                c.executemany("INSERT INTO mst VALUES (?,?,?,?,?)", buf)
            c.execute("CREATE INDEX mst_t ON mst(tid, seq)")
            c.execute("CREATE INDEX IF NOT EXISTS mst_stop ON mst(stop)")
            # menet-összegzés: első indulás, utolsó érkezés, végpontok, megállószám
            c.execute("""UPDATE mtrip SET
                dep=(SELECT dep FROM mst WHERE mst.tid=mtrip.id ORDER BY seq LIMIT 1),
                s0=(SELECT stop FROM mst WHERE mst.tid=mtrip.id ORDER BY seq LIMIT 1),
                arr=(SELECT arr FROM mst WHERE mst.tid=mtrip.id ORDER BY seq DESC LIMIT 1),
                s1=(SELECT stop FROM mst WHERE mst.tid=mtrip.id ORDER BY seq DESC LIMIT 1),
                n=(SELECT COUNT(*) FROM mst WHERE mst.tid=mtrip.id)""")
            nsh = 0
            if "shapes.txt" in names:
                cur_id, pts = None, []

                def flush(sid, p):
                    if not sid or len(p) < 2:
                        return 0
                    p.sort(key=lambda x: x[0])
                    q = _dp_simplify([[a, b] for _, a, b in p], MAV_SHAPE_TOL_M)
                    c.execute("INSERT OR REPLACE INTO mshape VALUES (?,?,?)", (sid, _poly_enc(q), len(q)))
                    return 1
                for r in rows("shapes.txt"):   # a fájl shape_id szerint rendezett → folyamos feldolgozás
                    try:
                        sid, q = r["shape_id"], (int(float(r.get("shape_pt_sequence") or 0)), float(r["shape_pt_lat"]), float(r["shape_pt_lon"]))
                    except (ValueError, KeyError):
                        continue
                    if sid != cur_id:
                        nsh += flush(cur_id, pts)
                        cur_id, pts = sid, []
                    pts.append(q)
                nsh += flush(cur_id, pts)
            c.execute("CREATE INDEX mroute_num ON mroute(num)")
            c.execute("CREATE INDEX mroute_short ON mroute(short)")
            c.execute("CREATE INDEX mtrip_rid ON mtrip(rid)")
            fi = {}
            if "feed_info.txt" in names:
                for r in rows("feed_info.txt"):
                    fi = {k: (v or "").strip() for k, v in r.items() if k}
                    break
            cnt = {k: c.execute("SELECT COUNT(*) FROM " + t).fetchone()[0] for k, t in
                   (("routes", "mroute"), ("trips", "mtrip"), ("stops", "mstop"), ("stop_times", "mst"), ("services", "mcal"))}
            cnt["shapes"] = nsh
            c.executemany("INSERT OR REPLACE INTO mmeta VALUES (?,?)", [("ver", MAV_DB_VER), ("feed_version", fi.get("feed_version", "")),
                                                                         ("valid_from", fi.get("feed_start_date", "")), ("valid_to", fi.get("feed_end_date", ""))])
        conn.commit()
        return {"counts": cnt, "feed_version": fi.get("feed_version", ""), "valid_from": fi.get("feed_start_date", ""), "valid_to": fi.get("feed_end_date", "")}
    finally:
        conn.close()


def _mav_note(err: str) -> None:
    m = mav_meta()
    m["checked_at"] = now_ms()
    m["last_result"] = "error"
    m["last_error"] = err
    try:
        MAV_DIR.mkdir(parents=True, exist_ok=True)
        _json_write_atomic(MAV_GTFS_META, m)
    except Exception:
        pass


def _mav_redact(s: str) -> str:
    u, pw = mav_creds()
    s = redact(s or "")
    if pw:
        s = s.replace(pw, "[redacted]").replace(urllib.parse.quote(pw, safe=""), "[redacted]")
    return s


def mav_update(force: bool = False) -> bool:
    """Napi letöltés basic auth-tal; ellenőrzés + indexépítés után atomi csere. A hitelesítő adat csak a kérés fejlécében él."""
    import base64
    import hashlib
    import shutil
    if _MAV_RUN["busy"]:
        return False
    _MAV_RUN["busy"] = True
    MAV_DIR.mkdir(parents=True, exist_ok=True)
    part = MAV_DIR / "gtfsMavMenetrend.zip.part"
    db_tmp = MAV_DIR / "mav_index.sqlite.tmp"
    old = mav_meta()
    t0 = now()
    try:
        u, pw = mav_creds()
        is_file = MAV_GTFS_URL.startswith("file:")
        if not is_file and not (u and pw):
            log("mav_gtfs_skip no_credentials (MAV_GTFS_USER / MAV_GTFS_PASSWORD nincs beállítva)")
            _mav_note("no_credentials")
            return False
        try:
            free = shutil.disk_usage(MAV_DIR).free
            if free < MAV_MIN_FREE_BYTES:
                log("mav_gtfs_skip low_disk free_mb=%s" % (free // (1 << 20)))
                _mav_note("low_disk")
                return False
        except Exception:
            pass
        hdr = {"User-Agent": VOLAN_UA, "Accept": "application/zip"}
        if u and pw and not is_file:
            hdr["Authorization"] = "Basic " + base64.b64encode((u + ":" + pw).encode("utf-8")).decode("ascii")

        class _NoAuthRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, headers, newurl):   # más hostra az Authorization ne menjen át
                nr = super().redirect_request(req, fp, code, msg, headers, newurl)
                if nr is not None and urllib.parse.urlparse(newurl).netloc != urllib.parse.urlparse(req.full_url).netloc:
                    nr.headers.pop("Authorization", None)
                    nr.unredirected_hdrs.pop("Authorization", None)
                return nr
        opener = urllib.request.build_opener(_NoAuthRedirect)
        h = hashlib.sha256()
        size = 0
        try:
            resp = opener.open(urllib.request.Request(MAV_GTFS_URL, headers=hdr), timeout=90)
        except urllib.error.HTTPError as e:
            if e.code in (401, 403):
                log("mav_gtfs_error auth_failed http=%s" % e.code)
                _mav_note("auth_failed")
                return False
            raise
        with resp, open(part, "wb") as f:
            while True:
                b = resp.read(1 << 20)
                if not b:
                    break
                size += len(b)
                if size > MAV_GTFS_MAX_BYTES:
                    raise RuntimeError("gtfs_too_large")
                h.update(b)
                f.write(b)
        sha = h.hexdigest()
        dl_sec = round(now() - t0, 1)
        if not force and sha == old.get("sha256") and _mav_ready() and _mav_has_tsn():
            old.update({"checked_at": now_ms(), "last_result": "unchanged", "last_error": None})
            _json_write_atomic(MAV_GTFS_META, old)
            log("mav_gtfs unchanged size=%s sec=%s" % (size, dl_sec))
            return True
        info = _mav_build_index(part, db_tmp)
        with _MAV_LOCK:
            os.replace(part, MAV_GTFS_ZIP)
            os.replace(db_tmp, MAV_GTFS_DB)
            meta = {"source": "mavcsoport" if MAV_GTFS_URL.startswith("http") else "local", "downloaded_at": now_ms(), "checked_at": now_ms(),
                    "last_result": "updated", "last_error": None, "size": size, "sha256": sha, "download_sec": dl_sec,
                    "index_sec": round(now() - t0 - dl_sec, 1)}
            meta.update(info)
            _json_write_atomic(MAV_GTFS_META, meta)
        c = info["counts"]
        log("mav_gtfs updated size=%s routes=%s trips=%s stops=%s shapes=%s sec=%s" % (size, c["routes"], c["trips"], c["stops"], c["shapes"], round(now() - t0, 1)))
        return True
    except Exception as e:
        log("mav_gtfs_error err=%s %s" % (type(e).__name__, _mav_redact(str(e))[:120]))
        _mav_note(type(e).__name__)
        return False
    finally:
        _MAV_RUN["busy"] = False
        for p in (part, db_tmp):
            try:
                if p.exists():
                    p.unlink()
            except Exception:
                pass


def mav_worker() -> None:
    """Saját szál: MAV GTFS naponta (KT_MAV_GTFS_AT, Budapest) + induláskor, ha hiányzik / >24 óra."""
    assert STATE is not None
    if not mav_net_enabled():
        log("mav_worker off (mock or KT_MAV_DISABLE)")
        return
    if STATE.stop.wait(float(os.environ.get("KT_MAV_START_DELAY", "40"))):
        return
    try:
        hh, mm = [int(x) for x in MAV_GTFS_AT.split(":", 1)]
    except Exception:
        hh, mm = 4, 30
    last_day = ""
    m = mav_meta()
    th: Optional[threading.Thread] = None
    if not _mav_ready() or now_ms() - int(m.get("downloaded_at") or 0) > MAV_GTFS_MAX_AGE * 1000:
        th = threading.Thread(target=mav_update, kwargs={"force": not _mav_ready()}, name="kt-mav-gtfs", daemon=True)
        th.start()
    bt = bud_now()
    if bt.tm_hour * 60 + bt.tm_min >= hh * 60 + mm:
        last_day = time.strftime("%Y-%m-%d", bt)
    while not STATE.stop.is_set():
        try:
            bt = bud_now()
            day = time.strftime("%Y-%m-%d", bt)
            if day != last_day and bt.tm_hour * 60 + bt.tm_min >= hh * 60 + mm:
                last_day = day
                if th is None or not th.is_alive():
                    th = threading.Thread(target=mav_update, name="kt-mav-gtfs", daemon=True)
                    th.start()
        except Exception:
            log("mav_worker_error " + _mav_redact(traceback.format_exc().splitlines()[-1]))
        STATE.stop.wait(30)


def _mav_db() -> Optional[sqlite3.Connection]:
    if not _mav_ready():
        return None
    return sqlite3.connect("file:%s?mode=ro" % urllib.parse.quote(str(MAV_GTFS_DB)), uri=True, timeout=5)


def _mav_nodata() -> tuple[int, dict[str, Any]]:
    st = mav_health()
    code = "NO_CREDENTIALS" if "no-credentials" in st else ("AUTH_FAILED" if "auth-failed" in st else "NO_DATA")
    return 503, {"status": code, "mav_gtfs": st, "text": {"NO_CREDENTIALS": "mav gtfs credentials not configured on the server",
                                                          "AUTH_FAILED": "mav gtfs download rejected (credentials)",
                                                          "NO_DATA": "mav gtfs not downloaded yet"}[code]}


def _mav_ymd(params: dict[str, list[str]]) -> str:
    d = (first(params, "date") or "").strip()
    if re.fullmatch(r"\d{8}", d):
        return d
    return time.strftime("%Y%m%d", bud_now())


def _mav_active_sids(conn: sqlite3.Connection, ymd: str) -> set:
    try:
        wd = time.strptime(ymd, "%Y%m%d").tm_wday
    except ValueError:
        return set()
    bit = 1 << wd
    return {r[0] for r in conn.execute("SELECT sid FROM mcal WHERE d0<=? AND d1>=? AND (days & ?)!=0", (ymd, ymd, bit))}


def _mav_trip_head(conn: sqlite3.Connection, row: Any, sn: dict) -> dict[str, Any]:
    tid, rid, sid, hs, shape, dep, arr, s0, s1, n, ag, short, long_, kind, num, name, typ, color = row
    return {"tid": tid, "rid": rid, "num": num or "", "kind": kind or "", "name": name or "", "line": short or "",
            "label": " ".join(x for x in ((kind + " " + num).strip() if num else "", short, name) if x) or long_ or tid,
            "from": sn.get(s0, ""), "to": sn.get(s1, "") or hs, "hs": hs or "", "dep": dep, "arr": arr, "n": n,
            "agency": ag, "bus": typ == 3, "color": color or "", "shape": bool(shape)}


_MAV_TRIP_SQL = ("SELECT t.id,t.rid,t.sid,t.hs,t.shape,t.dep,t.arr,t.s0,t.s1,t.n,COALESCE(a.name,''),r.short,r.long,r.kind,r.num,r.name,r.typ,r.color "
                 "FROM mtrip t JOIN mroute r ON r.id=t.rid LEFT JOIN magency a ON a.id=r.ag ")


def mav_search(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    conn = _mav_db()
    if conn is None:
        return _mav_nodata()
    try:
        q = (first(params, "q") or "").strip()
        if not q or len(q) > 40:
            return 400, {"status": "BAD_REQUEST", "text": "q required (train number or line)"}
        ymd = _mav_ymd(params)
        lim = _int_param(params, "limit", 40, 1, 100)
        act = _mav_active_sids(conn, ymd)
        digits = re.findall(r"\d+", q)
        letters = re.sub(r"[\d\s]+", " ", q).strip()
        rids: list = []
        how = ""
        sh = conn.execute("SELECT id FROM mroute WHERE lower(short)=lower(?)", (q.replace(" ", ""),)).fetchall()
        if sh:   # vonal (S60, Z72, G43, IR85 …) elsőként
            rids, how = [r[0] for r in sh], "line"
        if not rids and digits and len(digits) == 1 and re.fullmatch(r"(?:[^\W\d_][\w.]*\s*)?\d+", q, re.UNICODE):
            num = digits[0]
            cand = conn.execute("SELECT id,kind,short FROM mroute WHERE num=?", (num,)).fetchall()
            if letters:
                lf = _mav_fold(letters)
                cand = [r for r in cand if _mav_fold(r[1]) == lf or _mav_fold(r[2]) == lf]
            if cand:
                rids, how = [r[0] for r in cand], "num"
        if not rids and len(q) >= 3:
            qf = "%" + _mav_fold(q) + "%"
            rids, how = [r[0] for r in conn.execute("SELECT id FROM mroute WHERE nf LIKE ? LIMIT 3000", (qf,))], "name"
        out = []
        tot = other = 0
        if rids:
            marks = ",".join("?" * len(rids))
            rows = conn.execute(_MAV_TRIP_SQL + "WHERE t.rid IN (" + marks + ") ORDER BY t.dep", rids).fetchall()
            other = len(rows)
            rows = [r for r in rows if r[2] in act]
            other -= len(rows)
            tot = len(rows)
            rows = rows[:lim]
            sids = {r[7] for r in rows} | {r[8] for r in rows}
            sn = {}
            if sids:
                m2 = ",".join("?" * len(sids))
                sn = {a: b for a, b in conn.execute("SELECT id,name FROM mstop WHERE id IN (" + m2 + ")", list(sids))}
            out = [_mav_trip_head(conn, r, sn) for r in rows]
        return 200, {"status": "OK", "now": now_ms(), "date": ymd, "q": q, "match": how, "total": tot, "other_days": other, "trips": out}
    finally:
        conn.close()


def mav_trip(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    conn = _mav_db()
    if conn is None:
        return _mav_nodata()
    try:
        tid = (first(params, "tid") or "").strip()
        if not tid or len(tid) > 64:
            return 400, {"status": "BAD_REQUEST", "text": "tid required"}
        r = conn.execute(_MAV_TRIP_SQL + "WHERE t.id=?", (tid,)).fetchone()
        if not r:
            return 404, {"status": "NOT_FOUND", "text": "unknown trip"}
        ymd = _mav_ymd(params)
        st = conn.execute("SELECT s.stop,COALESCE(p.name,''),p.lat,p.lon,s.arr,s.dep FROM mst s LEFT JOIN mstop p ON p.id=s.stop WHERE s.tid=? ORDER BY s.seq", (tid,)).fetchall()
        sn = {x[0]: x[1] for x in st}
        head = _mav_trip_head(conn, r, sn)
        shp = conn.execute("SELECT p FROM mshape WHERE id=?", (r[4],)).fetchone() if r[4] else None
        return 200, {"status": "OK", "now": now_ms(), "date": ymd, "active": r[2] in _mav_active_sids(conn, ymd), "trip": head,
                     "stops": [[a, b, c, d, e, f] for a, b, c, d, e, f in st], "shape": shp[0] if shp else None}
    finally:
        conn.close()


_MAV_STOP_IDX = {"ok": False}
_MAV_STOP_LOCK = threading.Lock()
_MAV_DEP_SQL = (
    "SELECT t.id,t.rid,t.sid,t.hs,t.shape,t.dep,t.arr,t.s0,t.s1,t.n,COALESCE(a.name,''),r.short,r.long,r.kind,r.num,r.name,r.typ,r.color,"
    "s.dep,s.arr,s.stop,s.seq "
    "FROM mst s JOIN mtrip t ON t.id=s.tid JOIN mroute r ON r.id=t.rid LEFT JOIN magency a ON a.id=r.ag "
    "WHERE s.stop IN ({marks}) AND s.dep IS NOT NULL"
)


def _mav_dist_m(a_lat: float, a_lon: float, b_lat: float, b_lon: float) -> float:
    r = math.pi / 180.0
    x = (b_lon - a_lon) * r * math.cos((a_lat + b_lat) / 2.0 * r)
    y = (b_lat - a_lat) * r
    return math.sqrt(x * x + y * y) * 6371000.0


def _mav_norm_stop(s: str) -> str:
    t = fold(s)
    for suf in (" vasutallomas", " palyaudvar", " railway station", " train station"):
        if t.endswith(suf):
            t = t[:-len(suf)].rstrip()
    return " ".join(t.split())


def _mav_name_hit(q: str, nm: str) -> bool:
    a, b = _mav_norm_stop(q), _mav_norm_stop(nm)
    if not a or not b:
        return False
    if a == b or a.replace(" ", "").replace("-", "") == b.replace(" ", "").replace("-", ""):
        return True
    return b.startswith(a + " ") or b.startswith(a + "-")


def _mav_ensure_stop_index() -> None:
    if _MAV_STOP_IDX["ok"] or not _mav_ready():
        return
    with _MAV_STOP_LOCK:
        if _MAV_STOP_IDX["ok"] or not _mav_ready():
            return
        try:
            conn = sqlite3.connect(str(MAV_GTFS_DB), timeout=10)
            try:
                conn.execute("CREATE INDEX IF NOT EXISTS mst_stop ON mst(stop)")
                conn.commit()
            finally:
                conn.close()
            _MAV_STOP_IDX["ok"] = True
        except Exception:
            log("mav_index_mst_stop " + _mav_redact((traceback.format_exc().splitlines() or [""])[-1]))


def _mav_float(params: dict[str, list[str]], name: str) -> Optional[float]:
    v = (first(params, name) or "").strip().replace(",", ".")
    if not v:
        return None
    try:
        x = float(v)
    except ValueError:
        return None
    if not math.isfinite(x):
        return None
    return x


def _mav_find_stops(conn: sqlite3.Connection, name: str, lat: Optional[float], lon: Optional[float]) -> list:
    rows = conn.execute("SELECT id,name,lat,lon FROM mstop").fetchall()
    named = [r for r in rows if name and _mav_name_hit(name, r[1] or "")]
    have_ll = lat is not None and lon is not None
    if named:
        if have_ll:
            named = sorted(named, key=lambda r: _mav_dist_m(lat, lon, float(r[2] or 0), float(r[3] or 0)))
            best = named[0]
            d0 = _mav_dist_m(lat, lon, float(best[2] or 0), float(best[3] or 0))
            if d0 <= 1500:
                return [r for r in named if _mav_dist_m(float(best[2] or 0), float(best[3] or 0), float(r[2] or 0), float(r[3] or 0)) <= 400]
        return named
    if have_ll:
        near = []
        for r in rows:
            if r[2] is None or r[3] is None:
                continue
            d = _mav_dist_m(lat, lon, float(r[2]), float(r[3]))
            if d <= 100:
                near.append((d, r))
        near.sort(key=lambda x: x[0])
        return [r for _, r in near]
    return []


def mav_departures(params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    """Állomási indulók a vasúti GTFS-ből (név + koordináta, adott nap aktív service, időrend, limit)."""
    conn = _mav_db()
    if conn is None:
        return _mav_nodata()
    try:
        _mav_ensure_stop_index()
        name = (first(params, "name") or "").strip()
        if len(name) > 80:
            return 400, {"status": "BAD_REQUEST", "text": "name too long"}
        lat, lon = _mav_float(params, "lat"), _mav_float(params, "lon")
        if not name and (lat is None or lon is None):
            return 400, {"status": "BAD_REQUEST", "text": "name or lat+lon required"}
        ymd = _mav_ymd(params)
        lim = _int_param(params, "limit", 40, 1, 100)
        frm = _int_param(params, "from", 0, 0, 172800)  # srv-mav4: csak az ennél (mp, éjféltől) nem korábbi indulások
        found = _mav_find_stops(conn, name, lat, lon)
        if not found:
            return 200, {"status": "OK", "now": now_ms(), "date": ymd, "name": name, "match": "none",
                         "lat": lat, "lon": lon, "stops": [], "total": 0, "trips": []}
        how = "name+coord" if name and lat is not None and lon is not None else ("name" if name else "coord")
        ids = [r[0] for r in found]
        act = _mav_active_sids(conn, ymd)
        try:  # srv-mav5: az előző nap 24:00 utáni indulásai a kért napon (dep - 86400)
            prev_ymd = time.strftime("%Y%m%d", time.localtime(time.mktime(time.strptime(ymd, "%Y%m%d")) - 12 * 3600))
        except (ValueError, OverflowError):
            prev_ymd = ""
        act_prev = _mav_active_sids(conn, prev_ymd) if prev_ymd else set()
        has_tsn = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='mtsn'").fetchone() is not None
        sql = _MAV_DEP_SQL.format(marks=",".join("?" * len(ids)))
        rows = conn.execute(sql, ids).fetchall()
        sids = {r[7] for r in rows} | {r[8] for r in rows}
        sn: dict[str, str] = {}
        if sids:
            m2 = ",".join("?" * len(sids))
            sn = {a: b for a, b in conn.execute("SELECT id,name FROM mstop WHERE id IN (" + m2 + ")", list(sids))}
        items = []
        for row in rows:
            head_row = row[:18]
            sdep, sarr, sstop = row[18], row[19], row[20]
            if sdep is None:
                continue
            if sstop == head_row[8]:  # a viszonylat utolsó megállója: csak érkezés
                continue
            for prevday, d in ((False, int(sdep)), (True, int(sdep) - 86400)):
                if prevday:
                    if d < 0 or head_row[2] not in act_prev:
                        continue
                elif head_row[2] not in act:
                    continue
                if d < frm:
                    continue
                head = _mav_trip_head(conn, head_row, sn)
                head["dep"] = d
                if prevday:
                    head["prevday"] = True
                items.append(head)
        items.sort(key=lambda t: (t["dep"], t.get("tid") or ""))
        tot = len(items)
        out = items[:lim]
        if has_tsn and out:
            tids = list({t["tid"] for t in out})
            tm = {a: b for a, b in conn.execute("SELECT tid,tsn FROM mtsn WHERE tid IN (" + ",".join("?" * len(tids)) + ")", tids)}
            for t in out:
                t["tsn"] = tm.get(t["tid"], "")
        return 200, {"status": "OK", "now": now_ms(), "date": ymd, "name": name, "match": how,
                     "lat": lat, "lon": lon, "from": frm,
                     "stops": [{"id": a, "name": b, "lat": c, "lon": d} for a, b, c, d in found],
                     "total": tot, "trips": out}
    finally:
        conn.close()


def mav_status() -> dict[str, Any]:
    m = mav_meta()
    keep = ("source", "downloaded_at", "checked_at", "last_result", "last_error", "size", "sha256", "download_sec", "index_sec",
            "valid_from", "valid_to", "feed_version", "counts")
    u, pw = mav_creds()
    return {"status": "OK", "now": now_ms(), "mav_gtfs": mav_health(), "enabled": mav_net_enabled(), "credentials": bool(u and pw),
            "schedule": {"daily_at": MAV_GTFS_AT + " Europe/Budapest"}, "gtfs": ({k: m.get(k) for k in keep} if m else None), "ready": _mav_ready()}



class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        try:
            msg = fmt % args
        except Exception:
            msg = fmt
        log("http %s %s" % (self.address_string(), redact(msg)))

    def _cors(self) -> None:
        origin = (self.headers.get("Origin") or "").strip()
        allowed = {"https://cs2z.github.io", "http://127.0.0.1:8787", "http://localhost:8787"}
        host = (os.environ.get("KT_HOST") or "").strip()
        extra_hosts = (os.environ.get("KT_HOST_EXTRA") or "").strip()
        for h in [host] + [x.strip() for x in extra_hosts.split(",") if x.strip()]:
            allowed.add("https://" + h)
            allowed.add("http://" + h)
        for o in (os.environ.get("KT_CORS_ORIGINS") or "").split(","):
            o = o.strip()
            if o:
                allowed.add(o)
        if origin in allowed:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")
        self.send_header("Access-Control-Allow-Methods", "GET, PUT, POST, OPTIONS")
        self.send_header(
            "Access-Control-Allow-Headers",
            "X-KT-Token, X-KT-Client, X-KT-Session, Authorization, Content-Type, Accept",
        )
        self.send_header("Access-Control-Expose-Headers", "X-KT-Cache, X-KT-Stale, X-KT-Age")
        self.send_header("Access-Control-Max-Age", "86400")

    def do_OPTIONS(self) -> None:  # noqa: N802
        self.send_response(204)
        self._cors()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802
        assert STATE is not None
        try:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            params = parse_qs_multi(parsed.query or "")
            if path == "/health":
                return self._send_health()
            tok = extract_token(self, params)
            if not authorized(tok):
                return self._send_json(401, {"status": "UNAUTHORIZED", "text": "missing or invalid token"})
            if ACCT_LOGIN_REQUIRED and path != "/auth" and not path.startswith("/acct/") and not acct_session_ok(self):  # v2.91 login-gate
                return self._send_json(401, {"status": "NO_SESSION", "text": "bejelentkezés szükséges"})
            STATE.mark_client()
            cid = client_id_of(self)
            # path csoportosítás statisztikához
            sp = path
            if path.startswith("/api/"):
                sp = path.rsplit("/", 1)[-1] or path
            elif path.startswith("/sync/"):
                sp = "/sync"
            STATE.stats.add_client(sp, cid)

            if path == "/auth":
                return self._send_json(200, {"status": "OK", "now": now_ms(), "features": SERVER_FEATURES, "login_required": ACCT_LOGIN_REQUIRED})
            if path.startswith("/sync/"):
                return self._sync_get(path[len("/sync/"):], params)
            if path.startswith("/acct/"):  # v2.91 KKMD-250
                return self._acct(path, params, b"")

            if path == "/stats":
                return self._send_stats()
            if path == "/fleet":
                return self._send_fleet(params)
            if path == "/history":
                return self._send_history(params)
            if path == "/lastknown":
                return self._send_lastknown(params)
            if path == "/offline":
                return self._send_offline(params)
            if path == "/depots":  # KKMD-4
                return self._send_json(200, {"status": "OK", "now": now_ms(), "depots": ktdepot.list_depots(STATE.db, STATE.db_lock)})
            if path == "/depot/candidates":
                return self._send_json(200, {"status": "OK", "now": now_ms(), "candidates": ktdepot.list_candidates(STATE.db, STATE.db_lock)})
            # srv-volan1: Volán GTFS + MÁVINFORM (csak olvasás)
            if path == "/api/volan/gtfs/status":
                return self._send_json(200, volan_status())
            if path == "/api/volan/routes":
                return self._send_json(*volan_routes(params))
            if path == "/api/volan/stops":
                return self._send_json(*volan_stops(params))
            if path == "/api/volan/map":  # srv-volan3 (KKMD-34)
                return self._send_json(*volan_map(params))
            if path == "/api/volan/departures":
                return self._send_json(*volan_departures(params))
            if path == "/api/volan/trip":  # srv-volan4
                return self._send_json(*volan_trip(params))
            if path == "/api/volan/line":  # srv-line1 (v2.04)
                return self._send_json(*volan_line(params))
            if path == "/api/mav/search":  # srv-mav1
                return self._send_json(*mav_search(params))
            if path == "/api/mav/trip":  # srv-mav1
                return self._send_json(*mav_trip(params))
            if path == "/api/mav/status":  # srv-mav1
                return self._send_json(200, mav_status())
            if path == "/api/mav/departures":  # srv-mav3
                return self._send_json(*mav_departures(params))
            if path == "/api/mavinform":
                return self._send_json(*mavinform_query(params))
            if path == "/api/utinform":  # srv-utinform1 (v2.86)
                return self._send_json(*utinform_query(params))

            if path == "/api/bkk/stopday":  # v2.88 KKMD-255
                return self._send_stopday(params)
            if path == "/api/forda-log":  # v3.17 KKMD-318
                assert FORDA_LOG is not None
                qdate = (params.get("date") or [""])[0].strip()
                if qdate and not FORDA_DATE_RE.match(qdate):
                    return self._send_json(400, {"status": "ERROR", "text": "invalid date"})
                return self._send_json(200, FORDA_LOG.get_day(qdate or None))
            futar_ep = match_futar(path)
            if futar_ep:
                return self._proxy_futar(futar_ep, params)
            rt_name = match_gtfsrt(path)
            if rt_name:
                return self._proxy_gtfsrt(rt_name)
            return self._send_json(404, {"status": "NOT_FOUND", "text": "unknown path"})
        except Exception:
            log("handler_error " + redact(traceback.format_exc().splitlines()[-1]))
            try:
                self._send_json(500, {"status": "ERROR", "text": "internal error"})
            except Exception:
                pass

    def do_PUT(self) -> None:  # noqa: N802
        self._write()

    def do_POST(self) -> None:  # noqa: N802
        self._write()

    def _write(self) -> None:
        assert STATE is not None
        try:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            params = parse_qs_multi(parsed.query or "")
            try:
                n = int(self.headers.get("Content-Length") or "0")
            except ValueError:
                n = -1
            if n < 0 or n > SYNC_MAX_BYTES + 8192:
                self.close_connection = True
                return self._send_json(413, {"status": "TOO_LARGE", "text": "body too large"})
            raw = self.rfile.read(n) if n else b""
            tok = extract_token(self, params)
            if not authorized(tok):
                return self._send_json(401, {"status": "UNAUTHORIZED", "text": "missing or invalid token"})
            if ACCT_LOGIN_REQUIRED and not path.startswith("/acct/") and not acct_session_ok(self):  # v2.91 login-gate
                return self._send_json(401, {"status": "NO_SESSION", "text": "bejelentkezés szükséges"})
            if path in ("/depot/approve", "/depot/rename", "/depot/delete"):  # KKMD-4 (tokenes írás)
                STATE.mark_client()
                try:
                    body = json.loads(raw.decode("utf-8") or "{}")
                except Exception:
                    return self._send_json(400, {"status": "ERROR", "text": "invalid json"})
                if not isinstance(body, dict):
                    return self._send_json(400, {"status": "ERROR", "text": "invalid json"})
                code, obj = ktdepot.write(STATE.db, STATE.db_lock, path, body, now_ms())
                log("depot_write path=%s code=%s" % (path, code))
                return self._send_json(code, obj)
            if path.startswith("/acct/"):  # v2.91 KKMD-250
                STATE.mark_client()
                return self._acct(path, params, raw)
            if path == "/api/forda-log":  # v3.17 KKMD-318
                assert FORDA_LOG is not None
                STATE.mark_client()
                STATE.stats.add_client("/api/forda-log:post", client_id_of(self))
                try:
                    body = json.loads(raw.decode("utf-8") or "{}")
                except Exception:
                    return self._send_json(400, {"status": "ERROR", "text": "invalid json"})
                if not isinstance(body, dict) or not isinstance(body.get("items"), list):
                    return self._send_json(400, {"status": "ERROR", "text": "items list required"})
                qdate = str(body.get("date") or "").strip()
                if qdate and not FORDA_DATE_RE.match(qdate):
                    return self._send_json(400, {"status": "ERROR", "text": "invalid date"})
                day, accepted, updated_at = FORDA_LOG.record_batch(body["items"], date=qdate or None)
                return self._send_json(200, {"status": "OK", "date": day, "accepted": accepted, "updatedAt": updated_at})
            if not path.startswith("/sync/"):
                return self._send_json(404, {"status": "NOT_FOUND", "text": "unknown path"})
            STATE.mark_client()
            STATE.stats.add_client("/sync:put", client_id_of(self))
            sid = path[len("/sync/"):]
            if not SYNC_ID_RE.match(sid):
                return self._send_json(400, {"status": "ERROR", "text": "invalid sync id"})
            try:
                body = json.loads(raw.decode("utf-8") or "{}")
            except Exception:
                return self._send_json(400, {"status": "ERROR", "text": "invalid json"})
            if not isinstance(body, dict):
                return self._send_json(400, {"status": "ERROR", "text": "invalid json"})
            assert SYNC is not None
            try:
                rev, data, changed = SYNC.merge(sid, body.get("data"))
            except SyncError as e:
                return self._send_json(e.code, {"status": e.status, "text": e.text, "now": now_ms()})
            self._send_json(200, {"status": "OK", "rev": rev, "now": now_ms(), "changed": changed, "data": data})
        except Exception:
            log("handler_error " + redact(traceback.format_exc().splitlines()[-1]))
            try:
                self._send_json(500, {"status": "ERROR", "text": "internal error"})
            except Exception:
                pass

    def _acct(self, path: str, params: dict[str, list[str]], raw: bytes) -> None:
        """v2.91 KKMD-250: fiók-végpontok. GET: /acct/status, /acct/me, /acct/users (admin). POST: /acct/register, /acct/login,
        /acct/logout, /acct/reset, /acct/password, /acct/delete, /acct/invite (admin), /acct/disable (admin). Kód, jelszó, token nem kerül naplóba."""
        assert ACCT is not None
        ip = self.client_address[0] if self.client_address else "?"
        if ip in ("127.0.0.1", "::1"):
            fwd = (self.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
            if fwd:
                ip = fwd[:64]
        post = self.command in ("POST", "PUT")
        body: dict[str, Any] = {}
        if post:
            try:
                body = json.loads(raw.decode("utf-8") or "{}")
            except Exception:
                return self._send_json(400, {"status": "ERROR", "text": "invalid json"})
            if not isinstance(body, dict):
                return self._send_json(400, {"status": "ERROR", "text": "invalid json"})
        name = path[len("/acct/"):]
        sess = (self.headers.get("X-KT-Session") or "").strip()
        try:
            if not post and name == "status":
                return self._send_json(200, {"status": "OK", "now": now_ms(), "accounts": True, "has_admin": ACCT.has_admin(), "consent_ver": ACCT_CONSENT_VER,
                                            "login_required": ACCT_LOGIN_REQUIRED, "pw_min": ACCT_PW_MIN, "pw_max": ACCT_PW_MAX})
            if post and name == "register":
                return self._send_json(200, dict(status="OK", now=now_ms(), **ACCT.register(body, ip)))
            if post and name == "login":
                return self._send_json(200, dict(status="OK", now=now_ms(), **ACCT.login(body, ip)))
            if post and name == "reset":
                return self._send_json(200, dict(status="OK", now=now_ms(), **ACCT.reset(body, ip)))
            u = ACCT.session_user(sess)
            if u is None:
                return self._send_json(401, {"status": "NO_SESSION", "text": "nincs bejelentkezve"})
            if not post and name == "me":
                return self._send_json(200, {"status": "OK", "now": now_ms(), "user": u["user"], "sync_id": u["sync_id"]})
            if post and name == "logout":
                ACCT.logout(sess)
                return self._send_json(200, {"status": "OK", "now": now_ms()})
            if post and name == "password":  # (Zoltán 18:49, 3.) saját jelszó módosítása
                ACCT.change_password(int(u["id"]), sess, body, ip)
                return self._send_json(200, {"status": "OK", "now": now_ms()})
            if post and name == "delete":  # (Zoltán 18:49, 4.) saját fiók törlése (+ munkamenetek, fiókonkénti szinkron-adat)
                sid = ACCT.delete_self(int(u["id"]), body, ip)
                if SYNC is not None and sid:
                    with SYNC.lock:
                        SYNC.conn.execute("DELETE FROM sync_doc WHERE id=?", (sid,))
                        SYNC.conn.commit()
                        SYNC.last_put.pop(sid, None)
                return self._send_json(200, {"status": "OK", "now": now_ms()})
            if u["user"]["role"] != "admin":
                return self._send_json(403, {"status": "FORBIDDEN", "text": "csak rendszergazda"})
            if not post and name == "users":
                return self._send_json(200, {"status": "OK", "now": now_ms(), "users": ACCT.users()})
            if post and name == "invite":
                code, exp = ACCT.make_invite(str(body.get("role") or "user"), u["user"]["name"])
                log("acct_invite role=%s" % (body.get("role") or "user"))
                return self._send_json(200, {"status": "OK", "now": now_ms(), "invite": code, "expires": exp})
            if post and name == "disable":
                ACCT.set_disabled(str(body.get("username") or ""), bool(body.get("disabled")), u["user"]["name"])
                return self._send_json(200, {"status": "OK", "now": now_ms(), "users": ACCT.users()})
            return self._send_json(404, {"status": "NOT_FOUND", "text": "unknown path"})
        except AcctError as e:
            return self._send_json(e.code, {"status": e.status, "text": e.text, "now": now_ms()})

    def _sync_get(self, sid: str, params: dict[str, list[str]]) -> None:
        if not SYNC_ID_RE.match(sid):
            return self._send_json(400, {"status": "ERROR", "text": "invalid sync id"})
        assert SYNC is not None
        rev, data, updated = SYNC.get(sid)
        try:
            known = int(first(params, "rev") or "-1")
        except ValueError:
            known = -1
        if rev and known == rev:
            return self._send_json(200, {"status": "OK", "rev": rev, "now": now_ms(), "unchanged": True})
        self._send_json(200, {"status": "OK", "rev": rev, "now": now_ms(), "updated": updated or None, "data": data})

    def _send(self, code: int, body: bytes, ctype: str, extra: Optional[dict[str, str]] = None) -> None:
        self.send_response(code)
        self._cors()
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        if extra:
            for k, v in extra.items():
                self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, code: int, obj: Any, extra: Optional[dict[str, str]] = None) -> None:
        raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._send(code, raw, "application/json; charset=utf-8", extra)

    def _cache_headers(self, status: str, stale: bool, age: Optional[float] = None) -> dict[str, str]:
        h = {"X-KT-Cache": status, "X-KT-Stale": "1" if stale else "0"}
        if age is not None:
            h["X-KT-Age"] = str(int(age))
        return h

    def _send_health(self) -> None:
        assert STATE is not None
        snap = STATE.fleet.snapshot()
        bo = STATE.backoff.info()
        self._send_json(
            200,
            {
                "ok": True,
                "uptime_sec": int(now() - STATE.started_at),
                "fleet_ok": snap["ok"],
                "fleet_n": len(snap["list"]) if snap["ok"] else 0,
                "fleet_age_sec": int(snap["age"] or -1) if snap["fetched_at"] else None,
                "fleet_mode": snap["mode"] or None,
                "poll_interval_sec": STATE.poll_interval,
                "backoff": bo,
                "key_configured": bool(STATE.api_key),
                "mav-gtfs": mav_health(),
                "utinform": utinform_health(),
                "sched_cache": STATE.sched.info(),  # v2.88 KKMD-255
                "features": SERVER_FEATURES,
            },
        )

    def _send_stats(self) -> None:
        assert STATE is not None
        # aktuális perc (még nem lezárt) + előzmény
        with STATE.stats.lock:
            cur_bkk = dict(STATE.stats.bkk)
            cur_client = dict(STATE.stats.client)
            hit = STATE.stats.cache_hit
            stale = STATE.stats.cache_stale
            miss = STATE.stats.cache_miss
            infl = STATE.stats.inflight_join
            lim = STATE.stats.limit_exceeded
            unique = sum(1 for t in STATE.stats.clients.values() if now() - t < 60)
        looked = hit + stale + miss
        snap = STATE.fleet.snapshot()
        self._send_json(
            200,
            {
                "current_partial_minute": {
                    "bkk": sum(cur_bkk.values()),
                    "bkk_by_endpoint": cur_bkk,
                    "client": sum(cur_client.values()),
                    "client_by_path": cur_client,
                    "cache_hit": hit,
                    "cache_stale": stale,
                    "cache_miss": miss,
                    "inflight_join": infl,
                    "cache_hit_ratio": (round((hit + stale) / looked, 3) if looked else None),
                    "unique_clients_60s": unique,
                    "limit_exceeded": lim,
                    "second_in_minute": int(time.time() % 60),
                },
                "recent_minutes": STATE.stats.recent(60),
                "fleet": {
                    "ok": snap["ok"],
                    "n": len(snap["list"]) if snap["ok"] else 0,
                    "age_sec": int(snap["age"] or -1) if snap["fetched_at"] else None,
                    "mode": snap["mode"],
                    "notes": snap["notes"],
                },
                "poll_interval_sec": STATE.poll_interval,
                "backoff": STATE.backoff.info(),
                "uptime_sec": int(now() - STATE.started_at),
            },
        )

    def _send_fleet(self, params: Optional[dict[str, list[str]]] = None) -> None:
        assert STATE is not None
        # KKMD-18: /fleet?extra=1 → csak az idegen rendszámú Volán buszok (az előtagos lekérdezések ezeket nem adják vissza)
        only_extra = (first(params or {}, "extra") or "") in ("1", "true")
        snap = STATE.fleet.snapshot(only_extra=only_extra)
        if not snap["ok"] or not snap["fetched_at"]:
            return self._send_json(
                503,
                {"status": "NO_DATA", "text": "fleet cache empty", "ktMeta": {"stale": True, "source": "none"}},
                self._cache_headers("miss", True),
            )
        age = snap["age"] or 0.0
        stale = age > max(POLL_ACTIVE_SEC * 2, 20) or STATE.backoff.active()
        body = {
            "currentTime": snap["current_time"] or now_ms(),
            "version": 3,
            "status": "OK",
            "code": 200,
            "text": "OK",
            "data": {
                "limitExceeded": False,
                "list": snap["list"],
                "references": snap["refs"],
            },
            "ktMeta": {
                "stale": stale,
                "ageSec": int(age),
                "source": "fleet-cache",
                "fetchedAt": int(snap["fetched_at"] * 1000),
                "mode": snap["mode"],
                "notes": snap["notes"],
            },
        }
        STATE.stats.add_cache("stale" if stale else "hit")
        self._send_json(200, body, self._cache_headers("stale" if stale else "hit", stale, age))

    def _send_history(self, params: dict[str, list[str]]) -> None:
        plate = first(params, "plate") or ""
        if not plate:
            return self._send_json(400, {"status": "ERROR", "text": "plate required"})
        def maybe_int(name: str) -> Optional[int]:
            s = first(params, name)
            if not s:
                return None
            try:
                return int(s)
            except ValueError:
                return None
        rows = history_query(plate, maybe_int("from"), maybe_int("to"), maybe_int("limit") or 5000)
        body = {"status": "OK", "plate": norm_plate(plate), "n": len(rows), "points": rows}
        if norm_plate(plate) in volan_extra_plates():
            body["volanExtra"] = True  # KKMD-18
        self._send_json(200, body)

    def _send_lastknown(self, params: dict[str, list[str]]) -> None:
        def num(name: str) -> Optional[float]:
            s = first(params, name)
            if s is None or s == "":
                return None
            try:
                v = float(s)
            except ValueError:
                return None
            return v if math.isfinite(v) else None
        plate = first(params, "plate") or ""
        if plate:
            o = lastknown_plate(plate)
            return self._send_json(200, {"status": "OK", "now": now_ms(), "plate": norm_plate(plate), "found": bool(o), "point": o})
        lat, lon = num("lat"), num("lon")
        if lat is None or lon is None or not (-90 <= lat <= 90) or not (-180 <= lon <= 180):
            return self._send_json(400, {"status": "ERROR", "text": "lat, lon required"})
        r = num("r")
        r = LASTKNOWN_R_DEFAULT if r is None or r <= 0 else min(r, LASTKNOWN_R_MAX)
        ma = num("maxage")
        rows = lastknown_query(lat, lon, r, int(ma) if ma and ma > 0 else None)
        self._send_json(200, {"status": "OK", "now": now_ms(), "r": int(r), "n": len(rows), "list": rows})

    def _send_offline(self, params: dict[str, list[str]]) -> None:
        s = first(params, "minage")
        try:
            minage = int(float(s)) if s not in (None, "") else 3600
        except ValueError:
            minage = 3600
        minage = max(0, minage)
        with STATE.db_lock:
            since = STATE.db.execute("SELECT MIN(first_seen) FROM plate_last").fetchone()[0]
        rows = offline_query(minage)
        self._send_json(200, {"status": "OK", "now": now_ms(), "minage": minage, "since": since, "n": len(rows), "list": rows})

    def _send_stopday(self, params: dict[str, list[str]]) -> None:
        """v2.88 KKMD-255: GET /api/bkk/stopday?q=STOPID:YYYYMMDD,... – a megálló ablak egész napos menetrendje egy tömör, összevont válaszban.
        v2.89: STOPID:YYYYMMDD~H – csak a nap első H órája (Europe/Budapest, 1..12); opció nélkül a válasz változatlan."""
        assert STATE is not None
        pairs: list[tuple[str, str, int]] = []
        for part in ",".join(params.get("q") or []).split(","):
            part = part.strip()
            if not part:
                continue
            sid, _, d = part.rpartition(":")
            wh = 0
            if "~" in d:
                d, _, hh = d.partition("~")
                if not STOPDAY_WIN_RE.match(hh) or not 1 <= int(hh) <= STOPDAY_WIN_MAX_H:
                    return self._send_json(400, {"status": "BAD_REQUEST", "text": "q: STOPID:YYYYMMDD,..."})
                wh = int(hh)
            if not STOPDAY_ID_RE.match(sid) or not STOPDAY_DATE_RE.match(d):
                return self._send_json(400, {"status": "BAD_REQUEST", "text": "q: STOPID:YYYYMMDD,..."})
            if wh:
                try:
                    stopday_win_limit(d, wh)
                except ValueError:
                    return self._send_json(400, {"status": "BAD_REQUEST", "text": "q: STOPID:YYYYMMDD,..."})
            if (sid, d, wh) not in pairs:
                pairs.append((sid, d, wh))
        if not pairs or len(pairs) > STOPDAY_MAX:
            return self._send_json(400, {"status": "BAD_REQUEST", "text": "1..%d pairs" % STOPDAY_MAX})

        def one(p: tuple[str, str, int]) -> tuple[str, str, int, Any, str, bool, int]:
            sid, d, wh = p
            prm = {"stopId": [sid], "date": [d], "onlyDepartures": ["true"], "includeReferences": ["routes,trips"]}
            try:
                http, body, cs, stale = fetch_sched_cached(prm)
            except Exception as e:
                log("stopday_failed err=%s" % type(e).__name__)
                http, body, cs, stale = 502, {"status": "ERROR"}, "miss", True
            return sid, d, http, body, cs, stale, wh

        with ThreadPoolExecutor(max_workers=min(STOPDAY_WORKERS, len(pairs))) as ex:
            res = list(ex.map(one, pairs))
        raw = json.dumps(stopday_compact(res), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        extra = {"X-KT-Cache": ",".join(sorted(set(r[4] for r in res)))}
        if "gzip" in (self.headers.get("Accept-Encoding") or "").lower() and len(raw) > 1024:
            raw = gzip.compress(raw, 6)
            extra["Content-Encoding"] = "gzip"
        self._send(200, raw, "application/json; charset=utf-8", extra)

    def _proxy_futar(self, endpoint: str, params: dict[str, list[str]]) -> None:
        if endpoint == "vehicles-for-location.json":
            served = serve_from_fleet(params)
            if served is not None:
                body, stale, age = served
                STATE.stats.add_cache("stale" if stale else "hit")
                return self._send_json(
                    200, body, self._cache_headers("fleet" if not stale else "fleet-stale", stale, age)
                )
        http, body, st, stale = fetch_futar_cached(endpoint, params)
        if stale and isinstance(body, dict):
            body = attach_meta(body, True, "cache-stale" if st != "miss" else "upstream-or-stale")
        elif isinstance(body, dict):
            body = attach_meta(body, False, "cache" if st == "hit" else "upstream")
        # ha van cache entry, adjuk az életkort
        ck = cache_key("futar", endpoint, params)
        ent = cache_get(ck)
        age = ent.age() if ent else None
        self._send_json(http if http else 502, body, self._cache_headers(st, stale, age))

    def _proxy_gtfsrt(self, name: str) -> None:
        assert STATE is not None
        filename = name if name.endswith(".pb") else name + ".pb"
        ck = cache_key("gtfs-rt", filename, {})
        ttl = TTL_BY_ENDPOINT["gtfs-rt"]
        ent = cache_get(ck)
        if ent and ent.fresh():
            STATE.stats.add_cache("hit")
            return self._send(
                ent.status, ent.payload, ent.content_type, self._cache_headers("hit", False, ent.age())
            )
        if STATE.backoff.active() and ent:
            STATE.stats.add_cache("stale")
            return self._send(
                ent.status, ent.payload, ent.content_type, self._cache_headers("stale", True, ent.age())
            )
        ev = inflight_join_or_begin(ck)
        if ev is not None:
            STATE.stats.add_cache("inflight")
            boxed = inflight_wait(ev, ck)
            if boxed is not None:
                http, raw, ctype = boxed
                return self._send(http, raw, ctype, self._cache_headers("inflight", False))
            if ent:
                return self._send(ent.status, ent.payload, ent.content_type, self._cache_headers("stale", True, ent.age()))
            return self._send_json(503, {"status": "ERROR", "text": "in-flight timeout"})
        try:
            respect_min_gap(ck)
            if STATE.backoff.active():
                if ent:
                    STATE.stats.add_cache("stale")
                    inflight_finish(ck, (ent.status, ent.payload, ent.content_type))
                    return self._send(ent.status, ent.payload, ent.content_type, self._cache_headers("stale", True, ent.age()))
                inflight_finish(ck, None)
                return self._send_json(503, {"status": "BACKOFF", "text": "BKK LIMIT_EXCEEDED backoff"})
            STATE.stats.add_cache("miss")
            http, raw, ctype = bkk_get_bytes(GTFSRT_BASE, filename)
            if http == 200:
                cache_put(ck, CacheEntry("bytes", raw, ctype, now(), ttl, http))
            elif ent:
                inflight_finish(ck, (ent.status, ent.payload, ent.content_type))
                return self._send(ent.status, ent.payload, ent.content_type, self._cache_headers("stale", True, ent.age()))
            inflight_finish(ck, (http, raw, ctype))
            self._send(http, raw, ctype, self._cache_headers("miss", http != 200))
        except Exception as e:
            log("gtfsrt_error name=%s err=%s" % (filename, type(e).__name__))
            inflight_finish(ck, None)
            if ent:
                STATE.stats.add_cache("stale")
                return self._send(ent.status, ent.payload, ent.content_type, self._cache_headers("stale", True, ent.age()))
            self._send_json(502, {"status": "ERROR", "text": "upstream error"})


def match_futar(path: str) -> Optional[str]:
    prefixes = (
        "/api/query/v1/ws/otp/api/where/",
        "/api/where/",
    )
    for p in prefixes:
        if path.startswith(p):
            ep = path[len(p):]
            if SAFE_EP_RE.match(ep) and ep.endswith(".json"):
                return ep
    return None


def match_gtfsrt(path: str) -> Optional[str]:
    prefixes = (
        "/api/query/v1/ws/gtfs-rt/full/",
        "/api/gtfs-rt/",
    )
    for p in prefixes:
        if path.startswith(p):
            name = path[len(p):]
            if SAFE_RT_RE.match(name):
                return name
    return None


def main() -> int:
    global STATE, SYNC, ACCT, FORDA_LOG
    if len(sys.argv) > 1 and sys.argv[1] == "acct":  # v2.91: szerveren futtatott fiók-parancs (meghívó), a szolgáltatás nem indul
        return acct_cli(sys.argv[2:])
    ensure_dirs()
    if is_mock() and not (os.environ.get("BKK_API_KEY") or "").strip():
        os.environ["BKK_API_KEY"] = "KTMOCK"
    if not os.environ.get("BKK_API_KEY"):
        # ne írjuk ki, csak jelezzük a hiányt
        sys.stderr.write("error: BKK_API_KEY is not set\n")
        return 2
    STATE = State()
    if not STATE.api_key:
        return 2
    SYNC = SyncStore(SYNC_DB_PATH)
    ACCT = AcctStore(ACCT_DB_PATH)  # v2.91 KKMD-250
    FORDA_LOG = FordaLogStore(DATA_DIR / "forda_log")  # v3.17 KKMD-318
    log("start bind=%s:%s poll_active=%s poll_idle=%s mock=%s" % (BIND, PORT, POLL_ACTIVE_SEC, POLL_IDLE_SEC, is_mock()))
    # pid
    try:
        (VAR_DIR / "server.pid").write_text(str(os.getpid()) + "\n")
    except Exception:
        pass
    th = threading.Thread(target=scheduler, name="kt-scheduler", daemon=True)
    th.start()
    sl = threading.Thread(target=stats_logger, name="kt-stats", daemon=True)
    sl.start()
    vw = threading.Thread(target=volan_worker, name="kt-volan", daemon=True)
    vw.start()
    mw = threading.Thread(target=mav_worker, name="kt-mav", daemon=True)
    mw.start()
    uw = threading.Thread(target=utinform_worker, name="kt-utinform", daemon=True)
    uw.start()
    gw = threading.Thread(target=uti_geo_worker, name="kt-utinform-geo", daemon=True)  # v2.91 KKMD-241
    gw.start()
    fw = threading.Thread(target=forda_collector_worker, name="kt-forda-log", daemon=True)  # v3.17 KKMD-318
    fw.start()
    httpd = ThreadingHTTPServer((BIND, PORT), Handler)
    log("listening http://%s:%s" % (BIND, PORT))
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        log("shutdown keyboard")
    finally:
        STATE.stop.set()
        httpd.server_close()
        try:
            STATE.db.close()
        except Exception:
            pass
        try:
            if SYNC is not None:
                SYNC.conn.close()
        except Exception:
            pass
        log("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
