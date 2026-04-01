"""
TSD Monitor — серверная часть
FastAPI + SQLite | Wi-Fi / локальная сеть
"""

from fastapi import FastAPI, HTTPException, Depends, Header, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel
from typing import Optional
import sqlite3, math, os, redis, logging
from datetime import datetime, timedelta

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

# ─── Redis ─────────────────────────────────────────────────────────────────────
REDIS_URL   = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
_redis_client = None

def get_redis():
    """Lazy Redis connection — не падает если Redis недоступен."""
    global _redis_client
    if _redis_client is None:
        try:
            import redis as _redis
            _redis_client = _redis.from_url(REDIS_URL, decode_responses=True, socket_timeout=2)
            _redis_client.ping()
            log.info("Redis connected")
        except Exception as e:
            log.warning(f"Redis unavailable: {e}. Working without cache.")
            _redis_client = None
    return _redis_client

# ─── Celery tasks (lazy import — не падает без Redis) ─────────────────────────
def _get_celery_tasks():
    try:
        from celery_app import (
            process_scan_analytics, update_battery_health,
            send_alert, check_offline_devices
        )
        return {
            "process_scan_analytics": process_scan_analytics,
            "update_battery_health":  update_battery_health,
            "send_alert":             send_alert,
            "check_offline_devices":  check_offline_devices,
        }
    except Exception as e:
        log.warning(f"Celery not available: {e}")
        return {}

app = FastAPI(title="TSD Monitor API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.middleware("http")
async def fix_csp(request: Request, call_next):
    response = await call_next(request)
    response.headers["Content-Security-Policy"] = (
        "default-src * 'unsafe-inline' 'unsafe-eval' data: blob:;"
    )
    if "cross-origin-embedder-policy" in response.headers:
        del response.headers["cross-origin-embedder-policy"]
    if "cross-origin-opener-policy" in response.headers:
        del response.headers["cross-origin-opener-policy"]
    return response

DB_PATH = "tsd_monitor.db"
API_KEY  = os.getenv("TSD_API_KEY", "secret-key-change-me")


# ─── БД ───────────────────────────────────────────────────────────────────────

def get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()

def init_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    c = conn.cursor()

    c.execute("""
    CREATE TABLE IF NOT EXISTS devices (
        id              TEXT PRIMARY KEY,
        name            TEXT,
        operator        TEXT,
        status          TEXT DEFAULT 'active',
        is_locked       INTEGER DEFAULT 0,
        lock_reason     TEXT,
        lat             REAL,
        lon             REAL,
        location_name   TEXT,
        scans_today     INTEGER DEFAULT 0,
        last_seen       TEXT,
        registered      TEXT DEFAULT CURRENT_TIMESTAMP,
        battery         INTEGER DEFAULT 0,
        is_charging     INTEGER DEFAULT 0,
        uptime_minutes  INTEGER DEFAULT 0,
        screen_on       INTEGER DEFAULT 1,
        ram_free_mb     INTEGER DEFAULT 0,
        ram_total_mb    INTEGER DEFAULT 0,
        storage_free_mb INTEGER DEFAULT 0,
        wifi_rssi       INTEGER DEFAULT 0,
        wifi_ssid       TEXT DEFAULT '',
        wifi_speed      INTEGER DEFAULT 0,
        battery_temp    REAL DEFAULT 0,
        device_model    TEXT DEFAULT ''
    )""")

    c.execute("""
    CREATE TABLE IF NOT EXISTS scan_events (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id    TEXT,
        barcode      TEXT,
        product_name TEXT DEFAULT '',
        is_success   INTEGER DEFAULT 1,
        result       TEXT DEFAULT '',
        lat          REAL,
        lon          REAL,
        location     TEXT,
        ts           TEXT DEFAULT CURRENT_TIMESTAMP
    )""")

    c.execute("""
    CREATE TABLE IF NOT EXISTS event_log (
        id        INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT,
        event     TEXT,
        details   TEXT,
        ts        TEXT DEFAULT CURRENT_TIMESTAMP
    )""")

    c.execute("""
    CREATE TABLE IF NOT EXISTS zones (
        id        INTEGER PRIMARY KEY AUTOINCREMENT,
        name      TEXT,
        lat       REAL,
        lon       REAL,
        radius_m  REAL,
        active    INTEGER DEFAULT 1
    )""")

    # Дефолтные зоны
    c.execute("SELECT COUNT(*) FROM zones")
    if c.fetchone()[0] == 0:
        zones = [
            ("Склад А", 43.238, 76.889, 300),
            ("Склад Б", 43.241, 76.895, 200),
            ("Склад В", 43.235, 76.882, 250),
            ("Офис",    43.244, 76.901, 100),
        ]
        c.executemany("INSERT INTO zones(name,lat,lon,radius_m) VALUES(?,?,?,?)", zones)

    # Миграция devices — добавляем новые колонки если их нет
    for col, definition in [
        ("battery",          "INTEGER DEFAULT 0"),
        ("is_charging",      "INTEGER DEFAULT 0"),
        ("uptime_minutes",   "INTEGER DEFAULT 0"),
        ("screen_on",        "INTEGER DEFAULT 1"),
        ("ram_free_mb",      "INTEGER DEFAULT 0"),
        ("ram_total_mb",     "INTEGER DEFAULT 0"),
        ("storage_free_mb",  "INTEGER DEFAULT 0"),
        ("wifi_rssi",        "INTEGER DEFAULT 0"),
        ("wifi_ssid",        "TEXT DEFAULT ''"),
        ("wifi_speed",       "INTEGER DEFAULT 0"),
        ("battery_temp",     "REAL DEFAULT 0"),
        ("device_model",     "TEXT DEFAULT ''"),
        ("last_lat",         "REAL DEFAULT 0"),
        ("last_lon",         "REAL DEFAULT 0"),
        ("last_gps_seen",    "TEXT DEFAULT ''"),
        ("pinned_zone",      "TEXT DEFAULT ''"),
        ("screen_on_minutes","INTEGER DEFAULT 0"),
        ("battery_health",   "TEXT DEFAULT 'unknown'"),  # good / warn / bad / unknown
        ("impact_count",     "INTEGER DEFAULT 0"),       # кол-во ударов за сессию
        ("app_version",      "TEXT DEFAULT ''"),         # версия APK
    ]:
        try:
            c.execute(f"ALTER TABLE devices ADD COLUMN {col} {definition}")
        except:
            pass

    # Таблица истории батареи (для предиктивной аналитики)
    c.execute("""
    CREATE TABLE IF NOT EXISTS battery_history (
        id        INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT,
        battery   INTEGER,
        is_charging INTEGER DEFAULT 0,
        screen_on INTEGER DEFAULT 1,
        ts        TEXT DEFAULT CURRENT_TIMESTAMP
    )""")

    # Таблица ударов / инцидентов
    c.execute("""
    CREATE TABLE IF NOT EXISTS impact_events (
        id        INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT,
        force_g   REAL,
        lat       REAL DEFAULT 0,
        lon       REAL DEFAULT 0,
        ts        TEXT DEFAULT CURRENT_TIMESTAMP
    )""")

    # Таблица Remote Config
    c.execute("""
    CREATE TABLE IF NOT EXISTS remote_config (
        key   TEXT PRIMARY KEY,
        value TEXT,
        updated TEXT DEFAULT CURRENT_TIMESTAMP
    )""")

    # Дефолтный конфиг
    default_cfg = [
        ("server_1c_url",       "http://192.168.90.2/buh_softit/hs/api_shop/"),
        ("heartbeat_interval",  "30"),
        ("poll_interval",       "2"),
        ("offline_lock_after",  "10"),
        ("geo_lock_enabled",    "true"),
        ("scanner_timeout_ms",  "3000"),
        ("app_min_version",     "1.0"),
    ]
    for key, val in default_cfg:
        c.execute("INSERT OR IGNORE INTO remote_config(key,value) VALUES(?,?)", (key, val))

    # Таблица WiFi heatmap точек
    c.execute("""
    CREATE TABLE IF NOT EXISTS wifi_heatmap (
        id        INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT,
        lat       REAL,
        lon       REAL,
        rssi      INTEGER,
        ssid      TEXT DEFAULT '',
        ts        TEXT DEFAULT CURRENT_TIMESTAMP
    )""")

    # Миграция scan_events
    for col, definition in [
        ("is_success",   "INTEGER DEFAULT 1"),
        ("product_name", "TEXT DEFAULT ''"),
        ("result",       "TEXT DEFAULT ''"),
    ]:
        try:
            c.execute(f"ALTER TABLE scan_events ADD COLUMN {col} {definition}")
        except:
            pass

    conn.commit()
    conn.close()

init_db()


# ─── Утилиты ──────────────────────────────────────────────────────────────────

def haversine(lat1, lon1, lat2, lon2) -> float:
    R = 6_371_000
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi/2)**2 + math.cos(phi1)*math.cos(phi2)*math.sin(dlam/2)**2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))

def is_in_any_zone(lat, lon, db) -> tuple[bool, str]:
    zones = db.execute("SELECT * FROM zones WHERE active=1").fetchall()
    for z in zones:
        dist = haversine(lat, lon, z["lat"], z["lon"])
        if dist <= z["radius_m"]:
            return True, z["name"]
    return False, ""

def log_event(device_id: str, event: str, details: str, db):
    db.execute(
        "INSERT INTO event_log(device_id,event,details) VALUES(?,?,?)",
        (device_id, event, details)
    )

def check_api_key(x_api_key: str = Header(...)):
    if x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Неверный API ключ")
    return x_api_key

def fmt_last_seen(ts: str) -> str:
    if not ts:
        return "Нет данных"
    try:
        dt = datetime.fromisoformat(ts)
        diff = int((datetime.now() - dt).total_seconds())
        if diff < 60:    return f"{diff} сек назад"
        if diff < 3600:  return f"{diff // 60} мин назад"
        if diff < 86400:
            h = diff // 3600
            m = (diff % 3600) // 60
            return f"{h} ч {m} мин назад"
        return dt.strftime("%d.%m.%Y %H:%M")
    except:
        return ts

def fmt_uptime(minutes: int) -> str:
    if not minutes:
        return "—"
    h, m = divmod(minutes, 60)
    if h > 0:
        return f"{h} ч {m} мин"
    return f"{m} мин"

def wifi_quality(rssi: int) -> str:
    if not rssi or rssi == 0: return "—"
    if rssi >= -50: return "Отличный"
    if rssi >= -60: return "Хороший"
    if rssi >= -70: return "Слабый"
    return "Очень слабый"

def analyze_battery_health(device_id: str, current_bat: int, is_charging: bool, db) -> str:
    """Анализирует здоровье батареи по истории разряда."""
    if is_charging:
        return None

    # Берём только последние 10 минут актуальных данных без зарядки
    history = db.execute("""
        SELECT battery, ts FROM battery_history
        WHERE device_id=? AND is_charging=0
          AND ts >= datetime('now', '-10 minutes')
        ORDER BY ts DESC LIMIT 20
    """, (device_id,)).fetchall()

    if len(history) < 3:
        return "unknown"

    try:
        first = history[-1]
        last  = history[0]
        t1 = datetime.fromisoformat(first["ts"])
        t2 = datetime.fromisoformat(last["ts"])
        mins = max((t2 - t1).total_seconds() / 60, 1)
        drop = first["battery"] - last["battery"]

        # Только реальный разряд за достаточный период
        if drop <= 0 or mins < 2:
            return "unknown"

        rate = drop / mins  # % в минуту
        if rate > 2.0:    return "bad"
        elif rate > 1.0:  return "warn"
        else:             return "good"
    except:
        return "unknown"


# ─── Схемы ────────────────────────────────────────────────────────────────────

class HeartbeatPayload(BaseModel):
    device_id:       str
    operator:        str
    lat:             float
    lon:             float
    scans:           int
    scans_success:   Optional[int]   = None
    scans_failed:    Optional[int]   = None
    battery:         Optional[int]   = None
    is_charging:     Optional[bool]  = False
    uptime_minutes:  Optional[int]   = None
    screen_on:       Optional[bool]  = None
    ram_free_mb:     Optional[int]   = None
    ram_total_mb:    Optional[int]   = None
    storage_free_mb: Optional[int]   = None
    wifi_rssi:       Optional[int]   = None
    wifi_ssid:       Optional[str]   = None
    wifi_speed:      Optional[int]   = None
    battery_temp:    Optional[float] = None
    device_model:    Optional[str]   = None
    screen_on_minutes: Optional[int] = None
    app_version:     Optional[str]   = None   # версия APK

class ScanDetailPayload(BaseModel):
    device_id:    str
    barcode:      str
    product_name: Optional[str]  = None
    is_success:   Optional[bool] = True
    result:       Optional[str]  = None
    lat:          float = 0.0
    lon:          float = 0.0
    ts:           Optional[str]  = None   # для офлайн-буферизации

class ImpactPayload(BaseModel):
    device_id: str
    force_g:   float
    lat:       float = 0.0
    lon:       float = 0.0

class LockCommand(BaseModel):
    reason: Optional[str] = "Ручная блокировка"

class RegisterDevice(BaseModel):
    device_id: str
    name:      str
    operator:  str

class RemoteConfigUpdate(BaseModel):
    key:   str
    value: str


# ─── Эндпоинты для ТСД ────────────────────────────────────────────────────────

@app.post("/api/device/register")
def register_device(payload: RegisterDevice, db=Depends(get_db), _=Depends(check_api_key)):
    db.execute(
        "INSERT OR REPLACE INTO devices(id,name,operator,last_seen) VALUES(?,?,?,?)",
        (payload.device_id, payload.name, payload.operator, datetime.now().isoformat())
    )
    db.commit()
    return {"ok": True, "device_id": payload.device_id}


@app.post("/api/test_celery")
def test_celery(data: dict, _=Depends(check_api_key)):
    """Отправляет тестовую задачу в Celery"""
    task = process_scan_analytics.delay(data)
    return {"status": "Task sent to worker", "task_id": task.id}


@app.post("/api/device/heartbeat")
def heartbeat(payload: HeartbeatPayload, db=Depends(get_db), _=Depends(check_api_key)):
    now = datetime.now().isoformat()

    # Сначала получаем устройство, чтобы использовать его данные (last_lat и т.д.)
    device = db.execute("SELECT * FROM devices WHERE id=?", (payload.device_id,)).fetchone()

    # Если GPS нет — не блокировать по геозоне, использовать последние известные координаты
    if payload.lat == 0.0 and payload.lon == 0.0:
        in_zone, zone_name = True, "Без GPS"
        # Берём последние известные координаты из БД чтобы показать на карте
        if device:
            display_lat, display_lon = device["last_lat"] or 0.0, device["last_lon"] or 0.0
        else:
            display_lat, display_lon = 0.0, 0.0
    else:
        display_lat, display_lon = payload.lat, payload.lon
        in_zone, zone_name = is_in_any_zone(payload.lat, payload.lon, db)

    if not device:
        db.execute(
            "INSERT INTO devices(id,name,operator,lat,lon,last_lat,last_lon,last_seen) VALUES(?,?,?,?,?,?,?,?)",
            (payload.device_id, payload.device_id, payload.operator,
             display_lat, display_lon, display_lat, display_lon, now)
        )
        db.commit()
        device = db.execute("SELECT * FROM devices WHERE id=?", (payload.device_id,)).fetchone()

    command = "ok"
    lock_reason = None

    # Если зона принудительно привязана — используем её
    pinned = device["pinned_zone"] if device else ""
    if pinned:
        # Проверяем нахождение именно в привязанной зоне
        z = db.execute("SELECT * FROM zones WHERE name=? AND active=1", (pinned,)).fetchone()
        if z and payload.lat != 0.0 and payload.lon != 0.0:
            dist = haversine(payload.lat, payload.lon, z["lat"], z["lon"])
            in_zone = dist <= z["radius_m"]
            zone_name = pinned
        else:
            # Если GPS нет или зона не найдена, считаем что в зоне (чтобы не блокировать ложно)
            in_zone = True
            zone_name = pinned

    if not in_zone and not device["is_locked"] and device["location_name"] != "Вне зоны":
        command = "lock"
        lock_reason = f"Устройство вне допустимой зоны (lat={payload.lat:.4f}, lon={payload.lon:.4f})"
        db.execute(
            "UPDATE devices SET is_locked=1, lock_reason=?, status='locked_geo' WHERE id=?",
            (lock_reason, payload.device_id)
        )
        log_event(payload.device_id, "GEO_LOCK", lock_reason, db)

    elif in_zone and device["is_locked"] and device["status"] == "locked_geo":
        command = "unlock"
        db.execute(
            "UPDATE devices SET is_locked=0, lock_reason=NULL, status='active' WHERE id=?",
            (payload.device_id,)
        )
        log_event(payload.device_id, "GEO_UNLOCK", f"Вернулся в зону: {zone_name}", db)

    elif device["is_locked"]:
        command = "lock"
        lock_reason = device["lock_reason"]

    # Обновляем все данные
    # lat/lon — используем display_lat/lon (последние известные если GPS нет)
    # last_lat/last_lon — обновляем только если пришли реальные координаты
    if payload.lat != 0.0 and payload.lon != 0.0:
        db.execute("""
            UPDATE devices
            SET lat=?, lon=?, last_lat=?, last_lon=?, last_gps_seen=?,
                location_name=?, scans_today=?, last_seen=?, operator=?,
                battery=?, is_charging=?, uptime_minutes=?, screen_on=?,
                ram_free_mb=?, ram_total_mb=?, storage_free_mb=?,
                wifi_rssi=?, wifi_ssid=?, wifi_speed=?,
                battery_temp=?, device_model=?, screen_on_minutes=?
            WHERE id=?
        """, (
            display_lat, display_lon, display_lat, display_lon, now,
            zone_name or "Вне зоны", payload.scans, now, payload.operator,
            payload.battery or 0, 1 if payload.is_charging else 0,
            payload.uptime_minutes or 0, 1 if payload.screen_on else 0,
            payload.ram_free_mb or 0, payload.ram_total_mb or 0,
            payload.storage_free_mb or 0, payload.wifi_rssi or 0,
            payload.wifi_ssid or '', payload.wifi_speed or 0,
            payload.battery_temp or 0, payload.device_model or '',
            payload.screen_on_minutes or 0,
            payload.device_id
        ))
    else:
        db.execute("""
            UPDATE devices
            SET lat=last_lat, lon=last_lon,
                location_name=?, scans_today=?, last_seen=?, operator=?,
                battery=?, is_charging=?, uptime_minutes=?, screen_on=?,
                ram_free_mb=?, ram_total_mb=?, storage_free_mb=?,
                wifi_rssi=?, wifi_ssid=?, wifi_speed=?,
                battery_temp=?, device_model=?, screen_on_minutes=?
            WHERE id=?
        """, (
            zone_name or "Без GPS", payload.scans, now, payload.operator,
            payload.battery or 0, 1 if payload.is_charging else 0,
            payload.uptime_minutes or 0, 1 if payload.screen_on else 0,
            payload.ram_free_mb or 0, payload.ram_total_mb or 0,
            payload.storage_free_mb or 0, payload.wifi_rssi or 0,
            payload.wifi_ssid or '', payload.wifi_speed or 0,
            payload.battery_temp or 0, payload.device_model or '',
            payload.screen_on_minutes or 0,
            payload.device_id
        ))
        # GPS нет — координаты берём из last_lat/last_lon

    # Записываем историю батареи (каждый heartbeat)
    if payload.battery is not None:
        db.execute(
            "INSERT INTO battery_history(device_id,battery,is_charging,screen_on) VALUES(?,?,?,?)",
            (payload.device_id, payload.battery,
             1 if payload.is_charging else 0,
             1 if payload.screen_on else 0)
        )
        # Оставляем только последние 200 записей на устройство
        db.execute("""
            DELETE FROM battery_history WHERE device_id=? AND id NOT IN (
                SELECT id FROM battery_history WHERE device_id=?
                ORDER BY ts DESC LIMIT 200
            )
        """, (payload.device_id, payload.device_id))

        # Анализируем здоровье батареи
        health = analyze_battery_health(
            payload.device_id, payload.battery,
            bool(payload.is_charging), db
        )
        if health:
            db.execute(
                "UPDATE devices SET battery_health=? WHERE id=?",
                (health, payload.device_id)
            )

    # Записываем WiFi heatmap если есть GPS
    if (payload.lat != 0.0 and payload.lon != 0.0 and
            payload.wifi_rssi and payload.wifi_rssi != 0):
        db.execute(
            "INSERT INTO wifi_heatmap(device_id,lat,lon,rssi,ssid) VALUES(?,?,?,?,?)",
            (payload.device_id, display_lat, display_lon,
             payload.wifi_rssi, payload.wifi_ssid or '')
        )
        # Держим только последние 1000 точек
        db.execute("""
            DELETE FROM wifi_heatmap WHERE id NOT IN (
                SELECT id FROM wifi_heatmap ORDER BY ts DESC LIMIT 1000
            )
        """)

    # Обновляем app_version если передана
    if payload.app_version:
        db.execute(
            "UPDATE devices SET app_version=? WHERE id=?",
            (payload.app_version, payload.device_id)
        )

    db.commit()

    # Получаем Remote Config для ответа
    config_rows = db.execute("SELECT key, value FROM remote_config").fetchall()
    remote_config = {r["key"]: r["value"] for r in config_rows}

    # Проверяем минимальную версию приложения
    needs_update = False
    min_ver = remote_config.get("app_min_version", "1.0")
    cur_ver = payload.app_version or "1.0"
    try:
        needs_update = tuple(map(int, cur_ver.split("."))) < tuple(map(int, min_ver.split(".")))
    except:
        pass

    return {
        "command":      command,
        "lock_reason":  lock_reason,
        "server_time":  now,
        "in_zone":      in_zone,
        "zone_name":    zone_name,
        "remote_config": remote_config,      # настройки для приложения
        "needs_update":  needs_update,        # нужно ли обновить APK
    }


@app.post("/api/scan")
def register_scan(payload: ScanDetailPayload, db=Depends(get_db), _=Depends(check_api_key)):
    device = db.execute("SELECT is_locked FROM devices WHERE id=?", (payload.device_id,)).fetchone()
    if device and device["is_locked"]:
        raise HTTPException(status_code=403, detail="Устройство заблокировано")
    ts = payload.ts or datetime.now().isoformat()
    db.execute(
        "INSERT INTO scan_events(device_id,barcode,product_name,is_success,result,lat,lon,ts) VALUES(?,?,?,?,?,?,?,?)",
        (payload.device_id, payload.barcode, payload.product_name or '',
         1 if payload.is_success else 0, payload.result or '',
         payload.lat, payload.lon, ts)
    )
    db.commit()
    # Инвалидируем кеш статистики в Redis
    _invalidate_stats_cache(payload.device_id)
    return {"ok": True}


@app.post("/api/scan/batch")
def register_scan_batch(
    payloads: list[ScanDetailPayload],
    db=Depends(get_db), _=Depends(check_api_key)
):
    """Пакетная загрузка сканов — для офлайн-буферизации.
    ТСД накапливает сканы без связи и отправляет пачкой.
    ts от устройства сохраняется как есть."""
    device_id = payloads[0].device_id if payloads else None
    if device_id:
        dev = db.execute("SELECT is_locked FROM devices WHERE id=?", (device_id,)).fetchone()
        if dev and dev["is_locked"]:
            raise HTTPException(status_code=403, detail="Устройство заблокировано")

    saved = 0
    for p in payloads:
        ts = p.ts or datetime.now().isoformat()
        try:
            db.execute(
                "INSERT INTO scan_events(device_id,barcode,product_name,is_success,result,lat,lon,ts) VALUES(?,?,?,?,?,?,?,?)",
                (p.device_id, p.barcode, p.product_name or '',
                 1 if p.is_success else 0, p.result or '',
                 p.lat, p.lon, ts)
            )
            saved += 1
        except:
            pass
    db.commit()

    # Запускаем аналитику в Celery (асинхронно, не блокирует ответ)
    try:
        tasks = _get_celery_tasks()
        if tasks and saved > 0:
            scan_data = [
                {"device_id": p.device_id, "barcode": p.barcode,
                 "is_success": p.is_success, "ts": p.ts}
                for p in payloads[:saved]
            ]
            tasks["process_scan_analytics"].delay(scan_data)
    except Exception as e:
        log.warning(f"Celery task not sent: {e}")

    _invalidate_stats_cache(device_id)
    return {"ok": True, "saved": saved, "total": len(payloads)}


# ─── Эндпоинты для дашборда ───────────────────────────────────────────────────

@app.get("/api/dashboard/summary")
def dashboard_summary(db=Depends(get_db), _=Depends(check_api_key)):
    cache_key = "tsd:stats:summary"
    cached = _cache_get(cache_key)
    if cached:
        return cached

    devices = db.execute("SELECT * FROM devices").fetchall()
    total_scans = db.execute("SELECT SUM(scans_today) FROM devices").fetchone()[0] or 0
    active   = sum(1 for d in devices if not d["is_locked"])
    locked   = sum(1 for d in devices if d["is_locked"])
    out_zone = sum(1 for d in devices if d["location_name"] == "Вне зоны")
    low_bat  = sum(1 for d in devices if (d["battery"] or 0) < 20 and not d["is_locked"])
    result = {
        "total_scans":   total_scans,
        "total_devices": len(devices),
        "active":        active,
        "locked":        locked,
        "out_of_zone":   out_zone,
        "low_battery":   low_bat,
    }
    _cache_set(cache_key, result, ttl=30)
    return result


@app.get("/api/dashboard/devices")
def dashboard_devices(db=Depends(get_db), _=Depends(check_api_key)):
    rows = db.execute("SELECT * FROM devices ORDER BY last_seen DESC").fetchall()
    result = []
    for r in rows:
        d = dict(r)
        d["last_seen_fmt"] = fmt_last_seen(d.get("last_seen"))
        d["has_gps"]       = bool(d.get("lat") and d["lat"] != 0)
        d["has_any_gps"]   = bool(d.get("last_lat") and d["last_lat"] != 0)
        result.append(d)
    return result


@app.get("/api/dashboard/log")
def dashboard_log(limit: int = 50, db=Depends(get_db), _=Depends(check_api_key)):
    rows = db.execute("SELECT * FROM event_log ORDER BY ts DESC LIMIT ?", (limit,)).fetchall()
    result = []
    for r in rows:
        d = dict(r)
        try:
            dt = datetime.fromisoformat(d["ts"])
            d["ts_fmt"] = dt.strftime("%d.%m %H:%M:%S")
        except:
            d["ts_fmt"] = d["ts"]
        result.append(d)
    return result


@app.get("/api/dashboard/zones")
def dashboard_zones(db=Depends(get_db), _=Depends(check_api_key)):
    rows = db.execute("SELECT * FROM zones").fetchall()
    return [dict(r) for r in rows]


@app.get("/api/dashboard/monitoring")
def device_monitoring(db=Depends(get_db), _=Depends(check_api_key)):
    """Полный мониторинг всех ТСД — батарея, WiFi, память, время работы."""
    rows = db.execute("""
        SELECT id, operator, device_model,
               battery, is_charging, battery_temp,
               uptime_minutes, screen_on, screen_on_minutes,
               ram_free_mb, ram_total_mb, storage_free_mb,
               wifi_rssi, wifi_ssid, wifi_speed,
               last_seen, scans_today, is_locked, status,
               location_name,
               lat, lon,
               last_lat, last_lon, last_gps_seen,
               pinned_zone
        FROM devices ORDER BY last_seen DESC
    """).fetchall()

    result = []
    for r in rows:
        d = dict(r)
        d["last_seen_fmt"] = fmt_last_seen(d.get("last_seen"))
        d["uptime_fmt"]    = fmt_uptime(d.get("uptime_minutes") or 0)
        d["wifi_quality"]  = wifi_quality(d.get("wifi_rssi") or 0)
        d["ram_used_mb"]   = (d.get("ram_total_mb") or 0) - (d.get("ram_free_mb") or 0)
        d["ram_pct"]       = round(d["ram_used_mb"] / max(d.get("ram_total_mb") or 1, 1) * 100)
        # Флаг — есть ли актуальный GPS
        d["has_gps"]      = bool(d.get("lat") and d["lat"] != 0)
        # Флаг — есть ли хоть какие-то координаты (включая последние известные)
        d["has_any_gps"]  = bool(d.get("last_lat") and d["last_lat"] != 0)
        result.append(d)
    return result


@app.get("/api/dashboard/stats")
def dashboard_stats(db=Depends(get_db), _=Depends(check_api_key)):
    today = datetime.now().strftime("%Y-%m-%d")

    by_device = db.execute("""
        SELECT d.operator, d.id as device_id, d.scans_today,
               d.last_seen, d.location_name, d.is_locked
        FROM devices d ORDER BY d.scans_today DESC
    """).fetchall()

    hourly = db.execute("""
        SELECT strftime('%H', ts) as hour, COUNT(*) as count
        FROM event_log WHERE ts LIKE ?
        GROUP BY hour ORDER BY hour
    """, (f"{today}%",)).fetchall()

    locks_today = db.execute("""
        SELECT COUNT(*) as cnt FROM event_log
        WHERE ts LIKE ? AND event IN ('GEO_LOCK','MANUAL_LOCK')
    """, (f"{today}%",)).fetchone()["cnt"]

    top_operators = db.execute("""
        SELECT operator, SUM(scans_today) as total_scans,
               COUNT(*) as devices_count, MAX(last_seen) as last_active
        FROM devices GROUP BY operator ORDER BY total_scans DESC LIMIT 10
    """).fetchall()

    zone_stats = db.execute("""
        SELECT location_name, COUNT(*) as devices, SUM(scans_today) as scans
        FROM devices GROUP BY location_name ORDER BY scans DESC
    """).fetchall()

    active_devices = [d for d in by_device if not d["is_locked"] and d["scans_today"] > 0]

    return {
        "by_device":     [dict(r) for r in by_device],
        "hourly":        [dict(r) for r in hourly],
        "locks_today":   locks_today,
        "top_operators": [
            {**dict(r), "last_active_fmt": fmt_last_seen(dict(r).get("last_active"))}
            for r in top_operators
        ],
        "zone_stats":    [dict(r) for r in zone_stats],
        "active_count":  len(active_devices),
        "avg_scans":     round(sum(d["scans_today"] for d in active_devices) / max(len(active_devices), 1)),
    }


@app.get("/api/dashboard/scan_stats")
def scan_stats(db=Depends(get_db), _=Depends(check_api_key)):
    """Детальная статистика сканов — успешные, неуспешные, топ товаров."""

    by_device = db.execute("""
        SELECT d.id, d.operator, d.scans_today as total,
               COALESCE(s.success, 0) as success,
               COALESCE(s.failed,  0) as failed
        FROM devices d
        LEFT JOIN (
            SELECT device_id,
                   SUM(CASE WHEN is_success=1 THEN 1 ELSE 0 END) as success,
                   SUM(CASE WHEN is_success=0 THEN 1 ELSE 0 END) as failed
            FROM scan_events GROUP BY device_id
        ) s ON d.id = s.device_id
        ORDER BY d.scans_today DESC
    """).fetchall()

    top_success = db.execute("""
        SELECT barcode,
               CASE WHEN product_name != '' THEN product_name ELSE barcode END as name,
               COUNT(*) as cnt
        FROM scan_events WHERE is_success = 1
        GROUP BY barcode ORDER BY cnt DESC LIMIT 15
    """).fetchall()

    top_failed = db.execute("""
        SELECT barcode,
               CASE WHEN product_name != '' THEN product_name ELSE barcode END as name,
               COUNT(*) as cnt
        FROM scan_events WHERE is_success = 0
        GROUP BY barcode ORDER BY cnt DESC LIMIT 15
    """).fetchall()

    totals = db.execute("""
        SELECT
            SUM(CASE WHEN is_success=1 THEN 1 ELSE 0 END) as total_success,
            SUM(CASE WHEN is_success=0 THEN 1 ELSE 0 END) as total_failed,
            COUNT(*) as total
        FROM scan_events
    """).fetchone()

    recent = db.execute("""
        SELECT se.ts, se.device_id, d.operator, se.barcode,
               CASE WHEN se.product_name != '' THEN se.product_name ELSE se.barcode END as name,
               se.is_success, se.result
        FROM scan_events se
        LEFT JOIN devices d ON se.device_id = d.id
        ORDER BY se.ts DESC LIMIT 30
    """).fetchall()

    def fmt_ts(ts):
        try:
            return datetime.fromisoformat(ts).strftime("%d.%m %H:%M:%S")
        except:
            return ts

    return {
        "by_device":     [dict(r) for r in by_device],
        "top_success":   [dict(r) for r in top_success],
        "top_failed":    [dict(r) for r in top_failed],
        "total_success": totals["total_success"] or 0,
        "total_failed":  totals["total_failed"]  or 0,
        "total":         totals["total"]         or 0,
        "recent":        [{**dict(r), "ts_fmt": fmt_ts(dict(r)["ts"])} for r in recent],
    }


# ─── Бизнес-аналитика ────────────────────────────────────────────────────────

@app.get("/api/analytics/business")
def business_analytics(period: str = "today", db=Depends(get_db), _=Depends(check_api_key)):
    """Полная бизнес-аналитика — KPI, динамика, сотрудники, товары."""
    import traceback
    try:
        return _business_analytics_impl(period, db)
    except Exception as e:
        tb = traceback.format_exc()
        raise HTTPException(status_code=500, detail=f"{str(e)}\n{tb}")

def _business_analytics_impl(period: str, db):

    now  = datetime.now()
    today = now.strftime("%Y-%m-%d")

    if period == "today":
        date_from = today
        date_to   = today
        prev_from = (now - timedelta(days=1)).strftime("%Y-%m-%d")
        prev_to   = prev_from
        label     = "Сегодня"
        prev_label = "Вчера"
    elif period == "week":
        date_from = (now - timedelta(days=6)).strftime("%Y-%m-%d")
        date_to   = today
        prev_from = (now - timedelta(days=13)).strftime("%Y-%m-%d")
        prev_to   = (now - timedelta(days=7)).strftime("%Y-%m-%d")
        label     = "7 дней"
        prev_label = "Предыдущие 7 дней"
    elif period == "month":
        date_from = (now - timedelta(days=29)).strftime("%Y-%m-%d")
        date_to   = today
        prev_from = (now - timedelta(days=59)).strftime("%Y-%m-%d")
        prev_to   = (now - timedelta(days=30)).strftime("%Y-%m-%d")
        label     = "30 дней"
        prev_label = "Предыдущие 30 дней"
    else:
        date_from = today
        date_to   = today
        prev_from = prev_to = today
        label = prev_label = "—"

    def scan_totals(d_from, d_to):
        return db.execute("""
            SELECT
              COUNT(*) as total,
              SUM(CASE WHEN is_success=1 THEN 1 ELSE 0 END) as success,
              SUM(CASE WHEN is_success=0 THEN 1 ELSE 0 END) as failed
            FROM scan_events
            WHERE date(ts) BETWEEN ? AND ?
        """, (d_from, d_to)).fetchone()

    cur  = scan_totals(date_from, date_to)
    prev = scan_totals(prev_from, prev_to)

    def pct_change(a, b):
        if not b: return None
        return round((a - b) / b * 100, 1)

    # KPI блок
    kpi = {
        "total":        cur["total"]   or 0,
        "success":      cur["success"] or 0,
        "failed":       cur["failed"]  or 0,
        "rate":         round((cur["success"] or 0) / max(cur["total"] or 1, 1) * 100, 1),
        "prev_total":   prev["total"]  or 0,
        "prev_success": prev["success"] or 0,
        "prev_rate":    round((prev["success"] or 0) / max(prev["total"] or 1, 1) * 100, 1),
        "change_total": pct_change(cur["total"] or 0, prev["total"] or 0),
        "change_rate":  pct_change(
            round((cur["success"] or 0) / max(cur["total"] or 1, 1) * 100, 1),
            round((prev["success"] or 0) / max(prev["total"] or 1, 1) * 100, 1)
        ),
    }

    # Динамика по часам (сегодня vs вчера)
    hourly_cur = db.execute("""
        SELECT strftime('%H', ts) as hour,
               COUNT(*) as total,
               SUM(CASE WHEN is_success=1 THEN 1 ELSE 0 END) as success
        FROM scan_events WHERE date(ts) = ?
        GROUP BY hour ORDER BY hour
    """, (today,)).fetchall()

    # Динамика по дням
    daily = db.execute("""
        SELECT date(ts) as day,
               COUNT(*) as total,
               SUM(CASE WHEN is_success=1 THEN 1 ELSE 0 END) as success,
               SUM(CASE WHEN is_success=0 THEN 1 ELSE 0 END) as failed
        FROM scan_events
        WHERE date(ts) BETWEEN ? AND ?
        GROUP BY day ORDER BY day
    """, (date_from, date_to)).fetchall()

    # Рейтинг сотрудников
    staff = db.execute("""
        SELECT d.operator,
               COUNT(se.id)  as total,
               SUM(CASE WHEN se.is_success=1 THEN 1 ELSE 0 END) as success,
               SUM(CASE WHEN se.is_success=0 THEN 1 ELSE 0 END) as failed,
               COUNT(DISTINCT date(se.ts)) as active_days
        FROM scan_events se
        JOIN devices d ON se.device_id = d.id
        WHERE date(se.ts) BETWEEN ? AND ?
        GROUP BY d.operator
        ORDER BY total DESC
    """, (date_from, date_to)).fetchall()

    # Активность по часам (тепловая карта — какой час самый нагруженный)
    heatmap = db.execute("""
        SELECT strftime('%w', ts) as dow,
               strftime('%H', ts) as hour,
               COUNT(*) as cnt
        FROM scan_events
        WHERE date(ts) BETWEEN ? AND ?
        GROUP BY dow, hour
    """, (date_from, date_to)).fetchall()

    # Топ товаров — проблемные (много неуспешных)
    problem_goods = db.execute("""
        SELECT
          CASE WHEN product_name != '' THEN product_name ELSE barcode END as name,
          barcode,
          COUNT(*) as total,
          SUM(CASE WHEN is_success=1 THEN 1 ELSE 0 END) as success,
          SUM(CASE WHEN is_success=0 THEN 1 ELSE 0 END) as failed
        FROM scan_events
        WHERE date(ts) BETWEEN ? AND ? AND is_success=0
        GROUP BY barcode
        ORDER BY failed DESC LIMIT 10
    """, (date_from, date_to)).fetchall()

    # Топ товаров — лидеры по скорости обработки
    top_goods = db.execute("""
        SELECT
          CASE WHEN product_name != '' THEN product_name ELSE barcode END as name,
          barcode,
          COUNT(*) as cnt
        FROM scan_events
        WHERE date(ts) BETWEEN ? AND ? AND is_success=1
        GROUP BY barcode ORDER BY cnt DESC LIMIT 10
    """, (date_from, date_to)).fetchall()

    # Блокировки за период
    locks = db.execute("""
        SELECT COUNT(*) as cnt FROM event_log
        WHERE date(ts) BETWEEN ? AND ? AND event IN ('GEO_LOCK','MANUAL_LOCK')
    """, (date_from, date_to)).fetchone()["cnt"] or 0

    # Уникальных активных ТСД
    active_devices = db.execute("""
        SELECT COUNT(DISTINCT device_id) as cnt FROM scan_events
        WHERE date(ts) BETWEEN ? AND ?
    """, (date_from, date_to)).fetchone()["cnt"] or 0

    # Динамика по операторам по дням (для графика сравнения)
    staff_daily = db.execute("""
        SELECT d.operator, date(se.ts) as day, COUNT(*) as total
        FROM scan_events se
        JOIN devices d ON se.device_id = d.id
        WHERE date(se.ts) BETWEEN ? AND ?
        GROUP BY d.operator, day ORDER BY day
    """, (date_from, date_to)).fetchall()

    # Смены: утро 06-14, день 14-22, ночь 22-06
    shifts = db.execute("""
        SELECT
          CASE
            WHEN CAST(strftime('%H', ts) as INTEGER) BETWEEN 6 AND 13  THEN 'Утро 06-14'
            WHEN CAST(strftime('%H', ts) as INTEGER) BETWEEN 14 AND 21 THEN 'День 14-22'
            ELSE 'Ночь 22-06'
          END as shift,
          COUNT(*) as total,
          SUM(CASE WHEN is_success=1 THEN 1 ELSE 0 END) as success
        FROM scan_events
        WHERE date(ts) BETWEEN ? AND ?
        GROUP BY shift ORDER BY total DESC
    """, (date_from, date_to)).fetchall()

    # Лучший день недели
    best_dow = db.execute("""
        SELECT strftime('%w', ts) as dow, COUNT(*) as cnt
        FROM scan_events WHERE date(ts) BETWEEN ? AND ?
        GROUP BY dow ORDER BY cnt DESC LIMIT 1
    """, (date_from, date_to)).fetchone()

    # Пиковый час
    peak_hour = db.execute("""
        SELECT strftime('%H', ts) as hour, COUNT(*) as cnt
        FROM scan_events WHERE date(ts) BETWEEN ? AND ?
        GROUP BY hour ORDER BY cnt DESC LIMIT 1
    """, (date_from, date_to)).fetchone()

    # Среднее сканов в день
    avg_daily = db.execute("""
        SELECT AVG(daily_cnt) as avg FROM (
          SELECT date(ts) as day, COUNT(*) as daily_cnt
          FROM scan_events WHERE date(ts) BETWEEN ? AND ?
          GROUP BY day
        )
    """, (date_from, date_to)).fetchone()

    dow_names = ['Вс','Пн','Вт','Ср','Чт','Пт','Сб']

    def fmt_staff(r):
        d = dict(r)
        total = d["total"] or 1
        d["rate"] = round(d["success"] / total * 100, 1)
        d["avg_per_day"] = round(d["total"] / max(d["active_days"] or 1, 1), 1)
        return d

    return {
        "period":         label,
        "prev_period":    prev_label,
        "date_from":      date_from,
        "date_to":        date_to,
        "kpi":            kpi,
        "hourly":         [dict(r) for r in hourly_cur],
        "daily":          [dict(r) for r in daily],
        "staff":          [fmt_staff(r) for r in staff],
        "staff_daily":    [dict(r) for r in staff_daily],
        "shifts":         [dict(r) for r in shifts],
        "heatmap":        [dict(r) for r in heatmap],
        "problem_goods":  [dict(r) for r in problem_goods],
        "top_goods":      [dict(r) for r in top_goods],
        "locks_count":    locks,
        "active_devices": active_devices,
        "best_dow":       dow_names[int(best_dow["dow"])] if best_dow else "—",
        "peak_hour":      (peak_hour["hour"]+":00") if peak_hour else "—",
        "avg_daily":      round(avg_daily["avg"] or 0, 1),
    }


# ─── Управление устройствами ──────────────────────────────────────────────────

@app.get("/api/device/{device_id}/command")
def get_command(device_id: str, db=Depends(get_db), _=Depends(check_api_key)):
    """ТСД опрашивает каждые 2 сек для мгновенных команд блокировки."""
    device = db.execute(
        "SELECT is_locked, lock_reason, status FROM devices WHERE id=?",
        (device_id,)
    ).fetchone()
    if not device:
        return {"command": "ok"}
    if device["is_locked"]:
        return {
            "command":     "lock",
            "lock_reason": device["lock_reason"] or "Устройство заблокировано"
        }
    return {"command": "ok"}


@app.post("/api/device/{device_id}/lock")
def lock_device(device_id: str, body: LockCommand,
                db=Depends(get_db), _=Depends(check_api_key)):
    db.execute(
        "UPDATE devices SET is_locked=1, lock_reason=?, status='locked_manual' WHERE id=?",
        (body.reason, device_id)
    )
    log_event(device_id, "MANUAL_LOCK", body.reason, db)
    db.commit()
    return {"ok": True}


@app.post("/api/device/{device_id}/unlock")
def unlock_device(device_id: str, db=Depends(get_db), _=Depends(check_api_key)):
    db.execute(
        "UPDATE devices SET is_locked=0, lock_reason=NULL, status='active' WHERE id=?",
        (device_id,)
    )
    log_event(device_id, "MANUAL_UNLOCK", "Разблокировано оператором", db)
    db.commit()
    return {"ok": True}


@app.get("/api/device/{device_id}/scans")
def device_scans(device_id: str, limit: int = 50,
                 db=Depends(get_db), _=Depends(check_api_key)):
    rows = db.execute(
        "SELECT * FROM scan_events WHERE device_id=? ORDER BY ts DESC LIMIT ?",
        (device_id, limit)
    ).fetchall()
    return [dict(r) for r in rows]


@app.post("/api/device/{device_id}/pin_zone")
def pin_zone(device_id: str, db=Depends(get_db), _=Depends(check_api_key)):
    """Привязать устройство к зоне принудительно (игнорировать GPS блокировку)."""
    body = db.execute("SELECT * FROM devices WHERE id=?", (device_id,)).fetchone()
    if not body:
        raise HTTPException(status_code=404, detail="Устройство не найдено")
    # Тело запроса читаем через Request
    return {"ok": True, "message": "используй /pin_zone_name"}

class PinZonePayload(BaseModel):
    zone_name: str  # "" = снять привязку

@app.post("/api/device/{device_id}/set_zone")
def set_pinned_zone(device_id: str, body: PinZonePayload,
                    db=Depends(get_db), _=Depends(check_api_key)):
    """Принудительно привязать устройство к зоне или снять привязку (zone_name='')."""
    db.execute(
        "UPDATE devices SET pinned_zone=? WHERE id=?",
        (body.zone_name, device_id)
    )
    action = f"Привязано к зоне: {body.zone_name}" if body.zone_name else "Привязка к зоне снята"
    log_event(device_id, "ZONE_PINNED", action, db)
    db.commit()
    return {"ok": True, "pinned_zone": body.zone_name}


@app.get("/api/settings")
def get_settings(db=Depends(get_db), _=Depends(check_api_key)):
    """Получить все настройки системы."""
    zones = db.execute("SELECT * FROM zones ORDER BY id").fetchall()
    devices = db.execute("SELECT id, operator, device_model, is_locked FROM devices").fetchall()
    return {
        "zones":   [dict(r) for r in zones],
        "devices": [dict(r) for r in devices],
        "offline_lock_after": 10,
    }


# ─── Управление зонами ────────────────────────────────────────────────────────

class ZonePayload(BaseModel):
    name:     str
    lat:      float
    lon:      float
    radius_m: float
    active:   Optional[int] = 1

@app.post("/api/zones")
def create_zone(body: ZonePayload, db=Depends(get_db), _=Depends(check_api_key)):
    """Создать новую зону."""
    db.execute(
        "INSERT INTO zones(name,lat,lon,radius_m,active) VALUES(?,?,?,?,?)",
        (body.name, body.lat, body.lon, body.radius_m, body.active)
    )
    db.commit()
    zone_id = db.execute("SELECT last_insert_rowid()").fetchone()[0]
    return {"ok": True, "id": zone_id}

@app.put("/api/zones/{zone_id}")
def update_zone(zone_id: int, body: ZonePayload, db=Depends(get_db), _=Depends(check_api_key)):
    """Обновить зону."""
    db.execute(
        "UPDATE zones SET name=?, lat=?, lon=?, radius_m=?, active=? WHERE id=?",
        (body.name, body.lat, body.lon, body.radius_m, body.active, zone_id)
    )
    db.commit()
    return {"ok": True}

@app.delete("/api/zones/{zone_id}")
def delete_zone(zone_id: int, db=Depends(get_db), _=Depends(check_api_key)):
    """Удалить зону."""
    db.execute("DELETE FROM zones WHERE id=?", (zone_id,))
    db.commit()
    return {"ok": True}

@app.post("/api/zones/save_all")
def save_all_zones(zones: list[ZonePayload], db=Depends(get_db), _=Depends(check_api_key)):
    """Сохранить все зоны разом (удаляет старые, вставляет новые)."""
    db.execute("DELETE FROM zones")
    for z in zones:
        db.execute(
            "INSERT INTO zones(name,lat,lon,radius_m,active) VALUES(?,?,?,?,?)",
            (z.name, z.lat, z.lon, z.radius_m, z.active or 1)
        )
    db.commit()
    return {"ok": True, "saved": len(zones)}


@app.get("/")
def serve_dashboard():
    if not os.path.exists("index.html"):
        return JSONResponse({"error": "index.html not found on server"}, status_code=404)
    return FileResponse("index.html", media_type="text/html")


# ─── Датчик удара ─────────────────────────────────────────────────────────────

@app.post("/api/device/impact")
def register_impact(payload: ImpactPayload, db=Depends(get_db), _=Depends(check_api_key)):
    """Регистрация удара/падения ТСД (из акселерометра)."""
    now = datetime.now().isoformat()
    db.execute(
        "INSERT INTO impact_events(device_id,force_g,lat,lon) VALUES(?,?,?,?)",
        (payload.device_id, payload.force_g, payload.lat, payload.lon)
    )
    db.execute(
        "UPDATE devices SET impact_count = impact_count + 1 WHERE id=?",
        (payload.device_id,)
    )
    log_event(payload.device_id, "IMPACT",
              f"Удар {payload.force_g:.1f}G", db)
    db.commit()

    # Алерт через Celery если удар сильный
    if payload.force_g >= 6.0:
        try:
            tasks = _get_celery_tasks()
            if tasks:
                dev = db.execute(
                    "SELECT operator FROM devices WHERE id=?", (payload.device_id,)
                ).fetchone()
                operator = dev["operator"] if dev else payload.device_id
                tasks["send_alert"].delay(
                    "IMPACT", payload.device_id,
                    f"{operator}: удар {payload.force_g:.1f}G"
                )
        except Exception as e:
            log.warning(f"Alert task not sent: {e}")

    return {"ok": True}


@app.get("/api/device/{device_id}/impacts")
def get_impacts(device_id: str, limit: int = 20,
                db=Depends(get_db), _=Depends(check_api_key)):
    rows = db.execute(
        "SELECT * FROM impact_events WHERE device_id=? ORDER BY ts DESC LIMIT ?",
        (device_id, limit)
    ).fetchall()
    return [dict(r) for r in rows]


# ─── Remote Config ─────────────────────────────────────────────────────────────

@app.get("/api/config")
def get_remote_config(db=Depends(get_db), _=Depends(check_api_key)):
    """Получить все настройки Remote Config."""
    rows = db.execute("SELECT key, value, updated FROM remote_config ORDER BY key").fetchall()
    return {r["key"]: {"value": r["value"], "updated": r["updated"]} for r in rows}


@app.post("/api/config")
def set_remote_config(body: RemoteConfigUpdate, db=Depends(get_db), _=Depends(check_api_key)):
    """Установить параметр Remote Config."""
    now = datetime.now().isoformat()
    db.execute(
        "INSERT OR REPLACE INTO remote_config(key, value, updated) VALUES(?,?,?)",
        (body.key, body.value, now)
    )
    db.commit()
    return {"ok": True, "key": body.key, "value": body.value}


@app.post("/api/config/bulk")
def set_remote_config_bulk(
    items: list[RemoteConfigUpdate],
    db=Depends(get_db), _=Depends(check_api_key)
):
    """Обновить несколько параметров за раз."""
    now = datetime.now().isoformat()
    for item in items:
        db.execute(
            "INSERT OR REPLACE INTO remote_config(key,value,updated) VALUES(?,?,?)",
            (item.key, item.value, now)
        )
    db.commit()
    return {"ok": True, "updated": len(items)}


# ─── Здоровье батареи ─────────────────────────────────────────────────────────

@app.get("/api/analytics/battery_health")
def battery_health_report(db=Depends(get_db), _=Depends(check_api_key)):
    """Отчёт о здоровье батарей — предиктивная аналитика."""
    devices = db.execute("""
        SELECT id, operator, device_model, battery, battery_health,
               is_charging, uptime_minutes, last_seen
        FROM devices ORDER BY last_seen DESC
    """).fetchall()

    result = []
    for d in devices:
        dev = dict(d)

        # История разряда только за последние 10 минут (актуальные данные)
        history = db.execute("""
            SELECT battery, ts FROM battery_history
            WHERE device_id=? AND is_charging=0
              AND ts >= datetime('now', '-10 minutes')
            ORDER BY ts DESC LIMIT 20
        """, (d["id"],)).fetchall()

        forecast_mins = None
        discharge_rate = None

        if len(history) >= 3:
            try:
                first = history[-1]; last = history[0]
                t1 = datetime.fromisoformat(first["ts"])
                t2 = datetime.fromisoformat(last["ts"])
                mins = max((t2 - t1).total_seconds() / 60, 1)
                drop = first["battery"] - last["battery"]
                # Считаем только реальный разряд (drop > 0)
                # и только если разница во времени достаточная (> 2 мин)
                if drop > 0 and mins >= 2:
                    discharge_rate = round(drop / mins, 3)  # % в мин
                    if discharge_rate > 0:
                        remaining = max((d["battery"] or 0) - 10, 0)
                        forecast_mins = round(remaining / discharge_rate)
            except:
                pass

        dev["discharge_rate"]   = discharge_rate
        dev["forecast_minutes"] = forecast_mins
        dev["forecast_fmt"]     = fmt_uptime(forecast_mins) if forecast_mins else "—"
        dev["last_seen_fmt"]    = fmt_last_seen(dev.get("last_seen"))
        # Предупреждать если прогноз < 3 часов (независимо от текущего заряда, если он быстро падает)
        dev["will_die_today"]   = (
            forecast_mins is not None and
            forecast_mins < 180
        )
        result.append(dev)

    # Сортируем: сначала проблемные
    result.sort(key=lambda x: (
        0 if x["battery_health"] == "bad"
        else 1 if x["battery_health"] == "warn"
        else 2
    ))
    return result


# ─── WiFi Heatmap ─────────────────────────────────────────────────────────────

@app.get("/api/analytics/wifi_heatmap")
def wifi_heatmap_data(db=Depends(get_db), _=Depends(check_api_key)):
    """Данные тепловой карты WiFi покрытия."""
    rows = db.execute("""
        SELECT lat, lon, rssi, ssid,
               AVG(rssi) OVER (
                   ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
               ) as rssi_smooth,
               ts
        FROM wifi_heatmap
        WHERE lat != 0 AND lon != 0
        ORDER BY ts DESC LIMIT 500
    """).fetchall()
    return [dict(r) for r in rows]


# ─── Ударная статистика ───────────────────────────────────────────────────────

@app.get("/api/analytics/impacts_log")
def impacts_log(limit: int = 100, db=Depends(get_db), _=Depends(check_api_key)):
    """Подробный журнал всех ударов с именем оператора."""
    rows = db.execute("""
        SELECT ie.id, ie.device_id, ie.force_g, ie.lat, ie.lon, ie.ts,
               d.operator
        FROM impact_events ie
        LEFT JOIN devices d ON ie.device_id = d.id
        ORDER BY ie.ts DESC LIMIT ?
    """, (limit,)).fetchall()
    result = []
    for r in rows:
        d = dict(r)
        try:
            dt = datetime.fromisoformat(d["ts"])
            d["ts_fmt"] = dt.strftime("%d.%m.%Y %H:%M:%S")
        except:
            d["ts_fmt"] = d["ts"]
        result.append(d)
    return result


@app.get("/api/analytics/impacts")
def impacts_report(db=Depends(get_db), _=Depends(check_api_key)):
    """Сводка по ударам — кто роняет ТСД чаще всего."""
    rows = db.execute("""
        SELECT d.operator, d.id as device_id, d.device_model,
               d.impact_count,
               COUNT(ie.id) as total_impacts,
               MAX(ie.force_g) as max_force,
               MAX(ie.ts) as last_impact
        FROM devices d
        LEFT JOIN impact_events ie ON d.id = ie.device_id
        GROUP BY d.id
        HAVING d.impact_count > 0
        ORDER BY d.impact_count DESC
    """).fetchall()

    result = []
    for r in rows:
        d = dict(r)
        d["risk"] = "high" if d["impact_count"] >= 5 else "warn" if d["impact_count"] >= 2 else "ok"
        d["last_impact_fmt"] = fmt_last_seen(d.get("last_impact")) if d.get("last_impact") else "—"
        result.append(d)
    return result


# ─── Redis helpers ────────────────────────────────────────────────────────────

CACHE_TTL = 30  # секунд

def _cache_get(key: str):
    """Читаем значение из Redis кеша."""
    try:
        r = get_redis()
        if r:
            import json
            val = r.get(key)
            return json.loads(val) if val else None
    except:
        pass
    return None

def _cache_set(key: str, value, ttl: int = CACHE_TTL):
    """Записываем значение в Redis кеш."""
    try:
        r = get_redis()
        if r:
            import json
            r.setex(key, ttl, json.dumps(value, default=str))
    except:
        pass

def _invalidate_stats_cache(device_id: str = None):
    """Инвалидируем кеш статистики после записи новых данных."""
    try:
        r = get_redis()
        if r:
            keys = r.keys("tsd:stats:*")
            if keys:
                r.delete(*keys)
    except:
        pass


# ─── Celery-статус эндпоинты ──────────────────────────────────────────────────

@app.get("/api/system/status")
def system_status(_=Depends(check_api_key)):
    """Статус всех компонентов системы: Redis, Celery, БД."""
    status = {"api": "ok", "db": "ok", "redis": "unavailable", "celery": "unavailable"}

    # Проверяем Redis
    try:
        r = get_redis()
        if r:
            r.ping()
            info = r.info()
            status["redis"] = "ok"
            status["redis_version"] = info.get("redis_version")
            status["redis_memory"] = info.get("used_memory_human")
            status["redis_clients"] = info.get("connected_clients")
    except Exception as e:
        status["redis_error"] = str(e)

    # Проверяем Celery через Redis
    try:
        tasks = _get_celery_tasks()
        if tasks:
            i = tasks["process_scan_analytics"].app.control.inspect(timeout=2)
            active = i.active()
            status["celery"] = "ok"
            status["celery_workers"] = len(active) if active else 0
    except Exception as e:
        status["celery_error"] = str(e)

    return status


@app.post("/api/system/trigger_cleanup")
def trigger_cleanup(_=Depends(check_api_key)):
    """Вручную запустить очистку старых данных."""
    try:
        from celery_app import cleanup_old_data
        task = cleanup_old_data.delay()
        return {"ok": True, "task_id": task.id, "message": "Задача очистки запущена"}
    except Exception as e:
        return {"ok": False, "error": str(e), "message": "Celery недоступен — очистка не запущена"}


@app.post("/api/system/trigger_battery_check")
def trigger_battery_check(_=Depends(check_api_key)):
    """Вручную запустить проверку здоровья батарей."""
    try:
        from celery_app import update_battery_health
        task = update_battery_health.delay()
        return {"ok": True, "task_id": task.id}
    except Exception as e:
        return {"ok": False, "error": str(e)}


@app.get("/api/system/cache_stats")
def cache_stats(_=Depends(check_api_key)):
    """Статистика Redis кеша."""
    try:
        r = get_redis()
        if not r:
            return {"redis": "unavailable"}
        keys = r.keys("tsd:*")
        return {
            "redis": "ok",
            "cached_keys": len(keys),
            "keys": keys[:20],
        }
    except Exception as e:
        return {"redis": "error", "detail": str(e)}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=9000, reload=True)