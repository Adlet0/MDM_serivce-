"""
Celery + Redis — фоновые задачи TSD Monitor
============================================
Что делает Celery в этом проекте:
  1. Тяжёлая аналитика (бизнес-отчёты) — не блокирует API
  2. Рассылка алертов при критических событиях
  3. Очистка старых данных (ротация БД)
  4. Предрасчёт здоровья батарей
  5. Пакетная обработка сканов
"""

from celery import Celery
from celery.schedules import crontab
import os, sqlite3, logging
from datetime import datetime, timedelta

log = logging.getLogger(__name__)

# ─── Настройка ────────────────────────────────────────────────────────────────

BROKER_URL  = os.environ.get("CELERY_BROKER_URL",    "redis://localhost:6379/0")
BACKEND_URL = os.environ.get("CELERY_RESULT_BACKEND", "redis://localhost:6379/0")
DB_PATH     = os.environ.get("DB_PATH", "tsd_monitor.db")

celery_app = Celery("mdm_tasks", broker=BROKER_URL, backend=BACKEND_URL)

celery_app.conf.update(
    task_serializer    = "json",
    result_serializer  = "json",
    accept_content     = ["json"],
    timezone           = "Asia/Almaty",
    enable_utc         = True,
    task_track_started = True,
    result_expires     = 3600,   # результаты хранить 1 час

    # Очереди: высокий приоритет для критичных задач
    task_queues = {
        "critical": {"exchange": "critical", "routing_key": "critical"},
        "default":  {"exchange": "default",  "routing_key": "default"},
        "analytics":{"exchange": "analytics","routing_key": "analytics"},
    },
    task_default_queue       = "default",
    task_default_routing_key = "default",
)

# ─── Периодические задачи (Celery Beat) ───────────────────────────────────────

celery_app.conf.beat_schedule = {
    # Каждые 5 минут — проверка здоровья батарей
    "battery-health-check": {
        "task":     "update_battery_health",
        "schedule": 300,  # каждые 5 мин
        "options":  {"queue": "default"},
    },
    # Каждую ночь в 02:00 — очистка старых данных
    "cleanup-old-data": {
        "task":     "cleanup_old_data",
        "schedule": crontab(hour=2, minute=0),
        "options":  {"queue": "default"},
    },
    # Каждые 10 минут — проверка неактивных устройств
    "check-offline-devices": {
        "task":     "check_offline_devices",
        "schedule": 600,
        "options":  {"queue": "critical"},
    },
    # Каждый час — пересчёт статистики
    "recalculate-stats": {
        "task":     "recalculate_daily_stats",
        "schedule": crontab(minute=0),
        "options":  {"queue": "analytics"},
    },
}


# ─── Утилиты ──────────────────────────────────────────────────────────────────

def get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


# ─── ЗАДАЧИ ───────────────────────────────────────────────────────────────────

@celery_app.task(name="process_scan_analytics", queue="analytics", bind=True, max_retries=3)
def process_scan_analytics(self, scan_data: list):
    """
    Пакетная аналитика сканов.
    Вызывается после batch-загрузки сканов с ТСД.
    scan_data = список словарей [{device_id, barcode, is_success, ts}, ...]
    """
    try:
        db = get_db()
        today = datetime.now().strftime("%Y-%m-%d")

        stats = {
            "total":   len(scan_data),
            "success": sum(1 for s in scan_data if s.get("is_success")),
            "failed":  sum(1 for s in scan_data if not s.get("is_success")),
            "devices": list({s["device_id"] for s in scan_data if s.get("device_id")}),
        }

        # Обновляем scans_today для каждого устройства
        for device_id in stats["devices"]:
            cnt = db.execute(
                "SELECT COUNT(*) as c FROM scan_events WHERE device_id=? AND date(ts)=?",
                (device_id, today)
            ).fetchone()["c"]
            db.execute(
                "UPDATE devices SET scans_today=? WHERE id=?",
                (cnt, device_id)
            )
        db.commit()
        db.close()

        log.info(f"process_scan_analytics: обработано {stats['total']} сканов")
        return {"status": "success", **stats}

    except Exception as exc:
        log.error(f"process_scan_analytics error: {exc}")
        raise self.retry(exc=exc, countdown=30)


@celery_app.task(name="update_battery_health", queue="default")
def update_battery_health():
    """
    Пересчитывает battery_health для всех устройств
    на основе последних 10 минут battery_history.
    """
    db = get_db()
    devices = db.execute("SELECT id, battery, is_charging FROM devices").fetchall()
    updated = 0

    for d in devices:
        if d["is_charging"]:
            continue

        history = db.execute("""
            SELECT battery, ts FROM battery_history
            WHERE device_id=? AND is_charging=0
              AND ts >= datetime('now', '-10 minutes')
            ORDER BY ts DESC LIMIT 20
        """, (d["id"],)).fetchall()

        if len(history) < 3:
            continue

        try:
            first = history[-1]; last = history[0]
            t1 = datetime.fromisoformat(first["ts"])
            t2 = datetime.fromisoformat(last["ts"])
            mins = max((t2 - t1).total_seconds() / 60, 1)
            drop = first["battery"] - last["battery"]

            if drop <= 0 or mins < 2:
                health = "unknown"
            else:
                rate = drop / mins
                if rate > 2.0:   health = "bad"
                elif rate > 1.0: health = "warn"
                else:            health = "good"

            db.execute(
                "UPDATE devices SET battery_health=? WHERE id=?",
                (health, d["id"])
            )
            updated += 1
        except Exception as e:
            log.warning(f"battery_health update error for {d['id']}: {e}")

    db.commit()
    db.close()
    log.info(f"update_battery_health: обновлено {updated} устройств")
    return {"updated": updated}


@celery_app.task(name="check_offline_devices", queue="critical")
def check_offline_devices():
    """
    Проверяет устройства которые не выходили на связь > 10 минут.
    Пишет событие OFFLINE в event_log.
    """
    db = get_db()
    threshold = (datetime.now() - timedelta(minutes=10)).isoformat()

    offline = db.execute("""
        SELECT id, operator, last_seen FROM devices
        WHERE last_seen < ? AND status != 'offline'
    """, (threshold,)).fetchall()

    for d in offline:
        db.execute(
            "UPDATE devices SET status='offline' WHERE id=?",
            (d["id"],)
        )
        db.execute(
            "INSERT INTO event_log(device_id, event, details) VALUES(?,?,?)",
            (d["id"], "OFFLINE",
             f"Нет связи с {d['last_seen'][:16] if d['last_seen'] else '—'}")
        )
        log.warning(f"Device offline: {d['id']} ({d['operator']})")

    # Возвращаем статус 'active' устройствам которые снова появились
    online_threshold = (datetime.now() - timedelta(minutes=2)).isoformat()
    db.execute("""
        UPDATE devices SET status='active'
        WHERE last_seen >= ? AND status='offline' AND is_locked=0
    """, (online_threshold,))

    db.commit()
    db.close()
    return {"offline_count": len(offline)}


@celery_app.task(name="cleanup_old_data", queue="default")
def cleanup_old_data(days_keep: int = 30):
    """
    Очистка старых данных:
    - battery_history > 30 дней
    - wifi_heatmap > 30 дней
    - event_log > 90 дней
    - scan_events > 90 дней
    """
    db = get_db()
    cutoff_30  = (datetime.now() - timedelta(days=days_keep)).isoformat()
    cutoff_90  = (datetime.now() - timedelta(days=90)).isoformat()
    cutoff_200 = (datetime.now() - timedelta(days=200)).isoformat()

    results = {}

    # battery_history — оставляем 30 дней
    r = db.execute("DELETE FROM battery_history WHERE ts < ?", (cutoff_30,))
    results["battery_history"] = r.rowcount

    # wifi_heatmap — оставляем 30 дней
    r = db.execute("DELETE FROM wifi_heatmap WHERE ts < ?", (cutoff_30,))
    results["wifi_heatmap"] = r.rowcount

    # event_log — оставляем 90 дней
    r = db.execute("DELETE FROM event_log WHERE ts < ?", (cutoff_90,))
    results["event_log"] = r.rowcount

    # scan_events — оставляем 90 дней
    r = db.execute("DELETE FROM scan_events WHERE ts < ?", (cutoff_90,))
    results["scan_events"] = r.rowcount

    db.execute("VACUUM")  # сжимаем БД после удаления
    db.commit()
    db.close()

    log.info(f"cleanup_old_data: удалено {results}")
    return {"status": "ok", "deleted": results}


@celery_app.task(name="recalculate_daily_stats", queue="analytics")
def recalculate_daily_stats():
    """
    Пересчитывает scans_today для всех устройств из реальных данных scan_events.
    Запускается каждый час чтобы синхронизировать heartbeat-счётчик с БД.
    """
    db = get_db()
    today = datetime.now().strftime("%Y-%m-%d")

    rows = db.execute("""
        SELECT device_id, COUNT(*) as cnt
        FROM scan_events
        WHERE date(ts) = ?
        GROUP BY device_id
    """, (today,)).fetchall()

    for r in rows:
        db.execute(
            "UPDATE devices SET scans_today=? WHERE id=?",
            (r["cnt"], r["device_id"])
        )

    db.commit()
    db.close()
    log.info(f"recalculate_daily_stats: обновлено {len(rows)} устройств")
    return {"updated": len(rows), "date": today}


@celery_app.task(name="send_alert", queue="critical", bind=True, max_retries=5)
def send_alert(self, alert_type: str, device_id: str, details: str):
    """
    Отправка алерта (webhook / Telegram / Email).
    alert_type: 'IMPACT' | 'GEO_LOCK' | 'LOW_BATTERY' | 'OFFLINE' | 'BATTERY_BAD'
    """
    try:
        webhook_url = os.environ.get("ALERT_WEBHOOK_URL")
        if not webhook_url:
            log.info(f"Alert (no webhook): {alert_type} | {device_id} | {details}")
            return {"sent": False, "reason": "no webhook configured"}

        import urllib.request, json as _json
        payload = _json.dumps({
            "alert_type": alert_type,
            "device_id":  device_id,
            "details":    details,
            "ts":         datetime.now().isoformat(),
        }).encode()

        req = urllib.request.Request(
            webhook_url,
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST"
        )
        urllib.request.urlopen(req, timeout=5)
        log.info(f"Alert sent: {alert_type} | {device_id}")
        return {"sent": True}

    except Exception as exc:
        log.error(f"send_alert error: {exc}")
        raise self.retry(exc=exc, countdown=60)