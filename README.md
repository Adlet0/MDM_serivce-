# TSD Monitor — Система мониторинга терминалов сбора данных

## Архитектура

```
┌─────────────┐    Wi-Fi / LAN    ┌──────────────────┐
│  ТСД (Android)  │ ──────────────▶ │  Сервер (Python)  │
│  Zebra/Honeywell │ ◀────────────── │  FastAPI + SQLite │
│  Агент (APK)    │  команды блок.  └────────┬─────────┘
└─────────────┘                             │ HTTP
                                            ▼
                                   ┌─────────────────┐
                                   │  Дашборд (HTML) │
                                   │  Браузер/ПК     │
                                   └─────────────────┘
```

---

## Быстрый старт — Сервер

### 1. Установка зависимостей

```bash
cd server/
pip install -r requirements.txt
```

### 2. Настройка API ключа

```bash
export TSD_API_KEY="ваш-секретный-ключ"
```

### 3. Запуск

```bash
python main.py
# Сервер доступен по: http://0.0.0.0:9000
# Документация API: http://localhost:9000/docs
```

### 4. Автозапуск (systemd)

```ini
# /etc/systemd/system/tsd-monitor.service
[Unit]
Description=TSD Monitor API
After=network.target

[Service]
WorkingDirectory=/opt/tsd_monitor/server
ExecStart=/usr/bin/python3 main.py
Environment=TSD_API_KEY=ваш-секретный-ключ
Restart=always

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable tsd-monitor
sudo systemctl start tsd-monitor
```

---

## Дашборд

Откройте `dashboard/index.html` в браузере.

В поле **"Сервер API"** введите IP вашего сервера:
```
http://192.168.1.100:9000
```

Введите API ключ → нажмите **Подключить**.

Дашборд автообновляется каждые 30 секунд.

---

## API для Android агента

### Heartbeat (главный запрос — каждые 30 сек)

```
POST /api/device/heartbeat
x-api-key: ваш-ключ

{
  "device_id": "TSD-001",
  "operator":  "Петров С.И.",
  "lat":        43.238,
  "lon":        76.889,
  "scans":      142,
  "battery":    78
}
```

**Ответ:**
```json
{
  "command":     "ok",       // "ok" | "lock" | "unlock"
  "lock_reason": null,
  "in_zone":     true,
  "zone_name":   "Склад А",
  "server_time": "2026-03-17T14:22:00"
}
```

> Если `command = "lock"` → агент блокирует экран DevicePolicyManager.lockNow()
> Если `command = "unlock"` → снимаем блокировку

### Регистрация скана

```
POST /api/scan
x-api-key: ваш-ключ

{
  "device_id": "TSD-001",
  "barcode":   "4600001234567",
  "lat":       43.238,
  "lon":       76.889
}
```

### Регистрация устройства (первый запуск)

```
POST /api/device/register
{
  "device_id": "TSD-001",
  "name":      "ТСД Склад А",
  "operator":  "Петров С.И."
}
```

---

## Android агент — установка (Zebra / Honeywell)

### Что нужно разработчику

1. **Минимальный агент** — Background Service на Kotlin
2. **Разрешения в AndroidManifest.xml:**
   ```xml
   <uses-permission android:name="android.permission.ACCESS_FINE_LOCATION"/>
   <uses-permission android:name="android.permission.INTERNET"/>
   <uses-permission android:name="android.permission.BIND_DEVICE_ADMIN"/>
   ```
3. **Для блокировки экрана** — Device Admin receiver:
   ```xml
   <receiver android:name=".TsdAdminReceiver"
             android:permission="android.permission.BIND_DEVICE_ADMIN">
     <meta-data android:name="android.app.device_admin"
                android:resource="@xml/device_admin"/>
   </receiver>
   ```
4. **Сканер (DataWedge / Zebra)** — BroadcastReceiver на Intent
   `com.symbol.datawedge.data_string`
5. **Honeywell** — Intent `com.honeywell.aidc.action.BARCODE_DATA`

### Файл конфигурации на устройстве

Сохранить в `/sdcard/tsd_config.json`:
```json
{
  "server_url": "http://192.168.1.100:9000",
  "api_key":    "ваш-секретный-ключ",
  "device_id":  "TSD-001",
  "operator":   "Петров С.И.",
  "heartbeat_interval_sec": 30
}
```

---

## Геозоны

Зоны настраиваются в дашборде (вкладка **Настройки → Геозоны**) или напрямую в SQLite:

```sql
INSERT INTO zones(name, lat, lon, radius_m) VALUES
  ('Склад А', 43.238, 76.889, 300),
  ('Склад Б', 43.241, 76.895, 200);
```

**Логика:**
- ТСД каждые 30 сек шлёт GPS координаты
- Сервер проверяет: попадает ли точка в радиус хотя бы одной зоны
- Если НЕТ → команда `lock`, устройство блокируется
- Если вернулся → команда `unlock` (авто-разблокировка для гео-блоков)
- Ручной блок не снимается автоматически — только оператор

---

## Файлы проекта

```
tsd_project/
├── server/
│   ├── main.py                  # FastAPI сервер
│   ├── requirements.txt         # Python зависимости
│   └── tsd_agent_android.py     # Симуляция + Kotlin сниппеты
├── dashboard/
│   └── index.html               # Веб-дашборд (без зависимостей)
└── docs/
    └── README.md                # Эта документация
```
