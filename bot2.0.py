#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ALPINE-style early-move scanner (Binance spot + futures OI) -> Telegram alerts

Идея:
- Spot (ранний сигнал): ищем свечи 1m, где доминируют агрессивные покупки (taker buy quote volume / quote volume),
  объём резко выше недавней базы и есть импульс по цене. Это приближённая метрика "топ по спотовым покупкам".
- Futures: отслеживаем рост Open Interest (USDT-M) по /fapi/v1/openInterest и алертим резкие приросты.
- Отправка алертов в Telegram. Встроенная защита от спама и дублирующих сигналов.

Зависимости: aiohttp, asyncio, python-telegram-bot не требуется (используем простой HTTP).
Запуск: python3 alpine_scanner.py
Совет: добавьте в systemd для 24/7 (пример юнита внизу файла).
"""

import asyncio
import aiohttp
import time
import math
import logging
from collections import deque, defaultdict
from statistics import median
from datetime import datetime, timezone, timedelta
import os
import json

# ====================== НАСТРОЙКИ ======================

BINANCE_REST = "https://api.binance.com"
BINANCE_FUTURES = "https://fapi.binance.com"

# Вселенная:
QUOTE = "USDT"              # работать по *USDT
EXCLUDE = {"BUSDUSDT", "FDUSDUSDT"}  # явные исключения

# Частоты опроса
SPOT_SCAN_INTERVAL_SEC = 15     # раз в 15с сканируем спот 1m
FUT_OI_SCAN_INTERVAL_SEC = 30   # раз в 30с сканируем OI
REFRESH_SYMBOLS_EVERY_MIN = 30  # обновлять список инструментов раз в 30 мин

# Пороговые условия для спота (ранний сигнал)
MIN_PRICE_CHANGE_PCT = 0.4      # прирост цены текущей 1m свечи к предыдущему close, %
MIN_TAKER_BUY_DOMINANCE = 0.60  # доля агрессивных покупок (tbqv / qav)
VOLUME_SPIKE_MULT = 2.5         # кратность всплеска quote объёма к медиане последних 20 мин
TOP_N_SPOT_PER_SCAN = 5         # максимум символов в одном скане для алерта

# Пороговые условия для OI (USDT-M futures)
MIN_OI_GROWTH_PCT_1M = 4.0      # рост OI за минуту, %
MIN_OI_ABS_USD = 100_000        # минимальный абсолютный OI в $ чтобы фильтровать пустышки
TOP_N_OI_PER_SCAN = 5           # максимум символов в одном скане для алерта

# Telegram
TELEGRAM_BOT_TOKEN = os.getenv("TG_TOKEN", "PASTE_YOUR_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TG_CHAT_ID", "PASTE_YOUR_CHAT_ID")

# Антиспам
ALERT_COOLDOWN_MIN = 10         # минимум минут между повторами сигнала по тому же символу и типу
MAX_ERRORS_BEFORE_BACKOFF = 5

# Логи
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")


# ====================== УТИЛИТЫ ======================

def pct(a, b):
    try:
        return (a - b) / b * 100.0
    except Exception:
        return 0.0

def now_ts():
    return int(time.time())

def ts_to_str(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")

async def send_telegram(session: aiohttp.ClientSession, text: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID or "PASTE_YOUR" in TELEGRAM_BOT_TOKEN:
        logging.warning("Telegram token/chat_id не заданы — алерты в Telegram отключены.")
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
    try:
        async with session.post(url, data=payload, timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status != 200:
                logging.warning("Ошибка отправки в Telegram: %s", await r.text())
    except Exception as e:
        logging.exception("Исключение при отправке в Telegram: %s", e)

async def fetch_json(session: aiohttp.ClientSession, url: str, params=None, base="spot"):
    try:
        timeout = aiohttp.ClientTimeout(total=10)
        async with session.get(url, params=params, timeout=timeout) as r:
            if r.status != 200:
                txt = await r.text()
                logging.warning("HTTP %s %s -> %s %s", base, url, r.status, txt[:200])
                return None
            return await r.json()
    except Exception as e:
        logging.warning("Fetch error %s %s: %s", base, url, e)
        return None


# ====================== СЕРВИС ДАННЫХ ======================

class BinanceUniverse:
    def __init__(self):
        self.symbols_spot = set()
        self.symbols_fut = set()
        self.last_refresh = 0

    async def refresh(self, session: aiohttp.ClientSession):
        now = now_ts()
        if now - self.last_refresh < REFRESH_SYMBOLS_EVERY_MIN * 60 and self.symbols_spot and self.symbols_fut:
            return
        # spot
        ex = await fetch_json(session, f"{BINANCE_REST}/api/v3/exchangeInfo")
        spot = set()
        if ex and "symbols" in ex:
            for s in ex["symbols"]:
                if s.get("status") != "TRADING":
                    continue
                sym = s["symbol"]
                if not sym.endswith(QUOTE):
                    continue
                if sym in EXCLUDE:
                    continue
                spot.add(sym)
        # futures (USDT-M)
        fut = await fetch_json(session, f"{BINANCE_FUTURES}/fapi/v1/exchangeInfo", base="futures")
        futs = set()
        if fut and "symbols" in fut:
            for s in fut["symbols"]:
                if s.get("status") != "TRADING":
                    continue
                sym = s["symbol"]
                if not sym.endswith(QUOTE):
                    continue
                futs.add(sym)
        self.symbols_spot = spot
        self.symbols_fut = futs
        self.last_refresh = now
        logging.info("Вселенная обновлена: spot=%d, futures=%d", len(spot), len(futs))


# ====================== СПОТ-СКАНЕР ======================

class SpotScanner:
    def __init__(self):
        # для антиспама запомним время последнего алерта по символу
        self.last_alert_ts = {}

    async def scan(self, session: aiohttp.ClientSession, symbols: list[str]):
        # Получаем 30 последних 1m свечей для каждого символа (batch последовательно, чтобы не словить бан)
        candidates = []
        for sym in symbols:
            kl = await fetch_json(
                session,
                f"{BINANCE_REST}/api/v3/klines",
                params={"symbol": sym, "interval": "1m", "limit": 30},
                base="spot",
            )
            if not kl or len(kl) < 3:
                continue
            # Индексы Binance Kline:
            # [0] open time, [1] open, [2] high, [3] low, [4] close, [5] volume (base),
            # [6] close time, [7] quote asset volume, [8] number of trades,
            # [9] taker buy base asset volume, [10] taker buy quote asset volume, [11] ignore
            *prev, cur = kl[:-1], kl[-1]

            # Последние 20 для оценки базового объёма
            tail = kl[-21:-1]  # 20 предыдущих
            if len(tail) < 10:
                continue

            try:
                prev_close = float(kl[-2][4])
                cur_close = float(cur[4])
                quote_vols = [float(x[7]) for x in tail]
                base_med = median(quote_vols)
                cur_q = float(cur[7])
                cur_tbq = float(cur[10])
                dominance = cur_tbq / cur_q if cur_q > 0 else 0.0
                dprice = pct(cur_close, prev_close)

                # фильтры
                if dprice >= MIN_PRICE_CHANGE_PCT and dominance >= MIN_TAKER_BUY_DOMINANCE and cur_q >= base_med * VOLUME_SPIKE_MULT:
                    strength = (dprice * 0.5) + ((dominance - 0.5) * 100 * 0.3) + (min(cur_q / (base_med + 1e-9), 5) * 0.2)
                    candidates.append({
                        "symbol": sym,
                        "dprice": dprice,
                        "dominance": dominance,
                        "q_spike": cur_q / (base_med + 1e-9),
                        "strength": strength,
                        "cur_q": cur_q,
                    })
            except Exception:
                continue

            # Вежливая пауза, чтобы не спамить API
            await asyncio.sleep(0.02)

        # Возьмём топ-N
        candidates.sort(key=lambda x: x["strength"], reverse=True)
        return candidates[:TOP_N_SPOT_PER_SCAN]

    def should_alert(self, symbol: str, kind: str) -> bool:
        key = f"{symbol}:{kind}"
        last = self.last_alert_ts.get(key, 0)
        if now_ts() - last >= ALERT_COOLDOWN_MIN * 60:
            self.last_alert_ts[key] = now_ts()
            return True
        return False


# ====================== OI-СКАНЕР (FUTURES USDT-M) ======================

class OIScanner:
    def __init__(self):
        self.prev_oi = {}         # symbol -> (ts, oi_float)
        self.last_alert_ts = {}

    async def scan(self, session: aiohttp.ClientSession, symbols: list[str]):
        items = []
        for sym in symbols:
            data = await fetch_json(
                session,
                f"{BINANCE_FUTURES}/fapi/v1/openInterest",
                params={"symbol": sym},
                base="futures",
            )
            if not data or "openInterest" not in data:
                continue
            try:
                oi_cur = float(data["openInterest"])
            except Exception:
                continue

            # Нужно оценить OI в $ — приблизим умножением на текущую цену mark price
            mark = await fetch_json(
                session,
                f"{BINANCE_FUTURES}/fapi/v1/premiumIndex",
                params={"symbol": sym},
                base="futures",
            )
            price = None
            if mark and "markPrice" in mark:
                try:
                    price = float(mark["markPrice"])
                except Exception:
                    price = None
            # если не смогли получить цену, пропускаем фильтр по абсолюту чуть позже

            ts_now = now_ts()
            if sym in self.prev_oi:
                ts_prev, oi_prev = self.prev_oi[sym]
                growth_pct = pct(oi_cur, oi_prev)
            else:
                growth_pct = 0.0

            self.prev_oi[sym] = (ts_now, oi_cur)

            # Абсолютный OI в $ (грубая оценка)
            oi_abs_usd = oi_cur * (price if price else 0.0)

            items.append({
                "symbol": sym,
                "oi_cur": oi_cur,
                "oi_abs_usd": oi_abs_usd,
                "growth_pct": growth_pct,
            })

            await asyncio.sleep(0.01)

        # фильтрация и сортировка
        filtered = [x for x in items if x["growth_pct"] >= MIN_OI_GROWTH_PCT_1M and x["oi_abs_usd"] >= MIN_OI_ABS_USD]
        filtered.sort(key=lambda x: (x["growth_pct"], x["oi_abs_usd"]), reverse=True)
        return filtered[:TOP_N_OI_PER_SCAN]

    def should_alert(self, symbol: str, kind: str) -> bool:
        key = f"{symbol}:{kind}"
        last = self.last_alert_ts.get(key, 0)
        if now_ts() - last >= ALERT_COOLDOWN_MIN * 60:
            self.last_alert_ts[key] = now_ts()
            return True
        return False


# ====================== ОРКЕСТРАТОР ======================

class Runner:
    def __init__(self):
        self.universe = BinanceUniverse()
        self.spot = SpotScanner()
        self.oi = OIScanner()
        self.err_count = 0

    async def run(self):
        logging.basicConfig(
            level=getattr(logging, LOG_LEVEL.upper(), logging.INFO),
            format="%(asctime)s - %(levelname)s - %(message)s",
        )
        async with aiohttp.ClientSession() as session:
            await self.universe.refresh(session)
            last_spot = 0
            last_oi = 0
            while True:
                try:
                    now = now_ts()
                    # периодически обновляем вселенную
                    await self.universe.refresh(session)

                    # SPOT scan
                    if now - last_spot >= SPOT_SCAN_INTERVAL_SEC:
                        last_spot = now
                        symbols = sorted(list(self.universe.symbols_spot))[:800]  # безопасный лимит
                        top_spot = await self.spot.scan(session, symbols)
                        if top_spot:
                            lines = []
                            for it in top_spot:
                                sym = it["symbol"]
                                if self.spot.should_alert(sym, "SPOT"):
                                    lines.append(
                                        f"• <b>{sym}</b> | ΔP 1m: <b>{it['dprice']:.2f}%</b>, "
                                        f"TB Buy Dom: <b>{it['dominance']*100:.1f}%</b>, "
                                        f"Vol spike: ×<b>{it['q_spike']:.1f}</b>"
                                    )
                            if lines:
                                msg = "<b>SPOT ранний импульс (1m)</b>\n" + "\n".join(lines)
                                await send_telegram(session, msg)

                    # OI scan
                    if now - last_oi >= FUT_OI_SCAN_INTERVAL_SEC:
                        last_oi = now
                        symbols = sorted(list(self.universe.symbols_fut))[:800]
                        top_oi = await self.oi.scan(session, symbols)
                        if top_oi:
                            lines = []
                            for it in top_oi:
                                sym = it["symbol"]
                                if self.oi.should_alert(sym, "OI"):
                                    lines.append(
                                        f"• <b>{sym}</b> | OI 1m: <b>+{it['growth_pct']:.2f}%</b>, "
                                        f"OI≈ <b>{int(it['oi_abs_usd']):,}$</b>".replace(",", " ")
                                    )
                            if lines:
                                msg = "<b>Futures OI рост (USDT-M)</b>\n" + "\n".join(lines)
                                await send_telegram(session, msg)

                    await asyncio.sleep(1)
                    self.err_count = 0

                except Exception as e:
                    self.err_count += 1
                    logging.exception("Цикл упал: %s", e)
                    backoff = min(60, 2 ** min(self.err_count, 6))
                    await asyncio.sleep(backoff)

# ====================== MAIN ======================

if __name__ == "__main__":
    try:
        asyncio.run(Runner().run())
    except KeyboardInterrupt:
        print("Stopped by user")

# ====================== ПРИМЕР systemd юнита ======================
"""
Создайте файл /etc/systemd/system/alpine_scanner.service со следующим содержимым:

[Unit]
Description=ALPINE-style scanner (Binance spot + OI) -> Telegram
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=YOUR_USER
WorkingDirectory=/path/to/bot/dir
Environment=TG_TOKEN=123456:ABC... TG_CHAT_ID=123456789 LOG_LEVEL=INFO
ExecStart=/usr/bin/python3 /path/to/bot/dir/alpine_scanner.py
Restart=always
RestartSec=5
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target

Команды:
sudo systemctl daemon-reload
sudo systemctl enable --now alpine_scanner.service
journalctl -u alpine_scanner.service -f
"""
