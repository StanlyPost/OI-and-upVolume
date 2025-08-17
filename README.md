
ALPINE-style early-move scanner (Binance spot + futures OI) -> Telegram alerts

Идея:
- Spot (ранний сигнал): ищем свечи 1m, где доминируют агрессивные покупки (taker buy quote volume / quote volume),
  объём резко выше недавней базы и есть импульс по цене. Это приближённая метрика "топ по спотовым покупкам".
- Futures: отслеживаем рост Open Interest (USDT-M) по /fapi/v1/openInterest и алертим резкие приросты.
- Отправка алертов в Telegram. Встроенная защита от спама и дублирующих сигналов.

Зависимости: aiohttp, asyncio, python-telegram-bot не требуется (используем простой HTTP).
Запуск: python3 alpine_scanner.py
Совет: добавьте в systemd для 24/7 (пример юнита внизу файла).

Добавлено:
- Счётчик упоминаний токена за 24 часа (скользящее окно).
- Новый спотовый сигнал: "откуп после падения" (падение ≥ DIP_MIN_DROP_PCT и при этом доминация покупателей высокая).
- OI-сканер по всей USDT-M вселенной, а не по трём тикерам.

Зависимости: aiohttp, asyncio
Запуск: python3 alpine_scanner.py
