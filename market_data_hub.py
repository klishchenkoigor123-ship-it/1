"""
market_data_hub.py — единая вычислительная база для всей семьи сканеров.

Держит ОДИН набор WS-подключений ccxt.pro к Binance USDT-M Futures на весь
universe символов и публикует нормализованные данные (закрытые+текущая
свеча OHLCV, OI, funding, BTC-trend контекст, CVD) в Redis. Сканеры читают
эти данные через hub_client.py вместо собственных watch_ohlcv/watch_trades-
подписок — устраняет дублирование WS-коннектов и REST-опросов между
независимыми процессами семьи (ema9/retest/false_breakout/bb_fb/bb_kc/hs/
orderbook_wall/level_approach/trend_confirmation/trend_squeeze/
liquidity_sweep/trend_oi_resilience).

CVD (ENABLE_CVD_TRACKING, см. ниже): отдельный набор WS-подписок на сырые
trades (watch_trades_for_symbols) на весь universe — считает ДВА
running-счетчика на символ (signed quote-volume delta и суммарный notional
без знака) и публикует per-bar дельты ("cvd"/"cvd_total"-поля, schema v3)
прямо в md:kline при закрытии каждого бара, для ЛЮБОГО ТФ из TIMEFRAMES
сразу. Раньше 4 бота (retest/trend_squeeze/trend_oi_resilience/
bb_kc_squeeze) поднимали для этого СВОИ независимые trades-подписки на те
же символы — самый тяжелый по трафику тип данных (тик на каждую сделку, а
не раз в закрытие бара) был задублирован N раз, что сводило на нет
экономию от дедупликации OHLCV. Централизация здесь убирает это
дублирование. bb_kc_squeeze — единственный из четырех, кому был нужен ещё
и cvd_total (для CVD в % от объема, а не абсолютным числом) — до schema v3
хаб отдавал только "cvd", этого было недостаточно, и bb_kc держал
локальную trades-подписку параллельно с хабовым OHLCV (см. историю
bb_kc_squeeze_scanner.py: USE_DATA_HUB покрывал OHLCV, но не CVD).

Архитектура WS-стриминга (чанкинг, reconnect с jitter, watchdog по
staleness, подавление эха "Connector is closed"/"closing code 1006") — 1:1
перенесена из ema9_cross_scanner.py, единственного места, где эти паттерны
уже проверены в бою. Дальше НЕ трогать без крайней необходимости — это
исторически самая нестабильная часть системы.

Локальный стакан (L2 orderbook) сюда сознательно НЕ включен: у
orderbook_wall_scanner.py и orderbook_density.py подписки точечные,
touch-triggered на конкретный символ в конкретный момент, а не постоянный
широковещательный поток на весь universe — тащить их через хаб добавило бы
задержку именно там, где она критична, без выигрыша в дедупликации.
"""
import asyncio
import collections
import ctypes
import logging
import os
import random
import resource
import signal
import socket
import statistics
import time
from collections import deque
from pathlib import Path

import ccxt.pro as ccxtpro
import ccxt.async_support as ccxt_async
import redis.asyncio as aioredis
from dotenv import load_dotenv

from symbol_map_multi_exchange import load_symbol_map, DEFAULT_MAP_PATH

try:
    import uvloop
    UVLOOP_AVAILABLE = True
except ImportError:
    UVLOOP_AVAILABLE = False

from hub_common import (
    SCHEMA_VERSION,
    kline_stream_key, kline_live_key, oi_key, oi_hist_stream_key,
    funding_key, volume_key, BTC_TREND_KEY, SYMBOLS_SET_KEY, HUB_HEARTBEAT_KEY,
    HUB_CONFIG_KEY, encode_kline, encode_oi_point, with_recv_ts,
    hub_heartbeat_key, symbols_set_key,
    REST_BAN_UNTIL_KEY, record_possible_rest_ban, wait_if_rest_banned,
    oi_agg_key, oi_agg_hist_stream_key, cvd_agg_key, top_trader_agg_key,
    encode_oi_agg, encode_oi_agg_hist_point, encode_cvd_agg, encode_top_trader_agg,
    SESSION_BOUND_SYMBOLS_KEY,
)

env_path = Path(__file__).resolve().parent / "market_data_hub.env"
print(f"📁 Проверка .env: путь = {env_path} | Файл найден: {env_path.exists()}")
load_dotenv(dotenv_path=env_path, override=True, encoding="utf-8-sig")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

# --- КОНФИГ ------------------------------------------------------------- #
REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")

# Universe хаба ДОЛЖЕН быть суперсетом относительно всех сканеров-
# потребителей: держим низкий порог ликвидности и большой MAX_SYMBOLS, а
# фильтрацию под конкретную стратегию каждый сканер делает сам локально по
# md:volume:{symbol} (см. hub_client.get_volume). Если поднять
# VOLUME_THRESHOLD здесь выше, чем у любого из сканеров — тот сканер
# молча потеряет часть своего universe, это НЕ проверяется автоматически.
VOLUME_THRESHOLD = float(os.getenv("VOLUME_THRESHOLD", 200_000))
MAX_SYMBOLS = int(os.getenv("MAX_SYMBOLS", 500))
LIQUIDITY_BLACKLIST_TOP_N = int(os.getenv("LIQUIDITY_BLACKLIST_TOP_N", 0))

# Токенизированные акции (Binance xStocks и аналоги): торгуются активно
# только в часы NYSE, вне них по ним физически нет сделок -> WS не шлет
# тики -> heartbeat в watchdog никогда не обновится, сколько чанк ни
# рестартуй. Восстанавливать там нечего, поэтому исключаем из universe
# хаба целиком на этапе отбора символов, а не патчим watchdog. Список
# по умолчанию — то, что реально ловилось в протухших парах; при
# появлении новых xStock-тикеров на Binance добавлять сюда или через env
# без редеплоя кода.
# --- Баг-фикс: список не обновлялся при появлении новых xStock/товарных
# тикеров на Binance (QCOM, SKHYNIX, XAG-серебро подтвержденно ловились
# как ложные "пробои"/"сжатия" в BB KC — вне часов NYSE канал Боллинджера
# схлопывается почти до нуля на мертвой ликвидности, что детектор
# сжатия засчитывает за настоящий боковик, а первая же сделка при
# открытии сессии — за "пробой"). Добавлены подтвержденные + типичный
# набор Binance xStocks/товарных перпетуалов — список все равно ручной
# и будет устаревать, см. MIN_TRADES_24H ниже как самообновляющуюся
# страховку поверх него. ---
STOCK_TICKER_BLACKLIST = {
    s.strip().upper()
    for s in os.getenv(
        "STOCK_TICKER_BLACKLIST",
        "TSLA,COIN,ASML,CRWD,PAXG,"
        "QCOM,SKHYNIX,XAG,XAU,XPT,"
        "AAPL,MSFT,GOOGL,AMZN,META,NVDA,MSTR,HOOD,SPY,QQQ,GLD,SLV,"
        "PLTR,AVGO,NFLX,CRM,ORCL,ABNB,BABA,UBER,C,JPM,V,MA,WMT,DIS,"
        # Добавлено 2026-08-25: обнаружены среди "хронически протухших"
        # (300с+) при разборе watchdog-протуханий — не отсутствие данных,
        # а токенизированные акции/commodities/ETF вне активной сессии,
        # динамический session-bound детектор их почему-то не поймал
        # (недостаточно истории или торговая активность не однородна по
        # часам настолько, чтобы пробить SESSION_BOUND_ZERO_RATIO=0.3).
        "MRNA,SQQQ,NATGAS,OPENAI",
    ).split(",")
    if s.strip()
}

# --- Баг-фикс (продолжение): динамическая страховка поверх статичного
# блэклиста выше — не завязана на конкретные имена, поэтому ловит НОВЫЕ
# xStock-тикеры сама, без ручного обновления списка. Отличительный
# признак session-bound инструмента (торгуется только в часы NYSE) —
# аномально низкое число сделок за 24ч ПРИ этом достаточном quoteVolume
# (несколько китовых сделок в узкое окно легко проходят VOLUME_THRESHOLD,
# но реальных 24/7-крипто с таким низким count почти не бывает). Binance
# futures ticker отдает 'count' в сыром info-словаре (не нормализуется
# ccxt в верхнеуровневые поля тикера). ENABLE_TRADE_COUNT_FILTER=false —
# полностью отключает эту страховку (для A/B на случай ложных срабатываний
# на реально тонких, но легитимных парах).
ENABLE_TRADE_COUNT_FILTER = os.getenv("ENABLE_TRADE_COUNT_FILTER", "true").lower() in ("1", "true", "yes")
MIN_TRADES_24H = int(os.getenv("MIN_TRADES_24H", 5000))

# --- Баг-фикс (2026-08-24, продолжение): и статичный блэклист, и
# MIN_TRADES_24H выше — это суточные усреднения, они не ловят инструмент,
# который активно торгуется несколько часов (пока открыта NYSE) и
# набирает и объём, и число сделок достаточные для прохождения обоих
# фильтров, а всё остальное время суток стоит мёртво (MRVL, INTC, TQQQ,
# SMCI, SOXS — подтверждено логами watchdog вокруг закрытия NYSE, 20:00
# UTC). Единственный надёжный признак — не среднесуточная статистика, а
# РЕТРОСПЕКТИВНАЯ история: доля часовых баров без сделок (volume=0) за
# последние SESSION_BOUND_LOOKBACK_HOURS часов. Считает и публикует в
# Redis (SESSION_BOUND_SYMBOLS_KEY) ТОЛЬКО ведущий шард — REST-запрос
# истории на каждого кандидата с 7 шардов разом создал бы синхронный
# всплеск нагрузки того же типа, что AGG_POLL_STAGGER_SEC уже лечит для
# AGG-петель; остальные шарды читают готовый набор из Redis.
ENABLE_SESSION_BOUND_FILTER = os.getenv("ENABLE_SESSION_BOUND_FILTER", "true").lower() in ("1", "true", "yes")
SESSION_BOUND_LOOKBACK_HOURS = int(os.getenv("SESSION_BOUND_LOOKBACK_HOURS", 24))
SESSION_BOUND_ZERO_RATIO = float(os.getenv("SESSION_BOUND_ZERO_RATIO", 0.3))
SESSION_BOUND_CONCURRENCY = int(os.getenv("SESSION_BOUND_CONCURRENCY", 10))
# Ключ живёт чуть дольше, чем интервал пересчёта (SYMBOL_REFRESH_SEC), —
# чтобы не-ведущие шарды не видели пустой/протухший набор в короткое окно
# между пересчётами, если ведущий шард на секунду задержался.
SESSION_BOUND_KEY_TTL_SEC = int(os.getenv("SESSION_BOUND_KEY_TTL_SEC", 7200))

# Объединение таймфреймов, нужных ЛЮБОМУ сканеру семьи — расширять по мере
# подключения новых сканеров к хабу, никогда не сужать без проверки, кто
# использует.
TIMEFRAMES = [tf.strip() for tf in os.getenv(
    "TIMEFRAMES", "1m,5m,15m,30m,1h,4h,1d"
).split(",") if tf.strip()]

# --- Разделение подписки по частоте тф (фикс 2026-08-25) ---
# Расследование "снова начались протухания": DEBUG_TRACE_SYMBOLS на LINK
# показал, что ccxtpro.watch_ohlcv_for_symbols() с ОДНИМ комбинированным
# соединением на все 7 тф систематически "забивает" высокочастотный 1m
# низкочастотными: за 5 минут live-трейса 4h пришёл 310 раз, а 1m — 17,
# хотя Binance шлёт тик по текущему бару на КАЖДЫЙ трейд одинаково для всех
# подписанных интервалов. Итог: соединение живо и здорово, но 1m
# практически никогда не всплывает в ответе watch_ohlcv_for_symbols,
# поэтому HEARTBEAT_TIMEOUT_1M стабильно выбивался, watchdog рестартовал
# чанк, а после рестарта та же гонка воспроизводилась заново — отсюда
# ровный 180-секундный (=CHUNK_FORCED_RESTART_COOLDOWN_SEC) ритм рестартов,
# который наблюдался в логах, вместо настоящего восстановления.
#
# Фикс: развести высокочастотные и низкочастотные тф по ДВУМ отдельным
# WS-соединениям на каждый символьный чанк — они больше не конкурируют за
# один и тот же internal future/callback у ccxtpro. TIMEFRAMES_HF_RAW
# задаёт, какие тф считаются высокочастотными (по умолчанию 1m/5m/15m);
# всё, что есть в TIMEFRAMES, но не попало в HF — уходит в LF-соединение.
_TIMEFRAMES_HF_RAW = {tf.strip() for tf in os.getenv(
    "TIMEFRAMES_HF", "1m,5m,15m"
).split(",") if tf.strip()}
TIMEFRAMES_HF = [tf for tf in TIMEFRAMES if tf in _TIMEFRAMES_HF_RAW]
TIMEFRAMES_LF = [tf for tf in TIMEFRAMES if tf not in _TIMEFRAMES_HF_RAW]
if not TIMEFRAMES_HF or not TIMEFRAMES_LF:
    # Вырожденный случай (например, TIMEFRAMES_HF пуст или покрывает всё) —
    # не плодим пустое WS-соединение, работаем одним чанком как раньше.
    TIMEFRAMES_HF = list(TIMEFRAMES)
    TIMEFRAMES_LF = []
# Смещение id для LF-"половины" каждого символьного чанка в общих словарях
# chunk_ws/chunk_task_refs/chunk_symbols/chunk_timeframes — чтобы HF- и
# LF-подписки одного и того же набора символов не схлопывались в один и
# тот же ключ словаря. Запас с большим отрывом от любого реалистичного
# числа символьных чанков (CHUNK_SIZE=20 на многие сотни символов даёт
# от силы пару десятков чанков на шард).
LF_CHUNK_ID_OFFSET = 100_000

# --- Баг-фикс: миллисекунды на ТФ, для force_close_stale_live_candles_loop
# (см. ниже) — ccxt.parse_timeframe эквивалент без похода в exchange
# (константы, не зависят от инстанса). Покрывает весь набор, который
# может встретиться в TIMEFRAMES/HTF любого сканера семьи.
_TF_MS = {
    "1m": 60_000, "3m": 180_000, "5m": 300_000, "15m": 900_000,
    "30m": 1_800_000, "1h": 3_600_000, "2h": 7_200_000, "4h": 14_400_000,
    "6h": 21_600_000, "8h": 28_800_000, "12h": 43_200_000, "1d": 86_400_000,
}
# Через сколько интервалов ТФ без нового тика бар считается "зависшим" и
# закрывается принудительно таймером, а не ожиданием следующего тика.
# 1.5 — компромисс: достаточно, чтобы не закрывать бар преждевременно на
# обычном сетевом джиттере (пары секунд), но не растягивать реальную
# паузу (session-bound пара, дыра в потоке) на много лишних минут.
FORCE_CLOSE_GRACE_MULT = float(os.getenv("FORCE_CLOSE_GRACE_MULT", 1.5))
FORCE_CLOSE_CHECK_INTERVAL_SEC = float(os.getenv("FORCE_CLOSE_CHECK_INTERVAL_SEC", 15.0))

WARMUP_CANDLES = int(os.getenv("WARMUP_CANDLES", 300))
WARMUP_CONCURRENCY = int(os.getenv("WARMUP_CONCURRENCY", 10))
# --- Шардинг на несколько OS-процессов ---
# Один процесс на одном ядре физически не тянет весь объем WS-стримов на
# 500+ парах (наблюдалось: 106% CPU одного ядра, 76% чанков хронически
# "протухших" вплоть до BTC/ETH — не сетевая проблема, а нехватка
# вычислительной мощности одного потока). SHARD_INDEX/SHARD_COUNT делят
# universe на непересекающиеся подмножества символов round-robin'ом
# (symbols[SHARD_INDEX::SHARD_COUNT] — а не срезами подряд, чтобы
# высоколиквидные/высокочастотные пары распределились равномерно между
# шардами, а не осели все в одном). Каждый шард — отдельный systemd-юнит
# (см. market-data-hub@.service), все пишут в один Redis. По умолчанию
# SHARD_COUNT=1 — поведение 1:1 как раньше, без шардинга.
SHARD_INDEX = int(os.getenv("SHARD_INDEX", 0))
SHARD_COUNT = int(os.getenv("SHARD_COUNT", 1))
if not (0 <= SHARD_INDEX < SHARD_COUNT):
    raise ValueError(f"SHARD_INDEX={SHARD_INDEX} должен быть в диапазоне [0, SHARD_COUNT={SHARD_COUNT})")
IS_SHARD_LEADER = SHARD_INDEX == 0  # ведущий шард: BTC-тренд, funding (глобальные, не режутся по символам)

# Межпроцессный лок на REST-тяжелую фазу (отбор символов + прогрев истории).
# Без него N шардов при одновременном (ре)старте параллельно долбят Binance
# REST'ом (fetch_tickers + до WARMUP_CONCURRENCY параллельных fetch_ohlcv
# КАЖДЫЙ) — на практике это самоусиливающийся бан: shard A получает 418,
# записывает бан в Redis, но shard B успевает выстрелить своим запросом ДО
# того, как увидит этот бан, ловит 418 сам и отодвигает срок бана еще
# дальше. Наблюдалось: 3 шарда за секунды продлили бан с "полторы минуты
# осталось" до "+12 минут". Лок гарантирует, что REST-прогрев идет строго
# по одному шарду за раз — не только при первом старте, но и на каждом
# refresh_symbols_periodically() (иначе стрельба повторялась бы каждый час,
# если шарды стартовали синхронно).
WARMUP_LOCK_KEY = "md:hub_warmup_lock"
WARMUP_LOCK_TTL_SEC = int(os.getenv("WARMUP_LOCK_TTL_SEC", 300))
WARMUP_LOCK_POLL_SEC = float(os.getenv("WARMUP_LOCK_POLL_SEC", 3.0))

CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", 20))
# A/B-тест гипотезы "деградация от мультиплексирования" (см. tuning_log,
# запись про watchdog-протухания 2026-08-24): CHUNK_SIZE_SHARD_<N> — если
# задан для ТЕКУЩЕГО SHARD_INDEX, перекрывает общий CHUNK_SIZE только на
# этом шарде, остальные шарды продолжают жить на CHUNK_SIZE как обычно.
# Пример: CHUNK_SIZE_SHARD_0=10 — шард 0 нарезает на чанки по 10 пар
# (70 стримов/соединение вместо 140), шарды 1 и 2 не трогает. Уводить
# после теста — просто убрать/закомментировать эту переменную в .env.
_chunk_size_shard_override = os.getenv(f"CHUNK_SIZE_SHARD_{SHARD_INDEX}")
if _chunk_size_shard_override:
    CHUNK_SIZE = int(_chunk_size_shard_override)
    logging.warning(
        f"🔬 A/B-тест: CHUNK_SIZE для шарда {SHARD_INDEX} переопределён на "
        f"{CHUNK_SIZE} через CHUNK_SIZE_SHARD_{SHARD_INDEX} (общий CHUNK_SIZE "
        f"из .env для остальных шардов не меняется)"
    )
# Обход (не устранение первопричины) хронического недодоставления
# отдельных СИМВОЛОВ внутри HF watch_ohlcv_for_symbols() (2026-08-25,
# третий день расследования): ARKM/MASK/RLC — ликвидные пары, трейды по
# ним идут постоянно, но конкретно в HF-чанке из CHUNK_SIZE=20 символов их
# 1m-свечи не долетают даже после полного пересоздания WS-соединения —
# то есть проблема не в дохлом соединении (это уже чинили), а в том, что
# ccxtpro систематически не отдаёт часть символов из большого комбинированного
# списка watch_ohlcv_for_symbols(), независимо от свежести соединения.
# Причина внутри ccxtpro не установлена (недокументированное поведение,
# не воспроизводится синтетически — только под живой нагрузкой), поэтому
# вместо дальнейшей охоты за причиной уменьшаем масштаб проблемы: HF
# (1m/5m/15m) режется МЕЛЬЧЕ, чем LF — меньше символов в одной комбинированной
# подписке снижает вероятность, что конкретный символ потеряется. LF
# (30m/1h/4h/1d) не был источником проблемы, его дробить незачем — оставлен
# на обычном CHUNK_SIZE, чтобы не плодить лишние соединения без необходимости.
HF_CHUNK_SIZE = int(os.getenv("HF_CHUNK_SIZE", CHUNK_SIZE))
_hf_chunk_size_shard_override = os.getenv(f"HF_CHUNK_SIZE_SHARD_{SHARD_INDEX}")
if _hf_chunk_size_shard_override:
    HF_CHUNK_SIZE = int(_hf_chunk_size_shard_override)
    logging.warning(
        f"🔬 HF_CHUNK_SIZE для шарда {SHARD_INDEX} переопределён на "
        f"{HF_CHUNK_SIZE} через HF_CHUNK_SIZE_SHARD_{SHARD_INDEX}"
    )
# Отдельное пространство id для HF-под-чанков (независимое от LF_CHUNK_ID_OFFSET
# и от базовых id) — HF и LF больше НЕ делят один и тот же список символов
# 1:1, поэтому у них больше нет общего base_chunk_id.
HF_CHUNK_ID_OFFSET = 300_000

STREAMS_PER_CONNECTION_LIMIT = int(os.getenv("STREAMS_PER_CONNECTION_LIMIT", 180))
WS_CONNECT_STAGGER_SEC = float(os.getenv("WS_CONNECT_STAGGER_SEC", 1.0))
RECONNECT_BASE_DELAY_SEC = float(os.getenv("RECONNECT_BASE_DELAY_SEC", 10.0))
RECONNECT_JITTER_SEC = float(os.getenv("RECONNECT_JITTER_SEC", 5.0))
WATCH_CALL_TIMEOUT_SEC = float(os.getenv("WATCH_CALL_TIMEOUT_SEC", 120.0))
# Таймаут на un_watch_ohlcv_for_symbols() при точечном ресабскрайбе
# протухших пар (см. STALE_PAIR_SURGICAL_RATIO ниже) — это короткий
# request/response обмен (UNSUBSCRIBE -> ACK), не долгоживущий watch.
UNWATCH_TIMEOUT_SEC = float(os.getenv("UNWATCH_TIMEOUT_SEC", 10.0))
# ВРЕМЕННАЯ диагностика: список символов (полный unified вид, через
# запятую, напр. "LIT/USDT:USDT,NEAR/USDT:USDT") — для каждого будет
# отдельным WARNING-логом видно, реально ли ccxt.watch_ohlcv_for_symbols
# внутри РЕАЛЬНОГО долгоживущего процесса когда-либо возвращает по ним
# данные. Пусто по умолчанию = трейсинг выключен, ничего не логирует.
# Убрать эту константу и связанный код в subscribe_ohlcv_chunk после
# завершения расследования хроников (см. tuning_log/плейбук).
DEBUG_TRACE_SYMBOLS = os.getenv("DEBUG_TRACE_SYMBOLS", "")
# Трейд-чанки (CVD) — отдельный от OHLCV таймаут. Чанк из CVD_CHUNK_SIZE
# символов может включать тонкоторгуемые пары (напр. токенизированные
# акции), и в затишье 30 символов сразу могут не дать ни одного трейда за
# 120с — это НЕ обрыв соединения, а нормальная тишина. Ложный реконнект
# здесь особенно вреден: он обнуляет окно накопления cvd_cum на время
# пересоздания клиента, из-за чего бар, закрывшийся сразу после реконнекта,
# публикуется с cvd/cvd_total=None ("CVD: н/д" в консьюмерах).
TRADES_WATCH_TIMEOUT_SEC = float(os.getenv("TRADES_WATCH_TIMEOUT_SEC", 300.0))
# Per-символьный watchdog поверх TRADES_WATCH_TIMEOUT_SEC — см. комментарий у
# last_trade_update в __init__. TRADES_HEARTBEAT_TIMEOUT_SEC — порог "нет НИ
# ОДНОГО trade по конкретному символу столько секунд" (щедрый: тонкие пары/
# токенизированные акции законно могут молчать долго, а False-срабатывание
# здесь означает лишний рестарт чанка на пустом месте). TRADES_STALE_CHUNK_RATIO —
# доля протухших по этому порогу символов ВНУТРИ чанка, после которой чанк
# принудительно переподключается — БЕЗ хирургии (точечный un_watch/re-watch
# на ccxt 4.5.71 доказанно ненадёжен, см. STALE_PAIR_SURGICAL_RATIO=0 выше).
# ВАЖНО (2026-08-24, второй заход): изначально стоял 0.3 по аналогии с
# CHUNK_STALE_RESTART_RATIO для OHLCV — но там 0.3 калибровался под массовое
# протухание ЦЕЛОГО чанка при перегрузке CPU (десятки % разом). Реальный баг
# CVD "н/д" — точечное выпадение единичных символов из мультиплекса (тот же
# класс, что молчащие пары в OHLCV), т.е. доля внутри 150-символьного чанка
# почти всегда «за пределами точности» (1-3%) — 0.3 в принципе не мог
# сработать (ETHFIUSDT и другие оставались н/д НАВСЕГДА, ни разу не
# триггернув рестарт). Дефолт снижен до 0.0 — любой хронически молчащий
# символ триггерит full reconnect чанка (частота ограничена тем же
# CHUNK_FORCED_RESTART_COOLDOWN_SEC, что и везде — доп. бэкоффа не введено,
# т.к. тот же кулдаун уже используется для OHLCV-чанков без него).
TRADES_HEARTBEAT_TIMEOUT_SEC = float(os.getenv("TRADES_HEARTBEAT_TIMEOUT_SEC", 1800.0))
TRADES_STALE_CHUNK_RATIO = float(os.getenv("TRADES_STALE_CHUNK_RATIO", 0.0))

HEARTBEAT_TIMEOUT = int(os.getenv("HEARTBEAT_TIMEOUT", 600))
HEARTBEAT_TIMEOUT_BY_TF = {
    "1m": int(os.getenv("HEARTBEAT_TIMEOUT_1M", 300)),
    "5m": int(os.getenv("HEARTBEAT_TIMEOUT_5M", 2400)),
    "15m": int(os.getenv("HEARTBEAT_TIMEOUT_15M", 2400)),
    "30m": int(os.getenv("HEARTBEAT_TIMEOUT_30M", 3600)),
    "1h": int(os.getenv("HEARTBEAT_TIMEOUT_1H", HEARTBEAT_TIMEOUT)),
    "4h": int(os.getenv("HEARTBEAT_TIMEOUT_4H", 7200)),
    "1d": int(os.getenv("HEARTBEAT_TIMEOUT_1D", 3600)),
}


def _heartbeat_timeout_for(tf: str) -> int:
    return HEARTBEAT_TIMEOUT_BY_TF.get(tf, HEARTBEAT_TIMEOUT)


HEALTH_CHECK_INTERVAL_SEC = int(os.getenv("HEALTH_CHECK_INTERVAL_SEC", 60))
HEARTBEAT_LOG_INTERVAL_SEC = int(os.getenv("HEARTBEAT_LOG_INTERVAL_SEC", 300))
CHUNK_FORCED_RESTART_COOLDOWN_SEC = int(os.getenv("CHUNK_FORCED_RESTART_COOLDOWN_SEC", 180))
# Доля протухших чанков (от общего числа), выше которой считаем протухание
# СИСТЕМНЫМ (общий сетевой блип / Binance-сторонняя проблема), а не поломкой
# отдельных WS-соединений. В этом случае одновременный массовый restart всех
# затронутых чанков только усугубляет ситуацию (шторм реконнектов -> риск
# 418 от Binance), поэтому вместо мгновенного restart всех кандидатов
# ограничиваем их темпом WATCHDOG_RESTARTS_PER_TICK_LIMIT за тик.
CHUNK_STALE_RESTART_RATIO = float(os.getenv("CHUNK_STALE_RESTART_RATIO", 0.35))
# Жесткий потолок на число чанков, перезапускаемых watchdog'ом за один тик
# monitor_health, вне зависимости от того, сколько чанков сейчас протухло.
WATCHDOG_RESTARTS_PER_TICK_LIMIT = int(os.getenv("WATCHDOG_RESTARTS_PER_TICK_LIMIT", 3))
# Порог: если доля протухших (symbol, tf) ВНУТРИ конкретного чанка не
# превышает этот процент — не рвём весь чанк (140 стримов целиком), а
# точечно ресабскрайбим только протухшие пары через
# un_watch_ohlcv_for_symbols() + естественный watch_ohlcv_for_symbols()
# на следующем витке цикла subscribe_ohlcv_chunk (он и так вызывается
# каждую итерацию с полным списком пар чанка). Выше порога считаем
# деградацию системной (само соединение плохое) и восстанавливаем чанк
# целиком, как раньше.
STALE_PAIR_SURGICAL_RATIO = float(os.getenv("STALE_PAIR_SURGICAL_RATIO", 0))
# Кулдаун на повторный точечный ресабскрайб ОДНОЙ И ТОЙ ЖЕ пары
# (symbol, tf) — не долбим un_watch/re-watch каждый тик health-check,
# пока Binance не успел прислать первую свежую свечу после ресабскрайба.
PAIR_RESUB_COOLDOWN_SEC = int(os.getenv("PAIR_RESUB_COOLDOWN_SEC", 90))
# Если одна и та же пара (symbol, tf) точечно ресабскрайбилась
# PAIR_RESUB_ESCALATE_COUNT+ раз за последние PAIR_RESUB_ESCALATE_WINDOW_SEC —
# point-fix явно не держит (проблема глубже одиночного протухания), и её
# чанк эскалируется в полный рестарт вместо очередной точечной попытки.
PAIR_RESUB_ESCALATE_COUNT = int(os.getenv("PAIR_RESUB_ESCALATE_COUNT", 3))
PAIR_RESUB_ESCALATE_WINDOW_SEC = int(os.getenv("PAIR_RESUB_ESCALATE_WINDOW_SEC", 1200))
SYMBOL_REFRESH_SEC = int(os.getenv("SYMBOL_REFRESH_SEC", 3600))
STATUS_HEARTBEAT_INTERVAL_SEC = int(os.getenv("STATUS_HEARTBEAT_INTERVAL_SEC", 300))

# --- Баг-фикс (2026-08-25): дублирование/пропуск символов между шардами ---
# Обнаружено прямой проверкой md:symbols:<N>: один и тот же символ (MASK,
# ARKM) одновременно числился на ДВУХ разных шардах, а два шарда не
# содержали ни одного из проверяемых символов вообще. Причина: каждый шард
# независимо вызывал fetch_tickers() и сам сортировал universe в СВОЙ
# момент времени (через WARMUP_LOCK шарды это делают по очереди, а не
# одновременно — между первым и последним снимком может пройти заметное
# время). Комментарий "каждый шард детерминированно выбирает тот же top-N"
# был неверен: детерминизм round-robin (symbols[SHARD_INDEX::SHARD_COUNT])
# держится только на ОДНОМ общем отсортированном списке — если объём
# пограничного по MAX_SYMBOLS символа чуть колышется между двумя разными
# снимками тикеров, его абсолютный индекс в списке скачет, и index %
# SHARD_COUNT меняется непредсказуемо (не на соседний шард, а куда угодно).
# Фикс: ранжирование universe считает ТОЛЬКО ведущий шард (тот же паттерн,
# что уже используется для SESSION_BOUND_SYMBOLS_KEY) и публикует готовый
# отсортированный список в Redis; остальные шарды читают его вместо того,
# чтобы пересчитывать каждый сам по себе. Партиционирование (срез по
# SHARD_INDEX::SHARD_COUNT) все шарды делают уже над ОДНИМ и тем же списком.
UNIVERSE_ORDERED_KEY = "md:universe_ordered"
UNIVERSE_ORDERED_TTL_SEC = int(os.getenv("UNIVERSE_ORDERED_TTL_SEC", max(SYMBOL_REFRESH_SEC * 3, 900)))
UNIVERSE_FOLLOWER_WAIT_POLL_SEC = float(os.getenv("UNIVERSE_FOLLOWER_WAIT_POLL_SEC", 3.0))
UNIVERSE_FOLLOWER_WAIT_TIMEOUT_SEC = float(os.getenv("UNIVERSE_FOLLOWER_WAIT_TIMEOUT_SEC", 120.0))

# Сколько закрытых баров хранить в Redis Stream на (symbol, tf) — граница
# памяти Redis и глубина "догона" для сканера после простоя/рестарта.
STREAM_MAXLEN_BY_TF = {
    "1m": int(os.getenv("STREAM_MAXLEN_1M", 1500)),
    "5m": int(os.getenv("STREAM_MAXLEN_5M", 1000)),
    "15m": int(os.getenv("STREAM_MAXLEN_15M", 700)),
    "30m": int(os.getenv("STREAM_MAXLEN_30M", 600)),
    "1h": int(os.getenv("STREAM_MAXLEN_1H", 500)),
    "4h": int(os.getenv("STREAM_MAXLEN_4H", 400)),
    "1d": int(os.getenv("STREAM_MAXLEN_1D", 400)),
}
STREAM_MAXLEN_DEFAULT = int(os.getenv("STREAM_MAXLEN_DEFAULT", 500))


def _maxlen_for(tf: str) -> int:
    return STREAM_MAXLEN_BY_TF.get(tf, STREAM_MAXLEN_DEFAULT)


# --- OI (REST, батч-эндпоинта на все символы разом у Binance нет —
# централизация здесь устраняет самое болезненное дублирование: раньше
# каждый из N сканеров дергал fetch_open_interest_history по своим
# символам независимо и неcкоординированно) ---
ENABLE_OI_POLL = os.getenv("ENABLE_OI_POLL", "true").lower() in ("1", "true", "yes")
OI_POLL_INTERVAL_SEC = int(os.getenv("OI_POLL_INTERVAL_SEC", 300))  # Binance сам обновляет OI ~раз в 5 мин
OI_POLL_CONCURRENCY = int(os.getenv("OI_POLL_CONCURRENCY", 8))
OI_HIST_MAXLEN = int(os.getenv("OI_HIST_MAXLEN", 300))
OI_REST_TIMEOUT_SEC = float(os.getenv("OI_REST_TIMEOUT_SEC", 5.0))

# --- Funding (батч-эндпоинт есть — fetch_funding_rates разом на все пары) ---
ENABLE_FUNDING_POLL = os.getenv("ENABLE_FUNDING_POLL", "true").lower() in ("1", "true", "yes")
FUNDING_REFRESH_SEC = int(os.getenv("FUNDING_REFRESH_SEC", 600))

# --- BTC-trend контекст (считается один раз для всех сканеров вместо N раз) ---
ENABLE_BTC_TREND = os.getenv("ENABLE_BTC_TREND", "true").lower() in ("1", "true", "yes")
BTC_TREND_SYMBOL = os.getenv("BTC_TREND_SYMBOL", "BTC/USDT:USDT")
BTC_TREND_TF = os.getenv("BTC_TREND_TF", "1h")
BTC_TREND_EMA_FAST = int(os.getenv("BTC_TREND_EMA_FAST", 50))
BTC_TREND_EMA_SLOW = int(os.getenv("BTC_TREND_EMA_SLOW", 200))

HUB_HEARTBEAT_INTERVAL_SEC = int(os.getenv("HUB_HEARTBEAT_INTERVAL_SEC", 15))

# --- CVD (signed quote-volume delta + суммарный notional из сырых trades) --- #
# Единственный набор WS-подписок на trades на весь universe — заменяет
# ЧЕТЫРЕ независимых набора (retest/trend_squeeze/trend_oi_resilience/
# bb_kc_squeeze), каждый из которых раньше поднимал свои ccxt.pro
# trades-клиенты на те же ~300 символов. Считаются ДВА running-счетчика на
# символ (cvd_cum — signed delta, cvd_total_cum — без знака), публикуются
# как "cvd"/"cvd_total"-поля в md:kline при закрытии КАЖДОГО бара любого ТФ
# (см. _on_trade/publish_kline) — то есть по всем ТФ сразу и для всего
# universe, а не только для тех символов/ТФ, что нужны какому-то одному
# боту (дешево: O(1) на трейд, не зависит от числа потребителей).
ENABLE_CVD_TRACKING = os.getenv("ENABLE_CVD_TRACKING", "true").lower() in ("1", "true", "yes")
CVD_CHUNK_SIZE = int(os.getenv("CVD_CHUNK_SIZE", CHUNK_SIZE))

# --- schema v4: мульти-биржевые агрегаты (OI/CVD/Top Trader), REST-only ---
# Осознанно НЕ ccxtpro — ни один из трех потоков не требует постоянного WS
# (OI и Top Trader уже периодические REST-снапшоты и на Binance; CVD-агрегат
# для OKX/Bybit — прокси volume x sign(close-open) по закрытым барам через
# fetch_ohlcv, тот же подход, что level_approach_scanner уже использует
# локально для CVD, просто теперь централизованно и на 2 доп. биржах).
# Все три флага default false — включать по одному, сверяясь с
# check_agg_metrics.sh (см. README), а не разом всей семьей.
ENABLE_AGG_OI = os.getenv("ENABLE_AGG_OI", "false").lower() in ("1", "true", "yes")
ENABLE_AGG_CVD = os.getenv("ENABLE_AGG_CVD", "false").lower() in ("1", "true", "yes")
ENABLE_AGG_TOP_TRADER = os.getenv("ENABLE_AGG_TOP_TRADER", "false").lower() in ("1", "true", "yes")

AGG_EXCHANGES = [e.strip().lower() for e in os.getenv("AGG_EXCHANGES", "okx,bybit").split(",") if e.strip()]
# Агрегируем не весь universe, а top-N по объему (self.symbols уже
# отсортирован по убыванию quoteVolume в get_valid_symbols) — REST-нагрузка
# на 2 доп. биржи растет линейно с числом символов, полный охват (500) не
# нужен для info-метрик, которые реально видит трейдер по ликвидным парам.
AGG_MAX_SYMBOLS = int(os.getenv("AGG_MAX_SYMBOLS", 150))
AGG_POLL_INTERVAL_SEC = int(os.getenv("AGG_POLL_INTERVAL_SEC", 300))
AGG_POLL_CONCURRENCY = int(os.getenv("AGG_POLL_CONCURRENCY", 6))
AGG_REST_TIMEOUT_SEC = float(os.getenv("AGG_REST_TIMEOUT_SEC", 6.0))
# Разброс старта AGG-петель (OI/CVD/TopTrader) между шардами: все 3 шарда
# поднимаются systemd почти синхронно, и без сдвига все 3 шарда x 3 петли
# бьют REST по OKX/Bybit/Binance ОДНОВРЕМЕННО раз в AGG_POLL_INTERVAL_SEC
# (до ~AGG_POLL_CONCURRENCY x 3 петли x SHARD_COUNT параллельных запросов
# с одного IP разом) — подозреваемый вклад в watchdog-шторм на OHLCV.
# Каждый шард ждёт SHARD_INDEX * AGG_POLL_STAGGER_SEC перед первым циклом
# каждой из трёх петель (см. poll_agg_oi_loop/poll_agg_cvd_loop/
# poll_agg_top_trader_loop) — дальше петли продолжают жить каждая на своём
# независимом AGG_POLL_INTERVAL_SEC, сдвиг применяется один раз при старте.
AGG_POLL_STAGGER_SEC = float(os.getenv("AGG_POLL_STAGGER_SEC", 90.0))
SYMBOL_MAP_PATH = os.getenv("SYMBOL_MAP_PATH", "") or None  # "" -> DEFAULT_MAP_PATH

# CVD-агрегат считается не на каждом ТФ, а только на перечисленных здесь
# (ограничивает REST-нагрузку OKX/Bybit) — расширять по мере необходимости,
# каждый добавленный ТФ x AGG_MAX_SYMBOLS x кол-во бирж = доп. REST-вызовы
# раз в AGG_POLL_INTERVAL_SEC.
AGG_CVD_TIMEFRAMES = [tf.strip() for tf in os.getenv("AGG_CVD_TIMEFRAMES", "1h,4h").split(",") if tf.strip()]

# Z-score агрегата (OI, Top Trader) — median/MAD x1.4826, тот же паттерн,
# что и везде в семье (см. hub_common docstring). MIN_SAMPLES гейтит выдачу
# z-score, а не сам факт публикации агрегата (сумма/сырые значения
# публикуются даже при истории короче MIN_SAMPLES, z-score в этом случае
# просто None — fail-closed на статистике, не на данных).
AGG_OI_HIST_MAXLEN = int(os.getenv("AGG_OI_HIST_MAXLEN", 300))
AGG_OI_ZSCORE_MIN_SAMPLES = int(os.getenv("AGG_OI_ZSCORE_MIN_SAMPLES", 20))
AGG_TOP_TRADER_HIST_MAXLEN = int(os.getenv("AGG_TOP_TRADER_HIST_MAXLEN", 100))
AGG_TOP_TRADER_ZSCORE_MIN_SAMPLES = int(os.getenv("AGG_TOP_TRADER_ZSCORE_MIN_SAMPLES", 20))
# Период агрегации L/S ratio на самих биржах (не путать с
# AGG_POLL_INTERVAL_SEC — это период ОПРОСА хабом, а это параметр "period"
# самого эндпоинта, т.е. за какое окно биржа считает ratio).
AGG_TOP_TRADER_PERIOD = os.getenv("AGG_TOP_TRADER_PERIOD", "5m")
# Композит публикуется, только если нормализованных (z-score) значений
# набралось >= кворума из числа РЕАЛЬНО доступных источников (Binance +
# те биржи из AGG_EXCHANGES, у кого вообще есть top-trader-specific метод —
# см. _resolve_agg_top_trader_methods). Bybit намеренно не участвует: у
# него нет публичного top-trader-specific эндпоинта (только общий account
# ratio — другая метрика, подменять им top-trader не будем).
AGG_TOP_TRADER_MIN_QUORUM = int(os.getenv("AGG_TOP_TRADER_MIN_QUORUM", 2))


class MarketDataHub:
    def __init__(self):
        self.exchange = ccxtpro.binance({
            "options": {"defaultType": "future", "fetchMarkets": ["linear"]},
            "enableRateLimit": True,
            "timeout": 30000,
        })
        self.ws_exchanges: list = []
        self._warmup_lock_token: str | None = None
        self.redis: aioredis.Redis = aioredis.from_url(REDIS_URL, decode_responses=True)

        self.symbols: list[str] = []
        self.chunk_symbols: dict[int, list[str]] = {}
        self.chunk_ws: dict[int, "ccxtpro.binance"] = {}
        self.chunk_task_refs: dict[int, asyncio.Task] = {}
        self.chunk_last_forced_restart: dict[int, float] = {}
        # chunk_id -> список тф, которые обслуживает ИМЕННО это WS-соединение
        # (см. TIMEFRAMES_HF/TIMEFRAMES_LF выше) — нужно и для формирования
        # подписки при (пере)создании чанка, и для watchdog'а, чтобы не
        # сверять протухшую (symbol, tf) пару с чанком, который эту tf вообще
        # не обслуживает (иначе HF-протухание ошибочно рестартило бы LF-чанк
        # и наоборот).
        self.chunk_timeframes: dict[int, list[str]] = {}
        # (symbol, tf) -> время последнего точечного ресабскрайба —
        # см. STALE_PAIR_SURGICAL_RATIO / _resubscribe_stale_pairs.
        self.pair_last_resub: dict[tuple[str, str], float] = {}
        # (symbol, tf) -> список timestamp'ов точечных ресабскрайбов за
        # последнее время (см. PAIR_RESUB_ESCALATE_WINDOW_SEC /
        # PAIR_RESUB_ESCALATE_COUNT) — если пара чинится точечно слишком
        # часто, значит point-fix не держит и нужно эскалировать в полный
        # рестарт чанка, а не гонять un_watch/re-watch по кругу вхолостую.
        self.pair_resub_history: dict[tuple[str, str], list[float]] = {}

        # --- CVD: trades-чанки (отдельный набор WS от OHLCV-чанков выше,
        # тот же паттерн реконнекта/watchdog) ---
        self.trades_ws_exchanges: list = []
        self.trades_chunk_symbols: dict[int, list[str]] = {}
        self.trades_chunk_ws: dict[int, "ccxtpro.binance"] = {}
        self.trades_chunk_task_refs: dict[int, asyncio.Task] = {}
        self.trades_chunk_last_forced_restart: dict[int, float] = {}
        # symbol -> running signed quote-volume delta с момента старта хаба
        # (монотонно растущий/падающий счетчик, НЕ обнуляется между барами —
        # per-bar значение получается вычитанием снапшота на границе бара,
        # см. _on_trade/publish_kline). Обнуление счетчика на каждый бар
        # было бы эквивалентно, но потребовало бы знать границы ВСЕХ ТФ
        # заранее внутри trades-обработчика; вычитание снапшотов проще и
        # устраняет саму категорию гонки "трейд прилетел ровно на границе".
        self.cvd_cum: dict[str, float] = {}
        # (symbol, tf) -> значение cvd_cum в момент открытия ТЕКУЩЕГО бара
        # этого (symbol, tf) — дельта за бар = cvd_cum[symbol] - snapshot.
        self.cvd_snapshot: dict[tuple[str, str], float] = {}
        # symbol -> running суммарный notional (buy+sell, БЕЗ знака) —
        # тот же паттерн, что cvd_cum, вторым параллельным счетчиком
        # (schema v3). Нужен потребителям, которым CVD нужен в % от общего
        # объема сделок (net/total), а не абсолютным числом — раньше
        # каждый такой бот считал этот знаменатель сам в своем локальном
        # trades-стриме (см. bb_kc_squeeze_scanner.py), теперь тоже
        # централизовано здесь.
        self.cvd_total_cum: dict[str, float] = {}
        self.cvd_total_snapshot: dict[tuple[str, str], float] = {}
        # symbol -> unix ts последнего ЛЮБОГО полученного trade — per-символьный
        # watchdog поверх TRADES_WATCH_TIMEOUT_SEC (см. константу выше): тот
        # таймаут ловит только полную тишину ПО ВСЕМУ чанку разом (единый await
        # на watch_trades_for_symbols(chunk)), поэтому если внутри живого чанка
        # из CVD_CHUNK_SIZE символов конкретная пара молчит из-за того же класса
        # бага, что и молчащие пары в OHLCV-чанках (см. STALE_PAIR_SURGICAL_RATIO),
        # символ навсегда остаётся без единого trade, и cvd_cum.get(symbol) для
        # него — None до конца жизни процесса ("CVD: н/д" у потребителей),
        # без какого-либо автоматического восстановления. Это и закрывает
        # см. handoff 2026-08-24 (ветка "CVD: н/д", не тронута в той сессии).
        self.last_trade_update: dict[str, float] = {}
        # symbol -> chunk_id, для быстрого маппинга протухшего символа на его
        # trades-чанк при принудительном рестарте (см. monitor_health).
        self.trades_symbol_chunk: dict[str, int] = {}

        # (symbol, tf) -> unix ts последнего полученного тика — для watchdog
        self.last_update: dict[tuple[str, str], float] = {}
        # (symbol, tf) -> последняя опубликованная (еще формирующаяся или
        # только что закрывшаяся) свеча — нужна, чтобы поймать момент
        # закрытия бара (смена ts) и зафиксировать ФИНАЛЬНОЕ ее состояние
        # в стриме закрытых свечей, а не текущее.
        self.last_live_ohlcv: dict[tuple[str, str], list] = {}
        # (symbol, tf) -> ts бара, уже принудительно закрытого таймером
        # (см. force_close_stale_live_candles_loop) — защита от повторной
        # публикации ТОГО ЖЕ бара, когда позже все же придет естественный
        # тик со сменой ts.
        self.force_closed_ts: dict[tuple[str, str], int] = {}

        # Локальный буфер закрытых BTC-свечей для расчета EMA-тренда —
        # держим отдельно от общего Redis-паблиша, чтобы не читать данные
        # обратно из Redis только ради собственного расчета.
        self.btc_closed: deque = deque(maxlen=BTC_TREND_EMA_SLOW + 50)
        self.btc_ema_fast: float | None = None
        self.btc_ema_slow: float | None = None

        # --- schema v4: агрегаты (см. блок AGG_* конфига выше) ---
        self.symbol_map: dict[str, dict[str, str]] = {}
        # venue ('okx'/'bybit') -> легкий REST-клиент ccxt.async_support
        # (НЕ ccxtpro — постоянных соединений здесь сознательно нет).
        self.agg_exchanges: dict[str, "ccxt_async.Exchange"] = {}
        # symbol -> последнее известное OI Binance в USD, захватывается
        # существующим poll_oi_loop (см. правку там) — переиспользуем, а
        # не дергаем Binance второй раз ради агрегата.
        self.oi_binance_usd_last: dict[str, float] = {}
        # symbol -> deque истории oi_agg_usd для z-score (median/MAD)
        self.oi_agg_hist: dict[str, deque] = {}
        # implicit-имена методов ccxt для top-trader-specific ratio,
        # резолвятся один раз при старте (см. _resolve_agg_top_trader_methods)
        self.top_trader_binance_method: str | None = None
        self.top_trader_okx_method: str | None = None
        # (venue, symbol) -> deque истории сырых ratio для z-score этой
        # КОНКРЕТНОЙ биржи (нормализация до комбинирования, не после)
        self.top_trader_hist: dict[tuple[str, str], deque] = {}

        self.shutdown_event = asyncio.Event()
        self.restart_requested = False

    # ------------------------------------------------------------------ #
    # Отбор символов
    # ------------------------------------------------------------------ #
    @staticmethod
    def _is_valid_linear_usdt_perpetual(market) -> bool:
        market_id = market.get("id", "")
        if not market_id.endswith("USDT") or len(market_id) <= 6:
            return False
        base = str(market.get("base", "")).strip().upper()
        if base in STOCK_TICKER_BLACKLIST:
            return False
        return bool(
            market.get("linear") is True
            and market.get("expiry") is None
            and market.get("active") is True
            and market.get("quote") == "USDT"
        )

    # ------------------------------------------------------------------ #
    # Межпроцессный лок на REST-тяжелую фазу (см. WARMUP_LOCK_KEY выше)
    # ------------------------------------------------------------------ #
    async def _acquire_warmup_lock(self) -> None:
        if SHARD_COUNT <= 1:
            return  # одиночный процесс — координировать не с кем
        token = f"{SHARD_INDEX}:{os.getpid()}:{time.time()}"
        first_wait = True
        while not self.shutdown_event.is_set():
            got = await self.redis.set(WARMUP_LOCK_KEY, token, nx=True, ex=WARMUP_LOCK_TTL_SEC)
            if got:
                self._warmup_lock_token = token
                logging.info(f"🔒 Шард {SHARD_INDEX}: получил лок на REST-прогрев")
                return
            if first_wait:
                holder = await self.redis.get(WARMUP_LOCK_KEY)
                logging.info(f"⏳ Шард {SHARD_INDEX}: ждет лок на REST-прогрев (занят: {holder})")
                first_wait = False
            await asyncio.sleep(WARMUP_LOCK_POLL_SEC)

    async def _release_warmup_lock(self) -> None:
        if SHARD_COUNT <= 1 or self._warmup_lock_token is None:
            return
        # Снимаем лок ТОЛЬКО если он все еще наш (не истек TTL и не
        # перехвачен другим шардом) — CAS через Lua, чтобы не удалить
        # чужой лок гонкой между GET и DEL.
        lua = (
            'if redis.call("get", KEYS[1]) == ARGV[1] then '
            'return redis.call("del", KEYS[1]) else return 0 end'
        )
        try:
            await self.redis.eval(lua, 1, WARMUP_LOCK_KEY, self._warmup_lock_token)
            logging.info(f"🔓 Шард {SHARD_INDEX}: освободил лок на REST-прогрев")
        except Exception:
            logging.exception("⚠️ Не удалось освободить warmup-лок")
        finally:
            self._warmup_lock_token = None

    # ------------------------------------------------------------------ #
    # Детектор session-bound инструментов (см. ENABLE_SESSION_BOUND_FILTER
    # выше) — только ведущий шард, остальные читают результат из Redis.
    # ------------------------------------------------------------------ #
    async def _detect_session_bound_symbols(self, candidates: list[str]) -> set[str]:
        semaphore = asyncio.Semaphore(SESSION_BOUND_CONCURRENCY)
        session_bound: set[str] = set()

        async def _check_one(symbol: str) -> None:
            async with semaphore:
                if await self._wait_if_banned():
                    return
                try:
                    # +1 бар запаса — последний бар периода может быть
                    # ещё не закрыт (нулевой volume не по причине
                    # неактивности, а потому что час не завершился).
                    hist = await self.exchange.fetch_ohlcv(
                        symbol, "1h", limit=SESSION_BOUND_LOOKBACK_HOURS + 1,
                    )
                except Exception as e:
                    self._record_possible_ban(e)
                    return  # не блокируем вслепую при ошибке REST — см. философию "информационные линии"
                closed = hist[:-1] if len(hist) > 1 else hist
                if not closed:
                    return
                zero_bars = sum(1 for bar in closed if not bar[5])  # bar[5] == volume
                ratio = zero_bars / len(closed)
                if ratio >= SESSION_BOUND_ZERO_RATIO:
                    session_bound.add(symbol)

        await asyncio.gather(*[_check_one(s) for s in candidates], return_exceptions=True)
        return session_bound

    async def _get_session_bound_symbols(self, candidates: list[str]) -> set[str]:
        if not ENABLE_SESSION_BOUND_FILTER:
            return set()
        if IS_SHARD_LEADER:
            t0 = time.time()
            session_bound = await self._detect_session_bound_symbols(candidates)
            if session_bound:
                pipe = self.redis.pipeline()
                pipe.delete(SESSION_BOUND_SYMBOLS_KEY)
                pipe.sadd(SESSION_BOUND_SYMBOLS_KEY, *session_bound)
                pipe.expire(SESSION_BOUND_SYMBOLS_KEY, SESSION_BOUND_KEY_TTL_SEC)
                await pipe.execute()
            else:
                await self.redis.delete(SESSION_BOUND_SYMBOLS_KEY)
            logging.info(
                f"🕐 Session-bound детектор: проверено {len(candidates)} кандидатов "
                f"за {time.time() - t0:.1f}с, найдено {len(session_bound)}."
            )
            return session_bound
        try:
            members = await self.redis.smembers(SESSION_BOUND_SYMBOLS_KEY)
            return set(members) if members else set()
        except Exception:
            return set()  # ведущий шард ещё не посчитал/ключ протух — не блокируем

    async def _compute_universe_ranked(self) -> list[str]:
        """Тяжёлая часть: REST fetch_tickers + фильтрация + сортировка +
        session-bound. Раньше вызывалась КАЖДЫМ шардом независимо — теперь
        только ведущим (см. баг-фикс дублирования/пропуска символов выше).
        Возвращает уже готовый отсортированный список символов universe.

        ВАЖНО про WARMUP_LOCK: лок захватывается ЗДЕСЬ, а не снаружи (как
        было раньше) — потому что этот метод теперь может вызываться и
        не-ведущим шардом (редкий fallback, если лидер не ответил за
        UNIVERSE_FOLLOWER_WAIT_TIMEOUT_SEC). Если бы лок держался снаружи,
        на всё время ожидания публикации от лидера (_read_universe_from_leader,
        до 120с) — при неудачной гонке на старте не-ведущий шард мог бы
        держать общий WARMUP_LOCK, ПОКА САМ ждёт лидера, а лидеру этот же
        лок нужен, чтобы сходить в REST и опубликовать. Классический дедлок.
        Захватывая лок только вокруг реального REST-вызова (и только в этом
        методе, который вызывается либо лидером, либо в редком fallback),
        такой дедлок невозможен структурно."""
        if await self._wait_if_banned():
            return []
        await self._acquire_warmup_lock()
        try:
            logging.info("🔍 Загрузка рынков и тикеров...")
            try:
                await self.exchange.load_markets()
                tickers = await self.exchange.fetch_tickers()
            except Exception as e:
                self._record_possible_ban(e)
                raise

            return await self._finish_universe_ranking(tickers)
        finally:
            await self._release_warmup_lock()

    async def _finish_universe_ranking(self, tickers: dict) -> list[str]:
        def _trades_ok(ticker: dict) -> bool:
            if not ENABLE_TRADE_COUNT_FILTER:
                return True
            count = (ticker.get("info") or {}).get("count")
            if count is None:
                return True  # нет данных — не блокируем вслепую
            try:
                return int(count) >= MIN_TRADES_24H
            except (TypeError, ValueError):
                return True

        valid = [
            (s, t.get("quoteVolume", 0))
            for s, t in tickers.items()
            if self._is_valid_linear_usdt_perpetual(self.exchange.markets.get(s, {}))
            and t.get("quoteVolume", 0) > VOLUME_THRESHOLD
            and _trades_ok(t)
        ]
        valid.sort(key=lambda x: x[1], reverse=True)

        blacklisted_n = LIQUIDITY_BLACKLIST_TOP_N
        # Проверяем только кандидатов, которые реально могут попасть в
        # итоговый universe (топ по объёму после отсечения blacklisted_n) —
        # дальше по списку REST-запросы истории тратились бы впустую,
        # символ и так не пройдёт по MAX_SYMBOLS.
        session_bound_candidates = [s for s, _ in valid[blacklisted_n:blacklisted_n + MAX_SYMBOLS]]
        session_bound = await self._get_session_bound_symbols(session_bound_candidates)
        if session_bound:
            valid = [(s, v) for s, v in valid if s not in session_bound]

        remaining = valid[blacklisted_n:] if blacklisted_n else valid
        symbols = [s for s, _ in remaining[:MAX_SYMBOLS]]

        # Публикуем 24h quoteVolume для ВСЕХ валидных пар (не только
        # отобранных в universe) — каждый сканер фильтрует своим
        # VOLUME_THRESHOLD локально поверх этого. Публикует только лидер
        # теперь (раньше — каждый шард избыточно, но идемпотентно).
        pipe = self.redis.pipeline()
        for s, vol in valid:
            pipe.hset(volume_key(s), mapping={"quote_volume": repr(float(vol)), "ts": str(int(time.time() * 1000))})
        await pipe.execute()

        # Диагностический лог отбора — переехал сюда вместе с tickers/
        # session_bound/_trades_ok при разделении на _compute_universe_ranked
        # (баг-фикс дублирования/пропуска символов, см. выше): эти локальные
        # переменные существуют только в момент реального REST-запроса,
        # то есть только на ведущем шарде.
        if STOCK_TICKER_BLACKLIST:
            logging.info(
                f"🚫 Токенизированные акции исключены из universe: {sorted(STOCK_TICKER_BLACKLIST)}"
            )
        if ENABLE_TRADE_COUNT_FILTER:
            dropped_by_trades = [
                s for s, t in tickers.items()
                if self._is_valid_linear_usdt_perpetual(self.exchange.markets.get(s, {}))
                and t.get("quoteVolume", 0) > VOLUME_THRESHOLD
                and not _trades_ok(t)
            ]
            if dropped_by_trades:
                logging.info(
                    f"🚫 Исключено по низкому числу сделок/24ч (<{MIN_TRADES_24H}, "
                    f"вероятно session-bound инструмент): {sorted(dropped_by_trades)}"
                )
        if session_bound:
            logging.info(
                f"🚫 Исключено как session-bound (≥{SESSION_BOUND_ZERO_RATIO:.0%} часовых баров "
                f"без сделок за последние {SESSION_BOUND_LOOKBACK_HOURS}ч): {sorted(session_bound)}"
            )
        return symbols

    async def _publish_universe_for_followers(self, symbols: list[str]) -> None:
        pipe = self.redis.pipeline()
        pipe.delete(UNIVERSE_ORDERED_KEY)
        if symbols:
            pipe.rpush(UNIVERSE_ORDERED_KEY, *symbols)
        pipe.expire(UNIVERSE_ORDERED_KEY, UNIVERSE_ORDERED_TTL_SEC)
        await pipe.execute()

    async def _read_universe_from_leader(self) -> list[str] | None:
        """Не-ведущий шард: ждёт публикацию от лидера вместо того, чтобы
        считать universe самостоятельно (иначе ranked-список у каждого
        шарда получается из СВОЕГО отдельного REST-снимка тикеров, снятого
        в разный момент времени — из-за этого один и тот же пограничный по
        объёму символ мог попадать в разные шарды по round-robin или выпадать
        отовсюду, см. баг-фикс выше). Возвращает None, если лидер молчит
        дольше UNIVERSE_FOLLOWER_WAIT_TIMEOUT_SEC (например, холодный старт,
        когда шард 0 ещё сам не отработал) — вызывающий код в этом случае
        обязан посчитать universe локально сам, разово, чтобы не блокировать
        запуск шарда навечно."""
        deadline = time.time() + UNIVERSE_FOLLOWER_WAIT_TIMEOUT_SEC
        while time.time() < deadline:
            symbols = await self.redis.lrange(UNIVERSE_ORDERED_KEY, 0, -1)
            if symbols:
                return symbols
            await asyncio.sleep(UNIVERSE_FOLLOWER_WAIT_POLL_SEC)
        logging.warning(
            f"⚠️ Шард {SHARD_INDEX}: не дождался публикации universe от ведущего шарда "
            f"за {UNIVERSE_FOLLOWER_WAIT_TIMEOUT_SEC:.0f}с — считаю universe локально в этот раз "
            f"(может привести к разовому расхождению с другими шардами, следующий цикл выровняется)"
        )
        return None

    async def get_valid_symbols(self) -> list[str]:
        if SHARD_COUNT > 1 and not IS_SHARD_LEADER:
            symbols = await self._read_universe_from_leader()
            if symbols is None:
                symbols = await self._compute_universe_ranked()
        else:
            symbols = await self._compute_universe_ranked()
            if SHARD_COUNT > 1:
                await self._publish_universe_for_followers(symbols)

        # --- Партиционирование между шардами ---
        # round-robin (symbols[SHARD_INDEX::SHARD_COUNT]), а не срез
        # подряд — symbols уже отсортирован по убыванию ликвидности, срез
        # подряд посадил бы весь топ-ликвидный (и самый высокочастотный по
        # сообщениям) кусок в один шард. Теперь все шарды режут ОДИН и тот
        # же список (см. баг-фикс выше) — пересечений и пропусков нет.
        my_symbols = symbols[SHARD_INDEX::SHARD_COUNT] if SHARD_COUNT > 1 else symbols

        # SYMBOLS_SET_KEY теперь per-шардовый (см. hub_common.symbols_set_key)
        # — безопасно delete+recreate, не race'ится с соседними шардами,
        # которые управляют СВОИМИ ключами независимо. hub_client.get_symbols()
        # объединяет их по shard_count из HUB_CONFIG_KEY.
        my_key = symbols_set_key(SHARD_INDEX) if SHARD_COUNT > 1 else SYMBOLS_SET_KEY
        await self.redis.delete(my_key)
        if my_symbols:
            await self.redis.sadd(my_key, *my_symbols)

        if SHARD_COUNT > 1:
            logging.info(
                f"✅ Выбрано {len(symbols)} пар в universe (объем > {VOLUME_THRESHOLD:,.0f} USDT), "
                f"шард {SHARD_INDEX}/{SHARD_COUNT}: {len(my_symbols)} пар."
            )
        else:
            logging.info(f"✅ Выбрано {len(symbols)} пар (объем > {VOLUME_THRESHOLD:,.0f} USDT).")
        return my_symbols

    # ------------------------------------------------------------------ #
    # Прогрев истории
    # ------------------------------------------------------------------ #
    async def _warmup_symbol_tf(self, symbol: str, tf: str, semaphore: asyncio.Semaphore, max_retries: int = 3) -> None:
        async with semaphore:
            for attempt in range(max_retries):
                if await self._wait_if_banned():
                    return
                try:
                    hist = await self.exchange.fetch_ohlcv(symbol, tf, limit=WARMUP_CANDLES)
                    if not hist:
                        raise ValueError("Пустой ответ по OHLCV")
                    key = (symbol, tf)
                    closed = hist[:-1]
                    if closed:
                        stream_key = kline_stream_key(symbol, tf)
                        pipe = self.redis.pipeline()
                        for bar in closed:
                            pipe.xadd(stream_key, encode_kline(bar), maxlen=_maxlen_for(tf), approximate=True)
                        await pipe.execute()
                    self.last_live_ohlcv[key] = list(hist[-1])
                    await self.redis.hset(kline_live_key(symbol, tf), mapping=with_recv_ts(encode_kline(hist[-1])))
                    if symbol == BTC_TREND_SYMBOL and tf == BTC_TREND_TF:
                        self.btc_closed.extend(closed)
                        self._recompute_btc_ema_from_scratch()
                    return
                except Exception as e:
                    self._record_possible_ban(e)
                    if attempt == max_retries - 1:
                        logging.exception(f"⚠️ Не удалось прогреть историю для {symbol} [{tf}]")
                    elif self._looks_like_ban(e):
                        # Активный бан — не жжем задержку 1-2с вслепую,
                        # _wait_if_banned() на следующей итерации сам
                        # досидит до конца бана перед повторной попыткой.
                        continue
                    else:
                        await asyncio.sleep(1.0 * (attempt + 1))

    # ------------------------------------------------------------------ #
    # Публикация свечи
    # ------------------------------------------------------------------ #
    async def _flush_closed_candle(self, key: tuple[str, str], candle: list) -> None:
        """Фиксирует ФИНАЛЬНОЕ состояние закрывшейся свечи в append-only
        стриме. Общий код для двух путей: (а) естественное закрытие,
        обнаруженное по смене ts в publish_kline; (б) принудительное
        закрытие по таймауту, см. force_close_stale_live_candles_loop —
        для инструментов с паузами в потоке сделок (session-bound
        xStocks/тонкие пары), где следующий тик может не прийти минутами,
        и без таймера закрытие бара определялось бы только им."""
        symbol, tf = key
        cvd_delta = None
        cvd_total_delta = None
        if ENABLE_CVD_TRACKING:
            cum_now = self.cvd_cum.get(symbol)
            if cum_now is not None:
                cvd_delta = cum_now - self.cvd_snapshot.get(key, 0.0)
                self.cvd_snapshot[key] = cum_now
            total_now = self.cvd_total_cum.get(symbol)
            if total_now is not None:
                cvd_total_delta = total_now - self.cvd_total_snapshot.get(key, 0.0)
                self.cvd_total_snapshot[key] = total_now
        stream_key = kline_stream_key(symbol, tf)
        await self.redis.xadd(
            stream_key, encode_kline(candle, cvd=cvd_delta, cvd_total=cvd_total_delta),
            maxlen=_maxlen_for(tf), approximate=True,
        )
        if symbol == BTC_TREND_SYMBOL and tf == BTC_TREND_TF:
            self.btc_closed.append(candle)
            self._update_btc_ema(candle[4])
        self.force_closed_ts[key] = int(candle[0])

    async def publish_kline(self, symbol: str, tf: str, ohlcv: list) -> None:
        key = (symbol, tf)
        self.last_update[key] = time.time()
        ts = int(ohlcv[0])
        prev = self.last_live_ohlcv.get(key)

        if prev is not None and int(prev[0]) != ts:
            # Бар сменился — прошлая свеча, которую мы держали как "живую",
            # на самом деле уже ЗАКРЫТА. Фиксируем ее финальное состояние
            # (не текущий ohlcv!) в append-only стриме закрытых свечей.
            # Баг-фикс: если этот же бар уже был принудительно закрыт по
            # таймауту (force_close_stale_live_candles_loop) ДО прихода
            # этого "естественного" тика смены ts — не публикуем его
            # повторно (иначе в стриме закрытых свечей окажется дубликат
            # одного и того же бара).
            prev_ts = int(prev[0])
            if self.force_closed_ts.get(key) != prev_ts:
                await self._flush_closed_candle(key, prev)

        self.last_live_ohlcv[key] = ohlcv
        await self.redis.hset(kline_live_key(symbol, tf), mapping=with_recv_ts(encode_kline(ohlcv)))

    async def force_close_stale_live_candles_loop(self) -> None:
        """Баг-фикс: publish_kline закрывает бар ЛЕНИВО — только когда
        приходит тик СЛЕДУЮЩЕЙ свечи (смена ts). Для инструментов с
        паузами в потоке сделок (session-bound xStocks вне часов NYSE,
        просто тонкие альты в затишье) следующий тик может не прийти
        минутами ПОСЛЕ формальной границы бара — все это время
        потребители (сканеры) не видят закрытие бара вообще, хотя оно уже
        фактически произошло. Раньше единственным способом закрытия был
        этот тик; таймер ниже принудительно фиксирует бар как закрытый,
        если прошло FORCE_CLOSE_GRACE_MULT интервалов ТФ без нового тика."""
        while not self.shutdown_event.is_set():
            await asyncio.sleep(FORCE_CLOSE_CHECK_INTERVAL_SEC)
            now_ms = time.time() * 1000
            for key, candle in list(self.last_live_ohlcv.items()):
                _symbol, tf = key
                tf_ms = _TF_MS.get(tf)
                if tf_ms is None:
                    continue
                bar_ts = int(candle[0])
                if self.force_closed_ts.get(key) == bar_ts:
                    continue  # уже закрыт принудительно, ждем естественный тик смены ts
                bar_close_due_ms = bar_ts + tf_ms
                if now_ms - bar_close_due_ms >= tf_ms * FORCE_CLOSE_GRACE_MULT:
                    try:
                        await self._flush_closed_candle(key, candle)
                        logging.debug(
                            f"⏱️ Принудительное закрытие бара по таймауту (нет тика "
                            f"{(now_ms - bar_close_due_ms) / 1000:.0f}с после границы): "
                            f"{key[0]} [{tf}]"
                        )
                    except Exception:
                        logging.exception(f"⚠️ Ошибка принудительного закрытия бара для {key}")

    # ------------------------------------------------------------------ #
    # CVD: обработка сырых trades
    # ------------------------------------------------------------------ #
    def _on_trade(self, symbol: str, side: str, amount_quote: float) -> None:
        delta = amount_quote if side == "buy" else -amount_quote
        self.cvd_cum[symbol] = self.cvd_cum.get(symbol, 0.0) + delta
        # Без знака, вторым running-счетчиком — тот же трейд, тот же вызов,
        # без доп. подписок/трафика (см. cvd_total_cum в __init__).
        self.cvd_total_cum[symbol] = self.cvd_total_cum.get(symbol, 0.0) + amount_quote
        # per-символьный heartbeat для watchdog'а ниже (см. last_trade_update
        # в __init__ и TRADES_HEARTBEAT_TIMEOUT_SEC) — отдельно от cvd_cum,
        # т.к. cvd_cum может легитимно не меняться (delta около нуля не
        # бывает, но сам факт вызова важен, а не знак дельты).
        self.last_trade_update[symbol] = time.time()

    # ------------------------------------------------------------------ #
    # BTC-trend
    # ------------------------------------------------------------------ #
    def _recompute_btc_ema_from_scratch(self) -> None:
        closes = [bar[4] for bar in self.btc_closed]
        if len(closes) < BTC_TREND_EMA_SLOW:
            return
        self.btc_ema_fast = self._seed_ema(closes, BTC_TREND_EMA_FAST)
        self.btc_ema_slow = self._seed_ema(closes, BTC_TREND_EMA_SLOW)

    @staticmethod
    def _seed_ema(closes: list[float], period: int) -> float:
        seed = sum(closes[:period]) / period
        k = 2 / (period + 1)
        ema = seed
        for price in closes[period:]:
            ema = price * k + ema * (1 - k)
        return ema

    def _update_btc_ema(self, close: float) -> None:
        if self.btc_ema_fast is None or self.btc_ema_slow is None:
            self._recompute_btc_ema_from_scratch()
            return
        k_fast = 2 / (BTC_TREND_EMA_FAST + 1)
        k_slow = 2 / (BTC_TREND_EMA_SLOW + 1)
        self.btc_ema_fast = close * k_fast + self.btc_ema_fast * (1 - k_fast)
        self.btc_ema_slow = close * k_slow + self.btc_ema_slow * (1 - k_slow)

    async def publish_btc_trend_periodically(self) -> None:
        if not ENABLE_BTC_TREND:
            return
        if not IS_SHARD_LEADER:
            # Синглтон на весь universe (одна пара BTC), не режется по
            # символам — незачем публиковать одно и то же из каждого шарда.
            return
        while not self.shutdown_event.is_set():
            await asyncio.sleep(30)
            if self.btc_ema_fast is None or self.btc_ema_slow is None or not self.btc_closed:
                continue
            last_close = self.btc_closed[-1][4]
            position = "above" if self.btc_ema_fast >= self.btc_ema_slow else "below"
            await self.redis.hset(BTC_TREND_KEY, mapping={
                "ema_fast": repr(self.btc_ema_fast),
                "ema_slow": repr(self.btc_ema_slow),
                "last_close": repr(float(last_close)),
                "position": position,
                "tf": BTC_TREND_TF,
                "updated_ts": str(int(time.time() * 1000)),
            })

    # ------------------------------------------------------------------ #
    # OI / Funding — REST-опрос
    # ------------------------------------------------------------------ #
    async def poll_oi_loop(self) -> None:
        if not ENABLE_OI_POLL:
            return
        semaphore = asyncio.Semaphore(OI_POLL_CONCURRENCY)

        async def _poll_one(symbol: str) -> None:
            async with semaphore:
                if await self._wait_if_banned():
                    return
                try:
                    oi = await asyncio.wait_for(
                        self.exchange.fetch_open_interest(symbol),
                        timeout=OI_REST_TIMEOUT_SEC,
                    )
                except Exception as e:
                    self._record_possible_ban(e)
                    return
                amount = oi.get("openInterestAmount")
                value = oi.get("openInterestValue")
                if value:
                    # Захват для AGG OI (poll_agg_oi_loop) — переиспользуем
                    # уже полученное значение вместо второго REST-вызова к
                    # Binance специально ради агрегата.
                    self.oi_binance_usd_last[symbol] = float(value)
                ts_ms = int(time.time() * 1000)
                point = encode_oi_point(ts_ms, amount, value)
                pipe = self.redis.pipeline()
                pipe.hset(oi_key(symbol), mapping=point)
                pipe.xadd(oi_hist_stream_key(symbol), point, maxlen=OI_HIST_MAXLEN, approximate=True)
                await pipe.execute()

        while not self.shutdown_event.is_set():
            symbols = list(self.symbols)
            t0 = time.time()
            await asyncio.gather(*[_poll_one(s) for s in symbols], return_exceptions=True)
            logging.info(f"📈 OI обновлен для {len(symbols)} пар за {time.time() - t0:.1f}с")
            await asyncio.sleep(OI_POLL_INTERVAL_SEC)

    async def poll_funding_loop(self) -> None:
        if not ENABLE_FUNDING_POLL:
            return
        if not IS_SHARD_LEADER:
            # fetch_funding_rates() возвращает ставки СРАЗУ по всей бирже
            # (не фильтруется по self.symbols) — вызов из каждого шарда
            # был бы N идентичных REST-запросов вместо одного.
            return
        while not self.shutdown_event.is_set():
            if await self._wait_if_banned():
                break
            try:
                rates = await self.exchange.fetch_funding_rates()
                pipe = self.redis.pipeline()
                ts_ms = int(time.time() * 1000)
                for symbol, r in rates.items():
                    rate = r.get("fundingRate", 0.0) or 0.0
                    pipe.hset(funding_key(symbol), mapping={
                        "rate": repr(float(rate)),
                        "updated_ts": str(ts_ms),
                    })
                await pipe.execute()
            except Exception as e:
                self._record_possible_ban(e)
                logging.exception("⚠️ Ошибка обновления funding")
            await asyncio.sleep(FUNDING_REFRESH_SEC)

    # ------------------------------------------------------------------ #
    # schema v4: мульти-биржевые агрегаты (OI / CVD / Top Trader) —
    # REST-only через ccxt.async_support, никаких постоянных WS-соединений.
    # ------------------------------------------------------------------ #
    @staticmethod
    def _median_mad_zscore(history: list[float], current: float, min_samples: int) -> float | None:
        """Тот же паттерн, что и в остальной семье (median/MAD x1.4826
        вместо mean/std — устойчивее к единичным выбросам на тонких
        рынках). None, если истории меньше min_samples или MAD=0
        (константный ряд — z-score не определен, а не "бесконечность")."""
        if len(history) < min_samples:
            return None
        median = statistics.median(history)
        mad = statistics.median(abs(x - median) for x in history)
        if mad <= 0:
            return None
        return (current - median) / (1.4826 * mad)

    @staticmethod
    def _binance_flat_symbol(symbol: str) -> str:
        """Unified ccxt symbol ('BTC/USDT:USDT') -> плоский формат
        ('BTCUSDT'), в котором хранятся ключи symbol_map.json (см.
        symbol_map_multi_exchange.py и gen_map.py) — 1:1 та же функция,
        что _format_symbol_display в orderbook_wall_scanner.py."""
        return symbol.split(":")[0].replace("/", "")

    def _init_agg_exchanges(self) -> None:
        """Легкие REST-клиенты (ccxt.async_support, НЕ ccxtpro) на биржи
        из AGG_EXCHANGES. Вызывать один раз при старте хаба, до первого
        цикла любого из трех AGG-поллеров."""
        if "okx" in AGG_EXCHANGES:
            self.agg_exchanges["okx"] = ccxt_async.okx({
                "options": {"defaultType": "swap"},
                "enableRateLimit": True,
                "timeout": int(AGG_REST_TIMEOUT_SEC * 1000),
            })
        if "bybit" in AGG_EXCHANGES:
            self.agg_exchanges["bybit"] = ccxt_async.bybit({
                "options": {"defaultType": "linear"},
                "enableRateLimit": True,
                "timeout": int(AGG_REST_TIMEOUT_SEC * 1000),
            })
        if self.agg_exchanges:
            self.symbol_map = load_symbol_map(SYMBOL_MAP_PATH or DEFAULT_MAP_PATH)

    # Имена implicit-методов ccxt для TOP-TRADER-SPECIFIC (не общего
    # account ratio!) L/S ratio — проверены вручную против ccxt==4.5.74.
    # Резолвятся с fallback на reflection на случай переименования при
    # апдейте библиотеки (тот же паттерн, что _resolve_top_trader_method
    # в trend_confirmation_scanner.py).
    _TOP_TRADER_BINANCE_PREFERRED = "fapiDataGetTopLongShortPositionRatio"
    _TOP_TRADER_OKX_PREFERRED = "public_get_rubik_stat_contracts_long_short_position_ratio_contract_top_trader"

    def _resolve_agg_top_trader_methods(self) -> None:
        """Bybit сюда НАМЕРЕННО не включен: в публичном REST API Bybit нет
        top-trader-specific эндпоинта, только общий account long/short
        ratio (GET /v5/market/account-ratio) — методологически другая
        метрика (все аккаунты, не топ по размеру позиции). Подставлять её
        вместо top-trader ratio значило бы тихо смешать несопоставимые
        величины в композите — этого делаем."""
        if hasattr(self.exchange, self._TOP_TRADER_BINANCE_PREFERRED):
            self.top_trader_binance_method = self._TOP_TRADER_BINANCE_PREFERRED
        else:
            candidates = [
                m for m in dir(self.exchange)
                if "toplongshort" in m.lower() and "positionratio" in m.lower() and "dapi" not in m.lower()
            ]
            self.top_trader_binance_method = candidates[0] if candidates else None
        if not self.top_trader_binance_method:
            logging.warning("⚠️ AGG Top Trader: Binance-метод не найден, Binance исключен из композита.")

        okx_client = self.agg_exchanges.get("okx")
        if okx_client is not None:
            if hasattr(okx_client, self._TOP_TRADER_OKX_PREFERRED):
                self.top_trader_okx_method = self._TOP_TRADER_OKX_PREFERRED
            else:
                candidates = [
                    m for m in dir(okx_client)
                    if "toptrader" in m.lower().replace("_", "") and "longshort" in m.lower().replace("_", "")
                ]
                self.top_trader_okx_method = candidates[0] if candidates else None
            if not self.top_trader_okx_method:
                logging.warning("⚠️ AGG Top Trader: OKX-метод не найден, OKX исключен из композита.")

    async def poll_agg_oi_loop(self) -> None:
        """OI-агрегат: сумма notional (USD) Binance+OKX+Bybit. Складывать
        можно напрямую — это неперекрывающиеся физические величины (см.
        обсуждение в чате), а не производный индикатор вроде RSI."""
        if not ENABLE_AGG_OI or not self.agg_exchanges:
            return
        semaphore = asyncio.Semaphore(AGG_POLL_CONCURRENCY)

        async def _poll_one(symbol: str) -> None:
            async with semaphore:
                per_exchange_usd: dict[str, float] = {}
                binance_usd = self.oi_binance_usd_last.get(symbol)
                if binance_usd is not None:
                    per_exchange_usd["binance"] = binance_usd

                flat = self._binance_flat_symbol(symbol)
                for venue, client in self.agg_exchanges.items():
                    mapped = self.symbol_map.get(flat, {}).get(venue)
                    if not mapped:
                        continue
                    try:
                        oi = await asyncio.wait_for(
                            client.fetch_open_interest(mapped), timeout=AGG_REST_TIMEOUT_SEC,
                        )
                    except Exception:
                        continue
                    value = oi.get("openInterestValue")
                    if value is None:
                        # Без надежной USD-оценки (бывает, если биржа
                        # отдает только amount без markPrice в ответе) —
                        # пропускаем эту биржу для этого символа, а не
                        # гадаем через отдельный REST-запрос цены.
                        continue
                    per_exchange_usd[venue] = float(value)

                if not per_exchange_usd:
                    return
                agg_usd = sum(per_exchange_usd.values())
                hist = self.oi_agg_hist.setdefault(symbol, deque(maxlen=AGG_OI_HIST_MAXLEN))
                zscore = self._median_mad_zscore(list(hist), agg_usd, AGG_OI_ZSCORE_MIN_SAMPLES)
                hist.append(agg_usd)

                ts_ms = int(time.time() * 1000)
                point = encode_oi_agg(ts_ms, per_exchange_usd, agg_usd, zscore, len(per_exchange_usd))
                hist_point = encode_oi_agg_hist_point(ts_ms, agg_usd)
                pipe = self.redis.pipeline()
                pipe.hset(oi_agg_key(symbol), mapping=point)
                pipe.xadd(oi_agg_hist_stream_key(symbol), hist_point, maxlen=AGG_OI_HIST_MAXLEN, approximate=True)
                await pipe.execute()

        # См. AGG_POLL_STAGGER_SEC выше — без этого сдвига все шарды
        # синхронно стартуют этот цикл при поднятии процесса.
        if AGG_POLL_STAGGER_SEC > 0:
            await asyncio.sleep(SHARD_INDEX * AGG_POLL_STAGGER_SEC)
        while not self.shutdown_event.is_set():
            symbols = self.symbols[:AGG_MAX_SYMBOLS]
            t0 = time.time()
            await asyncio.gather(*[_poll_one(s) for s in symbols], return_exceptions=True)
            logging.info(f"📊 AGG OI обновлен для {len(symbols)} пар за {time.time() - t0:.1f}с")
            await asyncio.sleep(AGG_POLL_INTERVAL_SEC)

    async def poll_agg_cvd_loop(self) -> None:
        """CVD-агрегат: Binance берется ИЗ УЖЕ ПОСЧИТАННОГО реального
        (не прокси!) cvd/cvd_total последнего закрытого бара в md:kline —
        это точнее прокси и не требует доп. REST-вызова. OKX/Bybit — прокси
        volume x sign(close-open) с последнего ЗАКРЫТОГО бара через
        fetch_ohlcv (тот же метод, что level_approach_scanner уже
        использует локально), т.к. живой trades-поток на 2 доп. биржи
        означал бы WS/ccxtpro — от чего мы здесь сознательно отказались."""
        if not ENABLE_AGG_CVD or not self.agg_exchanges:
            return
        semaphore = asyncio.Semaphore(AGG_POLL_CONCURRENCY)

        async def _poll_one(symbol: str, tf: str, stats: dict) -> None:
            async with semaphore:
                per_exchange: dict[str, float] = {}
                per_exchange_total: dict[str, float] = {}

                try:
                    entries = await self.redis.xrevrange(kline_stream_key(symbol, tf), count=1)
                except Exception as e:
                    entries = None
                    logging.debug(f"CVD-agg skip binance {symbol}/{tf}: xrevrange error ({type(e).__name__})")
                    stats["binance"]["xrevrange_error"] += 1
                if entries:
                    _id, fields = entries[0]
                    cvd_raw = fields.get("cvd")
                    total_raw = fields.get("cvd_total")
                    if cvd_raw not in (None, ""):
                        per_exchange["binance"] = float(cvd_raw)
                        stats["binance"]["ok"] += 1
                    else:
                        logging.debug(f"CVD-agg skip binance {symbol}/{tf}: no cvd field in last bar")
                        stats["binance"]["no_cvd_field"] += 1
                    if total_raw not in (None, ""):
                        per_exchange_total["binance"] = float(total_raw)
                elif entries is not None:
                    logging.debug(f"CVD-agg skip binance {symbol}/{tf}: no kline entries in stream")
                    stats["binance"]["no_kline_entries"] += 1

                flat = self._binance_flat_symbol(symbol)
                for venue, client in self.agg_exchanges.items():
                    mapped = self.symbol_map.get(flat, {}).get(venue)
                    if not mapped:
                        logging.debug(f"CVD-agg skip {venue} {symbol}/{tf}: no symbol_map entry")
                        stats[venue]["no_symbol_map"] += 1
                        continue
                    try:
                        bars = await asyncio.wait_for(
                            client.fetch_ohlcv(mapped, tf, limit=2), timeout=AGG_REST_TIMEOUT_SEC,
                        )
                    except asyncio.TimeoutError:
                        logging.debug(f"CVD-agg skip {venue} {symbol}/{tf}: fetch_ohlcv timeout ({AGG_REST_TIMEOUT_SEC}s)")
                        stats[venue]["timeout"] += 1
                        continue
                    except Exception as e:
                        logging.debug(f"CVD-agg skip {venue} {symbol}/{tf}: fetch_ohlcv error ({type(e).__name__}: {e})")
                        stats[venue][f"error_{type(e).__name__}"] += 1
                        continue
                    if not bars or len(bars) < 2:
                        logging.debug(f"CVD-agg skip {venue} {symbol}/{tf}: insufficient bars ({len(bars) if bars else 0})")
                        stats[venue]["insufficient_bars"] += 1
                        continue
                    # Последний элемент часто еще формируется (не закрыт) —
                    # берем предпоследний, гарантированно закрытый бар.
                    closed = bars[-2]
                    _ts, o, _h, _l, c, v = closed[:6]
                    if o is None or c is None or v is None:
                        logging.debug(f"CVD-agg skip {venue} {symbol}/{tf}: null OHLCV field in closed bar")
                        stats[venue]["null_field"] += 1
                        continue
                    proxy = float(v) * (1.0 if float(c) >= float(o) else -1.0)
                    per_exchange[venue] = proxy
                    per_exchange_total[venue] = float(v)
                    stats[venue]["ok"] += 1

                if not per_exchange:
                    logging.debug(f"CVD-agg skip {symbol}/{tf}: no venues available, not writing to redis")
                    return
                if len(per_exchange) < len(self.agg_exchanges) + 1:
                    missing = (set(self.agg_exchanges.keys()) | {"binance"}) - set(per_exchange.keys())
                    logging.debug(f"CVD-agg {symbol}/{tf}: n_venues={len(per_exchange)}, missing={sorted(missing)}")
                agg = sum(per_exchange.values())
                total = sum(per_exchange_total.values())
                agg_pct = (agg / total * 100.0) if total > 0 else None

                ts_ms = int(time.time() * 1000)
                fields = encode_cvd_agg(ts_ms, per_exchange, agg, agg_pct, len(per_exchange))
                await self.redis.hset(cvd_agg_key(symbol, tf), mapping=fields)

        # См. AGG_POLL_STAGGER_SEC выше. +1/3 STAGGER доп. сдвиг внутри
        # шарда, чтобы OI/CVD/TopTrader не стартовали друг с другом тоже.
        if AGG_POLL_STAGGER_SEC > 0:
            await asyncio.sleep(SHARD_INDEX * AGG_POLL_STAGGER_SEC + AGG_POLL_STAGGER_SEC / 3)
        while not self.shutdown_event.is_set():
            symbols = self.symbols[:AGG_MAX_SYMBOLS]
            tfs = [tf for tf in AGG_CVD_TIMEFRAMES if tf in TIMEFRAMES]
            pairs = [(s, tf) for s in symbols for tf in tfs]
            t0 = time.time()
            venues_tracked = ["binance"] + list(self.agg_exchanges.keys())
            stats = {venue: collections.defaultdict(int) for venue in venues_tracked}
            await asyncio.gather(*[_poll_one(s, tf, stats) for s, tf in pairs], return_exceptions=True)
            stats_summary = " | ".join(
                f"{venue}: " + ", ".join(f"{reason}={count}" for reason, count in sorted(reasons.items()))
                for venue, reasons in stats.items() if reasons
            )
            logging.info(
                f"📊 AGG CVD обновлен для {len(pairs)} пар x тф за {time.time() - t0:.1f}с"
                + (f" | {stats_summary}" if stats_summary else "")
            )
            await asyncio.sleep(AGG_POLL_INTERVAL_SEC)

    async def poll_agg_top_trader_loop(self) -> None:
        """Top Trader-композит: КАЖДАЯ биржа нормализуется на СОБСТВЕННОЙ
        истории (median/MAD z-score) ДО комбинирования — сырые ratio
        разных бирж не усредняются напрямую (разная методология подсчета
        top-трейдеров). Композит = медиана доступных z-score, публикуется
        только при кворуме >= AGG_TOP_TRADER_MIN_QUORUM."""
        if not ENABLE_AGG_TOP_TRADER:
            return
        self._resolve_agg_top_trader_methods()
        semaphore = asyncio.Semaphore(AGG_POLL_CONCURRENCY)

        async def _fetch_binance_ratio(symbol: str) -> float | None:
            if not self.top_trader_binance_method:
                return None
            try:
                method = getattr(self.exchange, self.top_trader_binance_method)
                data = await asyncio.wait_for(
                    method({
                        "symbol": self.exchange.market(symbol)["id"],
                        "period": AGG_TOP_TRADER_PERIOD,
                        "limit": 1,
                    }),
                    timeout=AGG_REST_TIMEOUT_SEC,
                )
            except Exception:
                return None
            if not data:
                return None
            row = data[0] if isinstance(data, list) else data
            long_acc = float(row.get("longAccount", row.get("longPosition", 0)) or 0)
            short_acc = float(row.get("shortAccount", row.get("shortPosition", 0)) or 0)
            if long_acc <= 0 or short_acc <= 0:
                return None
            return long_acc / short_acc

        async def _fetch_okx_ratio(mapped_symbol: str) -> float | None:
            okx_client = self.agg_exchanges.get("okx")
            if okx_client is None or not self.top_trader_okx_method:
                return None
            try:
                inst_id = okx_client.market(mapped_symbol)["id"]
                method = getattr(okx_client, self.top_trader_okx_method)
                resp = await asyncio.wait_for(
                    method({"instId": inst_id, "period": AGG_TOP_TRADER_PERIOD}),
                    timeout=AGG_REST_TIMEOUT_SEC,
                )
            except Exception:
                return None
            rows = (resp or {}).get("data") if isinstance(resp, dict) else resp
            if not rows:
                return None
            # OKX rubik-stat эндпоинты типично отдают [[ts, ratio], ...] —
            # последняя запись = самая свежая.
            last = rows[-1]
            try:
                ratio = float(last[1]) if isinstance(last, (list, tuple)) else float(last.get("ratio"))
            except (TypeError, ValueError, IndexError, KeyError):
                return None
            return ratio if ratio > 0 else None

        async def _poll_one(symbol: str) -> None:
            async with semaphore:
                per_exchange_raw: dict[str, float] = {}
                per_exchange_z: dict[str, float] = {}

                binance_ratio = await _fetch_binance_ratio(symbol)
                if binance_ratio is not None:
                    per_exchange_raw["binance"] = binance_ratio

                flat = self._binance_flat_symbol(symbol)
                okx_mapped = self.symbol_map.get(flat, {}).get("okx")
                okx_ratio = await _fetch_okx_ratio(okx_mapped) if okx_mapped else None
                if okx_ratio is not None:
                    per_exchange_raw["okx"] = okx_ratio

                z_values: list[float] = []
                for venue, ratio in per_exchange_raw.items():
                    hist = self.top_trader_hist.setdefault((venue, symbol), deque(maxlen=AGG_TOP_TRADER_HIST_MAXLEN))
                    z = self._median_mad_zscore(list(hist), ratio, AGG_TOP_TRADER_ZSCORE_MIN_SAMPLES)
                    hist.append(ratio)
                    if z is not None:
                        per_exchange_z[venue] = z
                        z_values.append(z)

                quorum_met = len(z_values) >= AGG_TOP_TRADER_MIN_QUORUM
                composite_z = statistics.median(z_values) if quorum_met else None

                if not per_exchange_raw:
                    return
                ts_ms = int(time.time() * 1000)
                fields = encode_top_trader_agg(ts_ms, per_exchange_raw, per_exchange_z, composite_z, quorum_met)
                await self.redis.hset(top_trader_agg_key(symbol), mapping=fields)

        # См. AGG_POLL_STAGGER_SEC выше. +2/3 STAGGER доп. сдвиг внутри
        # шарда (симметрично с CVD-петлёй, +1/3).
        if AGG_POLL_STAGGER_SEC > 0:
            await asyncio.sleep(SHARD_INDEX * AGG_POLL_STAGGER_SEC + 2 * AGG_POLL_STAGGER_SEC / 3)
        while not self.shutdown_event.is_set():
            symbols = self.symbols[:AGG_MAX_SYMBOLS]
            t0 = time.time()
            await asyncio.gather(*[_poll_one(s) for s in symbols], return_exceptions=True)
            logging.info(f"📊 AGG Top Trader обновлен для {len(symbols)} пар за {time.time() - t0:.1f}с")
            await asyncio.sleep(AGG_POLL_INTERVAL_SEC)

    # ------------------------------------------------------------------ #
    # WS-подписка чанками (1:1 паттерн из ema9_cross_scanner.py)
    # ------------------------------------------------------------------ #
    async def _fresh_binance_client(self) -> "ccxtpro.binance":
        return ccxtpro.binance({
            "options": {"defaultType": "future", "fetchMarkets": ["linear"]},
            "enableRateLimit": True,
            "timeout": 30000,
        })

    async def _replace_chunk_client(self, chunk_id: int, old_ws_exchange):
        try:
            await old_ws_exchange.close()
        except Exception:
            pass
        if old_ws_exchange in self.ws_exchanges:
            self.ws_exchanges.remove(old_ws_exchange)
        new_ws_exchange = await self._fresh_binance_client()
        self.ws_exchanges.append(new_ws_exchange)
        self.chunk_ws[chunk_id] = new_ws_exchange
        return new_ws_exchange

    async def _resubscribe_stale_pairs(self, chunk_id: int, stale_pairs: list[tuple[str, str]]) -> None:
        """
        Точечная пересборка подписки БЕЗ разрыва соединения и без
        перезапуска остальных пар в чанке.

        Работает благодаря тому, что ccxt.pro хранит состояние подписки в
        client.subscriptions по хэшу 'ohlcv::symbol::tf' —
        un_watch_ohlcv_for_symbols() удаляет хэш после успешного ACK от
        Binance (см. handle_un_subscription -> clean_unsubscription в
        ccxt/pro/binance.py), а уже работающий цикл в
        subscribe_ohlcv_chunk на следующей итерации сам заново вызывает
        watch_ohlcv_for_symbols(subs) с ПОЛНЫМ списком пар чанка и увидит,
        что хэша больше нет -> перешлёт SUBSCRIBE только по нему.
        Соединение и остальные пары в чанке не трогаются.
        """
        ws_exchange = self.chunk_ws.get(chunk_id)
        if ws_exchange is None:
            return
        pairs_arg = [[symbol, tf] for symbol, tf in stale_pairs]
        try:
            await asyncio.wait_for(
                ws_exchange.un_watch_ohlcv_for_symbols(pairs_arg),
                timeout=UNWATCH_TIMEOUT_SEC,
            )
            sample = ", ".join(f"{s}[{tf}]" for s, tf in stale_pairs[:5])
            more = "..." if len(stale_pairs) > 5 else ""
            logging.info(
                f"🎯 Watchdog: точечный ресабскрайб {len(stale_pairs)} пар в чанке #{chunk_id} "
                f"({sample}{more}), соединение не тронуто"
            )
        except Exception as e:
            logging.warning(
                f"⚠️ Watchdog: точечный ресабскрайб чанка #{chunk_id} не удался ({e!r}), "
                f"пары останутся протухшими до следующего тика или полного рестарта чанка"
            )

    async def _respawn_chunk_task(self, chunk_id: int) -> None:
        symbols = self.chunk_symbols.get(chunk_id)
        if not symbols:
            return
        timeframes = self.chunk_timeframes.get(chunk_id, TIMEFRAMES)
        old_ws = self.chunk_ws.get(chunk_id)
        if old_ws is not None:
            try:
                await old_ws.close()
            except Exception:
                pass
            # Баг-фикс (2026-08-25): в отличие от _replace_chunk_client (путь
            # внутреннего реконнекта), этот путь (watchdog-форс-рестарт)
            # никогда не убирал старый клиент из self.ws_exchanges — только
            # добавлял новый. При каждом рестарте список бесконечно рос,
            # а ccxtpro-клиенты держат фоновые reader-таски даже после
            # close(), если те не отменяются явно — итог: CPU/память росли
            # с каждым watchdog-рестартом, что и проявлялось как нарастающее
            # (не постоянное) протухание в первые 20-40 минут после старта.
            if old_ws in self.ws_exchanges:
                self.ws_exchanges.remove(old_ws)
        new_ws = await self._fresh_binance_client()
        self.ws_exchanges.append(new_ws)
        self.chunk_ws[chunk_id] = new_ws
        new_task = asyncio.create_task(self.subscribe_ohlcv_chunk(chunk_id, symbols, new_ws, timeframes))
        self.chunk_task_refs[chunk_id] = new_task

    async def subscribe_ohlcv_chunk(
        self, chunk_id: int, chunk: list[str], ws_exchange, timeframes: list[str] | None = None,
    ) -> None:
        # timeframes=None — обратная совместимость (не должно происходить в
        # обычной работе, т.к. run()/_respawn_chunk_task всегда передают
        # явный список, но на случай стороннего вызова падаем на полный
        # TIMEFRAMES, а не молча теряем часть тф).
        timeframes = timeframes if timeframes is not None else self.chunk_timeframes.get(chunk_id, TIMEFRAMES)
        self.chunk_timeframes[chunk_id] = timeframes
        subs = [[symbol, tf] for symbol in chunk for tf in timeframes]
        self.chunk_ws[chunk_id] = ws_exchange
        # ВРЕМЕННАЯ диагностика хроников (см. DEBUG_TRACE_SYMBOLS) — убрать
        # после того как разберёмся, почему часть пар не восстанавливается
        # ни точечным ресабскрайбом, ни полным respawn чанка.
        trace_symbols = {s.strip() for s in DEBUG_TRACE_SYMBOLS.split(",") if s.strip()}
        trace_in_this_chunk = trace_symbols & set(chunk)
        if trace_in_this_chunk:
            logging.warning(
                f"🔬 TRACE: чанк #{chunk_id} содержит отслеживаемые символы: {trace_in_this_chunk}"
            )

        while not self.shutdown_event.is_set():
            try:
                logging.info(
                    f"📡 OHLCV-стрим для чанка #{chunk_id} из {len(chunk)} пар x "
                    f"{len(timeframes)} тф ({','.join(timeframes)})..."
                )
                while not self.shutdown_event.is_set():
                    data = await asyncio.wait_for(
                        ws_exchange.watch_ohlcv_for_symbols(subs),
                        timeout=WATCH_CALL_TIMEOUT_SEC,
                    )
                    if trace_in_this_chunk:
                        hit = trace_in_this_chunk & set(data.keys())
                        if hit:
                            logging.warning(
                                f"🔬 TRACE: чанк #{chunk_id} — ccxt вернул данные по {hit}: "
                                f"{ {k: list(v.keys()) for k, v in data.items() if k in hit} }"
                            )
                    for symbol, by_tf in data.items():
                        if isinstance(by_tf, dict):
                            for tf, ohlcv_list in by_tf.items():
                                # ccxt.pro отдает список последних баров за
                                # тик (обычно 1) — публикуем каждый по
                                # порядку, чтобы не потерять промежуточное
                                # закрытие при догоне после лага.
                                for ohlcv in ohlcv_list if isinstance(ohlcv_list, list) and ohlcv_list and isinstance(ohlcv_list[0], list) else [ohlcv_list]:
                                    await self.publish_kline(symbol, tf, ohlcv)
            except asyncio.CancelledError:
                if self.shutdown_event.is_set():
                    raise
                delay = RECONNECT_BASE_DELAY_SEC + random.uniform(0, RECONNECT_JITTER_SEC)
                logging.warning(
                    f"⚠️ OHLCV-стрим #{chunk_id}: соединение отменено (вероятно, "
                    f"watchdog закрыл сессию), реконнект через {delay:.1f}с"
                )
                ws_exchange = await self._replace_chunk_client(chunk_id, ws_exchange)
                await asyncio.sleep(delay)
            except asyncio.TimeoutError:
                delay = RECONNECT_BASE_DELAY_SEC + random.uniform(0, RECONNECT_JITTER_SEC)
                logging.warning(
                    f"⏱️ OHLCV-стрим #{chunk_id} [{','.join(timeframes)}] ({chunk[0]}...) завис "
                    f"(нет данных {WATCH_CALL_TIMEOUT_SEC}с), пересоздаю соединение, реконнект через {delay:.1f}с"
                )
                ws_exchange = await self._replace_chunk_client(chunk_id, ws_exchange)
                await asyncio.sleep(delay)
            except Exception as e:
                delay = RECONNECT_BASE_DELAY_SEC + random.uniform(0, RECONNECT_JITTER_SEC)
                if "Connector is closed" in str(e):
                    logging.warning(
                        f"⚠️ OHLCV-стрим #{chunk_id}: соединение закрыто watchdog'ом, "
                        f"реконнект через {delay:.1f}с"
                    )
                else:
                    logging.exception(
                        f"⚠️ OHLCV-стрим #{chunk_id} упал, пересоздаю соединение, "
                        f"перезапуск через {delay:.1f}с"
                    )
                ws_exchange = await self._replace_chunk_client(chunk_id, ws_exchange)
                await asyncio.sleep(delay)

    # ------------------------------------------------------------------ #
    # CVD: WS-подписка на trades чанками (тот же паттерн реконнекта, что
    # subscribe_ohlcv_chunk выше — отдельный набор клиентов, т.к. ccxt.pro
    # держит OHLCV и trades подписки на разных connection-объектах).
    # ------------------------------------------------------------------ #
    def _reset_trades_heartbeat(self, chunk_id: int) -> None:
        """Даёт чанку свежий грейс-период после (пере)подключения — иначе
        per-символьный watchdog (monitor_health) может тут же снова счесть
        чанк протухшим, ещё до того, как на новом соединении вообще успел
        прийти первый trade. Вызывается из ЛЮБОЙ точки реконнекта trades-чанка
        (внутренний реконнект по ошибке/таймауту, и принудительный watchdog-
        рестарт) — обе идут через _replace_trades_chunk_client."""
        now = time.time()
        for s in self.trades_chunk_symbols.get(chunk_id, []):
            self.trades_symbol_chunk[s] = chunk_id
            self.last_trade_update[s] = now

    async def _replace_trades_chunk_client(self, chunk_id: int, old_ws_exchange):
        try:
            await old_ws_exchange.close()
        except Exception:
            pass
        if old_ws_exchange in self.trades_ws_exchanges:
            self.trades_ws_exchanges.remove(old_ws_exchange)
        new_ws_exchange = await self._fresh_binance_client()
        self.trades_ws_exchanges.append(new_ws_exchange)
        self.trades_chunk_ws[chunk_id] = new_ws_exchange
        self._reset_trades_heartbeat(chunk_id)
        return new_ws_exchange

    async def _respawn_trades_chunk_task(self, chunk_id: int) -> None:
        symbols = self.trades_chunk_symbols.get(chunk_id)
        if not symbols:
            return
        old_ws = self.trades_chunk_ws.get(chunk_id)
        if old_ws is not None:
            try:
                await old_ws.close()
            except Exception:
                pass
            # См. тот же баг-фикс в _respawn_chunk_task выше — старый клиент
            # никогда не убирался из trades_ws_exchanges, только добавлялся
            # новый.
            if old_ws in self.trades_ws_exchanges:
                self.trades_ws_exchanges.remove(old_ws)
        new_ws = await self._fresh_binance_client()
        self.trades_ws_exchanges.append(new_ws)
        self.trades_chunk_ws[chunk_id] = new_ws
        self._reset_trades_heartbeat(chunk_id)
        new_task = asyncio.create_task(self.subscribe_trades_chunk(chunk_id, symbols, new_ws))
        self.trades_chunk_task_refs[chunk_id] = new_task

    async def subscribe_trades_chunk(self, chunk_id: int, chunk: list[str], ws_exchange) -> None:
        self.trades_chunk_ws[chunk_id] = ws_exchange
        while not self.shutdown_event.is_set():
            try:
                trades = await asyncio.wait_for(
                    ws_exchange.watch_trades_for_symbols(chunk), timeout=TRADES_WATCH_TIMEOUT_SEC,
                )
                for t in trades if isinstance(trades, list) else [trades]:
                    symbol = t.get("symbol")
                    side = t.get("side")
                    cost = t.get("cost")
                    if cost is None:
                        cost = (t.get("price") or 0) * (t.get("amount") or 0)
                    if symbol and side and cost:
                        self._on_trade(symbol, side, float(cost))
            except asyncio.CancelledError:
                if self.shutdown_event.is_set():
                    raise
                delay = RECONNECT_BASE_DELAY_SEC + random.uniform(0, RECONNECT_JITTER_SEC)
                logging.warning(
                    f"⚠️ Trades-стрим #{chunk_id}: соединение отменено, реконнект через {delay:.1f}с"
                )
                ws_exchange = await self._replace_trades_chunk_client(chunk_id, ws_exchange)
                await asyncio.sleep(delay)
            except asyncio.TimeoutError:
                delay = RECONNECT_BASE_DELAY_SEC + random.uniform(0, RECONNECT_JITTER_SEC)
                logging.warning(
                    f"⏱️ Trades-стрим #{chunk_id} ({chunk[0]}...) завис, реконнект через {delay:.1f}с"
                )
                ws_exchange = await self._replace_trades_chunk_client(chunk_id, ws_exchange)
                await asyncio.sleep(delay)
            except Exception as e:
                delay = RECONNECT_BASE_DELAY_SEC + random.uniform(0, RECONNECT_JITTER_SEC)
                if "Connector is closed" in str(e):
                    logging.warning(f"⚠️ Trades-стрим #{chunk_id}: соединение закрыто watchdog'ом, реконнект через {delay:.1f}с")
                else:
                    logging.exception(f"⚠️ Trades-стрим #{chunk_id} упал, реконнект через {delay:.1f}с")
                ws_exchange = await self._replace_trades_chunk_client(chunk_id, ws_exchange)
                await asyncio.sleep(delay)

    # ------------------------------------------------------------------ #
    # Binance IP-бан по REST — общий межпроцессный gate (hub_common.py),
    # используется и хабом, и сканерами с прямыми REST-вызовами. Тонкие
    # обертки здесь — только чтобы не тащить self.redis/logging в каждый
    # call site вручную.
    # ------------------------------------------------------------------ #
    def _record_possible_ban(self, exc: Exception) -> None:
        asyncio.ensure_future(record_possible_rest_ban(self.redis, exc))

    @staticmethod
    def _looks_like_ban(exc: Exception) -> bool:
        """Синхронная быстрая проверка (без похода в Redis) — используется
        там, где нужно решить прямо сейчас, не жечь ли остаток retry-бюджета
        вслепую (см. _warmup_symbol_tf). Запись в общий Redis-gate все равно
        делает _record_possible_ban() выше — эта проверка ничего не пишет,
        только смотрит на текст самой ошибки."""
        from hub_common import _BAN_UNTIL_RE
        return bool(_BAN_UNTIL_RE.search(str(exc)))

    async def _wait_if_banned(self) -> bool:
        """Возвращает True, если ожидание было прервано остановкой хаба
        (self.shutdown_event) — в этом случае вызывающий код должен сам
        прекратить дальнейшие действия, не продолжать REST-вызов."""
        await wait_if_rest_banned(self.redis, logger=logging, shutdown_event=self.shutdown_event)
        return self.shutdown_event.is_set()

    async def _load_persisted_ban(self) -> None:
        # Просто прогревает лог при старте, если бан уже был записан
        # прошлым процессом хаба или каким-то из сканеров — сама пауза
        # произойдет на первом же _wait_if_banned() перед реальным
        # REST-вызовом, здесь только диагностика для видимости в логе.
        try:
            val = await self.redis.get(REST_BAN_UNTIL_KEY)
        except Exception:
            return
        if not val:
            return
        try:
            until_ts = float(val)
        except (TypeError, ValueError):
            return
        if until_ts > time.time():
            logging.error(
                f"🚫 Обнаружен активный REST-бан с прошлого запуска (возможно, от "
                f"другого процесса на этом сервере) до "
                f"{time.strftime('%H:%M:%S', time.gmtime(until_ts))} UTC — "
                f"первый REST-вызов будет ждать его истечения."
            )

    # ------------------------------------------------------------------ #
    # Watchdog
    # ------------------------------------------------------------------ #
    async def monitor_health(self) -> None:
        last_log = time.time()
        while not self.shutdown_event.is_set():
            await asyncio.sleep(HEALTH_CHECK_INTERVAL_SEC)
            if self.shutdown_event.is_set():
                break
            now = time.time()

            for chunk_id, task in list(self.chunk_task_refs.items()):
                if not task.done():
                    continue
                last_restart = self.chunk_last_forced_restart.get(chunk_id, 0)
                if now - last_restart < CHUNK_FORCED_RESTART_COOLDOWN_SEC:
                    continue
                if task.cancelled():
                    reason = "отменена (CancelledError)"
                else:
                    try:
                        exc = task.exception()
                        reason = repr(exc) if exc is not None else "завершилась без ошибки"
                    except Exception as e:
                        reason = repr(e)
                logging.error(f"💀 Чанк #{chunk_id}: WS-задача завершилась неожиданно ({reason}) — пересоздаю")
                self.chunk_last_forced_restart[chunk_id] = now
                await self._respawn_chunk_task(chunk_id)

            for chunk_id, task in list(self.trades_chunk_task_refs.items()):
                if not task.done():
                    continue
                last_restart = self.trades_chunk_last_forced_restart.get(chunk_id, 0)
                if now - last_restart < CHUNK_FORCED_RESTART_COOLDOWN_SEC:
                    continue
                if task.cancelled():
                    reason = "отменена (CancelledError)"
                else:
                    try:
                        exc = task.exception()
                        reason = repr(exc) if exc is not None else "завершилась без ошибки"
                    except Exception as e:
                        reason = repr(e)
                logging.error(f"💀 Trades-чанк #{chunk_id}: WS-задача завершилась неожиданно ({reason}) — пересоздаю")
                self.trades_chunk_last_forced_restart[chunk_id] = now
                await self._respawn_trades_chunk_task(chunk_id)

            # ---- Per-символьный watchdog CVD trades-подписки: закрывает
            # слепую зону, в которой TRADES_WATCH_TIMEOUT_SEC (тишина ПО ВСЕМУ
            # чанку разом) не срабатывает, а отдельный символ внутри живого
            # чанка не получает НИ ОДНОГО trade бесконечно долго (см.
            # last_trade_update в __init__). Тот же вывод, что и для OHLCV:
            # точечный un_watch/re-watch на ccxt 4.5.71 ненадёжен, поэтому
            # сразу full reconnect чанка через cancel() — символ сам себя
            # не почистит.
            if ENABLE_CVD_TRACKING:
                for chunk_id, symbols in self.trades_chunk_symbols.items():
                    if not symbols:
                        continue
                    task = self.trades_chunk_task_refs.get(chunk_id)
                    if task is None or task.done():
                        continue  # уже обработано веткой выше на этом же тике
                    last_restart = self.trades_chunk_last_forced_restart.get(chunk_id, 0)
                    if now - last_restart < CHUNK_FORCED_RESTART_COOLDOWN_SEC:
                        continue
                    stale_syms = [
                        s for s in symbols
                        if now - self.last_trade_update.get(s, now) > TRADES_HEARTBEAT_TIMEOUT_SEC
                    ]
                    if not stale_syms:
                        continue
                    ratio = len(stale_syms) / len(symbols)
                    if ratio <= TRADES_STALE_CHUNK_RATIO:
                        continue
                    sample = ", ".join(stale_syms[:5])
                    logging.warning(
                        f"🔄 Watchdog: trades-чанк #{chunk_id} — {len(stale_syms)}/{len(symbols)} пар "
                        f"({ratio:.0%}) без единого trade >{TRADES_HEARTBEAT_TIMEOUT_SEC:.0f}с "
                        f"(например: {sample}) — принудительный полный реконнект чанка"
                    )
                    self.trades_chunk_last_forced_restart[chunk_id] = now
                    task.cancel()

            stale_keys = [
                k for k, ts in self.last_update.items()
                if now - ts > _heartbeat_timeout_for(k[1])
            ]
            if not stale_keys:
                continue

            if now - last_log > HEARTBEAT_LOG_INTERVAL_SEC:
                sample = ", ".join(f"{s}[{tf}]" for s, tf in stale_keys[:5])
                logging.warning(f"⚠️ Нет обновлений по {len(stale_keys)} парам/тф, например: {sample}")
                last_log = now

            # ---- Эскалация "хронических" пар: если (symbol, tf) уже
            # чинилась точечно PAIR_RESUB_ESCALATE_COUNT+ раз за последние
            # PAIR_RESUB_ESCALATE_WINDOW_SEC — point-fix для неё не держит
            # (проблема глубже единичного протухания WS-сообщения), и её
            # чанк принудительно исключается из хирургии на этом тике —
            # уйдёт в обычную ветку полного рестарта ниже.
            chronic_chunks = set()
            for chunk_id, symbols in self.chunk_symbols.items():
                chunk_tfs = self.chunk_timeframes.get(chunk_id, TIMEFRAMES)
                for s, tf in stale_keys:
                    if s not in symbols or tf not in chunk_tfs:
                        # tf not in chunk_tfs — после разделения на HF/LF-
                        # соединения (см. TIMEFRAMES_HF/LF) один и тот же
                        # символьный набор symbols обслуживают ДВА разных
                        # chunk_id с разными tf; протухшая 1m-пара не должна
                        # трогать LF-чанк (и наоборот 4h — HF-чанк).
                        continue
                    history = [
                        ts for ts in self.pair_resub_history.get((s, tf), [])
                        if now - ts < PAIR_RESUB_ESCALATE_WINDOW_SEC
                    ]
                    self.pair_resub_history[(s, tf)] = history
                    if len(history) >= PAIR_RESUB_ESCALATE_COUNT:
                        chronic_chunks.add(chunk_id)
                        logging.warning(
                            f"⛔ Watchdog: {s}[{tf}] чинилась точечно {len(history)} раз за "
                            f"{PAIR_RESUB_ESCALATE_WINDOW_SEC}с — point-fix не держит, "
                            f"чанк #{chunk_id} эскалирован в полный рестарт"
                        )

            # ---- Точечная хирургия для чанков с НЕБОЛЬШОЙ долей
            # протухших пар — не роняем весь чанк из-за 1-2 стримов.
            # См. STALE_PAIR_SURGICAL_RATIO / _resubscribe_stale_pairs.
            surgical_done_keys = set()
            for chunk_id, symbols in self.chunk_symbols.items():
                if chunk_id in chronic_chunks:
                    continue
                chunk_tfs = self.chunk_timeframes.get(chunk_id, TIMEFRAMES)
                chunk_stale_pairs = [
                    (s, tf) for s, tf in stale_keys
                    if s in symbols and tf in chunk_tfs
                    and now - self.pair_last_resub.get((s, tf), 0) > PAIR_RESUB_COOLDOWN_SEC
                ]
                if not chunk_stale_pairs:
                    continue
                total_pairs_in_chunk = len(symbols) * len(chunk_tfs)
                local_ratio = len(chunk_stale_pairs) / total_pairs_in_chunk if total_pairs_in_chunk else 1.0
                if local_ratio > STALE_PAIR_SURGICAL_RATIO:
                    continue  # доля высокая — ниже пойдёт в старую ветку полного рестарта чанка
                if self.chunk_ws.get(chunk_id) is None:
                    continue
                await self._resubscribe_stale_pairs(chunk_id, chunk_stale_pairs)
                for key in chunk_stale_pairs:
                    self.pair_last_resub[key] = now
                    self.pair_resub_history.setdefault(key, []).append(now)
                    surgical_done_keys.add(key)

            # ---- То, что не разрешилось хирургически (доля стейла в
            # чанке высокая — считаем деградацию системной для самого
            # соединения, либо ещё действует кулдаун), обрабатываем
            # СТАРЫМ способом — полный рестарт чанка ниже без изменений.
            stale_keys = [k for k in stale_keys if k not in surgical_done_keys]
            if not stale_keys:
                continue

            candidates = []
            for chunk_id, symbols in self.chunk_symbols.items():
                chunk_tfs = self.chunk_timeframes.get(chunk_id, TIMEFRAMES)
                symbols_set = set(symbols)
                relevant = any(s in symbols_set and tf in chunk_tfs for s, tf in stale_keys)
                if not relevant:
                    continue
                task = self.chunk_task_refs.get(chunk_id)
                if task is not None and task.done():
                    continue
                last_restart = self.chunk_last_forced_restart.get(chunk_id, 0)
                if now - last_restart < CHUNK_FORCED_RESTART_COOLDOWN_SEC:
                    continue
                if self.chunk_ws.get(chunk_id) is None:
                    continue
                candidates.append(chunk_id)

            if not candidates:
                continue

            total_chunks = len(self.chunk_symbols) or 1
            stale_ratio = len(candidates) / total_chunks
            if stale_ratio > CHUNK_STALE_RESTART_RATIO:
                shard_tag = f"[шард {SHARD_INDEX}/{SHARD_COUNT}] " if SHARD_COUNT > 1 else ""
                logging.error(
                    f"🚨 {shard_tag}Watchdog: протухло {len(candidates)}/{total_chunks} чанков "
                    f"({stale_ratio:.0%}) — похоже на системную проблему (сеть/Binance), "
                    f"а не на поломку отдельных WS. Рестартую не более "
                    f"{WATCHDOG_RESTARTS_PER_TICK_LIMIT} за тик, чтобы не усиливать шторм реконнектов."
                )

            for chunk_id in candidates[:WATCHDOG_RESTARTS_PER_TICK_LIMIT]:
                task = self.chunk_task_refs.get(chunk_id)
                logging.warning(f"🔄 Watchdog: принудительно перезапускаю чанк #{chunk_id} из-за протухших данных")
                self.chunk_last_forced_restart[chunk_id] = now
                if task is not None and not task.done():
                    # cancel() вместо close(): close() гоняется с собственным
                    # await ws_exchange.watch_ohlcv_for_symbols(...) внутри
                    # subscribe_ohlcv_chunk и плодит RuntimeError('Session is
                    # closed'). cancel() будит именно тот await и даёт
                    # корутине самой закрыть сессию в своём except CancelledError.
                    task.cancel()
                else:
                    ws_exchange = self.chunk_ws.get(chunk_id)
                    if ws_exchange is not None:
                        try:
                            await ws_exchange.close()
                        except Exception:
                            pass

            skipped = len(candidates) - WATCHDOG_RESTARTS_PER_TICK_LIMIT
            if skipped > 0:
                logging.warning(
                    f"⏳ Watchdog: ещё {skipped} протухших чанков отложены до следующего тика "
                    f"(лимит {WATCHDOG_RESTARTS_PER_TICK_LIMIT}/тик)"
                )

    async def publish_hub_heartbeat_periodically(self) -> None:
        """Отдельный от per-(symbol,tf) staleness сигнал живости — консьюмеры
        (hub_client.is_hub_alive) должны отличать 'хаб жив, но конкретная
        пара тихая' от 'хаб целиком не работает' (см. fail-closed трактовку
        в hub_client)."""
        while not self.shutdown_event.is_set():
            await self.redis.set(hub_heartbeat_key(SHARD_INDEX), str(int(time.time())), ex=HUB_HEARTBEAT_INTERVAL_SEC * 5)
            await asyncio.sleep(HUB_HEARTBEAT_INTERVAL_SEC)

    async def log_status_heartbeat_periodically(self) -> None:
        start_time = time.time()
        while not self.shutdown_event.is_set():
            await asyncio.sleep(STATUS_HEARTBEAT_INTERVAL_SEC)
            now = time.time()
            total = len(self.last_update)
            fresh = sum(1 for ts in self.last_update.values() if now - ts <= 120)
            chunks_alive = sum(1 for t in self.chunk_task_refs.values() if not t.done())
            uptime_min = int((now - start_time) // 60)
            shard_tag = f"[шард {SHARD_INDEX}/{SHARD_COUNT}] " if SHARD_COUNT > 1 else ""
            logging.info(
                f"💓 {shard_tag}Хаб активен | аптайм: {uptime_min}м | свежих пар/тф: {fresh}/{total} | "
                f"живых чанков: {chunks_alive}/{len(self.chunk_task_refs)}"
            )

    async def refresh_symbols_periodically(self) -> None:
        """Плейсхолдер под полную динамическую пересборку universe/чанков —
        сейчас только обновляет md:volume:{symbol} и md:symbols не трогая
        активные WS-подписки (полная пересборка чанков без даунтайма — как
        в исходных сканерах — переносится 1:1 при необходимости)."""
        while not self.shutdown_event.is_set():
            await asyncio.sleep(SYMBOL_REFRESH_SEC)
            try:
                # Лок больше не берём здесь снаружи (баг-фикс 2026-08-25,
                # см. комментарий в _compute_universe_ranked) — он захватывается
                # ВНУТРИ get_valid_symbols() только когда реально нужен REST
                # (лидер или редкий fallback), а не-ведущие шарды просто читают
                # готовый universe из Redis без REST и без лока вообще.
                await self.get_valid_symbols()
            except Exception:
                logging.exception("⚠️ Ошибка периодического обновления списка символов")

    # ------------------------------------------------------------------ #
    # Диагностика памяти (1:1 из ema9_cross_scanner.py — исправленный
    # порядок gc.collect() -> malloc_trim(0))
    # ------------------------------------------------------------------ #
    async def health_dump_loop(self) -> None:
        import gc
        try:
            _libc = ctypes.CDLL("libc.so.6")
        except Exception:
            _libc = None
        while True:
            await asyncio.sleep(900)
            gc.collect()  # сборщик циклов должен отработать ДО malloc_trim
            if _libc is not None:
                try:
                    _libc.malloc_trim(0)
                except Exception:
                    pass
            try:
                try:
                    with open('/proc/self/status') as _f:
                        rss_mb = next(int(_line.split()[1]) / 1024 for _line in _f if _line.startswith('VmRSS:'))
                except Exception:
                    rss_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
                n_tasks = len(asyncio.all_tasks())
                shard_tag = f"[шард {SHARD_INDEX}/{SHARD_COUNT}] " if SHARD_COUNT > 1 else ""
                now_hd = time.time()
                never_traded = sum(
                    1 for s in self.symbols
                    if now_hd - self.last_trade_update.get(s, now_hd) > TRADES_HEARTBEAT_TIMEOUT_SEC
                ) if ENABLE_CVD_TRACKING else 0
                logging.info(
                    f"📊 {shard_tag}HEALTH-DUMP | RSS={rss_mb:.0f}MB | tasks={n_tasks} | "
                    f"symbols={len(self.symbols)} | last_update={len(self.last_update)} | "
                    f"cvd_cum={len(self.cvd_cum)} | cvd_snapshot={len(self.cvd_snapshot)} | "
                    f"cvd_total_cum={len(self.cvd_total_cum)} | trades_stale={never_traded}"
                )
            except Exception as e:
                logging.error(f"health_dump_loop error: {e}")

    # ------------------------------------------------------------------ #
    # Сигналы завершения
    # ------------------------------------------------------------------ #
    def _install_signal_handlers(self, loop) -> None:
        def _handle_stop():
            self.shutdown_event.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _handle_stop)
            except NotImplementedError:
                pass

    # ------------------------------------------------------------------ #
    # Основной цикл
    # ------------------------------------------------------------------ #
    @staticmethod
    def _sd_notify_ready() -> None:
        """Сигнализирует systemd READY=1 через NOTIFY_SOCKET (без внешних
        зависимостей типа python-sdnotify). Работает только если юнит
        сконфигурирован как Type=notify — при Type=simple/другом просто
        no-op (переменная окружения не выставлена, отправка пропускается).

        КРИТИЧНО вызывать это ДО потенциально долгого REST-бан-ожидания
        (_wait_if_banned/get_valid_symbols) — иначе systemd считает
        процесс "не стартовавшим" всё это время и убивает его по
        TimeoutStartSec (см. инцидент 2026-08-19: хаб получал SIGKILL
        каждые ~90-120с, так и не успевая пережить ожидание длинного
        бана, из-за чего казалось что "бан не проходит" — на самом деле
        процесс просто не доживал до его истечения)."""
        addr = os.environ.get("NOTIFY_SOCKET")
        if not addr:
            return
        try:
            if addr.startswith("@"):
                addr = "\0" + addr[1:]
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            try:
                sock.connect(addr)
                sock.sendall(b"READY=1")
            finally:
                sock.close()
            logging.info("📡 systemd: READY=1 отправлен (Type=notify)")
        except Exception as e:
            logging.warning(f"⚠️ Не удалось отправить READY=1 в systemd: {e}")

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        self._install_signal_handlers(loop)
        try:
            await self.redis.ping()
            logging.info(f"✅ Redis доступен ({REDIS_URL}), схема v{SCHEMA_VERSION}")
            await self._load_persisted_ban()

            # Сообщаем systemd "процесс жив" ЗДЕСЬ — Redis уже проверен,
            # но самое долгое (REST-бан-ожидание на этапе 1/4, WS-прогрев
            # на этапе 2/4) ещё впереди. Если это не сделать до входа в
            # get_valid_symbols(), TimeoutStartSec может убить процесс
            # посреди легитимного ожидания бана.
            self._sd_notify_ready()

            # Публикуем СВОЙ конфиг для самопроверки сканеров при подключении
            # (см. hub_client.check_compatibility) — иначе рассинхрон
            # TIMEFRAMES/MAX_SYMBOLS/VOLUME_THRESHOLD между хабом и новым
            # ботом обнаруживается только постфактум, по пропущенным
            # сигналам, а не при деплое.
            await self.redis.hset(HUB_CONFIG_KEY, mapping={
                "schema_version": str(SCHEMA_VERSION),
                "timeframes": ",".join(TIMEFRAMES),
                "max_symbols": str(MAX_SYMBOLS),
                "volume_threshold": repr(VOLUME_THRESHOLD),
                "liquidity_blacklist_top_n": str(LIQUIDITY_BLACKLIST_TOP_N),
                "shard_count": str(SHARD_COUNT),
            })

            logging.info("🚦 Этап 1/4: отбор символов...")
            # Лок НЕ держим вокруг get_valid_symbols() целиком (баг-фикс
            # 2026-08-25, см. _compute_universe_ranked) — иначе не-ведущий
            # шард держал бы WARMUP_LOCK, пока ждёт публикацию от лидера,
            # а лидеру этот же лок нужен, чтобы сходить в REST. Лок берётся
            # только внутри, вокруг реального REST-вызова, если он нужен.
            self.symbols = await self.get_valid_symbols()  # уже партиционировано по шарду (см. SHARD_INDEX/SHARD_COUNT)

            logging.info("🚦 Этап 2/4: прогрев истории...")
            # А вот прогрев истории REST-запросами нужен КАЖДОМУ шарду для
            # его собственного среза символов — этот лок берём отдельно и
            # именно здесь, уже после того как get_valid_symbols() вернулся.
            await self._acquire_warmup_lock()
            try:
                semaphore = asyncio.Semaphore(WARMUP_CONCURRENCY)
                warmup_pairs = [(s, tf) for s in self.symbols for tf in TIMEFRAMES]
                if BTC_TREND_SYMBOL not in self.symbols and ENABLE_BTC_TREND:
                    warmup_pairs.append((BTC_TREND_SYMBOL, BTC_TREND_TF))
                await asyncio.gather(*[self._warmup_symbol_tf(s, tf, semaphore) for s, tf in warmup_pairs])
                logging.info(f"✅ История загружена для {len(warmup_pairs)} пар x тф.")
            finally:
                await self._release_warmup_lock()

            logging.info("🚦 Этап 3/4: формирование чанков подписки...")
            # LF-чанки — как раньше, режем по CHUNK_SIZE.
            lf_chunks = [self.symbols[i:i + CHUNK_SIZE] for i in range(0, len(self.symbols), CHUNK_SIZE)]
            # HF-чанки — независимая, более мелкая нарезка (см. HF_CHUNK_SIZE
            # выше и комментарий про хроническое недодоставление символов).
            hf_chunks = [self.symbols[i:i + HF_CHUNK_SIZE] for i in range(0, len(self.symbols), HF_CHUNK_SIZE)]
            logging.info(
                f"📦 Нарезка: LF {len(lf_chunks)} чанков x до {CHUNK_SIZE} символов, "
                f"HF {len(hf_chunks)} чанков x до {HF_CHUNK_SIZE} символов"
            )

            logging.info("🚦 Этап 4/4: запуск фоновых задач и WebSocket-подписок...")
            self._init_agg_exchanges()
            if self.agg_exchanges:
                logging.info(f"🔗 AGG: REST-клиенты инициализированы для {list(self.agg_exchanges.keys())}")

            loop_tasks = [
                asyncio.create_task(self.monitor_health()),
                asyncio.create_task(self.health_dump_loop()),
                asyncio.create_task(self.refresh_symbols_periodically()),
                asyncio.create_task(self.poll_oi_loop()),
                asyncio.create_task(self.poll_funding_loop()),
                asyncio.create_task(self.publish_btc_trend_periodically()),
                asyncio.create_task(self.publish_hub_heartbeat_periodically()),
                asyncio.create_task(self.log_status_heartbeat_periodically()),
                asyncio.create_task(self.poll_agg_oi_loop()),
                asyncio.create_task(self.poll_agg_cvd_loop()),
                asyncio.create_task(self.poll_agg_top_trader_loop()),
                asyncio.create_task(self.force_close_stale_live_candles_loop()),
            ]

            # HF (1m/5m/15m) и LF (30m/1h/4h/1d) обслуживаются раздельными
            # WS-соединениями (фикс от 2026-08-25, см. TIMEFRAMES_HF/LF выше:
            # без разделения ccxtpro систематически не доотдавал 1m — 4h:1m
            # было 310:17 за 5 минут трейса). ВАЖНО: HF и LF теперь режутся
            # НЕЗАВИСИМЫМИ по размеру чанками (HF мельче, см. HF_CHUNK_SIZE) —
            # у них больше нет общего base_chunk_id/символьного набора, это
            # осознанный компромисс против хронического недодоставления
            # отдельных символов внутри большого HF watch_ohlcv_for_symbols().
            for hf_chunk_id, chunk in enumerate(hf_chunks):
                hf_id = hf_chunk_id + HF_CHUNK_ID_OFFSET
                hf_ws = await self._fresh_binance_client()
                self.ws_exchanges.append(hf_ws)
                self.chunk_symbols[hf_id] = chunk
                self.chunk_timeframes[hf_id] = TIMEFRAMES_HF
                t = asyncio.create_task(
                    self.subscribe_ohlcv_chunk(hf_id, chunk, hf_ws, TIMEFRAMES_HF)
                )
                self.chunk_task_refs[hf_id] = t
                loop_tasks.append(t)
                await asyncio.sleep(WS_CONNECT_STAGGER_SEC)

            if TIMEFRAMES_LF:
                for lf_chunk_id, chunk in enumerate(lf_chunks):
                    lf_id = lf_chunk_id + LF_CHUNK_ID_OFFSET
                    lf_ws = await self._fresh_binance_client()
                    self.ws_exchanges.append(lf_ws)
                    self.chunk_symbols[lf_id] = chunk
                    self.chunk_timeframes[lf_id] = TIMEFRAMES_LF
                    t = asyncio.create_task(
                        self.subscribe_ohlcv_chunk(lf_id, chunk, lf_ws, TIMEFRAMES_LF)
                    )
                    self.chunk_task_refs[lf_id] = t
                    loop_tasks.append(t)
                    await asyncio.sleep(WS_CONNECT_STAGGER_SEC)

            if ENABLE_CVD_TRACKING:
                logging.info("🚦 Этап 4/4 (доп.): формирование чанков CVD trades-подписки...")
                trades_chunks = [self.symbols[i:i + CVD_CHUNK_SIZE] for i in range(0, len(self.symbols), CVD_CHUNK_SIZE)]
                for chunk_id, chunk in enumerate(trades_chunks):
                    ws_exchange = await self._fresh_binance_client()
                    self.trades_ws_exchanges.append(ws_exchange)
                    self.trades_chunk_symbols[chunk_id] = chunk
                    self._reset_trades_heartbeat(chunk_id)
                    t = asyncio.create_task(self.subscribe_trades_chunk(chunk_id, chunk, ws_exchange))
                    self.trades_chunk_task_refs[chunk_id] = t
                    loop_tasks.append(t)
                    await asyncio.sleep(WS_CONNECT_STAGGER_SEC)

            logging.info("✅ Хаб инициализирован, публикация данных в Redis запущена.")

            await self.shutdown_event.wait()
            logging.info("🛑 Получен сигнал остановки, завершаю задачи...")
            all_tasks = (
                set(loop_tasks) | set(self.chunk_task_refs.values()) | set(self.trades_chunk_task_refs.values())
            )
            for t in all_tasks:
                t.cancel()
            await asyncio.gather(*all_tasks, return_exceptions=True)
        finally:
            logging.info("🛑 Закрываем соединения...")
            await self.exchange.close()
            for ex in self.ws_exchanges + self.trades_ws_exchanges:
                try:
                    await ex.close()
                except Exception:
                    logging.exception("⚠️ Ошибка при закрытии WS-соединения")
            for venue, client in self.agg_exchanges.items():
                try:
                    await client.close()
                except Exception:
                    logging.exception(f"⚠️ Ошибка при закрытии AGG REST-клиента {venue}")
            await self.redis.close()


def _install_quiet_exception_handler(loop: asyncio.AbstractEventLoop) -> None:
    """1:1 из ema9_cross_scanner.py — подавляет ожидаемое эхо
    'Future exception was never retrieved' от закрытых watchdog'ом
    коннекторов, не трогая остальные ошибки."""
    default_handler = loop.get_exception_handler()

    def handler(loop: asyncio.AbstractEventLoop, context: dict) -> None:
        exc = context.get("exception")
        message = context.get("message", "")
        exc_str = str(exc) if exc is not None else ""
        if "Connector is closed" in exc_str or "closing code 1006" in exc_str:
            return
        if "Future exception was never retrieved" in message and (
            "Connector is closed" in exc_str or "closing code 1006" in exc_str
        ):
            return
        if default_handler is not None:
            default_handler(loop, context)
        else:
            loop.default_exception_handler(context)

    loop.set_exception_handler(handler)


async def main():
    _install_quiet_exception_handler(asyncio.get_running_loop())
    while True:
        hub = MarketDataHub()
        try:
            await hub.run()
        except Exception:
            logging.exception("💥 Критический сбой в main. Перезапуск через 15с...")
            await asyncio.sleep(15)
            continue

        if hub.restart_requested:
            await asyncio.sleep(2)
            continue
        logging.info("🛑 Хаб остановлен по сигналу завершения.")
        break


if __name__ == "__main__":
    if UVLOOP_AVAILABLE:
        uvloop.install()
        logging.info("⚡ uvloop активен")
    else:
        logging.warning("⚠️ uvloop не установлен, используется стандартный event loop.")
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logging.info("🛑 Хаб остановлен пользователем.")
