import asyncio
import json
import logging
import os
import sqlite3
import time
from dataclasses import dataclass
from typing import Dict, Tuple, Optional, Set

import aiohttp
from aiogram import Bot, Dispatcher
from aiogram.filters import Command
from aiogram.types import Message
import websockets

# =========================
# STAKANSCAN configuration
# =========================
BOT_TOKEN = "9151738007:AAGhidNC7Kjbia7rA-Ev6iAHv4yG6NjZtyI"
ADMIN_IDS = [1045035429]  # Replace with your numeric Telegram user ID

DEFAULT_THRESHOLD_USD = 800_000
DB_PATH = "stakanscan.sqlite3"
HL_INFO_URL = "https://api.hyperliquid.xyz/info"
HL_WS_URL = "wss://api.hyperliquid.xyz/ws"

# Alert on a new qualifying level, or when an existing qualifying level
# grows by at least this fraction. A level is an aggregated public L2 level,
# not an individual order and not attributable to a wallet.
GROWTH_ALERT_FRACTION = 0.25
GROWTH_ALERT_MIN_USD = 250_000
DISAPPEAR_AFTER_MISSES = 3
SUBSCRIBE_DELAY_SECONDS = 0.025
PING_INTERVAL_SECONDS = 20

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger("stakanscan")


def db_connect():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS levels (
            market TEXT NOT NULL,
            side TEXT NOT NULL,
            price TEXT NOT NULL,
            notional REAL NOT NULL,
            misses INTEGER NOT NULL DEFAULT 0,
            last_alert REAL NOT NULL DEFAULT 0,
            PRIMARY KEY (market, side, price)
        )
    """)
    conn.commit()
    return conn


def get_threshold() -> float:
    with db_connect() as conn:
        row = conn.execute(
            "SELECT value FROM settings WHERE key='threshold'"
        ).fetchone()
        return float(row[0]) if row else DEFAULT_THRESHOLD_USD


def set_threshold(value: float):
    with db_connect() as conn:
        conn.execute(
            "INSERT INTO settings(key,value) VALUES('threshold',?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(value),)
        )


def is_admin(user_id: Optional[int]) -> bool:
    return user_id in ADMIN_IDS


def fmt_usd(value: float) -> str:
    return f"${value:,.0f}"


def level_key(market: str, side: str, price: str) -> Tuple[str, str, str]:
    return market, side, price


async def get_perp_markets(session: aiohttp.ClientSession) -> Set[Tuple[str, str]]:
    """
    Return (coin, dex) pairs for all public perpetual markets.
    The empty dex denotes the default Hyperliquid perp DEX.
    HIP-3 DEXes are discovered via perpDexs and queried individually.
    """
    markets: Set[Tuple[str, str]] = set()

    async def post(payload):
        async with session.post(HL_INFO_URL, json=payload, timeout=30) as resp:
            resp.raise_for_status()
            return await resp.json()

    # Default DEX
    try:
        meta = await post({"type": "meta"})
        for asset in meta.get("universe", []):
            coin = asset.get("name")
            if coin:
                markets.add((coin, ""))
    except Exception:
        log.exception("Could not load default perp metadata")

    # HIP-3 DEXes
    try:
        dexes = await post({"type": "perpDexs"})
        for dex_entry in dexes or []:
            if not isinstance(dex_entry, dict):
                continue
            dex = dex_entry.get("name") or dex_entry.get("dex")
            if not dex:
                continue
            try:
                dex_meta = await post({"type": "meta", "dex": dex})
                for asset in dex_meta.get("universe", []):
                    coin = asset.get("name")
                    if coin:
                        markets.add((coin, dex))
            except Exception:
                log.warning("Could not load markets for DEX %s", dex, exc_info=True)
    except Exception:
        log.warning("HIP-3 DEX discovery unavailable", exc_info=True)

    return markets


def market_label(coin: str, dex: str) -> str:
    return f"{dex}:{coin}" if dex else coin


async def send_alert(bot: Bot, text: str):
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(admin_id, text)
        except Exception:
            log.warning("Could not send alert to admin %s", admin_id, exc_info=True)


async def process_book(bot: Bot, coin: str, dex: str, book: dict):
    threshold = get_threshold()
    market = market_label(coin, dex)
    levels = book.get("levels") or []
    if len(levels) < 2:
        return

    # Hyperliquid l2Book: levels[0] = bids, levels[1] = asks.
    # Bids are buy-side liquidity; asks are sell-side liquidity.
    current: Dict[Tuple[str, str, str], float] = {}
    for side_name, raw_levels in (("BUY", levels[0]), ("SELL", levels[1])):
        for item in raw_levels or []:
            try:
                price = str(item["px"])
                size = float(item["sz"])
                notional = float(price) * size
                if notional >= threshold:
                    current[level_key(market, side_name, price)] = notional
            except (KeyError, TypeError, ValueError):
                continue

    now = time.time()
    alerts = []
    with db_connect() as conn:
        existing_rows = conn.execute(
            "SELECT market,side,price,notional,misses,last_alert FROM levels WHERE market=?",
            (market,)
        ).fetchall()
        existing = {
            (row[0], row[1], row[2]): {
                "notional": float(row[3]),
                "misses": int(row[4]),
                "last_alert": float(row[5])
            }
            for row in existing_rows
        }

        for key, amount in current.items():
            old = existing.get(key)
            side = key[1]
            price = key[2]
            should_alert = False
            event = "ОБНАРУЖЕН КРУПНЫЙ УРОВЕНЬ"
            if old is None:
                should_alert = True
            else:
                growth = amount - old["notional"]
                if growth >= max(GROWTH_ALERT_MIN_USD, old["notional"] * GROWTH_ALERT_FRACTION):
                    should_alert = True
                    event = "КРУПНЫЙ УРОВЕНЬ ВЫРОС"

            last_alert = old["last_alert"] if old else 0
            # Per price-level cooldown prevents repeated alerts on every snapshot.
            if should_alert and now - last_alert >= 60:
                emoji = "🟢" if side == "BUY" else "🔴"
                alerts.append(
                    f"🐳 <b>STAKANSCAN</b>\n"
                    f"{emoji} <b>{event} · {side}</b>\n"
                    f"Рынок: <b>{market}</b>\n"
                    f"Объём уровня: <b>{fmt_usd(amount)}</b>\n"
                    f"Цена: <b>{price}</b>\n"
                    f"Статус: агрегированная ликвидность в публичном стакане"
                )
                last_alert = now

            conn.execute(
                "INSERT INTO levels(market,side,price,notional,misses,last_alert) "
                "VALUES(?,?,?,?,0,?) "
                "ON CONFLICT(market,side,price) DO UPDATE SET "
                "notional=excluded.notional, misses=0, last_alert=excluded.last_alert",
                (market, side, price, amount, last_alert)
            )

        # Mark missing tracked levels. Do not claim execution/cancellation.
        for key, old in existing.items():
            if key not in current:
                misses = old["misses"] + 1
                if misses >= DISAPPEAR_AFTER_MISSES:
                    conn.execute(
                        "DELETE FROM levels WHERE market=? AND side=? AND price=?",
                        key
                    )
                    side = key[1]
                    emoji = "🟢" if side == "BUY" else "🔴"
                    alerts.append(
                        f"🐳 <b>STAKANSCAN</b>\n"
                        f"{emoji} <b>КРУПНЫЙ УРОВЕНЬ БОЛЬШЕ НЕ ВИДЕН</b>\n"
                        f"Рынок: <b>{key[0]}</b>\n"
                        f"Сторона: <b>{side}</b>\n"
                        f"Цена: <b>{key[2]}</b>\n"
                        f"Последний объём: <b>{fmt_usd(old['notional'])}</b>\n"
                        f"Важно: по публичному стакану нельзя определить, "
                        f"был ли уровень исполнен или снят."
                    )
                else:
                    conn.execute(
                        "UPDATE levels SET misses=? WHERE market=? AND side=? AND price=?",
                        (misses, *key)
                    )
        conn.commit()

    for alert in alerts:
        await send_alert(bot, alert)


async def websocket_worker(bot: Bot):
    backoff = 3
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                markets = await get_perp_markets(session)
                if not markets:
                    raise RuntimeError("No perpetual markets found")
                log.info("Loaded %d perp markets", len(markets))

                async with websockets.connect(
                    HL_WS_URL,
                    ping_interval=PING_INTERVAL_SECONDS,
                    ping_timeout=PING_INTERVAL_SECONDS,
                    close_timeout=10,
                    max_size=2**22
                ) as ws:
                    # Subscribe to all discovered perp markets, including HIP-3 where available.
                    for coin, dex in sorted(markets):
                        sub = {"method": "subscribe", "subscription": {"type": "l2Book", "coin": coin}}
                        if dex:
                            sub["subscription"]["dex"] = dex
                        await ws.send(json.dumps(sub))
                        await asyncio.sleep(SUBSCRIBE_DELAY_SECONDS)

                    log.info("Subscribed to order books")
                    backoff = 3
                    async for raw in ws:
                        try:
                            message = json.loads(raw)
                            if message.get("channel") != "l2Book":
                                continue
                            data = message.get("data") or {}
                            coin = data.get("coin")
                            book = data.get("levels")
                            if not coin or not book:
                                continue
                            # HIP-3 messages may include dex; default to empty string.
                            dex = data.get("dex") or ""
                            await process_book(bot, coin, dex, {"levels": book})
                        except Exception:
                            log.exception("Error processing websocket message")
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("WebSocket disconnected; reconnecting in %s sec", backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)


async def start_command(message: Message):
    threshold = get_threshold()
    await message.answer(
        "🐳 <b>STAKANSCAN запущен</b>\n"
        f"Порог уведомлений: <b>{fmt_usd(threshold)}</b>\n\n"
        "Бот отслеживает агрегированные уровни BUY/SELL в публичном стакане "
        "Hyperliquid. Владелец отдельной заявки не определяется.",
        parse_mode="HTML"
    )


async def help_command(message: Message):
    text = (
        "<b>STAKANSCAN — команды</b>\n"
        "/start — статус бота\n"
        "/help — помощь\n"
        "/threshold — текущий порог\n"
        "/setthreshold 800000 — изменить порог (только администратор)\n"
        "/markets — количество рынков после запуска (информация в логах)\n\n"
        "BUY = заявки на покупку в стакане; SELL = заявки на продажу. "
        "Объём уровня считается как цена × суммарный размер."
    )
    await message.answer(text, parse_mode="HTML")


async def threshold_command(message: Message):
    await message.answer(f"Текущий порог: <b>{fmt_usd(get_threshold())}</b>", parse_mode="HTML")


async def setthreshold_command(message: Message):
    if not is_admin(message.from_user.id if message.from_user else None):
        await message.answer("Команда доступна только администратору.")
        return
    parts = (message.text or "").split()
    if len(parts) != 2:
        await message.answer("Использование: /setthreshold 800000")
        return
    try:
        value = float(parts[1].replace(",", "").replace("_", ""))
        if value < 10_000:
            raise ValueError
        set_threshold(value)
        await message.answer(f"Порог обновлён: <b>{fmt_usd(value)}</b>", parse_mode="HTML")
    except ValueError:
        await message.answer("Укажи корректную сумму не меньше 10000. Например: /setthreshold 800000")


async def main():
    if BOT_TOKEN == "PASTE_TELEGRAM_BOT_TOKEN_HERE":
        raise RuntimeError("Вставь токен BotFather в BOT_TOKEN в main.py")
    if not ADMIN_IDS or ADMIN_IDS == [123456789]:
        log.warning("Проверь ADMIN_IDS: замени 123456789 на свой Telegram user ID")

    bot = Bot(BOT_TOKEN)
    dp = Dispatcher()
    dp.message.register(start_command, Command("start"))
    dp.message.register(help_command, Command("help"))
    dp.message.register(threshold_command, Command("threshold"))
    dp.message.register(setthreshold_command, Command("setthreshold"))

    scanner_task = asyncio.create_task(websocket_worker(bot))
    try:
        await dp.start_polling(bot)
    finally:
        scanner_task.cancel()
        try:
            await scanner_task
        except asyncio.CancelledError:
            pass
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
