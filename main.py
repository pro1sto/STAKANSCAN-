import asyncio
import html
import json
import logging
import os
import sqlite3
import time
from datetime import datetime, timezone

import aiohttp
import websockets
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.types import Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton

# =========================
# CONFIGURATION
# =========================
BOT_TOKEN = "9151738007:AAGhidNC7Kjbia7rA-Ev6iAHv4yG6NjZtyI"
ADMIN_IDS = [1045035429]  # Replace with your numeric Telegram user ID
DB_PATH = "stakanscan.sqlite3"

DEFAULT_THRESHOLD_USD = 800_000
DEFAULT_GROWTH_PERCENT = 30
DEFAULT_SUMMARY_MINUTES = 5
ALERT_COOLDOWN_SECONDS = 1800
MIN_LEVEL_PERSISTENCE_SECONDS = 2
MAX_SUBSCRIPTIONS_PER_CONNECTION = 250
WS_URL = "wss://api.hyperliquid.xyz/ws"
INFO_URL = "https://api.hyperliquid.xyz/info"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger("STAKANSCAN")


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("""CREATE TABLE IF NOT EXISTS settings
            (key TEXT PRIMARY KEY, value TEXT NOT NULL)""")
        self.db.execute("""CREATE TABLE IF NOT EXISTS alerts
            (id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, coin TEXT,
             side TEXT, price REAL, notional REAL, event TEXT)""")
        self.db.commit()
        self.defaults = {
            "threshold": str(DEFAULT_THRESHOLD_USD),
            "growth": str(DEFAULT_GROWTH_PERCENT),
            "summary_minutes": str(DEFAULT_SUMMARY_MINUTES),
            "enabled": "1",
        }
        for k, v in self.defaults.items():
            self.db.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (k, v))
        self.db.commit()

    def get(self, key):
        row = self.db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return row[0] if row else self.defaults.get(key)

    def set(self, key, value):
        self.db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)", (key, str(value)))
        self.db.commit()

    def log_alert(self, coin, side, price, notional, event):
        self.db.execute(
            "INSERT INTO alerts(ts,coin,side,price,notional,event) VALUES(?,?,?,?,?,?)",
            (int(time.time()), coin, side, price, notional, event)
        )
        self.db.commit()

    def recent(self, limit=15):
        return self.db.execute(
            "SELECT ts,coin,side,price,notional,event FROM alerts ORDER BY id DESC LIMIT ?",
            (limit,)
        ).fetchall()


class StakanScanner:
    def __init__(self, bot, store):
        self.bot = bot
        self.store = store
        self.admins = set(ADMIN_IDS)
        self.levels = {}          # (coin, side, price) -> current notional
        self.first_seen = {}      # key -> timestamp
        self.last_alert = {}      # key -> timestamp
        self.summary_task = None
        self.market_tasks = []
        self.running = False
        self.market_count = 0

    def enabled(self):
        return self.store.get("enabled") == "1"

    def threshold(self):
        return float(self.store.get("threshold"))

    def growth_pct(self):
        return float(self.store.get("growth"))

    def summary_minutes(self):
        return max(1, int(float(self.store.get("summary_minutes"))))

    def is_admin(self, user_id):
        return user_id in self.admins

    async def notify_admins(self, text):
        for uid in self.admins:
            try:
                await self.bot.send_message(uid, text)
            except Exception as exc:
                log.warning("Cannot message admin %s: %s", uid, exc)

    async def fetch_markets(self):
        """Load HIP-3 perp DEXs and their assets, plus the default perp universe."""
        timeout = aiohttp.ClientTimeout(total=25)
        markets = set()
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async def post(payload):
                async with session.post(INFO_URL, json=payload) as resp:
                    resp.raise_for_status()
                    return await resp.json()

            # Default Hyperliquid perpetual universe
            try:
                meta = await post({"type": "meta"})
                for item in meta.get("universe", []):
                    if item.get("name"):
                        markets.add(item["name"])
            except Exception as exc:
                log.warning("Default perp metadata failed: %s", exc)

            # HIP-3 deployed perp DEXs
            try:
                dexes = await post({"type": "perpDexs"})
                for dex_item in dexes:
                    if not isinstance(dex_item, dict):
                        continue
                    dex = dex_item.get("name")
                    if not dex:
                        continue
                    try:
                        dex_meta = await post({"type": "meta", "dex": dex})
                        for item in dex_meta.get("universe", []):
                            name = item.get("name")
                            if name:
                                markets.add(f"{dex}:{name}")
                    except Exception as exc:
                        log.warning("HIP-3 metadata failed for %s: %s", dex, exc)
            except Exception as exc:
                log.warning("HIP-3 DEX discovery failed: %s", exc)

        return sorted(markets)

    async def handle_book(self, coin, data):
        if not self.enabled():
            return
        levels = data.get("levels")
        if not isinstance(levels, list) or len(levels) < 2:
            return

        now = time.time()
        current_keys = set()
        threshold = self.threshold()
        for side_index, side_name in ((0, "BUY"), (1, "SELL")):
            side_levels = levels[side_index] or []
            for level in side_levels:
                try:
                    price = float(level["px"])
                    size = float(level["sz"])
                    notional = price * size
                except (KeyError, TypeError, ValueError):
                    continue
                if notional < threshold:
                    continue

                # Rounded price helps keep keys stable across JSON formatting.
                key = (coin, side_name, round(price, 10))
                current_keys.add(key)
                old_value = self.levels.get(key)
                self.levels[key] = notional
                self.first_seen.setdefault(key, now)

                if now - self.first_seen[key] < MIN_LEVEL_PERSISTENCE_SECONDS:
                    continue

                last = self.last_alert.get(key, 0)
                if old_value is None and now - last >= ALERT_COOLDOWN_SECONDS:
                    await self.send_level_alert(coin, side_name, price, notional, "NEW")
                    self.last_alert[key] = now
                elif old_value is not None and old_value > 0:
                    growth = (notional - old_value) / old_value * 100
                    if growth >= self.growth_pct() and now - last >= ALERT_COOLDOWN_SECONDS:
                        await self.send_level_alert(coin, side_name, price, notional, "GROWTH", old_value)
                        self.last_alert[key] = now

        # Do not send per-level disappearance messages; silently update cache.
        for key in list(self.levels):
            if key[0] == coin and key not in current_keys:
                self.levels.pop(key, None)
                self.first_seen.pop(key, None)

    async def send_level_alert(self, coin, side, price, amount, event, previous=None):
        icon = "🟢" if side == "BUY" else "🔴"
        if event == "NEW":
            title = "НОВЫЙ КРУПНЫЙ УРОВЕНЬ"
            detail = "Уровень впервые обнаружен в стакане."
        else:
            title = "СУЩЕСТВЕННЫЙ РОСТ УРОВНЯ"
            detail = f"Было: <b>${previous:,.0f}</b> → стало: <b>${amount:,.0f}</b>"
        text = (
            f"🐳 <b>STAKANSCAN</b>\n\n"
            f"{icon} <b>{title} · {side}</b>\n\n"
            f"Рынок: <b>{html.escape(coin)}</b>\n"
            f"Цена: <b>{price:,.8g}</b>\n"
            f"Объём уровня: <b>${amount:,.0f}</b>\n"
            f"{detail}\n\n"
            f"<i>Это агрегированный уровень публичного стакана, не отдельная заявка конкретного владельца.</i>"
        )
        self.store.log_alert(coin, side, price, amount, event)
        await self.notify_admins(text)

    async def summary_loop(self):
        while True:
            await asyncio.sleep(self.summary_minutes() * 60)
            if not self.enabled():
                continue
            rows = sorted(
                [(k, v) for k, v in self.levels.items() if v >= self.threshold()],
                key=lambda item: item[1],
                reverse=True
            )[:12]
            if not rows:
                continue
            lines = []
            for (coin, side, price), amount in rows:
                icon = "🟢" if side == "BUY" else "🔴"
                lines.append(f"{icon} <b>{html.escape(coin)}</b> · {side} · ${amount:,.0f} · {price:,.8g}")
            text = (
                f"🐳 <b>STAKANSCAN · СВОДКА СТАКАНА</b>\n"
                f"Порог: <b>${self.threshold():,.0f}</b>\n\n" + "\n".join(lines)
            )
            await self.notify_admins(text)

    async def market_worker(self, markets):
        while True:
            try:
                async with websockets.connect(
                    WS_URL, ping_interval=20, ping_timeout=20,
                    close_timeout=5, max_size=2**22
                ) as ws:
                    for coin in markets:
                        await ws.send(json.dumps({
                            "method": "subscribe",
                            "subscription": {"type": "l2Book", "coin": coin}
                        }))
                        await asyncio.sleep(0.015)
                    log.info("Subscribed to %d markets on a websocket", len(markets))
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                            if msg.get("channel") != "l2Book":
                                continue
                            data = msg.get("data", {})
                            coin = data.get("coin")
                            if coin:
                                await self.handle_book(coin, data)
                        except Exception:
                            log.exception("Book message processing error")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("WebSocket reconnect: %s", exc)
                await asyncio.sleep(5)

    async def start(self):
        if self.running:
            return
        self.running = True
        markets = await self.fetch_markets()
        self.market_count = len(markets)
        if not markets:
            self.running = False
            await self.notify_admins("⚠️ STAKANSCAN: не удалось получить список рынков Hyperliquid.")
            return

        # Chunk subscriptions to avoid one connection carrying an excessive number.
        chunks = [
            markets[i:i + MAX_SUBSCRIPTIONS_PER_CONNECTION]
            for i in range(0, len(markets), MAX_SUBSCRIPTIONS_PER_CONNECTION)
        ]
        self.market_tasks = [
            asyncio.create_task(self.market_worker(chunk)) for chunk in chunks
        ]
        self.summary_task = asyncio.create_task(self.summary_loop())
        await self.notify_admins(
            f"🟢 <b>STAKANSCAN запущен</b>\n"
            f"Рынков в подписке: <b>{len(markets)}</b>\n"
            f"Порог: <b>${self.threshold():,.0f}</b>\n"
            f"Рост для сигнала: <b>{self.growth_pct():.0f}%</b>"
        )

    async def stop(self):
        self.running = False
        for task in self.market_tasks:
            task.cancel()
        if self.summary_task:
            self.summary_task.cancel()
        await asyncio.gather(*self.market_tasks, return_exceptions=True)
        if self.summary_task:
            await asyncio.gather(self.summary_task, return_exceptions=True)
        self.market_tasks = []
        self.summary_task = None

    def keyboard(self):
        return InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="📊 Статус", callback_data="status"),
             InlineKeyboardButton(text="💧 Текущий стакан", callback_data="book")],
            [InlineKeyboardButton(text="⚙️ Порог", callback_data="threshold"),
             InlineKeyboardButton(text="📈 Фильтр роста", callback_data="growth")],
            [InlineKeyboardButton(text="🕒 Интервал сводки", callback_data="summary")],
            [InlineKeyboardButton(text="🔔 Уведомления: ВКЛ/ВЫКЛ", callback_data="toggle")],
            [InlineKeyboardButton(text="📜 История", callback_data="history"),
             InlineKeyboardButton(text="🔄 Перезапуск мониторинга", callback_data="restart")],
        ])

    def panel_text(self):
        status = "🟢 ВКЛЮЧЁН" if self.enabled() else "⏸ ПАУЗА"
        return (
            "🐳 <b>STAKANSCAN · ПАНЕЛЬ УПРАВЛЕНИЯ</b>\n\n"
            f"Мониторинг: <b>{status}</b>\n"
            f"Рынков в подписке: <b>{self.market_count}</b>\n"
            f"Минимальный уровень: <b>${self.threshold():,.0f}</b>\n"
            f"Сигнал роста: <b>+{self.growth_pct():.0f}%</b>\n"
            f"Сводка: <b>каждые {self.summary_minutes()} мин.</b>\n\n"
            "Исчезновение уровней не отправляется отдельными сообщениями."
        )


async def main():
    if BOT_TOKEN == "PASTE_BOT_TOKEN_HERE":
        raise RuntimeError("Укажи BOT_TOKEN в начале main.py")
    if not ADMIN_IDS or ADMIN_IDS == [123456789]:
        log.warning("Не забудь заменить ADMIN_IDS на свой Telegram ID")

    bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher()
    store = Store(DB_PATH)
    scanner = StakanScanner(bot, store)

    @dp.message(Command("start", "admin"))
    async def admin_start(message: Message):
        if not scanner.is_admin(message.from_user.id):
            return
        await message.answer(scanner.panel_text(), reply_markup=scanner.keyboard())

    @dp.message(Command("setthreshold"))
    async def set_threshold(message: Message):
        if not scanner.is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 2:
            await message.answer("Формат: /setthreshold 800000")
            return
        try:
            value = float(parts[1])
            if value < 10000:
                raise ValueError
            store.set("threshold", value)
            await message.answer(f"✅ Новый порог: <b>${value:,.0f}</b>")
        except ValueError:
            await message.answer("Укажи сумму числом не меньше 10000.")

    @dp.message(Command("setgrowth"))
    async def set_growth(message: Message):
        if not scanner.is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 2:
            await message.answer("Формат: /setgrowth 30")
            return
        try:
            value = float(parts[1])
            if not 5 <= value <= 500:
                raise ValueError
            store.set("growth", value)
            await message.answer(f"✅ Фильтр роста: <b>+{value:.0f}%</b>")
        except ValueError:
            await message.answer("Процент должен быть от 5 до 500.")

    @dp.message(Command("setsummary"))
    async def set_summary(message: Message):
        if not scanner.is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 2:
            await message.answer("Формат: /setsummary 5")
            return
        try:
            value = int(parts[1])
            if not 1 <= value <= 60:
                raise ValueError
            store.set("summary_minutes", value)
            await message.answer(f"✅ Сводка каждые {value} мин. Изменение вступит в силу в следующем цикле.")
        except ValueError:
            await message.answer("Интервал должен быть от 1 до 60 минут.")

    @dp.callback_query(F.data)
    async def callbacks(call: CallbackQuery):
        if not scanner.is_admin(call.from_user.id):
            await call.answer("Нет доступа", show_alert=True)
            return
        data = call.data
        if data == "status":
            await call.message.edit_text(scanner.panel_text(), reply_markup=scanner.keyboard())
        elif data == "book":
            rows = sorted(
                [(k, v) for k, v in scanner.levels.items()],
                key=lambda item: item[1], reverse=True
            )[:15]
            if not rows:
                text = "Пока нет видимых уровней выше установленного порога."
            else:
                lines = []
                for (coin, side, price), amount in rows:
                    icon = "🟢" if side == "BUY" else "🔴"
                    lines.append(f"{icon} {html.escape(coin)} · {side} · ${amount:,.0f} · {price:,.8g}")
                text = "💧 <b>КРУПНЫЕ УРОВНИ СЕЙЧАС</b>\n\n" + "\n".join(lines)
            await call.message.answer(text)
        elif data == "threshold":
            await call.message.answer(
                f"Текущий порог: <b>${scanner.threshold():,.0f}</b>\n"
                "Изменить: <code>/setthreshold 800000</code>"
            )
        elif data == "growth":
            await call.message.answer(
                f"Текущий фильтр: <b>+{scanner.growth_pct():.0f}%</b>\n"
                "Изменить: <code>/setgrowth 30</code>"
            )
        elif data == "summary":
            await call.message.answer(
                f"Сейчас: <b>{scanner.summary_minutes()} мин.</b>\n"
                "Изменить: <code>/setsummary 5</code>"
            )
        elif data == "toggle":
            store.set("enabled", "0" if scanner.enabled() else "1")
            await call.message.edit_text(scanner.panel_text(), reply_markup=scanner.keyboard())
        elif data == "history":
            rows = store.recent(15)
            if not rows:
                await call.message.answer("История пока пустая.")
            else:
                lines = []
                for ts, coin, side, price, amount, event in rows:
                    stamp = datetime.fromtimestamp(ts, timezone.utc).strftime("%d.%m %H:%M UTC")
                    lines.append(f"{stamp} · {coin} · {side} · ${amount:,.0f} · {event}")
                await call.message.answer("📜 <b>ПОСЛЕДНИЕ СИГНАЛЫ</b>\n\n" + "\n".join(lines))
        elif data == "restart":
            await call.answer("Перезапускаю мониторинг…")
            await scanner.stop()
            await scanner.start()
            return
        await call.answer()

    try:
        await scanner.start()
        await dp.start_polling(bot)
    finally:
        await scanner.stop()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
