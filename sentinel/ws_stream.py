import asyncio
import contextlib
import json
import logging
import random
import ssl
import time
from typing import Dict, List, Optional

from websockets.asyncio.client import ClientConnection, connect as ws_connect
from websockets.exceptions import ConnectionClosed, WebSocketException

from .alerts import AlertDispatcher

logger = logging.getLogger("sentinel.ws")

WS_ENDPOINTS = {
    "mainnet": "wss://api.hyperliquid.xyz/ws",
    "testnet": "wss://api.hyperliquid-testnet.xyz/ws",
}


class HyperliquidWSStream:
    """
    Resilient WebSocket sentinel for Hyperliquid:
    - Auto-reconnect with exponential backoff + jitter
    - Protocol + application heartbeat ({"method": "ping"})
    - Zombie-stream recv_timeout watchdog
    - Live throttled price tape + configurable % move alerts
    - Optional real-time wallet tracking (orderUpdates, userEvents, webData2)
    """

    def __init__(
        self,
        coins: List[str],
        network: str = "mainnet",
        wallet_address: Optional[str] = None,
        alert_move_pct: float = 1.0,
        print_interval: float = 2.0,
        recv_timeout: float = 30.0,
        alerts: Optional[AlertDispatcher] = None,
    ) -> None:
        if network not in WS_ENDPOINTS:
            raise ValueError("network must be 'mainnet' or 'testnet'")
        self.coins = [c.upper() for c in coins]
        self.network = network
        self.ws_url = WS_ENDPOINTS[network]
        self.wallet_address = wallet_address.strip() if wallet_address else None
        self.alert_move_pct = alert_move_pct
        self.print_interval = print_interval
        self.recv_timeout = recv_timeout
        self.alerts = alerts or AlertDispatcher()

        self._stop_event = asyncio.Event()
        self._baseline: Dict[str, float] = {}
        self._last_alert_anchor: Dict[str, float] = {}
        self._last_print_ts: float = 0.0
        self._attempt: int = 0
        self._ws: Optional[ClientConnection] = None

    def _next_backoff(self) -> float:
        raw = min(30.0, 1.0 * (2.0 ** self._attempt))
        jitter = raw * 0.25 * random.uniform(-1.0, 1.0)
        self._attempt += 1
        return max(0.5, round(raw + jitter, 2))

    async def _subscribe(self, ws: ClientConnection) -> None:
        subs = [{"type": "allMids"}]
        if self.wallet_address:
            subs.extend(
                [
                    {"type": "webData2", "user": self.wallet_address},
                    {"type": "orderUpdates", "user": self.wallet_address},
                    {"type": "userEvents", "user": self.wallet_address},
                ]
            )
        for sub in subs:
            await ws.send(json.dumps({"method": "subscribe", "subscription": sub}))
        logger.info("Subscribed to %d Hyperliquid channel(s)", len(subs))

    async def _heartbeat(self, ws: ClientConnection) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(20.0)
            await ws.send(json.dumps({"method": "ping"}))

    def _handle_mids(self, mids: Dict[str, str]) -> None:
        now = time.monotonic()
        parts: List[str] = []

        for coin in self.coins:
            raw_px = mids.get(coin)
            if raw_px is None:
                continue
            px = float(raw_px)

            if coin not in self._baseline:
                self._baseline[coin] = px
                self._last_alert_anchor[coin] = px

            anchor = self._last_alert_anchor[coin]
            delta_pct = ((px - anchor) / anchor) * 100.0 if anchor else 0.0

            if abs(delta_pct) >= self.alert_move_pct:
                direction = "UP" if delta_pct > 0 else "DOWN"
                self.alerts.send(
                    f"PRICE MOVE {coin}",
                    f"{direction} {delta_pct:+.2f}% -> ${px:,.4f} (from ${anchor:,.4f})",
                )
                self._last_alert_anchor[coin] = px

            session_pct = ((px - self._baseline[coin]) / self._baseline[coin]) * 100.0
            parts.append(f"{coin}: ${px:,.2f} ({session_pct:+.2f}%)")

        if parts and (now - self._last_print_ts) >= self.print_interval:
            self._last_print_ts = now
            logger.info("[LIVE] %s", " | ".join(parts))

    def _handle_message(self, msg: Dict) -> None:
        channel = msg.get("channel")
        data = msg.get("data", {})

        if channel in ("pong", "subscriptionResponse"):
            return

        if channel == "allMids":
            self._handle_mids(data.get("mids", {}))
        elif channel == "orderUpdates":
            self.alerts.send("ORDER UPDATE", json.dumps(data))
        elif channel == "userEvents":
            self.alerts.send("USER EVENT", json.dumps(data))
        elif channel == "webData2":
            ch = data.get("clearinghouseState", {})
            ms = ch.get("marginSummary", {})
            eq = float(ms.get("accountValue") or 0.0)
            wd = float(ch.get("withdrawable") or 0.0)
            logger.info("[WALLET] Equity: $%.2f | Withdrawable: $%.2f", eq, wd)

    async def _reader(self, ws: ClientConnection) -> None:
        while not self._stop_event.is_set():
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=self.recv_timeout)
            except asyncio.TimeoutError as exc:
                raise asyncio.TimeoutError(
                    f"No frame received in {self.recv_timeout}s (zombie socket)"
                ) from exc

            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            self._handle_message(msg)

    async def run(self, duration: Optional[float] = None) -> None:
        self._stop_event.clear()
        stopper_task = None
        if duration is not None and duration > 0:
            async def _auto_stop() -> None:
                await asyncio.sleep(duration)
                logger.info("Duration limit (%.1fs) reached -> stopping cleanly.", duration)
                await self.stop()

            stopper_task = asyncio.create_task(_auto_stop())

        try:
            while not self._stop_event.is_set():
                connected_at: Optional[float] = None
                try:
                    logger.info("Connecting to %s (%s)...", self.ws_url, self.network)
                    async with ws_connect(
                        self.ws_url,
                        open_timeout=10.0,
                        ping_interval=15.0,
                        ping_timeout=10.0,
                        close_timeout=5.0,
                    ) as ws:
                        self._ws = ws
                        connected_at = time.monotonic()
                        logger.info("Connected to Hyperliquid WebSocket.")
                        await self._subscribe(ws)

                        reader_task = asyncio.create_task(self._reader(ws))
                        hb_task = asyncio.create_task(self._heartbeat(ws))
                        stop_task = asyncio.create_task(self._stop_event.wait())

                        done, pending = await asyncio.wait(
                            {reader_task, hb_task, stop_task},
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        for task in pending:
                            task.cancel()
                        await asyncio.gather(*pending, return_exceptions=True)

                        for task in done:
                            if task is not stop_task and not task.cancelled():
                                exc = task.exception()
                                if exc is not None:
                                    raise exc

                except asyncio.CancelledError:
                    raise
                except (ConnectionClosed, WebSocketException, OSError, ssl.SSLError, asyncio.TimeoutError) as exc:
                    logger.warning("Disconnected (%s: %s)", type(exc).__name__, exc)
                finally:
                    self._ws = None

                if self._stop_event.is_set():
                    break

                if connected_at and (time.monotonic() - connected_at) >= 10.0:
                    self._attempt = 0

                delay = self._next_backoff()
                logger.info("Reconnecting in %.2fs (attempt #%d)...", delay, self._attempt)
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
        finally:
            if stopper_task is not None:
                stopper_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await stopper_task

    async def stop(self) -> None:
        self._stop_event.set()
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()
