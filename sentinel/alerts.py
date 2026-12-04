import logging
import os
from typing import Optional

import requests

logger = logging.getLogger("sentinel.alerts")


class AlertDispatcher:
    """
    Dispatches real-time alerts to console and optionally Telegram / Discord
    using environment variables (zero extra dependencies).
    """

    def __init__(
        self,
        telegram_token: Optional[str] = None,
        telegram_chat_id: Optional[str] = None,
        discord_webhook: Optional[str] = None,
    ) -> None:
        self.telegram_token = telegram_token or os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        self.telegram_chat_id = telegram_chat_id or os.getenv("TELEGRAM_CHAT_ID", "").strip()
        self.discord_webhook = discord_webhook or os.getenv("DISCORD_WEBHOOK_URL", "").strip()
        self._session = requests.Session()

    def send(self, title: str, message: str) -> None:
        full_text = f"[{title}] {message}"
        logger.warning("ALERT %s", full_text)

        if self.telegram_token and self.telegram_chat_id:
            self._send_telegram(full_text)

        if self.discord_webhook:
            self._send_discord(full_text)

    def _send_telegram(self, text: str) -> None:
        url = f"https://api.telegram.org/bot{self.telegram_token}/sendMessage"
        try:
            self._session.post(
                url,
                json={"chat_id": self.telegram_chat_id, "text": text},
                timeout=5,
            )
        except Exception as exc:
            logger.error("Telegram alert failed: %s", exc)

    def _send_discord(self, text: str) -> None:
        try:
            self._session.post(
                self.discord_webhook,
                json={"content": text},
                timeout=5,
            )
        except Exception as exc:
            logger.error("Discord alert failed: %s", exc)
