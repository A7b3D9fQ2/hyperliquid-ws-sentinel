# hyperliquid-ws-sentinel

Lightweight, read-only **Hyperliquid DEX real-time monitor** built with Python `asyncio`, `websockets`, and REST `/info` endpoints. Requires **zero private keys**.

Built for traders, quant desks, and DeFi teams who need reliable real-time visibility without bloated frameworks:
- **Market Radar & Annualized Funding APR** ranked by 24h notional volume
- **Resilient WebSocket Stream** with exponential backoff + jitter, protocol ping/pong, and zombie-stream timeout detection
- **Optional Live Wallet Surveillance** (`clearinghouseState`, `spotClearinghouseState`, `orderUpdates`, `userEvents`)
- **Zero-Dependency Alerts** via Console, Telegram Bot API, or Discord Webhook

---

## Quick Start

```bash
git clone https://github.com/A7b3D9fQ2/hyperliquid-ws-sentinel.git
cd hyperliquid-ws-sentinel
pip install -r requirements.txt
```

### Run Live Market Radar + WebSocket Stream (Mainnet)

```bash
python run.py --coins BTC ETH SOL HYPE --top 5 --alert-pct 0.5
```

### Monitor a Specific Master Wallet (Read-Only)

```bash
python run.py --wallet 0xYOUR_PUBLIC_ADDRESS --coins BTC ETH SOL HYPE
```

### Enable Optional Telegram or Discord Alerts

```bash
export TELEGRAM_BOT_TOKEN="your_bot_token"
export TELEGRAM_CHAT_ID="your_chat_id"
# or:
export DISCORD_WEBHOOK_URL="https://discord.com/api/webhooks/..."

python run.py --coins BTC ETH SOL HYPE --alert-pct 0.5
```

---

## Architecture

| Module | Responsibility |
| :--- | :--- |
| `sentinel/rest_client.py` | Queries `/info` (`metaAndAssetCtxs`, `clearinghouseState`, `spotClearinghouseState`, `openOrders`) |
| `sentinel/ws_stream.py` | Resilient `wss://api.hyperliquid.xyz/ws` client with heartbeat, watchdog, auto-resubscribe, and % move alerts |
| `sentinel/alerts.py` | Non-blocking alert dispatcher for Console, Telegram, and Discord |
| `run.py` | Clean CLI entrypoint supporting `mainnet` and `testnet` |

---

## Need Custom Trading Monitors, Alert Bots, or Resilient Sockets?

Available for fixed-scope, fast-turnaround engineering (24-72h delivery, USDT):
- Real-time Hyperliquid / CEX / On-Chain monitoring bots (Telegram & Discord alerts)
- Fixing unstable WebSocket / TCP bots, random drops, and SSL/network errors
- Async Python backend & server deployment rescue (FastAPI, Uvicorn, VPS, Render)

**Contact:** Telegram `@A7b3D9fQ2` | GitHub `@A7b3D9fQ2`
