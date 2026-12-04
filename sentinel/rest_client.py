from typing import Any, Dict, List

import requests

REST_ENDPOINTS = {
    "mainnet": "https://api.hyperliquid.xyz/info",
    "testnet": "https://api.hyperliquid-testnet.xyz/info",
}


class HyperliquidRestClient:
    """Read-only REST client for Hyperliquid /info endpoints (no private key required)."""

    def __init__(self, network: str = "mainnet", timeout: float = 15.0) -> None:
        if network not in REST_ENDPOINTS:
            raise ValueError("network must be 'mainnet' or 'testnet'")
        self.network = network
        self.url = REST_ENDPOINTS[network]
        self.timeout = timeout
        self._session = requests.Session()
        self._session.headers.update({"Content-Type": "application/json"})

    def _post(self, payload: Dict[str, Any]) -> Any:
        resp = self._session.post(self.url, json=payload, timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def get_market_radar(self, top_n: int = 8) -> List[Dict[str, Any]]:
        """Fetches perpetual markets ranked by 24h notional volume with annualized funding."""
        data = self._post({"type": "metaAndAssetCtxs"})
        universe = data[0].get("universe", [])
        ctxs = data[1]

        markets: List[Dict[str, Any]] = []
        for meta, ctx in zip(universe, ctxs):
            funding_1h = float(ctx.get("funding") or 0.0)
            markets.append(
                {
                    "coin": meta.get("name", "?"),
                    "mark_px": float(ctx.get("markPx") or 0.0),
                    "oracle_px": float(ctx.get("oraclePx") or 0.0),
                    "volume_24h": float(ctx.get("dayNtlVlm") or 0.0),
                    "open_interest": float(ctx.get("openInterest") or 0.0),
                    "funding_1h_pct": funding_1h * 100.0,
                    "funding_apr_pct": funding_1h * 24.0 * 365.0 * 100.0,
                }
            )

        markets.sort(key=lambda item: item["volume_24h"], reverse=True)
        return markets[:top_n]

    def get_account_summary(self, master_address: str) -> Dict[str, Any]:
        """Reads real on-chain perp equity, spot USDC, open orders, and active positions."""
        addr = master_address.strip()
        perp = self._post({"type": "clearinghouseState", "user": addr})
        spot = self._post({"type": "spotClearinghouseState", "user": addr})
        orders = self._post({"type": "openOrders", "user": addr})

        margin = perp.get("marginSummary", {})
        perp_equity = float(margin.get("accountValue") or 0.0)
        margin_used = float(margin.get("totalMarginUsed") or 0.0)
        withdrawable = float(perp.get("withdrawable") or 0.0)

        spot_usdc = 0.0
        for bal in spot.get("balances", []):
            if bal.get("coin") == "USDC":
                spot_usdc = float(bal.get("total") or 0.0)
                break

        positions = []
        for entry in perp.get("assetPositions", []):
            pos = entry.get("position", {})
            size = float(pos.get("szi") or 0.0)
            if size == 0.0:
                continue
            positions.append(
                {
                    "coin": pos.get("coin"),
                    "side": "LONG" if size > 0 else "SHORT",
                    "size": abs(size),
                    "entry_px": float(pos.get("entryPx") or 0.0),
                    "unrealized_pnl": float(pos.get("unrealizedPnl") or 0.0),
                    "liq_px": float(pos.get("liquidationPx") or 0.0),
                }
            )

        return {
            "address": addr,
            "network": self.network,
            "total_equity_usd": round(perp_equity + spot_usdc, 4),
            "perp_equity_usd": round(perp_equity, 4),
            "spot_usdc": round(spot_usdc, 4),
            "withdrawable_usd": round(withdrawable, 4),
            "margin_used_usd": round(margin_used, 4),
            "open_orders_count": len(orders) if isinstance(orders, list) else 0,
            "positions": positions,
        }
