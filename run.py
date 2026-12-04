import argparse
import asyncio
import logging

from sentinel import AlertDispatcher, HyperliquidRestClient, HyperliquidWSStream

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%H:%M:%S",
)


def print_radar(rest: HyperliquidRestClient, top_n: int) -> None:
    print(f"\n=== HYPERLIQUID MARKET RADAR ({rest.network.upper()}) — TOP {top_n} BY 24H VOLUME ===")
    print(f"{'COIN':<8} | {'MARK PX':>12} | {'24H VOLUME (USD)':>18} | {'FUNDING 1H':>11} | {'FUNDING APR':>11}")
    print("-" * 72)
    for m in rest.get_market_radar(top_n=top_n):
        print(
            f"{m['coin']:<8} | ${m['mark_px']:>11,.2f} | ${m['volume_24h']:>17,.0f} | "
            f"{m['funding_1h_pct']:>+10.4f}% | {m['funding_apr_pct']:>+10.2f}%"
        )
    print()


def print_wallet(rest: HyperliquidRestClient, address: str) -> None:
    snap = rest.get_account_summary(address)
    print(f"=== WALLET SNAPSHOT ({snap['address']}) ===")
    print(
        f"Total Equity: ${snap['total_equity_usd']:,.2f} | "
        f"Perp: ${snap['perp_equity_usd']:,.2f} | "
        f"Spot USDC: ${snap['spot_usdc']:,.2f} | "
        f"Withdrawable: ${snap['withdrawable_usd']:,.2f} | "
        f"Open Orders: {snap['open_orders_count']}"
    )
    if snap["positions"]:
        for p in snap["positions"]:
            print(
                f"  - {p['coin']} {p['side']} size={p['size']} "
                f"entry=${p['entry_px']:,.2f} uPnL=${p['unrealized_pnl']:+,.2f} liq=${p['liq_px']:,.2f}"
            )
    else:
        print("  - No open perpetual positions.")
    print()


def main() -> None:
    parser = argparse.ArgumentParser(description="Real-time Hyperliquid REST + WebSocket Sentinel")
    parser.add_argument("--network", choices=["mainnet", "testnet"], default="mainnet")
    parser.add_argument("--coins", nargs="+", default=["BTC", "ETH", "SOL", "HYPE"])
    parser.add_argument("--wallet", type=str, default=None, help="Optional 0x master address to monitor")
    parser.add_argument("--top", type=int, default=5, help="Top N markets to show in radar")
    parser.add_argument("--alert-pct", type=float, default=1.0, help="Trigger alert on X%% price move")
    parser.add_argument("--duration", type=float, default=None, help="Optional run duration in seconds")
    args = parser.parse_args()

    rest = HyperliquidRestClient(network=args.network)
    print_radar(rest, top_n=args.top)

    if args.wallet:
        print_wallet(rest, args.wallet)

    stream = HyperliquidWSStream(
        coins=args.coins,
        network=args.network,
        wallet_address=args.wallet,
        alert_move_pct=args.alert_pct,
        alerts=AlertDispatcher(),
    )

    try:
        asyncio.run(stream.run(duration=args.duration))
    except KeyboardInterrupt:
        print("\nStopped by user.")


if __name__ == "__main__":
    main()
