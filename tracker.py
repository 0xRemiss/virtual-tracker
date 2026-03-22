#!/usr/bin/env python3
"""
Virtuals.io Price Movement Tracker

Polls Virtuals Protocol API periodically, stores snapshots in SQLite,
and uses Claude to analyze significant price movements.

Usage:
    python tracker.py              # Run continuous tracker
    python tracker.py --report     # One-shot analysis report
    python tracker.py --top 20     # Show current top movers (24h)
    python tracker.py --movers 1   # Show movers vs N hours ago
"""

import asyncio
import aiohttp
import sqlite3
import os
import time
import argparse
from datetime import datetime, timezone
from pathlib import Path

import anthropic

# ── Config ────────────────────────────────────────────────────────────────────
API_BASE        = "https://api.virtuals.io/api/virtuals"
TG_API          = "https://api.telegram.org/bot{token}/sendMessage"
DB_PATH         = Path(__file__).parent / "virtuals.db"
POLL_INTERVAL   = 300          # seconds between fetches (5 min)
CLAUDE_EVERY    = 3            # run Claude analysis every N polls
ALERT_THRESHOLD = 8.0          # % change to flag as significant (hourly)
MAX_PAGES       = 8            # fetch top ~400 agents by mcap
PAGE_SIZE       = 50

CLAUDE_MODEL    = "claude-opus-4-6"

# Telegram — set via env vars or hardcode here
TG_TOKEN   = os.getenv("TG_TOKEN", "")
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "")


# ── Database ──────────────────────────────────────────────────────────────────
def init_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS snapshots (
            ts          INTEGER NOT NULL,
            uid         TEXT    NOT NULL,
            name        TEXT    NOT NULL,
            symbol      TEXT    NOT NULL,
            mcap        REAL,
            volume24h   REAL,
            change24h   REAL,
            liquidity   REAL,
            PRIMARY KEY (ts, uid)
        );
        CREATE INDEX IF NOT EXISTS idx_ts  ON snapshots(ts);
        CREATE INDEX IF NOT EXISTS idx_uid ON snapshots(uid, ts);
    """)
    conn.commit()
    return conn


def store_snapshot(conn: sqlite3.Connection, agents: list[dict]) -> int:
    ts = int(time.time())
    rows = []
    for a in agents:
        rows.append((
            ts,
            a.get("uid") or str(a.get("id", "")),
            a.get("name", "?"),
            a.get("symbol", "?"),
            _float(a.get("mcapInVirtual")),
            _float(a.get("volume24h")),
            _float(a.get("priceChangePercent24h")),
            _float(a.get("liquidityUsd")),
        ))
    conn.executemany(
        "INSERT OR REPLACE INTO snapshots VALUES (?,?,?,?,?,?,?,?)", rows
    )
    conn.commit()
    return ts


def _float(v) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def latest_ts(conn: sqlite3.Connection) -> int | None:
    row = conn.execute("SELECT MAX(ts) FROM snapshots").fetchone()
    return row[0] if row else None


def ts_before(conn: sqlite3.Connection, cutoff: int) -> int | None:
    row = conn.execute(
        "SELECT MAX(ts) FROM snapshots WHERE ts <= ?", (cutoff,)
    ).fetchone()
    return row[0] if row else None


def get_movers(conn: sqlite3.Connection, hours: float = 1.0) -> list[dict]:
    """Return agents with significant mcap change vs N hours ago."""
    now_ts = latest_ts(conn)
    if not now_ts:
        return []
    old_ts = ts_before(conn, int(now_ts - hours * 3600))
    if not old_ts or old_ts == now_ts:
        return []

    now_rows  = {r["uid"]: r for r in conn.execute(
        "SELECT * FROM snapshots WHERE ts = ?", (now_ts,)
    )}
    old_rows  = {r["uid"]: r for r in conn.execute(
        "SELECT uid, mcap FROM snapshots WHERE ts = ?", (old_ts,)
    )}

    movers = []
    for uid, cur in now_rows.items():
        prev = old_rows.get(uid)
        if not prev or not prev["mcap"] or not cur["mcap"] or prev["mcap"] <= 0:
            continue
        pct = (cur["mcap"] - prev["mcap"]) / prev["mcap"] * 100
        movers.append({
            "uid":      uid,
            "name":     cur["name"],
            "symbol":   cur["symbol"],
            "pct":      pct,
            "mcap":     cur["mcap"],
            "vol24h":   cur["volume24h"] or 0,
            "chg24h":   cur["change24h"] or 0,
            "liq":      cur["liquidity"] or 0,
        })

    return sorted(movers, key=lambda x: abs(x["pct"]), reverse=True)


def top_by_24h(conn: sqlite3.Connection, n: int = 20) -> list[dict]:
    now_ts = latest_ts(conn)
    if not now_ts:
        return []
    rows = conn.execute(
        "SELECT * FROM snapshots WHERE ts = ? ORDER BY change24h DESC LIMIT ?",
        (now_ts, n)
    ).fetchall()
    return [dict(r) for r in rows]


# ── Telegram ──────────────────────────────────────────────────────────────────
async def tg_send(session: aiohttp.ClientSession, text: str):
    """Send a message to Telegram. Silently skips if token not configured."""
    if not TG_TOKEN or not TG_CHAT_ID:
        return
    url = TG_API.format(token=TG_TOKEN)
    # Telegram limit: 4096 chars per message
    for chunk in _split_message(text, 4000):
        try:
            await session.post(url, json={
                "chat_id": TG_CHAT_ID,
                "text": chunk,
                "parse_mode": "HTML",
            }, timeout=aiohttp.ClientTimeout(total=10), ssl=False)
        except Exception as e:
            print(f"  [tg] send error: {e}")


def _split_message(text: str, limit: int) -> list[str]:
    if len(text) <= limit:
        return [text]
    parts, cur = [], ""
    for line in text.splitlines(keepends=True):
        if len(cur) + len(line) > limit:
            parts.append(cur)
            cur = line
        else:
            cur += line
    if cur:
        parts.append(cur)
    return parts


def fmt_tg_alerts(alerts: list[dict]) -> str:
    """Format significant movers as a Telegram HTML message."""
    lines = [f"🔔 <b>Virtuals.io Alert</b>  {datetime.now().strftime('%H:%M')}"]
    gainers = [m for m in alerts if m["pct"] > 0]
    losers  = [m for m in alerts if m["pct"] < 0]
    if gainers:
        lines.append("\n📈 <b>Pumping (1h)</b>")
        for m in gainers[:8]:
            vol_mc = (m["vol24h"] / m["mcap"] * 100) if m.get("mcap") else 0
            lines.append(
                f"  ▲ <b>{m['symbol']}</b>  {m['pct']:+.1f}%  "
                f"MCap {m['mcap']:,.0f}V  Vol/MC {vol_mc:.1f}%"
            )
    if losers:
        lines.append("\n📉 <b>Dumping (1h)</b>")
        for m in losers[:5]:
            lines.append(f"  ▼ <b>{m['symbol']}</b>  {m['pct']:+.1f}%")
    return "\n".join(lines)


def fmt_tg_analysis(analysis: str) -> str:
    return f"🤖 <b>Claude Analizi</b>  {datetime.now().strftime('%H:%M')}\n\n{analysis}"


# ── API fetch ─────────────────────────────────────────────────────────────────
async def fetch_agents(session: aiohttp.ClientSession) -> list[dict]:
    agents = []
    for page in range(1, MAX_PAGES + 1):
        params = {
            "filters[agentType][$in][0]": "1",
            "filters[agentType][$in][1]": "2",
            "sort[0]": "mcapInVirtual:desc",
            "pagination[page]": page,
            "pagination[pageSize]": PAGE_SIZE,
        }
        try:
            async with session.get(API_BASE, params=params, timeout=aiohttp.ClientTimeout(total=15), ssl=False) as r:
                if r.status != 200:
                    break
                data = await r.json()
                items = data.get("data", [])
                if not items:
                    break
                agents.extend(items)
        except Exception as e:
            print(f"  [warn] fetch page {page}: {e}")
            break
    return agents


# ── Claude analysis ───────────────────────────────────────────────────────────
async def claude_analysis(movers: list[dict], top24: list[dict]) -> str:
    client = anthropic.AsyncAnthropic()

    def fmt_movers(items, label):
        if not items:
            return f"{label}: (none)\n"
        lines = [label + ":"]
        for m in items[:15]:
            vol_mcap = (m["vol24h"] / m["mcap"] * 100) if m.get("mcap") else 0
            lines.append(
                f"  {'▲' if m['pct'] > 0 else '▼'} {m['symbol']:10} "
                f"{m['pct']:+6.1f}%  MCap={m['mcap']:>12,.0f}V  "
                f"Vol={m['vol24h']:>8,.0f}$  Vol/MCap={vol_mcap:.1f}%"
            )
        return "\n".join(lines)

    gainers = [m for m in movers if m["pct"] > ALERT_THRESHOLD]
    losers  = [m for m in movers if m["pct"] < -ALERT_THRESHOLD]

    top24_text = "\n".join(
        f"  {r['symbol']:10} {r.get('change24h',0):+6.1f}%  "
        f"MCap={r.get('mcap',0):>12,.0f}V  Vol={r.get('volume24h',0):>8,.0f}$"
        for r in top24[:12]
    )

    prompt = f"""Virtuals.io AI Agent Market Snapshot — {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}

{fmt_movers(gainers, 'PUMPING (last 1h)')}

{fmt_movers(losers, 'DUMPING (last 1h)')}

TOP 24H GAINERS:
{top24_text}

Analyze this data in 4–6 bullet points covering:
• High-conviction momentum setups (strong Vol/MCap ratio + sustained move)
• Sector or correlated moves (multiple agents moving together)
• Risk flags (extreme pump with thin liquidity, possible dump incoming)
• Overall market sentiment (risk-on / risk-off / neutral)

Be concise, direct, and actionable. No filler text."""

    resp = await client.messages.create(
        model=CLAUDE_MODEL,
        max_tokens=800,
        thinking={"type": "adaptive"},
        messages=[{"role": "user", "content": prompt}],
    )
    return next(b.text for b in resp.content if b.type == "text")


# ── Display helpers ───────────────────────────────────────────────────────────
def print_header(text: str):
    width = 64
    print("\n" + "─" * width)
    print(f"  {text}")
    print("─" * width)


def print_movers_table(movers: list[dict], title: str, n: int = 20):
    print_header(title)
    if not movers:
        print("  (no significant movers)")
        return
    print(f"  {'Symbol':<10} {'Change':>8}  {'MCap (V)':>14}  {'Vol 24h $':>10}  {'V/MC%':>6}")
    print(f"  {'─'*10} {'─'*8}  {'─'*14}  {'─'*10}  {'─'*6}")
    for m in movers[:n]:
        arrow = "▲" if m["pct"] > 0 else "▼"
        vol_mc = (m["vol24h"] / m["mcap"] * 100) if m.get("mcap") else 0
        print(
            f"  {arrow} {m['symbol']:<9} {m['pct']:>+7.1f}%  "
            f"{m['mcap']:>14,.0f}  {m['vol24h']:>10,.0f}  {vol_mc:>5.1f}%"
        )


# ── Modes ─────────────────────────────────────────────────────────────────────
async def mode_report(conn: sqlite3.Connection):
    """One-shot analysis from stored data."""
    movers = get_movers(conn, hours=1)
    top24  = top_by_24h(conn, 20)
    if not movers and not top24:
        print("No data yet. Run the tracker first to collect snapshots.")
        return
    print_movers_table(movers, "1h MOVERS")
    print_header("CLAUDE ANALYSIS")
    analysis = await claude_analysis(movers, top24)
    print(analysis)


async def mode_top(conn: sqlite3.Connection, n: int):
    """Print current top N by 24h change."""
    rows = top_by_24h(conn, n)
    if not rows:
        print("No data yet.")
        return
    print_header(f"TOP {n} BY 24H CHANGE")
    print(f"  {'Symbol':<10} {'24h%':>8}  {'MCap (V)':>14}  {'Vol 24h $':>10}")
    print(f"  {'─'*10} {'─'*8}  {'─'*14}  {'─'*10}")
    for r in rows:
        arrow = "▲" if (r.get("change24h") or 0) >= 0 else "▼"
        print(
            f"  {arrow} {r['symbol']:<9} {r.get('change24h',0):>+7.1f}%  "
            f"{r.get('mcap',0):>14,.0f}  {r.get('volume24h',0):>10,.0f}"
        )


async def mode_movers(conn: sqlite3.Connection, hours: float):
    """Print movers vs N hours ago."""
    movers = get_movers(conn, hours=hours)
    print_movers_table(movers, f"MOVERS vs {hours:.0f}h ago", n=30)


async def mode_track(conn: sqlite3.Connection):
    """Continuous tracking loop."""
    tg_status = "aktif" if (TG_TOKEN and TG_CHAT_ID) else "kapalı (TG_TOKEN/TG_CHAT_ID yok)"
    print(f"Virtuals.io Tracker  |  poll={POLL_INTERVAL}s  alert>{ALERT_THRESHOLD}%  Telegram={tg_status}")
    print("Press Ctrl+C to stop.\n")
    poll = 0
    connector = aiohttp.TCPConnector(ssl=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        # Startup ping
        await tg_send(session, f"🟢 <b>Virtuals Tracker başladı</b>\nAlert eşiği: {ALERT_THRESHOLD}%  |  Poll: {POLL_INTERVAL}s")

        while True:
            try:
                ts_str = datetime.now().strftime("%H:%M:%S")
                print(f"[{ts_str}] Fetching ...", end=" ", flush=True)
                agents = await fetch_agents(session)
                ts = store_snapshot(conn, agents)
                print(f"{len(agents)} agents  (ts={ts})")

                movers = get_movers(conn, hours=1)
                alerts = [m for m in movers if abs(m["pct"]) >= ALERT_THRESHOLD]

                if alerts:
                    print(f"  Significant moves (1h): {len(alerts)}")
                    for m in alerts[:8]:
                        arr = "▲" if m["pct"] > 0 else "▼"
                        print(f"    {arr} {m['symbol']:<10} {m['pct']:+.1f}%")
                    await tg_send(session, fmt_tg_alerts(alerts))

                if poll % CLAUDE_EVERY == 0 and poll > 0:
                    top24 = top_by_24h(conn, 20)
                    print(f"  Running Claude analysis...")
                    try:
                        analysis = await claude_analysis(movers, top24)
                        print_header(f"ANALYSIS  ({datetime.now().strftime('%H:%M')})")
                        print(analysis)
                        await tg_send(session, fmt_tg_analysis(analysis))
                    except Exception as e:
                        print(f"  Claude error: {e}")

                poll += 1
                await asyncio.sleep(POLL_INTERVAL)

            except KeyboardInterrupt:
                print("\nStopped.")
                await tg_send(session, "🔴 <b>Virtuals Tracker durduruldu</b>")
                break
            except Exception as e:
                print(f"Error: {e}")
                await asyncio.sleep(30)


# ── Entry point ───────────────────────────────────────────────────────────────
async def main():
    parser = argparse.ArgumentParser(description="Virtuals.io price tracker")
    parser.add_argument("--report",       action="store_true",   help="One-shot analysis from stored data")
    parser.add_argument("--top",          type=int, metavar="N", help="Show top N agents by 24h change")
    parser.add_argument("--movers",       type=float, metavar="H", help="Show movers vs H hours ago")
    parser.add_argument("--fetch-once",   action="store_true",   help="Fetch one snapshot and exit")
    args = parser.parse_args()

    conn = init_db()

    if args.report:
        await mode_report(conn)
    elif args.top:
        await mode_top(conn, args.top)
    elif args.movers is not None:
        await mode_movers(conn, args.movers)
    elif args.fetch_once:
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=False)) as session:
            agents = await fetch_agents(session)
            ts = store_snapshot(conn, agents)
            print(f"Stored {len(agents)} agents at ts={ts}")
    else:
        await mode_track(conn)


if __name__ == "__main__":
    asyncio.run(main())
