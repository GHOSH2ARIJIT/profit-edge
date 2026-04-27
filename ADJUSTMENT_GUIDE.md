# ProfitEdge AI Ultra v3.1 — Adjustment Guide

This guide details exactly which files you need to edit to transition from Phase 1 (Simulated/Paper Execution) to Phase 2 (Live Market Connection).

Because the system was designed strictly modularly, you only have to modify the **Broker class** and the **WebSocket Feeds handler**. The strategy engine, risk limits, and displays remain untouched.

---

## 0. Night-Before Screener (`screener.py`)

The screener runs as a standalone script and writes `watchlists.csv`. No changes needed for Phase 1.

### What it does
Scans 401+ NSE mid/small cap tickers through a 5-stage institutional footprint funnel:
1. **Liquidity** — 20d avg vol > 5L, price > ₹100, turnover > ₹50cr
2. **QIB Volume Spike** — Today's volume > 180-day maximum
3. **Trend Confirmation** — Close > 20-day SMA, SMA rising
4. **Momentum** — Price within 10% of 52-week high
5. **Sector Diversity** — Max 2 per sector, ranked by composite score

### Where to adjust
- **Add/remove tickers**: Edit the `NIFTY_MIDCAP_150`, `NIFTY_SMALLCAP_250`, or `ADDITIONAL_LIQUID_MIDS` lists in `profitedge/screener.py` (lines 108–201)
- **Sector labels**: Edit `_SECTOR_MAP` dict in `profitedge/screener.py` (lines 224–305)
- **Liquidity thresholds**: Edit `config.py` section `OVERNIGHT SCREENER SETTINGS` (lines 168–180)
- **Output size**: `--max-output N` flag, or change `SCREENER_MAX_OUTPUT` in `config.py`

### Scheduled Automation (Phase 2)
On your VPS, create a Windows Task Scheduler job or Linux cron:
```bash
# Run daily at 6:00 PM IST (after market close)
0 18 * * 1-5 cd /path/to/ProfitEdge && python -m profitedge.screener
```

### Watchlist Staleness Guard
The trading engine (`main.py`) **refuses to boot** if `watchlists.csv` is older than 18 hours. This is configured in `config.py`:
```python
WATCHLIST_MAX_AGE_HOURS = 18  # Increase if you want weekend testing
```
For weekend/holiday testing, temporarily set this to `200` or higher.

---

## 1. Connecting the Live Execution Broker API

By default, the system runs with `PaperBroker`. To place real orders via your broker, you need to implement a new class and plug it into `main.py`.

### A. Create your Live Broker Class
Create a new file called `profitedge/broker/live_broker.py`. 

Your class must inherit from `Broker` (found in `base_broker.py`) and implement all async methods:
- `place_order`
- `cancel_order`
- `get_order_status`
- `get_positions`
- `get_account_equity`

**Example Outline (`live_broker.py`):**
```python
from profitedge.broker.base_broker import Broker

class DhanHQBroker(Broker):
    def __init__(self, client_id: str, access_token: str):
        super().__init__()
        # Initialize your API client using DhanHQ SDK here.
        # self.api = dhanhq(client_id, access_token)

    async def place_order(self, symbol, side, qty, order_type, price=None):
        # Translate to Dhan's API call format
        # Return the generated remote order_id string
        pass

    async def cancel_order(self, order_id):
        # Cancel using Dhan's API
        pass

    async def get_order_status(self, order_id):
        # Poll Dhan for fill status
        # IMPORTANT: Call self.record_last_status_poll() after each poll
        pass

    async def get_positions(self):
        # Return current open positions from Dhan
        pass

    async def get_account_equity(self):
        # Return current equity from Dhan
        pass
```

### B. Use the pre-built UpstoxBroker
The system already includes a fully-featured `UpstoxBroker` in `profitedge/broker/upstox_broker.py`.

To use it for live trading, ensure `PROFITEDGE_LIVE=1` is set in your `.env`.

**In `main.py` (already implemented):**
```python
    if config.PAPER_MODE:
        broker = PaperBroker(initial_capital, symbol_ltp_map)
    else:
        from profitedge.broker.upstox_broker import UpstoxBroker
        broker = UpstoxBroker(access_token)
```

**Add your credentials to `.env`:**
```ini
UPSTOX_ACCESS_TOKEN="your_daily_token_here"
# PROFITEDGE_LIVE=1 (Uncomment only when ready for real execution)
```

---

## 2. Live Data Feed (WebSocket)
The system is already pre-configured to use **Upstox MarketDataStreamerV3** for real-time ticks and order book depth.

### How it works:
1. It uses your `UPSTOX_ACCESS_TOKEN` from `.env`.
2. It automatically maps your watchlist symbols to Upstox instrument keys.
3. It streams live data even when you are in **Paper Trading** mode (Safe Mode).

### Customizing normalisation:
If you need to adjust how Upstox fields map to the core engine, see `profitedge/feeds/websocket_handler.py`.

The system expects this normalised schema:
| System Key | Description |
|-----------|-------------|
| `symbol` | NSE symbol (e.g., RELIANCE) |
| `ltp` | Last traded price |
| `volume` | Cumulative volume |
| `bids` | List of (price, qty) tuples |
| `asks` | List of (price, qty) tuples |

---

## 3. Daily Watchlist Setup

### Manual Mode
Edit `profitedge/watchlists.csv` directly:

```csv
symbol,exchange,lot_size,sector
HDFCBANK,NSE,1,NIFTYBANK
RELIANCE,NSE,1,NIFTYENERGY
SUZLON,NSE,1,NIFTYENERGY
```

**The `sector` column is critical** — it enforces the [P3] Sector Correlation Limit (max 1 open position per sector). Valid sector values:
`NIFTYBANK`, `NIFTYIT`, `NIFTYAUTO`, `NIFTYPHARMA`, `NIFTYENERGY`, `NIFTYFMCG`, `NIFTYMETAL`, `NIFTYINFRA`, `NIFTYREALTY`, `NIFTYDEFENCE`, `NIFTYCEMENT`, `NIFTYFIN`, `NIFTYCONSUMER`, `NIFTYOTHER`

### Automated Mode (Recommended)
Run the QIB screener daily at 6 PM IST:
```bash
python -m profitedge.screener
```
This overwrites `watchlists.csv` automatically with the best 15 institutional-quality candidates.

---

## 4. Tuning Config Parameters

All thresholds are in `profitedge/config.py`. Key knobs to adjust:

| Parameter | Default | What it controls |
|-----------|---------|-----------------|
| `RISK_PER_TRADE_PCT` | 0.75% | Capital risked per trade |
| `MAX_CONCURRENT_POSITIONS` | 3 | Max open positions at once |
| `ATR_SL_MULTIPLIER` | 1.75× | Stop-loss width (wider = more room) |
| `ATR_TP1_MULTIPLIER` | 1.5× | First profit target |
| `ATR_TP2_MULTIPLIER` | 3.0× | Final profit target |
| `PARTIAL_EXIT_PCT` | 50% | How much to sell at TP1 |
| `DAILY_LOSS_LIMIT_PCT` | 2.5% | Circuit breaker (halts trading) |
| `MAX_CONSECUTIVE_LOSSES` | 3 | Halt after N consecutive losses |
| `VWAP_GAP_MIN_PCT` | 0.20% | VWAP edge sensitivity |
| `OBI_MIN_THRESHOLD` | 0.65 | Order book imbalance threshold |

> **⚠️ WARNING**: Do NOT change these without careful observation in Paper Trading first. Every threshold interacts with others. Monitor live market behavior in Paper Mode before adjusting live capital risk.

---

## 5. Switching Between Phase 1 and Phase 2

### Enter Live Mode
Set in `.env`:
```ini
PROFITEDGE_LIVE=1
```
The engine will show a 5-second warning countdown before starting live execution.

### Return to Paper Mode
```ini
PROFITEDGE_LIVE=0
```
Or simply remove the environment variable — Paper Mode is the safe default.

---

## 6. VPS Deployment Checklist (Phase 2)

1. ☐ Rent AWS EC2 t3.micro in `ap-south-1` (Mumbai)
2. ☐ Install Python 3.10+, git, pip
3. ☐ Clone repo and `pip install -r requirements.txt`
4. ☐ Set up `.env` with broker credentials
5. ☐ Implement `live_broker.py` for your broker
6. ☐ Override `websocket_handler.py` with real feed
7. ☐ Schedule screener: `crontab -e` → `0 18 * * 1-5 python -m profitedge.screener`
8. ☐ Run engine in `tmux`/`screen`: `python -m profitedge.main`
9. ☐ Set up log rotation (logrotate or similar)
10. ☐ Monitor via SSH — dashboard renders in terminal
