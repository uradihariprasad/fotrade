"""
=============================================================================
  F&O STOCK INTELLIGENCE PLATFORM - Backend Server
  =============================================================================

  SETUP:
  ------
  pip install flask flask-cors flask-socketio requests numpy

  Run:
    python app.py

  Open browser: http://localhost:5000
  Enter Upstox token and click Connect.

  TROUBLESHOOTING:
  ----------------
  - 401 from Upstox: token expired, generate new one
  - No stocks shown: check terminal for [SCANNER] logs
  - Option chain empty: normal if no F&O permission on token
=============================================================================
"""

import json
import time
import threading
import traceback
from datetime import datetime, timedelta
from urllib.parse import quote as urlquote

import requests
import numpy as np
from flask import Flask, send_from_directory, request, jsonify
from flask_socketio import SocketIO, emit
from flask_cors import CORS

# ─── App Setup ────────────────────────────────────────────────────────────────
app = Flask(__name__, static_folder=".", template_folder=".")
app.config["SECRET_KEY"] = "fo_secret_key_2024"
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading",
                    ping_timeout=60, ping_interval=25, logger=False, engineio_logger=False)

BASE_URL = "https://api.upstox.com/v2"

# ─── Global State ─────────────────────────────────────────────────────────────
ACCESS_TOKEN = None
IS_CONNECTED = False
SCANNER_RUNNING = False

stock_data     = {}   # symbol -> latest data
index_data     = {}   # index name -> {ltp, change_pct}
scanner_results = {"bullish": [], "bearish": [], "avoid": []}
alerts_log     = []
trade_suggestions = []

# ─── F&O Stock Universe (symbol -> NSE instrument key) ────────────────────────
FNO_STOCKS = {
    "RELIANCE":   "NSE_EQ|INE002A01018",
    "TCS":        "NSE_EQ|INE467B01029",
    "HDFCBANK":   "NSE_EQ|INE040A01034",
    "INFY":       "NSE_EQ|INE009A01021",
    "ICICIBANK":  "NSE_EQ|INE090A01021",
    "SBIN":       "NSE_EQ|INE062A01020",
    "BHARTIARTL": "NSE_EQ|INE397D01024",
    "KOTAKBANK":  "NSE_EQ|INE237A01028",
    "ITC":        "NSE_EQ|INE154A01025",
    "LT":         "NSE_EQ|INE018A01030",
    "AXISBANK":   "NSE_EQ|INE238A01034",
    "BAJFINANCE": "NSE_EQ|INE296A01024",
    "MARUTI":     "NSE_EQ|INE585B01010",
    "SUNPHARMA":  "NSE_EQ|INE044A01036",
    "TATAMOTORS": "NSE_EQ|INE155A01022",
    "WIPRO":      "NSE_EQ|INE075A01022",
    "HCLTECH":    "NSE_EQ|INE860A01027",
    "TATASTEEL":  "NSE_EQ|INE081A01020",
    "NTPC":       "NSE_EQ|INE733E01010",
    "POWERGRID":  "NSE_EQ|INE752E01010",
    "ONGC":       "NSE_EQ|INE213A01029",
    "COALINDIA":  "NSE_EQ|INE522F01014",
    "BAJAJFINSV": "NSE_EQ|INE918I01026",
    "ADANIPORTS": "NSE_EQ|INE742F01042",
    "TECHM":      "NSE_EQ|INE669C01036",
    "ULTRACEMCO": "NSE_EQ|INE481G01011",
    "TITAN":      "NSE_EQ|INE280A01028",
    "ASIANPAINT": "NSE_EQ|INE021A01026",
    "DRREDDY":    "NSE_EQ|INE089A01023",
    "CIPLA":      "NSE_EQ|INE059A01026",
    "EICHERMOT":  "NSE_EQ|INE066A01021",
    "BPCL":       "NSE_EQ|INE541A01028",
    "GRASIM":     "NSE_EQ|INE047A01021",
    "TATACONSUM": "NSE_EQ|INE192A01025",
    "JSWSTEEL":   "NSE_EQ|INE019A01038",
    "INDUSINDBK": "NSE_EQ|INE095A01012",
    "HINDALCO":   "NSE_EQ|INE038A01020",
    "HEROMOTOCO": "NSE_EQ|INE158A01026",
    "BANKBARODA": "NSE_EQ|INE028A01039",
    "SBILIFE":    "NSE_EQ|INE123W01016",
    "HDFCLIFE":   "NSE_EQ|INE795G01014",
    "APOLLOHOSP": "NSE_EQ|INE437A01024",
    "DIVISLAB":   "NSE_EQ|INE361B01024",
    "HINDUNILVR": "NSE_EQ|INE030A01027",
    "NESTLEIND":  "NSE_EQ|INE239A01016",
    "BRITANNIA":  "NSE_EQ|INE216A01030",
    "M&M":        "NSE_EQ|INE101A01026",
    "VEDL":       "NSE_EQ|INE205A01025",
    "PNB":        "NSE_EQ|INE160A01022",
    "ADANIENT":   "NSE_EQ|INE423A01024",
}

INDEX_KEYS = {
    "NIFTY50":   "NSE_INDEX|Nifty 50",
    "BANKNIFTY": "NSE_INDEX|Nifty Bank",
    "INDIAVIX":  "NSE_INDEX|India VIX",
    "NIFTYIT":   "NSE_INDEX|Nifty IT",
}

# ─── Upstox API Helpers ────────────────────────────────────────────────────────
def headers():
    return {
        "Accept": "application/json",
        "Authorization": f"Bearer {ACCESS_TOKEN}"
    }

def fetch_ltp_batch(keys: list) -> dict:
    """Fetch LTP for up to 500 instruments. Returns {instrument_key: last_price}."""
    if not keys:
        return {}
    try:
        # Upstox accepts comma-separated keys in query param
        joined = ",".join(keys)
        resp = requests.get(
            f"{BASE_URL}/market-quote/ltp",
            params={"instrument_key": joined},
            headers=headers(),
            timeout=15
        )
        print(f"[LTP] status={resp.status_code} keys={len(keys)}")
        if resp.status_code == 200:
            body = resp.json()
            if body.get("status") == "success":
                raw = body.get("data", {})
                # raw keys look like "NSE_EQ:RELIANCE"
                # map back to original pipe-format key
                result = {}
                for k, v in raw.items():
                    inst = v.get("instrument_token", "")  # "NSE_EQ|INE002A01018"
                    lp   = v.get("last_price", 0)
                    if inst:
                        result[inst] = lp
                return result
        else:
            print(f"[LTP] error body: {resp.text[:300]}")
    except Exception as e:
        print(f"[LTP] exception: {e}")
    return {}

def fetch_ohlc_batch(keys: list) -> dict:
    """Fetch OHLC for instruments. Returns {instrument_key: {open,high,low,close,ltp,cp}}."""
    if not keys:
        return {}
    try:
        joined = ",".join(keys)
        resp = requests.get(
            f"{BASE_URL}/market-quote/ohlc",
            params={"instrument_key": joined, "interval": "1d"},
            headers=headers(),
            timeout=15
        )
        print(f"[OHLC] status={resp.status_code} keys={len(keys)}")
        if resp.status_code == 200:
            body = resp.json()
            if body.get("status") == "success":
                raw = body.get("data", {})
                result = {}
                for k, v in raw.items():
                    inst = v.get("instrument_token", "")
                    if inst:
                        result[inst] = {
                            "ltp":   v.get("last_price", 0),
                            "cp":    v.get("ohlc", {}).get("close", 0),  # prev close
                            "open":  v.get("ohlc", {}).get("open", 0),
                            "high":  v.get("ohlc", {}).get("high", 0),
                            "low":   v.get("ohlc", {}).get("low", 0),
                        }
                return result
        else:
            print(f"[OHLC] error body: {resp.text[:300]}")
    except Exception as e:
        print(f"[OHLC] exception: {e}")
    return {}

def fetch_intraday_candles(instrument_key: str, interval: str = "1minute") -> list:
    """
    Fetch intraday candles. instrument_key must be URL-safe.
    Upstox format: /historical-candle/intraday/{instrument_key}/{interval}
    Returns list of [ts, open, high, low, close, volume, oi]
    """
    try:
        # URL-encode the pipe character
        enc_key = instrument_key.replace("|", "%7C")
        url = f"{BASE_URL}/historical-candle/intraday/{enc_key}/{interval}"
        resp = requests.get(url, headers=headers(), timeout=15)
        if resp.status_code == 200:
            body = resp.json()
            if body.get("status") == "success":
                candles = body.get("data", {}).get("candles", [])
                print(f"[CANDLE] {instrument_key} {interval}: {len(candles)} candles")
                return candles
            else:
                print(f"[CANDLE] bad status for {instrument_key}: {body}")
        else:
            print(f"[CANDLE] HTTP {resp.status_code} for {instrument_key}: {resp.text[:200]}")
    except Exception as e:
        print(f"[CANDLE] exception for {instrument_key}: {e}")
    return []

def fetch_option_expiries(instrument_key: str) -> list:
    """Get available option expiry dates for an instrument."""
    try:
        resp = requests.get(
            f"{BASE_URL}/option/contract",
            params={"instrument_key": instrument_key},
            headers=headers(),
            timeout=10
        )
        if resp.status_code == 200:
            body = resp.json()
            if body.get("status") == "success":
                data = body.get("data", [])
                expiries = sorted(set(d.get("expiry", "") for d in data if d.get("expiry")))
                return expiries
    except Exception as e:
        print(f"[EXPIRY] {instrument_key}: {e}")
    return []

def fetch_option_chain(instrument_key: str, expiry_date: str) -> list:
    """Fetch option chain for a given expiry."""
    try:
        resp = requests.get(
            f"{BASE_URL}/option/chain",
            params={"instrument_key": instrument_key, "expiry_date": expiry_date},
            headers=headers(),
            timeout=10
        )
        if resp.status_code == 200:
            body = resp.json()
            if body.get("status") == "success":
                return body.get("data", [])
    except Exception as e:
        print(f"[OC] {instrument_key}: {e}")
    return []

# ─── Technical Analysis ────────────────────────────────────────────────────────
def candles_to_arrays(candles: list) -> tuple:
    """
    Upstox candle: [ts, open, high, low, close, volume, oi]
    Returns (arrays_dict, chart_list)
    Newest candle is index 0 in Upstox; we reverse to chronological.
    """
    if not candles:
        return None, []

    reversed_candles = list(reversed(candles))
    ts, op, hi, lo, cl, vo = [], [], [], [], [], []
    for c in reversed_candles:
        ts.append(c[0])
        op.append(float(c[1]))
        hi.append(float(c[2]))
        lo.append(float(c[3]))
        cl.append(float(c[4]))
        vo.append(max(1, int(c[5])))

    arrays = {
        "timestamps": ts,
        "open":   np.array(op, dtype=float),
        "high":   np.array(hi, dtype=float),
        "low":    np.array(lo, dtype=float),
        "close":  np.array(cl, dtype=float),
        "volume": np.array(vo, dtype=float),
    }
    chart = [{"time": t, "open": o, "high": h, "low": l, "close": c}
             for t, o, h, l, c in zip(ts, op, hi, lo, cl)]
    return arrays, chart


def aggregate_candles(candles: list, minutes: int) -> list:
    """Aggregate 1-minute candles into N-minute candles."""
    if not candles or minutes <= 1:
        return candles

    chronological = list(reversed(candles))
    buckets = []
    current_bucket = []
    current_key = None

    for c in chronological:
        ts = c[0]
        try:
            dt = datetime.fromisoformat(ts)
        except Exception:
            dt = datetime.strptime(ts[:19], "%Y-%m-%dT%H:%M:%S")

        bucket_minute = (dt.minute // minutes) * minutes
        bucket_key = dt.replace(minute=bucket_minute, second=0, microsecond=0).isoformat()

        if current_key is None:
            current_key = bucket_key

        if bucket_key != current_key:
            if current_bucket:
                buckets.append(_merge_bucket(current_bucket))
            current_bucket = [c]
            current_key = bucket_key
        else:
            current_bucket.append(c)

    if current_bucket:
        buckets.append(_merge_bucket(current_bucket))

    # return newest first to stay consistent with Upstox format used elsewhere
    return list(reversed(buckets))


def _merge_bucket(bucket: list) -> list:
    """Merge chronological bucket candles into one candle."""
    first = bucket[0]
    last = bucket[-1]
    ts = first[0]
    op = float(first[1])
    hi = max(float(x[2]) for x in bucket)
    lo = min(float(x[3]) for x in bucket)
    cl = float(last[4])
    vol = int(sum(float(x[5]) for x in bucket))
    oi = int(bucket[-1][6]) if len(bucket[-1]) > 6 else 0
    return [ts, op, hi, lo, cl, vol, oi]

def compute_vwap(hi, lo, cl, vo):
    tp  = (hi + lo + cl) / 3.0
    cum = np.cumsum(tp * vo)
    vol = np.cumsum(vo)
    vol[vol == 0] = 1
    return (cum / vol).tolist()

def compute_rsi(cl, period=14):
    n = len(cl)
    if n < period + 1:
        return [50.0] * n
    deltas = np.diff(cl)
    gain = np.where(deltas > 0, deltas, 0.0)
    loss = np.where(deltas < 0, -deltas, 0.0)
    ag = np.mean(gain[:period])
    al = np.mean(loss[:period])
    rsi = []
    for i in range(period, len(deltas)):
        ag = (ag * (period - 1) + gain[i]) / period
        al = (al * (period - 1) + loss[i]) / period
        rsi.append(100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al))
    pad = [50.0] * (n - len(rsi))
    return pad + rsi

def compute_atr(hi, lo, cl, period=14):
    n = len(cl)
    if n < 2:
        return [0.0] * n
    tr = [float(hi[0] - lo[0])]
    for i in range(1, n):
        tr.append(float(max(hi[i] - lo[i],
                            abs(hi[i] - cl[i-1]),
                            abs(lo[i] - cl[i-1]))))
    atr = [float(np.mean(tr[:period]))] if n >= period else [tr[0]]
    for i in range(period, n):
        atr.append((atr[-1] * (period - 1) + tr[i]) / period)
    pad = [atr[0]] * (n - len(atr))
    return pad + atr

def detect_sr_levels(hi, lo, cl, vo, window=3, max_levels=4):
    """Detect support/resistance using swing pivots."""
    n = len(cl)
    supports, resistances = [], []
    if n < window * 2 + 2:
        return supports, resistances

    avg_vol = float(np.mean(vo)) if len(vo) > 0 else 1

    for i in range(window, n - window):
        # Swing high
        if all(hi[i] >= hi[i-j] for j in range(1, window+1)) and \
           all(hi[i] >= hi[i+j] for j in range(1, window+1)):
            strength = float(vo[i]) / avg_vol
            resistances.append({"price": float(hi[i]), "strength": round(strength, 2),
                                 "touches": 1, "weakening": False})
        # Swing low
        if all(lo[i] <= lo[i-j] for j in range(1, window+1)) and \
           all(lo[i] <= lo[i+j] for j in range(1, window+1)):
            strength = float(vo[i]) / avg_vol
            supports.append({"price": float(lo[i]), "strength": round(strength, 2),
                              "touches": 1, "weakening": False})

    # Cluster nearby levels (within 0.3%)
    def cluster(levels):
        if not levels:
            return []
        levels.sort(key=lambda x: x["price"])
        out = [dict(levels[0])]
        for lv in levels[1:]:
            if abs(lv["price"] - out[-1]["price"]) / (out[-1]["price"] + 0.01) < 0.003:
                out[-1]["touches"] += 1
                out[-1]["strength"] = max(out[-1]["strength"], lv["strength"])
                out[-1]["price"] = (out[-1]["price"] + lv["price"]) / 2
            else:
                out.append(dict(lv))
        return out

    supports    = cluster(supports)
    resistances = cluster(resistances)

    # Mark weakening: level approached 3+ times in last 30 bars but not broken
    cur = float(cl[-1])
    recent_hi = hi[-30:] if len(hi) >= 30 else hi
    recent_lo = lo[-30:] if len(lo) >= 30 else lo

    for r in resistances:
        approaches = sum(1 for h in recent_hi if abs(float(h) - r["price"]) / r["price"] < 0.004)
        broken     = any(float(h) > r["price"] * 1.002 for h in recent_hi)
        if approaches >= 2 and not broken:
            r["weakening"] = True
            r["strength"]  = max(0.1, r["strength"] - 0.3)

    for s in supports:
        approaches = sum(1 for l in recent_lo if abs(float(l) - s["price"]) / s["price"] < 0.004)
        broken     = any(float(l) < s["price"] * 0.998 for l in recent_lo)
        if approaches >= 2 and not broken:
            s["weakening"] = True
            s["strength"]  = max(0.1, s["strength"] - 0.3)

    # Sort: resistances ascending, supports descending; keep closest to price
    resistances = sorted([r for r in resistances if r["price"] > cur * 0.995],
                         key=lambda x: x["price"])[:max_levels]
    supports    = sorted([s for s in supports if s["price"] < cur * 1.005],
                         key=lambda x: x["price"], reverse=True)[:max_levels]
    return supports, resistances

def detect_smc(op, hi, lo, cl, vo):
    """Smart Money Concepts: BOS, CHOCH, liquidity sweeps, order blocks."""
    patterns = []
    n = len(cl)
    if n < 8:
        return patterns

    # Build swing highs/lows
    swing_hi, swing_lo = [], []
    for i in range(2, n-2):
        if hi[i] > hi[i-1] and hi[i] > hi[i-2] and hi[i] > hi[i+1] and hi[i] > hi[i+2]:
            swing_hi.append((i, float(hi[i])))
        if lo[i] < lo[i-1] and lo[i] < lo[i-2] and lo[i] < lo[i+1] and lo[i] < lo[i+2]:
            swing_lo.append((i, float(lo[i])))

    if len(swing_hi) >= 2:
        if swing_hi[-1][1] > swing_hi[-2][1]:
            patterns.append({"type": "BOS_BULL", "description": "Break of Structure — Higher High formed", "level": swing_hi[-1][1]})
        else:
            patterns.append({"type": "BOS_BEAR", "description": "Break of Structure — Lower High formed", "level": swing_hi[-1][1]})

    if len(swing_lo) >= 2:
        if swing_lo[-1][1] < swing_lo[-2][1]:
            patterns.append({"type": "BOS_BEAR_LL", "description": "Break of Structure — Lower Low formed", "level": swing_lo[-1][1]})
        else:
            patterns.append({"type": "BOS_BULL_HL", "description": "Break of Structure — Higher Low formed", "level": swing_lo[-1][1]})

    # Liquidity sweep
    if swing_lo and float(lo[-1]) < swing_lo[-1][1] and float(cl[-1]) > swing_lo[-1][1]:
        patterns.append({"type": "LIQ_SWEEP_BULL", "description": "Liquidity sweep below swing low — bullish reversal possible", "level": swing_lo[-1][1]})
    if swing_hi and float(hi[-1]) > swing_hi[-1][1] and float(cl[-1]) < swing_hi[-1][1]:
        patterns.append({"type": "LIQ_SWEEP_BEAR", "description": "Liquidity sweep above swing high — bearish reversal possible", "level": swing_hi[-1][1]})

    # Order blocks (last opposing candle before impulse move)
    for i in range(max(0, n-15), n-2):
        body = abs(cl[i+1] - op[i+1])
        move = body / (op[i+1] + 0.01)
        if move > 0.003:
            if cl[i] < op[i] and cl[i+1] > op[i+1]:
                patterns.append({"type": "OB_BULL", "description": f"Bullish Order Block at {lo[i]:.1f}", "level": float(lo[i])})
            elif cl[i] > op[i] and cl[i+1] < op[i+1]:
                patterns.append({"type": "OB_BEAR", "description": f"Bearish Order Block at {hi[i]:.1f}", "level": float(hi[i])})

    return patterns[-6:]

def analyze_price_action(op, hi, lo, cl, vo):
    n = len(cl)
    signals, trend = [], "NEUTRAL"

    if n >= 6:
        slope = (float(cl[-1]) - float(cl[-6])) / (float(cl[-6]) + 0.01) * 100
        if slope > 0.4:   trend = "BULLISH"
        elif slope < -0.4: trend = "BEARISH"

        hh = hi[-1] > hi[-3] and hi[-3] > hi[-5]
        hl = lo[-1] > lo[-3] and lo[-3] > lo[-5]
        ll = lo[-1] < lo[-3] and lo[-3] < lo[-5]
        lh = hi[-1] < hi[-3] and hi[-3] < hi[-5]
        if hh and hl:
            signals.append("Higher Highs & Higher Lows — strong uptrend structure")
            trend = "BULLISH"
        elif ll and lh:
            signals.append("Lower Highs & Lower Lows — strong downtrend structure")
            trend = "BEARISH"

    # Last candle patterns
    body   = abs(cl[-1] - op[-1])
    uw     = hi[-1] - max(cl[-1], op[-1])
    lw     = min(cl[-1], op[-1]) - lo[-1]
    rng    = hi[-1] - lo[-1]
    if rng > 0:
        if uw > body * 1.8 and uw > lw * 1.5:
            signals.append("Shooting star / bearish pin bar — rejection at highs")
        if lw > body * 1.8 and lw > uw * 1.5:
            signals.append("Hammer / bullish pin bar — rejection at lows")
        if body / rng > 0.7 and cl[-1] > op[-1]:
            signals.append("Strong bullish engulfing candle")
        if body / rng > 0.7 and cl[-1] < op[-1]:
            signals.append("Strong bearish engulfing candle")

    # Volume
    avg_vol   = float(np.mean(vo[-20:])) if n >= 20 else float(np.mean(vo))
    vol_ratio = float(vo[-1]) / (avg_vol + 1)
    if vol_ratio > 2.0:
        signals.append(f"Volume spike: {vol_ratio:.1f}x average — institutional activity")

    rsi_vals  = compute_rsi(cl)
    rsi_cur   = rsi_vals[-1]
    momentum  = min(100, max(-100, (float(cl[-1]) - float(cl[0])) / (float(cl[0]) + 0.01) * 100 * 5
                             + (rsi_cur - 50) * 0.5))

    return {
        "trend":      trend,
        "signals":    signals[:5],
        "momentum":   round(momentum, 1),
        "rsi":        round(rsi_cur, 1),
        "volume_ratio": round(vol_ratio, 2),
    }

def analyze_vwap(cl, vwap_vals):
    if not vwap_vals or len(cl) == 0:
        return {"position": "NEUTRAL", "bias": "NEUTRAL", "distance_pct": 0, "signals": []}
    cur   = float(cl[-1])
    vwap  = vwap_vals[-1]
    dist  = (cur - vwap) / (vwap + 0.01) * 100
    pos   = "ABOVE" if cur > vwap else "BELOW"
    bias  = "BULLISH" if pos == "ABOVE" else "BEARISH"
    signals = []
    if len(cl) >= 4 and len(vwap_vals) >= 4:
        was_below = float(cl[-4]) < vwap_vals[-4]
        now_above = cur > vwap
        if was_below and now_above:
            signals.append("VWAP reclaim — strong bullish signal")
        if not was_below and not now_above:
            signals.append("VWAP breakdown — bearish signal")
    if abs(dist) > 2:
        signals.append(f"Extended {abs(dist):.1f}% {'above' if dist > 0 else 'below'} VWAP — mean-reversion risk")
    return {"position": pos, "bias": bias, "distance_pct": round(dist, 2), "signals": signals}

def analyze_option_chain_data(oc_data, spot):
    """Analyse ATM ±7 strikes."""
    if not oc_data:
        return {"bias": "NEUTRAL", "signals": [], "pcr": 0,
                "ce_oi_change": 0, "pe_oi_change": 0,
                "max_ce_oi_strike": 0, "max_pe_oi_strike": 0}

    tot_ce_oi = tot_pe_oi = tot_ce_ch = tot_pe_ch = 0
    max_ce = max_pe = 0
    mc_strike = mp_strike = 0
    signals = []

    for row in oc_data:
        strike = row.get("strike_price", 0)
        if spot > 0 and abs(strike - spot) > spot * 0.08:
            continue
        ce = row.get("call_options", {}).get("market_data", {})
        pe = row.get("put_options",  {}).get("market_data", {})
        ce_oi  = ce.get("oi", 0);  pe_oi  = pe.get("oi", 0)
        ce_pre = ce.get("prev_oi", 0); pe_pre = pe.get("prev_oi", 0)
        tot_ce_oi += ce_oi;  tot_pe_oi += pe_oi
        tot_ce_ch += ce_oi - ce_pre
        tot_pe_ch += pe_oi - pe_pre
        if ce_oi > max_ce: max_ce = ce_oi; mc_strike = strike
        if pe_oi > max_pe: max_pe = pe_oi; mp_strike = strike

    pcr  = tot_pe_oi / (tot_ce_oi + 1)
    bias = "NEUTRAL"
    if tot_pe_ch > 0 and tot_ce_ch <= 0:
        bias = "BULLISH"; signals.append("PE writing + CE unwinding → Bullish OI setup")
    elif tot_ce_ch > 0 and tot_pe_ch <= 0:
        bias = "BEARISH"; signals.append("CE writing + PE unwinding → Bearish OI setup")
    elif tot_pe_ch > abs(tot_ce_ch) * 1.3:
        bias = "BULLISH"; signals.append("Strong PE writing → Support building")
    elif tot_ce_ch > abs(tot_pe_ch) * 1.3:
        bias = "BEARISH"; signals.append("Strong CE writing → Resistance building")

    if pcr > 1.4:   signals.append(f"High PCR {pcr:.2f} → Bullish bias")
    elif pcr < 0.7: signals.append(f"Low PCR {pcr:.2f} → Bearish bias")
    if mc_strike:   signals.append(f"Max CE OI at {mc_strike} → Resistance zone")
    if mp_strike:   signals.append(f"Max PE OI at {mp_strike} → Support zone")

    return {"bias": bias, "signals": signals[:4], "pcr": round(pcr, 2),
            "ce_oi_change": tot_ce_ch, "pe_oi_change": tot_pe_ch,
            "max_ce_oi_strike": mc_strike, "max_pe_oi_strike": mp_strike}

# ─── Composite Scoring ────────────────────────────────────────────────────────
def score_stock(symbol, arrays, ltp, prev_close, oc_analysis):
    """Score 0–100. Returns full dict or None."""
    cl = arrays["close"]; hi = arrays["high"]; lo = arrays["low"]
    op = arrays["open"];  vo = arrays["volume"]
    n  = len(cl)
    if n < 5:
        return None

    pa         = analyze_price_action(op, hi, lo, cl, vo)
    vwap_vals  = compute_vwap(hi, lo, cl, vo)
    vwap_an    = analyze_vwap(cl, vwap_vals)
    supports, resistances = detect_sr_levels(hi, lo, cl, vo)
    smc        = detect_smc(op, hi, lo, cl, vo)
    atr_vals   = compute_atr(hi, lo, cl)
    atr_cur    = atr_vals[-1] if atr_vals else 0
    atr_pct    = atr_cur / (float(cl[-1]) + 0.01) * 100

    cur_price  = float(cl[-1])
    day_chg    = (cur_price - float(prev_close)) / (float(prev_close) + 0.01) * 100 if prev_close else 0
    vol_ratio  = pa["volume_ratio"]
    rsi        = pa["rsi"]

    # ── Sub-scores ──
    # Momentum (0-25): based on % change and RSI
    mom_raw    = abs(day_chg) * 3
    mom_score  = min(25, mom_raw)

    # VWAP (0-20)
    vwap_score = 20 if vwap_an["bias"] == pa["trend"] else (10 if pa["trend"] == "NEUTRAL" else 4)

    # Volume (0-20)
    vol_score  = min(20, vol_ratio * 7)

    # RSI (0-15): sweet-spot scoring
    if pa["trend"] == "BULLISH":
        rsi_score = 15 if 50 < rsi < 75 else (8 if 40 < rsi <= 80 else 3)
    elif pa["trend"] == "BEARISH":
        rsi_score = 15 if 25 < rsi < 50 else (8 if 20 < rsi <= 60 else 3)
    else:
        rsi_score = 5

    # OI/Options (0-15)
    oi_score = 0
    if oc_analysis:
        if oc_analysis["bias"] == pa["trend"] and pa["trend"] != "NEUTRAL":
            oi_score = 15
        elif oc_analysis["bias"] != "NEUTRAL":
            oi_score = 7

    # Breakout prob (0-5)
    bp = 0
    if resistances and pa["trend"] == "BULLISH":
        nr = min(resistances, key=lambda r: abs(r["price"] - cur_price))
        d  = (nr["price"] - cur_price) / (cur_price + 0.01)
        if   d < 0.003: bp = 5 if nr.get("weakening") else 4
        elif d < 0.008: bp = 3
    elif supports and pa["trend"] == "BEARISH":
        ns = min(supports, key=lambda s: abs(s["price"] - cur_price))
        d  = (cur_price - ns["price"]) / (cur_price + 0.01)
        if   d < 0.003: bp = 5 if ns.get("weakening") else 4
        elif d < 0.008: bp = 3

    total  = mom_score + vwap_score + vol_score + rsi_score + oi_score + bp
    conf   = "HIGH" if total > 62 else ("MEDIUM" if total > 40 else "LOW")
    bias   = pa["trend"]

    # Override neutral with VWAP+OI if both agree
    if bias == "NEUTRAL":
        if vwap_an["bias"] == "BULLISH" and oc_analysis and oc_analysis["bias"] == "BULLISH":
            bias = "BULLISH"
        elif vwap_an["bias"] == "BEARISH" and oc_analysis and oc_analysis["bias"] == "BEARISH":
            bias = "BEARISH"

    return {
        "symbol":          symbol,
        "ltp":             round(cur_price, 2),
        "change_pct":      round(day_chg, 2),
        "bias":            bias,
        "confidence":      conf,
        "total_score":     round(total, 1),
        "momentum_score":  round(mom_score, 1),
        "momentum_value":  pa["momentum"],
        "volume_ratio":    round(vol_ratio, 2),
        "volume_score":    round(vol_score, 1),
        "rsi":             round(rsi, 1),
        "rsi_score":       round(rsi_score, 1),
        "vwap_bias":       vwap_an["bias"],
        "vwap_score":      round(vwap_score, 1),
        "vwap_distance":   vwap_an["distance_pct"],
        "oi_bias":         oc_analysis["bias"] if oc_analysis else "N/A",
        "oi_score":        round(oi_score, 1),
        "breakout_probability": round(bp * 20, 1),
        "atr_pct":         round(atr_pct, 2),
        "supports":        supports,
        "resistances":     resistances,
        "smc_patterns":    smc,
        "price_action":    pa,
        "vwap_analysis":   vwap_an,
        "oc_analysis":     oc_analysis or {},
        "vwap_values":     vwap_vals,
    }

def make_trade(score):
    if not score or score["confidence"] == "LOW":
        return None
    ltp  = score["ltp"]
    atr  = ltp * score["atr_pct"] / 100
    if atr < 0.5:
        atr = ltp * 0.005  # minimum 0.5%

    if score["bias"] == "BULLISH":
        entry = ltp; sl = round(ltp - atr * 1.5, 2)
        t1    = round(ltp + atr * 2, 2); t2 = round(ltp + atr * 3.5, 2)
        direction = "BUY"
    elif score["bias"] == "BEARISH":
        entry = ltp; sl = round(ltp + atr * 1.5, 2)
        t1    = round(ltp - atr * 2, 2); t2 = round(ltp - atr * 3.5, 2)
        direction = "SELL"
    else:
        return None

    risk   = abs(entry - sl)
    reward = abs(t1 - entry)
    rr     = round(reward / (risk + 0.01), 1)

    reasons = []
    if score["price_action"]["trend"] == score["bias"]:
        reasons.append(f"{score['bias'].capitalize()} price action trend confirmed")
    if score["vwap_bias"] == score["bias"]:
        reasons.append("VWAP alignment supports direction")
    if score["volume_ratio"] > 1.5:
        reasons.append(f"Strong volume: {score['volume_ratio']}x average")
    if score.get("oc_analysis", {}).get("bias") == score["bias"]:
        reasons.append("Option chain OI confirms direction")
    reasons += score["price_action"].get("signals", [])[:3]
    oc_sigs = score.get("oc_analysis", {}).get("signals", [])[:2]
    reasons += oc_sigs

    total_score = score["total_score"]
    quality = "A+" if total_score > 75 else ("A" if total_score > 60 else "B")

    return {
        "symbol":    score["symbol"], "direction": direction,
        "bias":      score["bias"],   "entry":     round(entry, 2),
        "stoploss":  sl,              "target1":   t1,
        "target2":   t2,              "rr_ratio":  rr,
        "confidence": score["confidence"],
        "quality":   quality,
        "score":     total_score,
        "reasons":   reasons[:6],
        "timestamp": datetime.now().strftime("%H:%M:%S"),
    }

def make_alerts(symbol, score, prev=None):
    alerts, now = [], datetime.now().strftime("%H:%M:%S")
    for r in score.get("resistances", []):
        if r.get("weakening"):
            alerts.append({"time": now, "symbol": symbol, "severity": "warning",
                "message": f"{symbol} ⚠ Resistance weakening at ₹{r['price']:.1f} — breakout probability increasing"})
    for s in score.get("supports", []):
        if s.get("weakening"):
            alerts.append({"time": now, "symbol": symbol, "severity": "warning",
                "message": f"{symbol} ⚠ Support weakening at ₹{s['price']:.1f} — downside risk increasing"})
    if abs(score["momentum_value"]) > 50:
        d = "bullish" if score["momentum_value"] > 0 else "bearish"
        alerts.append({"time": now, "symbol": symbol, "severity": "info",
            "message": f"{symbol} 🔥 Strong {d} momentum ({score['momentum_value']:.0f})"})
    if score["volume_ratio"] > 2.5:
        alerts.append({"time": now, "symbol": symbol, "severity": "info",
            "message": f"{symbol} 📊 Volume spike: {score['volume_ratio']}x average"})
    if score["breakout_probability"] > 60:
        alerts.append({"time": now, "symbol": symbol, "severity": "success",
            "message": f"{symbol} 🚀 Breakout probability high ({score['breakout_probability']}%)"})
    for p in score.get("smc_patterns", []):
        sev = "success" if "BULL" in p["type"] else "danger"
        alerts.append({"time": now, "symbol": symbol, "severity": sev,
            "message": f"{symbol} [{p['type']}] {p['description']}"})
    if prev:
        if score["total_score"] < prev.get("total_score", 100) * 0.7:
            alerts.append({"time": now, "symbol": symbol, "severity": "warning",
                "message": f"{symbol} ⚠ Setup weakening — score dropped to {score['total_score']}"})
    return alerts

# ─── Scanner ──────────────────────────────────────────────────────────────────
def scan_single_stock(symbol, inst_key, ltp_map, ohlc_map):
    """Scan one stock. Returns score dict or None."""
    try:
        ltp       = ltp_map.get(inst_key, 0)
        ohlc_info = ohlc_map.get(inst_key, {})
        prev_close = ohlc_info.get("cp", ltp)

        # Fetch 1-min intraday candles
        candles = fetch_intraday_candles(inst_key, "1minute")
        if not candles or len(candles) < 8:
            print(f"[SCAN] {symbol}: only {len(candles)} candles, skipping")
            return None

        arrays, chart = candles_to_arrays(candles)
        if arrays is None or len(arrays["close"]) < 8:
            return None

        # Use real LTP if available, else last candle close
        real_ltp = ltp if ltp > 0 else float(arrays["close"][-1])

        # Option chain (best effort, skip if fails)
        oc_an = {"bias": "NEUTRAL", "signals": [], "pcr": 0,
                 "ce_oi_change": 0, "pe_oi_change": 0,
                 "max_ce_oi_strike": 0, "max_pe_oi_strike": 0}
        try:
            expiries = fetch_option_expiries(inst_key)
            if expiries:
                oc_data = fetch_option_chain(inst_key, expiries[0])
                if oc_data:
                    oc_an = analyze_option_chain_data(oc_data, real_ltp)
        except Exception as oe:
            pass   # option chain optional

        sc = score_stock(symbol, arrays, real_ltp, prev_close, oc_an)
        if sc:
            sc["ltp"] = real_ltp
            # Store full data
            stock_data[symbol] = {
                "score":       sc,
                "chart_data":  chart,
                "last_update": datetime.now().strftime("%H:%M:%S"),
            }
        return sc

    except Exception as e:
        print(f"[SCAN] {symbol} error: {e}")
        traceback.print_exc()
        return None

def run_scanner_cycle():
    global scanner_results, trade_suggestions, alerts_log

    if not ACCESS_TOKEN:
        return

    t0 = time.time()
    print(f"\n[SCANNER] ══ Starting cycle {datetime.now().strftime('%H:%M:%S')} ══")

    symbols      = list(FNO_STOCKS.items())
    all_inst_keys = [v for _, v in symbols]

    # ── Step 1: batch-fetch LTP & OHLC for all stocks ──
    print(f"[SCANNER] Fetching LTP for {len(all_inst_keys)} stocks …")
    ltp_map  = fetch_ltp_batch(all_inst_keys)
    print(f"[SCANNER] Got LTP for {len(ltp_map)} instruments")

    print(f"[SCANNER] Fetching OHLC …")
    ohlc_map = fetch_ohlc_batch(all_inst_keys)
    print(f"[SCANNER] Got OHLC for {len(ohlc_map)} instruments")

    # ── Step 2: scan each stock (threaded) ──
    all_scores = []
    lock       = threading.Lock()

    def worker(sym, key):
        sc = scan_single_stock(sym, key, ltp_map, ohlc_map)
        if sc:
            with lock:
                all_scores.append(sc)
                prev = stock_data.get(sym, {}).get("score")
                new_al = make_alerts(sym, sc, prev)
                alerts_log[:] = (new_al + alerts_log)[:100]

    threads = []
    for sym, key in symbols:
        t = threading.Thread(target=worker, args=(sym, key), daemon=True)
        threads.append(t)
        t.start()
        time.sleep(0.05)   # gentle rate-limit: 20 req/s

    for t in threads:
        t.join(timeout=20)

    print(f"[SCANNER] Scored {len(all_scores)} / {len(symbols)} stocks in {time.time()-t0:.1f}s")

    if not all_scores:
        print("[SCANNER] ⚠ No scores produced — check candle API responses above")
        return

    # ── Step 3: rank & categorise ──
    bullish = sorted([s for s in all_scores if s["bias"] == "BULLISH"],
                     key=lambda x: x["total_score"], reverse=True)
    bearish = sorted([s for s in all_scores if s["bias"] == "BEARISH"],
                     key=lambda x: x["total_score"], reverse=True)
    avoid   = sorted([s for s in all_scores if s["bias"] == "NEUTRAL" or s["total_score"] < 30],
                     key=lambda x: x["total_score"])

    scanner_results = {
        "bullish": bullish[:15],
        "bearish": bearish[:15],
        "avoid":   avoid[:10],
    }

    # ── Step 4: trade suggestions ──
    candidate_trades = []
    for s in sorted((bullish[:8] + bearish[:8]), key=lambda x: x["total_score"], reverse=True):
        tr = make_trade(s)
        if tr:
            candidate_trades.append(tr)
    trade_suggestions = sorted(candidate_trades, key=lambda x: x["score"], reverse=True)[:10]

    print(f"[SCANNER] Bullish={len(bullish)} Bearish={len(bearish)} Avoid={len(avoid)} Trades={len(trade_suggestions)}")

    # ── Step 5: push to frontend via socketio ──
    try:
        socketio.emit("scanner_update", {
            "bullish":   bullish[:15],
            "bearish":   bearish[:15],
            "avoid":     avoid[:10],
            "timestamp": datetime.now().strftime("%H:%M:%S"),
        })
        socketio.emit("trades_update",  trade_suggestions)
        socketio.emit("alerts_update",  alerts_log[:30])
    except Exception as e:
        print(f"[SCANNER] emit error: {e}")

def fetch_indices():
    global index_data
    try:
        keys = list(INDEX_KEYS.values())
        ltp  = fetch_ltp_batch(keys)
        for name, key in INDEX_KEYS.items():
            if key in ltp:
                index_data[name] = {"ltp": ltp[key]}
        if index_data:
            socketio.emit("index_update", index_data)
            print(f"[INDEX] {index_data}")
    except Exception as e:
        print(f"[INDEX] error: {e}")

def scanner_loop():
    global SCANNER_RUNNING
    while SCANNER_RUNNING:
        try:
            fetch_indices()
            run_scanner_cycle()
        except Exception as e:
            print(f"[LOOP] error: {e}")
            traceback.print_exc()
        # Wait 90 s between cycles (candle data updates every minute)
        for _ in range(90):
            if not SCANNER_RUNNING:
                break
            time.sleep(1)
    print("[SCANNER] Loop stopped.")

# ─── Flask Routes ──────────────────────────────────────────────────────────────
@app.route("/")
def serve_index():
    return send_from_directory(".", "index.html")

@app.route("/api/connect", methods=["POST"])
def api_connect():
    global ACCESS_TOKEN, IS_CONNECTED, SCANNER_RUNNING
    token = (request.json or {}).get("token", "").strip()
    if not token:
        return jsonify({"status": "error", "message": "Token required"}), 400

    # Validate token
    test = requests.get(
        f"{BASE_URL}/market-quote/ltp",
        params={"instrument_key": "NSE_INDEX|Nifty 50"},
        headers={"Accept": "application/json", "Authorization": f"Bearer {token}"},
        timeout=10
    )
    print(f"[AUTH] validation status: {test.status_code}  body: {test.text[:300]}")

    if test.status_code not in (200, 429):   # 429 = rate limit (still valid token)
        return jsonify({"status": "error",
                        "message": f"Token invalid: HTTP {test.status_code} — {test.text[:200]}"}), 401

    ACCESS_TOKEN  = token
    IS_CONNECTED  = True

    if not SCANNER_RUNNING:
        SCANNER_RUNNING = True
        threading.Thread(target=scanner_loop, daemon=True).start()

    return jsonify({"status": "success", "message": "Connected — scanner starting"})

@app.route("/api/disconnect", methods=["POST"])
def api_disconnect():
    global ACCESS_TOKEN, IS_CONNECTED, SCANNER_RUNNING
    ACCESS_TOKEN = None; IS_CONNECTED = False; SCANNER_RUNNING = False
    return jsonify({"status": "success"})

@app.route("/api/status")
def api_status():
    now = datetime.now()
    h, m, wd = now.hour, now.minute, now.weekday()
    cur  = h * 60 + m
    mopen = wd < 5 and (9 * 60 + 15) <= cur <= (15 * 60 + 30)
    return jsonify({"connected": IS_CONNECTED, "market_open": mopen,
                    "scanner_running": SCANNER_RUNNING,
                    "stocks_tracked": len(stock_data),
                    "time": now.strftime("%H:%M:%S")})

@app.route("/api/scanner")
def api_scanner():
    return jsonify(scanner_results)

@app.route("/api/trades")
def api_trades():
    return jsonify(trade_suggestions)

@app.route("/api/alerts")
def api_alerts():
    return jsonify(alerts_log[:50])

@app.route("/api/indices")
def api_indices():
    return jsonify(index_data)

@app.route("/api/stock/<symbol>")
def api_stock(symbol):
    symbol = symbol.upper()
    if symbol not in FNO_STOCKS:
        return jsonify({"error": "Not in F&O universe"}), 404
    if not ACCESS_TOKEN:
        return jsonify({"error": "Not connected"}), 401

    if symbol in stock_data:
        sd = stock_data[symbol]
        return jsonify({"symbol": symbol, "score": sd.get("score"),
                        "chart_data": sd.get("chart_data"),
                        "last_update": sd.get("last_update")})

    # On-demand scan
    inst_key = FNO_STOCKS[symbol]
    ltp_map  = fetch_ltp_batch([inst_key])
    ohlc_map = fetch_ohlc_batch([inst_key])
    sc = scan_single_stock(symbol, inst_key, ltp_map, ohlc_map)
    if sc and symbol in stock_data:
        sd = stock_data[symbol]
        return jsonify({"symbol": symbol, "score": sd.get("score"),
                        "chart_data": sd.get("chart_data"),
                        "last_update": sd.get("last_update")})
    return jsonify({"error": "No data available"}), 404

@app.route("/api/stock/<symbol>/candles/<interval>")
def api_candles(symbol, interval):
    symbol = symbol.upper()
    if symbol not in FNO_STOCKS:
        return jsonify({"error": "Not in F&O universe"}), 404
    if not ACCESS_TOKEN:
        return jsonify({"error": "Not connected"}), 401

    inst_key = FNO_STOCKS[symbol]

    # Upstox intraday candles are safest in 1-minute mode. Build higher timeframes ourselves.
    base_candles = fetch_intraday_candles(inst_key, "1minute")
    if not base_candles:
        return jsonify({"error": "No candle data"}), 404

    if interval == "3m":
        candles = aggregate_candles(base_candles, 3)
    elif interval == "5m":
        candles = aggregate_candles(base_candles, 5)
    elif interval == "15m":
        candles = aggregate_candles(base_candles, 15)
    else:
        candles = base_candles

    arrays, chart = candles_to_arrays(candles)
    if arrays is None:
        return jsonify({"error": "Unable to build chart data"}), 404

    vwap  = compute_vwap(arrays["high"], arrays["low"], arrays["close"], arrays["volume"])
    sup, res = detect_sr_levels(arrays["high"], arrays["low"], arrays["close"], arrays["volume"])

    vwap_series = [{"time": chart[i]["time"], "value": vwap[i]}
                   for i in range(min(len(vwap), len(chart)))]

    day_ohlc = fetch_ohlc_batch([inst_key]).get(inst_key, {})
    prev_day_high = day_ohlc.get("high", 0)
    prev_day_low = day_ohlc.get("low", 0)
    prev_close = day_ohlc.get("cp", 0)

    return jsonify({
        "chart_data": chart,
        "vwap": vwap_series,
        "supports": sup,
        "resistances": res,
        "prev_day_high": prev_day_high,
        "prev_day_low": prev_day_low,
        "prev_close": prev_close,
        "timeframe": interval,
    })

# ─── Socket.IO ─────────────────────────────────────────────────────────────────
@socketio.on("connect")
def on_connect():
    print("[WS] client connected")
    emit("connection_status", {"connected": IS_CONNECTED})
    if scanner_results["bullish"] or scanner_results["bearish"]:
        emit("scanner_update", scanner_results)
    if trade_suggestions:
        emit("trades_update", trade_suggestions)
    if alerts_log:
        emit("alerts_update", alerts_log[:30])
    if index_data:
        emit("index_update", index_data)

@socketio.on("disconnect")
def on_disconnect():
    print("[WS] client disconnected")

@socketio.on("select_stock")
def on_select(data):
    sym = data.get("symbol", "").upper()
    if sym in stock_data:
        sd = stock_data[sym]
        emit("stock_detail", {"symbol": sym, "score": sd.get("score"),
                              "chart_data": sd.get("chart_data"),
                              "last_update": sd.get("last_update")})

# ─── Main ──────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 60)
    print("  F&O STOCK INTELLIGENCE PLATFORM")
    print("  http://localhost:5000")
    print("=" * 60)
    socketio.run(app, host="0.0.0.0", port=5000, debug=False, allow_unsafe_werkzeug=True)
