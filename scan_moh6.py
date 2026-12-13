#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MOH6 — استراتيجية محمد 6 (4H) — Binance Spot USDT فقط
=====================================================

الشروط (الوضع الافتراضي `downtrend`):
  1) ترند هابط: آخر شمعة حمراء (Close < Open) هي آخر شمعة في الهبوط
     - إغلاقها عند قاع الفترة (آخر 6 شموع) بسماحية 0.5%
     - والهبوط في الفترة ≥ 0.5%
  2) الشمعة الخضراء: Close > Open
  3) تقفل فوق هاي شمعة الهبوط بالكامل: Close > Prev High
  4) ساحبة سيولة منها: Low < Prev Low (كسر اللو بالذيل) — إلزامي افتراضيًا

الفلتر مرن:
  --trend-mode downtrend|prev_red|ema20|ema50|off
  --sweep-mode low|mark
  --lookback 6 --min-drop-pct 0.5 --near-low-tol-pct 0.5
"""
import argparse
import csv
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import ta

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

BASE_URL = os.environ.get("BINANCE_BASE", "https://data-api.binance.vision")
USER_AGENT = "moh6-scan/1.0 (+https://github.com)"
MAX_WORKERS = int(os.environ.get("MOH6_WORKERS", "10"))
OUT_FILE = "moh6_matches.csv"
TIMEOUT = 25


def http_json(path, retries=4):
    url = BASE_URL + path
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as e:
            last_err = e
            time.sleep(1 + attempt * 2)
    raise last_err


def get_symbols():
    info = http_json("/api/v3/exchangeInfo")
    return sorted(
        s["symbol"]
        for s in info.get("symbols", [])
        if s.get("status") == "TRADING"
        and s.get("isSpotTradingAllowed") is True
        and s.get("quoteAsset") == "USDT"
        and ta.is_plain_usdt(s["symbol"])
    )


def get_klines(symbol, interval, limit):
    return http_json(
        "/api/v3/klines?"
        + urllib.parse.urlencode({"symbol": symbol, "interval": interval, "limit": limit})
    )


def closed_only(rows, now_ms):
    return [k for k in rows if int(k[6]) < now_ms]


def fnum(v):
    try:
        return float(v)
    except Exception:
        return 0.0


def scan_symbol(
    symbol,
    now_ms,
    trend_mode="downtrend",
    sweep_mode="low",
    engulf=False,
    lookback=6,
    min_drop_pct=0.5,
    near_low_tol_pct=0.5,
):
    try:
        rows = closed_only(get_klines(symbol, "4h", 210), now_ms)
        if len(rows) < 30:
            return None

        prev, last = rows[-2], rows[-1]
        po, ph, pl, pc = (fnum(prev[i]) for i in (1, 2, 3, 4))
        o, h, l, c = (fnum(last[i]) for i in (1, 2, 3, 4))
        if o <= 0 or po <= 0:
            return None

        before = [fnum(k[4]) for k in rows[:-1]]
        ema20_before = ta.ema(before, 20)
        ema50_before = ta.ema(before, 50)
        trend_chg_6 = (
            ((before[-1] - before[-7]) / before[-7] * 100)
            if len(before) >= 7 and before[-7]
            else 0.0
        )

        bullish = c > o
        prev_red = pc < po
        close_above_prev_high = c > ph
        swept_low = l < pl
        engulf_ok = o <= min(po, pc) if engulf else True

        # --- ترند هابط: آخر شمعة حمراء هي فعلاً آخر شمعة في الهبوط ---
        lb = before[-lookback:] if len(before) >= lookback else before
        low_close = min(lb) if lb else pc
        down_leg_pct = ((pc - lb[0]) / lb[0] * 100) if lb and lb[0] else 0.0
        last_red_at_bottom = (
            prev_red
            and low_close > 0
            and pc <= low_close * (1 + near_low_tol_pct / 100.0)
        )
        down_leg_ok = down_leg_pct <= -min_drop_pct

        if trend_mode == "downtrend":
            trend_ok = last_red_at_bottom and down_leg_ok
        elif trend_mode == "prev_red":
            trend_ok = prev_red
        elif trend_mode == "ema20":
            trend_ok = before[-1] < ema20_before
        elif trend_mode == "ema50":
            trend_ok = before[-1] < ema50_before
        else:
            trend_ok = True

        if sweep_mode == "low":
            sweep_ok = swept_low
        else:
            sweep_ok = True

        if not (bullish and close_above_prev_high and trend_ok and sweep_ok and engulf_ok):
            return None

        open_time = datetime.fromtimestamp(int(last[0]) / 1000, tz=timezone.utc)
        return {
            "symbol": symbol,
            "candle_date_utc": open_time.strftime("%Y-%m-%d %H:%M"),
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "change_pct": round(((c - o) / o) * 100, 2) if o else 0.0,
            "prev_open": po,
            "prev_close": pc,
            "prev_high": ph,
            "prev_low": pl,
            "prev_red": prev_red,
            "engulf_ok": engulf_ok,
            "swept_prev_low": swept_low,
            "smc_sweep": bool(swept_low),
            "last_red_at_bottom": bool(last_red_at_bottom),
            "down_leg_pct": round(down_leg_pct, 2),
            "swept_pct": round(((pl - l) / pl) * 100, 2) if pl else 0.0,
            "trend_ema20": round(ema20_before, 12),
            "trend_chg_6": round(trend_chg_6, 2),
            "quote_volume": fnum(last[7]),
        }
    except Exception as e:
        print(f"WARN {symbol}: {e}", flush=True)
        return None


def make_plan(entry, swing_low, atr_val):
    if entry <= 0:
        return {}
    a = atr_val if atr_val > 0 else entry * 0.02
    a = min(a, entry * 0.08)
    stop = min(swing_low, entry - 1.0 * a) * 0.998 if swing_low > 0 else entry - 1.5 * a
    if stop >= entry:
        stop = entry - 1.5 * a
    risk = entry - stop
    tp1 = entry + 2.0 * a
    tp2 = entry + 4.0 * a
    rr = ((tp1 - entry) / risk) if risk > 0 else 0.0
    return {
        "entry": round(entry, 12),
        "stop": round(stop, 12),
        "tp1": round(tp1, 12),
        "tp2": round(tp2, 12),
        "rr": round(rr, 2),
        "risk_pct": round((risk / entry) * 100, 2) if entry else 0.0,
    }


def enrich(m, now_ms):
    m["ta_score"] = 0
    m["ta_stars"] = ""
    m["ta_priority"] = "-"
    m["ta_reasons"] = ""
    m["rsi"] = 0.0
    m["atr_pct"] = 0.0
    m.update(make_plan(m["close"], m["low"], 0.0))
    try:
        rows4 = closed_only(get_klines(m["symbol"], "4h", 210), now_ms)
        rows1d = closed_only(get_klines(m["symbol"], "1d", 210), now_ms)
        info = ta.technical_score(rows4, rows1d)
        if not info:
            return m
        m.update(
            {
                "ta_score": info["score"],
                "ta_stars": info["stars"],
                "ta_priority": info["priority"],
                "ta_reasons": " | ".join(info["reasons"][:4]),
                "rsi": info["rsi"],
                "atr_pct": info["atr_pct"],
            }
        )
        m.update(make_plan(m["close"], m["low"], info.get("atr", 0.0)))
    except Exception as e:
        print(f"WARN ta {m['symbol']}: {e}", flush=True)
    return m


def btc_view(now_ms):
    try:
        h4 = closed_only(get_klines("BTCUSDT", "4h", 210), now_ms)
        d = closed_only(get_klines("BTCUSDT", "1d", 60), now_ms)
        c4 = [fnum(k[4]) for k in h4]
        cd = [fnum(k[4]) for k in d]
        e50 = ta.ema(c4, 50)
        e200 = ta.ema(c4, 200)
        e50d = ta.ema(cd, 50)
        chg4 = ((c4[-1] - c4[-2]) / c4[-2] * 100) if len(c4) >= 2 and c4[-2] else 0.0
        return {
            "price": c4[-1],
            "h4_trend": "صاعد" if e50 > e200 else "هابط",
            "daily_above": cd[-1] > e50d,
            "chg4": round(chg4, 2),
        }
    except Exception:
        return None


def btc_line(v):
    if not v:
        return "₿ BTC: تعذر جلب البيانات"
    return (
        f"₿ BTC: {v['price']:,.0f}$ | 4H {v['h4_trend']} ({v['chg4']:+.2f}%) | "
        f"1D {'فوق' if v['daily_above'] else 'تحت'} EMA50"
    )


def send_telegram(token, chat_id, text, limit=3900):
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    chunks, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > limit:
            if cur:
                chunks.append(cur)
            cur = line
        else:
            cur = f"{cur}\n{line}" if cur else line
    if cur:
        chunks.append(cur)
    for i, chunk in enumerate(chunks):
        payload = json.dumps(
            {"chat_id": str(chat_id), "text": chunk, "disable_web_page_preview": True}
        ).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=payload,
            headers={"Content-Type": "application/json; charset=utf-8"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        if not body.get("ok"):
            raise RuntimeError(f"Telegram error: {body}")
        print(f"TELEGRAM_CHUNK {i + 1}/{len(chunks)} sent", flush=True)
    return len(chunks)


def build_message(matches, trend_mode, sweep_mode, btc=None, engulf=False):
    candle = matches[0]["candle_date_utc"] if matches else "-"
    now_txt = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    high = sum(1 for m in matches if m.get("ta_score", 0) >= 70)
    mid = sum(1 for m in matches if 50 <= m.get("ta_score", 0) < 70)
    sweeps = sum(1 for m in matches if m.get("smc_sweep"))
    lines = [
        "🟢 استراتيجية محمد 6 — 4 ساعات",
        f"📅 الشمعة: {candle} UTC | فحص: {now_txt}",
        f"✅ العدد: {len(matches)} | ⭐⭐⭐ عالية: {high} | ⭐⭐ متوسطة: {mid} | 💧 سحب: {sweeps}",
        f"⚙️ TrendMode {trend_mode} | SweepMode {sweep_mode} | Binance Spot USDT فقط",
        "🕯 شمعة خضراء بعد آخر شمعة حمراء في ترند هابط، مقفولة فوق هايها وساحبة لوها",
        "──────────────",
    ]
    if not matches:
        lines.append("مفيش إشارات على الشمعة دي.")
    else:
        for i, m in enumerate(matches, start=1):
            mark = "💧 " if m.get("smc_sweep") else ""
            lines.append(
                f"{i}) {mark}{m.get('ta_stars','')} {m['symbol']} | {m['close']:g} | "
                f"{m['change_pct']:+.2f}% | تقييم {m.get('ta_score',0)}"
            )
            lines.append(
                f"   هبوط الترند {m.get('down_leg_pct',0):+.2f}% | سحب اللو {m.get('swept_pct',0):.2f}%"
            )
            lines.append(
                f"   دخول {ta.fmt_price(m['entry'])} | ستوب {ta.fmt_price(m['stop'])} | "
                f"هدف1 {ta.fmt_price(m['tp1'])} | هدف2 {ta.fmt_price(m['tp2'])} | RR {m['rr']:.1f}"
            )
    lines.append("──────────────")
    lines.append(btc_line(btc))
    return "\n".join(lines)


def main():
    p = argparse.ArgumentParser(description="MOH6 4H scanner")
    p.add_argument("--no-telegram", action="store_true")
    p.add_argument(
        "--trend-mode",
        choices=["downtrend", "prev_red", "ema20", "ema50", "off"],
        default="downtrend",
        help=(
            "downtrend (افتراضي) = آخر شمعة حمراء في نهاية ترند هابط | "
            "prev_red = الشمعة السابقة حمراء بس | ema20/ema50 | off"
        ),
    )
    p.add_argument(
        "--sweep-mode",
        choices=["low", "mark"],
        default="low",
        help="low (افتراضي) = سحب لو الشمعة السابقة إلزامي | mark = علامة بس",
    )
    p.add_argument("--engulf", action="store_true", help="يشترط Open تحت جسم الشمعة السابقة")
    p.add_argument("--lookback", type=int, default=6, help="عدد شموع قياس الترند الهابط")
    p.add_argument("--min-drop-pct", type=float, default=0.5, help="أقل نسبة هبوط في الترند")
    p.add_argument(
        "--near-low-tol-pct",
        type=float,
        default=0.5,
        help="سماحية اعتبار آخر شمعة حمراء عند قاع الترند (%)",
    )
    args = p.parse_args()

    now_ms = int(time.time() * 1000)
    symbols = get_symbols()
    print(
        f"TOTAL_USDT_SPOT={len(symbols)} TREND={args.trend_mode} "
        f"SWEEP={args.sweep_mode} ENGULF={args.engulf} "
        f"LOOKBACK={args.lookback} MINDROP={args.min_drop_pct}",
        flush=True,
    )

    matches, done = [], 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {
            pool.submit(
                scan_symbol,
                s,
                now_ms,
                args.trend_mode,
                args.sweep_mode,
                args.engulf,
                args.lookback,
                args.min_drop_pct,
                args.near_low_tol_pct,
            ): s
            for s in symbols
        }
        for fut in as_completed(futures):
            done += 1
            res = fut.result()
            if res:
                matches.append(res)
            if done % 100 == 0:
                print(f"PROGRESS {done}/{len(symbols)} matches={len(matches)}", flush=True)

    with ThreadPoolExecutor(max_workers=max(2, min(8, len(matches) or 1))) as pool:
        list(pool.map(lambda m: enrich(m, now_ms), matches))

    matches.sort(
        key=lambda m: (m.get("ta_score", 0), m.get("swept_pct", 0), m["quote_volume"]),
        reverse=True,
    )

    fields = [
        "symbol", "candle_date_utc", "open", "high", "low", "close", "change_pct",
        "prev_open", "prev_close", "prev_high", "prev_low", "prev_red", "engulf_ok",
        "swept_prev_low", "smc_sweep", "last_red_at_bottom", "down_leg_pct", "swept_pct",
        "trend_ema20", "trend_chg_6", "quote_volume",
        "ta_score", "ta_priority", "ta_stars", "ta_reasons", "rsi", "atr_pct",
        "entry", "stop", "tp1", "tp2", "rr",
    ]
    with open(OUT_FILE, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(matches)

    print(f"RESULT_COUNT={len(matches)} SAVED={OUT_FILE}", flush=True)
    for m in matches:
        print(
            f"MATCH: {m['symbol']} | {m['candle_date_utc']} | close={m['close']:g} | "
            f"score={m.get('ta_score',0)} | sweep={'Y' if m.get('smc_sweep') else 'N'} | "
            f"down={m.get('down_leg_pct',0):+.2f}% swept={m.get('swept_pct',0):.2f}% | "
            f"entry={m['entry']:g} stop={m['stop']:g} tp1={m['tp1']:g} tp2={m['tp2']:g}",
            flush=True,
        )

    if args.no_telegram:
        print("TELEGRAM_SKIPPED=flag", flush=True)
        return 0

    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("TELEGRAM_SKIPPED=missing_secrets", flush=True)
        return 1

    try:
        send_telegram(
            token,
            chat_id,
            build_message(
                matches, args.trend_mode, args.sweep_mode, btc_view(now_ms), args.engulf
            ),
        )
        print("TELEGRAM_SENT=True", flush=True)
        return 0
    except Exception as e:
        print(f"TELEGRAM_ERROR={e}", flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
