"""TIMS (Torn Item Market Stocks) collector.
Polls live Torn item-market listings, smooths each reading with the previous one, and stores per-item history
(site/data/history/<id>.csv), a snapshot with derived metrics (latest.csv) and 7-day bar data (spark.json).
Usage: python collector.py            collect (skips if a collection ran in the last 12 min, unless FORCE=true)
       python collector.py rebuild    recompute latest.csv/spark.json from stored history, no API calls"""
import json, math, os, sys, time
from pathlib import Path
import pandas as pd, requests

KEY, BASE = os.environ.get("TORN_API_KEY"), "https://api.torn.com/v2"
DATA = Path("site/data"); HIST = DATA / "history"; STATE = DATA / "pending.json"
EXCLUDED = {"Weapon", "Armor", "Primary", "Secondary", "Melee", "Defensive", "Clothing", "Collectible"}
MAX_SAMPLE, PACE = 100, 0.7                      # PACE: seconds between API requests
MIN_GAP, PAIR_MAX_GAP, RAW_DAYS = 12 * 60, 3600, 14
SPARK_BARS, SPARK_STEP = 56, 3 * 3600            # card charts: 56 bars of 3h = 7 days
HCOLS = ["ts", "low", "mean", "median", "high", "supply", "cost10", "cost50", "cost100", "market_value"]
INT_COLS = {"supply", "cost10", "cost50", "cost100"}

def get(path, **params):
    for _ in range(4):
        data = requests.get(f"{BASE}/{path}", params={**params, "key": KEY}, timeout=20).json()
        err = data.get("error")
        if not err: return data
        if err.get("code") != 5: raise RuntimeError(err)
        time.sleep(30)                           # code 5 = too many requests
    raise RuntimeError("rate limit retries exhausted")

def tradeable_items():
    from collections import Counter
    items = get("torn/items")["items"]
    if isinstance(items, dict): items = [{**v, "id": int(k)} for k, v in items.items()]
    print("item types:", dict(Counter(i.get("type") for i in items)))
    return [i for i in items if i.get("type") not in EXCLUDED]

def stats(listings):
    """Sample = cheapest listings until 10% of the units on sale (max 100); the listing crossing the target is included."""
    listings = sorted(listings, key=lambda l: l["price"])
    supply = sum(l["amount"] for l in listings)
    target = min(MAX_SAMPLE, max(1, supply // 10))
    rows, n = [], 0
    for l in listings:
        rows.append((l["price"], l["amount"])); n += l["amount"]
        if n >= target: break
    mean = sum(p * a for p, a in rows) / n
    cum, median = 0, rows[-1][0]
    for p, a in rows:
        cum += a
        if cum >= n / 2: median = p; break
    def cost(k):                                 # price to buy the k cheapest units
        left, total = k, 0
        for l in listings:
            take = min(l["amount"], left); total += l["price"] * take; left -= take
            if not left: return total
    return dict(low=rows[0][0], mean=round(mean, 2), median=median, high=rows[-1][0],
                supply=supply, cost10=cost(10), cost50=cost(50), cost100=cost(100))

def smooth(first, second):
    """Combine two consecutive snapshots; low/high take the conservative side so one-reading extremes are rejected."""
    result = {"ts": round((first["ts"] + second["ts"]) / 2)}
    for col in HCOLS[1:]:
        values = [float(v) for v in (first.get(col), second.get(col)) if v is not None and not pd.isna(v)]
        if not values: result[col] = None
        elif col == "low": result[col] = max(values)
        elif col == "high": result[col] = min(values)
        else:
            avg = sum(values) / len(values)
            result[col] = int(math.floor(avg + 0.5)) if col in INT_COLS else round(avg, 2)
    if result["low"] is not None and result["high"] is not None and result["low"] > result["high"]:
        result["low"], result["high"] = (round((first[c] + second[c]) / 2, 2) for c in ("low", "high"))
    return result

def read_state():
    if not STATE.exists(): return None
    state = json.loads(STATE.read_text())
    return state if isinstance(state.get("items"), dict) and "ts" in state else None

def write_state(items, now):
    STATE.write_text(json.dumps({"ts": now, "items": items}, separators=(",", ":")))

def compact(df, now):
    """Keep every reading for RAW_DAYS; older days become one row holding the median of that day's readings."""
    cut = (now - RAW_DAYS * 86400) // 86400 * 86400     # whole UTC days only, so each day is summarised exactly once
    old, recent = df[df.ts < cut], df[df.ts >= cut]
    if old.empty: return df
    old = old.apply(pd.to_numeric, errors="coerce")
    daily = old.groupby(old.ts // 86400).median().round(2)
    daily["ts"] = daily["ts"].astype("int64")
    return pd.concat([daily[HCOLS], recent], ignore_index=True)

def derive(df):
    """Time-based metrics from the mean price only (the lowest price can be an anomaly)."""
    t, cur = df.ts.iloc[-1], df.iloc[-1]
    pct = lambda a, b: None if b is None or pd.isna(b) or b == 0 else round((a / b - 1) * 100, 2)
    ago = lambda h: (lambda s: s["mean"].iloc[-1] if len(s) else None)(df[df.ts <= t - h * 3600])
    week = df[df.ts >= t - 7 * 86400]["mean"]
    return dict(chg_24h=pct(cur["mean"], ago(24)), chg_7d=pct(cur["mean"], ago(168)), chg_30d=pct(cur["mean"], ago(720)),
                mean_vs_avg7=pct(cur["mean"], week.mean()),
                volatility_7d=round(week.std() / week.mean() * 100, 2) if len(week) > 2 else None)

def sparkline(df):
    """Last 7 days of mean price, one value per 3h bucket (the card charts draw bars between consecutive values)."""
    t = int(df.ts.iloc[-1]); w = df[df.ts > t - SPARK_BARS * SPARK_STEP]
    g = w.groupby((t - w.ts) // SPARK_STEP)["mean"].last()
    return [round(float(v), 2) for v in g.iloc[::-1]]

def summarize(it, df):
    row = {"id": int(it["id"]), "name": it["name"], "type": it.get("type"), **df.iloc[-1].to_dict(), **derive(df)}
    row["ts"] = int(row["ts"])
    return row, sparkline(df)

def write_outputs(latest, spark):
    pd.DataFrame(latest).to_csv(DATA / "latest.csv", index=False)
    (DATA / "spark.json").write_text(json.dumps(spark, separators=(",", ":")))

def mark_changed():                              # tells the workflow it has something to publish
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as f: f.write("changed=true\n")

def main():
    now, state = int(time.time()), read_state()
    if state and now - state["ts"] < MIN_GAP and os.environ.get("FORCE") != "true":
        print("collection ran recently, skipping"); return
    HIST.mkdir(parents=True, exist_ok=True)
    items, current = tradeable_items(), {}
    print(f"{len(items)} tradeable items", flush=True)
    for it in items:
        time.sleep(PACE)
        try:
            m = get(f"market/{it['id']}/itemmarket", limit=MAX_SAMPLE)["itemmarket"]
            if m.get("listings"):
                current[str(it["id"])] = {"ts": now, **stats(m["listings"]), "market_value": (m.get("item") or {}).get("average_price")}
        except Exception as e:
            print(f"skip {it['id']} {it.get('name')}: {e}")
    if not current: sys.exit("no listings fetched, keeping previous data")
    latest, spark = [], {}
    if state:                                    # first ever run only stores a reading to pair with the next one
        pair = now - state["ts"] <= PAIR_MAX_GAP
        for it in items:
            i = str(it["id"])
            if i not in current: continue
            snap = smooth(state["items"][i], current[i]) if pair and i in state["items"] else current[i]
            path = HIST / f"{i}.csv"
            old = pd.read_csv(path) if path.exists() else pd.DataFrame(columns=HCOLS)
            df = pd.DataFrame([snap], columns=HCOLS) if old.empty else pd.concat([old, pd.DataFrame([snap])], ignore_index=True)[HCOLS]
            df = compact(df, now); df.to_csv(path, index=False)
            row, spark[i] = summarize(it, df); latest.append(row)
        write_outputs(latest, spark)
        (DATA / "meta.json").write_text(json.dumps({"updated": now, "items": len(latest)}))
    write_state(current, now); mark_changed()
    print(f"saved {len(latest)} item readings")

def rebuild():
    latest, spark = [], {}
    for it in pd.read_csv(DATA / "latest.csv")[["id", "name", "type"]].to_dict("records"):
        p = HIST / f"{it['id']}.csv"
        if p.exists(): row, spark[str(it["id"])] = summarize(it, pd.read_csv(p)); latest.append(row)
    write_outputs(latest, spark); print(f"rebuilt {len(latest)} items")

if __name__ == "__main__":
    rebuild() if sys.argv[1:] == ["rebuild"] else main()
