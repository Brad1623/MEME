"""
macro_watch.py — 매크로 지표 스캐너 + 텔레그램 알림 (정보용, 매매 필터 아님)

지표: 실질·명목금리(미 재무부 10년) · 기대인플레(FRED T10YIE, 실패 시 명목−실질)
      달러(DXY) · 금 · 구리 · 구리/금 비율 · 순유동성(WALCL − TGA − RRP)

동작
- start(send): 자체 스레드가 10분마다 tick → KST MACRO_HOUR(기본 8시) 이후 하루 1회 실행
- 아침 브리핑 1통 + 국면 전환(2회 연속 확인) + 큰 변화(진입 시 1회, 절반 이하로 돌아오면 재무장)
- 상태는 Upstash 키 macro:state 1개, 하루 1회만 저장 (실패 시 메모리)

환경변수
- MACRO_ALERT=0          끄기
- MACRO_HOUR=8           실행 시각(KST)
- MACRO_CONFIRM=2        국면 전환 확인 횟수(일)
- FRED_API_KEY           선택. 없으면 fredgraph CSV 사용
- (FR_)UPSTASH_REDIS_REST_URL / TOKEN  (funding_bot과 같은 DB)
- (FR_)TELEGRAM_BOT_TOKEN / CHAT_ID  (send 함수를 넘기지 않을 때만 사용)

빌드 2026-12-02b
"""
import csv
import io
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutTimeout
from datetime import datetime, timedelta, timezone

import requests

BUILD = "2026-12-02b"
KST = timezone(timedelta(hours=9))
UA = {"User-Agent": "Mozilla/5.0 (macro_watch)"}
TIMEOUT = 8   # gunicorn 기본 타임아웃(30초) 안에 /macro/test가 끝나도록
STATE_KEY = "macro:state"
STALE_DAYS = 7

# ── 기준값 (검증한 값이 아니라 초기값. 결과를 보고 자주 바꾸지 말 것) ──
T = {
    "real_bp": 10,      # 실질금리 20영업일 변화
    "bei_bp": 10,       # 기대인플레 20영업일 변화
    "dxy_pct": 1.0,     # 국면 판별용 달러 변화
    "cg_pct": 3.0,      # 국면 판별용 구리/금 변화
    "big_dxy": 2.0,     # 큰 변화 알림: 달러 20일
    "big_cg": 5.0,      # 큰 변화 알림: 구리/금 20일
    "big_liq": 200.0,   # 큰 변화 알림: 순유동성 4주 ($B)
}

REGIME_DESC = {
    "유동성 확대형": "실질금리·달러 하락 + 경기 기대 유지 → 위험자산에 우호적",
    "침체 공포형": "실질금리 하락이지만 구리 약세/달러 강세 → 안전자산 쏠림, 위험자산 주의",
    "긴축형": "실질금리 상승(물가 기대는 오르지 않음) → 달러 강세, 금·성장주·코인 압박",
    "인플레형": "기대인플레 상승, 실질금리 보합 → 금·구리 등 실물자산 우호",
    "혼합/보합": "뚜렷한 방향 없음",
}
REGIME_ICON = {"유동성 확대형": "🟢", "침체 공포형": "🟠", "긴축형": "🔴", "인플레형": "🟡", "혼합/보합": "⚪"}

_mem = {"state": None}
_lock = threading.Lock()
_run_lock = threading.Lock()   # tick 중복 실행 방지


# ───────────────────────── 데이터 수집 ─────────────────────────
def parse_fred_csv(text):
    """fredgraph CSV → [(date, float)] (결측 '.' 제외)"""
    out = []
    rdr = csv.reader(io.StringIO(text))
    next(rdr, None)
    for row in rdr:
        if len(row) < 2 or row[1] in (".", ""):
            continue
        try:
            out.append((row[0], float(row[1])))
        except ValueError:
            continue
    return out


FRED_UA = {"User-Agent": "signal-bot/1.0"}
FRED_TIMEOUT = (5, 12)     # (연결, 읽기)
DEADLINE = 90              # 수집 전체 상한(초). 백그라운드 실행이라 웹 타임아웃과 무관


def fetch_fred(series, keep=200):
    """fredgraph CSV 1회 → (API 키 있으면) API."""
    try:
        r = requests.get(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series}",
                         headers=FRED_UA, timeout=FRED_TIMEOUT)
        r.raise_for_status()
        out = parse_fred_csv(r.text)
        if out:
            return out[-keep:]
        err = "빈 응답"
    except Exception as e:  # noqa: BLE001
        err = type(e).__name__ + ": " + str(e)[:80]
    key = os.getenv("FRED_API_KEY")
    if key:
        start = (datetime.now(KST) - timedelta(days=keep + 120)).strftime("%Y-%m-%d")
        r = requests.get("https://api.stlouisfed.org/fred/series/observations",
                         params={"series_id": series, "api_key": key, "file_type": "json",
                                 "observation_start": start}, timeout=FRED_TIMEOUT)
        r.raise_for_status()
        return [(o["date"], float(o["value"])) for o in r.json()["observations"] if o["value"] not in (".", "")]
    raise RuntimeError(err)


# 미 재무부 공식 금리 (키 불필요) — 실질금리(TIPS 10년)·명목금리(10년)
TSY_URL = ("https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
           "daily-treasury-rates.csv/{y}/all?type={t}&field_tdr_date_value={y}&page&_format=csv")
TSY_TYPE = {"real": "daily_treasury_real_yield_curve", "nom": "daily_treasury_yield_curve"}


def parse_tsy_csv(text, col="10 yr"):
    """재무부 CSV(최신→과거, MM/DD/YYYY) → [(YYYY-MM-DD, float)] 과거→최신."""
    out = []
    for row in csv.DictReader(io.StringIO(text.lstrip("\ufeff"))):
        key = next((k for k in row if k and k.strip().lower() == col), None)
        dkey = next((k for k in row if k and k.strip().lower() == "date"), None)
        if not key or not dkey:
            continue
        try:
            d = datetime.strptime(row[dkey].strip(), "%m/%d/%Y").strftime("%Y-%m-%d")
            out.append((d, float(row[key])))
        except (ValueError, TypeError):
            continue
    return sorted(set(out))


_tsy_cache = {}   # (kind, year) → (받은 시각, rows)


def _tsy_year(kind, yr, ttl):
    hit = _tsy_cache.get((kind, yr))
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    r = requests.get(TSY_URL.format(y=yr, t=TSY_TYPE[kind]), headers=UA, timeout=(5, 20))
    r.raise_for_status()
    rows = parse_tsy_csv(r.text)
    if not rows:
        raise RuntimeError(f"재무부 {kind} {yr} 빈 응답")
    _tsy_cache[(kind, yr)] = (time.time(), rows)
    return rows


def fetch_tsy(kind):
    """올해(1시간 캐시) + 지난해(24시간 캐시, 실패해도 무시)."""
    y = datetime.now(KST).year
    rows = list(_tsy_year(kind, y, 3600))
    try:
        rows = _tsy_year(kind, y - 1, 86400) + rows
    except Exception:  # noqa: BLE001
        pass
    if len(rows) <= 21:
        raise RuntimeError(f"재무부 {kind} 데이터 부족({len(rows)}행)")
    return sorted(set(rows))


def parse_yahoo(js):
    res = js["chart"]["result"][0]
    ts = res["timestamp"]
    cl = res["indicators"]["quote"][0]["close"]
    out = []
    for t, c in zip(ts, cl):
        if c is None:
            continue
        d = datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d")
        if out and out[-1][0] == d:
            out[-1] = (d, float(c))
        else:
            out.append((d, float(c)))
    return out


def parse_stooq(text):
    out = []
    rdr = csv.DictReader(io.StringIO(text))
    for row in rdr:
        try:
            out.append((row["Date"], float(row["Close"])))
        except (KeyError, ValueError):
            continue
    return out


MARKET = {  # 이름: (야후 심볼, 스투크 심볼)
    "dxy": ("DX-Y.NYB", "dx.f"),
    "gold": ("GC=F", "gc.f"),
    "copper": ("HG=F", "hg.f"),
}


def fetch_market(name):
    """야후 → 실패하면 스투크. (series, source) 반환"""
    ysym, ssym = MARKET[name]
    errs = []
    try:
        r = requests.get(
            f"https://query1.finance.yahoo.com/v8/finance/chart/{ysym}",
            params={"range": "6mo", "interval": "1d"},
            headers=UA,
            timeout=TIMEOUT,
        )
        r.raise_for_status()
        s = parse_yahoo(r.json())
        if len(s) > 25:
            return s, "yahoo"
        errs.append("yahoo: 데이터 부족")
    except Exception as e:  # noqa: BLE001
        errs.append(f"yahoo: {e}")
    try:
        r = requests.get(f"https://stooq.com/q/d/l/?s={ssym}&i=d", headers=UA, timeout=TIMEOUT)
        r.raise_for_status()
        s = parse_stooq(r.text)[-140:]
        if len(s) > 25:
            return s, "stooq"
        errs.append("stooq: 데이터 부족")
    except Exception as e:  # noqa: BLE001
        errs.append(f"stooq: {e}")
    raise RuntimeError(" / ".join(errs))


# ───────────────────────── 계산 ─────────────────────────
def _days_old(date_str, today=None):
    today = today or datetime.now(KST).date()
    return (today - datetime.strptime(date_str, "%Y-%m-%d").date()).days


def change(series, n=20, pct=False):
    """마지막 값과 n개 전 값의 차이. pct면 %, 아니면 원 단위."""
    if len(series) <= n:
        return None
    a, b = series[-n - 1][1], series[-1][1]
    if pct:
        return (b / a - 1) * 100 if a else None
    return b - a


def ratio_series(num, den):
    dm = dict(den)
    return [(d, v / dm[d]) for d, v in num if d in dm and dm[d]]


def net_liquidity(walcl, tga, rrp):
    """WALCL(백만$) − TGA(백만$) − RRP(십억$) → 십억$, WALCL 주간 날짜 기준.
    TGA·RRP는 해당 날짜 이전 최신값을 사용."""
    def asof(series, d):
        v = None
        for sd, sv in series:
            if sd <= d:
                v = sv
            else:
                break
        return v

    out = []
    for d, w in walcl:
        t, r = asof(tga, d), asof(rrp, d)
        if t is None or r is None:
            continue
        out.append((d, w / 1000.0 - t / 1000.0 - r))
    return out


def classify(m):
    """m: real_bp, bei_bp, dxy_pct, cg_pct, gold_pct, copper_pct, liq_b (None 허용)"""
    g = lambda k: m.get(k)  # noqa: E731
    r, b, d, cg, liq = g("real_bp"), g("bei_bp"), g("dxy_pct"), g("cg_pct"), g("liq_b")
    if r is None:
        return "혼합/보합"
    if r <= -T["real_bp"]:
        if d is not None and d <= -T["dxy_pct"] and ((cg is not None and cg >= 0) or (liq is not None and liq > 0)):
            return "유동성 확대형"
        if (cg is not None and cg <= -T["cg_pct"]) or (d is not None and d >= T["dxy_pct"] and b is not None and b <= -T["bei_bp"]):
            return "침체 공포형"
        return "혼합/보합"
    if r >= T["real_bp"] and (b is None or b < T["bei_bp"]):
        return "긴축형"
    if b is not None and b >= T["bei_bp"] and r < T["real_bp"]:
        if (g("gold_pct") or 0) > 0 or (g("copper_pct") or 0) > 0:
            return "인플레형"
    return "혼합/보합"


def collect():
    """모든 지표 수집. 실패·지연된 지표는 None + errors에 기록."""
    snap = {"time": datetime.now(KST).strftime("%Y-%m-%d %H:%M"), "values": {}, "m": {}, "errors": {},
            "src": {}, "range": {}}
    v, m, err = snap["values"], snap["m"], snap["errors"]

    def fresh(name, s):
        if not s:
            err[name] = "데이터 없음"
            return False
        age = _days_old(s[-1][0])
        if age > STALE_DAYS and name not in ("walcl",):
            err[name] = f"{age}일 지연"
            return False
        return True

    t0 = time.time()
    left = lambda: max(0.5, DEADLINE - (time.time() - t0))  # noqa: E731
    ex = ThreadPoolExecutor(max_workers=5)
    fut_m = {n: ex.submit(fetch_market, n) for n in MARKET}
    fut_t = {k: ex.submit(fetch_tsy, k) for k in ("real", "nom")}

    # FRED는 한 줄로(동시 요청 금지) 별도 스레드에서. 상한 넘으면 남은 건 건너뜀
    fred, fred_err = {}, {}
    fred_ids = [("bei", "T10YIE"), ("walcl", "WALCL"), ("tga", "WTREGEN"), ("rrp", "RRPONTSYD"),
                ("real_f", "DFII10"), ("nom_f", "DGS10")]   # 뒤 2개: 재무부 실패 시 백업

    def chain():
        for k, sid in fred_ids:
            if time.time() - t0 > DEADLINE - 3:
                fred_err[k] = "시간 초과로 건너뜀"
                continue
            try:
                fred[k] = fetch_fred(sid)
            except Exception as e:  # noqa: BLE001
                fred_err[k] = str(e)[:160]

    th = threading.Thread(target=chain, daemon=True, name="macro_fred")
    th.start()

    rates = {}
    for k, f in fut_t.items():
        try:
            rates[k] = f.result(timeout=left())
            snap["src"][k] = "treasury"
        except FutTimeout:
            err[k] = "재무부 시간 초과"
        except Exception as e:  # noqa: BLE001
            err[k] = "재무부: " + str(e)[:140]
    th.join(timeout=left())
    got = dict(fred)
    got.update(rates)
    for k in ("real", "nom"):                 # 재무부 실패 → FRED 값으로 대체
        if k not in got and f"{k}_f" in got:
            got[k] = got[f"{k}_f"]
            snap["src"][k] = "fred(백업)"
            err[k + "_재무부"] = err.pop(k, "실패")
    for k, _ in fred_ids:
        if k.endswith("_f"):
            continue
        if k not in got:
            err[k] = fred_err.get(k, "FRED 시간 초과")
    if "bei" in got:
        snap["src"]["bei"] = "fred"
    elif "real" in got and "nom" in got:      # FRED 실패 시 명목 − 실질로 계산
        rm = dict(got["real"])
        got["bei"] = [(d, val - rm[d]) for d, val in got["nom"] if d in rm]
        snap["src"]["bei"] = "계산(명목−실질)"
        err.pop("bei", None)
    fred = got

    for key, mk in [("real", "real_bp"), ("bei", "bei_bp"), ("nom", "nom_bp")]:
        ser = fred.get(key)
        if ser and fresh(key, ser):
            v[key] = (ser[-1][0], round(ser[-1][1], 3))
            yr = ser[-252:]
            if len(yr) > 100:
                lo, hi = min(x for _, x in yr), max(x for _, x in yr)
                snap.setdefault("range", {})[key] = (round(lo, 2), round(hi, 2))
            c = change(ser, 20)
            m[mk] = None if c is None else round(c * 100, 1)

    mk_series = {}
    for name in MARKET:
        try:
            s, src = fut_m[name].result(timeout=left())
            snap["src"][name] = src
            if fresh(name, s):
                mk_series[name] = s
                v[name] = (s[-1][0], round(s[-1][1], 3))
                c = change(s, 20, pct=True)
                m[f"{name}_pct"] = None if c is None else round(c, 2)
        except FutTimeout:
            err[name] = "시간 초과"
        except Exception as e:  # noqa: BLE001
            err[name] = str(e)[:160]
    ex.shutdown(wait=False)

    if "gold" in mk_series and "copper" in mk_series:
        cg = ratio_series(mk_series["copper"], mk_series["gold"])
        if len(cg) > 20:
            v["cu_au"] = (cg[-1][0], round(cg[-1][1] * 1000, 4))  # 구리($/lb)/금($/oz) ×1000
            m["cg_pct"] = round(change(cg, 20, pct=True), 2)

    if all(k in fred for k in ("walcl", "tga", "rrp")):
        nl = net_liquidity(fred["walcl"], fred["tga"], fred["rrp"])
        if len(nl) > 4 and _days_old(nl[-1][0]) <= 14:
            v["liq"] = (nl[-1][0], round(nl[-1][1], 1))
            m["liq_b"] = round(change(nl, 4), 1)
        else:
            err["liq"] = "순유동성 계산 불가/지연"

    snap["regime_raw"] = classify(m)
    return snap


# ───────────────────────── 상태 저장 ─────────────────────────
def _redis():
    url = os.getenv("FR_UPSTASH_REDIS_REST_URL") or os.getenv("UPSTASH_REDIS_REST_URL")
    tok = os.getenv("FR_UPSTASH_REDIS_REST_TOKEN") or os.getenv("UPSTASH_REDIS_REST_TOKEN")
    return (url.rstrip("/"), tok) if url and tok else None


def load_state():
    with _lock:
        if _mem["state"] is not None:
            return _mem["state"]
        st, mode = None, "메모리"
        rc = _redis()
        if rc:
            try:
                r = requests.post(rc[0], json=["GET", STATE_KEY], headers={"Authorization": f"Bearer {rc[1]}"}, timeout=10)
                res = r.json().get("result")
                st = json.loads(res) if res else None
                mode = "Upstash"
            except Exception:  # noqa: BLE001
                pass
        st = st or {}
        st.setdefault("flags", {})
        st["_mode"] = mode
        _mem["state"] = st
        return st


def save_state(st):
    with _lock:
        _mem["state"] = st
        rc = _redis()
        if not rc:
            st["_mode"] = "메모리"
            return
        try:
            body = {k: v for k, v in st.items() if not k.startswith("_")}
            r = requests.post(rc[0], json=["SET", STATE_KEY, json.dumps(body, ensure_ascii=False)],
                              headers={"Authorization": f"Bearer {rc[1]}"}, timeout=10)
            st["_mode"] = "Upstash" if r.ok else "메모리"
        except Exception:  # noqa: BLE001
            st["_mode"] = "메모리"


# ───────────────────────── 알림 판단 ─────────────────────────
def update_regime(st, raw, confirm=None):
    """2회 연속 같은 국면이 나와야 확정. 확정 전환이면 (이전, 새) 반환."""
    confirm = confirm or int(os.getenv("MACRO_CONFIRM", "2"))
    cur = st.get("regime")
    if cur is None:
        st["regime"], st["pending"], st["pending_n"] = raw, None, 0
        return None
    if raw == cur:
        st["pending"], st["pending_n"] = None, 0
        return None
    if st.get("pending") == raw:
        st["pending_n"] = st.get("pending_n", 0) + 1
    else:
        st["pending"], st["pending_n"] = raw, 1
    if st["pending_n"] >= confirm:
        st["regime"], st["pending"], st["pending_n"] = raw, None, 0
        st["regime_since"] = datetime.now(KST).strftime("%Y-%m-%d")
        return (cur, raw)
    return None


BIG = [  # (지표키, 기준키, 이름, 단위)
    ("dxy_pct", "big_dxy", "달러(DXY) 20일", "%"),
    ("cg_pct", "big_cg", "구리/금 비율 20일", "%"),
    ("liq_b", "big_liq", "순유동성 4주", "$B"),
]


def big_moves(st, m):
    """기준 진입 시 1회 알림, 기준의 절반 안으로 돌아오면 재무장."""
    msgs, flags = [], st.setdefault("flags", {})
    for key, tk, name, unit in BIG:
        x, th = m.get(key), T[tk]
        if x is None:
            continue
        prev = flags.get(key, 0)  # 1 상방 / -1 하방 / 0 중립
        now = 1 if x >= th else -1 if x <= -th else prev
        if prev != 0 and abs(x) < th / 2:
            now = 0
        if now != 0 and now != prev:
            arrow = "🔺" if now > 0 else "🔻"
            msgs.append(f"{arrow} {name} {x:+.1f}{unit} (기준 ±{th:g}{unit})")
        flags[key] = now
    return msgs


# ───────────────────────── 메시지 ─────────────────────────
def _arrow(x, th):
    if x is None:
        return "—"
    return "▲" if x >= th else "▼" if x <= -th else ""


def _d(date_str):
    try:
        return datetime.strptime(date_str, "%Y-%m-%d").strftime("%m/%d")
    except (TypeError, ValueError):
        return "?"


WHAT = {
    "real": "물가를 뺀 '진짜' 금리(10년 TIPS)",
    "bei": "시장이 예상하는 앞으로 10년 평균 물가",
    "nom": "10년 국채 금리 = 실질금리 + 기대인플레",
    "dxy": "달러 가치. 강달러는 전 세계 돈줄을 조임",
    "gold": "이자 없는 안전자산. 실질금리와 반대로 가는 경향",
    "copper": "경기 체온계(Dr. Copper). 공장·건설·전력 수요",
    "cu_au": "경기 기대(구리) ÷ 안전 선호(금)",
    "liq": "연준 자산 − 재무부 계좌 − 역레포 = 시장에 풀린 돈",
}


def _now_txt(key, m):
    r, b, n = m.get("real_bp"), m.get("bei_bp"), m.get("nom_bp")
    x = {"real": r, "bei": b, "nom": n, "dxy": m.get("dxy_pct"), "gold": m.get("gold_pct"),
         "copper": m.get("copper_pct"), "cu_au": m.get("cg_pct"), "liq": m.get("liq_b")}[key]
    if x is None:
        return "데이터 없음"
    if key == "real":
        return ("오르는 중 → 돈이 비싸짐, 코인·성장주에 역풍" if x >= 10 else
                "내려가는 중 → 돈이 싸짐, 코인에 순풍(원인은 아래 지표로 확인)" if x <= -10 else "큰 변화 없음")
    if key == "bei":
        return ("물가 걱정 커지는 중 → 금·원자재에 우호적" if x >= 10 else
                "물가 기대 하락 → 인플레보다 성장 둔화·긴축 걱정이 큼" if x <= -10 else "안정적")
    if key == "nom":
        if r is not None and b is not None:
            comp = f"실질 {r:+.0f}bp, 기대인플레 {b:+.0f}bp"
            if abs(x) < 10 and r >= 10 and b <= -10:
                return f"겉은 보합, 속은 긴축 ({comp})"
            return comp
        return "상승" if x >= 10 else "하락" if x <= -10 else "보합"
    if key == "dxy":
        return ("강세 → 코인에 역풍" if x >= 1 else "약세 → 코인에 순풍" if x <= -1 else "보합")
    if key == "gold":
        if x <= -3:
            return "약세 — 실질금리 상승에 눌림" if (r or 0) >= 10 else "약세"
        return "강세 — 실질금리 하락 또는 불안 심리" if x >= 3 else "보합"
    if key == "copper":
        return ("강세 → 경기 기대 개선" if x >= 5 else "급락 → 경기 둔화 우려" if x <= -5 else "보합")
    if key == "cu_au":
        return ("상승 → 위험 선호(경기 낙관)" if x >= 3 else "하락 → 위험 회피(경기 비관)" if x <= -3 else "보합")
    if key == "liq":
        return ("증가 → 코인에 순풍" if x >= 100 else "감소 → 코인에 역풍" if x <= -100 else "큰 변화 없음")
    return ""


def winds(m):
    """코인 관점 역풍/순풍 (실질금리·달러·구리/금·순유동성 4개)."""
    head, tail = [], []
    rules = [("real_bp", 10, "실질금리↑", "실질금리↓"), ("dxy_pct", 1.0, "강달러", "약달러"),
             ("cg_pct", 3.0, None, None), ("liq_b", 100.0, "유동성↑", "유동성↓")]
    for k, th, up, dn in rules:
        x = m.get(k)
        if x is None:
            continue
        if k == "cg_pct":
            if x <= -th:
                head.append("구리/금↓")
            elif x >= th:
                tail.append("구리/금↑")
            continue
        if k == "liq_b":
            (tail if x >= th else head if x <= -th else []).append(up if x >= th else dn)
            continue
        if x >= th:
            head.append(up)
        elif x <= -th:
            tail.append(dn)
    return head, tail


def brief_text(snap, st):
    v, m, rg = snap["values"], snap["m"], snap.get("range", {})
    reg = st.get("regime", snap["regime_raw"])
    day = "월화수목금토일"[datetime.strptime(snap["time"][:10], "%Y-%m-%d").weekday()]
    L = [f"🌐 매크로 브리핑 {snap['time'][5:10].replace('-', '/')} ({day})",
         f"{REGIME_ICON.get(reg, '⚪')} 국면: {reg}" + (f" ({st['regime_since'][5:].replace('-', '/')}부터)"
                                                      if st.get("regime_since") else ""),
         f"{REGIME_DESC.get(reg, '')}"]
    if st.get("pending"):
        L.append(f"(전환 대기: {st['pending']} {st.get('pending_n', 0)}/2일)")

    MK = {"real": ("real_bp", 10, "bp"), "bei": ("bei_bp", 10, "bp"), "nom": ("nom_bp", 10, "bp"),
          "dxy": ("dxy_pct", 1.0, "%"), "gold": ("gold_pct", 3.0, "%"), "copper": ("copper_pct", 5.0, "%"),
          "cu_au": ("cg_pct", 3.0, "%"), "liq": ("liq_b", 100.0, "억$(4주)")}
    BIGK = {"dxy": T["big_dxy"], "cu_au": T["big_cg"], "liq": T["big_liq"]}

    def item(key, label, val):
        if key not in v:
            L.append(f"{label} — 데이터 없음")
            return
        mk, th, unit = MK[key]
        x = m.get(mk)
        if x is None:
            chg = ""
        elif unit == "bp":
            chg = f"{_arrow(x, th)}{abs(x):.0f}bp" if abs(x) >= th else f"{x:+.0f}bp"
        elif key == "liq":
            chg = f"{_arrow(x, th)}{abs(x) * 10:,.0f}{unit}" if abs(x) >= th else f"{x * 10:+,.0f}{unit}"
        else:
            chg = f"{_arrow(x, th)}{abs(x):.1f}%" if abs(x) >= th else f"{x:+.1f}%"
        w = " ⚠️" if key in BIGK and x is not None and abs(x) >= BIGK[key] else ""
        L.append(f"{label} {val}  {chg}{w}")
        L.append(f" └ {WHAT[key]}")
        L.append(f" └ 지금: {_now_txt(key, m)}")

    r = m.get("real_bp")
    rd = _d(v["real"][0]) if "real" in v else "?"
    L += ["", f"━ 금리 ({rd} 종가 · 20영업일 변화)"]
    item("real", "실질금리", f"{v['real'][1]:.2f}%" if "real" in v else "")
    if "real" in rg and "real" in v:
        lo, hi = rg["real"]
        pos = 0 if hi == lo else (v["real"][1] - lo) / (hi - lo) * 100
        top = 100 - pos
        zone = "고점권" if top <= 20 else "저점권" if top >= 80 else "중간"
        L.append(f" └ 1년 범위 {lo:.2f}~{hi:.2f}% · 위에서 {top:.0f}% 수준({zone})")
    if r is not None and r >= 10:
        L.append(" └ 신호봇 실질금리 필터 기준(+10bp) 이상 → 롱 신규 진입 차단 조건")
    item("bei", "기대인플레", f"{v['bei'][1]:.2f}%" if "bei" in v else "")
    item("nom", "명목금리", f"{v['nom'][1]:.2f}%" if "nom" in v else "")

    md = _d(v["dxy"][0]) if "dxy" in v else "?"
    L += ["", f"━ 달러·원자재 ({md} 기준 · 20일 변화)"]
    item("dxy", "달러", f"{v['dxy'][1]:.2f}" if "dxy" in v else "")
    item("gold", "금", f"{v['gold'][1]:,.0f}$" if "gold" in v else "")
    item("copper", "구리", f"{v['copper'][1]:.2f}$" if "copper" in v else "")
    item("cu_au", "구리/금", f"{v['cu_au'][1]:.2f}" if "cu_au" in v else "")

    L += ["", "━ 유동성 (주간)"]
    if "liq" in v:
        item("liq", "순유동성", f"{v['liq'][1] / 1000:.2f}조$")
    else:
        L.append("순유동성 — 데이터 없음 (FRED 응답 없음)")

    head, tail = winds(m)
    L += ["", "━ 코인 관점"]
    L.append(f"역풍 {len(head)} · 순풍 {len(tail)}"
             + (f"  (역풍: {', '.join(head)})" if head else "") + (f"  (순풍: {', '.join(tail)})" if tail else ""))
    if len(head) >= 3:
        L.append("→ 매크로가 롱에 불리. 롱 신호는 크기를 줄이거나 관망")
    elif len(tail) >= 3:
        L.append("→ 매크로 순풍. 롱 신호에 우호적인 환경")
    else:
        L.append("→ 엇갈림. 매크로보다 개별 신호 위주로")
    L += ["", "⚠️ = 큰 변화 기준 초과 · 정보용, 매매 필터 아님"]
    if snap["errors"]:
        k0 = next(iter(snap["errors"]))
        L.append("누락: " + ", ".join(snap["errors"].keys()) + f" ({k0}: {snap['errors'][k0][:50]})")
    return "\n".join(L)


# ───────────────────────── 실행 ─────────────────────────
def default_send(text):
    tok = os.getenv("FR_TELEGRAM_BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN")
    chat = os.getenv("FR_TELEGRAM_CHAT_ID") or os.getenv("TELEGRAM_CHAT_ID")
    if not tok or not chat:
        print("[macro] 텔레그램 설정 없음:\n" + text)
        return False
    r = requests.post(f"https://api.telegram.org/bot{tok}/sendMessage",
                      json={"chat_id": chat, "text": text, "disable_web_page_preview": True}, timeout=10)
    return r.ok


def run(send=None, force=False):
    """수집 → 국면 갱신 → 알림 → 저장. 하루 1회 가드(force로 무시)."""
    send = send or default_send
    st = load_state()
    today = datetime.now(KST).strftime("%Y-%m-%d")
    if not force and st.get("last_run") == today:
        return {"skipped": True}
    snap = collect()
    if "real" not in snap["values"]:
        # 핵심(실질금리) 없으면 브리핑 보류 → 다음 시간 재시도. 3번째 실패에만 경고 1회.
        st["_fail"] = st.get("_fail", 0) + 1
        st["last_fail"] = {"time": snap["time"], "errors": snap["errors"], "count": st["_fail"]}
        if st["_fail"] in (1, 3):
            save_state(st)                    # 웹 화면(/macro/status)에서 사유 확인용
        if st["_fail"] == 3:
            detail = "\n".join(f"- {k}: {str(v)[:90]}" for k, v in list(snap["errors"].items())[:4])
            send("⚠️ 매크로 데이터 수집 3회 실패 (10분마다 재시도 중)\n" + detail)
        return {"skipped": False, "failed": True, "errors": snap["errors"]}
    st["_fail"] = 0
    st.pop("last_fail", None)
    switched = update_regime(st, snap["regime_raw"])
    moves = big_moves(st, snap["m"])
    send(brief_text(snap, st))
    if switched:
        a, b = switched
        send(f"{REGIME_ICON.get(b, '⚪')} 매크로 국면 전환: {a} → {b}\n{REGIME_DESC.get(b, '')}")
    if moves:
        send("📊 매크로 큰 변화\n" + "\n".join(moves))
    st["last_run"] = today
    st["last"] = {"time": snap["time"], "m": snap["m"], "values": snap["values"],
                  "errors": snap["errors"], "src": snap["src"], "raw": snap["regime_raw"]}
    save_state(st)
    return {"skipped": False, "regime": st.get("regime"), "switched": switched, "moves": moves}


def tick(send=None, now=None):
    """funding_bot 매시 사이클에서 호출. MACRO_HOUR(KST) 이후 하루 1회
    (재배포·수집 실패로 놓치면 다음 시간에 자동으로 다시 시도)."""
    if os.getenv("MACRO_ALERT", "1") == "0":
        return None
    now = now or datetime.now(KST)
    if now.hour < int(os.getenv("MACRO_HOUR", "8")):
        return None
    if not _run_lock.acquire(blocking=False):
        return None
    try:
        return run(send)
    except Exception as e:  # noqa: BLE001  매크로 실패가 신호봇을 멈추면 안 됨
        print(f"[macro] 실행 실패: {e}")
        return {"error": str(e)}
    finally:
        _run_lock.release()


_sched = {"started": False, "last_tick": None}


def start(send=None, every=600):
    """신호봇과 독립된 스케줄러 스레드. 10분마다 tick (하루 1회 가드는 run 안에서)."""
    if _sched["started"]:
        return
    _sched["started"] = True
    _sched["pid"] = os.getpid()

    def loop():
        time.sleep(30)
        while True:
            _sched["last_tick"] = datetime.now(KST).strftime("%m/%d %H:%M")
            try:
                tick(send)
            except Exception as e:  # noqa: BLE001
                print(f"[macro] tick 오류: {e}")
            time.sleep(every)

    threading.Thread(target=loop, daemon=True, name="macro_sched").start()
    print("[macro] 스케줄러 시작")


# ───────────────────────── Flask 라우트 ─────────────────────────
def register(app, send=None):
    from flask import jsonify, request

    @app.route("/macro/status")
    def macro_status():
        st = load_state()
        other = _sched.get("pid") not in (None, os.getpid())
        if other:                              # 백그라운드 스레드가 다른 프로세스에서 도는 경우
            with _lock:
                _mem["state"] = None
            st = load_state()
        return jsonify({
            "빌드": BUILD,
            "켜짐": os.getenv("MACRO_ALERT", "1") != "0",
            "저장": f"{st.get('_mode', '메모리')} 저장 중",
            "국면": st.get("regime"), "국면 시작": st.get("regime_since"),
            "전환 대기": st.get("pending"), "대기 횟수": st.get("pending_n", 0),
            "큰 변화 상태": st.get("flags", {}),
            "마지막 실행": st.get("last_run"), "마지막 실패": st.get("last_fail"),
            "스케줄러": ({"주의": "백그라운드는 다른 프로세스에서 실행 중 — 위 값은 Upstash 기록 기준"}
                     if other else _sched),
            "마지막 값": st.get("last"),
            "기준값": T,
        })

    def _authed():
        key = os.getenv("MACRO_KEY")
        return not key or request.args.get("key") == key

    _test = {"running": False, "at": None, "result": None}

    def _do_test(do_send):
        try:
            snap = collect()
            if do_send:
                (send or default_send)(brief_text(snap, {"regime": snap["regime_raw"]}))
            _test["result"] = {"빌드": BUILD, "점검 시각": snap["time"], "국면(원시)": snap["regime_raw"],
                               "출처": snap["src"], "값": snap["values"], "변화": snap["m"],
                               "오류": snap["errors"], "텔레그램 발송": do_send}
        except Exception as e:  # noqa: BLE001
            _test["result"] = {"빌드": BUILD, "점검 실패": str(e)[:300]}
        finally:
            _test["at"] = datetime.now(KST)
            _test["running"] = False

    @app.route("/macro/test")
    def macro_test():
        """수집 점검(백그라운드). 열면 점검 시작 → 30~60초 뒤 새로고침하면 결과.
        ?send=1&key=…이면 결과 브리핑을 텔레그램으로도 보냄(상태 저장 안 함)."""
        do_send = request.args.get("send") == "1" and _authed()
        fresh_result = _test["at"] and (datetime.now(KST) - _test["at"]).total_seconds() < 120
        if _test["running"]:
            return jsonify({"상태": "점검 중… 30초 뒤 새로고침하세요", "빌드": BUILD})
        if fresh_result and not do_send:
            return jsonify(_test["result"])
        _test["running"] = True
        threading.Thread(target=_do_test, args=(do_send,), daemon=True, name="macro_test").start()
        return jsonify({"상태": "점검 시작 — 30~60초 뒤 새로고침하면 결과가 나옵니다", "빌드": BUILD,
                        "텔레그램 발송": do_send})

    @app.route("/macro/run")
    def macro_run():
        """수동 실행. ?force=1이면 오늘 이미 돌았어도 다시 실행. MACRO_KEY 설정 시 ?key= 필요."""
        if not _authed():
            return jsonify({"error": "key 필요"}), 403
        force = request.args.get("force") == "1"
        threading.Thread(target=lambda: run(send, force=force), daemon=True, name="macro_run").start()
        return jsonify({"상태": "실행 시작 — 1분 안에 텔레그램 확인", "force": force})

    return app
