"""
macro_watch.py — 매크로 지표 스캐너 + 텔레그램 알림 (정보용, 매매 필터 아님)

지표: 실질·명목금리(미 재무부 10년) · 기대인플레(FRED T10YIE, 실패 시 명목−실질)
      달러(DXY) · 금 · 구리 · 구리/금 비율 · 순유동성(WALCL − TGA − RRP)
      하이일드 금리차(FRED BAMLH0A0HYM2) · VIX · 장단기 금리차(10Y−3M, FRED T10Y3M)
      → 3축(금융 긴축 · 경기 · 유동성/위험선호) 투자 환경 평가 · BofA 순환도 위치 추정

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

빌드 2026-12-06b
"""
import csv
import io
import html
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutTimeout
from datetime import datetime, timedelta, timezone

import requests

BUILD = "2026-12-06b"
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
    "hy_bp": 25,        # 하이일드 금리차 20영업일 변화 (의미 있는 움직임)
    "big_hy": 50,       # 큰 변화 알림: 하이일드 금리차 20영업일
}

REGIME_DESC = {
    "유동성 확대형": "실질금리·달러 하락 + 경기 기대 유지 → 위험자산에 우호적",
    "침체 공포형": "실질금리 하락이지만 구리 약세/달러 강세 → 안전자산 쏠림, 위험자산 주의",
    "긴축형": "실질금리 상승(물가 기대는 오르지 않음) → 달러 강세, 금·성장주·코인 압박",
    "인플레형": "기대인플레 상승, 실질금리 보합 → 금·구리 등 실물자산 우호",
    "성장형": "실질금리·기대인플레 동반 상승 → 경기 기대 반영, 금리 부담은 있으나 위험자산 우호 가능",
    "혼합/보합": "뚜렷한 방향 없음",
}
REGIME_ICON = {"유동성 확대형": "🟢", "침체 공포형": "🟠", "긴축형": "🔴", "인플레형": "🟡",
               "성장형": "🟣", "혼합/보합": "⚪"}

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


def fetch_fred(series, keep=300):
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
TSY_URL2 = ("https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
            "daily-treasury-rates.csv/{y}/all?type={t}&field_tdr_date_value={y}")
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
    last = None
    for url in (TSY_URL, TSY_URL2):          # 주소 형식 변경(404) 대비 두 가지 시도
        try:
            r = requests.get(url.format(y=yr, t=TSY_TYPE[kind]), headers=UA, timeout=(5, 20))
            r.raise_for_status()
            break
        except Exception as e:  # noqa: BLE001
            last = e
    else:
        raise last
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
    "vix": ("^VIX", "vi.f"),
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
    """국면 판별 — 위에서부터 먼저 맞는 것 하나 (우선순위 고정).
    1 침체 공포형(신용 경색 우선) → 2 긴축형 → 3 성장형 → 4 인플레형 → 5 유동성 확대형 → 6 혼합/보합"""
    g = lambda k: m.get(k)  # noqa: E731
    r, b, d, cg, liq, hy = (g("real_bp"), g("bei_bp"), g("dxy_pct"), g("cg_pct"), g("liq_b"), g("hy_bp"))
    ge = lambda x, t: x is not None and x >= t    # noqa: E731
    le = lambda x, t: x is not None and x <= -t   # noqa: E731
    if r is None:
        return "혼합/보합"
    credit = ge(hy, T["big_hy"]) and le(cg, T["cg_pct"])                       # 신용 경색 + 경기 비관
    if credit or (le(r, T["real_bp"]) and (le(cg, T["cg_pct"]) or ge(hy, T["big_hy"])
                                           or (ge(d, T["dxy_pct"]) and le(b, T["bei_bp"])))):
        return "침체 공포형"
    if ge(r, T["real_bp"]) and not ge(b, T["bei_bp"]):
        return "긴축형"
    if ge(r, T["real_bp"]) and ge(b, T["bei_bp"]):
        return "성장형"
    if ge(b, T["bei_bp"]) and ((g("gold_pct") or 0) > 0 or (g("copper_pct") or 0) > 0):
        return "인플레형"
    if le(r, T["real_bp"]) and le(d, T["dxy_pct"]) and ((cg is not None and cg >= 0) or (liq is not None and liq > 0)):
        return "유동성 확대형"
    return "혼합/보합"


AXES = [  # (축 이름, [(변화 키, 기준, 오르면 좋음?)])
    ("금융 긴축", [("real_bp", 10, False), ("dxy_pct", 1.0, False), ("hy_bp", 25, False)]),
    ("경기", [("cg_pct", 3.0, True), ("copper_pct", 5.0, True)]),
    ("유동성·위험선호", [("liq_b", 100.0, True), ("vix_lvl", None, None)]),
]


def axes_view(m):
    """3축 평가: 각 지표가 개선 +1 / 악화 −1, 평균 ≥0.5 개선 · ≤−0.5 악화."""
    out = []
    for name, items in AXES:
        votes = []
        for k, th, up_good in items:
            x = m.get(k)
            if x is None:
                continue
            if k == "vix_lvl":                       # VIX는 수준: 25 이상 공포, 16 이하 안정
                votes.append(-1 if x >= 25 else 1 if x <= 16 else 0)
                continue
            if abs(x) < th:
                votes.append(0)
            else:
                votes.append(1 if (x > 0) == up_good else -1)
        if not votes:
            out.append((name, "데이터 없음"))
            continue
        avg = sum(votes) / len(votes)
        out.append((name, "개선" if avg >= 0.5 else "악화" if avg <= -0.5 else "중립"))
    st = [v for _, v in out if v != "데이터 없음"]
    bad, good = st.count("악화"), st.count("개선")
    fin, grow = out[0][1], out[1][1]
    if st and bad == len(st):
        env = "매우 불리"
    elif st and good == len(st):
        env = "매우 우호"
    elif fin == "개선" and grow == "악화":
        env = "침체 우려 (완화 기대 vs 경기 둔화)"
    elif bad >= 2 or (bad >= 1 and good == 0):
        env = "불리"
    elif good >= 2 or (good >= 1 and bad == 0):
        env = "우호"
    else:
        env = "중립·혼합"
    return out, env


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
    fred_ids = [("bei", "T10YIE"), ("hy", "BAMLH0A0HYM2"), ("curve", "T10Y3M"), ("walcl", "WALCL"),
                ("tga", "WTREGEN"), ("rrp", "RRPONTSYD"), ("vix_f", "VIXCLS"),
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

    if "real" in fred and len(fred["real"]) > 5:
        m["real_5d"] = round((fred["real"][-1][1] - fred["real"][-6][1]) * 100, 1)
    for key, mk in [("real", "real_bp"), ("bei", "bei_bp"), ("nom", "nom_bp"), ("hy", "hy_bp"),
                    ("curve", "curve_bp")]:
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

    if "vix" not in v and fred.get("vix_f") and fresh("vix", fred["vix_f"]):
        mk_series["vix"] = fred["vix_f"]
        v["vix"] = (fred["vix_f"][-1][0], round(fred["vix_f"][-1][1], 2))
        snap["src"]["vix"] = "fred"
        err.pop("vix", None)
        c = change(fred["vix_f"], 20, pct=True)
        m["vix_pct"] = None if c is None else round(c, 2)
    if "vix" in v:
        m["vix_lvl"] = v["vix"][1]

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
    ("hy_bp", "big_hy", "하이일드 금리차 20일", "bp"),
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


NAME = {"real": "실질금리", "bei": "기대인플레", "nom": "명목금리", "hy": "하이일드 금리차",
        "dxy": "달러", "gold": "금", "copper": "구리", "cu_au": "구리/금", "liq": "순유동성",
        "walcl": "연준 자산", "tga": "재무부 계좌", "rrp": "역레포", "vix": "VIX", "curve": "장단기 금리차"}

# (변화 키, 의미 있는 변화 기준, 단위, 오를 때 뜻, 내릴 때 뜻)
IND = {
    "real": ("real_bp", 10, "bp", "돈이 비싸짐 · 코인 역풍", "돈이 싸짐 · 코인 순풍"),
    "bei": ("bei_bp", 10, "bp", "물가 걱정↑ · 금·원자재 우호", "물가보다 성장 둔화·긴축 걱정"),
    "nom": ("nom_bp", 10, "bp", None, None),
    "hy": ("hy_bp", 25, "bp", "기업 돈 빌리기 어려워짐 · 위험 회피", "신용 개선 · 위험 선호"),
    "dxy": ("dxy_pct", 1.0, "%", "전 세계 돈줄 조임 · 코인 역풍", "돈줄 완화 · 코인 순풍"),
    "gold": ("gold_pct", 3.0, "%", "불안 심리 또는 실질금리↓", "실질금리 상승에 눌림"),
    "copper": ("copper_pct", 5.0, "%", "경기 기대 개선", "경기 둔화 우려"),
    "cu_au": ("cg_pct", 3.0, "%", "위험 선호(경기 낙관)", "위험 회피(경기 비관)"),
    "liq": ("liq_b", 100.0, "liq", "시장에 돈이 늘어남 · 코인 순풍", "시장에서 돈이 빠짐 · 코인 역풍"),
    "vix": ("vix_pct", 20.0, "%", "공포 확대", "공포 진정"),
    "curve": ("curve_bp", 15, "bp", "곡선 가팔라짐", "곡선 평탄해짐"),
}
BIGK = {"dxy": "big_dxy", "cu_au": "big_cg", "liq": "big_liq", "hy": "big_hy"}


def _chg(x, th, unit):
    if x is None:
        return ""
    if unit == "liq":
        txt = f"{abs(x) * 10:,.0f}억$"
    elif unit == "bp":
        txt = f"{abs(x):.0f}bp"
    else:
        txt = f"{abs(x):.1f}%"
    if abs(x) >= th:
        return ("▲" if x > 0 else "▼") + txt
    return ("+" if x >= 0 else "−") + txt


def winds(m):
    """코인 관점 역풍/순풍 (실질금리·달러·구리/금·순유동성·하이일드 금리차)."""
    head, tail = [], []
    for k, th, up_is_bad, up, dn in [("real_bp", 10, True, "실질금리↑", "실질금리↓"),
                                     ("dxy_pct", 1.0, True, "강달러", "약달러"),
                                     ("hy_bp", 25, True, "금리차↑", "금리차↓"),
                                     ("cg_pct", 3.0, False, "구리/금↑", "구리/금↓"),
                                     ("liq_b", 100.0, False, "유동성↑", "유동성↓")]:
        x = m.get(k)
        if x is None or abs(x) < th:
            continue
        bad = (x > 0) == up_is_bad
        (head if bad else tail).append(up if x > 0 else dn)
    return head, tail


def cycle_view(m):
    """BofA 긴축/완화 순환도에서 현재 위치 추정 + 바닥 신호 체크."""
    r, hy, b, d = m.get("real_bp"), m.get("hy_bp"), m.get("bei_bp"), m.get("dxy_pct")
    up = lambda x, t: x is not None and x >= t    # noqa: E731
    dn = lambda x, t: x is not None and x <= -t   # noqa: E731
    if up(r, 10) and up(hy, 25):
        pos = "긴축 후반 — 금리차 확대 시작"
    elif up(r, 10):
        pos = "긴축 진행 — 금리차는 아직 안정"
    elif dn(r, 10) and up(hy, 25):
        pos = "자산 하락·침체 공포 구간"
    elif dn(r, 10) and dn(hy, 25):
        pos = "완화 초입 — 금리차 축소"
    elif dn(hy, 25):
        pos = "신용 회복 중"
    else:
        pos = "뚜렷하지 않음"
    checks = [("금리차 정점·하락", dn(hy, 25)), ("실질금리 하락 전환", dn(r, 10)),
              ("기대인플레 하락", dn(b, 10)), ("달러 약세 전환", dn(d, 1.0))]
    return pos, checks


def brief_text(snap, st):
    """텔레그램 HTML 브리핑."""
    v, m, rg = snap["values"], snap["m"], snap.get("range", {})
    e = html.escape
    reg = st.get("regime", snap["regime_raw"])
    day = "월화수목금토일"[datetime.strptime(snap["time"][:10], "%Y-%m-%d").weekday()]
    head, tail = winds(m)
    L = [f"🌐 <b>매크로 브리핑</b> · {snap['time'][5:10].replace('-', '/')}({day})", ""]
    since = f" <i>({st['regime_since'][5:].replace('-', '/')}부터)</i>" if st.get("regime_since") else ""
    L.append(f"{REGIME_ICON.get(reg, '⚪')} <b>{reg}</b>{since}")
    L.append(e(REGIME_DESC.get(reg, "")))
    if st.get("pending"):
        L.append(f"<i>전환 대기: {st['pending']} ({st.get('pending_n', 0)}/2일)</i>")

    # 3축 투자 환경
    axes, env = axes_view(m)
    icon = {"개선": "🟢", "중립": "⚪", "악화": "🔴"}
    L += ["", f"📌 <b>투자 환경: {e(env)}</b>"]
    L.append("  ".join(f"{icon.get(st_, '·')} {n} {st_}" for n, st_ in axes))
    if head or tail:
        L.append("<i>" + " · ".join(([f"역풍 {', '.join(head)}"] if head else [])
                                    + ([f"순풍 {', '.join(tail)}"] if tail else [])) + "</i>")

    def row(key, val, extra=None):
        if key not in v:
            L.append(f"• {NAME[key]}  <i>데이터 없음</i>")
            return
        mk, th, unit, up_txt, dn_txt = IND[key]
        x = m.get(mk)
        warn = " ⚠️" if key in BIGK and x is not None and abs(x) >= T[BIGK[key]] else ""
        L.append(f"• {NAME[key]}  <code>{val}</code>  {_chg(x, th, unit)}{warn}")
        note = None
        if key == "nom" and m.get("real_bp") is not None and m.get("bei_bp") is not None:
            r, b = m["real_bp"], m["bei_bp"]
            note = f"실질 {r:+.0f} · 기대인플레 {b:+.0f}"
            if r >= 10 and b <= -10:
                note += " → 속은 긴축"
        elif x is not None and abs(x) >= th:
            note = up_txt if x > 0 else dn_txt
            if key == "gold" and x < 0 and (m.get("real_bp") or 0) < 10:
                note = "약세"
        if key in rg:
            lo, hi = rg[key]
            top = 0 if hi == lo else (hi - v[key][1]) / (hi - lo) * 100
            where = ("1년 최고 수준" if top <= 5 else "1년 최저 수준" if top >= 95
                     else f"1년 범위 위에서 {top:.0f}%")
            note = f"{note} · {where}" if note else where
        if key == "real" and m.get("real_5d") is not None:
            note = (note + " · " if note else "") + f"최근 5일 {m['real_5d']:+.0f}bp"
        if key == "real" and (m.get("real_bp") or 0) >= 10:
            note = (note + " · " if note else "") + "신호봇 롱 차단 조건"
        if extra:
            note = f"{note} · {extra}" if note else extra
        if note:
            L.append(f"   └ {e(note)}")

    sep = "━━━━━━━━━━━━━━"
    rd = _d(v["real"][0]) if "real" in v else "?"
    L += ["", sep, f"💵 <b>금리</b>  <i>{rd} 종가 · 20영업일</i>"]
    row("real", f"{v['real'][1]:.2f}%" if "real" in v else "")
    row("bei", f"{v['bei'][1]:.2f}%" if "bei" in v else "")
    row("nom", f"{v['nom'][1]:.2f}%" if "nom" in v else "")

    hd = _d(v["hy"][0]) if "hy" in v else "?"
    L += ["", f"🏦 <b>신용·경기 곡선</b>  <i>{hd} · 20영업일</i>"]
    row("hy", f"{v['hy'][1]:.2f}%" if "hy" in v else "")
    if "curve" in v:
        cv = v["curve"][1]
        row("curve", f"{cv:+.2f}%p", "역전(단기>장기) · 침체 경계" if cv < 0 else
            "역전 해소 직후 · 과거 침체 전후에 자주 나타남" if cv < 0.5 else "정상 기울기")

    md = _d(v["dxy"][0]) if "dxy" in v else "?"
    L += ["", f"🌍 <b>달러·원자재</b>  <i>{md} · 20일</i>"]
    row("dxy", f"{v['dxy'][1]:.2f}" if "dxy" in v else "")
    row("gold", f"{v['gold'][1]:,.0f}$" if "gold" in v else "")
    row("copper", f"{v['copper'][1]:.2f}$" if "copper" in v else "")
    row("cu_au", f"{v['cu_au'][1]:.2f}" if "cu_au" in v else "")

    ld = _d(v["liq"][0]) if "liq" in v else "?"
    L += ["", f"💧 <b>유동성·위험선호</b>  <i>{ld} · 4주 / VIX 20일</i>"]
    row("liq", f"{v['liq'][1] / 1000:.2f}조$" if "liq" in v else "")
    if "vix" in v:
        vx = v["vix"][1]
        row("vix", f"{vx:.1f}", "공포 구간(25↑)" if vx >= 25 else "안정 구간(16↓)" if vx <= 16 else "보통 구간")

    pos, checks = cycle_view(m)
    L += ["", sep, "🧭 <b>사이클 위치</b>  <i>BofA 긴축↔완화 순환도</i>",
          f"추정: {e(pos)}",
          f"바닥 신호 {sum(ok for _, ok in checks)}/{len(checks)}"]
    marks = [("☑ " if ok else "☐ ") + name for name, ok in checks]
    L += ["  ".join(marks[i:i + 2]) for i in range(0, len(marks), 2)]

    notes = []
    for k in ("real", "nom"):
        if snap["src"].get(k) == "fred(백업)":
            notes.append("실질·명목금리: 재무부 응답 없음 → FRED 값 사용")
            break
    missing = [k for k in snap["errors"] if not k.endswith("_재무부")]
    if missing:
        notes.append("누락: " + ", ".join(NAME.get(k, k) for k in missing))
    L += ["", "<i>⚠️ 큰 변화 · 정보용, 매매 필터 아님</i>"]
    L += [f"<i>ℹ️ {e(n)}</i>" for n in notes]
    return "\n".join(L)


def strip_html(text):
    return html.unescape(re.sub(r"</?(b|i|u|code|pre)>", "", text))


def send_brief(text_html, send=None):
    """HTML로 직접 전송 → 실패하면 태그를 빼고 기존 send로."""
    tok = os.getenv("FR_TELEGRAM_BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN")
    chat = os.getenv("FR_TELEGRAM_CHAT_ID") or os.getenv("TELEGRAM_CHAT_ID")
    if tok and chat:
        try:
            r = requests.post(f"https://api.telegram.org/bot{tok}/sendMessage",
                              json={"chat_id": chat, "text": text_html, "parse_mode": "HTML",
                                    "disable_web_page_preview": True}, timeout=10)
            if r.ok:
                return True
        except Exception:  # noqa: BLE001
            pass
    (send or default_send)(strip_html(text_html))
    return False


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
    send_brief(brief_text(snap, st), send)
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
                send_brief(brief_text(snap, {"regime": snap["regime_raw"]}), send)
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
