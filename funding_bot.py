# -*- coding: utf-8 -*-
"""
이벤트 신호 봇 (페이퍼 트레이딩 기록 + 텔레그램 알림) — 빌드 2026-12-08a
  FR  펀딩비 숏쏠림 롱      (횡보 쪽 · v5 변형 D)
  VS  거래량 폭발 추종       (추세 쪽 · 2026-10-22 사전등록 검증 A·B 합격)

━━━━━━━━━━━━━━━━ 고정 규칙 (페이퍼 기간 중 변경 금지) ━━━━━━━━━━━━━━━━
FR  대상 FR_SYMBOLS 20개
    새 펀딩비 확정 시  직전 180회 대비 중간순위 백분위 ≤ 5%  AND  펀딩비 < 0  → 롱
    같은 코인 보유 중이면 무시 / 48시간 후 청산
    백테스트: 거래당 +50.7bp, 승률 약 52%
VS  대상 VS_SYMBOLS 39개 (검증 A·B 코인 합집합)
    1시간봉 확정 시  거래량 z(log, 직전 50봉) ≥ 3  AND  |종가 변화| ≥ 2×ATR(14)
    → 변화 방향으로 진입 (롱·숏 모두 · 연속 발생 시 첫 봉만) / 12시간 후 청산
    검증: A +72.4bp(p=.002) / B +47.7bp(p=.002), 비용 차감 전
공통  손익 = 가격 + 보유 중 펀딩(받으면 +, 내면 −) − 왕복 11bp
매크로 (2026-11-22 추가 · 진입 규칙은 그대로, '기록·알림'만)
    미국 10년 실질금리(TIPS, FRED DFII10) + 명목(DGS10) + 기대인플레(T10YIE)를 하루 2회 확인
    알림: 2.40% 상·하향 돌파 / 20영업일 변화 ±25bp 진입 (하락 원인: 완화형·침체형·혼합형)
    모든 진입에 실질금리 국면(하락 ≤−10bp / 보합 / 상승 ≥+10bp, 20영업일)을 태그로 기록
    → 12/22 판정 때 '실질금리 하락·보합 국면에서 롱 성과가 더 좋다'는 사전등록 가설을 함께 검증
실질금리 필터 (2026-11-22g · 검증 없이 즉시 적용 — Brad 결정)
    실질금리 '상승' 국면(20영업일 ≥ +10bp)에는 FR 롱·VS 롱 신규 진입 중단
    차단된 신호도 '그림자 기록'으로 손익을 계속 집계 → 필터가 실제로 도움이 됐는지 사후 비교
    끄기: Render 환경변수 MACRO_FILTER=0
매크로 스캐너 (2026-12-01 · macro_watch.py · 정보용 알림만, 진입 규칙과 무관)
    실질·명목금리, 기대인플레, 달러, 금, 구리, 구리/금, 순유동성 → 아침 브리핑·국면 전환·큰 변화 알림
    신호봇 루프와 분리된 자체 스레드(10분마다 확인)에서 실행 → 서로 영향 없음
    끄기: Render 환경변수 MACRO_ALERT=0
안정화 (2026-12-02a)
    실질금리 데이터: FRED 응답 지연(무한 대기)으로 루프가 멈춘 문제 → 미 재무부 공식 데이터로 교체
      (FRED DFII10·DGS10의 원천과 같은 숫자 · 기대인플레는 명목−실질) · 매크로 갱신 최대 60초 제한
    루프 진행 단계를 /fr/status 'stage'에 표시 · 45분 넘게 한 단계에 멈추면 루프를 새로 띄움
상태 화면 (2026-12-02b)
    gunicorn이 앱을 먼저 불러온 뒤 작업 프로세스를 복제하면, 웹 요청을 받는 프로세스의 메모리는
    복제 시점에 멈춘 사본 → /fr/status가 실제와 다르게 보임(runs 0 등).
    → 매 실행 후 진행 정보를 Upstash fr:info에 저장(시간당 1회), 다른 프로세스면 Upstash에서 읽어 표시
데이터 안전장치 (2026-12-06a · 필터 규칙은 그대로)
    필터용 금리: 재무부 실패 시 FRED DFII10·DGS10로 자동 대체 (같은 원천 숫자)
    금리 데이터가 미국 영업일 기준 3일 넘게 밀리면 텔레그램 경고 1회 (12/08a: 달력일 4일 → 영업일 기준,
      주말·FRED 하루 지연만으로는 울리지 않음) · 금리 확인 주기 11시간 → 3시간, 출처(재무부/FRED) 표시
    /fr/export?key=… : 청산 기록 원본(fr:closed) 내려받기 → 12/22 판정 스크립트(fr_judge.py)용
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

구조 (MEME 앱 패턴)
  - app.py 가 start() 호출 → 백그라운드 스레드가 매시 03분 1회 실행
  - Upstash: 상태 전체를 키 1개(fr:state)에 저장. 시간당 SET 1회 + 청산 시 LPUSH 1회 → 월 약 2~3천 커맨드
  - Upstash 불가(한도초과 등)면 '메모리 모드'로 신호·알림은 계속. 복구되면 원본과 병합 후 저장
    (원본 덮어쓰기 없음 · 메모리 모드 중 재시작하면 보유 목록만 초기화)
  - 바이비트는 미국 IP 차단 → Render 리전 Singapore 필요
"""
import json
import math
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutTimeout
import os
import threading
import time
import traceback
from datetime import datetime, timedelta, timezone

import requests
from flask import Blueprint, jsonify

import macro_watch

# ───────────────── 고정 규칙 ─────────────────
FR_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "BNBUSDT", "ADAUSDT", "LINKUSDT",
              "AVAXUSDT", "LTCUSDT", "SUIUSDT", "1000PEPEUSDT", "TRXUSDT", "DOTUSDT", "NEARUSDT",
              "HYPEUSDT", "ENAUSDT", "WLDUSDT", "AAVEUSDT", "ZECUSDT"]
VS_SYMBOLS = FR_SYMBOLS + ["OPUSDT", "ARBUSDT", "APTUSDT", "INJUSDT", "TIAUSDT", "SEIUSDT", "FILUSDT",
                           "ATOMUSDT", "ETCUSDT", "BCHUSDT", "UNIUSDT", "ONDOUSDT", "TAOUSDT", "RENDERUSDT",
                           "ICPUSDT", "HBARUSDT", "XLMUSDT", "ORDIUSDT", "JUPUSDT"]
ALL_SYMBOLS = sorted(set(VS_SYMBOLS))

FR_LOOKBACK, FR_PCT, FR_HOLD_MS = 180, 0.05, 48 * 3600 * 1000
VS_VOLZ, VS_ATR_MULT, VS_VOL_N, VS_ATR_N, VS_HOLD_MS = 3.0, 2.0, 50, 14, 12 * 3600 * 1000
FEE_BP = 11.0
EXPECT = {"FR": "+50.7bp · 승률 52%", "VS": "+48~72bp (비용 전)"}
RUN_MINUTE = 3

# 매크로 (미국 10년 실질금리)
FRED_CSV = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={}"
MACRO_N = 20              # 비교 기간: 20영업일
MACRO_TAG_BP = 10         # 국면 태그 경계 (±10bp)
MACRO_ALERT_BP = 25       # 알림 기준 (±25bp)
MACRO_LEVEL = 2.40        # 레벨 알림 (%)
MACRO_REFRESH_H = 3       # 3시간마다 확인 (새 관측일일 때만 반영·알림)

# 신호 on/off — Render 환경변수로 조절 (0 = 신규 진입 중단, 보유분 청산·기록은 계속)
#   FR_ENABLE / VS_LONG_ENABLE / VS_SHORT_ENABLE   (기본 1)
def _flag(name):
    return os.environ.get(name, "1").strip() not in ("0", "false", "off", "no")


FR_ENABLE = _flag("FR_ENABLE")
VS_LONG_ENABLE = _flag("VS_LONG_ENABLE")
VS_SHORT_ENABLE = _flag("VS_SHORT_ENABLE")
MACRO_FILTER = _flag("MACRO_FILTER")
MACRO_STALE_DAYS = 7       # FRED 값이 이보다 오래되면 필터 적용 안 함

BYBIT = "https://api.bybit.com"
KST = timezone(timedelta(hours=9))
H_MS = 3600 * 1000
STATE_KEY, CLOSED_KEY, INFO_KEY = "fr:state", "fr:closed", "fr:info"

fr_bp = Blueprint("funding_bot", __name__)
_state = None
_info = {"last_run": None, "last_error": None, "runs": 0, "started": False, "persist": True,
         "stage": "시작 전", "stage_since": None, "stalls": 0, "lock": threading.Lock()}


# ───────────────── 인프라 ─────────────────
def _env(*names):
    for n in names:
        v = os.environ.get(n)
        if v:
            return v
    return None


def r_cmd(*args):
    """(성공여부, 결과). 실패/한도초과를 '키 없음'과 구분."""
    # FR_ 접두사가 있으면 신호봇 전용 DB 사용 (스크리너 한도초과와 분리)
    url = (_env("FR_UPSTASH_REDIS_REST_URL", "UPSTASH_REDIS_REST_URL") or "").rstrip("/")
    tok = _env("FR_UPSTASH_REDIS_REST_TOKEN", "UPSTASH_REDIS_REST_TOKEN")
    try:
        r = requests.post(url, headers={"Authorization": f"Bearer {tok}"},
                          json=[str(a) for a in args], timeout=10)
        j = r.json()
        if isinstance(j, dict) and "error" in j:
            return False, j["error"]
        return True, j.get("result")
    except Exception as e:
        return False, str(e)


def telegram(text):
    tok = _env("FR_TELEGRAM_BOT_TOKEN", "TELEGRAM_BOT_TOKEN")
    chat = _env("FR_TELEGRAM_CHAT_ID", "TELEGRAM_CHAT_ID")
    if not (tok and chat):
        print("[FR] 텔레그램 설정 없음:", text)
        return
    try:
        requests.post(f"https://api.telegram.org/bot{tok}/sendMessage",
                      json={"chat_id": chat, "text": text, "disable_web_page_preview": True}, timeout=10)
    except Exception as e:
        print("[FR] 텔레그램 실패:", e)


def bybit(path, params):
    r = requests.get(BYBIT + path, params=params, timeout=10)
    if r.status_code == 403:
        raise RuntimeError("바이비트 403 — 서버 리전이 미국이면 차단됨 (Singapore 필요)")
    r.raise_for_status()
    js = r.json()
    if js.get("retCode") != 0:
        raise RuntimeError(f"bybit {path}: {js.get('retMsg')}")
    return js["result"]


def funding_history(sym):
    """최근 200회 (과거 → 최신)."""
    lst = bybit("/v5/market/funding/history", {"category": "linear", "symbol": sym, "limit": 200})["list"]
    return sorted((int(x["fundingRateTimestamp"]), float(x["fundingRate"])) for x in lst)


def klines_1h(sym):
    """확정된 1시간봉만 (과거 → 최신). [(ts, o, h, l, c, v)]"""
    lst = bybit("/v5/market/kline", {"category": "linear", "symbol": sym, "interval": "60", "limit": 200})["list"]
    rows = sorted((int(x[0]), *map(float, x[1:6])) for x in lst)
    now = int(time.time() * 1000)
    return [r for r in rows if r[0] + H_MS <= now]


def prices():
    lst = bybit("/v5/market/tickers", {"category": "linear"})["list"]
    return {x["symbol"]: float(x["lastPrice"]) for x in lst if x["symbol"] in ALL_SYMBOLS}


# ───────────────── 지표 ─────────────────
def mid_pct(hist, v):
    lt = sum(1 for h in hist if h < v)
    eq = sum(1 for h in hist if h == v)
    return (lt + 0.5 * eq) / len(hist)


def vs_raw(bars):
    """각 봉의 VS 원신호 (+1/−1/0). 백테스트(mr_alt.make_signals)와 동일 계산."""
    n = len(bars)
    c = [b[4] for b in bars]
    tr = [bars[0][2] - bars[0][3]] + [max(bars[i][2] - bars[i][3], abs(bars[i][2] - c[i - 1]),
                                          abs(bars[i][3] - c[i - 1])) for i in range(1, n)]
    atr = [math.nan] * n
    if n >= VS_ATR_N:
        a = sum(tr[:VS_ATR_N]) / VS_ATR_N
        atr[VS_ATR_N - 1] = a
        for i in range(VS_ATR_N, n):
            a = (tr[i] + (VS_ATR_N - 1) * a) / VS_ATR_N
            atr[i] = a
    lv = [math.log1p(b[5]) for b in bars]
    out = [0] * n
    for i in range(VS_VOL_N + 1, n):
        w = lv[i - VS_VOL_N:i]
        mu = sum(w) / VS_VOL_N
        sd = math.sqrt(sum((x - mu) ** 2 for x in w) / (VS_VOL_N - 1))
        if sd == 0 or math.isnan(atr[i]):
            continue
        chg = c[i] - c[i - 1]
        if (lv[i] - mu) / sd >= VS_VOLZ and abs(chg) >= VS_ATR_MULT * atr[i]:
            out[i] = 1 if chg > 0 else -1
    return out


def _switches():
    o = lambda b: "ON" if b else "OFF"
    return (f"FR {o(FR_ENABLE)} · VS롱 {o(VS_LONG_ENABLE)} · VS숏 {o(VS_SHORT_ENABLE)}"
            f" · 실질금리필터 {o(MACRO_FILTER)}")


# ───────────────── 매크로: 미국 10년 실질금리 ─────────────────
def fred_series(sid):
    """FRED CSV → [(YYYY-MM-DD, float)] 과거→최신. 결측('.')은 건너뜀."""
    r = requests.get(FRED_CSV.format(sid), timeout=15, headers={"User-Agent": "signal-bot/1.0"})
    r.raise_for_status()
    out = []
    for line in r.text.strip().splitlines()[1:]:
        parts = line.strip().split(",")
        if len(parts) < 2:
            continue
        try:
            out.append((parts[0], float(parts[1])))
        except ValueError:
            continue
    return out


def with_timeout(fn, sec, *args):
    """fn을 별도 스레드에서 실행, sec초 넘으면 TimeoutError (멈춘 스레드는 버림)."""
    ex = ThreadPoolExecutor(max_workers=1)
    try:
        return ex.submit(fn, *args).result(timeout=sec)
    except FutTimeout:
        raise TimeoutError(f"{sec}초 초과")
    finally:
        ex.shutdown(wait=False)


_tsy_cache = {"t": 0, "real": None, "nom": None}


def treasury_series(sid):
    """FRED 대신 미 재무부 10년 금리. DFII10=실질, DGS10=명목, T10YIE=명목−실질."""
    c = _tsy_cache
    if time.time() - c["t"] > 600 or c["real"] is None:
        try:
            c["real"], c["nom"] = macro_watch.fetch_tsy("real"), macro_watch.fetch_tsy("nom")
            c["src"] = "재무부"
        except Exception:
            c["real"], c["nom"] = macro_watch.fetch_fred("DFII10"), macro_watch.fetch_fred("DGS10")
            c["src"] = "FRED(백업)"
        c["t"] = time.time()
    if sid == "DFII10":
        return c["real"]
    if sid == "DGS10":
        return c["nom"]
    if sid == "T10YIE":
        rm = dict(c["real"])
        return [(d, round(v - rm[d], 4)) for d, v in c["nom"] if d in rm]
    raise ValueError(sid)


def macro_tag(d_real_bp):
    if d_real_bp is None:
        return "?"
    return "하락" if d_real_bp <= -MACRO_TAG_BP else "상승" if d_real_bp >= MACRO_TAG_BP else "보합"


def macro_cause(d_nom, d_be):
    """실질 = 명목 − 기대인플레. 실질금리 하락의 원인 구분."""
    if d_be >= -5:
        return "완화형 (명목금리↓·기대인플레 유지) → 위험자산에 우호적"
    if d_be <= -15 and d_nom <= -35:
        return "침체 공포형 (명목·기대인플레 동반↓) → 위험자산 주의"
    return "혼합형 (명목·기대인플레 일부 동반↓) → 확인 필요"


def macro_snapshot(get_series=treasury_series):
    ser = {k: dict(get_series(sid)) for k, sid in (("real", "DFII10"), ("nom", "DGS10"), ("be", "T10YIE"))}
    dates = sorted(set(ser["real"]) & set(ser["nom"]) & set(ser["be"]))
    if len(dates) < MACRO_N + 2:
        raise RuntimeError("FRED 데이터 부족")
    d0, d1, dp = dates[-1], dates[-1 - MACRO_N], dates[-2]
    bp = lambda k, a, b: round((ser[k][a] - ser[k][b]) * 100, 1)
    snap = {"date": d0, "real": ser["real"][d0], "nom": ser["nom"][d0], "be": ser["be"][d0],
            "real_prev": ser["real"][dp], "d_real": bp("real", d0, d1), "d_nom": bp("nom", d0, d1),
            "d_be": bp("be", d0, d1),
            "d_real_prev": round((ser["real"][dp] - ser["real"][dates[-2 - MACRO_N]]) * 100, 1)}
    snap["tag"] = macro_tag(snap["d_real"])
    return snap


def macro_line(m):
    if not m:
        return "미 실질금리: 데이터 없음"
    return (f"미 10년 실질금리 {m['real']:.2f}% (20일 {m['d_real']:+.0f}bp · {m['tag']}) "
            f"· 명목 {m['nom']:.2f}% · 기대인플레 {m['be']:.2f}% [{m['date']}]") + (f" · 출처 {m['src']}" if m.get('src') else "")


def macro_alerts(m):
    """새 관측치 기준 알림 문구 목록 (상태 없이 전일 대비로 판단 → 중복 없음)."""
    out = []
    if m["real_prev"] >= MACRO_LEVEL > m["real"]:
        out.append(f"🔻 [매크로] 실질금리 {MACRO_LEVEL:.2f}% 하향 돌파 ({m['real_prev']:.2f} → {m['real']:.2f}%)")
    elif m["real_prev"] < MACRO_LEVEL <= m["real"]:
        out.append(f"🔺 [매크로] 실질금리 {MACRO_LEVEL:.2f}% 상향 돌파 ({m['real_prev']:.2f} → {m['real']:.2f}%)")
    if m["d_real"] <= -MACRO_ALERT_BP < m["d_real_prev"]:
        out.append(f"🟢 [매크로] 실질금리 하락 전환 — 20영업일 {m['d_real']:+.0f}bp\n"
                   f"원인: {macro_cause(m['d_nom'], m['d_be'])}\n"
                   f"(명목 {m['d_nom']:+.0f}bp · 기대인플레 {m['d_be']:+.0f}bp)")
    elif m["d_real"] >= MACRO_ALERT_BP > m["d_real_prev"]:
        out.append(f"🔴 [매크로] 실질금리 급등 — 20영업일 {m['d_real']:+.0f}bp → 롱 신호에 역풍 구간\n"
                   f"(명목 {m['d_nom']:+.0f}bp · 기대인플레 {m['d_be']:+.0f}bp)")
    return out


def update_macro(state, now_ms, get_series=treasury_series, send=telegram):
    """하루 2회 FRED 확인. 새 관측일이면 저장·알림. 반환: 변경 여부."""
    if now_ms - state.get("macro_checked", 0) < MACRO_REFRESH_H * H_MS:
        return False
    state["macro_checked"] = now_ms
    m = with_timeout(macro_snapshot, 60, get_series)   # 데이터 출처가 멈춰도 최대 60초
    if get_series is treasury_series:
        m["src"] = _tsy_cache.get("src")
    old = state.get("macro") or {}
    if m["date"] == old.get("date"):
        return True
    state["macro"] = m
    if old:                                   # 첫 수집 때는 알림 없이 기록만
        for msg in macro_alerts(m):
            send(f"{msg}\n{macro_line(m)}")
        if MACRO_FILTER and (old.get("tag") == "상승") != (m["tag"] == "상승"):
            send(("⛔ [필터] 실질금리 상승 국면 진입 → FR·VS 롱 신규 진입 중단 (그림자 기록만)"
                  if m["tag"] == "상승" else
                  "✅ [필터] 실질금리 상승 국면 해제 → FR·VS 롱 신규 진입 재개")
                 + f"\n{macro_line(m)}")
    return True


MACRO_WARN_BDAYS = 3


def _bdays_missing(data_date, now_ms):
    """data_date 다음 날부터 '미국 기준 어제'까지 빠진 평일 수 (오늘 값은 아직 안 나왔다고 봄)."""
    today_us = (datetime.fromtimestamp(now_ms / 1000, timezone.utc) - timedelta(hours=5)).date()
    d = datetime.strptime(data_date, "%Y-%m-%d").date() + timedelta(days=1)
    n = 0
    while d < today_us:
        n += d.weekday() < 5
        d += timedelta(days=1)
    return n


def macro_stale_check(state, now_ms, send=telegram):
    """금리 데이터가 영업일 기준으로 밀리면 경고 1회 (필터 동작은 바꾸지 않음)."""
    m = state.get("macro")
    if not m:
        return
    miss = _bdays_missing(m["date"], now_ms)
    age = (datetime.fromtimestamp(now_ms / 1000, timezone.utc).date()
           - datetime.strptime(m["date"], "%Y-%m-%d").date()).days
    if miss >= MACRO_WARN_BDAYS and state.get("macro_stale_warned") != m["date"]:
        state["macro_stale_warned"] = m["date"]
        send(f"⚠️ [필터] 실질금리 데이터가 영업일 {miss}일치 밀림 (마지막 {m['date']}, 국면 {m['tag']}"
             f"{', 출처 ' + m['src'] if m.get('src') else ''})\n"
             f"달력일 {MACRO_STALE_DAYS}일을 넘으면(현재 {age}일) 규칙상 필터가 꺼져 롱 신규 진입이 열립니다. "
             f"/fr/test 로 확인하세요.")


def fmt_t(ms):
    return datetime.fromtimestamp(ms / 1000, KST).strftime("%m/%d %H:%M") if ms else "-"


def empty_state():
    return {"seen": {}, "vs_bar": 0, "open": {}, "stats": {}, "weekly": "", "bootstrapped": False}


def _st(state, key):
    return state["stats"].setdefault(key, {"n": 0, "sum_bp": 0.0, "wins": 0})


def summary_line(s):
    if not s or not s["n"]:
        return "0건"
    return f"{s['n']}건 · 평균 {s['sum_bp'] / s['n']:+.1f}bp · 승률 {s['wins'] / s['n']:.0%} · 합계 {s['sum_bp'] / 100:+.1f}%p"


def macro_block(state, now_ms):
    """실질금리 '상승' 국면이면 롱 신규 진입 차단. 데이터 없거나 오래되면 차단 안 함."""
    m = state.get("macro")
    if not (MACRO_FILTER and m and m.get("tag") == "상승"):
        return False
    age = (datetime.fromtimestamp(now_ms / 1000, timezone.utc).date()
           - datetime.strptime(m["date"], "%Y-%m-%d").date()).days
    return age <= MACRO_STALE_DAYS


def n_live(state):
    return sum(1 for v in state["open"].values() if not v.get("shadow"))


def entry_macro(state):
    m = state.get("macro")
    return (m["tag"], m["d_real"]) if m else ("?", None)


def stat_key(pos):
    k = pos["strat"] if pos["strat"] == "FR" else f"VS_{'L' if pos['dir'] > 0 else 'S'}"
    return k + "_차단" if pos.get("shadow") else k


# ───────────────── 1회 실행 (의존성 주입 → 테스트 가능) ─────────────────
def run_once(state, now_ms, get_hist=funding_history, get_px=prices, get_bars=klines_1h,
             send=telegram, push_closed=None):
    changed = False
    rep = {"opened": [], "closed": [], "errors": []}
    try:
        changed = update_macro(state, now_ms, send=send) or changed
    except Exception as e:
        rep["errors"].append(f"매크로(금리): {e}")
    try:
        macro_stale_check(state, now_ms, send)
    except Exception:
        pass
    px = get_px()
    hist_cache = {}

    def hist(sym):
        if sym not in hist_cache:
            hist_cache[sym] = get_hist(sym)
        return hist_cache[sym]

    # ① 청산 (FR·VS 공통)
    for key, pos in list(state["open"].items()):
        if now_ms < pos["exit_ms"]:
            continue
        sym, d = pos["symbol"], pos["dir"]
        try:
            exit_px = px[sym]
            px_bp = (exit_px / pos["entry_px"] - 1) * 1e4 * d
            carry = -d * sum(r for t, r in hist(sym) if pos["entry_ms"] < t <= now_ms) * 1e4
            net = px_bp + carry - FEE_BP
            if push_closed:
                push_closed({**pos, "exit_px": exit_px, "exit_real_ms": now_ms, "px_bp": round(px_bp, 1),
                             "carry_bp": round(carry, 1), "net_bp": round(net, 1)})
            del state["open"][key]
            s = _st(state, stat_key(pos))
            for ss in (s, _st(state, f"{stat_key(pos)}@{pos.get('macro', '?')}")):
                ss["n"] += 1
                ss["sum_bp"] += net
                ss["wins"] += int(net > 0)
            changed = True
            rep["closed"].append(key)
            if pos.get("shadow"):
                continue
            side = "롱" if d > 0 else "숏"
            send(f"[{pos['strat']} {side} 청산] {sym} {net / 100:+.2f}%\n"
                 f"가격 {px_bp / 100:+.2f}% / 펀딩 {carry / 100:+.2f}% / 비용 −0.11%\n"
                 f"{pos['entry_px']} → {exit_px}\n"
                 f"{stat_key(pos)} 누적 {summary_line(s)}")
        except Exception as e:
            rep["errors"].append(f"{key} 청산: {e}")

    first = not state["bootstrapped"]

    # ② FR 신규
    for sym in FR_SYMBOLS:
        try:
            h = hist(sym)
            if len(h) < FR_LOOKBACK // 2 + 1:
                continue
            t_new, r_new = h[-1]
            if t_new <= state["seen"].get(sym, 0):
                continue
            state["seen"][sym] = t_new
            changed = True
            if first or not FR_ENABLE:
                continue
            past = [r for _, r in h[:-1]][-FR_LOOKBACK:]
            pct = mid_pct(past, r_new)
            if not (pct <= FR_PCT and r_new < 0):
                continue
            tag, dr = entry_macro(state)
            if macro_block(state, now_ms):          # 실질금리 상승 국면 → 그림자 기록만
                skey = f"FRX:{sym}"
                if skey not in state["open"]:
                    state["open"][skey] = {"strat": "FR", "symbol": sym, "dir": 1, "entry_ms": now_ms,
                                           "exit_ms": now_ms + FR_HOLD_MS, "entry_px": px[sym],
                                           "funding": r_new, "macro": tag, "d_real": dr, "shadow": True}
                    rep["opened"].append(skey)
                continue
            key = f"FR:{sym}"
            if key in state["open"]:
                continue
            state["open"][key] = {"strat": "FR", "symbol": sym, "dir": 1, "entry_ms": now_ms,
                                  "exit_ms": now_ms + FR_HOLD_MS, "entry_px": px[sym],
                                  "funding": r_new, "pct": round(pct, 4), "macro": tag, "d_real": dr}
            rep["opened"].append(key)
            send(f"[FR 롱 진입] {sym}\n"
                 f"펀딩 {r_new * 100:.4f}% (최근 {len(past)}회 중 하위 {pct:.1%})\n"
                 f"기준가 {px[sym]} · 청산 예정 {fmt_t(now_ms + FR_HOLD_MS)} (48h)\n"
                 f"실질금리 국면: {tag}{'' if dr is None else f' ({dr:+.0f}bp)'}\n"
                 f"보유 중 {n_live(state)}개 · 페이퍼")
        except Exception as e:
            rep["errors"].append(f"FR {sym}: {e}")

    # ③ VS 신규 (직전 확정 1시간봉 기준, 시간당 1회)
    bar_ts = (now_ms // H_MS - 1) * H_MS
    if bar_ts > state.get("vs_bar", 0):
        state["vs_bar"] = bar_ts
        changed = True
        if not first:
            for sym in VS_SYMBOLS:
                try:
                    bars = get_bars(sym)
                    if len(bars) < VS_VOL_N + 3 or bars[-1][0] != bar_ts:
                        continue
                    raw = vs_raw(bars)
                    d, prev = raw[-1], raw[-2]
                    if d == 0 or d == prev:          # 첫 봉만
                        continue
                    if (d > 0 and not VS_LONG_ENABLE) or (d < 0 and not VS_SHORT_ENABLE):
                        continue
                    chg = (bars[-1][4] / bars[-2][4] - 1) * 100
                    tag, dr = entry_macro(state)
                    if d > 0 and macro_block(state, now_ms):   # 실질금리 상승 국면 → 롱은 그림자만
                        skey = f"VSX:{sym}:{now_ms}"
                        state["open"][skey] = {"strat": "VS", "symbol": sym, "dir": d, "entry_ms": now_ms,
                                               "exit_ms": now_ms + VS_HOLD_MS, "entry_px": px[sym],
                                               "bar_chg": round(chg, 2), "macro": tag, "d_real": dr,
                                               "shadow": True}
                        rep["opened"].append(skey)
                        continue
                    key = f"VS:{sym}:{now_ms}"
                    state["open"][key] = {"strat": "VS", "symbol": sym, "dir": d, "entry_ms": now_ms,
                                          "exit_ms": now_ms + VS_HOLD_MS, "entry_px": px[sym],
                                          "bar_chg": round(chg, 2), "macro": tag, "d_real": dr}
                    rep["opened"].append(key)
                    send(f"[VS {'롱' if d > 0 else '숏'} 진입] {sym}\n"
                         f"1시간봉 {chg:+.2f}% · 거래량 폭발 (z≥3, 2×ATR 이상)\n"
                         f"기준가 {px[sym]} · 청산 예정 {fmt_t(now_ms + VS_HOLD_MS)} (12h)\n"
                         f"실질금리 국면: {tag}{'' if dr is None else f' ({dr:+.0f}bp)'}\n"
                         f"보유 중 {n_live(state)}개 · 페이퍼")
                except Exception as e:
                    rep["errors"].append(f"VS {sym}: {e}")

    if first and not rep["errors"]:
        state["bootstrapped"] = True
        changed = True
        send(f"[신호봇 시작] {_switches()}\n"
             f"매시 {RUN_MINUTE:02d}분 확인 · 규칙 고정(페이퍼)")

    # ④ 주간 요약 (월 09시 KST 이후 첫 실행)
    kst = datetime.fromtimestamp(now_ms / 1000, KST)
    wk = kst.strftime("%G-W%V")
    if kst.weekday() == 0 and kst.hour >= 9 and state["weekly"] != wk:
        state["weekly"] = wk
        changed = True
        S = state["stats"]
        send(f"[주간 요약] {wk}\n"
             f"FR 롱: {summary_line(S.get('FR'))}  (기대 {EXPECT['FR']})\n"
             f"VS 롱: {summary_line(S.get('VS_L'))}\n"
             f"VS 숏: {summary_line(S.get('VS_S'))}  (VS 기대 {EXPECT['VS']})\n"
             f"보유 중 {n_live(state)}개\n\n"
             f"{macro_line(state.get('macro'))}\n"
             f"실질금리 필터: {'ON' if MACRO_FILTER else 'OFF'}"
             f"{' · 현재 롱 차단 중' if macro_block(state, now_ms) else ''}\n"
             f"  차단된 FR (그림자): {summary_line(S.get('FR_차단'))}\n"
             f"  차단된 VS롱 (그림자): {summary_line(S.get('VS_L_차단'))}\n"
             f"  → 그림자 평균이 마이너스면 필터가 손실을 막아준 것\n"
             f"실질금리 국면별 (11/22 이후 진입분 · 가설: 하락·보합 > 상승)\n"
             + "\n".join(f"  {k} {t}: {summary_line(S.get(f'{k}@{t}'))}"
                          for k in ("FR", "VS_L") for t in ("하락", "보합", "상승")))
    return changed, rep


# ───────────────── 백그라운드 루프 ─────────────────
def _parse(val):
    try:
        s = {**empty_state(), **(json.loads(val) if val else {})}
        # 구버전(FR 전용) 상태 호환
        for k in list(s["open"]):
            if ":" not in k:
                p = s["open"].pop(k)
                s["open"][f"FR:{k}"] = {"strat": "FR", "dir": 1, **p}
        if "n" in s["stats"]:
            s["stats"] = {"FR": s["stats"]}
        return s
    except Exception:
        return None


def _merge(local, remote):
    """메모리 모드 중 쌓인 상태 + Upstash 원본 병합 (원본 유실 방지)."""
    for k, v in remote["open"].items():
        local["open"].setdefault(k, v)
    for sym, t in remote["seen"].items():
        local["seen"][sym] = max(t, local["seen"].get(sym, 0))
    local["vs_bar"] = max(local.get("vs_bar", 0), remote.get("vs_bar", 0))
    for k, rs in remote["stats"].items():
        ls = _st(local, k)
        for f in ("n", "sum_bp", "wins"):
            ls[f] += rs.get(f, 0)
    local["weekly"] = max(local["weekly"], remote["weekly"])
    local["bootstrapped"] = local["bootstrapped"] or remote["bootstrapped"]


def _sync():
    """메모리 모드 → 저장 모드 복귀 시도. 성공하면 True."""
    ok, val = r_cmd("GET", STATE_KEY)
    if not ok:
        return False
    remote = _parse(val)
    if remote is None:
        return False
    _merge(_state, remote)
    _info["persist"] = True
    print("[신호봇] Upstash 복구 → 병합 후 저장 모드 복귀")
    return True


_gen = {"n": 0}
STALL_SEC = 45 * 60


def _stage(name):
    _info["stage"] = name
    _info["stage_since"] = int(time.time() * 1000)


def _loop(gen):
    global _state
    while True:
        if gen != _gen["n"]:
            print(f"[신호봇] 루프 {gen} 종료 (새 루프 {_gen['n']}로 교체됨)")
            return
        try:
            now = datetime.now(timezone.utc)
            nxt = now.replace(minute=RUN_MINUTE, second=0, microsecond=0)
            if nxt <= now:
                nxt += timedelta(hours=1)
            _stage(f"대기 (다음 실행 {fmt_t(int(nxt.timestamp() * 1000))})")
            time.sleep(max(5, (nxt - now).total_seconds()))
            if gen != _gen["n"]:
                return
            lock = _info["lock"]
            with lock:
                mem_note = None
                if _state is None:
                    _stage("Upstash 상태 읽기")
                    ok, val = r_cmd("GET", STATE_KEY)
                    _state = _parse(val) if ok else None
                    if _state is None:
                        _state = empty_state()
                        _info["persist"] = False
                if not _info["persist"]:
                    _stage("Upstash 복구 시도")
                    if not _sync():
                        mem_note = "Upstash 사용 불가 → 메모리 모드 (신호·알림 정상, 재시작 시 보유목록 초기화)"
                _stage("신호 확인 (run_once)")
                changed, rep = run_once(_state, int(time.time() * 1000),
                                        push_closed=lambda rec: r_cmd("LPUSH", CLOSED_KEY, json.dumps(rec)))
                if gen != _gen["n"]:
                    return
                if changed and _info["persist"]:
                    _stage("Upstash 저장")
                    ok, err = r_cmd("SET", STATE_KEY, json.dumps(_state))
                    if not ok:
                        _info["persist"] = False      # 다음 시간에 병합 후 재시도
                        rep["errors"].append(f"상태 저장 실패 → 메모리 모드: {str(err)[:100]}")
                if mem_note:
                    rep["errors"].append(mem_note)
                _info["runs"] += 1
                _info["last_run"] = int(time.time() * 1000)
                _info["last_error"] = "; ".join(rep["errors"])[:500] or None
                if _info["persist"]:
                    r_cmd("SET", INFO_KEY, json.dumps(_info_public()))
                if rep["opened"] or rep["closed"] or rep["errors"]:
                    print(f"[신호봇] {rep}")
        except Exception:
            _info["last_error"] = traceback.format_exc()[-500:]
            print("[신호봇] loop error", _info["last_error"])
            time.sleep(60)


def _spawn(reason):
    _gen["n"] += 1
    _info["lock"] = threading.Lock()      # 멈춘 루프가 쥔 잠금과 분리
    t = threading.Thread(target=_loop, args=(_gen["n"],), daemon=True, name=f"signal_bot_{_gen['n']}")
    t.start()
    print(f"[신호봇] 루프 {_gen['n']} 시작 ({reason})")
    return t


def _watch():
    t = None
    while True:
        try:
            if t is None or not t.is_alive():
                t = _spawn("최초 시작" if t is None else "스레드 종료 감지")
            else:
                since = _info.get("stage_since") or 0
                stuck = (not str(_info.get("stage", "")).startswith("대기")
                         and since and time.time() * 1000 - since > STALL_SEC * 1000)
                if stuck:
                    _info["stalls"] = _info.get("stalls", 0) + 1
                    msg = f"'{_info.get('stage')}' 단계에서 {STALL_SEC // 60}분 넘게 멈춤"
                    _info["last_error"] = f"루프 재시작: {msg}"
                    telegram(f"⚠️ [신호봇] {msg} → 루프를 새로 띄웁니다")
                    t = _spawn(msg)
        except Exception as e:
            print("[신호봇] watch error", e)
        time.sleep(60)


def start():
    if _info["started"]:
        return
    _info["started"] = True
    _info["pid"] = os.getpid()
    threading.Thread(target=_watch, daemon=True, name="signal_bot_watch").start()
    macro_watch.start(telegram)       # 매크로 브리핑은 별도 스레드 (신호봇 루프와 독립)


# ───────────────── 라우트 (메모리만 · Upstash 안 씀) ─────────────────
def _info_public():
    d = {k: v for k, v in _info.items() if k != "lock"}
    d["루프"] = _gen["n"]
    d["saved_at"] = int(time.time() * 1000)
    return d


def _status_info():
    d = {k: v for k, v in _info.items() if k != "lock"}
    d["stage_since"] = fmt_t(d.get("stage_since"))
    d["last_run"] = fmt_t(d.get("last_run"))
    d["루프"] = _gen["n"]
    return d


_remote = {"t": 0, "state": None, "info": None}


def _remote_view():
    """웹 프로세스 ≠ 신호봇 프로세스일 때 Upstash 기록을 읽음 (60초 캐시)."""
    c = _remote
    if time.time() - c["t"] > 60:
        ok1, v1 = r_cmd("GET", STATE_KEY)
        ok2, v2 = r_cmd("GET", INFO_KEY)
        c["state"] = _parse(v1) if ok1 and v1 else None
        try:
            c["info"] = json.loads(v2) if ok2 and v2 else None
        except Exception:
            c["info"] = None
        c["t"] = time.time()
    return c["state"], c["info"]


@fr_bp.route("/fr/status")
def route_status():
    s, info, src = _state, None, "이 프로세스 메모리"
    if _info.get("pid") not in (None, os.getpid()):
        s, info = _remote_view()
        src = "Upstash 기록 (신호봇은 다른 프로세스에서 실행 중)"
    if info is None:
        info = _info_public()
    info = {**info, "stage_since": fmt_t(info.get("stage_since")), "last_run": fmt_t(info.get("last_run")),
            "saved_at": fmt_t(info.get("saved_at"))}
    if s is None:
        return jsonify({"state": "아직 로드 전 (다음 매시 03분에 로드)", "출처": src, **info})
    return jsonify({
        "FR 롱": summary_line(s["stats"].get("FR")),
        "VS 롱": summary_line(s["stats"].get("VS_L")),
        "VS 숏": summary_line(s["stats"].get("VS_S")),
        "보유": [{"전략": v["strat"], "코인": v["symbol"], "방향": "롱" if v["dir"] > 0 else "숏",
                "진입": fmt_t(v["entry_ms"]), "청산예정": fmt_t(v["exit_ms"]), "진입가": v["entry_px"]}
               for v in sorted(s["open"].values(), key=lambda x: x["exit_ms"]) if not v.get("shadow")],
        "필터 차단 FR(그림자)": summary_line(s["stats"].get("FR_차단")),
        "필터 차단 VS롱(그림자)": summary_line(s["stats"].get("VS_L_차단")),
        "롱 차단 중": macro_block(s, int(time.time() * 1000)),
        "신호": _switches(),
        "실질금리": macro_line(s.get("macro")),
        "저장": "Upstash 저장 중" if info.get("persist") else "메모리 모드 (Upstash 불가)",
        "last_run": info.get("last_run"), "runs": info.get("runs"), "last_error": info.get("last_error"),
        "stage": info.get("stage"), "stage_since": info.get("stage_since"), "stalls": info.get("stalls"),
        "루프": info.get("루프"), "기록 시각": info.get("saved_at"), "출처": src,
    })


@fr_bp.route("/fr/export")
def route_export():
    """청산 기록 원본(실제+그림자). MACRO_KEY가 설정돼 있으면 ?key= 필요."""
    from flask import request
    key = os.environ.get("MACRO_KEY")
    if key and request.args.get("key") != key:
        return jsonify({"error": "key 필요"}), 403
    ok, rows = r_cmd("LRANGE", CLOSED_KEY, 0, -1)
    if not ok:
        return jsonify({"error": str(rows)[:200]}), 500
    out = []
    for x in rows or []:
        try:
            out.append(json.loads(x))
        except Exception:
            continue
    return jsonify({"n": len(out), "closed": out})


@fr_bp.route("/fr/test")
def route_test():
    out = {}
    try:
        out["bybit_btc_funding"] = funding_history("BTCUSDT")[-1]
        out["bybit_btc_last_1h_bar"] = klines_1h("BTCUSDT")[-1][:5]
        out["bybit"] = "ok"
    except Exception as e:
        out["bybit"] = f"실패: {e}"
    try:
        px = prices()
        out["missing_symbols"] = [s for s in ALL_SYMBOLS if s not in px]
    except Exception as e:
        out["prices"] = f"실패: {e}"
    try:
        out["real_yield(재무부)"] = macro_line(with_timeout(macro_snapshot, 20))
    except Exception as e:
        out["real_yield"] = f"실패: {e}"
    ok, res = r_cmd("EXISTS", STATE_KEY)
    out["upstash"] = "ok" if ok else f"실패: {str(res)[:200]}"
    out["upstash_db"] = "신호봇 전용(FR_)" if _env("FR_UPSTASH_REDIS_REST_URL") else "스크리너와 공용"
    telegram("[신호봇 연결 테스트] 이 메시지가 보이면 텔레그램 OK")
    out["telegram"] = "전송함 — 텔레그램 확인"
    return jsonify(out)
