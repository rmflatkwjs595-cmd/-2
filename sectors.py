# -*- coding: utf-8 -*-
"""나만의 미국주식 애널리스트 - 섹터 전망 · 미국장 시간대 시나리오 엔진.

build_db.py(배치)와 app.py(백엔드)가 함께 쓴다. 표준 라이브러리 + requests만 사용.

  collect_global            선행·위험 지표(SOX·VIX·미10년물·달러인덱스) + 원/달러
  build_sector_stats        GICS 11대 섹터의 수익률·거래대금·자금흐름·뉴스로 점수 산출
  build_intraday            VIX·금리·달러·섹터 전망을 결합한 KST 5구간 미국장 시나리오

원자료는 모두 Yahoo Finance 공개 API에서 받는다.
"""

import json
import time

import analyst

SECTOR_NAMES = {
    "TECH": "기술",
    "SEMI": "반도체",
    "HLTH": "헬스케어",
    "FIN": "금융",
    "ENRG": "에너지",
    "INDU": "산업재",
    "COND": "경기소비재",
    "CONS": "필수소비재",
    "UTIL": "유틸리티",
    "COMM": "커뮤니케이션",
    "MATS": "소재",
}

# 한국시간(KST) 기준 미국장 구간 — 동부시간(EST/EDT) 병기
SESSION_SLOTS = (
    ("18:00", "23:30", "프리마켓 (ET 04:00~09:30)"),
    ("23:30", "01:00", "정규장 오픈 (ET 09:30~11:00)"),
    ("01:00", "04:00", "미드데이 (ET 11:00~14:00)"),
    ("04:00", "06:00", "파워아워 · 마감 (ET 14:00~16:00)"),
    ("06:00", "10:00", "애프터마켓 (ET 16:00~20:00)"),
)

INDEX_MARKET = (
    ("^GSPC", "S&P500"),
    ("^IXIC", "나스닥"),
    ("^DJI", "다우존스"),
    ("^RUT", "러셀2000"),
)
INDEX_GLOBAL = (
    ("^SOX", "필라델피아 반도체"),
    ("^VIX", "VIX"),
    ("^TNX", "미 10년물"),
    ("DX-Y.NYB", "달러인덱스"),
)


# ------------------------------------------------------------------ 섹터 집계(DB)
def _weighted_return(members, days):
    """시가총액 가중 섹터 수익률(%)"""
    total_w = 0.0
    acc = 0.0
    for m in members:
        closes = m["closes"]
        if len(closes) <= days:
            continue
        base = closes[-1 - days]
        if not base:
            continue
        r = (closes[-1] / base - 1.0) * 100.0
        w = m.get("market_value") or 0
        if w <= 0:
            w = 1.0
        acc += r * w
        total_w += w
    if total_w <= 0:
        return None
    return acc / total_w


def _load_stock_data(conn):
    if conn.row_factory is None:
        conn.row_factory = __import__("sqlite3").Row
    stocks = []
    for r in conn.execute(
            "SELECT code,name,market,price,change_pct,volume,trading_value,"
            "market_value,industry_no,industry_name FROM stocks").fetchall():
        code = r["code"]
        bars = conn.execute("SELECT date,close,volume FROM bars WHERE code=? "
                            "ORDER BY date DESC LIMIT 26", (code,)).fetchall()
        bars = list(reversed(bars))
        stocks.append({
            "code": code, "name": r["name"], "market": r["market"],
            "price": r["price"], "change_pct": r["change_pct"],
            "volume": r["volume"] or 0, "trading_value": r["trading_value"] or 0,
            "market_value": r["market_value"] or 0,
            "industry_no": str(r["industry_no"] or ""),
            "industry_name": r["industry_name"] or SECTOR_NAMES.get(
                str(r["industry_no"] or ""), ""),
            "closes": [b["close"] for b in bars],
            "vols": [b["volume"] or 0 for b in bars],
        })
    return stocks


def _flow_stats(stock):
    """달러 거래대금($M) 5·20일 평균과 자금흐름(상승일 거래대금 − 하락일 거래대금)."""
    closes, vols = stock["closes"], stock["vols"]
    vals = [(b or 0) * (c or 0) for b, c in zip(vols, closes)]     # 달러 거래대금
    v5 = sum(vals[-5:]) / max(1, len(vals[-5:])) / 1e6
    v20 = sum(vals[-20:]) / max(1, len(vals[-20:])) / 1e6
    growth = (v5 / v20 - 1.0) * 100.0 if v20 > 0 else 0.0
    net5 = net20 = 0.0
    for i in range(1, len(closes)):
        sign = 1 if closes[i] >= closes[i - 1] else -1
        dv = vals[i] / 1e6
        if i >= len(closes) - 5:
            net5 += sign * dv
        net20 += sign * dv
    return {"turn5": v5, "turn20": v20, "value_growth": growth,
            "net5": net5, "net20": net20}


def _news_stats(conn, codes, trade_date, days=7):
    """최근 뉴스 키워드 모멘텀(0~100)."""
    if not codes:
        return 50.0, 0, 0
    marks = ",".join("?" * len(codes))
    rows = conn.execute(
        "SELECT code,title,dt FROM news WHERE code IN (%s) ORDER BY dt DESC" % marks,
        tuple(codes)).fetchall()
    cutoff = _shift_date(trade_date, -days)
    pos, neg, per = 0, 0, {}
    for r in rows:
        dt = (r["dt"] or "")[:10]
        if cutoff and dt < cutoff:
            continue
        if per.get(r["code"], 0) >= 2:
            continue
        title = (r["title"] or "").lower()
        hit = None
        for w in analyst.POS_WORDS:
            if w in title:
                hit = "p"
                break
        if hit is None:
            for w in analyst.NEG_WORDS:
                if w in title:
                    hit = "n"
                    break
        if not hit:
            continue
        per[r["code"]] = per.get(r["code"], 0) + 1
        if hit == "p":
            pos += 1
        else:
            neg += 1
    if pos + neg == 0:
        return 50.0, 0, 0
    # 헤드라인 수가 많을수록 점수가 100에 붙지 않도록 긍정 비율로 환산한다
    share = pos / float(pos + neg)
    score = analyst.clamp(50.0 + (share - 0.45) * 110.0)
    return round(score, 1), pos, neg


def _shift_date(date_str, days):
    import datetime
    try:
        d = datetime.date(*[int(x) for x in date_str.split("-")])
    except Exception:                                       # noqa: BLE001
        return ""
    return (d + datetime.timedelta(days=days)).isoformat()


def _pct_rank(value, values):
    if not values:
        return 50.0
    lo, hi = min(values), max(values)
    if hi <= lo:
        return 50.0
    return (value - lo) / (hi - lo) * 100.0


def build_sector_stats(conn, groups, trade_date, log=print, min_members=3):
    """GICS 11대 섹터별 강세·약세 점수와 대장주를 계산한다."""
    stocks = _load_stock_data(conn)
    by_no = {}
    for s in stocks:
        if not s["industry_no"]:
            continue
        by_no.setdefault(s["industry_no"], []).append(s)

    scores = {r["code"]: r["score"] for r in
              conn.execute("SELECT code,score FROM analysis").fetchall()}

    raw = []
    for no, members in by_no.items():
        g = groups.get(no) or {}
        stat = [_flow_stats(m) for m in members]
        net5 = sum(x["net5"] for x in stat)
        net20 = sum(x["net20"] for x in stat)
        turn5 = sum(x["turn5"] for x in stat)
        growth = (sum(x["value_growth"] * max(x["turn5"], 1) for x in stat) /
                  max(sum(max(x["turn5"], 1) for x in stat), 1))
        ret1 = _weighted_return(members, 1)
        ret5 = _weighted_return(members, 5)
        ret20 = _weighted_return(members, 20)
        up = sum(1 for m in members if (m["change_pct"] or 0) > 0)
        breadth = up / len(members) * 100.0
        news, npos, nneg = _news_stats(conn, [m["code"] for m in members], trade_date)
        flow_intensity = (net5 / turn5 * 100.0) if turn5 > 0 else 0.0
        raw.append({
            "no": no, "name": (g.get("name") or SECTOR_NAMES.get(no) or
                               members[0]["industry_name"] or no),
            "members": members, "n": len(members),
            "day_chg": (ret1 if ret1 is not None else
                        sum((m["change_pct"] or 0) for m in members) / len(members)),
            "ret1": ret1, "ret5": ret5, "ret20": ret20,
            "flow5": net5, "flow20": net20, "turn5": turn5,
            "value_growth": growth, "flow_intensity": flow_intensity,
            "breadth": breadth, "news": news, "news_pos": npos, "news_neg": nneg,
        })

    cand = [r for r in raw if r["n"] >= min_members]
    if len(cand) < 8:
        cand = [r for r in raw if r["n"] >= 2]
    pool = cand or raw

    def ranks(key):
        return [r[key] for r in pool if r[key] is not None]

    v_ret1, v_ret5, v_ret20 = ranks("ret1"), ranks("ret5"), ranks("ret20")
    v_flow, v_growth = ranks("flow_intensity"), ranks("value_growth")
    v_news, v_breadth = ranks("news"), ranks("breadth")

    for r in raw:
        if r not in pool or r["ret5"] is None:
            r["score"] = None
            continue
        p1 = _pct_rank(r["ret1"] if r["ret1"] is not None else 0, v_ret1)
        p5 = _pct_rank(r["ret5"], v_ret5)
        p20 = _pct_rank(r["ret20"] if r["ret20"] is not None else 0, v_ret20)
        pf = _pct_rank(r["flow_intensity"], v_flow)
        pv = _pct_rank(r["value_growth"], v_growth)
        pn = _pct_rank(r["news"], v_news)
        pb = _pct_rank(r["breadth"], v_breadth)
        r["score"] = round(0.14 * p1 + 0.22 * p5 + 0.12 * p20 + 0.20 * pf +
                           0.16 * pv + 0.10 * pn + 0.06 * pb, 1)

    ranked = [r for r in pool if r["score"] is not None]
    ranked.sort(key=lambda r: -r["score"])

    def leaders(r):
        def rank_key(m):
            closes = m["closes"]
            ret5 = ((closes[-1] / closes[-6] - 1) * 100) if len(closes) > 5 else 0
            return 0.80 * (scores.get(m["code"]) or 40) + \
                0.20 * analyst.clamp(50 + ret5 * 3)
        members = sorted(r["members"], key=lambda m: -rank_key(m))
        out = []
        for i, m in enumerate(members[:3]):
            chg = ((m["closes"][-1] / m["closes"][-2] - 1) * 100
                   if len(m["closes"]) > 1 else 0)
            out.append({"code": m["code"], "name": m["name"],
                        "price": m["price"], "chg": round(chg, 2),
                        "score": scores.get(m["code"]), "rank": i + 1})
        return out

    def money(v):
        return "%+.0fM" % (v / 1.0) if v is not None else "-"

    def pack(r, kind):
        ret5 = r["ret5"] or 0.0
        ret20 = r["ret20"] or 0.0
        if kind == "strong":
            reason = ("5일 %+.1f%% · 20일 %+.1f%% · 5일 자금흐름 %s · "
                      "거래대금 %+.0f%% · 뉴스 %d점") % (
                ret5, ret20, money(r["flow5"]), r["value_growth"], r["news"])
        else:
            reason = ("5일 %+.1f%% · 20일 %+.1f%% · 5일 자금흐름 %s · "
                      "상승종목 %d/%d · 뉴스 %d점") % (
                ret5, ret20, money(r["flow5"]),
                int(round(r["breadth"] * r["n"] / 100)), r["n"], r["news"])
        return {
            "no": r["no"], "name": r["name"], "kind": kind,
            "score": r["score"],
            "day_chg": round(r["day_chg"], 2) if r["day_chg"] is not None else None,
            "ret1": round(r["ret1"] or 0, 1),
            "ret5": round(ret5, 1), "ret20": round(ret20, 1),
            "flow5": round(r["flow5"], 0), "flow20": round(r["flow20"], 0),
            "value_growth": round(r["value_growth"], 0),
            "news": r["news"], "breadth": round(r["breadth"], 0),
            "n": r["n"], "leaders": leaders(r), "reason": reason,
        }

    strong, weak = [], []
    for r in ranked[:6]:
        strong.append(pack(r, "strong"))
    for r in ranked[-3:]:
        if any(s["no"] == r["no"] for s in strong):
            continue
        weak.append(pack(r, "weak"))
    weak.reverse()

    all_row = [{"no": r["no"], "name": r["name"], "score": r["score"],
                "day_chg": round(r["day_chg"], 2) if r["day_chg"] is not None else None,
                "ret5": round(r["ret5"] or 0, 1), "flow5": round(r["flow5"], 0),
                "n": r["n"]} for r in ranked]
    all_row += [{"no": r["no"], "name": r["name"], "score": None,
                 "day_chg": round(r["day_chg"], 2) if r["day_chg"] is not None else None,
                 "ret5": round(r["ret5"] or 0, 1) if r["ret5"] is not None else None,
                 "flow5": round(r["flow5"], 0), "n": r["n"]}
                for r in raw if r["score"] is None]

    log("    섹터 %d개 (점수 산출 %d개) · 강세 %s / 약세 %s" % (
        len(raw), len(ranked), [s["name"] for s in strong], [s["name"] for s in weak]))
    return {"strong": strong, "weak": weak, "all": all_row,
            "count": len(raw), "scored": len(ranked)}


# ------------------------------------------------------------------ 장중 시나리오
def _ro(word):
    """'조선' + 로/으로."""
    return word + ("으로" if analyst._has_jong(word) else "로")


def build_intraday(market, glob, sectors, trade_date):
    """KST 기준 미국장 5구간(프리마켓~애프터마켓) 시나리오."""
    idx = {i["code"]: i for i in (market.get("indices") or [])}
    sp, nq = idx.get("^GSPC") or {}, idx.get("^IXIC") or {}
    dq, ru = idx.get("^DJI") or {}, idx.get("^RUT") or {}
    us = {g["code"]: g for g in (glob.get("indices") or [])}
    sox, vix = us.get("^SOX") or {}, us.get("^VIX") or {}
    tnx, dxy = us.get("^TNX") or {}, us.get("DX-Y.NYB") or {}
    fx = glob.get("fx") or market.get("fx") or {}

    s_pct = sp.get("change_pct") or 0
    n_pct = nq.get("change_pct") or 0
    d_pct = dq.get("change_pct") or 0
    r_pct = ru.get("change_pct") or 0
    x_pct = sox.get("change_pct") or 0
    vix_val = vix.get("value") or 0
    vix_pct = vix.get("change_pct") or 0
    tnx_val = tnx.get("value") or 0
    tnx_pct = tnx.get("change_pct") or 0
    dxy_pct = dxy.get("change_pct") or 0
    fx_val = fx.get("value")
    fx_pct = fx.get("change_pct") or 0

    # 위험선호 점수: 지수 상승 + SOX 강세 − VIX·금리·달러 상승
    bias = 0.34 * s_pct + 0.30 * n_pct + 0.12 * d_pct + 0.10 * r_pct + 0.20 * x_pct
    risk_pen = 0.045 * vix_pct + 0.10 * tnx_pct + 0.06 * dxy_pct
    gap = analyst.clamp(bias - risk_pen, -2.6, 2.6)
    sp_close = sp.get("value") or 0
    sp_prev_pct = s_pct
    sp_ma20, sp_ma60 = sp.get("ma20"), sp.get("ma60")

    strong = sectors.get("strong") or []
    weak = sectors.get("weak") or []
    lead = strong[0] if strong else {}
    second = strong[1] if len(strong) > 1 else {}
    dest = strong[2] if len(strong) > 2 else (second or {})
    lag = weak[0] if weak else {}

    def pcttxt(v):
        return "%+.2f%%" % (v or 0)

    def money(v):
        if v is None:
            return "-"
        return "%+.0fM" % v

    if vix_val >= 28:
        vix_txt = "공포 구간(VIX %.1f)" % vix_val
    elif vix_val >= 20:
        vix_txt = "경계 구간(VIX %.1f)" % vix_val
    else:
        vix_txt = "안정 구간(VIX %.1f)" % vix_val

    direction = "상승 출발" if gap >= 0.30 else "하락 출발" if gap <= -0.30 else "보합 출발"
    tone = "up" if gap >= 0.30 else "down" if gap <= -0.30 else "mixed"

    open_lo = sp_close * (1 + (gap - 0.25) / 100)
    open_hi = sp_close * (1 + (gap + 0.25) / 100)

    lead_nm = lead["name"] if lead else "주도 섹터"
    lead_pick = lead["leaders"][0]["name"] if lead.get("leaders") else "-"

    # ---- 0) 18:00~23:30 KST 프리마켓
    s0 = {
        "strategy": "관망" if abs(gap) < 0.30 else ("분할매수" if gap >= 0.5 and tone == "up" else "관망"),
        "flow": "유럽장 마감~미국 프리마켓(ET 04:00~09:30)에 실적·가이던스 뉴스가 먼저 반영 — "
                "%s 대장주(%s) 프리마켓 갭 강도 탐색" % (lead_nm, lead_pick),
        "checks": [
            "프리마켓은 유동성이 얇아 갭 추격보다 거래량이 붙는 종목만 후보로 남기기",
            "전일 시간외·오늘 프리마켓에서 실적 발표(어닝 서프라이즈/가이던스 하향) 종목 확인",
            "SOX %s · VIX %s — 반도체·위험선호가 같은 방향인지 먼저 확인" % (
                pcttxt(x_pct), pcttxt(vix_pct)),
        ],
        "basis": "프리마켓(KST 18:00~23:30 · ET 04:00~09:30) · S&P500 %s · SOX %s" % (
            pcttxt(s_pct), pcttxt(x_pct)),
        "range": "S&P500 예상 갭 %s (%s ~ %s)" % (
            pcttxt(gap), format(open_lo, ",.1f"), format(open_hi, ",.1f")),
    }

    # ---- 1) 23:30~01:00 KST 정규장 오픈
    checks1 = []
    if abs(gap) >= 0.5:
        checks1.append("개장 30분 거래대금이 전일 같은 시간대의 110%를 넘는지 — 갭에 힘이 실린 신호")
    else:
        checks1.append("개장 30분 S&P500 거래대금과 상승 종목 수(브레드스)로 방향 확인")
    checks1.append("갭 상승 후 30분 안에 시가(%s)를 이탈하면 '갭 메우기'로 보고 추격 중단" %
                   format(sp_close * (1 + gap / 100), ",.1f"))
    checks1.append("미 10년물 %s%% (%s) — 금리 급등이면 성장주(나스닥)부터 눌립니다" % (
        ("%.2f" % tnx_val) if tnx_val else "-", pcttxt(tnx_pct)))
    if vix_val >= 20:
        checks1.append(vix_txt + " — 지수 반등에도 변동성 확대 구간이라 손절가를 좁게")

    f1 = "개장 직후엔 %s·%s 대형주에 프로그램 매수·매도가 몰립니다" % (
        "S&P500", "나스닥100")
    if lead:
        f1 += " · %s 대장주(%s) 시초 호가 확인" % (
            lead["name"], lead["leaders"][0]["name"] if lead.get("leaders") else "-")
    strat1 = ("공격" if gap >= 1.0 and tone == "up" else
              "분할매수" if gap >= 0.30 else
              "관망" if gap <= -0.30 else "분할매수")

    cross = None
    if lag and "반도체" in (lag.get("name") or "") and x_pct >= 1.5:
        cross = ("SOX %s 급등 vs 전일 반도체 섹터 5일 %+.1f%% — 갭 반등 시도가 나올 수 있으나 "
                 "낙폭을 되돌리는지로 진위 판단" % (pcttxt(x_pct), lag.get("ret5") or 0))
        checks1.append(cross)

    s1 = {
        "strategy": strat1,
        "flow": f1,
        "checks": checks1,
        "basis": "S&P500 %s · 나스닥 %s · 러셀2000 %s · SOX %s → 추정 갭 %s" % (
            pcttxt(s_pct), pcttxt(n_pct), pcttxt(r_pct), pcttxt(x_pct), pcttxt(gap)),
        "range": "%s ~ %s" % (format(open_lo, ",.1f"), format(open_hi, ",.1f")),
    }

    # ---- 2) 01:00~04:00 KST 미드데이
    f2 = ""
    if lead:
        f2 = "%s가 5일 %+.1f%%, 5일 자금흐름 %s으로 자금이 가장 먼저 붙는 자리 — 대장주 %s" % (
            lead["name"], lead.get("ret5") or 0, money(lead.get("flow5")),
            ", ".join(l["name"] for l in (lead.get("leaders") or [])[:2]))
    if second:
        f2 += " · 2차 후보 %s(5일 %+.1f%%)" % (second["name"], second.get("ret5") or 0)
    checks2 = []
    if lead:
        checks2.append("%s 섹터가 +1.5%%를 넘고 상승 종목이 %d/%d 이상이면 주도 섹터 확정" %
                       (lead["name"], max(1, int(lead["n"] * 0.6)), lead["n"]))
        checks2.append("나스닥100 vs 러셀2000 상대강도 — 대형주 쏠림인지 순환매인지 구분")
    if lead.get("leaders"):
        lc = lead["leaders"][0]
        checks2.append("%s가 전일 고가(%s)를 거래량과 함께 돌파하는지" % (
            lc["name"], format((lc.get("price") or 0) * 1.02, ",.2f")))
    checks2.append("미국 오전 경제지표(ET 08:30·10:00 발표) — 발표 직후 30분 변동성 주의")
    if not lead:
        checks2.append("섹터별 상승 종목 수 상위 3개를 장중에 직접 확인")
        checks2.append("개장 강했던 종목이 ET 12시(01:00 KST)까지 상승을 유지하는지로 판단")
    strat2 = "공격" if tone == "up" and lead else ("분할매수" if lead else "관망")
    s2 = {
        "strategy": strat2,
        "flow": f2 or "주도 섹터가 아직 뚜렷하지 않아 섹터별 상승 종목 수로 후보를 압축합니다",
        "checks": checks2,
        "basis": "S&P500 %s · SOX %s · 금리 %s%% · 섹터 강세 상위 %s" % (
            pcttxt(s_pct), pcttxt(x_pct), ("%.2f" % tnx_val) if tnx_val else "-",
            ", ".join(s["name"] for s in strong[:3]) or "-"),
        "range": "S&P500 %s ~ %s" % (
            format(sp_close * (1 + (gap - 0.2) / 100), ",.1f"),
            format(sp_close * (1 + (gap + 0.6) / 100), ",.1f")),
    }

    # ---- 3) 04:00~06:00 KST 파워아워·마감
    f3 = ""
    if lead and dest:
        f3 = "%s 차익실현 물량 → %s 순환매 이동 후보" % (lead["name"], _ro(dest["name"]))
    if lag:
        f3 += " · %s는 5일 %+.1f%%로 낙폭이 커 반등 시도 자리" % (
            lag["name"], lag.get("ret5") or 0)
    checks3 = [
        "S&P500 20일선(%s) 위에서 눌림이 멈추는지 — 이탈하면 오후 반등은 제한적" %
        (format(sp_ma20, ",.1f") if sp_ma20 else "-"),
        "파워아워엔 기관 마감 매수(종가 부근 매수)가 몰려 추세가 강화되는 시간",
        "당일 상승 폭 상위 종목의 윗꼬리 길이 — 차익실현 시작 신호",
    ]
    if lead.get("leaders"):
        s3_stock = lead["leaders"][0]
        checks3.append("%s 5일선(%s 부근) 지지 여부로 1차 분할 자리 판단" % (
            s3_stock["name"], format((s3_stock.get("price") or 0) * 0.96, ",.2f")))
    s3 = {
        "strategy": "관망" if tone == "down" else "분할매수",
        "flow": f3 or "오전 주도주 차익실현과 저평가 섹터 반등이 교차하는 구간",
        "checks": checks3,
        "basis": "강세 상위 %s / 약세 %s" % (
            ", ".join(s["name"] for s in strong[:3]) or "-",
            ", ".join(s["name"] for s in weak[:2]) or "-"),
        "range": "S&P500 %s ~ %s" % (
            format(sp_close * (1 + (gap - 0.7) / 100), ",.1f"),
            format(sp_close * (1 + (gap + 0.4) / 100), ",.1f")),
    }

    # ---- 4) 06:00~10:00 KST 애프터마켓
    cands = []
    for s in strong[:3]:
        for l in (s.get("leaders") or []):
            if (l.get("score") or 0) >= 50 and l.get("code"):
                cands.append("%s(%s, %d점)" % (l["name"], s["name"], l.get("score") or 0))
                break
    f4 = ("마감 후 실적 발표 종목의 시간외 급등락 감시 · 다음 세션 후보: " + " · ".join(cands)) \
        if cands else "마감 후 실적 발표 종목 위주로 시간외 흐름 확인"
    checks4 = [
        "ET 16:00(06:00 KST) 마감 직후 실적·가이던스 발표가 시간외에서 즉시 반영",
        "마감 동시호가 거래량이 전일 대비 130% 이상이면 기관·패시브 마감 매수로 해석",
        "달러인덱스 %s (%s) · 원/달러 %s — 다음 세션 외국인 수급의 방향 힌트" % (
            format(dxy.get("value") or 0, ",.2f"), pcttxt(dxy_pct),
            (format(fx_val, ",.1f") + "원") if fx_val else "-"),
    ]
    if lag:
        checks4.append("%s 섹터는 마감 무렵 낙폭 축소 여부로 다음 세션 반등 가능성 판단" % lag["name"])
    s4 = {
        "strategy": "분할매수" if tone != "down" else "관망",
        "flow": f4,
        "checks": checks4,
        "basis": "당일 갭 %s · 시간외 실적 발표와 다음 세션 시초 갭의 연결" % pcttxt(gap),
        "range": "종가 대비 ±1.5% 내외 변동성 유의",
    }

    slots = []
    for i, (start, end, title) in enumerate(SESSION_SLOTS):
        body = (s0, s1, s2, s3, s4)[i]
        slots.append({"start": start, "end": end, "title": title, **body})

    basis_lines = [
        "지수: S&P500 %s · 나스닥 %s · 다우 %s · 러셀2000 %s" % (
            pcttxt(s_pct), pcttxt(n_pct), pcttxt(d_pct), pcttxt(r_pct)),
        "위험: VIX %s (%s) · 미 10년물 %s%% (%s) · 달러인덱스 %s (%s)" % (
            format(vix_val, ",.2f") if vix_val else "-", pcttxt(vix_pct),
            ("%.2f" % tnx_val) if tnx_val else "-", pcttxt(tnx_pct),
            format(dxy.get("value") or 0, ",.2f"), pcttxt(dxy_pct)),
        "반도체: SOX %s (%s) · 필라델피아 반도체는 AI·기술주 방향의 선행 지표" % (
            format(sox.get("value") or 0, ",.2f"), pcttxt(x_pct)),
        "환율: 원/달러 %s원 (%s)" % (
            format(fx_val, ",.1f") if fx_val else "-", pcttxt(fx_pct)),
    ]
    summary = "%s — 추정 갭 %s, %s. %s" % (
        direction, pcttxt(gap),
        ("%s 주도 예상" % lead["name"]) if lead else "주도 섹터는 개장 후 확인",
        "파워아워까지 추세 유지 우위" if tone == "up" else
        "반등 시 매도 대응" if tone == "down" else "종목별 차별화 장세")
    return {
        "base_date": trade_date,
        "session": "다음 미국장",
        "gap": round(gap, 2), "tone": tone, "direction": direction,
        "kospi_base": sp_close,
        "index_name": "S&P500",
        "vix": vix_val,
        "summary": summary,
        "cross": cross,
        "basis": basis_lines, "slots": slots,
    }


def save(conn, key, obj):
    conn.execute("INSERT OR REPLACE INTO meta(k,v) VALUES(?,?)",
                 (key, json.dumps(obj, ensure_ascii=False)))
    conn.commit()
