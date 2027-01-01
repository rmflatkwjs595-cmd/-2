# -*- coding: utf-8 -*-
"""나만의 미국주식 애널리스트 - 배치 수집기.

Yahoo Finance 공개 차트/시세/재무 API에서 미국 주식 데이터를 모아 analyst.db 를 만든다.

    python3 build_db.py                 # 전체 수집(약 150종목 + 종목 마스터)
    python3 build_db.py --limit 20      # 소량 테스트
    python3 build_db.py --rebuild-only  # 네트워크 없이 DB의 원자료로 재분석
    python3 build_db.py --rebuild-only --reseed-sim  # + 과거 시뮬 추천을 지금 로직으로 재현

수집 항목
  · 시장: S&P500·나스닥·다우·러셀2000 지수, VIX·미10년물·달러인덱스·원/달러, 지수 일봉
  · 종목: S&P500 + 나스닥100 + 서학개미 인기주/반도체/AI/바이오/에너지 약 150종목
  · 일봉 500일 · 주봉 260주 · 월봉 120개월(야후 차트), 년봉은 월봉에서 집계
  · 재무(야후 fundamentals-timeseries): 연간 매출·영업이익·순이익·자본·발행주식수
    → PER·PBR·ROE·EPS·영업이익률 등을 계산
  · 뉴스(야후 RSS 헤드라인) 15건
  · 산출: 종목 리포트 + GICS 11대 섹터 강세/약세 전망 + 5구간 장중 시나리오(meta)
  · 추천 이력: 그날 Top Pick을 recommendation_history에 'pending'으로 기록하고,
    이후 실제 일봉으로 목표가 도달(hit_target)·손절가 이탈(hit_stop)·
    20거래일 만료(expired)를 자동 채점해 복기 코멘트를 남긴다.
    확정된 실전 사례는 ml_model 학습에서 3배 가중치로 다시 학습된다(오답 복기).
"""

import argparse
import json
import os
import re
import sqlite3
import sys
import time
import urllib.parse
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor

import requests

import analyst
import ml_model
import review_learner
import sectors

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR") or HERE
DB_PATH = os.path.join(DATA_DIR, "analyst.db")

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")
HEADERS = {"User-Agent": UA, "Accept": "application/json,text/plain,*/*",
           "Accept-Language": "en-US,en;q=0.9"}

Q1 = "https://query1.finance.yahoo.com"
CHART_URL = Q1 + "/v8/finance/chart/{sym}"
SEARCH_URL = "https://query2.finance.yahoo.com/v1/finance/search"
FUND_URL = Q1 + "/ws/fundamentals-timeseries/v1/finance/timeseries/{sym}"
RSS_URL = ("https://feeds.finance.yahoo.com/rss/2.0/headline"
           "?s={sym}&region=US&lang=en-US")

DAY_RANGE = "2y"        # 일봉 약 500개
WEEK_RANGE = "5y"       # 주봉 약 260개
MONTH_RANGE = "10y"     # 월봉 약 120개

# ------------------------------------------------------------------ 종목 유니버스
# GICS 11대 섹터 (기술·반도체는 증시 통념대로 분리)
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

# (티커, 영문명, 한글 통용명, 섹터, 거래소)
UNIVERSE = [
    # ---- 기술 (소프트웨어·IT 서비스·하드웨어)
    ("MSFT", "Microsoft Corporation", "마이크로소프트", "TECH", "NASDAQ"),
    ("AAPL", "Apple Inc.", "애플", "TECH", "NASDAQ"),
    ("ORCL", "Oracle Corporation", "오라클", "TECH", "NYSE"),
    ("CRM", "Salesforce, Inc.", "세일즈포스", "TECH", "NYSE"),
    ("ADBE", "Adobe Inc.", "어도비", "TECH", "NASDAQ"),
    ("NOW", "ServiceNow, Inc.", "서비스나우", "TECH", "NYSE"),
    ("INTU", "Intuit Inc.", "인튜이트", "TECH", "NASDAQ"),
    ("CSCO", "Cisco Systems, Inc.", "시스코", "TECH", "NASDAQ"),
    ("IBM", "International Business Machines", "IBM", "TECH", "NYSE"),
    ("SNOW", "Snowflake Inc.", "스노우플레이크", "TECH", "NYSE"),
    ("CRWD", "CrowdStrike Holdings, Inc.", "크라우드스트라이크", "TECH", "NASDAQ"),
    ("PANW", "Palo Alto Networks, Inc.", "팔로알토네트웍스", "TECH", "NASDAQ"),
    ("NET", "Cloudflare, Inc.", "클라우드플레어", "TECH", "NYSE"),
    ("DDOG", "Datadog, Inc.", "데이터도그", "TECH", "NASDAQ"),
    ("MDB", "MongoDB, Inc.", "몽고DB", "TECH", "NASDAQ"),
    ("SHOP", "Shopify Inc.", "쇼피파이", "TECH", "NYSE"),
    ("PLTR", "Palantir Technologies Inc.", "팔란티어", "TECH", "NASDAQ"),
    ("ANET", "Arista Networks, Inc.", "아리스타네트웍스", "TECH", "NYSE"),
    ("SMCI", "Super Micro Computer, Inc.", "슈퍼마이크로", "TECH", "NASDAQ"),
    ("DELL", "Dell Technologies Inc.", "델테크놀로지스", "TECH", "NYSE"),
    ("ACN", "Accenture plc", "액센추어", "TECH", "NYSE"),
    ("SAP", "SAP SE", "SAP", "TECH", "NYSE"),
    ("APP", "AppLovin Corporation", "앱러빈", "TECH", "NASDAQ"),
    ("ZS", "Zscaler, Inc.", "지스케일러", "TECH", "NASDAQ"),
    ("IONQ", "IonQ, Inc.", "아이온큐", "TECH", "NYSE"),
    # ---- 반도체
    ("NVDA", "NVIDIA Corporation", "엔비디아", "SEMI", "NASDAQ"),
    ("AMD", "Advanced Micro Devices, Inc.", "AMD", "SEMI", "NASDAQ"),
    ("INTC", "Intel Corporation", "인텔", "SEMI", "NASDAQ"),
    ("MU", "Micron Technology, Inc.", "마이크론", "SEMI", "NASDAQ"),
    ("QCOM", "Qualcomm Incorporated", "퀄컴", "SEMI", "NASDAQ"),
    ("TXN", "Texas Instruments Incorporated", "텍사스인스트루먼트", "SEMI", "NASDAQ"),
    ("ADI", "Analog Devices, Inc.", "아날로그디바이스", "SEMI", "NASDAQ"),
    ("AVGO", "Broadcom Inc.", "브로드컴", "SEMI", "NASDAQ"),
    ("TSM", "Taiwan Semiconductor Manufacturing", "TSMC", "SEMI", "NYSE"),
    ("ASML", "ASML Holding N.V.", "ASML", "SEMI", "NASDAQ"),
    ("ARM", "Arm Holdings plc", "ARM", "SEMI", "NASDAQ"),
    ("MRVL", "Marvell Technology, Inc.", "마벨테크놀로지", "SEMI", "NASDAQ"),
    ("LRCX", "Lam Research Corporation", "램리서치", "SEMI", "NASDAQ"),
    ("AMAT", "Applied Materials, Inc.", "어플라이드머티리얼즈", "SEMI", "NASDAQ"),
    ("KLAC", "KLA Corporation", "KLA", "SEMI", "NASDAQ"),
    ("ON", "ON Semiconductor Corporation", "온세미컨덕터", "SEMI", "NASDAQ"),
    # ---- 커뮤니케이션
    ("GOOGL", "Alphabet Inc.", "알파벳", "COMM", "NASDAQ"),
    ("META", "Meta Platforms, Inc.", "메타", "COMM", "NASDAQ"),
    ("NFLX", "Netflix, Inc.", "넷플릭스", "COMM", "NASDAQ"),
    ("DIS", "The Walt Disney Company", "디즈니", "COMM", "NYSE"),
    ("T", "AT&T Inc.", "AT&T", "COMM", "NYSE"),
    ("VZ", "Verizon Communications Inc.", "버라이즌", "COMM", "NYSE"),
    ("TMUS", "T-Mobile US, Inc.", "티모바일", "COMM", "NASDAQ"),
    ("SPOT", "Spotify Technology S.A.", "스포티파이", "COMM", "NYSE"),
    ("PINS", "Pinterest, Inc.", "핀터레스트", "COMM", "NYSE"),
    # ---- 헬스케어
    ("LLY", "Eli Lilly and Company", "일라이릴리", "HLTH", "NYSE"),
    ("UNH", "UnitedHealth Group Incorporated", "유나이티드헬스", "HLTH", "NYSE"),
    ("JNJ", "Johnson & Johnson", "존슨앤존슨", "HLTH", "NYSE"),
    ("MRK", "Merck & Co., Inc.", "머크", "HLTH", "NYSE"),
    ("PFE", "Pfizer Inc.", "화이자", "HLTH", "NYSE"),
    ("ABBV", "AbbVie Inc.", "애브비", "HLTH", "NYSE"),
    ("TMO", "Thermo Fisher Scientific Inc.", "서모피셔", "HLTH", "NYSE"),
    ("ISRG", "Intuitive Surgical, Inc.", "인튜이티브서지컬", "HLTH", "NASDAQ"),
    ("VRTX", "Vertex Pharmaceuticals Incorporated", "버텍스파마", "HLTH", "NASDAQ"),
    ("GILD", "Gilead Sciences, Inc.", "길리어드", "HLTH", "NASDAQ"),
    ("AMGN", "Amgen Inc.", "암젠", "HLTH", "NASDAQ"),
    ("MRNA", "Moderna, Inc.", "모더나", "HLTH", "NASDAQ"),
    ("NVO", "Novo Nordisk A/S", "노보노디스크", "HLTH", "NYSE"),
    ("REGN", "Regeneron Pharmaceuticals, Inc.", "리제네론", "HLTH", "NASDAQ"),
    ("DHR", "Danaher Corporation", "다나허", "HLTH", "NYSE"),
    # ---- 금융
    ("BRK-B", "Berkshire Hathaway Inc.", "버크셔해서웨이", "FIN", "NYSE"),
    ("JPM", "JPMorgan Chase & Co.", "JP모간", "FIN", "NYSE"),
    ("BAC", "Bank of America Corporation", "뱅크오브아메리카", "FIN", "NYSE"),
    ("GS", "The Goldman Sachs Group, Inc.", "골드만삭스", "FIN", "NYSE"),
    ("MS", "Morgan Stanley", "모건스탠리", "FIN", "NYSE"),
    ("C", "Citigroup Inc.", "씨티그룹", "FIN", "NYSE"),
    ("WFC", "Wells Fargo & Company", "웰스파고", "FIN", "NYSE"),
    ("SCHW", "The Charles Schwab Corporation", "찰스슈왑", "FIN", "NYSE"),
    ("BLK", "BlackRock, Inc.", "블랙록", "FIN", "NYSE"),
    ("V", "Visa Inc.", "비자", "FIN", "NYSE"),
    ("MA", "Mastercard Incorporated", "마스터카드", "FIN", "NYSE"),
    ("AXP", "American Express Company", "아멕스", "FIN", "NYSE"),
    ("COIN", "Coinbase Global, Inc.", "코인베이스", "FIN", "NASDAQ"),
    ("HOOD", "Robinhood Markets, Inc.", "로빈후드", "FIN", "NASDAQ"),
    ("SOFI", "SoFi Technologies, Inc.", "소파이", "FIN", "NASDAQ"),
    ("PYPL", "PayPal Holdings, Inc.", "페이팔", "FIN", "NASDAQ"),
    ("MSTR", "Strategy Inc.", "스트래티지", "FIN", "NASDAQ"),
    # ---- 에너지
    ("XOM", "Exxon Mobil Corporation", "엑슨모빌", "ENRG", "NYSE"),
    ("CVX", "Chevron Corporation", "셰브론", "ENRG", "NYSE"),
    ("COP", "ConocoPhillips", "코노코필립스", "ENRG", "NYSE"),
    ("OXY", "Occidental Petroleum Corporation", "옥시덴탈", "ENRG", "NYSE"),
    ("SLB", "SLB", "슐럼버거", "ENRG", "NYSE"),
    ("EOG", "EOG Resources, Inc.", "EOG리소시스", "ENRG", "NYSE"),
    ("FANG", "Diamondback Energy, Inc.", "다이아몬드백", "ENRG", "NASDAQ"),
    ("PSX", "Phillips 66", "필립스66", "ENRG", "NYSE"),
    ("MPC", "Marathon Petroleum Corporation", "마라톤페트롤리엄", "ENRG", "NYSE"),
    ("VLO", "Valero Energy Corporation", "발레로에너지", "ENRG", "NYSE"),
    ("LNG", "Cheniere Energy, Inc.", "셰니어에너지", "ENRG", "NYSE"),
    # ---- 산업재
    ("CAT", "Caterpillar Inc.", "캐터필러", "INDU", "NYSE"),
    ("DE", "Deere & Company", "디어", "INDU", "NYSE"),
    ("BA", "The Boeing Company", "보잉", "INDU", "NYSE"),
    ("GE", "GE Aerospace", "GE에어로스페이스", "INDU", "NYSE"),
    ("HON", "Honeywell International Inc.", "하니웰", "INDU", "NASDAQ"),
    ("LMT", "Lockheed Martin Corporation", "록히드마틴", "INDU", "NYSE"),
    ("RTX", "RTX Corporation", "RTX", "INDU", "NYSE"),
    ("NOC", "Northrop Grumman Corporation", "노스럽그루먼", "INDU", "NYSE"),
    ("UNP", "Union Pacific Corporation", "유니온퍼시픽", "INDU", "NYSE"),
    ("UPS", "United Parcel Service, Inc.", "UPS", "INDU", "NYSE"),
    ("FDX", "FedEx Corporation", "페덱스", "INDU", "NYSE"),
    ("ETN", "Eaton Corporation plc", "이튼", "INDU", "NYSE"),
    ("VRT", "Vertiv Holdings Co", "버티브", "INDU", "NYSE"),
    ("PWR", "Quanta Services, Inc.", "콴타서비스", "INDU", "NYSE"),
    ("RKLB", "Rocket Lab Corporation", "로켓랩", "INDU", "NASDAQ"),
    # ---- 경기소비재
    ("AMZN", "Amazon.com, Inc.", "아마존", "COND", "NASDAQ"),
    ("TSLA", "Tesla, Inc.", "테슬라", "COND", "NASDAQ"),
    ("HD", "The Home Depot, Inc.", "홈디포", "COND", "NYSE"),
    ("MCD", "McDonald's Corporation", "맥도날드", "COND", "NYSE"),
    ("NKE", "NIKE, Inc.", "나이키", "COND", "NYSE"),
    ("SBUX", "Starbucks Corporation", "스타벅스", "COND", "NASDAQ"),
    ("LOW", "Lowe's Companies, Inc.", "로우스", "COND", "NYSE"),
    ("BKNG", "Booking Holdings Inc.", "부킹홀딩스", "COND", "NASDAQ"),
    ("ABNB", "Airbnb, Inc.", "에어비앤비", "COND", "NASDAQ"),
    ("MAR", "Marriott International, Inc.", "메리어트", "COND", "NASDAQ"),
    ("F", "Ford Motor Company", "포드", "COND", "NYSE"),
    ("GM", "General Motors Company", "제너럴모터스", "COND", "NYSE"),
    ("RIVN", "Rivian Automotive, Inc.", "리비안", "COND", "NASDAQ"),
    ("LCID", "Lucid Group, Inc.", "루시드", "COND", "NASDAQ"),
    ("NIO", "NIO Inc.", "니오", "COND", "NYSE"),
    ("LULU", "Lululemon Athletica Inc.", "룰루레몬", "COND", "NASDAQ"),
    ("TJX", "The TJX Companies, Inc.", "TJX", "COND", "NYSE"),
    ("ORLY", "O'Reilly Automotive, Inc.", "오라일리오토", "COND", "NASDAQ"),
    # ---- 필수소비재
    ("PG", "The Procter & Gamble Company", "프록터앤갬블", "CONS", "NYSE"),
    ("KO", "The Coca-Cola Company", "코카콜라", "CONS", "NYSE"),
    ("PEP", "PepsiCo, Inc.", "펩시코", "CONS", "NASDAQ"),
    ("COST", "Costco Wholesale Corporation", "코스트코", "CONS", "NASDAQ"),
    ("WMT", "Walmart Inc.", "월마트", "CONS", "NYSE"),
    ("PM", "Philip Morris International Inc.", "필립모리스", "CONS", "NYSE"),
    ("MDLZ", "Mondelez International, Inc.", "몬델리즈", "CONS", "NASDAQ"),
    ("KDP", "Keurig Dr Pepper Inc.", "키리그닥터페퍼", "CONS", "NASDAQ"),
    ("CL", "Colgate-Palmolive Company", "콜게이트", "CONS", "NYSE"),
    # ---- 유틸리티
    ("NEE", "NextEra Energy, Inc.", "넥스트에라에너지", "UTIL", "NYSE"),
    ("DUK", "Duke Energy Corporation", "듀크에너지", "UTIL", "NYSE"),
    ("SO", "The Southern Company", "서던컴퍼니", "UTIL", "NYSE"),
    ("VST", "Vistra Corp.", "비스트라", "UTIL", "NYSE"),
    ("CEG", "Constellation Energy Corporation", "컨스텔레이션에너지", "UTIL", "NASDAQ"),
    ("EXC", "Exelon Corporation", "엑셀론", "UTIL", "NASDAQ"),
    ("SRE", "Sempra", "셈프라", "UTIL", "NYSE"),
    ("TLN", "Talen Energy Corporation", "테일런에너지", "UTIL", "NASDAQ"),
    ("OKLO", "Oklo Inc.", "오클로", "UTIL", "NYSE"),
    # ---- 소재
    ("LIN", "Linde plc", "린데", "MATS", "NASDAQ"),
    ("FCX", "Freeport-McMoRan Inc.", "프리포트맥모란", "MATS", "NYSE"),
    ("NEM", "Newmont Corporation", "뉴몬트", "MATS", "NYSE"),
    ("ALB", "Albemarle Corporation", "앨버말", "MATS", "NYSE"),
    ("SHW", "The Sherwin-Williams Company", "셔윈윌리엄스", "MATS", "NYSE"),
    ("APD", "Air Products and Chemicals, Inc.", "에어프로덕츠", "MATS", "NYSE"),
    ("NUE", "Nucor Corporation", "뉴코", "MATS", "NYSE"),
    ("MOS", "The Mosaic Company", "모자이크", "MATS", "NYSE"),
    ("DOW", "Dow Inc.", "다우", "MATS", "NYSE"),
]

INDEX_MARKET = (
    ("^GSPC", "S&P500", "대형주 지수"),
    ("^IXIC", "나스닥", "기술주 지수"),
    ("^DJI", "다우존스", "우량주 30"),
    ("^RUT", "러셀2000", "중소형주"),
)
INDEX_GLOBAL = (
    ("^SOX", "필라델피아 반도체", "반도체 업황"),
    ("^VIX", "VIX", "공포지수"),
    ("^TNX", "미 10년물", "장기 금리"),
    ("DX-Y.NYB", "달러인덱스", "달러 강도"),
)
FX_SYMBOL = "KRW=X"

# 티커 → (한글명, 영문명, 섹터, 거래소)
NAME_MAP = {t: (ko, en, sec, mkt) for t, en, ko, sec, mkt in UNIVERSE}

# 야후 섹터명 → 우리 섹터 코드
YAHOO_SECTOR = {
    "technology": "TECH", "financial services": "FIN", "healthcare": "HLTH",
    "consumer cyclical": "COND", "consumer defensive": "CONS", "energy": "ENRG",
    "industrials": "INDU", "utilities": "UTIL", "communication services": "COMM",
    "basic materials": "MATS", "real estate": "FIN",
}


def search_yahoo(sess, q, quotes=10, news=0):
    """야후 종목 검색 API — 미국 티커·회사명·종목명으로 찾는다(한글 질의는 지원 안 함)."""
    if not re.match(r"^[\x20-\x7E]+$", q or ""):
        return [], []
    params = {"q": q, "quotesCount": quotes, "newsCount": news,
              "listsCount": 0, "enableFuzzyQuery": "true"}
    d = get_json(sess, SEARCH_URL, params=params) or {}
    return d.get("quotes") or [], d.get("news") or []


def resolve_symbol(sess, code):
    """티커 → {name, name_en, sector, market}. 유니버스에 없으면 야후 검색으로 보강."""
    key = code.upper()
    if key in NAME_MAP:
        ko, en, sec, mkt = NAME_MAP[key]
        return {"code": key, "name": ko, "name_en": en, "sector": sec, "market": mkt}
    found = {"code": key, "name": key, "name_en": key, "sector": "", "market": ""}
    try:
        quotes, _ = search_yahoo(sess, key, quotes=6)
        for q in quotes:
            if (q.get("symbol") or "").upper() != key:
                continue
            found["name_en"] = q.get("longname") or q.get("shortname") or key
            found["market"] = (q.get("exchDisp") or "").upper() or "US"
            found["sector"] = YAHOO_SECTOR.get(
                (q.get("sectorDisp") or q.get("sector") or "").lower(), "")
            break
    except Exception:                                       # noqa: BLE001
        pass
    return found

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS stocks (
    code TEXT PRIMARY KEY, name TEXT NOT NULL, name_en TEXT, market TEXT, sector TEXT,
    price REAL, change_pct REAL, volume INTEGER, trading_value REAL, market_value REAL,
    trade_date TEXT, industry_no TEXT, industry_name TEXT
);
CREATE TABLE IF NOT EXISTS bars (
    code TEXT NOT NULL, date TEXT NOT NULL,
    open REAL, high REAL, low REAL, close REAL, volume INTEGER,
    PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS candles_tf (
    code TEXT NOT NULL, tf TEXT NOT NULL, date TEXT NOT NULL,
    open REAL, high REAL, low REAL, close REAL, volume INTEGER,
    PRIMARY KEY (code, tf, date)
);
CREATE TABLE IF NOT EXISTS metrics (code TEXT PRIMARY KEY, json TEXT);
CREATE TABLE IF NOT EXISTS fundamentals (code TEXT PRIMARY KEY, json TEXT);
CREATE TABLE IF NOT EXISTS flows (
    code TEXT NOT NULL, date TEXT NOT NULL, frgn INTEGER, organ INTEGER,
    indiv INTEGER, foreign_rate REAL, close REAL, volume INTEGER,
    PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS news (
    code TEXT NOT NULL, dt TEXT NOT NULL, title TEXT, office TEXT, url TEXT,
    PRIMARY KEY (code, dt, title)
);
CREATE TABLE IF NOT EXISTS research (
    code TEXT NOT NULL, dt TEXT NOT NULL, title TEXT, broker TEXT,
    PRIMARY KEY (code, dt, title)
);
CREATE TABLE IF NOT EXISTS analysis (
    code TEXT PRIMARY KEY, trade_date TEXT, score INTEGER, json TEXT
);
CREATE TABLE IF NOT EXISTS forecast_20d (
    code TEXT PRIMARY KEY, name TEXT, market TEXT,
    price REAL, change_pct REAL, score INTEGER,
    prob_d20 INTEGER, ret_d20 REAL,
    pred_20d_price REAL, pred_20d_ret REAL, pred_20d_low REAL, pred_20d_high REAL,
    band_pct REAL, trade_date TEXT, updated_at TEXT
);
CREATE TABLE IF NOT EXISTS index_bars (
    code TEXT NOT NULL, date TEXT NOT NULL,
    open REAL, high REAL, low REAL, close REAL, volume INTEGER,
    PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS universe (
    code TEXT PRIMARY KEY, name TEXT, market TEXT, rank INTEGER
);
CREATE TABLE IF NOT EXISTS all_stocks (
    code TEXT PRIMARY KEY, name TEXT NOT NULL, name_en TEXT, market TEXT, sector TEXT,
    is_managed INTEGER DEFAULT 0, is_suspended INTEGER DEFAULT 0,
    excluded INTEGER DEFAULT 0, status TEXT, choseong TEXT,
    price REAL, change_pct REAL, market_value REAL, updated_at TEXT
);
CREATE TABLE IF NOT EXISTS pattern_pool (
    code TEXT NOT NULL, date TEXT NOT NULL,
    r5 REAL, r10 REAL, r20 REAL, volr REAL,
    vec BLOB, fwd BLOB, hit8 INTEGER, hit10 INTEGER, stop5 INTEGER,
    PRIMARY KEY (code, date)
);
CREATE INDEX IF NOT EXISTS idx_pool_r20 ON pattern_pool(r20);
CREATE INDEX IF NOT EXISTS idx_all_stocks_name ON all_stocks(name);
CREATE INDEX IF NOT EXISTS idx_all_stocks_choseong ON all_stocks(choseong);
CREATE TABLE IF NOT EXISTS sector_members (
    sector_no TEXT NOT NULL, sector_name TEXT, code TEXT NOT NULL,
    PRIMARY KEY (sector_no, code)
);
CREATE TABLE IF NOT EXISTS recommendation_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    rec_date TEXT NOT NULL, code TEXT NOT NULL, name TEXT,
    rec_price REAL, buy_low REAL, buy_high REAL,
    target_price REAL, stop_price REAL,
    target_day REAL, target_swing REAL, target_long REAL,
    hit_day INTEGER DEFAULT 0, hit_swing INTEGER DEFAULT 0, hit_long INTEGER DEFAULT 0,
    hit_stage TEXT, stop_date TEXT,
    resolved_day_date TEXT, resolved_swing_date TEXT, resolved_long_date TEXT,
    days_day INTEGER, days_swing INTEGER, days_long INTEGER,
    score INTEGER, mlp_prob INTEGER,
    status TEXT NOT NULL DEFAULT 'pending',
    resolved_date TEXT, hold_days INTEGER,
    max_ret REAL, min_ret REAL, final_ret REAL, vol_ratio REAL, flip_day INTEGER,
    review_note TEXT,
    source TEXT NOT NULL DEFAULT 'live',
    created_at TEXT, updated_at TEXT,
    UNIQUE (rec_date, code)
);
CREATE INDEX IF NOT EXISTS idx_rec_status ON recommendation_history(status);
CREATE INDEX IF NOT EXISTS idx_rec_date ON recommendation_history(rec_date);
CREATE INDEX IF NOT EXISTS idx_bars_code ON bars(code, date);
CREATE INDEX IF NOT EXISTS idx_tf_code ON candles_tf(tf, code, date);
CREATE INDEX IF NOT EXISTS idx_analysis_score ON analysis(score DESC);
"""

REC_TOP = 15
REC_MAX = 20
REC_MIN_SCORE = 65
REC_HORIZON = 20
REC_DEDUP_DAYS = 5    # 단기 중복 추천 제한 — 직전 live 채택일로부터 이 거래일 안에는 같은 종목을 새로 기록하지 않는다
LONG_HORIZON = 60     # 3차 중장기(3~6개월) 목표 추적 기간 — Top Pick(live)만 이어서 본다
STAGE_V1_KEY = "stage_v1_done"   # 3단계 채점 1회성 마이그레이션 표시
SIM_OFFSETS = (20, 15, 10, 5)


def db():
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.executescript(SCHEMA)
    for tbl, cols in (("stocks", ("name_en TEXT", "sector TEXT")),
                      ("all_stocks", ("name_en TEXT", "sector TEXT")),
                      ("recommendation_history", ("hold_days INTEGER",
                                                  "source TEXT NOT NULL DEFAULT 'live'",
                                                  "vol_ratio REAL", "flip_day INTEGER",
                                                  "target_day REAL", "target_swing REAL",
                                                  "target_long REAL",
                                                  "hit_day INTEGER DEFAULT 0",
                                                  "hit_swing INTEGER DEFAULT 0",
                                                  "hit_long INTEGER DEFAULT 0",
                                                  "hit_stage TEXT", "stop_date TEXT",
                                                  "resolved_day_date TEXT",
                                                  "resolved_swing_date TEXT",
                                                  "resolved_long_date TEXT",
                                                  "days_day INTEGER", "days_swing INTEGER",
                                                  "days_long INTEGER"))):
        for col in cols:
            try:
                conn.execute("ALTER TABLE %s ADD COLUMN %s" % (tbl, col))
            except sqlite3.Error:
                pass
    conn.commit()
    return conn


def session():
    s = requests.Session()
    s.headers.update(HEADERS)
    return s


# ------------------------------------------------------------------ HTTP helpers
def get_json(sess, url, params=None, tries=3, timeout=20):
    for attempt in range(tries):
        try:
            r = sess.get(url, params=params, timeout=timeout)
            if r.status_code == 200:
                head = r.text.lstrip()[:1]
                if head in ("{", "["):
                    return r.json()
            elif r.status_code == 429:
                time.sleep(1.5 * (attempt + 1))
                continue
        except Exception:                                   # noqa: BLE001
            pass
        time.sleep(0.4 * (attempt + 1))
    return None


def _ts_date(ts):
    return time.strftime("%Y-%m-%d", time.gmtime(ts))


def get_chart(sess, symbol, rng=DAY_RANGE, interval="1d", include_pre=False):
    """야후 차트 → [{d,o,h,l,c,v}] 오름차순. 실패하면 빈 리스트."""
    params = {"range": rng, "interval": interval}
    if include_pre:
        params["includePrePost"] = "true"
    d = get_json(sess, CHART_URL.format(sym=urllib.parse.quote(symbol)), params=params)
    try:
        res = (d or {}).get("chart", {}).get("result")
        if not res:
            return [], None
        r0 = res[0]
        ts = r0.get("timestamp") or []
        q = (r0.get("indicators", {}).get("quote") or [{}])[0]
        opens, highs = q.get("open") or [], q.get("high") or []
        lows, closes, vols = q.get("low") or [], q.get("close") or [], q.get("volume") or []
        out = []
        for i, t in enumerate(ts):
            try:
                c = closes[i]
                if c is None:
                    continue
                o = opens[i] if i < len(opens) and opens[i] is not None else c
                h = highs[i] if i < len(highs) and highs[i] is not None else max(o, c)
                lo = lows[i] if i < len(lows) and lows[i] is not None else min(o, c)
                v = vols[i] if i < len(vols) and vols[i] is not None else 0
                out.append({"d": _ts_date(t), "o": round(float(o), 2),
                            "h": round(float(h), 2), "l": round(float(lo), 2),
                            "c": round(float(c), 2), "v": int(v)})
            except (TypeError, ValueError, IndexError):
                continue
        out.sort(key=lambda b: b["d"])
        dedup = []
        for b in out:
            if dedup and dedup[-1]["d"] == b["d"]:
                dedup[-1] = b
            else:
                dedup.append(b)
        return dedup, r0.get("meta") or {}
    except Exception:                                       # noqa: BLE001
        return [], None


def get_news(sess, symbol, limit=15):
    """야후 RSS 헤드라인 → [{dt,title,office,url}]."""
    try:
        r = sess.get(RSS_URL.format(sym=urllib.parse.quote(symbol)), timeout=15)
        if r.status_code != 200 or not r.text.strip().startswith("<?xml"):
            return []
        root = ET.fromstring(r.content)
        out = []
        for item in root.iter("item"):
            title = (item.findtext("title") or "").strip()
            link = (item.findtext("link") or "").strip()
            pub = (item.findtext("pubDate") or "").strip()
            dt = ""
            if pub:
                try:
                    dt = time.strftime("%Y-%m-%d %H:%M",
                                       time.strptime(pub[:25], "%a, %d %b %Y %H:%M:%S"))
                except ValueError:
                    dt = pub[:16]
            office = ""
            m = re.match(r"https?://(?:www\.)?([^/]+)", link)
            if m:
                office = m.group(1).replace("finance.yahoo.com", "Yahoo Finance")
            if title:
                out.append({"dt": dt, "title": title, "office": office, "url": link})
        out.sort(key=lambda x: x["dt"], reverse=True)
        return out[:limit]
    except Exception:                                       # noqa: BLE001
        return []


FUND_TYPES = ("annualOperatingRevenue", "annualTotalRevenue", "annualOperatingIncome",
              "annualNetIncome",
              "annualStockholdersEquity", "annualOrdinarySharesNumber",
              "annualGrossProfit", "annualDilutedEPS",
              # 정량·재무 분석용: 재고·매출채권·부채·현금흐름·유동성
              "annualInventory", "annualAccountsReceivable",
              "annualTotalLiabilitiesNetMinorityInterest",
              "annualCurrentAssets", "annualCurrentLiabilities",
              "annualCashAndCashEquivalents",
              "annualOperatingCashFlow", "annualFreeCashFlow",
              "quarterlyOperatingRevenue", "quarterlyOperatingIncome")


def get_fundamentals(sess, symbol):
    """야후 fundamentals-timeseries → {type: {연도: 값}} (연간).

    분기 항목(quarterly*)은 한 연도에 여러 분기가 오므로 {타입: [{d, v}]} 시계열로,
    연간 항목은 {타입: {연도: 값}}으로 담는다.
    """
    now = int(time.time())
    params = {"symbol": symbol, "type": ",".join(FUND_TYPES),
              "period1": now - int(86400 * 365 * 9), "period2": now + 86400}
    d = get_json(sess, FUND_URL.format(sym=urllib.parse.quote(symbol)), params=params)
    out = {}
    try:
        for res in (d or {}).get("timeseries", {}).get("result") or []:
            typ = (res.get("meta", {}).get("type") or [None])[0]
            if not typ:
                continue
            if typ.startswith("quarterly"):
                rows = [{"d": r.get("asOfDate"),
                         "v": (r.get("reportedValue") or {}).get("raw")}
                        for r in res.get(typ) or []]
                rows = [r for r in rows if r["d"] and r["v"] is not None]
                rows.sort(key=lambda x: x["d"])
                if rows:
                    out[typ] = rows
                continue
            series = {}
            for row in res.get(typ) or []:
                asof = row.get("asOfDate")
                val = (row.get("reportedValue") or {}).get("raw")
                if asof and val is not None:
                    series[asof[:4]] = float(val)
            if series:
                out[typ] = series
    except Exception:                                       # noqa: BLE001
        pass
    return out


# ------------------------------------------------------------------ 시장 수집
def collect_market(sess, log=print):
    out = {"indices": [], "fx": None}
    for code, label, note in INDEX_MARKET:
        bars, meta = get_chart(sess, code, "1y", "1d")
        if not bars:
            log("  ! %s 수집 실패" % label)
            continue
        closes = [b["c"] for b in bars]
        m20 = sum(closes[-20:]) / len(closes[-20:]) if closes else None
        m60 = sum(closes[-60:]) / len(closes[-60:]) if len(closes) >= 20 else None
        close = meta.get("regularMarketPrice") or closes[-1]
        chg = meta.get("regularMarketChangePercent")
        if chg is None and len(closes) > 1:
            chg = (closes[-1] / closes[-2] - 1) * 100.0
        prev = closes[-2] if len(closes) > 1 else close
        out["indices"].append({
            "code": code, "name": label, "note": note,
            "value": round(float(close), 2), "change_pct": round(float(chg or 0), 2),
            "change": round(float(close) - float(prev), 2),
            "traded_at": _ts_date(meta.get("regularMarketTime") or time.time()),
            "status": meta.get("marketState"),
            "ma20": round(m20, 2) if m20 else None,
            "ma60": round(m60, 2) if m60 else None,
            "above20": bool(m20 and close > m20),
            "above60": bool(m60 and close > m60),
            "bars": [[b["d"], b["c"]] for b in bars[-60:]],
        })
    fx_bars, fx_meta = get_chart(sess, FX_SYMBOL, "1mo", "1d")
    if fx_meta:
        val = fx_meta.get("regularMarketPrice") or (fx_bars[-1]["c"] if fx_bars else None)
        chg = fx_meta.get("regularMarketChangePercent")
        if chg is None and len(fx_bars) > 1:
            chg = (fx_bars[-1]["c"] / fx_bars[-2]["c"] - 1) * 100.0
        if val:
            out["fx"] = {"name": "원/달러", "value": round(float(val), 2),
                         "change_pct": round(float(chg or 0), 2),
                         "traded_at": _ts_date(fx_meta.get("regularMarketTime") or time.time())}
    return out


def _index_state(i):
    if not i:
        return "자료 없음"
    if i.get("above20") and i.get("above60"):
        return "20·60일선 위"
    if i.get("above20"):
        return "20일선 위·60일선 아래"
    if i.get("above60"):
        return "60일선 위·20일선 아래"
    return "20·60일선 아래"


def regime_text(market):
    idx = {i["code"]: i for i in market.get("indices", [])}
    sp, nq = idx.get("^GSPC") or {}, idx.get("^IXIC") or {}
    ru = idx.get("^RUT") or {}
    a20 = sum(1 for i in (sp, nq, ru) if i.get("above20"))
    a60 = sum(1 for i in (sp, nq, ru) if i.get("above60"))
    both = "S&P500은 %s, 나스닥은 %s입니다. " % (_index_state(sp), _index_state(nq))
    if a20 >= 3 and a60 >= 2:
        return "상승 추세", both + "주요 지수가 이동평균 위에서 오르는 국면이라 추세를 따라가는 종목이 유리합니다."
    if a20 == 0 and a60 == 0:
        return "하락 추세", both + "세 지수가 모두 주요 이동평균 아래로, 신규 매수는 지지 확인 뒤 분할로 접근하는 편이 안전합니다."
    if a20 <= 1 and a60 >= 2:
        return "조정 국면", both + "지수가 20일선을 잃은 조정 국면으로, 반등 시 저항 확인과 손절가 준수가 필요한 구간입니다."
    if a20 >= 2:
        return "혼조", both + "지수는 20일선 위에서 버티지만 60일선 회복이 확인되지 않아 종목별 차별화가 큰 구간입니다."
    return "혼조", both + "지수가 엇갈려 방향이 뚜렷하지 않습니다. 실적 모멘텀이 붙는 종목 위주로 대응하세요."


def collect_global(sess, log=print):
    """선행·위험 지표(반도체·VIX·금리·달러)와 원/달러."""
    out = {"indices": [], "fx": None, "flows": {}}
    for code, name, note in INDEX_GLOBAL:
        bars, meta = get_chart(sess, code, "3mo", "1d")
        if not bars:
            log("  ! %s 수집 실패" % name)
            continue
        closes = [b["c"] for b in bars]
        chg = meta.get("regularMarketChangePercent")
        if chg is None and len(closes) > 1:
            chg = (closes[-1] / closes[-2] - 1) * 100.0
        out["indices"].append({
            "code": code, "name": name, "note": note,
            "value": round(float(meta.get("regularMarketPrice") or closes[-1]), 2),
            "change": round(float(closes[-1] - closes[-2]) if len(closes) > 1 else 0, 2),
            "change_pct": round(float(chg or 0), 2),
            "traded_at": _ts_date(meta.get("regularMarketTime") or time.time()),
            "bars": [round(c, 2) for c in closes[-30:]],
        })
    fx = get_chart(sess, FX_SYMBOL, "1mo", "1d")[1] or {}
    if fx.get("regularMarketPrice"):
        out["fx"] = {"name": "원/달러", "value": round(float(fx["regularMarketPrice"]), 2),
                     "change": 0.0,
                     "change_pct": round(float(fx.get("regularMarketChangePercent") or 0), 2),
                     "traded_at": _ts_date(fx.get("regularMarketTime") or time.time())}
    return out


# ------------------------------------------------------------------ 종목 수집
def collect_universe(sess, log=print, skip=None):
    """유니버스 150종목의 현재가·등락률(차트 meta만으로 채운다)."""
    skip = set(skip or ())
    found, rank = [], 0
    for ticker, name_en, name_ko, sector, market in UNIVERSE:
        if ticker in skip:
            continue
        rank += 1
        found.append({"code": ticker, "name": name_ko, "name_en": name_en,
                      "market": market, "sector": sector, "rank": rank,
                      "price": None, "market_value": 0})
    log("  유니버스 %d종목 (S&P500·나스닥100·인기주)" % len(found))
    return found


def choseong(text):
    """'엔비디아' → 'ㅇㅂㄷ'. 한글 초성 검색용(영문은 소문자)."""
    table = "ㄱㄲㄴㄷㄸㄹㅁㅂㅃㅅㅆㅇㅈㅉㅊㅋㅌㅍㅎ"
    out = []
    for ch in text or "":
        o = ord(ch) - 0xAC00
        if 0 <= o < 11172:
            out.append(table[o // 588])
        elif ch.isalnum():
            out.append(ch.lower())
    return "".join(out)


def _pct(series, year):
    return series.get(str(year)) if series else None


def build_fundamentals(fund, price):
    """야후 연간·분기 재무 → {years:[...], quarters:[...], forecast}."""
    rev = fund.get("annualOperatingRevenue") or fund.get("annualTotalRevenue") or {}
    op = fund.get("annualOperatingIncome") or {}
    ni = fund.get("annualNetIncome") or {}
    eq = fund.get("annualStockholdersEquity") or {}
    sh = fund.get("annualOrdinarySharesNumber") or fund.get("annualDilutedEPS") or {}
    gp = fund.get("annualGrossProfit") or {}
    inv = fund.get("annualInventory") or {}
    ar = fund.get("annualAccountsReceivable") or {}
    liab = fund.get("annualTotalLiabilitiesNetMinorityInterest") or {}
    ca = fund.get("annualCurrentAssets") or {}
    cl = fund.get("annualCurrentLiabilities") or {}
    cash = fund.get("annualCashAndCashEquivalents") or {}
    ocf = fund.get("annualOperatingCashFlow") or {}
    fcf = fund.get("annualFreeCashFlow") or {}
    years_sorted = sorted(set(list(rev) + list(ni) + list(eq)))[-5:]
    years = []
    for y in years_sorted:
        r, o, n = rev.get(y), op.get(y), ni.get(y)
        e, s = eq.get(y), sh.get(y)
        eps = (n / s) if (n and s) else None
        bps = (e / s) if (e and s) else None
        years.append({
            "title": "%s년" % y, "key": y, "forecast": False,
            "revenue": r, "op_income": o, "net_income": n,
            "gross_profit": gp.get(y),
            "op_margin": round(o / r * 100, 1) if (o and r) else None,
            "net_margin": round(n / r * 100, 1) if (n and r) else None,
            "roe": round(n / e * 100, 1) if (n and e) else None,
            "debt_ratio": None,
            # 재고·매출채권·부채·현금흐름 — 정량 건전성 판정용
            "inventory": inv.get(y), "receivables": ar.get(y),
            "liabilities": liab.get(y), "equity": e,
            "current_assets": ca.get(y), "current_liabilities": cl.get(y),
            "cash": cash.get(y), "ocf": ocf.get(y), "fcf": fcf.get(y),
            "eps": round(eps, 2) if eps is not None else None,
            "bps": round(bps, 2) if bps is not None else None,
            "per": round(price / eps, 1) if (price and eps and eps > 0) else None,
            "pbr": round(price / bps, 2) if (price and bps and bps > 0) else None,
        })
    return {"years": years, "all_years": years, "forecast": None,
            "quarters": build_quarters(fund)}


def build_quarters(fund):
    """분기 매출·영업이익 → [{d, revenue, op_income}] 오름차순(최근 5분기)."""
    qrev = {r["d"]: r["v"] for r in (fund.get("quarterlyOperatingRevenue") or [])}
    qop = {r["d"]: r["v"] for r in (fund.get("quarterlyOperatingIncome") or [])}
    out = []
    for d in sorted(set(list(qrev) + list(qop))):
        out.append({"d": d, "revenue": qrev.get(d), "op_income": qop.get(d)})
    return out


def collect_stock(sess, item, log=print, min_bars=60):
    """한 종목의 원자료를 모은다.

    min_bars: 배치 스캔은 60(퀄리티), 라이브 단일 조회는 5 — 신규상장주도 볼 수 있게.
    """
    code = item["code"]
    bars, meta = get_chart(sess, code, DAY_RANGE, "1d")
    if len(bars) < max(5, int(min_bars or 60)):
        return {"item": item, "error": "no bars"}
    weekly = get_chart(sess, code, WEEK_RANGE, "1wk")[0]
    monthly = get_chart(sess, code, MONTH_RANGE, "1mo")[0]
    if len(weekly) < 20:
        weekly = analyst.aggregate_weekly(bars)
    if len(monthly) < 12:
        monthly = analyst.aggregate_monthly(weekly or bars)

    close = bars[-1]["c"]
    fund = get_fundamentals(sess, code)
    fundamentals = build_fundamentals(fund, close)
    latest = next((y for y in reversed(fundamentals["years"])
                   if y.get("eps") is not None), None) or {}
    shares = (fund.get("annualOrdinarySharesNumber") or {})
    share_cnt = None
    if shares:
        share_cnt = shares.get(max(shares.keys()))
    if not share_cnt:
        share_cnt = meta.get("sharesOutstanding")

    metrics = {
        "per": latest.get("per"),
        "pbr": latest.get("pbr"),
        "eps": latest.get("eps"),
        "bps": latest.get("bps"),
        "cns_per": None, "cns_eps": None,
        "foreign_rate": None,
        "high52": meta.get("fiftyTwoWeekHigh"),
        "low52": meta.get("fiftyTwoWeekLow"),
        "dividend_yield": meta.get("dividendYield"),
        "market_value_text": None,
        "trading_value": (meta.get("regularMarketVolume") or bars[-1]["v"] or 0) * close,
        "per_date": latest.get("title"),
        "target": None,
        "roe": latest.get("roe"),
        "op_margin": latest.get("op_margin"),
        "net_income": latest.get("net_income"),
        "shares": share_cnt,
        "currency": meta.get("currency") or "USD",
        "long_name": meta.get("longName") or item.get("name_en") or code,
    }
    market_value = (float(share_cnt) * close) if share_cnt else (item.get("market_value") or 0)
    if market_value:
        metrics["market_value_text"] = "$%.1fB" % (market_value / 1e9)
    metrics["flow"] = analyst._flow_summary(bars, close)

    news = get_news(sess, code)
    return {"item": item, "bars": bars, "weekly": weekly[-260:],
            "monthly": monthly[-240:], "metrics": metrics,
            "fundamentals": fundamentals, "flows": [],
            "news": news, "disclosures": [], "research": [],
            "consensus": {"target": None, "recomm": None, "date": None},
            "meta": meta, "market_value": market_value,
            "long_name": metrics["long_name"]}


def save_all_stocks(conn, rows):
    cur = conn.cursor()
    cur.execute("DELETE FROM all_stocks")
    cur.executemany(
        "INSERT OR REPLACE INTO all_stocks(code,name,name_en,market,sector,is_managed,"
        "is_suspended,excluded,status,choseong,price,change_pct,market_value,updated_at) "
        "VALUES(?,?,?,?,?,0,0,0,'',?,?,?,?,?)",
        [(r["code"], r["name"], r.get("name_en") or r["code"], r["market"],
          r.get("sector") or "", choseong(r["name"] + (r.get("name_en") or "")),
          r.get("price"), r.get("change_pct"), r.get("market_value") or 0,
          time.strftime("%Y-%m-%d")) for r in rows])
    conn.commit()


# ------------------------------------------------------------------ 패턴 풀
def build_pattern_pool(conn, win=20, fwd=20, log=print):
    """과거 유사 패턴 백테스트용 창(pool) 구축 — 20일 정규화 가격벡터 + 이후 20일 결과."""
    from array import array
    t0 = time.time()
    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS pattern_pool")
    cur.execute("CREATE TABLE pattern_pool (code TEXT NOT NULL, date TEXT NOT NULL,"
                " r5 REAL, r10 REAL, r20 REAL, volr REAL, vec BLOB, fwd BLOB,"
                " hit8 INTEGER, hit10 INTEGER, stop5 INTEGER, PRIMARY KEY(code, date))")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_pool_r20 ON pattern_pool(r20)")
    names = [r[0] for r in cur.execute("SELECT code FROM stocks").fetchall()]
    rows = []
    for code in names:
        bars = [{"d": r[0], "o": r[1], "h": r[2], "l": r[3], "c": r[4], "v": r[5]}
                for r in cur.execute("SELECT date,open,high,low,close,volume FROM bars "
                                     "WHERE code=? ORDER BY date", (code,)).fetchall()]
        if len(bars) < win + fwd + 5:
            continue
        for end in range(win - 1, len(bars) - fwd):
            vec, volr = analyst.pattern_vector(bars, end, win)
            base = bars[end]["c"] or 1
            ahead = bars[end + 1:end + fwd + 1]
            d = [round((ahead[k - 1]["c"] / base - 1) * 100, 2) for k in (1, 3, 5, 10, 20)]
            hi = max(a["h"] for a in ahead)
            lo = min(a["l"] for a in ahead)
            rows.append((code, bars[end]["d"], vec[4], vec[9], vec[19], volr,
                         array("f", vec).tobytes(), array("f", d).tobytes(),
                         1 if hi >= base * 1.08 else 0,
                         1 if hi >= base * 1.10 else 0,
                         1 if lo <= base * 0.95 else 0))
    cur.executemany("INSERT OR REPLACE INTO pattern_pool(code,date,r5,r10,r20,volr,"
                    "vec,fwd,hit8,hit10,stop5) VALUES(?,?,?,?,?,?,?,?,?,?,?)", rows)
    conn.commit()
    log("    패턴 후보 %d개 (%d종목 · 20일 창 · 이후 20일 결과) %.1fs" % (
        len(rows), len(names), time.time() - t0))
    return len(rows)


def _index_closes(market, market_name=None):
    """상대강도(RS) 계산용 S&P500 종가 시계열."""
    idx = {i.get("code"): i for i in (market or {}).get("indices") or []}
    bars = (idx.get("^GSPC") or {}).get("bars") or []
    return [b[1] for b in bars if b and len(b) > 1]


def match_patterns(conn, bars, code, limit=500, top=40):
    """지금 20일 패턴과 비슷한 과거 구간을 찾아 백테스트 통계를 낸다."""
    from array import array
    if not bars or len(bars) < 40:
        return None
    try:
        n = conn.execute("SELECT COUNT(*) FROM pattern_pool").fetchone()[0]
    except sqlite3.Error:
        return None
    if not n:
        return None
    vec, _ = analyst.pattern_vector(bars, len(bars) - 1)
    r5, r10, r20 = vec[4], vec[9], vec[19]
    exclude_from = bars[-20]["d"]
    sql = ("SELECT code,date,vec,fwd,hit8,hit10,stop5 FROM pattern_pool "
           "WHERE NOT (code=? AND date>=?) AND abs(r20-?)<=6 AND abs(r10-?)<=6 "
           "ORDER BY ((r5-?)*(r5-?)+(r10-?)*(r10-?)+(r20-?)*(r20-?)) ASC LIMIT ?")
    try:
        raw = conn.execute(sql, (code, exclude_from, r20, r10,
                                 r5, r5, r10, r10, r20, r20, limit)).fetchall()
    except sqlite3.Error:
        return None
    rows = []
    for r in raw:
        pv = list(array("f", r[2]))
        fw = list(array("f", r[3]))
        rows.append({"code": r[0], "date": r[1], "vec": pv,
                     "d1": round(fw[0], 2), "d3": round(fw[1], 2), "d5": round(fw[2], 2),
                     "d10": round(fw[3], 2), "d20": round(fw[4], 2),
                     "hit8": r[4], "hit10": r[5], "stop5": r[6]})
    names = {r[0]: r[1] for r in conn.execute("SELECT code,name FROM stocks").fetchall()}
    for row in rows:
        row["name"] = names.get(row["code"], row["code"])
    return analyst.analog_stats(rows, vec, limit=top)


# ------------------------------------------------------------------ 저장/분석
def store(conn, res, market, groups=None):
    item = res["item"]
    code = item["code"]
    cur = conn.cursor()
    bars = res["bars"]
    trade_date = bars[-1]["d"]
    sector = item.get("sector") or ""
    sector_name = SECTOR_NAMES.get(sector, sector)
    change_pct = ((bars[-1]["c"] / bars[-2]["c"] - 1) * 100.0) if len(bars) > 1 else 0.0
    cur.execute(
        "INSERT OR REPLACE INTO stocks(code,name,name_en,market,sector,price,change_pct,"
        "volume,trading_value,market_value,trade_date,industry_no,industry_name) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (code, item["name"], res.get("long_name") or item.get("name_en") or code,
         item["market"], sector, bars[-1]["c"], round(change_pct, 2),
         int(bars[-1]["v"]), float(res.get("market_value") or 0),
         float(res.get("market_value") or 0), trade_date, sector, sector_name))
    if sector:
        cur.execute("INSERT OR REPLACE INTO sector_members(sector_no,sector_name,code) "
                    "VALUES(?,?,?)", (sector, sector_name, code))
    cur.execute("DELETE FROM bars WHERE code=?", (code,))
    cur.executemany("INSERT OR REPLACE INTO bars(code,date,open,high,low,close,volume) "
                    "VALUES(?,?,?,?,?,?,?)",
                    [(code, b["d"], b["o"], b["h"], b["l"], b["c"], b["v"])
                     for b in bars[-500:]])
    cur.execute("DELETE FROM candles_tf WHERE code=?", (code,))
    tf_rows = []
    for tf_key, tf_name in (("weekly", "W"), ("monthly", "M")):
        tf_rows += [(code, tf_name, b["d"], b["o"], b["h"], b["l"], b["c"], b["v"])
                    for b in res.get(tf_key) or []]
    cur.executemany("INSERT OR REPLACE INTO candles_tf(code,tf,date,open,high,low,"
                    "close,volume) VALUES(?,?,?,?,?,?,?,?)", tf_rows)
    cur.execute("INSERT OR REPLACE INTO metrics(code,json) VALUES(?,?)",
                (code, json.dumps(res["metrics"], ensure_ascii=False)))
    cur.execute("INSERT OR REPLACE INTO fundamentals(code,json) VALUES(?,?)",
                (code, json.dumps(res["fundamentals"], ensure_ascii=False)))
    cur.execute("DELETE FROM news WHERE code=?", (code,))
    cur.executemany("INSERT OR REPLACE INTO news(code,dt,title,office,url) VALUES(?,?,?,?,?)",
                    [(code, n["dt"], n["title"], n["office"], n["url"]) for n in res["news"]])
    conn.commit()

    a = analyst.analyze_stock(item, bars, res["metrics"], res["fundamentals"],
                              res["flows"], res["news"], res["disclosures"],
                              res["research"], res["consensus"],
                              regime=market.get("regime"),
                              weekly=res.get("weekly"), monthly=res.get("monthly"),
                              index_closes=_index_closes(market))
    if a:
        a["industry"] = sector_name
        a["industry_no"] = sector
        cur.execute("INSERT OR REPLACE INTO analysis(code,trade_date,score,json) "
                    "VALUES(?,?,?,?)",
                    (code, a["trade_date"], a["score"], json.dumps(a, ensure_ascii=False)))
        conn.commit()
    return a


def _tf_bars(cur, code, tf):
    return [{"d": r[0], "o": r[1], "h": r[2], "l": r[3], "c": r[4], "v": r[5]}
            for r in cur.execute("SELECT date,open,high,low,close,volume FROM candles_tf "
                                 "WHERE code=? AND tf=? ORDER BY date", (code, tf)).fetchall()]


def log_mlp_horizons(model):
    """5구간(D+1·D+3·D+5·D+10·D+20) 학습 결과를 한 줄씩 남긴다."""
    if not model:
        return
    vh = model.get("val_h") or {}
    bits = []
    for k in ("d1", "d3", "d5", "d10", "d20"):
        m = vh.get(k) or {}
        bits.append("D+%s AUC %s·적중 %s%%(평균 %s%%)" % (
            k[1:], m.get("auc"), m.get("acc"), m.get("base")))
    print("    MLP 구간별 검증: " + " · ".join(bits))
    print("    MLP 보정(Platt): %s" % model.get("calib"))
    c = model.get("cnn") or {}
    if c:
        ch = c.get("val_h") or {}
        print("    1D CNN 구간별 검증: " + " · ".join(
            "D+%s AUC %s" % (k[1:], (ch.get(k) or {}).get("auc"))
            for k in ("d1", "d3", "d5", "d10", "d20")))
        print("    1D CNN 안전장치: 비중 %s%% (%s) · 앙상블 D+5 AUC %s vs MLP %s" % (
            int(round(float(c.get("weight") or 0) * 100)),
            "활성" if c.get("active") else "대기(MLP 100%)",
            ((c.get("auc_ens") or {}).get("d5") or {}).get(str(c.get("weight"))),
            (c.get("auc_mlp") or {}).get("d5")))


def log_rise_mix(conn):
    """제리 예상 상승 시점 분포 — 재분석 결과가 한쪽으로 몰렸는지 확인용."""
    from collections import Counter
    cnt = Counter()
    for (raw,) in conn.execute("SELECT json FROM analysis").fetchall():
        try:
            a = json.loads(raw)
        except (TypeError, ValueError):
            continue
        cnt[((a.get("rise") or {}).get("rise_window")) or "-"] += 1
    if cnt:
        print("    제리 예상 상승 시점: " + " · ".join(
            "%s %d" % (k, v) for k, v in cnt.most_common()))



# ---------------------------------------------------- 한 달 뒤 예상가 경량 테이블
FORECAST_TABLE_SQL = """CREATE TABLE IF NOT EXISTS forecast_20d (
    code TEXT PRIMARY KEY, name TEXT, market TEXT,
    price REAL, change_pct REAL, score INTEGER,
    prob_d20 INTEGER, ret_d20 REAL,
    pred_20d_price REAL, pred_20d_ret REAL, pred_20d_low REAL, pred_20d_high REAL,
    band_pct REAL, trade_date TEXT, updated_at TEXT
);"""
FORECAST_COLS = ("code", "name", "market", "price", "change_pct", "score", "prob_d20",
                 "ret_d20", "pred_20d_price", "pred_20d_ret", "pred_20d_low",
                 "pred_20d_high", "band_pct", "trade_date", "updated_at")
JERRY_KEEP_KEYS = ("jerry_signal", "jerry_updated", "note_paras", "comment", "summary")


def ensure_forecast_table(conn):
    conn.execute(FORECAST_TABLE_SQL)
    return conn


def forecast_row_from_a(a):
    """분석 결과(dict a)의 forecast_20d → forecast_20d 테이블 행(dict)."""
    if not a:
        return None
    f = a.get("forecast_20d")
    if not f or f.get("price") is None:
        return None
    return {
        "code": a.get("code"), "name": a.get("name"), "market": a.get("market"),
        "price": a.get("price"), "change_pct": a.get("change_pct"),
        "score": a.get("score"), "prob_d20": f.get("prob"),
        "ret_d20": f.get("ret"), "pred_20d_price": f.get("price"),
        "pred_20d_ret": f.get("ret"), "pred_20d_low": f.get("low"),
        "pred_20d_high": f.get("high"), "band_pct": f.get("band_pct"),
        "trade_date": a.get("trade_date"), "updated_at": _now(),
    }


def save_forecast_row(cur, a):
    """analyst 결과 1건을 forecast_20d 테이블에 저장(있으면 교체)."""
    r = forecast_row_from_a(a)
    if not r:
        return None
    cur.execute(
        "INSERT OR REPLACE INTO forecast_20d(" + ",".join(FORECAST_COLS) + ") "
        "VALUES(" + ",".join("?" * len(FORECAST_COLS)) + ")",
        tuple(r[c] for c in FORECAST_COLS))
    return r


def carry_jerry(old, a, check_date=True):
    """재분석 결과 a를 쓰기 직전, 기존 행에 있던 제리 최종 판단을 그대로 얹는다.

    기준일이 같은 날의 판단만 유지한다(check_date=False면 날짜와 무관하게 유지 — 미국판은
    apply_jerry가 jerry_updated를 비워 둔 행이 있다). 저장된 note_paras·comment·score를
    엔진 재계산 결과로 덮어쓰지 않게 한다.
    """
    if not isinstance(old, dict) or not isinstance(a, dict):
        return a
    if not old.get("jerry_updated") and not old.get("jerry_signal"):
        return a
    if check_date:
        ju = str(old.get("jerry_updated") or "")[:10]
        td = str(a.get("trade_date") or "")[:10]
        if not ju or ju != td:
            return a
    for k in JERRY_KEEP_KEYS:
        if k in old:
            a[k] = old[k]
    if old.get("score") is not None:
        a["engine_score"] = old.get("engine_score", a.get("score"))
        a["score"] = old["score"]
        if isinstance(a.get("scores"), dict):
            a["scores"]["total"] = old["score"]
    analyst.sync_stance(a)          # 점수가 바뀌면 7단계 등급도 같이 맞춘다
    return a


def rebuild(conn):
    """DB의 원자료만으로 분석을 다시 계산한다."""
    cur = conn.cursor()
    regime = "혼조"
    market = {}
    try:
        market = json.loads((cur.execute("SELECT v FROM meta WHERE k=?",
                                         ("market",)).fetchone() or ["{}"])[0] or "{}")
        regime = market.get("regime") or "혼조"
    except Exception:                                       # noqa: BLE001
        pass
    ensure_forecast_table(conn)                         # 한 달 뒤 예상가 경량 테이블
    mlp_model_data = ml_model.load_model(conn)
    review_rules = review_learner.load_rules(conn)
    codes = [r[0] for r in cur.execute("SELECT code FROM stocks").fetchall()]
    n = 0
    for code in codes:
        bars = [{"d": r[0], "o": r[1], "h": r[2], "l": r[3], "c": r[4], "v": r[5]}
                for r in cur.execute(
                    "SELECT date,open,high,low,close,volume FROM bars WHERE code=? "
                    "ORDER BY date", (code,)).fetchall()]
        row = cur.execute("SELECT name,name_en,market,sector,industry_no,industry_name "
                          "FROM stocks WHERE code=?", (code,)).fetchone()
        if not row or len(bars) < 30:
            continue
        weekly = _tf_bars(cur, code, "W")
        monthly = _tf_bars(cur, code, "M")
        item = {"code": code, "name": row[0], "name_en": row[1], "market": row[2],
                "sector": row[3] or "", "industry_no": row[4] or "",
                "industry_name": row[5] or ""}
        mrow = cur.execute("SELECT json FROM metrics WHERE code=?", (code,)).fetchone()
        frow = cur.execute("SELECT json FROM fundamentals WHERE code=?", (code,)).fetchone()
        metrics = json.loads(mrow[0]) if mrow else {}
        fund = json.loads(frow[0]) if frow else {}
        news = [{"dt": r[0], "title": r[1], "office": r[2], "url": r[3]}
                for r in cur.execute("SELECT dt,title,office,url FROM news WHERE code=? "
                                     "ORDER BY dt DESC", (code,)).fetchall()]
        consensus = {"target": None, "recomm": None, "date": None}
        close = bars[-1]["c"]
        metrics["flow"] = analyst._flow_summary(bars, close)
        analog = match_patterns(conn, bars, code)
        # 제리 판단·재료 신호도 신경망 입력으로 — 오늘의 뉴스·공시·리포트·수급·모멘텀
        jsig = analyst.jerry_signal(bars, [], news, [], [], consensus)
        mlp = ml_model.predict_for_bars(bars, mlp_model_data, jerry_signal=jsig, news=news)
        a = analyst.analyze_stock(item, bars, metrics, fund, [], news, [], [],
                                  consensus, regime=regime,
                                  weekly=weekly, monthly=monthly, analog=analog,
                                  index_closes=_index_closes(market), mlp=mlp,
                                  review_rules=review_rules)
        if a:
            a["industry"] = row[5] or ""
            a["industry_no"] = row[4] or ""
            # 재분석으로 덮기 전에 저장된 제리 최종 판단을 유지한다(미국판은 날짜 무관)
            try:
                orow = cur.execute("SELECT json FROM analysis WHERE code=?",
                                   (code,)).fetchone()
                if orow and orow[0]:
                    a = carry_jerry(json.loads(orow[0]), a, check_date=False)
            except (TypeError, ValueError):
                pass
            cur.execute("INSERT OR REPLACE INTO analysis(code,trade_date,score,json) "
                        "VALUES(?,?,?,?)",
                        (code, a["trade_date"], a["score"],
                         json.dumps(a, ensure_ascii=False)))
            try:
                save_forecast_row(cur, a)
            except sqlite3.Error:
                pass
            n += 1
    conn.commit()
    return n


def _now():
    return time.strftime("%Y-%m-%d %H:%M")


def _trade_date(conn):
    row = conn.execute("SELECT v FROM meta WHERE k='trade_date'").fetchone()
    if row and row[0]:
        return row[0]
    row = conn.execute("SELECT MAX(date) FROM bars").fetchone()
    return (row or [None])[0]


def _stage_defaults(rec_price, swing):
    """가격 비율로 만드는 기본 3단 목표가 — 예전 행 백필용(단타 +3% · 스윙 · 중장기 +15%)."""
    rec = float(rec_price or 0)
    sw = float(swing or 0)
    if not sw and rec:
        sw = round(rec * 1.05, 2)
    day = round(rec * 1.03, 2) if rec else round(sw * 0.98, 2)
    long_t = round(max(sw * 1.10, rec * 1.15), 2) if (sw or rec) else 0.0
    if rec and day <= rec:
        day = round(rec * 1.01, 2)
    if sw and day >= sw:
        day = max(round(rec * 1.005, 2) if rec else 0.0, round(sw * 0.985, 2))
    if sw and long_t <= sw:
        long_t = round(sw * 1.10, 2)
    return day, sw, long_t


def backfill_stage_targets(conn, log=None):
    """3단 목표가 컬럼이 비어 있는 기존 행을 가격 비율로 채운다(반복 실행 안전).

    제리가 목표가(target_price)를 직접 고친 pending 추천은 2차 목표를 그 값에 맞춘다.
    """
    cur = conn.cursor()
    n = 0
    try:
        rows = cur.execute(
            "SELECT id,rec_price,target_price,target_swing,target_day,target_long "
            "FROM recommendation_history WHERE target_day IS NULL OR target_swing IS NULL "
            "OR target_long IS NULL OR hit_stage IS NULL").fetchall()
    except sqlite3.Error:
        return 0
    for rid, rec, tp, tsw, td, tl in rows:
        day, sw, long_t = _stage_defaults(rec or tp, tsw or tp)
        cur.execute(
            "UPDATE recommendation_history SET "
            "target_swing=COALESCE(target_swing,?), target_day=COALESCE(target_day,?), "
            "target_long=COALESCE(target_long,?), "
            "hit_day=COALESCE(hit_day,0), hit_swing=COALESCE(hit_swing,0), "
            "hit_long=COALESCE(hit_long,0), "
            "hit_stage=COALESCE(hit_stage, CASE status WHEN 'hit_target' THEN 'swing' "
            "WHEN 'hit_stop' THEN 'stop' WHEN 'expired' THEN 'expired' ELSE 'pending' END) "
            "WHERE id=?", (sw, day, long_t, rid))
        n += 1
    try:
        rows = cur.execute(
            "SELECT id,rec_price,target_price,target_day,target_long FROM recommendation_history "
            "WHERE status='pending' AND target_price IS NOT NULL "
            "AND COALESCE(target_swing,-1)<>COALESCE(target_price,-2)").fetchall()
    except sqlite3.Error:
        rows = []
    for rid, rec, tp, td, tl in rows:
        sw = round(float(tp), 2)
        day = round(float(td), 2) if td else round(float(rec or sw) * 1.03, 2)
        long_t = round(float(tl), 2) if tl else round(max(sw * 1.06, float(rec or sw) * 1.12), 2)
        if day >= sw:
            day = max(round(float(rec or sw) * 1.005, 2), round(sw * 0.985, 2))
        if long_t <= sw:
            long_t = round(sw * 1.06, 2)
        cur.execute("UPDATE recommendation_history SET target_swing=?, target_day=?, "
                    "target_long=? WHERE id=?", (sw, day, long_t, rid))
        n += 1
    if n:
        conn.commit()
        if log:
            log("    3단 목표가 백필·정렬: %d건(단타·스윙·중장기)" % n)
    return n


def _scan_stages(bars, day_t, swing_t, long_t, stop):
    """일봉을 순차 탐색해 단계별 목표 도달 사실을 모은다(손절 뒤 터치는 성과가 아니다)."""
    out = {"hit_day": 0, "hit_swing": 0, "hit_long": 0,
           "day_date": None, "swing_date": None, "long_date": None,
           "day_idx": None, "swing_idx": None, "long_idx": None,
           "stop_idx": None, "stop_bar": None, "flip": 0, "hi": None, "lo": None}
    for i, b in enumerate(bars, 1):
        _d, o, h, l, _c, _v = b
        if out["stop_idx"] is not None:
            break
        out["hi"] = h if out["hi"] is None else max(out["hi"], h)
        out["lo"] = l if out["lo"] is None else min(out["lo"], l)
        if day_t and i == 1 and h >= day_t and not out["hit_day"]:
            out["hit_day"], out["day_date"], out["day_idx"] = 1, _d, i
        if swing_t and h >= swing_t and not out["hit_swing"]:
            out["hit_swing"], out["swing_date"], out["swing_idx"] = 1, _d, i
        if long_t and h >= long_t and not out["hit_long"]:
            out["hit_long"], out["long_date"], out["long_idx"] = 1, _d, i
        if stop and l <= stop and out["stop_idx"] is None:
            out["stop_idx"], out["stop_bar"] = i, b
    if out["swing_idx"] and out["stop_idx"] and out["swing_idx"] == out["stop_idx"]:
        out["flip"] = 1
    return out


def _stage_name(status, hd, hs, hl):
    if hl:
        return "long"
    if hs:
        return "swing"
    if hd:
        return "day"
    if status == "hit_stop":
        return "stop"
    if status == "expired":
        return "expired"
    return "pending"


def refresh_today_targets(conn, trade_date=None, log=None):
    """아직 하루도 지나지 않은 오늘 추천의 3단 목표가를 리포트로 다시 계산해 맞춘다."""
    cur = conn.cursor()
    trade_date = trade_date or _trade_date(conn)
    if not trade_date:
        return 0
    try:
        rows = cur.execute(
            "SELECT id,code FROM recommendation_history WHERE rec_date=? AND source='live' "
            "AND COALESCE(hold_days,0)=0 AND COALESCE(hit_day,0)=0 AND COALESCE(hit_swing,0)=0",
            (trade_date,)).fetchall()
    except sqlite3.Error:
        return 0
    n = 0
    for rid, code in rows:
        row = cur.execute("SELECT json FROM analysis WHERE code=?", (code,)).fetchone()
        if not row or not row[0]:
            continue
        try:
            a = json.loads(row[0])
        except (TypeError, ValueError):
            continue
        st = analyst.stage_targets(a)
        if not st:
            continue
        cur.execute("UPDATE recommendation_history SET target_day=?, target_long=?, "
                    "review_note=? WHERE id=?",
                    (st["target_day"], st["target_long"],
                     analyst.rec_review_note({
                         "status": "pending", "days": 0, "rec_price": a.get("price"),
                         "target_price": st["target_swing"],
                         "target_day": st["target_day"],
                         "target_swing": st["target_swing"],
                         "target_long": st["target_long"],
                         "stop_price": (a.get("scenario") or {}).get("stop"),
                         "score": a.get("score"), "source": "live"}), rid))
        n += 1
    if n:
        conn.commit()
        if log:
            log("    오늘 추천 3단 목표가 확정: %d건" % n)
    return n


def _rescore_existing_stages(conn, log=None):
    """이미 채점이 끝난 예전 행의 3단계 도달 사실만 일봉으로 다시 확인한다(1회성)."""
    cur = conn.cursor()
    try:
        rows = cur.execute(
            "SELECT id,rec_date,code,target_day,target_swing,target_long,"
            "stop_price,status FROM recommendation_history WHERE status<>'pending' "
            "ORDER BY rec_date").fetchall()
    except sqlite3.Error:
        return 0
    n = 0
    for rid, rec_date, code, day_t, swing_t, long_t, stop, status in rows:
        bars = cur.execute("SELECT date,open,high,low,close,volume FROM bars "
                           "WHERE code=? AND date>? ORDER BY date LIMIT ?",
                           (code, rec_date, REC_HORIZON)).fetchall()
        if not bars:
            continue
        sc = _scan_stages(bars, day_t, swing_t, long_t, stop)
        stage = _stage_name(status, sc["hit_day"], sc["hit_swing"], sc["hit_long"])
        cur.execute(
            "UPDATE recommendation_history SET hit_day=?, hit_swing=?, hit_long=?, "
            "hit_stage=?, resolved_day_date=?, resolved_swing_date=?, "
            "resolved_long_date=?, days_day=?, days_swing=?, days_long=?, stop_date=? "
            "WHERE id=?",
            (sc["hit_day"], sc["hit_swing"], sc["hit_long"], stage,
             sc["day_date"], sc["swing_date"], sc["long_date"],
             sc["day_idx"], sc["swing_idx"], sc["long_idx"],
             (sc["stop_bar"][0] if sc["stop_bar"] else None), rid))
        n += 1
    conn.commit()
    if log and n:
        log("    기존 추천 3단계 채점 복원: %d건" % n)
    return n


def trading_dates(conn):
    """거래일 달력(오름차순) — 지수 일봉과 종목 일봉의 날짜를 합친다."""
    ds = set()
    for tbl in ("index_bars", "bars"):
        try:
            for (d,) in conn.execute("SELECT DISTINCT date FROM %s" % tbl):
                if d:
                    ds.add(str(d)[:10])
        except sqlite3.Error:
            pass
    return sorted(ds)


def recent_live_codes(conn, trade_date, days=REC_DEDUP_DAYS):
    """trade_date 이전 days 거래일 안에 이미 live로 채택된 종목 코드 집합.

    같은 종목이 5거래일 안에 반복 추천돼 추천 이력이 한 종목으로 쏠리지 않게
    막는 단기 중복 제한의 기준이다. 같은 날(rec_date == trade_date) 기존 행은
    (rec_date, code) 유니크 키라 INSERT OR IGNORE가 거르므로 여기서 막지 않는다
    — 같은 날 재스캔은 같은 종목을 그대로 다시 고르게 둔다.
    """
    if not trade_date:
        return set()
    td = str(trade_date)[:10]
    try:
        recs = conn.execute(
            "SELECT DISTINCT rec_date, code FROM recommendation_history "
            "WHERE source='live' AND rec_date<?", (td,)).fetchall()
    except sqlite3.Error:
        return set()
    if not recs:
        return set()
    cal = set(trading_dates(conn))
    cal.update(str(r[0])[:10] for r in recs if r[0])
    order = sorted(cal)
    pos = {d: i for i, d in enumerate(order)}
    ti = pos[td] if td in pos else len(order)
    blocked = set()
    for d, code in recs:
        if ti - pos[str(d)[:10]] <= days:
            blocked.add(code)
    return blocked


def record_recommendations(conn, trade_date=None, log=print):
    """그날의 Top Pick(종합 상위 15 + 65점 이상)을 'pending'으로 기록한다.

    (rec_date, code) 유니크 키라 같은 날 다시 스캔해도 처음 기록이 유지된다.
    단기 중복 추천 제한 — 같은 종목이 직전 live 채택일로부터 REC_DEDUP_DAYS(5)
    거래일 안에 이미 있으면 새 행을 쌓지 않고, 그만큼 다음 순위 종목으로 채운다.
    3단 목표가(1차 당일 단타 · 2차 스윙 · 3차 중장기)를 함께 남겨 이후 단계별로 채점한다.
    """
    cur = conn.cursor()
    trade_date = trade_date or _trade_date(conn)
    if not trade_date:
        return 0
    blocked = recent_live_codes(conn, trade_date)
    rows = cur.execute("SELECT code,score,json FROM analysis ORDER BY score DESC").fetchall()
    now, seen, picks = _now(), set(), []
    skipped = []
    for code, score, raw in rows:
        if len(picks) >= REC_MAX:
            break
        if len(picks) >= REC_TOP and (score or 0) < REC_MIN_SCORE:
            break
        if code in seen:
            continue
        if code in blocked:
            seen.add(code)
            skipped.append(code)
            continue
        try:
            a = json.loads(raw)
        except (TypeError, ValueError):
            continue
        sc = a.get("scenario") or {}
        if not sc.get("target1") or not sc.get("stop"):
            continue
        st = analyst.stage_targets(a)
        if not st:
            continue
        seen.add(code)
        note = analyst.rec_review_note({
            "status": "pending", "days": 0, "rec_price": a.get("price"),
            "target_price": st["target_swing"], "target_day": st["target_day"],
            "target_swing": st["target_swing"], "target_long": st["target_long"],
            "stop_price": sc["stop"],
            "score": int(score or 0), "mlp_prob": (a.get("mlp") or {}).get("prob_up5"),
            "source": "live"})
        picks.append((trade_date, code, a.get("name") or code,
                      a.get("price"), sc.get("buy_lo"), sc.get("buy_hi"),
                      st["target_swing"], sc["stop"], int(score or a.get("score") or 0),
                      (a.get("mlp") or {}).get("prob_up5"),
                      st["target_day"], st["target_swing"], st["target_long"],
                      note, now, now))
    n = 0
    for p in picks:
        cur.execute(
            "INSERT OR IGNORE INTO recommendation_history(rec_date,code,name,rec_price,"
            "buy_low,buy_high,target_price,stop_price,score,mlp_prob,status,source,"
            "target_day,target_swing,target_long,hit_day,hit_swing,hit_long,hit_stage,"
            "review_note,created_at,updated_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,'pending','live',?,?,?,0,0,0,'pending',?,?,?)",
            p)
        n += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
    conn.commit()
    if log:
        log("    추천 이력 기록: 기준일 %s · Top Pick %d종목(신규 %d%s)" % (
            trade_date, len(picks), n,
            " · 5거래일 중복 제외 %d종목" % len(skipped) if skipped else ""))
    return n


def repair_source_review_note(conn, log=print):
    """예전 기록 버그로 source·review_note가 뒤바뀐 행을 바로잡는다.

    normal 행은 건드리지 않으므로 여러 번 실행해도 안전하다.
    """
    cur = conn.cursor()
    try:
        n = cur.execute("SELECT COUNT(*) FROM recommendation_history "
                        "WHERE review_note='live' AND source<>'live'").fetchone()[0]
    except sqlite3.Error:
        return 0
    if not n:
        return 0
    cur.execute("UPDATE recommendation_history SET source='live', review_note=source "
                "WHERE review_note='live' AND source<>'live'")
    conn.commit()
    if log:
        log("    추천 이력 컬럼 순서 정정: %d건(source·review_note 복원)" % n)
    return n


def evaluate_recommendations(conn, log=print):
    """pending 추천을 이후 실제 일봉으로 3단계 채점한다.

    · 1차 당일 단타  : 추천 다음 거래일 고가 ≥ target_day → hit_day
    · 2차 스윙      : 20거래일 안 고가 ≥ target_swing → hit_swing (기존 적중 판정과 같다)
    · 3차 중장기    : 고가 ≥ target_long. Top Pick(live)은 60거래일까지 이어서 본다.
    · 손절          : 저가 ≤ 손절가. 1·2차 달성 뒤 밀리면 달성 단계는 그대로 두고 잔량 손절로 남긴다.
    status(기존 화면 호환): 2차 스윙을 먼저 터치하면 hit_target, 손절이 먼저면 hit_stop,
    20거래일 동안 둘 다 아니면 expired.
    """
    cur = conn.cursor()
    backfill_stage_targets(conn, log=log)
    try:
        done = cur.execute("SELECT v FROM meta WHERE k=?", (STAGE_V1_KEY,)).fetchone()
    except sqlite3.Error:
        done = None
    if not (done and done[0] == "1"):
        _rescore_existing_stages(conn, log=log)
        refresh_today_targets(conn, log=log)
        cur.execute("INSERT OR REPLACE INTO meta(k,v) VALUES(?,?)", (STAGE_V1_KEY, "1"))
        conn.commit()

    cols = ("id,rec_date,code,name,rec_price,target_price,stop_price,score,mlp_prob,"
            "source,target_day,target_swing,target_long")
    rows = cur.execute("SELECT " + cols + " FROM recommendation_history "
                       "WHERE status='pending' ORDER BY rec_date").fetchall()
    counts = {"hit_target": 0, "hit_stop": 0, "expired": 0, "progress": 0,
              "hit_day": 0, "hit_swing": 0, "hit_long": 0}
    for (rid, rec_date, code, name, rec_price, target, stop,
         score, mlp, source, day_t, swing_t, long_t) in rows:
        swing_t = float(swing_t or target or 0)
        day_t = float(day_t or 0)
        long_t = float(long_t or 0)
        limit = LONG_HORIZON if (source == "live" and long_t) else REC_HORIZON
        bars = cur.execute("SELECT date,open,high,low,close,volume FROM bars "
                           "WHERE code=? AND date>? ORDER BY date LIMIT ?",
                           (code, rec_date, limit)).fetchall()
        rec_price = float(rec_price or 0)
        if not bars:
            alive = cur.execute("SELECT 1 FROM bars WHERE code=? LIMIT 1", (code,)).fetchone()
            if not alive:
                cur.execute("UPDATE recommendation_history SET status='expired', "
                            "hit_stage='expired', review_note=?, updated_at=? WHERE id=?",
                            ("추천 뒤 종목 원자료가 수집 대상에서 빠져 가격으로 채점할 수 "
                             "없었습니다.", _now(), rid))
                counts["expired"] += 1
            else:
                stage = _stage_name("pending", 0, 0, 0)
                note = analyst.rec_review_note({
                    "status": "pending", "days": 0, "rec_price": rec_price,
                    "target_price": swing_t, "target_day": day_t,
                    "target_swing": swing_t, "target_long": long_t,
                    "stop_price": stop, "score": score, "mlp_prob": mlp,
                    "source": source, "hit_stage": stage})
                cur.execute("UPDATE recommendation_history SET review_note=?, updated_at=? "
                            "WHERE id=?", (note, _now(), rid))
            continue
        prev = cur.execute("SELECT volume FROM bars WHERE code=? AND date<=? "
                           "ORDER BY date DESC LIMIT 20", (code, rec_date)).fetchall()
        base_vol = (sum((v[0] or 0) for v in prev) / float(len(prev))) if prev else 0.0

        window = bars[:REC_HORIZON]
        sc = _scan_stages(window, day_t, swing_t, long_t, stop)
        if long_t and not sc["hit_long"] and limit > REC_HORIZON:
            later = _scan_stages(bars[REC_HORIZON:], 0, 0, long_t, None)
            if later["hit_long"]:
                sc["hit_long"] = 1
                sc["long_date"] = later["long_date"]
                sc["long_idx"] = REC_HORIZON + later["long_idx"]

        flip = sc["flip"]
        if sc["swing_idx"] and (sc["stop_idx"] is None or sc["swing_idx"] < sc["stop_idx"]):
            status, res_idx = "hit_target", sc["swing_idx"]
        elif sc["swing_idx"] and sc["stop_idx"] and sc["swing_idx"] == sc["stop_idx"]:
            o = sc["stop_bar"][1]
            first = abs(o - swing_t) <= abs(o - (stop or 0))
            status = "hit_target" if first else "hit_stop"
            res_idx = sc["swing_idx"]
        elif sc["stop_idx"]:
            status, res_idx = "hit_stop", sc["stop_idx"]
        else:
            status, res_idx = None, None

        if status is None:
            if len(window) < REC_HORIZON:
                hi, lo = sc["hi"], sc["lo"]
                max_ret = ((hi / rec_price - 1) * 100.0) if (hi is not None and rec_price) else None
                min_ret = ((lo / rec_price - 1) * 100.0) if (lo is not None and rec_price) else None
                stage = _stage_name("pending", sc["hit_day"], sc["hit_swing"], sc["hit_long"])
                note = analyst.rec_review_note({
                    "status": "pending", "days": len(window), "max_ret": max_ret,
                    "min_ret": min_ret, "rec_price": rec_price,
                    "target_price": swing_t, "target_day": day_t,
                    "target_swing": swing_t, "target_long": long_t,
                    "hit_day": sc["hit_day"], "hit_swing": sc["hit_swing"],
                    "hit_long": sc["hit_long"],
                    "days_day": sc["day_idx"], "days_swing": sc["swing_idx"],
                    "days_long": sc["long_idx"],
                    "stop_price": stop, "score": score, "mlp_prob": mlp,
                    "source": source,
                    "stop_date": (sc["stop_bar"][0] if sc["stop_bar"] else None)})
                cur.execute("UPDATE recommendation_history SET hold_days=?, max_ret=?, "
                            "min_ret=?, hit_day=?, hit_swing=?, hit_long=?, hit_stage=?, "
                            "resolved_day_date=?, resolved_swing_date=?, "
                            "resolved_long_date=?, days_day=?, days_swing=?, days_long=?, "
                            "stop_date=?, review_note=?, updated_at=? WHERE id=?",
                            (len(window), max_ret, min_ret,
                             sc["hit_day"], sc["hit_swing"], sc["hit_long"], stage,
                             sc["day_date"], sc["swing_date"], sc["long_date"],
                             sc["day_idx"], sc["swing_idx"], sc["long_idx"],
                             (sc["stop_bar"][0] if sc["stop_bar"] else None),
                             note, _now(), rid))
                counts["progress"] += 1
                continue
            status, res_idx = "expired", REC_HORIZON

        res_bar = window[res_idx - 1]
        upto = window[:res_idx]
        hi = max(b[2] for b in upto)
        lo = min(b[3] for b in upto)
        max_ret = ((hi / rec_price - 1) * 100.0) if rec_price else None
        min_ret = ((lo / rec_price - 1) * 100.0) if rec_price else None
        final_ret = ((res_bar[4] / rec_price - 1) * 100.0) if rec_price else None
        vol_ratio = ((res_bar[5] / base_vol) if base_vol else None)
        stage = _stage_name(status, sc["hit_day"], sc["hit_swing"], sc["hit_long"])
        note = analyst.rec_review_note({
            "status": status, "days": res_idx, "max_ret": max_ret, "min_ret": min_ret,
            "final_ret": final_ret, "rec_price": rec_price,
            "target_price": swing_t, "target_day": day_t,
            "target_swing": swing_t, "target_long": long_t,
            "hit_day": sc["hit_day"], "hit_swing": sc["hit_swing"],
            "hit_long": sc["hit_long"],
            "days_day": sc["day_idx"], "days_swing": sc["swing_idx"],
            "days_long": sc["long_idx"],
            "stop_price": stop, "score": score, "mlp_prob": mlp,
            "vol_ratio": vol_ratio, "flip_day": flip, "source": source,
            "stop_date": (sc["stop_bar"][0] if sc["stop_bar"] else None)})
        cur.execute("UPDATE recommendation_history SET status=?, resolved_date=?, "
                    "hold_days=?, max_ret=?, min_ret=?, final_ret=?, vol_ratio=?, "
                    "flip_day=?, hit_day=?, hit_swing=?, hit_long=?, hit_stage=?, "
                    "resolved_day_date=?, resolved_swing_date=?, resolved_long_date=?, "
                    "days_day=?, days_swing=?, days_long=?, stop_date=?, "
                    "review_note=?, updated_at=? WHERE id=?",
                    (status, res_bar[0], res_idx, max_ret, min_ret, final_ret, vol_ratio,
                     flip, sc["hit_day"], sc["hit_swing"], sc["hit_long"], stage,
                     sc["day_date"], sc["swing_date"], sc["long_date"],
                     sc["day_idx"], sc["swing_idx"], sc["long_idx"],
                     (sc["stop_bar"][0] if sc["stop_bar"] else None),
                     note, _now(), rid))
        counts[status] += 1
        counts["hit_day"] += sc["hit_day"]
        counts["hit_swing"] += sc["hit_swing"]
        counts["hit_long"] += sc["hit_long"]

    watched = _watch_long_targets(conn)
    refresh_notes(conn)
    conn.commit()
    if log and (counts["hit_target"] or counts["hit_stop"] or counts["expired"]):
        log("    추천 채점: 2차 달성 %d · 손절 이탈 %d · 기간 만료 %d (진행 중 %d) · "
            "1차 단타 %d · 3차 중장기 %d · 3차 추적 %d" % (
                counts["hit_target"], counts["hit_stop"], counts["expired"],
                counts["progress"], counts["hit_day"], counts["hit_long"], watched))
    return counts


def _watch_long_targets(conn):
    """해결된 Top Pick(live) 중 3차 목표에 아직 못 닿은 건을 이후 일봉으로 계속 본다."""
    cur = conn.cursor()
    try:
        days = [r[0] for r in cur.execute(
            "SELECT DISTINCT date FROM bars ORDER BY date DESC LIMIT ?",
            (LONG_HORIZON,)).fetchall()]
    except sqlite3.Error:
        return 0
    if not days:
        return 0
    cutoff = days[-1]
    rows = cur.execute(
        "SELECT id,rec_date,code,target_long,stop_price,hit_stage,status "
        "FROM recommendation_history "
        "WHERE source='live' AND COALESCE(hit_long,0)=0 AND COALESCE(target_long,0)>0 "
        "AND status<>'pending' AND rec_date>=? ORDER BY rec_date", (cutoff,)).fetchall()
    n = 0
    for rid, rec_date, code, long_t, stop, stage, status in rows:
        bars = cur.execute("SELECT date,open,high,low,close,volume FROM bars "
                           "WHERE code=? AND date>? ORDER BY date LIMIT ?",
                           (code, rec_date, LONG_HORIZON)).fetchall()
        if not bars:
            continue
        sc = _scan_stages(bars, 0, 0, long_t, stop)
        if not sc["hit_long"]:
            continue
        new_stage = _stage_name(status, 1 if stage in ("day", "swing", "long") else 0,
                                1 if stage in ("swing", "long") else 0, 1)
        cur.execute("UPDATE recommendation_history SET hit_long=1, hit_stage=?, "
                    "resolved_long_date=?, days_long=?, updated_at=? WHERE id=?",
                    (new_stage, sc["long_date"], sc["long_idx"], _now(), rid))
        n += 1
    return n


def refresh_notes(conn):
    """저장된 채점 사실만으로 복기 코멘트를 다시 만든다."""
    cur = conn.cursor()
    rows = cur.execute(
        "SELECT id,status,rec_price,target_price,stop_price,score,mlp_prob,"
        "hold_days,max_ret,min_ret,final_ret,vol_ratio,flip_day,source,"
        "code,rec_date,resolved_date,target_day,target_swing,target_long,"
        "hit_day,hit_swing,hit_long,days_day,days_swing,days_long,stop_date "
        "FROM recommendation_history").fetchall()
    n = 0
    for (rid, status, rec_price, target, stop, score, mlp, days,
         mx, mn, fn, vr, flip, source, code, rec_date, resolved,
         day_t, swing_t, long_t, hd, hs, hl, d_day, d_swing, d_long,
         stop_date) in rows:
        if status == "expired" and fn is None and mx is None:
            continue
        if vr is None and resolved and status != "pending":
            vr = _vol_ratio_at(cur, code, rec_date, resolved)
            if vr is not None:
                cur.execute("UPDATE recommendation_history SET vol_ratio=? WHERE id=?", (vr, rid))
        note = analyst.rec_review_note({
            "status": status, "days": days or 0, "max_ret": mx, "min_ret": mn,
            "final_ret": fn, "rec_price": rec_price, "target_price": target,
            "target_day": day_t, "target_swing": swing_t, "target_long": long_t,
            "hit_day": hd, "hit_swing": hs, "hit_long": hl,
            "days_day": d_day, "days_swing": d_swing, "days_long": d_long,
            "stop_price": stop, "score": score, "mlp_prob": mlp,
            "vol_ratio": vr, "flip_day": flip, "source": source,
            "stop_date": stop_date})
        cur.execute("UPDATE recommendation_history SET review_note=? WHERE id=?", (note, rid))
        n += 1
    return n


def _vol_ratio_at(cur, code, rec_date, resolved):
    row = cur.execute("SELECT volume FROM bars WHERE code=? AND date=?",
                      (code, resolved)).fetchone()
    prev = cur.execute("SELECT volume FROM bars WHERE code=? AND date<=? "
                       "ORDER BY date DESC LIMIT 20", (code, rec_date)).fetchall()
    if not row or not prev:
        return None
    base = sum((v[0] or 0) for v in prev) / float(len(prev))
    return ((row[0] or 0) / base) if base else None


def seed_simulated_recommendations(conn, log=print):
    """처음 한 번, 과거 일봉만으로 그 시점의 추천을 재현해 'sim' 기록을 만든다."""
    cur = conn.cursor()
    try:
        n = cur.execute("SELECT COUNT(*) FROM recommendation_history "
                        "WHERE source='sim'").fetchone()[0]
    except sqlite3.Error:
        return 0
    if n:
        return 0
    dates = [r[0] for r in cur.execute("SELECT DISTINCT date FROM bars ORDER BY date").fetchall()]
    if len(dates) < max(SIM_OFFSETS) + 80:
        return 0
    sim_dates = []
    for off in SIM_OFFSETS:
        idx = len(dates) - 1 - off
        if idx > 80:
            sim_dates.append(dates[idx])
    stocks = cur.execute("SELECT code,name,market FROM stocks").fetchall()
    total = 0
    for rec_date in sorted(set(sim_dates)):
        scored = []
        for code, name, market in stocks:
            bars = [{"d": r[0], "o": r[1], "h": r[2], "l": r[3], "c": r[4], "v": r[5]}
                    for r in cur.execute("SELECT date,open,high,low,close,volume FROM bars "
                                         "WHERE code=? AND date<=? ORDER BY date",
                                         (code, rec_date)).fetchall()]
            if len(bars) < 60:
                continue
            metrics = {"high52": max(b["h"] for b in bars[-245:]),
                       "low52": min(b["l"] for b in bars[-245:])}
            weekly = _tf_bars(cur, code, "W")
            monthly = _tf_bars(cur, code, "M")
            weekly = [b for b in weekly if b["d"] <= rec_date] or None
            monthly = [b for b in monthly if b["d"] <= rec_date] or None
            try:
                a = analyst.analyze_stock(
                    {"code": code, "name": name, "market": market}, bars, metrics,
                    {}, [], [], [], [], {}, weekly=weekly, monthly=monthly)
            except Exception:                            # noqa: BLE001
                continue
            if not a:
                continue
            sc = a.get("scenario") or {}
            if not sc.get("target1") or not sc.get("stop"):
                continue
            st = analyst.stage_targets(a)
            if not st:
                continue
            scored.append((a["score"], code, name, a["price"], sc, st))
        scored.sort(key=lambda x: (-x[0], x[1]))
        now = _now()
        for score, code, name, price, sc, st in scored[:REC_TOP]:
            cur.execute(
                "INSERT OR IGNORE INTO recommendation_history(rec_date,code,name,rec_price,"
                "buy_low,buy_high,target_price,stop_price,score,mlp_prob,status,source,"
                "target_day,target_swing,target_long,hit_day,hit_swing,hit_long,hit_stage,"
                "created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,NULL,'pending','sim',?,?,?,0,0,0,'pending',?,?)",
                (rec_date, code, name, price, sc.get("buy_lo"), sc.get("buy_hi"),
                 st["target_swing"], sc["stop"], int(score or 0),
                 st["target_day"], st["target_swing"], st["target_long"], now, now))
            total += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        conn.commit()
        if log:
            log("    과거 시뮬 추천 %s · %d종목 재현(가격·거래량 기준)" % (
                rec_date, min(len(scored), REC_TOP)))
    return total


def save_market(conn, market):
    cur = conn.cursor()
    regime, text = regime_text(market)
    market["regime"] = regime
    market["regime_text"] = text
    cur.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('market',?)",
                (json.dumps(market, ensure_ascii=False),))
    for idx in market["indices"]:
        cur.execute("DELETE FROM index_bars WHERE code=?", (idx["code"],))
        cur.executemany("INSERT OR REPLACE INTO index_bars(code,date,close) VALUES(?,?,?)",
                        [(idx["code"], d, c) for d, c in idx.get("bars", [])])
    conn.commit()


def _rebuild_sectors(conn):
    cur = conn.cursor()

    def meta_obj(key, default):
        row = cur.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
        try:
            return json.loads(row[0]) if row else default
        except (ValueError, TypeError):
            return default

    market = meta_obj("market", {})
    glob = meta_obj("global", {})
    groups = meta_obj("industry_groups", {})
    trade_date = (cur.execute("SELECT MAX(date) FROM bars").fetchone() or [""])[0]
    stats = sectors.build_sector_stats(conn, groups, trade_date)
    intra = sectors.build_intraday(market, glob, stats, trade_date)
    sectors.save(conn, "sectors", stats)
    sectors.save(conn, "intraday", intra)
    print("섹터·시나리오 재생성: %s" % intra["summary"])


def refresh_finance(conn, log=print, workers=8):
    """저장된 종목의 연간·분기 재무만 다시 받아 fundamentals를 갱신한다.

    전체 재수집 없이 정량 분석(매출·OPM·재고·매출채권·현금흐름·부채)을 채울 때 쓴다.
    실패한 종목은 기존 값을 유지한다.
    """
    rows = conn.execute("SELECT code, price FROM stocks").fetchall()
    codes = [r[0] for r in rows]
    prices = {r[0]: r[1] for r in rows}
    cur = conn.cursor()
    done = [0]

    def work(code):
        s = session()
        try:
            fund = get_fundamentals(s, code)
            if not fund:
                return code, None
            return code, build_fundamentals(fund, prices.get(code))
        except Exception:                                   # noqa: BLE001
            return code, None
        finally:
            s.close()

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=max(1, int(workers))) as ex:
        for code, fund in ex.map(work, codes):
            if fund and fund.get("years"):
                cur.execute("INSERT OR REPLACE INTO fundamentals(code,json) VALUES(?,?)",
                            (code, json.dumps(fund, ensure_ascii=False)))
                done[0] += 1
    conn.commit()
    log("    재무 갱신: %d/%d종목 (%.1fs)" % (done[0], len(codes), time.time() - t0))
    return done[0]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--codes", default="")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--rebuild-only", action="store_true")
    ap.add_argument("--refresh-finance", action="store_true",
                    help="저장된 종목의 연간·분기 재무만 다시 받아 fundamentals 갱신")
    ap.add_argument("--reseed-sim", action="store_true",
                    help="과거 시뮬 추천(source='sim')을 지금 로직으로 다시 계산해 교체")
    args = ap.parse_args()

    conn = db()
    if args.refresh_finance:
        print("[재무 갱신] 연간·분기 재무 다시 받기(매출·OPM·재고·채권·FCF·부채)")
        refresh_finance(conn, workers=args.workers)
    if args.rebuild_only:
        print("[추천 이력] 과거 pending 채점 · 시뮬 시드 · 복기가중 재학습")
        repair_source_review_note(conn)
        evaluate_recommendations(conn)
        if args.reseed_sim:
            n = conn.execute("DELETE FROM recommendation_history "
                             "WHERE source='sim'").rowcount
            conn.commit()
            print("    기존 시뮬 추천 %d건 삭제 → 새 로직으로 재현" % max(0, n or 0))
        seed_simulated_recommendations(conn)
        evaluate_recommendations(conn)
        review_learner.analyze_and_learn(conn, log=print)
        build_pattern_pool(conn)
        model = ml_model.train_from_db(conn, log=print)
        if model:
            print("MLP 학습 완료: 표본 %d · 검증 적중률 %s%% · AUC %s · Top %s" % (
                model["n"], model["val"].get("acc"), model["val"].get("auc"),
                ", ".join(x["label"] for x in model["importance"][:4])))
            log_mlp_horizons(model)
        n = rebuild(conn)
        print("재분석 완료: %d종목" % n)
        log_rise_mix(conn)
        record_recommendations(conn)
        evaluate_recommendations(conn)
        _rebuild_sectors(conn)
        conn.close()
        return 0

    sess = session()
    t0 = time.time()

    print("[1/6] 미국 시장 지수 · 선행지표 · 원/달러")
    market = collect_market(sess)
    regime, text = regime_text(market)
    market["regime"], market["regime_text"] = regime, text
    for idx in market["indices"]:
        print("    %s %s (%+.2f%%) 20일선 %s / 60일선 %s" % (
            idx["name"], format(idx["value"], ",.2f"), idx["change_pct"],
            "위" if idx["above20"] else "아래", "위" if idx["above60"] else "아래"))
    if market.get("fx"):
        print("    원/달러 %s (%+.2f%%)" % (format(market["fx"]["value"], ","),
                                            market["fx"]["change_pct"] or 0))
    glob = collect_global(sess)
    for gi in glob["indices"]:
        print("    %s %s (%+.2f%%)" % (gi["name"], format(gi["value"], ",.2f"),
                                       gi["change_pct"] or 0))
    groups = {code: {"no": code, "name": name, "total": 0, "chg": 0.0,
                     "rise": 0, "fall": 0, "steady": 0}
              for code, name in SECTOR_NAMES.items()}

    print("[2/6] 종목 마스터(미국 티커·영문명·한글 통용명·섹터)")
    universe = collect_universe(sess)
    if args.codes:
        wanted = set(c.strip().upper() for c in args.codes.split(",") if c.strip())
        universe = [u for u in universe if u["code"] in wanted]
    if args.limit:
        universe = universe[: args.limit]
    cur = conn.cursor()
    cur.executemany("INSERT OR REPLACE INTO universe(code,name,market,rank) VALUES(?,?,?,?)",
                    [(u["code"], u["name"], u["market"], u["rank"]) for u in universe])
    conn.commit()
    print("    수집 대상 %d종목" % len(universe))

    print("[3/6] 종목별 시세·재무·뉴스 수집")
    done, fails = [0], []

    def work(item):
        try:
            res = collect_stock(sess, item)
        except Exception as exc:                            # noqa: BLE001
            fails.append((item["code"], str(exc)))
            return None
        done[0] += 1
        if done[0] % 20 == 0:
            print("    ... %d/%d (%.0fs)" % (done[0], len(universe), time.time() - t0))
        if res.get("error"):
            fails.append((item["code"], res["error"]))
            return None
        return res

    ok = 0
    results = []
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        for res in ex.map(work, universe):
            if not res:
                continue
            results.append(res)
            try:
                a = store(conn, res, market, groups)
                if a:
                    ok += 1
            except Exception as exc:                        # noqa: BLE001
                fails.append((res["item"]["code"], "store: %s" % exc))

    # 전 종목 마스터(all_stocks): 검색·신규상장주 안내용
    master = []
    for res in results:
        item = res["item"]
        bars = res["bars"]
        chg = ((bars[-1]["c"] / bars[-2]["c"] - 1) * 100.0) if len(bars) > 1 else 0.0
        master.append({"code": item["code"], "name": item["name"],
                       "name_en": res.get("long_name") or item.get("name_en"),
                       "market": item["market"], "sector": item.get("sector") or "",
                       "price": bars[-1]["c"], "change_pct": round(chg, 2),
                       "market_value": res.get("market_value") or 0})
    save_all_stocks(conn, master)
    save_market(conn, market)

    print("[4/6] 추천 이력 채점 · 시뮬 시드 · 패턴 풀 · 신경망 학습 · 재계산")
    repair_source_review_note(conn)           # 예전 컬럼 순서 버그로 뒤바뀜 행 정정
    evaluate_recommendations(conn)
    seed_simulated_recommendations(conn)
    evaluate_recommendations(conn)
    review_learner.analyze_and_learn(conn, log=print)
    build_pattern_pool(conn)
    nn = ml_model.train_from_db(conn, log=print)
    if nn:
        print("    MLP 학습: 표본 %d건(종목 %d) · 검증 적중률 %s%% · AUC %s · Top %s" % (
            nn["n"], nn.get("codes"), nn["val"].get("acc"), nn["val"].get("auc"),
            ", ".join(x["label"] for x in nn["importance"][:4])))
        log_mlp_horizons(nn)
    n_recalc = rebuild(conn)
    print("    재계산 %d종목 (볼린저·RSI탈출·이평수렴·ATR·거래량·OBV·매물대·VWAP·RS·유사패턴·타점)" % n_recalc)
    record_recommendations(conn)
    evaluate_recommendations(conn)

    trade_date = cur.execute("SELECT MAX(date) FROM bars").fetchone()[0]
    cur.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('global',?)",
                (json.dumps(glob, ensure_ascii=False),))
    cur.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('industry_groups',?)",
                (json.dumps(dict(groups, **{"_meta": {"count": len(groups)}}),
                           ensure_ascii=False),))

    print("[5/6] 섹터 전망 · 장중 시나리오(미국장 KST 구간)")
    sector_stats = sectors.build_sector_stats(conn, groups, trade_date)
    intraday = sectors.build_intraday(market, glob, sector_stats, trade_date)
    sectors.save(conn, "sectors", sector_stats)
    sectors.save(conn, "intraday", intraday)
    print("    시나리오: %s" % intraday["summary"])

    cur.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('built_at',?)",
                (time.strftime("%Y-%m-%d %H:%M"),))
    cur.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('trade_date',?)", (trade_date,))
    cur.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('stock_count',?)", (str(ok),))
    conn.commit()

    print("[6/6] 검증")
    print("    DB %s (%.1fMB)" % (DB_PATH, os.path.getsize(DB_PATH) / 1e6))
    print("    종목 %d · 일봉 %d행 · 주·월봉 %d행 · 분석 %d건 · 기준일 %s" % (
        cur.execute("SELECT COUNT(*) FROM stocks").fetchone()[0],
        cur.execute("SELECT COUNT(*) FROM bars").fetchone()[0],
        cur.execute("SELECT COUNT(*) FROM candles_tf").fetchone()[0],
        cur.execute("SELECT COUNT(*) FROM analysis").fetchone()[0], trade_date))
    print("    all_stocks %d개 · 뉴스 %d건" % (
        cur.execute("SELECT COUNT(*) FROM all_stocks").fetchone()[0],
        cur.execute("SELECT COUNT(*) FROM news").fetchone()[0]))
    if fails:
        print("    실패 %d건: %s" % (len(fails), fails[:5]))
    top = cur.execute("SELECT code,score FROM analysis ORDER BY score DESC LIMIT 10").fetchall()
    print("    상위 점수:", ", ".join("%s(%d)" % (c, s) for c, s in top))
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
