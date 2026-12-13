"""
日本株かんたんナビ：東証全上場（約3,800社）データ自動収集スクリプト
-------------------------------------------------------------------------
- 東証（JPX）公式の「東証上場銘柄一覧」から、プライム・スタンダード・グロースの
  国内上場企業（約3,800社）を自動取得します（ETF・REIT等は自動除外）。
- 毎日の株価・テクニカル指標（200日線・RSI・出来高・直近60日ローソク足）は全社まとめて
  バッチ取得し、重い財務データはキャッシュ（data/fundamentals_cache.json）を使って
  毎日少しずつ安全に更新します。
- iPhoneでもサクサク動くよう、一覧用の軽い data/stocks.json と、詳細画面用の
  data/details/{先頭2桁}.json に自動分割して保存します。
- APIキーや個人情報（メールアドレス等）は一切使用・出力しません。完全無料（0円）構成です。

使い方（Macのターミナル）：
  1. お試しテスト（代表的な30社だけ約30秒で動作確認）：
       python fetch_stocks.py --limit 30 --max-funda 30
  2. 本番フル実行（全上場約3,800社の株価＋財務500社更新）：
       python fetch_stocks.py --max-funda 500
"""

import argparse
import io
import json
import math
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin

import numpy as np
import pandas as pd
import requests
import yfinance as yf

# =============================================================================
# 1. 東証（JPX）公式リストURL ＆ 優先代表銘柄マスタ
# =============================================================================
JPX_PAGE_URL = "https://www.jpx.co.jp/markets/statistics-equities/misc/01.html"
JPX_EXCEL_DEFAULT_URL = "https://www.jpx.co.jp/markets/statistics-equities/misc/tvdivq0000001vg2-att/data_j.xls"

# テスト実行時（--limit 30 等）でも全コース（バリュー・成長・小型・高配当・お宝）を
# すぐ体験できるよう、代表銘柄を先頭に優先配置します。
PRIORITY_BUSINESS_NOTES: Dict[str, Tuple[str, str, str, str]] = {
    # code: (社名, 市場, 業種, ひとこと紹介)
    "7203": ("トヨタ自動車", "プライム", "輸送用機器", "世界販売トップの自動車メーカー。ハイブリッド車の圧倒的強みと稼ぐ力が魅力です。"),
    "9432": ("NTT", "プライム", "情報・通信業", "国内最大手の通信インフラ企業。100株2万円前後で買える初心者の定番株です。"),
    "5401": ("日本製鉄", "プライム", "鉄鋼", "国内最大手の鉄鋼メーカー。割安水準と高い配当利回りが注目されています。"),
    "4023": ("クレハ", "プライム", "化学", "「NEWクレラップ」やEV電池向け素材を製造。手元現金が厚い割安候補です。"),
    "6036": ("KeePer技研", "プライム", "サービス業", "車のコーティング専門店「キーパーラボ」を展開。連続増収と鉄壁財務の優等生です。"),
    "3697": ("SHIFT", "プライム", "情報・通信業", "ソフトウェアの品質保証・テスト代行で国内トップ。高い売上成長が続いています。"),
    "3064": ("MonotaRO", "プライム", "小売業", "工場・工事現場向けの資材や工具をネット販売。高いROEと連続成長が武器です。"),
    "9436": ("沖縄セルラー電話", "スタンダード", "情報・通信業", "沖縄で高シェアのau系通信会社。鉄壁の財務体質と連続増配が魅力です。"),
    "1605": ("INPEX", "プライム", "鉱業", "日本最大の石油・天然ガス開発企業。頑丈な財務と高配当が魅力のバリュー株です。"),
    "8058": ("三菱商事", "プライム", "卸売業", "エネルギー・食品・ローソンなど世界中で幅広く稼ぐ国内最大級の総合商社です。"),
    "9433": ("KDDI", "プライム", "情報・通信業", "au通信と金融・DXを展開。20期超の連続増配を続ける高配当優良株です。"),
    "6758": ("ソニーグループ", "プライム", "電気機器", "ゲーム・音楽・映画とスマホ用画像センサー世界首位のグローバル優良企業です。"),
    "8306": ("三菱UFJフィナンシャル・グループ", "プライム", "銀行業", "日本最大のメガバンクグループ。国内外で幅広い金融サービスを展開します。"),
    "6532": ("ベイカレント", "プライム", "サービス業", "日本発の総合コンサルティング大手。DX支援で高い利益率と成長力を誇ります。"),
    "7974": ("任天堂", "プライム", "その他製品", "マリオ・ゼルダなど世界的IPと無借金に近い潤沢な現金を持つゲーム大手です。"),
    "2413": ("エムスリー", "プライム", "サービス業", "医師向け情報サイト「m3.com」を運営。医療DXの代表格です。"),
    "3984": ("ユーザーローカル", "プライム", "情報・通信業", "AI・SNSビッグデータ分析ツールを展開。高い利益率と無借金に近い財務が魅力の小型成長株です。"),
    "4493": ("サイバーセキュリティクラウド", "グロース", "情報・通信業", "国産Webセキュリティサービスを月額課金で展開する小型の連続高成長株です。"),
    "2930": ("北の達人コーポレーション", "プライム", "化学", "悩み特化型の化粧品・健康食品をネット通販で展開。少額から狙える小型株です。"),
    "7187": ("ジェイリース", "プライム", "その他金融業", "賃貸住宅の家賃債務保証を全国展開。高配当と成長を両立する小型株です。"),
    "215A": ("タイミー", "グロース", "サービス業", "スキマバイトアプリ「タイミー」を運営。急拡大する労働市場のプラットフォーム株です。"),
    "147A": ("ソラコム", "グロース", "情報・通信業", "IoT機器をつなぐ通信プラットフォームをグローバル展開する新興成長株です。"),
    "151A": ("ダイブ", "グロース", "サービス業", "観光施設向けの人材派遣「リゾートバイト」を主力とする小型成長株です。"),
    "4475": ("HENNGE", "グロース", "情報・通信業", "クラウド利用時のセキュリティ管理サービス「HENNGE One」を展開するSaaS小型株です。"),
    "6564": ("ミダックホールディングス", "プライム", "サービス業", "産業廃棄物の収集運搬から最終処分まで一貫対応する高利益率の中小型株です。"),
    "8001": ("伊藤忠商事", "プライム", "卸売業", "ファミリーマートなど非資源分野に圧倒的強みを持つトップ総合商社です。"),
    "8316": ("三井住友フィナンシャルグループ", "プライム", "銀行業", "高収益体質のメガバンク。Oliveなど個人向けデジタル金融も好調です。"),
    "8591": ("オリックス", "プライム", "その他金融業", "リース・不動産・空港運営・再エネなど多角経営で安定利益を出す人気株です。"),
    "2914": ("日本たばこ産業", "プライム", "食料品", "国内外のたばこ・加工食品を展開。国内屈指の高配当銘柄として知られます。"),
    "8035": ("東京エレクトロン", "プライム", "電気機器", "半導体製造装置で国内首位・世界トップ級の超優良成長企業です。"),
}

# 銀行・保険・証券など自己資本比率の例外業種（JPX 33業種区分＋旧表記）
FINANCIAL_SECTORS = {
    "銀行業",
    "保険業",
    "保険",
    "証券、商品先物取引業",
    "証券・金融",
    "その他金融業",
    "金融",
    "金融・保証",
    "金融・郵便",
    "金融・リース",
    "金融インフラ",
}


# =============================================================================
# 2. 数値安全処理・テクニカル指標・バケット計算ヘルパー
# =============================================================================
def safe_float(val: Any) -> Optional[float]:
    """NaNやInfを安全にNoneへ変換する"""
    if val is None:
        return None
    try:
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    except (TypeError, ValueError):
        return None


def sanitize_for_json(obj: Any) -> Any:
    """JSON出力前にNaN/Inf/NumPy型をすべて標準型へ安全変換する"""
    if isinstance(obj, dict):
        return {str(k): sanitize_for_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [sanitize_for_json(v) for v in obj]
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (float, np.floating)):
        f = float(obj)
        return None if (math.isnan(f) or math.isinf(f)) else f
    if isinstance(obj, (np.bool_,)):
        return bool(obj)
    return obj


def detail_bucket_key(code: str) -> str:
    """証券コードの先頭2文字を詳細ファイル用バケット名（例: '7203' -> '72'）にする"""
    cleaned = re.sub(r"[^0-9A-Za-z]", "", str(code))
    return cleaned[:2] if len(cleaned) >= 2 else "00"


def normalize_website_url(raw: Any) -> Optional[str]:
    """Yahoo Financeから取得したHP/IRのURLを安全な https:// 形式に正規化する"""
    if not raw or not isinstance(raw, str):
        return None
    s = raw.strip()
    if not s or " " in s:
        return None
    if re.match(r"^https?://", s, flags=re.IGNORECASE):
        return s
    # スキーム省略（例: www.example.co.jp）を補完
    if re.match(r"^[A-Za-z0-9.-]+\.[A-Za-z]{2,}(/.*)?$", s):
        return f"https://{s}"
    return None


def compute_rsi_series(close: pd.Series, period: int = 14) -> pd.Series:
    """14日RSI（相対力指数）のSeriesを算出する"""
    delta = close.diff()
    gain = delta.clip(lower=0.0)
    loss = (-delta).clip(lower=0.0)
    avg_gain = gain.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0.0, np.nan)
    rsi = 100.0 - (100.0 / (1.0 + rs))
    return rsi.fillna(50.0)


def find_df_row(df: Optional[pd.DataFrame], candidates: List[str]) -> Optional[pd.Series]:
    """財務諸表DataFrameから候補名に一致する行を大文字小文字無視で探す"""
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        return None
    idx_map = {str(k).strip().lower(): k for k in df.index}
    for name in candidates:
        key = name.strip().lower()
        if key in idx_map:
            return df.loc[idx_map[key]]
    return None


def sorted_fiscal_columns(row: pd.Series, max_periods: int) -> List[Any]:
    """財務諸表の列を日付順に並べ、直近max_periods期分を古い→新しい順で返す"""
    cols = list(row.index)
    try:
        cols_sorted = sorted(cols, key=lambda c: pd.Timestamp(c))
    except Exception:
        cols_sorted = list(reversed(cols))
    return cols_sorted[-max_periods:]


def get_latest_value(row: Optional[pd.Series]) -> Optional[float]:
    """財務諸表の1行から最新の有効数値を取得"""
    if row is None:
        return None
    cols = sorted_fiscal_columns(row, max_periods=len(row.index))
    for col in reversed(cols):
        f = safe_float(row[col])
        if f is not None:
            return f
    return None


def translate_en_to_ja(text: str) -> Optional[str]:
    """英語の会社概要（Yahoo Finance）を無料エンドポイントで自然な日本語へ翻訳（失敗時はNone）"""
    cleaned = re.sub(r"\s+", " ", str(text or "")).strip()
    if not cleaned:
        return None
    # 長文になりすぎないよう文単位で約650文字以内に整理
    if len(cleaned) > 650:
        cut = cleaned[:650]
        last_dot = cut.rfind(".")
        cleaned = cut[: last_dot + 1] if last_dot > 200 else cut
    try:
        res = requests.get(
            "https://translate.googleapis.com/translate_a/single",
            params={
                "client": "gtx",
                "sl": "en",
                "tl": "ja",
                "dt": "t",
                "q": cleaned,
            },
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=10,
        )
        if res.ok:
            data = res.json()
            if isinstance(data, list) and data and isinstance(data[0], list):
                ja = "".join(
                    seg[0]
                    for seg in data[0]
                    if isinstance(seg, list) and seg and seg[0]
                ).strip()
                if ja:
                    return ja
    except Exception:
        pass
    return None


# =============================================================================
# 3. 東証（JPX）公式「東証上場銘柄一覧」の自動取得
# =============================================================================
def _discover_jpx_excel_url(session: requests.Session) -> List[str]:
    """JPX公式サイトから最新のExcelファイルURLを自動探索する"""
    urls = [JPX_EXCEL_DEFAULT_URL]
    try:
        res = session.get(JPX_PAGE_URL, timeout=15)
        if res.ok:
            matches = re.findall(r'href=["\']([^"\']*data_j\.xlsx?)["\']', res.text, flags=re.IGNORECASE)
            for m in matches:
                full = urljoin(JPX_PAGE_URL, m)
                if full not in urls:
                    urls.insert(0, full)
    except Exception:
        pass
    return urls


def fetch_jpx_stock_list(existing_cache: Dict[str, Any]) -> List[Dict[str, str]]:
    """
    東証公式Excelからプライム・スタンダード・グロースの内国株式（約3,800社）を取得。
    戻り値: [{"code": "7203", "name": "トヨタ自動車", "market": "プライム", "sector": "輸送用機器", "business": "..."}, ...]
    """
    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; PersonalStockScreener/2.0)"
    }
    session = requests.Session()
    session.headers.update(headers)

    raw_bytes: Optional[bytes] = None
    used_url = ""
    for url in _discover_jpx_excel_url(session):
        try:
            res = session.get(url, timeout=25)
            if res.ok and len(res.content) > 10000:
                raw_bytes = res.content
                used_url = url
                break
        except Exception as e:
            print(f"  ⚠️ JPX取得リトライ ({url}): {e}")

    records_by_code: Dict[str, Dict[str, str]] = {}

    if raw_bytes is not None:
        df = None
        engines = ["xlrd", "openpyxl"] if used_url.lower().endswith(".xls") else ["openpyxl", "xlrd"]
        for eng in engines:
            try:
                df = pd.read_excel(io.BytesIO(raw_bytes), engine=eng)
                break
            except Exception:
                continue

        if df is not None and not df.empty:
            cols = list(df.columns)
            code_col = next((c for c in cols if "コード" in str(c)), None)
            name_col = next((c for c in cols if "銘柄名" in str(c)), None)
            market_col = next((c for c in cols if "市場" in str(c)), None)
            sec33_col = next((c for c in cols if "33業種区分" in str(c)), None)

            if code_col and name_col and market_col:
                for _, row in df.iterrows():
                    m_raw = str(row[market_col]).strip()
                    if "内国株式" not in m_raw:
                        continue
                    if "プライム" in m_raw:
                        market = "プライム"
                    elif "スタンダード" in m_raw:
                        market = "スタンダード"
                    elif "グロース" in m_raw:
                        market = "グロース"
                    else:
                        continue

                    raw_code = str(row[code_col]).strip()
                    if raw_code.endswith(".0"):
                        raw_code = raw_code[:-2]
                    code = raw_code.upper()
                    if not re.match(r"^[0-9][0-9A-Z]{3}$", code):
                        continue

                    name = str(row[name_col]).strip()
                    sector = str(row[sec33_col]).strip() if sec33_col else "その他"
                    if not sector or sector in ("-", "nan", "None"):
                        sector = "その他"

                    if code in PRIORITY_BUSINESS_NOTES:
                        _, _, _, biz = PRIORITY_BUSINESS_NOTES[code]
                    else:
                        biz = f"東証{market}市場・{sector}の上場企業です。詳しい事業内容や最新ニュースは下の外部リンクから確認できます。"

                    records_by_code[code] = {
                        "code": code,
                        "name": name,
                        "market": market,
                        "sector": sector,
                        "business": biz,
                    }
                print(f"🏛️ 東証公式リストから {len(records_by_code)} 社を取得しました（プライム/スタンダード/グロース）")

    # 万が一JPXが一時メンテナンス等で取得できなかった場合の安全フォールバック
    if not records_by_code:
        print("⚠️ 東証公式Excelの取得に失敗したため、キャッシュ＆代表銘柄リストで継続します")
        for code, (name, market, sector, biz) in PRIORITY_BUSINESS_NOTES.items():
            records_by_code[code] = {
                "code": code,
                "name": name,
                "market": market,
                "sector": sector,
                "business": biz,
            }
        for code, cached in existing_cache.items():
            if code not in records_by_code and isinstance(cached, dict):
                records_by_code[code] = {
                    "code": code,
                    "name": str(cached.get("name") or f"銘柄 {code}"),
                    "market": str(cached.get("market") or "プライム"),
                    "sector": str(cached.get("sector") or "その他"),
                    "business": str(cached.get("business") or "東証上場企業です。"),
                }

    # 並び順：代表30社 → グロース → スタンダード → プライム（小型株を優先収集）
    market_rank = {"グロース": 1, "スタンダード": 2, "プライム": 3}
    priority_order = {c: idx for idx, c in enumerate(PRIORITY_BUSINESS_NOTES.keys())}

    ordered = sorted(
        records_by_code.values(),
        key=lambda r: (
            0 if r["code"] in priority_order else 1,
            priority_order.get(r["code"], 9999),
            market_rank.get(r["market"], 9),
            r["code"],
        ),
    )
    return ordered


# =============================================================================
# 4. 株価バッチ取得（yfinance 0.2.50〜1.8+ / pandas 2〜3 完全対応）
# =============================================================================
def normalize_ohlcv_df(sub: Optional[pd.DataFrame]) -> Optional[pd.DataFrame]:
    """1銘柄分のOHLCV DataFrameをフラットな列構造（Open/High/Low/Close/Volume）に正規化"""
    if sub is None or not isinstance(sub, pd.DataFrame) or sub.empty:
        return None
    df = sub.copy()
    if isinstance(df.columns, pd.MultiIndex):
        ohlcv_names = {"Open", "High", "Low", "Close", "Volume"}
        if set(df.columns.get_level_values(0)) & ohlcv_names:
            df.columns = df.columns.get_level_values(0)
        else:
            df.columns = df.columns.get_level_values(-1)
    df = df.loc[:, ~df.columns.duplicated()]
    required = {"Open", "High", "Low", "Close", "Volume"}
    if not required.issubset(set(df.columns)):
        return None
    df = df[["Open", "High", "Low", "Close", "Volume"]].dropna(subset=["Close"])
    return df if not df.empty else None


def download_price_history_batches(codes: List[str], chunk_size: int = 100) -> Dict[str, pd.DataFrame]:
    """yfinanceで18ヶ月分の日足データを100社ずつ高速ダウンロード"""
    price_map: Dict[str, pd.DataFrame] = {}
    total = len(codes)

    for start in range(0, total, chunk_size):
        chunk = codes[start : start + chunk_size]
        tickers_str = " ".join([f"{c}.T" for c in chunk])
        end_idx = min(start + chunk_size, total)
        print(f"📈 株価データ取得中... ({start + 1}〜{end_idx} / {total}社)")
        try:
            df = yf.download(
                tickers=tickers_str,
                period="18mo",
                interval="1d",
                group_by="ticker",
                auto_adjust=True,
                threads=True,
                progress=False,
            )
            if df is None or df.empty:
                time.sleep(0.5)
                continue

            if isinstance(df.columns, pd.MultiIndex):
                lvl0 = set(df.columns.get_level_values(0))
                lvl1 = set(df.columns.get_level_values(1))
                for c in chunk:
                    sym = f"{c}.T"
                    sub = None
                    if sym in lvl0:
                        sub = df[sym]
                    elif sym in lvl1:
                        sub = df.xs(sym, axis=1, level=1)
                    norm = normalize_ohlcv_df(sub)
                    if norm is not None:
                        price_map[c] = norm
            elif len(chunk) == 1:
                norm = normalize_ohlcv_df(df)
                if norm is not None:
                    price_map[chunk[0]] = norm
        except Exception as e:
            print(f"  ⚠️ バッチ取得で一部エラー ({start + 1}〜{end_idx}): {e}")

        time.sleep(0.4)

    return price_map


def detect_bounce_indices(candles_df: pd.DataFrame) -> List[int]:
    """直近60営業日の中で、200日線付近（-1.5%〜+2.5%）にタッチして反発した日を最大3個検出"""
    bounces: List[int] = []
    n = len(candles_df)
    if n < 10:
        return bounces

    lows = candles_df["Low"].to_numpy()
    closes = candles_df["Close"].to_numpy()
    ma200s = candles_df["MA200"].to_numpy()

    for i in range(4, n - 4):
        m = safe_float(ma200s[i])
        low_i = safe_float(lows[i])
        close_i = safe_float(closes[i])
        if m is None or m <= 0 or low_i is None or close_i is None:
            continue
        dist = (low_i - m) / m
        if -0.015 <= dist <= 0.025 and close_i >= m * 0.99:
            future_vals = [safe_float(x) for x in closes[i + 1 : min(n, i + 5)]]
            future_vals = [x for x in future_vals if x is not None]
            if future_vals and max(future_vals) >= close_i * 1.02:
                if not bounces or (i - bounces[-1] >= 10):
                    bounces.append(i)
    return bounces[-3:]


def compute_technicals(hist_df: pd.DataFrame) -> Optional[Dict[str, Any]]:
    """1銘柄分のテクニカル指標と直近60営業日ローソク足を算出"""
    if hist_df is None or len(hist_df) < 30:
        return None

    df = hist_df.copy()
    # 上場間もないIPO小型株も拾えるよう最小30日から移動平均を計算
    df["MA200"] = df["Close"].rolling(window=200, min_periods=min(len(df), 30)).mean()
    df["RSI14"] = compute_rsi_series(df["Close"], 14)

    latest = df.iloc[-1]
    prev = df.iloc[-2] if len(df) >= 2 else latest

    price = safe_float(latest["Close"])
    prev_close = safe_float(prev["Close"])
    ma200 = safe_float(latest["MA200"])
    rsi = safe_float(latest["RSI14"])
    volume = safe_float(latest["Volume"]) or 0.0

    if price is None or price <= 0 or ma200 is None or ma200 <= 0:
        return None

    change_pct = ((price - prev_close) / prev_close * 100.0) if (prev_close and prev_close > 0) else 0.0
    ma200_diff_pct = (price - ma200) / ma200 * 100.0
    rsi_val = rsi if rsi is not None else 50.0

    avg_vol_20 = safe_float(df["Volume"].tail(20).mean())
    vol_ratio = (volume / avg_vol_20) if (avg_vol_20 and avg_vol_20 > 0) else 1.0

    # 直近60営業日ローソク足配列: [日付, 始, 高, 安, 終, 200日線, 出来高, RSI]
    recent60 = df.tail(60).reset_index()
    has_date_col = "Date" in recent60.columns
    candles: List[List[Any]] = []
    for _, row in recent60.iterrows():
        dt = row["Date"] if has_date_col else row.iloc[0]
        dt_str = f"{dt.month}/{dt.day}" if hasattr(dt, "month") else str(dt)[5:10]
        o_v = safe_float(row["Open"]) or price
        h_v = safe_float(row["High"]) or price
        l_v = safe_float(row["Low"]) or price
        c_v = safe_float(row["Close"]) or price
        m_v = safe_float(row["MA200"]) or ma200
        v_v = int(safe_float(row["Volume"]) or 0)
        r_v = int(round(safe_float(row["RSI14"]) or rsi_val))
        candles.append([
            dt_str,
            round(o_v, 1),
            round(h_v, 1),
            round(l_v, 1),
            round(c_v, 1),
            round(m_v, 1),
            v_v,
            r_v,
        ])

    bounce_indices = detect_bounce_indices(recent60)

    return {
        "price": round(price, 1),
        "changePct": round(change_pct, 2),
        "ma200": round(ma200, 1),
        "ma200DiffPct": round(ma200_diff_pct, 1),
        "rsi": int(round(rsi_val)),
        "volume": int(round(volume)),
        "volRatio": round(vol_ratio, 2),
        "candles": candles,
        "bounceIndices": bounce_indices,
    }


# =============================================================================
# 5. 財務データ取得（キャッシュ対応・レート制限に優しい並列取得）
# =============================================================================
def fetch_single_fundamentals(code: str, latest_price: float, today_str: str) -> Optional[Dict[str, Any]]:
    """1銘柄分の財務諸表・バリュエーションをyfinanceから取得してキャッシュ形式にまとめる"""
    time.sleep(0.25)
    t = yf.Ticker(f"{code}.T")
    info: Dict[str, Any] = {}
    income_stmt = pd.DataFrame()
    balance_sheet = pd.DataFrame()
    cashflow = pd.DataFrame()

    try:
        info = t.info or {}
    except Exception:
        info = {}

    try:
        income_stmt = t.income_stmt
    except Exception:
        income_stmt = pd.DataFrame()

    try:
        balance_sheet = t.balance_sheet
    except Exception:
        balance_sheet = pd.DataFrame()

    try:
        cashflow = t.cashflow
    except Exception:
        cashflow = pd.DataFrame()

    # 何も取れなかった場合（一時エラー等）はNoneを返して次回再挑戦
    if not info and income_stmt.empty and balance_sheet.empty and cashflow.empty:
        return None

    shares = safe_float(info.get("sharesOutstanding"))
    market_cap = safe_float(info.get("marketCap"))
    if (market_cap is None or market_cap <= 0) and shares and shares > 0:
        market_cap = shares * latest_price
    if (shares is None or shares <= 0) and market_cap and market_cap > 0 and latest_price > 0:
        shares = market_cap / latest_price

    # 貸借対照表
    equity_row = find_df_row(
        balance_sheet,
        ["Stockholders Equity", "Common Stock Equity", "Total Equity Gross Minority Interest"],
    )
    assets_row = find_df_row(balance_sheet, ["Total Assets"])
    curr_assets_row = find_df_row(balance_sheet, ["Current Assets", "Total Current Assets"])
    curr_liab_row = find_df_row(balance_sheet, ["Current Liabilities", "Total Current Liabilities"])
    cash_row = find_df_row(
        balance_sheet,
        ["Cash Cash Equivalents And Short Term Investments", "Cash And Cash Equivalents"],
    )
    debt_row = find_df_row(balance_sheet, ["Total Debt"])

    equity = get_latest_value(equity_row)
    assets = get_latest_value(assets_row)
    curr_assets = get_latest_value(curr_assets_row)
    curr_liab = get_latest_value(curr_liab_row)
    cash_val = get_latest_value(cash_row)
    if cash_val is None:
        cash_val = safe_float(info.get("totalCash"))
    debt_val = get_latest_value(debt_row)
    if debt_val is None:
        debt_val = safe_float(info.get("totalDebt")) or 0.0

    equity_ratio = (
        round((equity / assets) * 100.0, 1)
        if (equity is not None and assets is not None and assets > 0)
        else None
    )

    current_ratio: Optional[float] = None
    if curr_assets is not None and curr_liab is not None and curr_liab > 0:
        current_ratio = round((curr_assets / curr_liab) * 100.0, 0)
    else:
        info_cr = safe_float(info.get("currentRatio"))
        if info_cr is not None and info_cr > 0:
            current_ratio = round(info_cr * 100.0, 0)

    cash_minus_debt: Optional[float] = None
    if cash_val is not None:
        cash_minus_debt = cash_val - debt_val

    # 損益計算書（最大4期・億円）
    rev_row = find_df_row(income_stmt, ["Total Revenue", "Operating Revenue"])
    op_row = find_df_row(income_stmt, ["Operating Income", "EBIT", "Net Income"])
    ni_row = find_df_row(income_stmt, ["Net Income", "Net Income Common Stockholders"])

    years: List[str] = []
    rev_hist: List[float] = []
    op_hist: List[float] = []
    latest_revenue_yen: Optional[float] = None
    if rev_row is not None:
        for col in sorted_fiscal_columns(rev_row, max_periods=4):
            r_val = safe_float(rev_row[col])
            o_val = safe_float(op_row[col]) if (op_row is not None and col in op_row.index) else None
            if r_val is not None:
                yr_label = f"{str(col.year)[2:]}/{col.month}" if hasattr(col, "year") else str(col)[:7]
                years.append(yr_label)
                rev_hist.append(round(r_val / 1e8, 1))
                op_hist.append(round(o_val / 1e8, 1) if o_val is not None else 0.0)
                latest_revenue_yen = r_val

    if latest_revenue_yen is None:
        latest_revenue_yen = safe_float(info.get("totalRevenue"))

    sales_growth_pct: Optional[float] = None
    sales_growth_3y10 = False
    if len(rev_hist) >= 2 and rev_hist[-2] > 0:
        sales_growth_pct = round(((rev_hist[-1] - rev_hist[-2]) / rev_hist[-2]) * 100.0, 1)
        yoy_rates = []
        for idx in range(1, len(rev_hist)):
            if rev_hist[idx - 1] > 0:
                yoy_rates.append(((rev_hist[idx] - rev_hist[idx - 1]) / rev_hist[idx - 1]) * 100.0)
        if len(yoy_rates) >= 2 and all(r > 10.0 for r in yoy_rates[-3:]):
            sales_growth_3y10 = True
    else:
        info_rg = safe_float(info.get("revenueGrowth"))
        if info_rg is not None:
            sales_growth_pct = round(info_rg * 100.0, 1)

    # キャッシュフロー計算書（最大3期・億円）
    ocf_row = find_df_row(cashflow, ["Operating Cash Flow", "Cash Flow From Continuing Operating Activities"])
    icf_row = find_df_row(cashflow, ["Investing Cash Flow", "Cash Flow From Continuing Investing Activities"])
    fcf_row = find_df_row(cashflow, ["Free Cash Flow"])

    cf_hist: List[Dict[str, Any]] = []
    if ocf_row is not None:
        for col in sorted_fiscal_columns(ocf_row, max_periods=3):
            ocf_v = safe_float(ocf_row[col])
            icf_v = safe_float(icf_row[col]) if (icf_row is not None and col in icf_row.index) else 0.0
            fcf_v = safe_float(fcf_row[col]) if (fcf_row is not None and col in fcf_row.index) else None
            if ocf_v is not None:
                icf_clean = icf_v if icf_v is not None else 0.0
                if fcf_v is None:
                    fcf_v = ocf_v + icf_clean
                yr_label = f"{str(col.year)[2:]}/{col.month}" if hasattr(col, "year") else str(col)[:7]
                cf_hist.append({
                    "year": yr_label,
                    "ocf": round(ocf_v / 1e8, 1),
                    "icf": round(icf_clean / 1e8, 1),
                    "fcf": round(fcf_v / 1e8, 1),
                })

    if cf_hist:
        ocf_positive = cf_hist[-1]["ocf"] > 0
        fcf_positive = cf_hist[-1]["fcf"] > 0
    else:
        info_ocf = safe_float(info.get("operatingCashflow"))
        info_fcf = safe_float(info.get("freeCashflow"))
        ocf_positive = info_ocf is not None and info_ocf > 0
        fcf_positive = info_fcf is not None and info_fcf > 0

    # ROE・ROA・PER・PSR・配当
    roe_raw = safe_float(info.get("returnOnEquity"))
    roe = round(roe_raw * 100.0, 1) if roe_raw is not None else None
    ni_val = get_latest_value(ni_row)
    if roe is None and equity is not None and equity > 0 and ni_val is not None:
        roe = round((ni_val / equity) * 100.0, 1)

    roa_raw = safe_float(info.get("returnOnAssets"))
    roa = round(roa_raw * 100.0, 1) if roa_raw is not None else None

    psr_raw = safe_float(info.get("priceToSalesTrailing12Months"))
    psr = round(psr_raw, 2) if (psr_raw is not None and 0 < psr_raw < 500) else None

    per_raw = safe_float(info.get("forwardPE")) or safe_float(info.get("trailingPE"))
    per = round(per_raw, 1) if (per_raw is not None and 0 < per_raw < 500) else None

    div_rate = safe_float(info.get("dividendRate"))
    if div_rate is not None and div_rate < 0:
        div_rate = None

    dividend_yield = 0.0
    trailing_dy = safe_float(info.get("trailingAnnualDividendYield"))
    raw_dy = safe_float(info.get("dividendYield"))
    if div_rate is not None and latest_price > 0:
        cand = round((div_rate / latest_price) * 100.0, 2)
        if 0.0 <= cand <= 15.0:
            dividend_yield = cand
        elif trailing_dy is not None and 0.0 <= trailing_dy <= 0.15:
            dividend_yield = round(trailing_dy * 100.0, 2)
    elif trailing_dy is not None and 0.0 <= trailing_dy <= 0.15:
        dividend_yield = round(trailing_dy * 100.0, 2)
    elif raw_dy is not None and raw_dy > 0:
        if raw_dy < 0.25:
            dividend_yield = round(raw_dy * 100.0, 2)
        elif raw_dy <= 15.0:
            dividend_yield = round(raw_dy, 2)

    # 会社概要（事業内容）・公式ホームページ・IRページ・従業員数を取得して日本語化
    raw_summary = str(info.get("longBusinessSummary") or "").strip()
    business_ja = translate_en_to_ja(raw_summary) if raw_summary else None
    business_summary = business_ja or (raw_summary if raw_summary else None)

    website = normalize_website_url(info.get("website"))
    ir_website = normalize_website_url(info.get("irWebsite"))
    if not website and ir_website:
        website = ir_website

    emp_raw = safe_float(info.get("fullTimeEmployees"))
    employees = int(round(emp_raw)) if (emp_raw is not None and emp_raw > 0) else None

    return {
        "fetchedAt": today_str,
        "sharesOutstanding": shares,
        "marketCap": market_cap,
        "latestRevenue": latest_revenue_yen,
        "latestNetIncome": ni_val,
        "cashMinusDebt": cash_minus_debt,
        "equityRatio": equity_ratio,
        "currentRatio": current_ratio,
        "roe": roe,
        "roa": roa,
        "psr": psr,
        "per": per,
        "dividendRate": div_rate,
        "dividendYield": dividend_yield,
        "salesGrowthPct": sales_growth_pct,
        "salesGrowth3y10": sales_growth_3y10,
        "ocfPositive": ocf_positive,
        "fcfPositive": fcf_positive,
        "years": years,
        "revenueHistory": rev_hist,
        "opProfitHistory": op_hist,
        "cfHistory": cf_hist,
        "business": business_summary,
        "businessTranslated": bool(business_ja),
        "website": website,
        "irWebsite": ir_website,
        "employees": employees,
        "profileChecked": True,
    }


# =============================================================================
# 6. シグナル判定・スコア計算・最終レコード組み立て
# =============================================================================
def classify_signal_and_reason(
    ma200: float,
    ma200_diff_pct: float,
    rsi: float,
    dividend_yield: float,
    market_cap_oku: Optional[float],
    sales_growth_3y10: bool,
) -> Tuple[str, str]:
    """200日線とRSIから初心者向けシグナルと1行のやさしい日本語理由を生成"""
    mcap_note = (
        f"時価総額{int(round(market_cap_oku))}億円の小型株が、"
        if (market_cap_oku is not None and 0 < market_cap_oku <= 300)
        else ""
    )

    if ma200_diff_pct < 0:
        return (
            "danger",
            f"株価が過去1年の平均（200日線：{int(round(ma200)):,}円）より {ma200_diff_pct:.1f}% 下回って下落中。200日線を超えて上がり調子に戻るまで見送りが安全です。",
        )

    if rsi >= 70:
        return (
            "overheated",
            f"人気が集中して温度計（RSI）が {int(round(rsi))} の過熱ゾーンに入っています。今は高値づかみになりやすいため、少し冷めて下がるのを待ちましょう。",
        )

    if rsi <= 30:
        return (
            "oversold",
            f"{mcap_note}長い目では上がり調子なのに、直近で売られすぎて温度計（RSI）が {int(round(rsi))} のバーゲン圏に！200日線のすぐ上（+{ma200_diff_pct:.1f}%）で反発を狙いたい水準です。",
        )

    if ma200_diff_pct <= 5.0 or rsi <= 35:
        extra = ""
        if sales_growth_3y10:
            extra = "連続高成長の注目株が、"
        elif dividend_yield >= 3.5:
            extra = f"配当利回り{dividend_yield:.1f}%の高配当株が、"
        return (
            "buy_dip",
            f"{mcap_note}{extra}長い目で見ると上がり調子なのに、いま200日線まであと +{ma200_diff_pct:.1f}% の一時的な値下げゾーン！反発を狙いやすい好タイミングです。",
        )

    wait_price = int(round(ma200 * 1.02))
    return (
        "wait",
        f"{mcap_note}上がり調子で好調ですが、今は200日線より +{ma200_diff_pct:.1f}% ほど高め。焦らず {wait_price:,}円前後まで一休みして下がるのを待ち伏せしたい状態です。",
    )


def calc_recommended_score(
    signal: str,
    funda_ready: bool,
    equity_ratio: Optional[float],
    is_financial: bool,
    roe: Optional[float],
    psr: Optional[float],
    dividend_yield: float,
    net_cash_ratio: Optional[float],
    sales_growth_3y10: bool,
    ocf_positive: bool,
    market_cap_oku: Optional[float],
) -> int:
    """「今のおすすめ順」の総合スコア（10〜99）"""
    score = 48.0
    if signal == "buy_dip":
        score += 20
    elif signal == "oversold":
        score += 18
    elif signal == "wait":
        score += 6
    elif signal == "overheated":
        score -= 8
    elif signal == "danger":
        score -= 22

    if funda_ready:
        score += 4
    if ocf_positive:
        score += 8
    if is_financial or (equity_ratio is not None and equity_ratio >= 50):
        score += 7
    elif equity_ratio is not None and equity_ratio >= 40:
        score += 4

    if roe is not None:
        if roe >= 15:
            score += 8
        elif roe >= 10:
            score += 6
        elif roe >= 8:
            score += 3

    if psr is not None:
        if psr < 1.0:
            score += 7
        elif psr < 2.0:
            score += 3

    if dividend_yield >= 3.0:
        score += 5
    if net_cash_ratio is not None and net_cash_ratio >= 50:
        score += 5
    if sales_growth_3y10:
        score += 7
    if market_cap_oku is not None and 0 < market_cap_oku <= 300:
        score += 3

    return int(max(10, min(99, round(score))))


def build_summary_and_detail(
    meta: Dict[str, str],
    tech: Dict[str, Any],
    funda: Optional[Dict[str, Any]],
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """最新株価（毎日更新）と財務キャッシュを結合し、一覧用レコード＋詳細用レコードを生成"""
    code = meta["code"]
    price = tech["price"]
    is_financial = meta["sector"] in FINANCIAL_SECTORS
    funda_ready = funda is not None

    # 今日の最新株価を使ってバリュエーション指標をリアルタイム再計算
    market_cap: Optional[float] = None
    market_cap_oku: Optional[float] = None
    psr: Optional[float] = None
    per: Optional[float] = None
    net_cash_ratio: Optional[float] = None
    dividend_yield = 0.0
    equity_ratio: Optional[float] = None
    current_ratio: Optional[float] = None
    roe: Optional[float] = None
    roa: Optional[float] = None
    sales_growth_pct: Optional[float] = None
    sales_growth_3y10 = False
    ocf_positive = False
    fcf_positive = False
    years: List[str] = []
    rev_hist: List[float] = []
    op_hist: List[float] = []
    cf_hist: List[Dict[str, Any]] = []

    if funda:
        shares = safe_float(funda.get("sharesOutstanding"))
        if shares and shares > 0:
            market_cap = shares * price
        else:
            market_cap = safe_float(funda.get("marketCap"))
        if market_cap and market_cap > 0:
            market_cap_oku = round(market_cap / 1e8, 1)

        latest_rev = safe_float(funda.get("latestRevenue"))
        if market_cap and latest_rev and latest_rev > 0:
            calc_psr = market_cap / latest_rev
            if 0 < calc_psr < 500:
                psr = round(calc_psr, 2)
        if psr is None:
            psr = safe_float(funda.get("psr"))

        latest_ni = safe_float(funda.get("latestNetIncome"))
        per = safe_float(funda.get("per"))
        if per is None and market_cap and latest_ni and latest_ni > 0:
            calc_per = market_cap / latest_ni
            if 0 < calc_per < 500:
                per = round(calc_per, 1)

        cash_minus_debt = safe_float(funda.get("cashMinusDebt"))
        if cash_minus_debt is not None and market_cap and market_cap > 0:
            net_cash_ratio = round((cash_minus_debt / market_cap) * 100.0, 0)

        div_rate = safe_float(funda.get("dividendRate"))
        if div_rate is not None and div_rate >= 0 and price > 0:
            cand = round((div_rate / price) * 100.0, 2)
            if 0.0 <= cand <= 15.0:
                dividend_yield = cand
            else:
                dividend_yield = safe_float(funda.get("dividendYield")) or 0.0
        else:
            dividend_yield = safe_float(funda.get("dividendYield")) or 0.0

        equity_ratio = safe_float(funda.get("equityRatio"))
        current_ratio = safe_float(funda.get("currentRatio"))
        roe = safe_float(funda.get("roe"))
        roa = safe_float(funda.get("roa"))
        sales_growth_pct = safe_float(funda.get("salesGrowthPct"))
        sales_growth_3y10 = bool(funda.get("salesGrowth3y10", False))
        ocf_positive = bool(funda.get("ocfPositive", False))
        fcf_positive = bool(funda.get("fcfPositive", False))
        years = funda.get("years") or []
        rev_hist = funda.get("revenueHistory") or []
        op_hist = funda.get("opProfitHistory") or []
        cf_hist = funda.get("cfHistory") or []

    signal, reason_line = classify_signal_and_reason(
        tech["ma200"],
        tech["ma200DiffPct"],
        tech["rsi"],
        dividend_yield,
        market_cap_oku,
        sales_growth_3y10,
    )

    recommended_score = calc_recommended_score(
        signal,
        funda_ready,
        equity_ratio,
        is_financial,
        roe,
        psr,
        dividend_yield,
        net_cash_ratio,
        sales_growth_3y10,
        ocf_positive,
        market_cap_oku,
    )

    website_url = normalize_website_url(funda.get("website")) if funda else None
    ir_website_url = normalize_website_url(funda.get("irWebsite")) if funda else None
    employees_cnt = funda.get("employees") if funda else None

    # 1. 一覧画面用の超軽量データ（約3,800社でも約1.1MBに収まる）
    summary_record = {
        "code": code,
        "name": meta["name"],
        "market": meta["market"],
        "sector": meta["sector"],
        "price": price,
        "changePct": tech["changePct"],
        "marketCapOku": market_cap_oku,
        "ma200": tech["ma200"],
        "ma200DiffPct": tech["ma200DiffPct"],
        "rsi": tech["rsi"],
        "volume": tech["volume"],
        "volRatio": tech["volRatio"],
        "signal": signal,
        "reasonLine": reason_line,
        "equityRatio": equity_ratio,
        "isFinancial": is_financial,
        "currentRatio": current_ratio,
        "roe": roe,
        "roa": roa,
        "psr": psr,
        "per": per,
        "netCashRatio": net_cash_ratio,
        "dividendYield": dividend_yield,
        "salesGrowthPct": sales_growth_pct,
        "salesGrowth3y10": sales_growth_3y10,
        "ocfPositive": ocf_positive,
        "fcfPositive": fcf_positive,
        "recommendedScore": recommended_score,
        "fundaReady": funda_ready,
        "website": website_url,
    }

    # 会社概要テキストを組み立て（代表30社はひとこと紹介＋詳細概要、その他は自動取得した日本語概要）
    funda_biz = str(funda.get("business") or "").strip() if funda else ""
    if code in PRIORITY_BUSINESS_NOTES:
        business_text = f"{meta['business']}\n{funda_biz}" if funda_biz else meta["business"]
        has_rich_overview = True
    elif funda_biz:
        business_text = funda_biz
        has_rich_overview = True
    else:
        business_text = meta["business"]
        has_rich_overview = False

    # 2. 詳細画面用のオンデマンド読み込みデータ（タップした銘柄のバケットだけ取得）
    detail_record = {
        "business": business_text,
        "hasRichOverview": has_rich_overview,
        "website": website_url,
        "irWebsite": ir_website_url,
        "employees": employees_cnt,
        "years": years,
        "revenueHistory": rev_hist,
        "opProfitHistory": op_hist,
        "cfHistory": cf_hist,
        "bounceIndices": tech["bounceIndices"],
        "candles": tech["candles"],
    }

    return summary_record, detail_record


# =============================================================================
# 7. キャッシュ読み書き＆メイン実行フロー
# =============================================================================
def load_fundamentals_cache(path: str) -> Dict[str, Any]:
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_fundamentals_cache(path: str, cache: Dict[str, Any]) -> None:
    out_dir = os.path.dirname(path)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(sanitize_for_json(cache), f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def parse_date_safe(s: Any) -> Optional[datetime]:
    if not s or not isinstance(s, str):
        return None
    try:
        return datetime.strptime(s[:10], "%Y-%m-%d")
    except Exception:
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description="東証全上場（約3,800社）データ収集スクリプト")
    parser.add_argument("--limit", type=int, default=0, help="テスト用に取得社数を制限（例: --limit 30）")
    parser.add_argument("--max-funda", type=int, default=350, help="1回の実行で財務データを更新する最大社数")
    parser.add_argument("--funda-ttl-days", type=int, default=14, help="財務キャッシュの再取得間隔（日数）")
    parser.add_argument("--workers", type=int, default=3, help="財務データ取得の同時実行数（3〜4推奨）")
    parser.add_argument("--out", type=str, default="data/stocks.json", help="一覧JSONの出力先")
    parser.add_argument("--cache", type=str, default="data/fundamentals_cache.json", help="財務キャッシュの保存先")
    parser.add_argument("--details-dir", type=str, default="data/details", help="詳細JSONバケットの出力先フォルダ")
    args = parser.parse_args()

    jst = timezone(timedelta(hours=9))
    start_ts = datetime.now(jst)
    today_str = start_ts.strftime("%Y-%m-%d")
    today_dt = datetime.strptime(today_str, "%Y-%m-%d")

    print(f"🚀 東証全上場データ収集を開始します（開始時刻：{start_ts.strftime('%Y/%m/%d %H:%M JST')}）")

    # 1. 既存の財務キャッシュを読み込む
    funda_cache = load_fundamentals_cache(args.cache)
    print(f"📦 既存の財務キャッシュ：{len(funda_cache)}社分を読み込みました")

    # 2. 東証公式の最新上場銘柄一覧を取得
    stock_list = fetch_jpx_stock_list(funda_cache)
    if args.limit and args.limit > 0:
        stock_list = stock_list[: args.limit]
    print(f"🎯 今回の処理対象：{len(stock_list)}社")

    # 3. 株価履歴をバッチでまとめて高速ダウンロード
    codes = [m["code"] for m in stock_list]
    price_map = download_price_history_batches(codes, chunk_size=100)
    print(f"✅ 株価履歴の取得完了：{len(price_map)} / {len(codes)}社")

    # 4. 全社のテクニカル指標（200日線・RSI・出来高・60日ローソク足）を先に計算
    tech_map: Dict[str, Dict[str, Any]] = {}
    for m in stock_list:
        c = m["code"]
        hist = price_map.get(c)
        if hist is not None:
            t_rec = compute_technicals(hist)
            if t_rec is not None:
                tech_map[c] = t_rec
    print(f"📐 テクニカル計算完了：{len(tech_map)}社")

    # 5. 今回財務データを更新する銘柄を優先度順に選定（最大 max_funda 社）
    #    優先順位：①未取得の代表株 → ②グロース（買いどき優先） → ③スタンダード（買いどき優先） → ④プライム（買いどき優先） → ⑤14日以上古いキャッシュ
    funda_market_priority = {"グロース": 1, "スタンダード": 2, "プライム": 3}
    missing_targets: List[Tuple[int, str]] = []
    stale_targets: List[Tuple[datetime, str]] = []

    for idx, m in enumerate(stock_list):
        c = m["code"]
        if c not in tech_map:
            continue
        cached = funda_cache.get(c)
        if not cached:
            t_rec = tech_map[c]
            is_priority = c in PRIORITY_BUSINESS_NOTES
            is_hot_timing = (t_rec["ma200DiffPct"] >= 0) and (t_rec["ma200DiffPct"] <= 5.0 or t_rec["rsi"] <= 35)
            if is_priority:
                rank = 0
            else:
                # 市場の優先度（グロース→スタンダード→プライム）を最優先し、同じ市場内では「買いどき」を先に取得
                m_prio = funda_market_priority.get(m.get("market", ""), 4)
                rank = m_prio * 2 - (1 if is_hot_timing else 0)
            missing_targets.append((rank * 100000 + idx, c))
        else:
            fetched_dt = parse_date_safe(cached.get("fetchedAt"))
            needs_profile = (not cached.get("profileChecked", False)) or ("website" not in cached)
            if needs_profile:
                # すでに財務取得済みでも会社概要・HP URLが未取得の銘柄を順次アップデート
                stale_targets.append((datetime(2001, 1, 1), c))
            elif fetched_dt is None or (today_dt - fetched_dt).days >= args.funda_ttl_days:
                stale_targets.append((fetched_dt or datetime(2000, 1, 1), c))

    missing_targets.sort(key=lambda x: x[0])
    stale_targets.sort(key=lambda x: x[0])

    refresh_queue = [c for _, c in missing_targets] + [c for _, c in stale_targets]
    if args.max_funda >= 0:
        refresh_queue = refresh_queue[: args.max_funda]

    print(f"🏦 財務データ更新対象：{len(refresh_queue)}社（未取得残り：{len(missing_targets)}社 / 更新期限超過：{len(stale_targets)}社）")

    # 6. 財務データの並列取得（途中でエラーが起きても保存できるよう安全実行）
    updated_funda_count = 0
    if refresh_queue:
        workers = max(1, min(6, args.workers))
        with ThreadPoolExecutor(max_workers=workers) as executor:
            future_to_code = {
                executor.submit(fetch_single_fundamentals, c, tech_map[c]["price"], today_str): c
                for c in refresh_queue
            }
            done_count = 0
            for fut in as_completed(future_to_code):
                c = future_to_code[fut]
                done_count += 1
                try:
                    f_rec = fut.result()
                    if f_rec is not None:
                        funda_cache[c] = f_rec
                        updated_funda_count += 1
                except Exception as e:
                    print(f"  ⚠️ {c} の財務取得スキップ: {e}")

                if done_count % 50 == 0 or done_count == len(refresh_queue):
                    print(f"  📊 財務取得進捗：{done_count} / {len(refresh_queue)}社（成功：{updated_funda_count}社）")
                    save_fundamentals_cache(args.cache, funda_cache)

    # キャッシュを必ず保存（git add が確実に通るようにする）
    save_fundamentals_cache(args.cache, funda_cache)

    # 7. 一覧用 JSON（data/stocks.json）と 詳細用バケット JSON（data/details/{2桁}.json）を生成
    summary_list: List[Dict[str, Any]] = []
    detail_buckets: Dict[str, Dict[str, Any]] = {}
    funda_ready_count = 0

    for m in stock_list:
        c = m["code"]
        t_rec = tech_map.get(c)
        if t_rec is None:
            continue
        f_rec = funda_cache.get(c)
        if f_rec is not None:
            funda_ready_count += 1
        summary_rec, detail_rec = build_summary_and_detail(m, t_rec, f_rec)
        summary_list.append(summary_rec)

        b_key = detail_bucket_key(c)
        if b_key not in detail_buckets:
            detail_buckets[b_key] = {}
        detail_buckets[b_key][c] = detail_rec

    if not summary_list:
        raise RuntimeError("銘柄データを1社も取得できませんでした。ネットワーク状況をご確認ください。")

    # 詳細バケットを書き出し
    os.makedirs(args.details_dir, exist_ok=True)
    for b_key, b_data in detail_buckets.items():
        b_path = os.path.join(args.details_dir, f"{b_key}.json")
        with open(b_path, "w", encoding="utf-8") as f:
            json.dump(sanitize_for_json(b_data), f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)

    # 一覧メインJSONを書き出し
    out_dir = os.path.dirname(args.out)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)

    now_jst = datetime.now(jst)
    payload = sanitize_for_json({
        "updatedAt": now_jst.strftime("%Y/%m/%d %H:%M JST"),
        "count": len(summary_list),
        "fundaReadyCount": funda_ready_count,
        "detailMode": "bucket2",
        "stocks": summary_list,
    })

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)

    elapsed = int((now_jst - start_ts).total_seconds())
    size_kb = os.path.getsize(args.out) / 1024.0
    print(
        f"🎉 完了！ 全 {len(summary_list)}社（財務取得済：{funda_ready_count}社）を "
        f"{args.out}（{size_kb:.0f} KB）＆ {len(detail_buckets)}個の詳細バケットに保存しました（所要時間：{elapsed}秒）"
    )


if __name__ == "__main__":
    main()