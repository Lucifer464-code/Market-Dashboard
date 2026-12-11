import yfinance as yf
import gspread
import pandas as pd
import numpy as np
import os
import csv
import re
import pickle
import requests
import difflib
import time
from zoneinfo import ZoneInfo

from kiteconnect import KiteConnect
from datetime import datetime
from dateutil.relativedelta import relativedelta
from google.oauth2.service_account import Credentials
from concurrent.futures import ThreadPoolExecutor, as_completed

# Curated sector-ETF universe (src/sector_etf_universe.py). Optional: if the
# module is missing the pipeline still runs, falling back to the etfdb-only
# list and yfinance category classification.
try:
    import sys as _sys
    _sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
    import sector_etf_universe as _sector_universe
except Exception as _e:                                    # pragma: no cover
    print(f"[WARN] sector_etf_universe unavailable ({_e}); "
          f"sector depth will be limited to the etfdb list.")
    _sector_universe = None


def _is_market_open(market: str) -> bool:
    """Return True if the given market is currently in its regular session."""
    if market == "US":
        tz      = ZoneInfo("America/New_York")
        now     = datetime.now(tz)
        open_t  = now.replace(hour=9,  minute=30, second=0, microsecond=0)
        close_t = now.replace(hour=16, minute=0,  second=0, microsecond=0)
    else:  # IN
        tz      = ZoneInfo("Asia/Kolkata")
        now     = datetime.now(tz)
        open_t  = now.replace(hour=9,  minute=15, second=0, microsecond=0)
        close_t = now.replace(hour=15, minute=30, second=0, microsecond=0)
    return now.weekday() < 5 and open_t <= now <= close_t


def _make_metadata(market: str, price_date=None):
    """
    Build (price_as_of, updated_at) strings for sheet A1/A2 metadata cells.
    market: "US", "IN", "CRYPTO", "GLOBAL", or "NAV"

    price_date: the date of the data actually written, when the caller knows
    it. Pass it for anything priced off settled closes — the label is then
    derived from the data instead of the clock.

    Why that matters: keying the label off _is_market_open alone stamped
    "(Live)" on rows that were nothing of the sort. A run at 9:22 AM IST, seven
    minutes after the NSE open, finds no daily candle for today yet and falls
    back to the previous close — so the NIFTY sheets carried Aug 13 closes
    under an "Aug 14 (Live)" header. The clock cannot tell you what the data
    is; only the data can.
    """
    ist     = ZoneInfo("Asia/Kolkata")
    now_ist = datetime.now(ist)
    updated_at = (
        f"Updated {now_ist.strftime('%b')} {now_ist.day}, {now_ist.year}"
        f"  ·  {int(now_ist.strftime('%I'))}:{now_ist.strftime('%M %p')} IST"
    )

    if market == "NAV":
        price_as_of = f"NAV as on {now_ist.strftime('%b')} {now_ist.day}, {now_ist.year}  (End of Day)"
    elif market == "CRYPTO":
        price_as_of = (
            f"Price as on {now_ist.strftime('%b')} {now_ist.day}, {now_ist.year}"
            f"  ·  {int(now_ist.strftime('%I'))}:{now_ist.strftime('%M %p')} IST"
            f"  (Live)"
        )
    elif market == "GLOBAL":
        # Mixed timezones — show (Live) only when US market is open, no (Close) label
        now = datetime.now(ZoneInfo("America/New_York"))
        if _is_market_open("US"):
            price_as_of = (
                f"Price as on {now.strftime('%b')} {now.day}, {now.year}"
                f"  ·  {int(now.strftime('%I'))}:{now.strftime('%M %p')} ET"
                f"  (Live)"
            )
        else:
            price_as_of = f"Price as on {now.strftime('%b')} {now.day}, {now.year}"
    elif price_date is not None:
        # The caller knows which session the figures came from — always prefer
        # it over the clock. The suffix still depends on whether that session
        # has finished: mid-session Kite's newest candle is today's, but it is
        # an unsettled intraday bar, so calling it a close would assert a close
        # that has not happened.
        pd_       = price_date
        tz_name   = "America/New_York" if market == "US" else "Asia/Kolkata"
        local_now = datetime.now(ZoneInfo(tz_name))
        is_today  = (pd_.year, pd_.month, pd_.day) == (
            local_now.year, local_now.month, local_now.day)

        if is_today and _is_market_open(market):
            tz_label = "ET" if market == "US" else "IST"
            price_as_of = (
                f"Price as on {pd_.strftime('%b')} {pd_.day}, {pd_.year}"
                f"  ·  {int(local_now.strftime('%I'))}:{local_now.strftime('%M %p')} {tz_label}"
                f"  (Live)"
            )
        else:
            price_as_of = f"Price as on {pd_.strftime('%b')} {pd_.day}, {pd_.year}  (Close)"
    elif _is_market_open(market):
        tz_name  = "America/New_York" if market == "US" else "Asia/Kolkata"
        tz_label = "ET" if market == "US" else "IST"
        now      = datetime.now(ZoneInfo(tz_name))
        price_as_of = (
            f"Price as on {now.strftime('%b')} {now.day}, {now.year}"
            f"  ·  {int(now.strftime('%I'))}:{now.strftime('%M %p')} {tz_label}"
            f"  (Live)"
        )
    else:
        tz_name = "America/New_York" if market == "US" else "Asia/Kolkata"
        now     = datetime.now(ZoneInfo(tz_name))
        price_as_of = f"Price as on {now.strftime('%b')} {now.day}, {now.year}  (Close)"

    return price_as_of, updated_at


# ======================================================
# CONFIGURATION
# ======================================================

class Config:
    SHEET_ID = "1uJoD2JRvzRpn2KHJa80aZADQ2DfRwm2qbZKMuv0PKBM"
    from zerodha import api_key as ZERODHA_API_KEY  # local, gitignored: keeps the key out of the repo
    SERVICE_FILE = "service_account.json"
    ZERODHA_TOKEN_FILE = "zerodha_access_token.txt"


# ======================================================
# GOOGLE SHEETS CLIENT
# ======================================================

class GoogleSheetClient:

    SCOPES = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ]

    def __init__(self, config: Config):
        creds = Credentials.from_service_account_file(
            config.SERVICE_FILE,
            scopes=self.SCOPES,
        )
        self.client = gspread.authorize(creds)
        self.sheet_id = config.SHEET_ID

    def get_worksheet(self, name):
        return self.client.open_by_key(self.sheet_id).worksheet(name)

    def batch_update(self, worksheet, updates):
        if updates:
            worksheet.batch_update(updates)


# ======================================================
# RETURN CALCULATOR
# ======================================================

class ReturnCalculator:

    @staticmethod
    def last_confirmed_close(series):
        """
        Return the last available price from the series.
        During market hours this is the live intraday price; outside hours it
        is the most recent confirmed close. yf.download() includes today's
        live candle when the market is open, so s.iloc[-1] is always correct.
        """
        s = series.dropna()
        if s.empty:
            return None
        return float(s.iloc[-1])

    @staticmethod
    def clean(values):
        cleaned = []
        for v in values:
            if isinstance(v, (float, np.floating)):
                if np.isnan(v) or np.isinf(v):
                    cleaned.append("NA")
                else:
                    cleaned.append(round(float(v), 2))
            else:
                cleaned.append(v)
        return cleaned

    @staticmethod
    def calculate(close_series, current_price, open_series=None):

        if close_series is None or close_series.empty or current_price is None:
            return ["NA"] * 8

        close_series = close_series.dropna().sort_index()

        # Strip timezone and force to datetime64[ns] to avoid comparison errors
        idx = close_series.index
        if hasattr(idx, "tz") and idx.tz is not None:
            idx_naive = pd.to_datetime(idx.tz_localize(None))
        else:
            idx_naive = pd.to_datetime(idx)
        s_naive = pd.Series(close_series.values, index=idx_naive)

        today = pd.Timestamp.now().normalize()

        def price_at(target_date):
            target = pd.Timestamp(target_date)
            # History starts after the target: not listed yet, so no return
            # (stepping forward made a 2025 IPO show a 3Y return). 5 days of
            # slack keeps a weekend/holiday target just before day one.
            if s_naive.index[0] - target > pd.Timedelta(days=5):
                return None
            # For historical lookbacks: step forward to next trading day (matches Google Finance)
            # but only look within the historical data, not beyond the last available date
            eligible_fwd = s_naive[(s_naive.index >= target) & (s_naive.index <= s_naive.index[-1])]
            if not eligible_fwd.empty:
                return eligible_fwd.iloc[0]
            # Fallback: step backward
            eligible_bwd = s_naive[s_naive.index <= target]
            if eligible_bwd.empty:
                return None
            return eligible_bwd.iloc[-1]

        # Where does current_price sit relative to the series?
        #   - If the series' last row is dated today, current_price (live LTP or
        #     today's close) represents that same row, so the most recent
        #     CONFIRMED close — the base for a 1D return — is s_naive[-2].
        #   - If the series' last row predates today (EOD: current_price == the
        #     last confirmed close), the base is again s_naive[-2].
        #   In both cases "n trading days ago" = iloc[-1 - n].
        #   - Only when the market is open AND the series does NOT yet contain a
        #     today candle is the live price one step beyond the series; then the
        #     last row is itself "1 trading day ago" (anchor shifted forward).
        # A date check is reliable; comparing current_price to the last close is
        # not (a live LTP rarely equals the candle close in either case).
        last_idx = len(s_naive) - 1
        last_row_is_today = (last_idx >= 0 and idx_naive[-1].normalize() == today)
        price_beyond_series = (last_idx >= 0 and not last_row_is_today
                               and current_price != float(s_naive.iloc[-1]))

        def price_n_trading_days_ago(n):
            target_idx = (last_idx - n + 1) if price_beyond_series else (last_idx - n)
            if target_idx < 0 or last_idx < 0:
                return None
            return float(s_naive.iloc[target_idx])

        def ret(target_date):
            past_price = price_at(target_date)
            if past_price is None or past_price == 0:
                return "NA"
            return (current_price / past_price - 1) * 100

        def ret_by_trading_days(n):
            past_price = price_n_trading_days_ago(n)
            if past_price is None or past_price == 0:
                return "NA"
            return (current_price / past_price - 1) * 100

        return [
            current_price,
            ret_by_trading_days(1),
            ret_by_trading_days(5),
            ret(today - pd.DateOffset(months=1)),
            ret(today - pd.DateOffset(months=3)),
            ret(today - pd.DateOffset(months=6)),
            ret(today - pd.DateOffset(years=1)),
            ret(today - pd.DateOffset(years=3)),
        ]


# ======================================================
# YFINANCE CLOSE EXTRACTION HELPER
# ======================================================

def _extract_close(data, symbol, symbols):
    """
    Extract a Close price Series from a yf.download() result.

    Handles two MultiIndex layouts produced by different yfinance versions:
      - Newer yfinance (≥ 0.2.38): level0 = price field ("Close", "Open"…),
        level1 = ticker  →  data["Close"][ticker]
      - Older yfinance with group_by="ticker": level0 = ticker, level1 = price
        field  →  data[ticker]["Close"]
      - Flat DataFrame (single-ticker, some versions): data["Close"]

    Returns a pd.Series or None.
    """
    if data is None or (hasattr(data, "empty") and data.empty):
        return None
    try:
        if isinstance(data.columns, pd.MultiIndex):
            level0 = data.columns.get_level_values(0).unique().tolist()
            level1 = data.columns.get_level_values(1).unique().tolist()

            # Newer yfinance: level0 = price field, level1 = ticker
            if "Close" in level0:
                if symbol in level1:
                    return _adjust_for_unrecorded_splits(data["Close"][symbol].dropna())
                if len(level1) == 1:
                    return _adjust_for_unrecorded_splits(data["Close"][level1[0]].dropna())

            # Older yfinance (group_by="ticker"): level0 = ticker, level1 = price field
            if symbol in level0:
                return _adjust_for_unrecorded_splits(data[symbol]["Close"].dropna())
            if len(level0) == 1:
                return _adjust_for_unrecorded_splits(data[level0[0]]["Close"].dropna())
        else:
            # Flat DataFrame (single-ticker in some yfinance versions)
            if "Close" in data.columns:
                return _adjust_for_unrecorded_splits(data["Close"].dropna())
    except Exception:
        pass
    return None


def _adjust_for_unrecorded_splits(close_series, threshold=3.0):
    """
    Fix reverse stock splits that Yahoo Finance hasn't recorded.
    Detects day-over-day price jumps >= threshold (default 3x) and scales
    all prices before that date by the same factor, making the series
    consistent with the post-split price.
    """
    s = close_series.copy().sort_index()
    ratios = s / s.shift(1)
    for date, ratio in ratios[ratios >= threshold].items():
        s[s.index < date] *= ratio
    return s


# ======================================================
# YAHOO DATA ENGINE
# ======================================================

class YahooDataEngine:

    def __init__(self, sheet_client: GoogleSheetClient):
        self.sheet_client = sheet_client

    def update_sheet(self, sheet_name, ticker_range, start_row, output_start_col, market="US"):

        print(f"Updating {sheet_name}...")

        worksheet = self.sheet_client.get_worksheet(sheet_name)
        rows = worksheet.get(ticker_range)

        tickers = []
        row_pointer = start_row

        for r in rows:
            symbol = r[0].strip() if r else ""
            if symbol:
                tickers.append((symbol, row_pointer))
            row_pointer += 1

        if not tickers:
            return

        symbols = [t[0] for t in tickers]

        end_date   = datetime.now()
        start_date = end_date - relativedelta(years=4)

        # Retry the batch download — a single transient yfinance failure would
        # otherwise return empty and stamp NA across the whole sheet.
        data = None
        for attempt in range(3):
            try:
                data = yf.download(
                    symbols,
                    start       = start_date,
                    auto_adjust = True,
                    progress    = False,
                )
                if data is not None and not data.empty:
                    break
            except Exception as e:
                print(f"  [WARN] {sheet_name} download attempt {attempt + 1} failed: {e}")
            if attempt < 2:
                time.sleep(2 * (attempt + 1))

        # If the batch ultimately failed/empty, skip the write so we don't
        # wipe the sheet with NA — leave the prior values in place.
        if data is None or data.empty:
            print(f"  [SKIP] {sheet_name}: yfinance returned no data after retries; "
                  f"leaving existing values.")
            return

        start_col_index = ord(output_start_col) - ord("A")
        end_col_letter  = chr(start_col_index + 7 + ord("A"))

        updates = []

        for symbol, sheet_row in tickers:
            try:
                close_series = _extract_close(data, symbol, symbols)
                if close_series is None or close_series.empty:
                    raise ValueError(f"no data for {symbol}")
                current_price = ReturnCalculator.last_confirmed_close(close_series)
                returns       = ReturnCalculator.calculate(close_series, current_price)
            except Exception as e:
                print(f"  [WARN] {symbol} price fetch failed: {e}")
                returns = ["NA"] * 8

            returns = ReturnCalculator.clean(returns)

            updates.append({
                "range":  f"{output_start_col}{sheet_row}:{end_col_letter}{sheet_row}",
                "values": [returns],
            })

        self.sheet_client.batch_update(worksheet, updates)

        # Sort by 5D performance (descending) — skip for some sheets
        if sheet_name not in ("ETFs India", "Crypto"):
            five_d_col = start_col_index + 3  # 1-based column of 5D return
            end_data_row = start_row + len(tickers) - 1
            worksheet.sort((five_d_col, 'des'), range=f"A{start_row}:{end_col_letter}{end_data_row}")

        price_as_of, updated_at = _make_metadata(market)
        self.sheet_client.batch_update(worksheet, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])

        print(f"{sheet_name} updated OK\n")

    # ── NIFTY 500 Momentum 50 ────────────────────────────────

    def update_nifty_momentum_50(self):
        """
        Fetch NIFTY 500 Momentum 50 return data.

        Reads the consolidated company list from O5 downward (the raw Screener
        import in C–L is paginated with interleaved headers/footers; O is the
        clean, de-duplicated list), reverse-looks-up NSE tickers via
        ticker_names.csv, then writes the 7 trailing returns per stock:
            R–X : 1D, 5D, 1M, 3M, 6M, 1Y, 3Y returns (%)
        Market cap, P/E and CMP are sourced externally (cols C–L / O–Q) and
        are NOT written here. Row order preserved as the momentum ranking.
        """
        sheet_name = "NIFTY500Moment.50"
        print(f"Updating {sheet_name}...")

        worksheet = self.sheet_client.get_worksheet(sheet_name)
        # O column is the clean company list; read a generous range and stop at
        # the first blank so we adapt to however many constituents are present.
        name_rows = worksheet.get("O5:O60")

        name_to_ticker = self._load_name_to_ticker()

        resolved = []  # [(sheet_row, ticker)]
        for i, r in enumerate(name_rows):
            name = r[0].strip() if r else ""
            if not name:
                break   # blank row = end of list
            ticker = self._resolve_indian_ticker(name, name_to_ticker)
            resolved.append((5 + i, ticker))
            if not ticker:
                print(f"  [WARN] No ticker match for '{name}'")

        # Default NA for all rows (overwritten below where data is fetched).
        # 7 returns per row: 1D, 5D, 1M, 3M, 6M, 1Y, 3Y (cols R:X).
        return_values = {row: ["NA"] * 7 for row, _ in resolved}

        tickers_with_rows = [(t + ".NS", r) for r, t in resolved if t]

        if tickers_with_rows:
            symbols = [t[0] for t in tickers_with_rows]

            # Price history (batch download)
            end_date   = datetime.now()
            start_date = end_date - relativedelta(years=4)
            price_data = yf.download(
                symbols,
                start       = start_date,
                auto_adjust = True,
                progress    = False,
            )

            for symbol, sheet_row in tickers_with_rows:
                try:
                    close_series = _extract_close(price_data, symbol, symbols)
                    if close_series is None or close_series.empty:
                        raise ValueError(f"no price data for {symbol}")
                    current_price = ReturnCalculator.last_confirmed_close(close_series)
                    returns       = ReturnCalculator.calculate(close_series, current_price)
                    # calculate() -> [price, 1D, 5D, 1M, 3M, 6M, 1Y, 3Y]; drop price.
                    return_values[sheet_row] = ReturnCalculator.clean(returns[1:])
                except Exception as e:
                    print(f"  [WARN] {symbol} price fetch failed: {e}")

        # Wipe any stale return rows from a previous (longer) run, then write
        # the header row (R4:X4) + returns (R:X) for each resolved row.
        worksheet.batch_clear(["R5:X60"])
        updates = [{
            "range":  "R4:X4",
            "values": [["1D%", "5D%", "1M%", "3M%", "6M%", "1Y%", "3Y%"]],
        }]
        updates += [
            {"range": f"R{row}:X{row}", "values": [return_values[row]]}
            for row, _ in resolved
        ]
        self.sheet_client.batch_update(worksheet, updates)

        price_as_of, updated_at = _make_metadata("IN")
        self.sheet_client.batch_update(worksheet, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])

        print(f"{sheet_name} updated OK\n")

    def _load_name_to_ticker(self) -> dict:
        """Build reverse lookup: normalized company name -> NSE ticker.
        Cached on first call for reuse within a single run."""
        if hasattr(self, "_name_to_ticker_cache"):
            return self._name_to_ticker_cache

        mapping = {}
        try:
            with open("ticker_names.csv", "r", encoding="utf-8") as f:
                for row in csv.DictReader(f):
                    ticker = (row.get("Ticker") or "").strip()
                    name   = (row.get("Name")   or "").strip()
                    if ticker and name:
                        key = self._normalize_name(name)
                        # First write wins — Indian tickers are listed first in the CSV
                        if key and key not in mapping:
                            mapping[key] = ticker
        except FileNotFoundError:
            print("  [WARN] ticker_names.csv not found; ticker lookup will fail")

        self._name_to_ticker_cache = mapping
        return mapping

    @staticmethod
    def _normalize_name(name: str) -> str:
        """Lowercase, strip corporate suffixes and punctuation for fuzzy matching."""
        s = name.lower().strip()
        for suffix in (" limited", " ltd.", " ltd",
                       " corporation", " corp.", " corp",
                       " incorporated", " inc.", " inc",
                       " company", " co.", " plc"):
            if s.endswith(suffix):
                s = s[: -len(suffix)].strip()
                break
        s = re.sub(r"[^\w\s]", "", s)
        s = re.sub(r"\s+", " ", s).strip()
        return s

    # NSE IMPORTHTML uses heavy abbreviations ("Pharma", "Intl", "Finl",
    # "Exch" etc.) that don't match ticker_names.csv full names. Explicit
    # overrides cover the known cases. Keys must match _normalize_name output.
    _NIFTY_NAME_OVERRIDES = {
        "narayana hrudayalay":  "NH",
        "navin fluorine intl":  "NAVINFLUOR",
        "mah mah finl serv":    "M&MFIN",
        "au small fin bank":    "AUBANK",
        "glenmark pharma":      "GLENMARK",
        "one97 communications": "PAYTM",
        "chola invest fin":     "CHOLAFIN",
        "gmdc":                 "GMDCLTD",
        "multi commodity exch": "MCX",
        # Screener.in abbreviations (NIFTY500Moment.50 O-column)
        "m m":                  "M&M",
        "hindalco inds":        "HINDALCO",
        "interglobe aviat":     "INDIGO",
        "cholamaninvfn":        "CHOLAFIN",
        "aditya birla cap":     "ABCAPITAL",
        "fortis health":        "FORTIS",
        "torrent pharma":       "TORNTPHARM",
        "adani energy sol":     "ADANIENSOL",
        "b h e l":              "BHEL",
        "a b b":                "ABB",
        "cg power ind":         "CGPOWER",
        "multi comm exc":       "MCX",
        "bank of maha":         "MAHABANK",
        "s a i l":              "SAIL",
        "welspun":              "WELCORP",   # "Welspun Corp" minus the stripped " corp"
        "apar inds":            "APARINDS",
    }

    def _resolve_indian_ticker(self, name: str, mapping: dict) -> str:
        if not name:
            return ""
        key = self._normalize_name(name)
        if key in mapping:
            return mapping[key]
        if key in self._NIFTY_NAME_OVERRIDES:
            return self._NIFTY_NAME_OVERRIDES[key]
        # Fallback: unambiguous word-prefix match for short names
        # (e.g. "Hindalco" -> "Hindalco Industries Ltd.")
        prefix  = key + " "
        matches = [(k, t) for k, t in mapping.items() if k.startswith(prefix)]
        if len(matches) == 1:
            print(f"  [INFO] Resolved '{name}' -> {matches[0][1]} (prefix match: '{matches[0][0]}')")
            return matches[0][1]
        if len(matches) > 1:
            print(f"  [WARN] Ambiguous prefix for '{name}' ({len(matches)} candidates)")
        return ""


# ======================================================
# ZERODHA DATA ENGINE
# ======================================================

class ZerodhaDataEngine:

    CACHE_FILE      = "nse_instruments.pkl"
    CACHE_TTL_HOURS = 24
    KITE_WORKERS    = 8   # parallel historical_data calls

    def __init__(self, config: Config, sheet_client: GoogleSheetClient):
        self.config       = config
        self.sheet_client = sheet_client
        self.kite         = self._init_kite()
        self.index_token_map = self._load_instrument_cache()

    def _init_kite(self):
        kite = KiteConnect(api_key=self.config.ZERODHA_API_KEY)
        with open(self.config.ZERODHA_TOKEN_FILE, "r") as f:
            kite.set_access_token(f.read().strip())
        return kite

    def _load_instrument_cache(self):

        if os.path.exists(self.CACHE_FILE):
            age_hours = (time.time() - os.path.getmtime(self.CACHE_FILE)) / 3600
            if age_hours < self.CACHE_TTL_HOURS:
                with open(self.CACHE_FILE, "rb") as f:
                    return pickle.load(f)
            print(f"  Instrument cache expired ({age_hours:.0f}h old), refreshing...")

        instruments = self.kite.instruments("NSE")

        token_map = {
            inst["tradingsymbol"].upper(): inst["instrument_token"]
            for inst in instruments
            if inst["segment"] == "INDICES"
        }

        with open(self.CACHE_FILE, "wb") as f:
            pickle.dump(token_map, f)

        return token_map

    def _fetch_index_returns(self, ticker, start_date, end_date, open_col=None):
        """
        Fetch historical data for one index and return calculated returns.
        Designed to be called from a thread pool.
        Returns (returns_list,) — caller adds sheet_row from context.
        Kite historical_data("day") never returns a live intraday candle, so
        we override current_price with kite.ltp() when the India market is open.
        """
        token = self.index_token_map.get(ticker)
        if not token:
            print(f"  [WARN] {ticker}: not found in instrument cache")
            return ["NA"] * 8
        try:
            # Kite rate-limits historical_data (~3 req/s) and KITE_WORKERS
            # fires several at once, so a burst gets throttled. Without a
            # retry a single throttled call stamped NA across that index's
            # whole row and stayed there until the next full run — which is
            # how ten NIFTY sector/index rows ended up blank while the same
            # tickers fetched fine seconds later. Retry with backoff.
            candles = None
            for attempt in range(3):
                try:
                    candles = self.kite.historical_data(token, start_date, end_date, "day")
                    if candles:
                        break
                except Exception as e:
                    if attempt == 2:
                        raise
                    print(f"  [RETRY] {ticker}: {type(e).__name__} "
                          f"(attempt {attempt + 1}/3)")
                if attempt < 2:
                    time.sleep(0.5 * (attempt + 1))

            if not candles:
                print(f"  [WARN] {ticker}: Kite returned empty candles (token={token})")
                return ["NA"] * 8
            df = pd.DataFrame(candles)
            df["date"] = pd.to_datetime(df["date"])
            df.set_index("date", inplace=True)
            close_series  = df["close"]
            current_price = ReturnCalculator.last_confirmed_close(close_series)
            open_series   = df["open"] if open_col else None

            # Override with live price when India market is open
            if _is_market_open("IN"):
                try:
                    ltp_key  = f"NSE:{ticker}"
                    ltp_data = self.kite.ltp(ltp_key)
                    ltp      = ltp_data.get(ltp_key, {}).get("last_price")
                    if ltp:
                        current_price = float(ltp)
                except Exception:
                    pass   # fall back to last historical close

            return ReturnCalculator.calculate(close_series, current_price, open_series)
        except Exception as e:
            print(f"  [WARN] {ticker}: {type(e).__name__}: {e}")
            return ["NA"] * 8

    def get_returns(self, zerodha_ticker: str) -> list:
        """Fetch returns for one index without writing to any sheet."""
        end_date   = datetime.now()
        start_date = end_date - relativedelta(years=4)
        return self._fetch_index_returns(zerodha_ticker, start_date, end_date)

    def _latest_price_date(self, reference_ticker: str = "NIFTY 50"):
        """Date of the newest candle Kite actually has, from one reference
        index. Used to label the sheet with the session the figures came from.

        Kite publishes a day's candle only once the session is under way, so a
        run shortly after the open sees yesterday as the newest bar — which is
        exactly what the prices then reflect. Reading this from the data (once,
        outside the thread pool) keeps the label honest without racing the
        parallel fetches."""
        token = self.index_token_map.get(reference_ticker)
        if not token:
            return None
        try:
            end   = datetime.now()
            start = end - relativedelta(days=15)
            candles = self.kite.historical_data(token, start, end, "day")
            if not candles:
                return None
            return pd.to_datetime(candles[-1]["date"]).tz_localize(None)
        except Exception:
            return None

    # Zerodha tradingsymbol → NSE allIndices "index" name (used only when they differ)
    _NSE_PE_NAME_OVERRIDES = {
        "NIFTY FIN SERVICE":   "NIFTY FINANCIAL SERVICES",
        "NIFTY FINSRV25 50":   "NIFTY FINANCIAL SERVICES",
        "NIFTY FINSEREXBNK":   "NIFTY FINANCIAL SERVICES EX-BANK",
        "NIFTY PVT BANK":      "NIFTY PRIVATE BANK",
        "NIFTY MID 100 FREE":  "NIFTY MIDCAP 100",
        "NIFTY MID 50":        "NIFTY MIDCAP 50",
        "NIFTY MID 150":       "NIFTY MIDCAP 150",
        "NIFTY SMLCAP 100":    "NIFTY SMALLCAP 100",
        "NIFTY SMLCAP 50":     "NIFTY SMALLCAP 50",
        "NIFTY SMLCAP 250":    "NIFTY SMALLCAP 250",
        "NIFTY MIDSML 400":    "NIFTY MIDSMALLCAP 400",
        "NIFTY CONSR DURBL":   "NIFTY CONSUMER DURABLES",
        "NIFTY HEALTHCARE":    "NIFTY HEALTHCARE INDEX",
        "NIFTY INFRA":         "NIFTY INFRASTRUCTURE",
        "NIFTY OIL AND GAS":   "NIFTY OIL & GAS",
        "NIFTY OIL & GAS":     "NIFTY OIL & GAS",
        "NIFTY IND TOURISM":   "NIFTY INDIA TOURISM",
        "NIFTY TOURISM":       "NIFTY INDIA TOURISM",
        "NIFTY CAP MKTS":      "NIFTY CAPITAL MARKETS",
        "NIFTY CAPITAL MKTS":  "NIFTY CAPITAL MARKETS",
        "NIFTY CAPITAL MKT":   "NIFTY CAPITAL MARKETS",
        "NIFTY MICROCAP250":   "NIFTY MICROCAP 250",
        "NIFTY MICRO 250":     "NIFTY MICROCAP 250",
        "NIFTY IND DEFENCE":   "NIFTY INDIA DEFENCE",
        "NIFTY INDIA DEFENCE": "NIFTY INDIA DEFENCE",
        "NIFTY DEFENCE":       "NIFTY INDIA DEFENCE",
        "NIFTY MS IT TELCM":   "NIFTY MIDSMALL IT & TELECOM",
        "NIFTY MS FIN SERV":   "NIFTY MIDSMALL FINANCIAL SERVICES",
        "NIFTY TOTAL MKT":     "NIFTY TOTAL MARKET",
        "NIFTY500MOMENTM50":   "NIFTY500 MOMENTUM 50",
    }

    def _fetch_nse_pe_map(self) -> dict:
        """Fetch official daily P/E for every NSE index via the public allIndices
        endpoint. Returns {INDEX_NAME_UPPER: pe_float}. Empty dict on failure —
        callers fall back to "NA"."""
        try:
            sess = requests.Session()
            sess.headers.update({
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                              "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36",
                "Accept":          "application/json, text/plain, */*",
                "Accept-Language": "en-US,en;q=0.9",
                "Referer":         "https://www.nseindia.com/",
            })
            sess.get("https://www.nseindia.com/", timeout=10)   # cookie seed
            r = sess.get("https://www.nseindia.com/api/allIndices", timeout=10)
            r.raise_for_status()
            out = {}
            for row in r.json().get("data", []):
                name = str(row.get("index", "")).strip().upper()
                pe   = row.get("pe")
                if name and pe not in (None, "", "-"):
                    try:
                        out[name] = float(pe)
                    except (TypeError, ValueError):
                        pass
            return out
        except Exception as e:
            print(f"  [WARN] NSE PE fetch failed: {type(e).__name__}: {e}")
            return {}

    def _pe_for(self, zerodha_ticker: str, pe_map: dict):
        """Resolve a P/E for a given Zerodha tradingsymbol via the override map."""
        name = self._NSE_PE_NAME_OVERRIDES.get(zerodha_ticker, zerodha_ticker)
        pe   = pe_map.get(name.upper())
        return round(pe, 2) if pe is not None else "NA"

    def update_nifty_indices(self):

        print("Updating NSE Indices...")

        worksheet  = self.sheet_client.get_worksheet("NIFTY Indices")
        ranges     = [("C4:C17", 4), ("C21:C28", 21)]
        index_rows = []

        for cell_range, start_row in ranges:
            rows        = worksheet.get(cell_range)
            row_pointer = start_row
            for r in rows:
                ticker = r[0].strip().upper() if r else ""
                if ticker:
                    index_rows.append((ticker, row_pointer))
                row_pointer += 1

        if not index_rows:
            return

        end_date   = datetime.now()
        start_date = end_date - relativedelta(years=4)

        pe_map = self._fetch_nse_pe_map()

        # Parallel fetch across all indices
        updates = []
        with ThreadPoolExecutor(max_workers=self.KITE_WORKERS) as pool:
            future_to_meta = {
                pool.submit(self._fetch_index_returns, ticker, start_date, end_date): (ticker, sheet_row)
                for ticker, sheet_row in index_rows
            }
            for future in as_completed(future_to_meta):
                ticker, sheet_row = future_to_meta[future]
                returns           = ReturnCalculator.clean(future.result())
                pe                = self._pe_for(ticker, pe_map)
                # A fetch that failed outright returns all-NA. Writing that
                # would replace a good previous value with a blank, so skip
                # the row and leave last run's figures in place — stale data
                # beats no data, and the next run refreshes it.
                if all(v == "NA" for v in returns):
                    print(f"  [SKIP] {ticker}: fetch failed, keeping previous values")
                    continue
                updates.append({
                    "range":  f"D{sheet_row}:L{sheet_row}",
                    "values": [[returns[0], pe] + returns[1:]],
                })

        self.sheet_client.batch_update(worksheet, updates)

        # Sort each table section by 5D performance (col G = 7 after PE insert, descending).
        # Range extends to col M so the Tradingview column moves with its row.
        worksheet.sort((7, 'des'), range="A4:M17")
        worksheet.sort((7, 'des'), range="A21:M28")

        # Label from the session the data came from, not the clock.
        price_as_of, updated_at = _make_metadata(
            "IN", price_date=self._latest_price_date())
        self.sheet_client.batch_update(worksheet, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])

        print("NSE Indices updated OK\n")

    def update_nifty_sectors(self):

        print("Updating NIFTY Sectors...")

        worksheet   = self.sheet_client.get_worksheet("NIFTY Sectors")
        rows        = worksheet.get("C4:C17")
        sector_rows = []
        row_pointer = 4

        for r in rows:
            ticker = r[0].strip().upper() if r else ""
            if ticker:
                sector_rows.append((ticker, row_pointer))
            row_pointer += 1

        if not sector_rows:
            return

        end_date   = datetime.now()
        start_date = end_date - relativedelta(years=4)

        pe_map = self._fetch_nse_pe_map()

        # Parallel fetch across all sectors (pass open_col=True to include open series)
        updates = []
        with ThreadPoolExecutor(max_workers=self.KITE_WORKERS) as pool:
            future_to_meta = {
                pool.submit(self._fetch_index_returns, ticker, start_date, end_date, open_col=True): (ticker, sheet_row)
                for ticker, sheet_row in sector_rows
            }
            for future in as_completed(future_to_meta):
                ticker, sheet_row = future_to_meta[future]
                returns           = ReturnCalculator.clean(future.result())
                pe                = self._pe_for(ticker, pe_map)
                # A fetch that failed outright returns all-NA. Writing that
                # would replace a good previous value with a blank, so skip
                # the row and leave last run's figures in place — stale data
                # beats no data, and the next run refreshes it.
                if all(v == "NA" for v in returns):
                    print(f"  [SKIP] {ticker}: fetch failed, keeping previous values")
                    continue
                updates.append({
                    "range":  f"D{sheet_row}:L{sheet_row}",
                    "values": [[returns[0], pe] + returns[1:]],
                })

        self.sheet_client.batch_update(worksheet, updates)

        # Sort by 5D performance (col G = 7 after PE insert, descending).
        # Range extends to col M so the Tradingview column moves with its row.
        worksheet.sort((7, 'des'), range="A4:M17")

        # Label from the session the data came from, not the clock.
        price_as_of, updated_at = _make_metadata(
            "IN", price_date=self._latest_price_date())
        self.sheet_client.batch_update(worksheet, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])

        print("NIFTY Sectors updated OK\n")


# ======================================================
# GLOBAL INDICES ENGINE
# ======================================================

class GlobalIndicesEngine:

    # ── Table 1: Major indices — hardcoded yfinance ticker map ──
    TABLE1_TICKER_MAP = {
        # Primary names
        "KOSPI":                "^KS11",
        "CAC 40 INDEX":         "^FCHI",
        "CAC 40":               "^FCHI",
        "FTSE 100":             "^FTSE",
        "DAX INDEX":            "^GDAXI",
        "DAX":                  "^GDAXI",
        "Nasdaq Composite":     "^IXIC",
        "Hang Seng":            "^HSI",
        "S&P 500":              "^GSPC",
        "ASX 200 INDEX":        "^AXJO",
        "ASX 200":              "^AXJO",
        "Dow Jones (DJIA)":     "^DJI",
        "Dow Jones":            "^DJI",
        "NIFTY 50":             "^NSEI",
        "SENSEX":               "^BSESN",
        "Nikkei 225":           "^N225",
        "Shanghai Composite":   "000001.SS",
    }

    # ── Table 2: Corrected ticker map keyed by index name ──────
    # Overrides whatever is in column C — all corrections applied here
    TABLE2_TICKER_OVERRIDES = {
        "TAIEX":                        "^TWII",
        "Jakarta Composite":            "^JKSE",
        "PSEi":                         "PSI20.LS",
        "BUX":                          None,               # delisted from yfinance
        "SET Index":                    "^SET.BK",
        "XU100 (BIST 100)":             "XU100.IS",
        "TA-35":                        "TA35.TA",
        "TA-125":                       "^TA125.TA",
        "ASX 50":                       "^AFLI",
        "BEL 20":                       "^BFX",
        "SMI":                          "^SSMI",
        "All Ordinaries":               "^AORD",
        "TSX Composite":                "^GSPTSE",
        "IBOV (IBOVESPA)":              "^BVSP",
        "KSE 100":                      None,               # delisted from yfinance
        "MEXBOL (IPC)":                 "^MXX",
        "NYSE Composite":               "^NYA",
        "NIFTY Bank":                   "^NSEBANK",
        "NIFTY Next 50":                "^NSMIDCP",
        "NASDAQ 100":                   "^NDX",
        "ATX":                          "^ATX",
        "NZX 50":                       "^NZ50",
        "WIG20":                        "WIG20.WA",
        "IBEX 35":                      "^IBEX",
        "FTSEMIB":                      "FTSEMIB.MI",
        "FTSE MIB":                     "FTSEMIB.MI",
        "OBX":                          "OSEBX.OL",
        "TASI":                         "^TASI.SR",
        "MOEX Russia":                  None,           # sanctioned/delisted — skip
        "STOXX Europe 600":             "^STOXX",
        "AMX":                          "^AMX",
        "SZSE Component":               "399001.SZ",
        "S&P MidCap 400":               "^SP400",
        "SX5E (Eurozone)":              "^STOXX50E",
        "SX5E / EURO STOXX 50":         "^STOXX50E",
        "EURO STOXX 50":                "^STOXX50E",
        "CSI 300":                      "000300.SS",
        "Russell 2000":                 "^RUT",
        "SDAX":                         "^SDAXI",
        "Wilshire 5000":                "^W5000",
        "KOSDAQ":                       None,               # delisted from yfinance
        "MDAX":                         "^MDAXI",
        "NIFTY FMCG":                   "^CNXFMCG",
        "Straits Times":                "^STI",
        "OMX Stockholm 30":             "^OMX",
        "AEX":                          "^AEX",
        "FTSE 350":                     "^FTLC",
        "TecDAX":                       "^TECDAX",
        "CAC Next 20":                  "^CN20",
        "OMX Helsinki 25":              "^OMXH25",
        "SA40 (JSE Top 40)":            "^J200.JO",
        "SA40 / JSE Top 40":            "^J200.JO",
        "KLCI":                         "^KLSE",
        "Hang Seng Tech":               "3033.HK",
        "Hang Seng China Enterprises":  "^HSCE",
        "COLCAP":                       None,               # delisted from yfinance
        "mWIG40":                       "mWIG40.WA",
        "OMX Copenhagen 25":            "^OMXC25",
        "ISEQ 20":                      "^ISEQ",
        "FTSE Developed Markets":       None,           # no yfinance equivalent — skip
        "FTSE All World":               "^VXUS",
        "Dow Jones Global Titans 50":   "^DJGT",
    }

    def __init__(self, sheet_client: GoogleSheetClient):
        self.sheet_client = sheet_client

    # ── Shared bulk fetch helper ───────────────────────────────
    def _fetch_data(self, symbols):
        """
        Download 4Y of daily closes and live prices for a list
        of yfinance symbols. Returns (price_data, current_prices).
        """
        end_date   = datetime.now()
        start_date = end_date - relativedelta(years=4)

        price_data = yf.download(
            symbols,
            start       = start_date,
            auto_adjust = True,
            progress    = False,
        )

        last_closes = {}
        for sym in symbols:
            try:
                s = _extract_close(price_data, sym, symbols)
                last_closes[sym] = ReturnCalculator.last_confirmed_close(s) if s is not None else None
            except Exception:
                last_closes[sym] = None

        return price_data, last_closes

    # ── Collect ticker rows from each table ───────────────────

    @staticmethod
    def _is_valid_index_name(name: str) -> bool:
        """Guard against junk rows — reject sentences masquerading as index names."""
        return bool(name) and len(name) <= 60 and name.count(" ") <= 6

    def _collect_table1_tickers(self, worksheet):
        rows        = worksheet.get("B5:B17")
        ticker_rows = []
        row_pointer = 5
        for r in rows:
            name = r[0].strip() if r else ""
            if name and self._is_valid_index_name(name):
                ticker = self.TABLE1_TICKER_MAP.get(name)
                if ticker:
                    ticker_rows.append((ticker, row_pointer))
                else:
                    print(f"  Skipping unmapped index: {name}")
            elif name:
                print(f"  Skipping junk row: {name[:60]!r}")
            row_pointer += 1
        return ticker_rows

    def _collect_table2_tickers(self, worksheet):
        rows        = worksheet.get("B23:B80")
        ticker_rows = []
        row_pointer = 23
        for r in rows:
            name = r[0].strip() if r else ""
            if name and self._is_valid_index_name(name):
                ticker = self.TABLE2_TICKER_OVERRIDES.get(name)
                if ticker is None:
                    if name in self.TABLE2_TICKER_OVERRIDES:
                        print(f"  Skipping {name} (no yfinance equivalent)")
                    else:
                        print(f"  Skipping unmapped index: {name}")
                else:
                    ticker_rows.append((ticker, row_pointer))
            elif name:
                print(f"  Skipping junk row: {name[:50]!r}")
            row_pointer += 1
        return ticker_rows

    # ── Build update dicts from pre-fetched data ──────────────

    def _build_updates(self, ticker_rows, price_data, live_prices, all_symbols, range_fn, overrides=None):
        overrides = overrides or {}
        updates   = []
        for ticker, sheet_row in ticker_rows:
            if ticker in overrides:
                # Use pre-fetched returns from another engine (e.g. Zerodha for NIFTY 50)
                returns = ReturnCalculator.clean(overrides[ticker]) + ["NA"]
            else:
                try:
                    # Pass all_symbols (the full download list) so _extract_close
                    # correctly identifies single- vs multi-ticker DataFrames.
                    close_series  = _extract_close(price_data, ticker, all_symbols)
                    if close_series is None or close_series.empty:
                        raise ValueError(f"no data for {ticker}")
                    current_price = live_prices.get(ticker)
                    returns       = ReturnCalculator.calculate(close_series, current_price)
                except Exception as e:
                    print(f"  [WARN] {ticker}: {e}")
                    returns = ["NA"] * 8
                returns = ReturnCalculator.clean(returns) + ["NA"]   # pad 5Y column
            updates.append({"range": range_fn(sheet_row), "values": [returns]})
        return updates

    # ── Single entry point ────────────────────────────────────

    def update_global_indices(self, overrides=None):
        print("Updating Global Indices...")
        worksheet = self.sheet_client.get_worksheet("Global Indices")

        t1_rows = self._collect_table1_tickers(worksheet)
        t2_rows = self._collect_table2_tickers(worksheet)

        # Merge all symbols → single yf.download() instead of two
        all_symbols = list({t[0] for t in t1_rows + t2_rows})
        if not all_symbols:
            print("  No valid tickers found.")
            return

        price_data, live_prices = self._fetch_data(all_symbols)

        t1_updates = self._build_updates(t1_rows, price_data, live_prices, all_symbols, lambda r: f"D{r}:L{r}", overrides)
        t2_updates = self._build_updates(t2_rows, price_data, live_prices, all_symbols, lambda r: f"D{r}:L{r}", overrides)

        self.sheet_client.batch_update(worksheet, t1_updates + t2_updates)

        # Sort each table by 5D performance (col F = 6, descending)
        worksheet.sort((6, 'des'), range="A5:L17")
        worksheet.sort((6, 'des'), range="A23:L80")

        price_as_of, updated_at = _make_metadata("GLOBAL")
        self.sheet_client.batch_update(worksheet, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])

        print(f"  Table 1 updated — {len(t1_updates)} indices OK")
        print(f"  Table 2 updated — {len(t2_updates)} indices OK")
        print("Global Indices updated OK\n")


# ======================================================
# MUTUAL FUNDS INDIA ENGINE
# ======================================================

class MutualFundsEngine:

    SCHEME_CACHE_FILE = "mf_schemes.pkl"
    NAV_CACHE_DIR     = "nav_cache"
    NAV_URL           = "https://api.mfapi.in/mf/{}"
    NAV_WORKERS       = 15   # mfapi.in handles ~15 concurrent connections well
    NAV_RETRIES       = 2    # retry once on timeout before giving up

    def __init__(self, sheet_client: GoogleSheetClient):
        self.sheet_client = sheet_client
        self.schemes      = self._load_schemes()
        self._session     = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=self.NAV_WORKERS, pool_maxsize=self.NAV_WORKERS)
        self._session.mount("https://", adapter)
        os.makedirs(self.NAV_CACHE_DIR, exist_ok=True)

    def _load_schemes(self):
        """Download full scheme list from mfapi.in and cache it locally."""
        if os.path.exists(self.SCHEME_CACHE_FILE):
            with open(self.SCHEME_CACHE_FILE, "rb") as f:
                return pickle.load(f)

        print("  Downloading MF scheme list (one-time)...")
        resp = requests.get("https://api.mfapi.in/mf", timeout=30)
        resp.raise_for_status()
        schemes = resp.json()

        with open(self.SCHEME_CACHE_FILE, "wb") as f:
            pickle.dump(schemes, f)

        return schemes

    def _find_scheme_code(self, fund_name):
        """Match fund name to an AMFI scheme code using local word matching."""
        search = fund_name
        for suffix in [" Direct \u2013 Growth", " Direct - Growth",
                       " \u2013 Growth",         " - Growth"]:
            if search.endswith(suffix):
                search = search[:-len(suffix)].strip()
                break
        search = search.replace("\u2013", "-").lower()

        # Only consider Direct + Growth schemes
        candidates = [
            s for s in self.schemes
            if "direct" in s["schemeName"].lower()
            and "growth" in s["schemeName"].lower()
        ]

        # 1. Word match: every word in search must appear in scheme name
        words = search.split()
        for s in candidates:
            name = s["schemeName"].lower()
            if all(w in name for w in words):
                return s["schemeCode"]

        # 2. Fuzzy fallback
        names   = [s["schemeName"].lower() for s in candidates]
        matches = difflib.get_close_matches(search, names, n=1, cutoff=0.5)
        if matches:
            return candidates[names.index(matches[0])]["schemeCode"]

        return None

    def _nav_cache_path(self, scheme_code):
        return os.path.join(self.NAV_CACHE_DIR, f"{scheme_code}.pkl")

    def _load_nav_cache(self, scheme_code):
        path = self._nav_cache_path(scheme_code)
        if os.path.exists(path):
            with open(path, "rb") as f:
                return pickle.load(f)
        return None

    def _save_nav_cache(self, scheme_code, series):
        with open(self._nav_cache_path(scheme_code), "wb") as f:
            pickle.dump(series, f)

    def _fetch_nav_series(self, scheme_code):
        for attempt in range(self.NAV_RETRIES):
            try:
                resp = self._session.get(self.NAV_URL.format(scheme_code), timeout=20)
                resp.raise_for_status()
                data = resp.json().get("data", [])
                if not data:
                    return None
                dates  = pd.to_datetime([d["date"] for d in data], format="%d-%m-%Y")
                navs   = pd.to_numeric([d["nav"]  for d in data], errors="coerce")
                series = pd.Series(navs, index=dates).sort_index()
                self._save_nav_cache(scheme_code, series)
                return series
            except (requests.exceptions.Timeout, requests.exceptions.HTTPError) as e:
                is_server_error = isinstance(e, requests.exceptions.HTTPError) and e.response is not None and e.response.status_code >= 500
                if (isinstance(e, requests.exceptions.Timeout) or is_server_error) and attempt < self.NAV_RETRIES - 1:
                    time.sleep(2)
                else:
                    cached = self._load_nav_cache(scheme_code)
                    if cached is not None:
                        print(f"  [CACHE]     using cached NAV for {scheme_code}")
                        return cached
                    raise

    def _fetch_fund_data(self, fund_name):
        try:
            scheme_code = self._find_scheme_code(fund_name)
            if not scheme_code:
                print(f"  [NO MATCH]  {fund_name}")
                return fund_name, None
            series = self._fetch_nav_series(scheme_code)
            if series is None or series.empty:
                print(f"  [EMPTY NAV] {fund_name} (code={scheme_code})")
                return fund_name, None
            return fund_name, series
        except Exception as e:
            print(f"  [ERROR]     {fund_name}: {type(e).__name__}: {e}")
            return fund_name, None

    def update_mutual_funds(self):
        print("Updating Mutual Funds India...")

        worksheet = self.sheet_client.get_worksheet("Mutual Funds India")

        rows        = worksheet.get("B3:B67")
        fund_rows   = []
        row_pointer = 3

        for r in rows:
            name = r[0].strip() if r else ""
            if name:
                fund_rows.append((name, row_pointer))
            row_pointer += 1

        if not fund_rows:
            return

        nav_map = {}
        with ThreadPoolExecutor(max_workers=self.NAV_WORKERS) as executor:
            for name, series in executor.map(self._fetch_fund_data, [f[0] for f in fund_rows]):
                nav_map[name] = series

        updates = []

        for fund_name, sheet_row in fund_rows:
            nav_series = nav_map.get(fund_name)

            if nav_series is None or nav_series.empty:
                returns = ["NA"] * 5
            else:
                current_nav = float(nav_series.iloc[-1])
                all_returns = ReturnCalculator.calculate(nav_series, current_nav)
                # all_returns = [price, 1D, 1W, 1M, 3M, 6M, 1Y, 3Y] — drop price, 1D, 1W
                returns = all_returns[3:]

            returns = ReturnCalculator.clean(returns)

            updates.append({
                "range":  f"C{sheet_row}:G{sheet_row}",
                "values": [returns],
            })

        self.sheet_client.batch_update(worksheet, updates)

        # Sort by 1M performance (col C = 3, descending)
        last_row = 3 + len(fund_rows) - 1
        if len(fund_rows) > 1:
            worksheet.sort((3, 'des'), range=f"A3:G{last_row}")

        price_as_of, updated_at = _make_metadata("NAV")
        self.sheet_client.batch_update(worksheet, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])

        print("Mutual Funds India updated OK\n")


# ======================================================
# S&P 500 SECTORS ENGINE
# ======================================================

class SP500SectorsEngine:
    """
    Fetches price + return data for the 11 GICS-based S&P 500 sector indices
    from yfinance and writes them to the 'S&P 500 Sectors' sheet.

    Sheet layout:
        A1       : price_as_of metadata
        A2       : updated_at  metadata
        A3:I3    : Section label
        A4:I4    : Column headers
        A5:I15   : 11 sector rows (Sector | Price | 1D% | 5D% | 1M% | 3M% | 6M% | 1Y% | 3Y%)
    """

    # Yahoo serves only the latest bar for the ^SP500-xx / ^GSPE index symbols,
    # so returns come from the SPDR ETF tracking each sector (unadjusted close,
    # i.e. price return like the index). Price stays the index level.
    RETURN_PROXY = {
        "Communication Services": "XLC",
        "Consumer Discretionary": "XLY",
        "Consumer Staples":       "XLP",
        "Energy":                 "XLE",
        "Financials":             "XLF",
        "Health Care":            "XLV",
        "Industrials":            "XLI",
        "Information Technology": "XLK",
        "Materials":              "XLB",
        "Real Estate":            "XLRE",
        "Utilities":              "XLU",
    }

    def __init__(self, sheet_client: GoogleSheetClient):
        self.sheet_client = sheet_client

    def update_sp500_sectors(self):
        print("Updating S&P 500 Sectors...")

        ws   = self.sheet_client.get_worksheet("S&P500 Sectors")
        rows = ws.get("B4:C14")   # sector name + index ticker pre-filled by user

        tickers = []
        row_pointer = 4
        for r in rows:
            sector = r[0].strip() if len(r) > 0 else ""
            symbol = r[1].strip() if len(r) > 1 else ""
            if symbol:
                tickers.append((symbol, self.RETURN_PROXY.get(sector), row_pointer))
            row_pointer += 1

        if not tickers:
            print("  [SKIP] No tickers found in C4:C14")
            return

        symbols    = [t[0] for t in tickers]
        proxies    = sorted({t[1] for t in tickers if t[1]})
        end_date   = datetime.now()
        start_date = end_date - relativedelta(years=4)

        data = yf.download(
            symbols,
            start       = start_date,
            auto_adjust = True,
            progress    = False,
        )
        proxy_data = yf.download(
            proxies,
            start       = start_date,
            auto_adjust = False,   # price return, matching the index
            progress    = False,
        ) if proxies else None

        updates = []
        for symbol, proxy, sheet_row in tickers:
            try:
                if not proxy:
                    raise ValueError(f"no return proxy for {symbol}")
                proxy_close = _extract_close(proxy_data, proxy, proxies)
                if proxy_close is None or proxy_close.empty:
                    raise ValueError(f"no data for {proxy}")
                returns = ReturnCalculator.calculate(
                    proxy_close, ReturnCalculator.last_confirmed_close(proxy_close))
                close = _extract_close(data, symbol, symbols)
                index_price = (ReturnCalculator.last_confirmed_close(close)
                               if close is not None else None)
                returns[0] = index_price if index_price is not None else "NA"
            except Exception as e:
                print(f"  [WARN] {symbol}: {e}")
                returns = ["NA"] * 8
            updates.append({
                "range":  f"D{sheet_row}:K{sheet_row}",
                "values": [ReturnCalculator.clean(returns)],
            })

        self.sheet_client.batch_update(ws, updates)

        # Sort by 5D performance (col F = 6, descending)
        ws.sort((6, 'des'), range="A4:K14")

        price_as_of, updated_at = _make_metadata("US")
        self.sheet_client.batch_update(ws, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])

        print("S&P500 Sectors updated OK\n")


# ======================================================
# ETF SECTOR / CATEGORY CLASSIFICATION
# ======================================================

# Map yfinance "category" (Morningstar fund category) → a display bucket that
# fits the ETFs US list. GICS sectors where the ETF is a true sector play,
# plus broad style/regional buckets (most of the list is broad-market). Keys
# are lowercase; lookups are case-insensitive. Anything unmapped → "Other".
_ETF_CATEGORY_TO_BUCKET = {
    # ── GICS sectors ──
    "technology":                 "Technology",
    "health":                     "Healthcare",
    "financial":                  "Financials",
    "equity energy":              "Energy",
    "energy limited partnership": "Energy",
    "industrials":                "Industrials",
    "utilities":                  "Utilities",
    "real estate":                "Real Estate",
    "communications":             "Communication Services",
    "consumer cyclical":          "Consumer Discretionary",
    "consumer defensive":         "Consumer Staples",
    "equity precious metals":     "Materials",
    "natural resources":          "Materials",
    "infrastructure":             "Infrastructure",
    # ── Broad / style ──
    "large blend":    "US Broad Market",
    "mid-cap blend":  "US Broad Market",
    "small blend":    "US Broad Market",
    "large value":    "Value",
    "mid-cap value":  "Value",
    "small value":    "Value",
    "derivative income": "Value",
    "large growth":   "Growth",
    "mid-cap growth": "Growth",
    "small growth":   "Growth",
    # ── International ──
    "foreign large blend":     "International",
    "foreign large value":     "International",
    "foreign large growth":    "International",
    "foreign small/mid blend": "International",
    "foreign small/mid value": "International",
    "europe stock":            "International",
    "japan stock":             "International",
    "focused region":          "International",
    "global large-stock blend":  "International",
    "global large-stock growth": "International",
    # ── Emerging markets ──
    "diversified emerging mkts": "Emerging Markets",
    "india equity":              "Emerging Markets",
}

_ETF_SECTOR_CACHE_FILE = "etf_sectors.csv"


def _load_etf_sector_cache() -> dict:
    """{ticker: bucket} from the CSV cache; {} if absent/unreadable."""
    if not os.path.exists(_ETF_SECTOR_CACHE_FILE):
        return {}
    try:
        out = {}
        with open(_ETF_SECTOR_CACHE_FILE, "r", encoding="utf-8", newline="") as f:
            for row in csv.reader(f):
                if len(row) >= 2 and row[0].strip():
                    out[row[0].strip().upper()] = row[1].strip()
        return out
    except Exception:
        return {}


def _save_etf_sector_cache(mapping: dict):
    try:
        with open(_ETF_SECTOR_CACHE_FILE, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            for t, s in sorted(mapping.items()):
                w.writerow([t, s])
    except Exception as e:
        print(f"  [WARN] could not save ETF sector cache: {e}")


def _classify_etf_sector(ticker: str) -> str:
    """yfinance category → display bucket. 'Other' on any failure/unmapped."""
    try:
        cat = (yf.Ticker(ticker).info.get("category") or "").lower().strip()
    except Exception:
        return "Other"
    return _ETF_CATEGORY_TO_BUCKET.get(cat, "Other")


def classify_etf_sectors(tickers: list) -> dict:
    """Return {ticker_upper: bucket} for all tickers, using the CSV cache and
    only looking up (in parallel) the ones not already cached. Persists the
    updated cache."""
    cache = _load_etf_sector_cache()
    missing = [t for t in tickers if t.upper() not in cache]
    if missing:
        print(f"  Classifying {len(missing)} new ETF(s) by sector...")
        with ThreadPoolExecutor(max_workers=12) as pool:
            for t, sector in zip(missing, pool.map(_classify_etf_sector, missing)):
                cache[t.upper()] = sector
        _save_etf_sector_cache(cache)
    return {t.upper(): cache.get(t.upper(), "Other") for t in tickers}


# Ordered keyword rules for classifying a LEVERAGED fund by its NAME (yfinance
# can't sector-classify these). Order matters: first bucket whose keywords
# match wins. Sector-tracking funds resolve to their GICS sector; the rest go
# to Commodity / Factor-Dividend / Index / Single Stock / Other. Pure string
# logic — no network.
_LEVERAGED_THEME_RULES = [
    ("Commodity", ["gold", "miner", "oil", "silver", " gas", "natural gas",
                   "mlp", "platinum", "uranium", "commodit"]),
    ("Factor/Dividend", ["factor", "dividend", "volatility", "quality",
                         "momentum", "high dividend"]),
    # ── GICS sectors (a leveraged fund tracking a sector) ──
    ("Financials", ["financ", "bank", "bdc", "insurance", "broker"]),
    ("Healthcare", ["biotech", "pharma", "medical", "health", "genomic"]),
    ("Technology", ["semiconductor", "cyber", "cloud", "robotic",
                    "artificial intelligence", "fang", "innovation",
                    " ai ", "software", "tech"]),
    ("Energy", ["energy"]),
    ("Utilities", ["utilit"]),
    ("Real Estate", ["real estate", "reit", "homebuild"]),
    ("Communication Services", ["communication", "internet", "media",
                                "telecom", "entertainment"]),
    ("Consumer Staples", ["consumer staples", "staples"]),
    ("Consumer Discretionary", ["consumer discretionary", "consumer cyclical",
                                "retail", "travel", "auto", "leisure",
                                "consumer"]),
    ("Industrials", ["aerospace", "defense", "defence", "transportation",
                     "airline", "industr", "manufactur"]),
    ("Materials", ["materials", "chemical", "steel"]),
    ("Index", ["s&p", "nasdaq", "qqq", "dow", "russell", "ftse", "msci", "eafe",
               "csi", "stoxx", "nifty", "emerging", "small cap", "smallcap",
               "mid cap", "midcap", "large cap", "total market"]),
]


# The 11 GICS sectors — the only buckets that count as a "sector" for the
# leader boards (broad/style buckets like Value/Growth/International excluded).
_GICS_SECTORS = {
    "Technology", "Financials", "Energy", "Healthcare", "Industrials",
    "Materials", "Utilities", "Real Estate", "Communication Services",
    "Consumer Discretionary", "Consumer Staples",
}

# Display names on the leader boards, matched to the S&P 500 Sectors page
# (which uses "Health Care" and "Information Technology").
_SP500_SECTOR_NAMES = {
    "Healthcare": "Health Care",
    "Technology": "Information Technology",
}


def _to_float(v):
    """Parse a return/price cell to float; None if not numeric."""
    s = str(v).strip()
    if s in ("", "NA", "N/A", "-"):
        return None
    try:
        return float(s.replace("%", "").replace("+", "").replace(",", ""))
    except (ValueError, TypeError):
        return None


def sector_leaders(rows, sector_idx, returns_idx, top_n=3):
    """Rank the ETFs within each GICS sector by consistency across all return
    periods and return the top N per sector.

    rows        : list of row lists (already sector-classified)
    sector_idx  : index of the sector/theme column in each row
    returns_idx : list of column indices holding the return values (1D..3Y)
    Returns: list of (rank, row) for the top N of each GICS sector, ordered by
    sector then rank. "Consistency" = average rank across the return periods
    (an ETF ranking high in MOST periods wins). Ties broken by mean return.
    """
    from collections import defaultdict

    by_sector = defaultdict(list)
    for row in rows:
        sec = str(row[sector_idx]).strip()
        # Curated sector ETFs carry S&P names ("Health Care"); fold them into
        # the classifier's names so both land in one group.
        sec = {v: k for k, v in _SP500_SECTOR_NAMES.items()}.get(sec, sec)
        if sec in _GICS_SECTORS:
            by_sector[sec].append(row)

    out = []
    for sec in sorted(by_sector):
        group = by_sector[sec]
        # Numeric returns per row (None → treated as worst for that period)
        vals = {id(r): [_to_float(r[i]) for i in returns_idx] for r in group}

        # For each period, rank rows (1 = best). Missing values rank last.
        n_periods = len(returns_idx)
        rank_sum = {id(r): 0.0 for r in group}
        for p in range(n_periods):
            ordered = sorted(
                group,
                key=lambda r: (vals[id(r)][p] is None, -(vals[id(r)][p] or 0)),
            )
            for pos, r in enumerate(ordered, start=1):
                rank_sum[id(r)] += pos

        def mean_ret(r):
            nums = [x for x in vals[id(r)] if x is not None]
            return sum(nums) / len(nums) if nums else float("-inf")

        ranked = sorted(
            group,
            key=lambda r: (rank_sum[id(r)] / n_periods, -mean_ret(r)),
        )
        for rank, r in enumerate(ranked[:top_n], start=1):
            out.append((rank, r))
    return out


def _num_or_str(v):
    """Coerce a numeric-looking cell string to float so the sheet stores it as
    a real number (enabling '0.00' format + green/red conditional formatting,
    matching the other tabs). Non-numeric values (e.g. 'NA') pass through."""
    s = str(v).strip()
    if s in ("", "NA", "N/A", "-"):
        return s
    try:
        return float(s.replace("%", "").replace("+", "").replace(",", ""))
    except (ValueError, TypeError):
        return v


def _classify_leveraged_theme(name: str) -> str:
    """Classify a leveraged fund into a theme/sector bucket from its name."""
    n = (name or "").lower()
    if not n:
        return "Other"
    for bucket, keywords in _LEVERAGED_THEME_RULES:
        if any(k in n for k in keywords):
            return bucket
    if re.search(r"\b(long|bull|ultra)\b", n):
        return "Single Stock"
    return "Other"


# ======================================================
# MANUAL ETF SHEETS — PRICE/RETURNS REFRESH + 5D SORT
# ======================================================

class ManualETFEngine:
    """
    Refreshes price + return columns for the manually-maintained ETF sheets
    using yfinance, then sorts each sheet by 5D performance descending
    (except where no_sort=True). Tickers / names / AUM are left alone — the
    user owns those columns.

    Layout per sheet (returns_col is the Price cell; the next 7 cols hold
    1D, 5D, 1M, 3M, 6M, 1Y, 3Y returns; 5D sits in returns_col + 2):
        "Biggest Leveraged Funds "      ticker A, returns F  (F..M)  sort A:M
        "Biggest Leveraged Funds(Com.)" ticker A, returns G  (G..N)  no sort
        "ETFs US"                       ticker B, returns F  (F..M)  sort A:M
        "Commodity ETFs"                ticker B, returns F  (F..M)  sort A:M
    """

    SHEET_CONFIGS = {
        "Biggest Leveraged Funds ": {
            "start_row":   7,
            "end_row":     122,
            "ticker_col":  "A",
            "returns_col": "F",
            "no_sort":     False,
            "market":      "US",
        },
        "Biggest Leveraged Funds(Com.)": {
            "start_row":   5,
            "end_row":     11,
            "ticker_col":  "A",
            "returns_col": "G",
            "no_sort":     True,
            "market":      "US",
        },
        "ETFs US": {
            # Row span covers the etfdb top-AUM list (~200) plus the curated
            # sector universe appended by ensure_sector_etfs_listed (~155).
            "start_row":   3,
            "end_row":     400,
            "ticker_col":  "B",
            "returns_col": "F",
            "no_sort":     False,
            "market":      "US",
        },
        "Commodity ETFs": {
            "start_row":   4,
            "end_row":     13,
            "ticker_col":  "B",
            "returns_col": "F",
            "no_sort":     False,
            "market":      "US",
        },
    }

    def __init__(self, sheet_client: GoogleSheetClient):
        self.sheet_client = sheet_client

    def _update_sheet(self, sheet_name: str, cfg: dict):
        print(f"Updating {sheet_name} (manual)...")

        ws        = self.sheet_client.get_worksheet(sheet_name)
        start_row = cfg["start_row"]
        end_row   = cfg["end_row"]
        tc        = cfg["ticker_col"]
        rc        = cfg["returns_col"]

        # 1. Read tickers already in the sheet ────────────────
        ticker_rows = ws.get(f"{tc}{start_row}:{tc}{end_row}")
        tickers = []  # [(sheet_row, ticker), ...]
        for i in range(end_row - start_row + 1):
            cell = ticker_rows[i] if i < len(ticker_rows) else []
            t = cell[0].strip() if cell and len(cell) > 0 else ""
            if t:
                tickers.append((start_row + i, t))

        if not tickers:
            print(f"  [SKIP] No tickers found in {sheet_name}.")
            return

        # 2. Batch download price history from yfinance ──────
        symbols    = [t for _, t in tickers]
        end_date   = datetime.now()
        start_date = end_date - relativedelta(years=4)

        data = yf.download(
            symbols,
            start       = start_date,
            auto_adjust = True,
            progress    = False,
        )

        # 3. Build per-row return updates ─────────────────────
        start_col_idx  = ord(rc) - ord("A")
        end_col_letter = chr(start_col_idx + 7 + ord("A"))

        price_updates = []
        for sheet_row, ticker in tickers:
            try:
                close_series = _extract_close(data, ticker, symbols)
                if close_series is None or close_series.empty:
                    raise ValueError(f"no data for {ticker}")
                current_price = ReturnCalculator.last_confirmed_close(close_series)
                returns       = ReturnCalculator.calculate(close_series, current_price)
            except Exception as e:
                print(f"  [WARN] {ticker} price fetch failed: {e}")
                returns = ["NA"] * 8
            price_updates.append({
                "range":  f"{rc}{sheet_row}:{end_col_letter}{sheet_row}",
                "values": [ReturnCalculator.clean(returns)],
            })

        self.sheet_client.batch_update(ws, price_updates)

        # 4. Sort by 5D return desc (unless disabled) ─────────
        if not cfg["no_sort"]:
            five_d_col   = start_col_idx + 3            # 1-based col of 5D
            end_data_row = start_row + len(tickers) - 1
            ws.sort(
                (five_d_col, "des"),
                range=f"A{start_row}:{end_col_letter}{end_data_row}",
            )

        # 5. Update metadata cells ────────────────────────────
        price_as_of, updated_at = _make_metadata(cfg["market"])
        self.sheet_client.batch_update(ws, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])

        print(f"{sheet_name} (manual) updated OK\n")

    SECTOR_TAB = "ETFs US by Sector"

    def ensure_sector_etfs_listed(self):
        """Append any curated sector ETF missing from the 'ETFs US' sheet.

        The sheet is populated from etfdb's top-equity-by-AUM page, which is
        dominated by broad-market funds — most true sector ETFs never appear.
        This tops the list up with the curated universe so the per-sector
        views have real depth (Real Estate went from zero ETFs to fifteen).

        Only Ticker/Name/AUM are written here; update_sheet computes Price and
        the 1D..3Y returns from yfinance history for every row afterwards, so
        the appended tickers get the same treatment as the scraped ones.
        Existing rows are never touched.
        """
        if not _sector_universe:
            print("  [SKIP] curated sector universe unavailable.")
            return

        print("Topping up ETFs US with curated sector ETFs...")
        ws = self.sheet_client.get_worksheet("ETFs US")
        cfg = self.SHEET_CONFIGS["ETFs US"]
        start_row = cfg["start_row"]

        # Existing tickers (col B) and the first free row beneath them.
        #
        # gspread trims trailing blank cells, so ws.get() can return short or
        # empty entries. Index by absolute sheet row rather than by position
        # in the returned list, and derive next_row from the LAST occupied row
        # instead of a count of non-blank ones — the list is not necessarily
        # contiguous, and counting lands inside the existing data when it
        # isn't, overwriting live rows and duplicating every ticket it hits.
        existing_rows = ws.get(f"B{start_row}:B{cfg['end_row']}")
        have, last_used = set(), start_row - 1
        for offset, r in enumerate(existing_rows):
            ticker = (r[0].strip().upper() if r and len(r) > 0 and r[0] else "")
            if ticker:
                have.add(ticker)
                last_used = start_row + offset
        next_row = last_used + 1

        missing = [t for t in _sector_universe.all_tickers() if t not in have]
        if not missing:
            print("  ETFs US already contains every curated sector ETF.\n")
            return

        def _meta(ticker):
            """(ticker, name, aum_formatted) from yfinance; None if unusable."""
            try:
                info = yf.Ticker(ticker).info
                name = info.get("shortName") or info.get("longName")
                aum = info.get("totalAssets")
                if not name:
                    return None
                if aum:
                    aum_txt = (f"${aum / 1e9:.2f}B" if aum >= 1e9
                               else f"${aum / 1e6:.0f}M")
                else:
                    aum_txt = ""
                return (ticker, name, aum_txt)
            except Exception:
                return None

        with ThreadPoolExecutor(max_workers=12) as pool:
            fetched = [m for m in pool.map(_meta, missing) if m]

        if not fetched:
            print("  [SKIP] no metadata resolved for the missing tickers.\n")
            return

        if next_row + len(fetched) - 1 > cfg["end_row"]:
            print(f"  [WARN] appending {len(fetched)} rows would pass "
                  f"end_row={cfg['end_row']}; raise it in SHEET_CONFIGS.")
            fetched = fetched[: max(0, cfg["end_row"] - next_row + 1)]

        # Safety net: never write over a row that already holds a ticker. If
        # next_row is wrong for any reason, abort rather than corrupt the list
        # (a bad next_row duplicates every ETF it lands on).
        occupied = ws.get(f"B{next_row}:B{next_row + len(fetched) - 1}")
        if any(r and len(r) > 0 and str(r[0]).strip() for r in occupied):
            print(f"  [ABORT] rows {next_row}+ are not empty; refusing to "
                  f"overwrite existing ETFs. Nothing was written.")
            return

        # Ticker=B, Name=C, AUM(formatted)=E — matches the etfdb layout that
        # build_sector_tab reads (B3:M<end_row> -> ticker, name, _, aum, price...).
        updates = []
        for i, (ticker, name, aum_txt) in enumerate(fetched):
            row = next_row + i
            updates.append({"range": f"B{row}:C{row}", "values": [[ticker, name]]})
            if aum_txt:
                updates.append({"range": f"E{row}", "values": [[aum_txt]]})

        self.sheet_client.batch_update(ws, updates)
        print(f"  Appended {len(fetched)} sector ETF(s) to ETFs US "
              f"(rows {next_row}-{next_row + len(fetched) - 1}).\n")

    def build_sector_tab(self):
        """Read the (just-refreshed) ETFs US rows, classify each ETF into a
        sector/style bucket, and write the 'ETFs US by Sector' tab:
            [Sector, Ticker, Name, AUM, Price, 1D, 5D, 1M, 3M, 6M, 1Y, 3Y]
        sorted by Sector then 5D desc. The user creates the (empty) tab once;
        this populates it."""
        print(f"Building {self.SECTOR_TAB}...")
        try:
            ws_out = self.sheet_client.get_worksheet(self.SECTOR_TAB)
        except Exception:
            print(f"  [SKIP] Worksheet '{self.SECTOR_TAB}' not found — "
                  f"create an empty tab with that exact name first.")
            return

        src = self.sheet_client.get_worksheet("ETFs US")
        # ETFs US: Ticker=B, Name=C, AUM(formatted)=E, Price=F, returns G:M
        rows = src.get(f"B3:M{self.SHEET_CONFIGS['ETFs US']['end_row']}")

        out_rows = []
        raw = []  # (ticker, name, aum, price, [7 returns])
        for r in rows:
            r = list(r) + [""] * (12 - len(r))   # pad to B..M width
            ticker = (r[0] or "").strip()
            if not ticker:
                continue
            name  = (r[1] or "").strip()          # C
            aum   = (r[3] or "").strip()          # E (formatted AUM)
            price = (r[4] or "").strip()          # F
            rets  = [(r[5 + i] or "").strip() for i in range(7)]  # G..M (1D..3Y)
            raw.append((ticker, name, aum, price, rets))

        if not raw:
            print("  [SKIP] No ETFs US rows to classify.")
            return

        sectors = classify_etf_sectors([t for t, *_ in raw])

        # The etfdb-sourced list is ranked by AUM, so it is overwhelmingly
        # broad-market/style funds and carries almost no depth per sector.
        # Pin the curated sector universe on top of it: its sector is taken
        # from the curated map (yfinance's `category` disagrees with GICS for
        # PAVE/GRID/URA/COPX and would scatter them into the wrong bucket).
        curated = _sector_universe.ticker_to_sector() if _sector_universe else {}

        for ticker, name, aum, price, rets in raw:
            sector = curated.get(ticker.upper()) or sectors.get(ticker.upper(), "Other")
            sub = (_sector_universe.sub_industry(sector, name)
                   if _sector_universe else sector)
            # 5D (rets[1]) numeric for sort
            try:
                five_d = float(str(rets[1]).replace("%", "").replace("+", ""))
            except (ValueError, TypeError):
                five_d = float("-inf")
            out_rows.append((sector, five_d,
                             [sector, sub, ticker, name, aum, _num_or_str(price)]
                             + [_num_or_str(x) for x in rets]))

        # Sort: Sector asc, then 5D desc
        out_rows.sort(key=lambda x: (x[0], -x[1]))
        data = [r[2] for r in out_rows]

        header = ["Sector", "Sub-Industry", "Ticker", "Name", "AUM", "Price",
                  "1D", "5D", "1M", "3M", "6M", "1Y", "3Y"]

        # Clear a generous data area, then write header (row 3) + data (row 4+)
        ws_out.batch_clear(["A3:M400"])
        end_row = 3 + len(data)
        updates = [{"range": "A3:M3", "values": [header]}]
        if data:
            updates.append({"range": f"A4:M{end_row}", "values": data})
        self.sheet_client.batch_update(ws_out, updates)

        price_as_of, updated_at = _make_metadata("US")
        self.sheet_client.batch_update(ws_out, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])
        print(f"{self.SECTOR_TAB}: wrote {len(data)} ETFs across "
              f"{len({r[0] for r in out_rows})} sectors\n")

    LEVERAGED_THEME_TAB = "Leveraged Funds by Theme"

    def build_leveraged_theme_tab(self):
        """Read the (just-refreshed) leveraged fund rows, classify each into a
        theme bucket from its name, and write 'Leveraged Funds by Theme':
            [Theme, Leverage, Ticker, Name, AUM, Price, 1D, 5D, 1M, 3M, 6M, 1Y, 3Y]
        sorted by Theme then 5D desc. The user creates the (empty) tab once."""
        print(f"Building {self.LEVERAGED_THEME_TAB}...")
        try:
            ws_out = self.sheet_client.get_worksheet(self.LEVERAGED_THEME_TAB)
        except Exception:
            print(f"  [SKIP] Worksheet '{self.LEVERAGED_THEME_TAB}' not found — "
                  f"create an empty tab with that exact name first.")
            return

        src = self.sheet_client.get_worksheet("Biggest Leveraged Funds ")
        # Leveraged layout: Ticker=A, Name=B, Leverage=C, AUM(formatted)=E,
        # Price=F, returns G..M. Data starts row 7.
        rows = src.get("A7:M122")

        out_rows = []
        for r in rows:
            r = list(r) + [""] * (13 - len(r))    # pad to A..M width
            ticker = (r[0] or "").strip()
            if not ticker:
                continue
            name     = (r[1] or "").strip()       # B
            leverage = (r[2] or "").strip()       # C
            aum      = (r[4] or "").strip()       # E (formatted AUM)
            price    = (r[5] or "").strip()       # F
            rets     = [(r[6 + i] or "").strip() for i in range(7)]  # G..M
            theme    = _classify_leveraged_theme(name)
            try:
                five_d = float(str(rets[1]).replace("%", "").replace("+", ""))
            except (ValueError, TypeError):
                five_d = float("-inf")
            out_rows.append((theme, five_d,
                             [theme, leverage, ticker, name, aum, _num_or_str(price)]
                             + [_num_or_str(x) for x in rets]))

        if not out_rows:
            print("  [SKIP] No leveraged fund rows to classify.")
            return

        out_rows.sort(key=lambda x: (x[0], -x[1]))
        data = [r[2] for r in out_rows]

        header = ["Theme", "Leverage", "Ticker", "Name", "AUM", "Price",
                  "1D", "5D", "1M", "3M", "6M", "1Y", "3Y"]

        ws_out.batch_clear(["A3:M400"])
        end_row = 3 + len(data)
        updates = [{"range": "A3:M3", "values": [header]}]
        if data:
            updates.append({"range": f"A4:M{end_row}", "values": data})
        self.sheet_client.batch_update(ws_out, updates)

        price_as_of, updated_at = _make_metadata("US")
        self.sheet_client.batch_update(ws_out, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])
        print(f"{self.LEVERAGED_THEME_TAB}: wrote {len(data)} funds across "
              f"{len({r[0] for r in out_rows})} themes\n")

    ETF_LEADERS_TAB       = "ETFs US Sector Leaders"
    LEVERAGED_LEADERS_TAB = "Leveraged Sector Leaders"
    LEADERS_TOP_N         = 1   # single top performer per GICS sector

    def build_etf_sector_leaders_tab(self):
        """Top ETF per GICS sector from 'ETFs US by Sector', ranked by
        consistency across all return periods. Writes
        [Sector, Ticker, Name, AUM, Price, 1D..3Y]."""
        self._build_leaders(
            src_tab=self.SECTOR_TAB, out_tab=self.ETF_LEADERS_TAB,
            src_range="A4:M400",
            # src cols: Sector0 Sub1 Ticker2 Name3 AUM4 Price5 1D6..3Y12
            # The leader boards stay on the 11 GICS sectors, so the
            # Sub-Industry column is read past but not carried through.
            sector_idx=0, returns_idx=list(range(6, 13)),
            out_header=["Sector", "Ticker", "Name", "AUM", "Price",
                        "1D", "5D", "1M", "3M", "6M", "1Y", "3Y"],
            row_builder=lambda rank, r: [r[0], r[2], r[3], r[4],
                                         _num_or_str(r[5])]
                                        + [_num_or_str(x) for x in r[6:13]],
            width="L",
            five_d_out_idx=6,   # out row: Sector,Ticker,Name,AUM,Price,1D,5D
        )

    def build_leveraged_sector_leaders_tab(self):
        """Top leveraged fund per GICS sector from 'Leveraged Funds by Theme'.
        Writes [Sector, Leverage, Ticker, Name, AUM, Price, 1D..3Y]."""
        self._build_leaders(
            src_tab=self.LEVERAGED_THEME_TAB, out_tab=self.LEVERAGED_LEADERS_TAB,
            src_range="A4:M400",
            # src cols: Theme0 Leverage1 Ticker2 Name3 AUM4 Price5 1D6..3Y12
            sector_idx=0, returns_idx=list(range(6, 13)),
            out_header=["Sector", "Leverage", "Ticker", "Name", "AUM",
                        "Price", "1D", "5D", "1M", "3M", "6M", "1Y", "3Y"],
            row_builder=lambda rank, r: [r[0], r[1], r[2], r[3], r[4],
                                         _num_or_str(r[5])]
                                        + [_num_or_str(x) for x in r[6:13]],
            width="M",
            five_d_out_idx=7,   # out row: Sector,Leverage,Ticker,Name,AUM,Price,1D,5D
        )

    def _build_leaders(self, src_tab, out_tab, src_range, sector_idx,
                       returns_idx, out_header, row_builder, width,
                       five_d_out_idx):
        print(f"Building {out_tab}...")
        try:
            ws_out = self.sheet_client.get_worksheet(out_tab)
        except Exception:
            print(f"  [SKIP] Worksheet '{out_tab}' not found — "
                  f"create an empty tab with that exact name first.")
            return
        src = self.sheet_client.get_worksheet(src_tab)
        rows = [list(r) for r in src.get(src_range) if r and str(r[0]).strip()]
        if not rows:
            print(f"  [SKIP] No rows in '{src_tab}'.")
            return

        leaders = sector_leaders(rows, sector_idx, returns_idx,
                                 top_n=self.LEADERS_TOP_N)
        data = [row_builder(rank, r) for rank, r in leaders]

        # Rename sectors to match the S&P 500 Sectors page ("Health Care",
        # "Information Technology"), then order rows by 5D performance desc
        # (best-performing sector's leader first), like that page.
        for row in data:
            row[0] = _SP500_SECTOR_NAMES.get(row[0], row[0])

        def _5d(row):
            v = _to_float(row[five_d_out_idx])
            return v if v is not None else float("-inf")
        data.sort(key=_5d, reverse=True)

        end_row = 3 + len(data)
        ws_out.batch_clear([f"A3:{width}400"])
        updates = [{"range": f"A3:{width}3", "values": [out_header]}]
        if data:
            updates.append({"range": f"A4:{width}{end_row}", "values": data})
        self.sheet_client.batch_update(ws_out, updates)

        price_as_of, updated_at = _make_metadata("US")
        self.sheet_client.batch_update(ws_out, [
            {"range": "A1", "values": [[price_as_of]]},
            {"range": "A2", "values": [[updated_at]]},
        ])
        print(f"{out_tab}: wrote {len(data)} leaders across "
              f"{len({r[0] for r in data})} sectors\n")

    def update_all(self):
        # Top up the ETFs US list with the curated sector universe FIRST, so
        # the appended tickers get Price/returns in the same pass below.
        try:
            self.ensure_sector_etfs_listed()
        except Exception as e:
            print(f"  [ERROR] sector ETF top-up failed: {e}")

        for sheet_name, cfg in self.SHEET_CONFIGS.items():
            try:
                self._update_sheet(sheet_name, cfg)
            except Exception as e:
                print(f"  [ERROR] {sheet_name} manual update failed: {e}")
        # Derive the sector view from the just-refreshed ETFs US list
        try:
            self.build_sector_tab()
        except Exception as e:
            print(f"  [ERROR] {self.SECTOR_TAB} build failed: {e}")
        # Derive the theme view from the just-refreshed Leveraged list
        try:
            self.build_leveraged_theme_tab()
        except Exception as e:
            print(f"  [ERROR] {self.LEVERAGED_THEME_TAB} build failed: {e}")
        # Sector-leader boards (top N per GICS sector) — after the by-sector tabs
        try:
            self.build_etf_sector_leaders_tab()
        except Exception as e:
            print(f"  [ERROR] {self.ETF_LEADERS_TAB} build failed: {e}")
        try:
            self.build_leveraged_sector_leaders_tab()
        except Exception as e:
            print(f"  [ERROR] {self.LEVERAGED_LEADERS_TAB} build failed: {e}")


# ======================================================
# MAIN ORCHESTRATOR
# ======================================================

class MarketUpdater:

    # Zerodha ticker → yfinance symbol for indices that appear in both
    # Global Indices (yfinance) and NIFTY tabs (Zerodha).
    # Zerodha is the authoritative source for these — its returns are injected
    # into Global Indices so both tabs always show identical numbers.
    _ZERODHA_GLOBAL_OVERRIDES = {
        "NIFTY 50": "^NSEI",
    }

    def __init__(self):
        self.config         = Config()
        self.sheet_client   = GoogleSheetClient(self.config)
        self.yahoo          = YahooDataEngine(self.sheet_client)
        self.zerodha        = ZerodhaDataEngine(self.config, self.sheet_client)
        self.global_indices = GlobalIndicesEngine(self.sheet_client)
        self.mutual_funds   = MutualFundsEngine(self.sheet_client)
        self.sp500_sectors  = SP500SectorsEngine(self.sheet_client)
        self.manual_etf     = ManualETFEngine(self.sheet_client)

    def _global_indices_overrides(self) -> dict:
        """Fetch returns from Zerodha for indices shared with NIFTY tabs."""
        overrides = {}
        for zerodha_ticker, yf_symbol in self._ZERODHA_GLOBAL_OVERRIDES.items():
            try:
                returns = self.zerodha.get_returns(zerodha_ticker)
                if returns and returns != ["NA"] * 8:
                    overrides[yf_symbol] = returns
                    print(f"  Global Indices override: {zerodha_ticker} → {yf_symbol} (Zerodha)")
            except Exception as e:
                print(f"  [WARN] Zerodha override failed for {zerodha_ticker}: {e}")
        return overrides

    @property
    def _sheet_map(self):
        return {
            "ETFs India":                   lambda: self.yahoo.update_sheet("ETFs India", "C7:C100", 7, "E", market="IN"),
            "Crypto":                        lambda: self.yahoo.update_sheet("Crypto", "B104:B118", 104, "D", market="CRYPTO"),
            "Global Indices":               lambda: self.global_indices.update_global_indices(self._global_indices_overrides()),
            "S&P 500 Sectors":             self.sp500_sectors.update_sp500_sectors,
            "Mutual Funds":                 self.mutual_funds.update_mutual_funds,
            "NIFTY Sectors":                self.zerodha.update_nifty_sectors,
            "NIFTY Indices":                self.zerodha.update_nifty_indices,
            "NIFTY500Moment.50":            self.yahoo.update_nifty_momentum_50,
            "Manual ETF Sheets":            self.manual_etf.update_all,
            **{
                name: (lambda n, c: lambda: self.manual_etf._update_sheet(n, c))(name, cfg)
                for name, cfg in ManualETFEngine.SHEET_CONFIGS.items()
            },
        }

    def run_single(self, sheet_name: str):
        sheet_map = self._sheet_map
        if sheet_name not in sheet_map:
            print(f"Unknown sheet '{sheet_name}'. Available sheets:")
            for name in sheet_map:
                print(f"  - {name}")
            return
        print(f"\n===== UPDATING: {sheet_name} =====\n")
        sheet_map[sheet_name]()
        print(f"===== {sheet_name} COMPLETE OK\n")

    def run(self):

        print("\n===== RUNNING MARKET DATABASE UPDATE =====\n")

        # yfinance is not thread-safe when multiple yf.download() calls run
        # concurrently — it uses shared internal state that causes
        # "dictionary changed size during iteration" errors.
        # Fix: run all Yahoo sheets sequentially in one worker thread while
        # the other independent engines (MF, global indices, Zerodha) run
        # in parallel alongside them.

        def run_yfinance_sequential():
            """
            All yfinance calls run in a single sequential block.
            yfinance uses shared internal state that causes
            'dictionary changed size during iteration' errors when
            multiple yf.download() calls run concurrently.
            """
            for name, fn in [
                ("ETFs India",         lambda: self.yahoo.update_sheet("ETFs India", "C7:C100", 7, "E")),
                ("Crypto",             lambda: self.yahoo.update_sheet("Crypto", "B104:B118", 104, "D")),
                ("Global Indices",     lambda: self.global_indices.update_global_indices(self._global_indices_overrides())),
                ("S&P500 Sectors",     self.sp500_sectors.update_sp500_sectors),
                ("NIFTY500Moment.50",  self.yahoo.update_nifty_momentum_50),
                ("Manual ETF Sheets",  self.manual_etf.update_all),
            ]:
                try:
                    fn()
                except Exception as e:
                    print(f"  [ERROR] {name} failed: {e}")

        # Zerodha (Kite API) and Mutual Funds (mfapi.in) are fully independent
        # of yfinance and can run concurrently alongside the yfinance block.
        tasks = [
            ("yfinance",         run_yfinance_sequential),
            ("Mutual Funds",     self.mutual_funds.update_mutual_funds),
            ("NIFTY Sectors",    self.zerodha.update_nifty_sectors),
            ("NIFTY Indices",    self.zerodha.update_nifty_indices),
        ]

        with ThreadPoolExecutor(max_workers=len(tasks)) as pool:
            future_to_name = {pool.submit(fn): name for name, fn in tasks}
            for future in as_completed(future_to_name):
                name = future_to_name[future]
                try:
                    future.result()
                except Exception as e:
                    print(f"  [ERROR] {name} failed: {e}")

        print("===== ALL UPDATES COMPLETE OK\n")


# ======================================================
# ENTRY POINT
# ======================================================

if __name__ == "__main__":
    import sys
    updater = MarketUpdater()
    if len(sys.argv) > 1:
        updater.run_single(" ".join(sys.argv[1:]))
    else:
        updater.run()