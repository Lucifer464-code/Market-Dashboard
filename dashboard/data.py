"""
Google Sheets data loader.

Every public function is cached for 8 hours (TTL = 28800 s).
The service account JSON is read from st.secrets["GOOGLE_SERVICE_ACCOUNT"].
"""

import gspread
import pandas as pd
import streamlit as st
from google.auth.transport.requests import AuthorizedSession
from google.oauth2.service_account import Credentials

SHEET_ID = "1uJoD2JRvzRpn2KHJa80aZADQ2DfRwm2qbZKMuv0PKBM"
SCOPES   = ["https://www.googleapis.com/auth/spreadsheets.readonly"]

# The "ETFs US by Sector" / "Leveraged Funds by Theme" tabs carry raw bucket
# names, while the *Sector Leaders* tabs are written with S&P 500 sector names
# (database.py applies this same map before writing). Apply it on read so
# sector values from the two tabs compare equal. Keep in sync with
# database.py::_SP500_SECTOR_NAMES.
SP500_SECTOR_NAMES = {
    "Healthcare": "Health Care",
    "Technology": "Information Technology",
}


# ── Connection ────────────────────────────────────────────

@st.cache_resource
def _client():
    info  = dict(st.secrets["GOOGLE_SERVICE_ACCOUNT"])
    creds = Credentials.from_service_account_info(info, scopes=SCOPES)
    return gspread.authorize(creds)


@st.cache_resource
def _http_session():
    """Authorized HTTP session for direct Sheets v4 API calls (needed for
    hyperlink metadata, which gspread.get() strips)."""
    info  = dict(st.secrets["GOOGLE_SERVICE_ACCOUNT"])
    creds = Credentials.from_service_account_info(info, scopes=SCOPES)
    return AuthorizedSession(creds)


@st.cache_resource
def _spreadsheet():
    """The opened spreadsheet handle.

    open_by_key costs a full API round trip (~1.3s), and _ws() called it on
    every single lookup — 28 call sites, several of them hit more than once
    per page (_attach_col_links re-opens the sheet per link column). That put
    a couple of seconds of pure connection overhead in front of every section
    before a single cell was read. The handle is just an ID wrapper, so it is
    safe to hold for the life of the process."""
    return _client().open_by_key(SHEET_ID)


@st.cache_resource
def _real_ws(name: str):
    """Worksheet handle by title, cached per name.

    worksheet(name) is itself a round trip (it fetches sheet metadata to
    resolve the title), so caching the handle removes that cost too. Cell
    reads still go to the API on every call, so data stays as fresh as the
    @st.cache_data TTL on the loaders allows — only the connection plumbing
    is reused."""
    return _spreadsheet().worksheet(name)


# ── Batched range prefetch ────────────────────────────────
#
# The Sheets v4 `values` endpoint charges a flat toll per REQUEST on this
# project — measured at ~10.5s whether the range is 4 cells or a whole tab,
# and whether one range is asked for or twenty-four. Reading 4 cells and
# reading every tab in the spreadsheet both took 10.9s; the cost is the round
# trip, not the payload.
#
# The page used to pay that toll once per loader: ~23 serial reads, so a cold
# load sat behind roughly four minutes of pure request overhead before the
# first table rendered. Fetching every range the page needs in a single
# values:batchGet collapses that to one toll (~11s measured for all 24 tabs,
# 19,379 cells) — a ~22x speedup on identical data.
#
# Loaders are left untouched: `_ws(name)` returns a shim whose `.get(range)`
# is served from the prefetched payload, so each loader still reads the range
# it asks for and only falls back to a live request on a cache miss.

# Every (tab, range) the section loaders read. Keep in sync with the loaders
# below — a range missing here is not an error, it just falls back to its own
# request (and pays the full toll).
_PREFETCH_RANGES: list[tuple[str, str]] = [
    ("S&P500 Sectors",                "B3:K14"),
    ("Global Indices",                "B4:K17"),
    ("Global Indices",                "B22:K80"),
    ("NIFTY Indices",                 "B3:M17"),
    ("NIFTY Indices",                 "B20:M28"),
    ("NIFTY Sectors",                 "B3:M17"),
    ("NIFTY500Moment.50",             "O4:X40"),
    ("NIFTY500Moment.50",             "B66:E103"),
    ("NIFTY500Moment.50",             "H66:K83"),
    ("ETFs US",                       "B2:M400"),
    ("ETFs US by Sector",             "A3:M400"),
    ("Leveraged Funds by Theme",      "A3:M400"),
    ("ETFs US Sector Leaders",        "A3:L400"),
    ("Leveraged Sector Leaders",      "A3:M400"),
    ("Biggest Leveraged Funds ",      "A6:M122"),
    ("ETFs India",                    "B6:L100"),
    ("Commodity ETFs",                "B3:N40"),
    ("Biggest Leveraged Funds(Com.)", "A4:N40"),
    ("Crypto",                        "A103:K118"),
    ("Mutual Funds India",            "B2:G67"),
    ("Top G&L US",                    "A4:D19"),
    ("Top G&L US",                    "F4:I19"),
    ("Top G&L India",                 "A4:D19"),
    ("Top G&L India",                 "F4:I19"),
    ("ATH US",                        "A4:M200"),
    ("ATH India",                     "A4:M200"),
    ("Indian Investor Update",        "B2:F500"),
    ("Hedge Funds ",                  "A4:G15"),
    ("Top Hedge Fund Investments",    "B1:I11"),
]

# Tabs whose A1:A2 metadata stamp the page header (load_stocks_metadata).
_PREFETCH_META_TABS = [
    "ATH US", "ATH India", "Top G&L US", "Top G&L India",
    "Global Indices", "S&P500 Sectors", "NIFTY Indices", "NIFTY Sectors",
    "NIFTY500Moment.50", "ETFs US", "ETFs US Sector Leaders",
    "Biggest Leveraged Funds ", "Leveraged Sector Leaders", "ETFs India",
    "Commodity ETFs", "Biggest Leveraged Funds(Com.)", "Crypto",
    "Mutual Funds India",
]


@st.cache_data(ttl=28800)
def _prefetch() -> dict:
    """All page ranges in one values:batchGet, keyed by (tab, range).

    Returns {(sheet_title, range_str): list[list[str]]}. A failure here is
    non-fatal: an empty dict simply means every loader falls back to its own
    request, which is the old behaviour.
    """
    ranges = list(_PREFETCH_RANGES) + [(t, "A1:A2") for t in _PREFETCH_META_TABS]
    # Dedupe while preserving order — the response is positional, so the
    # request list and the keys must line up exactly.
    seen, ordered = set(), []
    for key in ranges:
        if key not in seen:
            seen.add(key)
            ordered.append(key)

    try:
        resp = _http_session().get(
            f"https://sheets.googleapis.com/v4/spreadsheets/{SHEET_ID}/values:batchGet",
            params={
                # Quote the title so names with spaces/punctuation parse, and
                # majorDimension=ROWS matches what gspread's .get() returns.
                "ranges":         [f"'{t}'!{r}" for t, r in ordered],
                "majorDimension": "ROWS",
            },
            timeout=180,
        )
        resp.raise_for_status()
        value_ranges = resp.json().get("valueRanges", [])
    except Exception:
        return {}

    if len(value_ranges) != len(ordered):
        # Positional alignment is the only thing tying values back to keys.
        # If the API returned a different count, trust nothing.
        return {}

    return {
        key: vr.get("values", [])
        for key, vr in zip(ordered, value_ranges)
    }


class _PrefetchedWorksheet:
    """gspread worksheet stand-in that answers `.get(range)` from the batch.

    Only `.get()` is served locally; everything else proxies to the real
    worksheet, so callers needing other gspread behaviour are unaffected.
    """

    __slots__ = ("_title", "_cache", "_real")

    def __init__(self, title: str, cache: dict):
        self._title = title
        self._cache = cache
        self._real  = None

    def _realize(self):
        if self._real is None:
            self._real = _real_ws(self._title)
        return self._real

    def get(self, range_str: str, **kwargs):
        # kwargs (value_render_option etc.) change what the API returns, so a
        # prefetched plain-value payload cannot answer those — go live.
        if not kwargs:
            hit = self._cache.get((self._title, range_str))
            if hit is not None:
                return hit
        return self._realize().get(range_str, **kwargs)

    def __getattr__(self, item):
        return getattr(self._realize(), item)


def _ws(name: str):
    """Worksheet handle for `name`, backed by the batched prefetch."""
    return _PrefetchedWorksheet(name, _prefetch())


def _fetch_links(sheet_title: str, range_str: str) -> list[str | None]:
    """Return per-row hyperlinks for the FIRST column of `range_str`.
    Pass a single-column range (e.g. 'B3:B17') to fetch links for that column.
    Length matches the row span of the range. Cells without a hyperlink
    return None.
    """
    url = f"https://sheets.googleapis.com/v4/spreadsheets/{SHEET_ID}"
    resp = _http_session().get(
        url,
        params={
            "ranges": f"'{sheet_title}'!{range_str}",
            "includeGridData": "true",
            "fields": "sheets(data(rowData(values(hyperlink))))",
        },
    )
    resp.raise_for_status()
    data = resp.json()
    try:
        rows = data["sheets"][0]["data"][0].get("rowData", [])
    except (KeyError, IndexError):
        return []
    out: list[str | None] = []
    for row in rows:
        cells = row.get("values") or [{}]
        out.append(cells[0].get("hyperlink"))
    return out


# ── Range → DataFrame ─────────────────────────────────────

def _expected_col_count(range_str: str) -> int | None:
    """Parse a sheet range like 'B3:L17' and return the column span (11)."""
    import re
    m = re.match(r"^([A-Za-z]+)\d+:([A-Za-z]+)\d+$", range_str.strip())
    if not m:
        return None
    def col_to_num(s):
        n = 0
        for c in s.upper():
            n = n * 26 + (ord(c) - 64)
        return n
    return col_to_num(m.group(2)) - col_to_num(m.group(1)) + 1


def _range_to_df(ws, range_str: str, header_idx: int | None = None,
                 keep_blank_cols: bool = False,
                 values: list | None = None) -> pd.DataFrame:
    """
    Read a cell range from a worksheet.
    First non-empty row is treated as headers unless header_idx is specified.
    Completely empty rows are dropped.
    keep_blank_cols=True preserves columns whose header cell is blank
    (instead of silently dropping them) — useful when a sheet column may
    have a missing header but the data is still wanted.
    values: already-fetched cell values for `range_str`. Pass them when the
    caller needs the raw rows anyway (e.g. to feed _attach_col_links) so the
    same range is not fetched twice.
    """
    if values is None:
        values = ws.get(range_str)
    if not values:
        return pd.DataFrame()

    # gspread trims trailing blank cells per row, so a row of width 11 with
    # an empty last cell comes back as length 10. Pad every row up to the
    # column span implied by range_str so the rightmost column survives.
    expected = _expected_col_count(range_str)
    if expected:
        values = [list(r) + [""] * max(0, expected - len(r)) for r in values]

    # Use forced header index or auto-detect
    if header_idx is None:
        header_idx = 0
        for i, row in enumerate(values):
            if sum(1 for c in row if str(c).strip()) >= 2:
                header_idx = i
                break

    headers   = [str(c).strip() for c in values[header_idx]]
    data_rows = values[header_idx + 1 :]

    # Drop completely empty rows
    data_rows = [r for r in data_rows if any(str(c).strip() for c in r)]
    if not data_rows:
        return pd.DataFrame()

    # Normalise row width
    n         = len(headers)
    data_rows = [list(r)[:n] + [""] * max(0, n - len(r)) for r in data_rows]

    # Deduplicate / fill blank header names
    seen  = {}
    clean = []
    for h in headers:
        if not h:
            h = f"_col{len(clean)}"
        if h in seen:
            seen[h] += 1
            h = f"{h}_{seen[h]}"
        else:
            seen[h] = 0
        clean.append(h)

    df = pd.DataFrame(data_rows, columns=clean)
    if not keep_blank_cols:
        # Drop filler columns created for unnamed sheet columns
        df = df.loc[:, ~df.columns.str.startswith("_col")]
    return df


def _attach_col_links(df: pd.DataFrame, sheet_title: str, full_range: str,
                      link_cols: list[tuple[str, str]],
                      header_idx: int = 0,
                      raw_values: list | None = None) -> pd.DataFrame:
    """Augment `df` with one sidecar `__link__<header>` column per entry in
    `link_cols`. Each entry is (sheet_column_letter, df_header_name) — the
    sheet column whose hyperlinks should populate the sidecar for the given
    DataFrame column.

    `full_range` is the range that was passed to `_range_to_df` (e.g.
    'B3:M17') — used only to determine which sheet rows correspond to which
    DataFrame rows after blank-row filtering.
    """
    if df.empty or not link_cols:
        return df

    # We need the range's raw text to detect blank rows the same way
    # `_range_to_df` did, keeping link rows aligned with df rows. The caller
    # has almost always just read exactly this range, so let it hand the
    # values over rather than paying a second identical round trip — that
    # duplicate fetch was a large part of why the NIFTY sections were the
    # slowest on the page (two tables, each re-reading its own range).
    if raw_values is None:
        raw_values = _ws(sheet_title).get(full_range)
    raw_values = raw_values[header_idx + 1:]   # drop header line

    # Derive the row span from the full range (e.g. "B3:M17" -> rows 3..17)
    import re
    m = re.match(r"^([A-Za-z]+)(\d+):([A-Za-z]+)(\d+)$", full_range.strip())
    if not m:
        return df
    start_row = int(m.group(2)) + header_idx + 1
    end_row   = int(m.group(4))

    df = df.copy()
    for sheet_col, df_header in link_cols:
        col_range = f"{sheet_col}{start_row}:{sheet_col}{end_row}"
        links = _fetch_links(sheet_title, col_range)

        aligned: list[str | None] = []
        for row, link in zip(raw_values, links):
            if any(str(c).strip() for c in row):
                aligned.append(link)
            if len(aligned) == len(df):
                break
        while len(aligned) < len(df):
            aligned.append(None)

        df[f"__link__{df_header}"] = aligned

    return df


# ── Last updated ──────────────────────────────────────────

# ── Stocks metadata (price as of + updated at) ────────────

@st.cache_data(ttl=28800)
def load_stocks_metadata(sheet_name: str) -> tuple:
    """
    Reads A1 (price_as_of) and A2 (updated_at) written by stocks_data.py.
    Returns (price_as_of, updated_at) strings.
    """
    ws   = _ws(sheet_name)
    vals = ws.get("A1:A2")
    price_as_of = vals[0][0] if vals and vals[0] else ""
    updated_at  = vals[1][0] if len(vals) > 1 and vals[1] else ""
    return price_as_of, updated_at


# ── Section loaders ───────────────────────────────────────

@st.cache_data(ttl=28800)
def load_sp500_sectors():
    ws = _ws("S&P500 Sectors")
    df = _range_to_df(ws, "B3:K14")
    # Attach hyperlinks for the Sector name col (B)
    links = [("B", df.columns[0])] if not df.empty else []
    return _attach_col_links(df, "S&P500 Sectors", "B3:K14", links)


@st.cache_data(ttl=28800)
def load_global_indices():
    ws = _ws("Global Indices")
    t1 = _range_to_df(ws, "B4:K17")
    t2 = _range_to_df(ws, "B22:K80")
    return t1, t2




@st.cache_data(ttl=28800)
def load_nifty_indices():
    ws = _ws("NIFTY Indices")
    # Read each range once and reuse the raw values for the link sidecars,
    # instead of letting _attach_col_links fetch the same range again.
    r1, r2 = "B3:M17", "B20:M28"
    v1, v2 = ws.get(r1), ws.get(r2)
    t1 = _range_to_df(ws, r1, keep_blank_cols=True, values=v1)
    t2 = _range_to_df(ws, r2, keep_blank_cols=True, values=v2)
    # Attach hyperlinks for the Index Name col (B) and the Tradingview col (M)
    t1_links = [("B", t1.columns[0]), ("M", "Tradingview")] if not t1.empty else []
    t2_links = [("B", t2.columns[0]), ("M", "Tradingview")] if not t2.empty else []
    t1 = _attach_col_links(t1, "NIFTY Indices", r1, t1_links, raw_values=v1)
    t2 = _attach_col_links(t2, "NIFTY Indices", r2, t2_links, raw_values=v2)
    return t1, t2


@st.cache_data(ttl=28800)
def load_nifty_sectors():
    ws = _ws("NIFTY Sectors")
    rng = "B3:M17"
    vals = ws.get(rng)
    df = _range_to_df(ws, rng, keep_blank_cols=True, values=vals)
    links = [("B", df.columns[0]), ("M", "Tradingview")] if not df.empty else []
    return _attach_col_links(df, "NIFTY Sectors", rng, links, raw_values=vals)


@st.cache_data(ttl=28800)
def load_nifty_momentum_50():
    ws = _ws("NIFTY500Moment.50")
    # Consolidated momentum table: header row 4, data rows 5-29.
    # Cols: Name, Mar Cap Rs.Cr., P/E, 1D%, 5D%, 1M%, 3M%, 6M%, 1Y%, 3Y%.
    return _range_to_df(ws, "O4:X40")


@st.cache_data(ttl=28800)
def load_nifty500_sectors():
    ws = _ws("NIFTY500Moment.50")
    return _range_to_df(ws, "B66:E103")


@st.cache_data(ttl=28800)
def load_nifty_momentum_sectors():
    ws = _ws("NIFTY500Moment.50")
    return _range_to_df(ws, "H66:K83")


@st.cache_data(ttl=28800)
def load_etfs_us():
    ws = _ws("ETFs US")
    return _range_to_df(ws, "B2:M400")


@st.cache_data(ttl=28800)
def load_etfs_us_by_sector():
    ws = _ws("ETFs US by Sector")
    # Header row 3, data from row 4.
    # Cols: Sector, Sub-Industry, Ticker, Name, AUM, Price, 1D..3Y.
    return _range_to_df(ws, "A3:M400", header_idx=0)


@st.cache_data(ttl=28800)
def load_leveraged_by_theme():
    ws = _ws("Leveraged Funds by Theme")
    # Header row 3, data from row 4. Cols: Theme, Leverage, Ticker, Name, AUM,
    # Price, 1D..3Y.
    return _range_to_df(ws, "A3:M400", header_idx=0)


@st.cache_data(ttl=28800)
def load_etf_sector_leaders():
    ws = _ws("ETFs US Sector Leaders")
    # Cols: Sector, Ticker, Name, AUM, Price, 1D..3Y.
    return _range_to_df(ws, "A3:L400", header_idx=0)


@st.cache_data(ttl=28800)
def load_leveraged_sector_leaders():
    ws = _ws("Leveraged Sector Leaders")
    # Cols: Sector, Leverage, Ticker, Name, AUM, Price, 1D..3Y.
    return _range_to_df(ws, "A3:M400", header_idx=0)


@st.cache_data(ttl=28800)
def load_leveraged_funds():
    ws = _ws("Biggest Leveraged Funds ")   # trailing space is intentional
    return _range_to_df(ws, "A6:M122", header_idx=0)


@st.cache_data(ttl=28800)
def load_etfs_india():
    ws = _ws("ETFs India")
    return _range_to_df(ws, "B6:L100", header_idx=0)


@st.cache_data(ttl=28800)
def load_commodity_etfs():
    ws = _ws("Commodity ETFs")
    # Header row 3, data from row 4. Generous lower bound so new rows appear.
    return _range_to_df(ws, "B3:N40", header_idx=0)


@st.cache_data(ttl=28800)
def load_leveraged_commodity_funds():
    ws = _ws("Biggest Leveraged Funds(Com.)")
    # Header row 4, data from row 5. Generous lower bound so new rows appear.
    return _range_to_df(ws, "A4:N40", header_idx=0)


@st.cache_data(ttl=28800)
def load_crypto():
    ws = _ws("Crypto")
    return _range_to_df(ws, "A103:K118", header_idx=0)


@st.cache_data(ttl=28800)
def load_mutual_funds():
    ws = _ws("Mutual Funds India")
    return _range_to_df(ws, "B2:G67")


@st.cache_data(ttl=28800)
def load_gl_us():
    ws      = _ws("Top G&L US")
    gainers = _range_to_df(ws, "A4:D19")
    losers  = _range_to_df(ws, "F4:I19")
    return gainers, losers


@st.cache_data(ttl=28800)
def load_gl_india():
    ws      = _ws("Top G&L India")
    gainers = _range_to_df(ws, "A4:D19")
    losers  = _range_to_df(ws, "F4:I19")
    return gainers, losers


@st.cache_data(ttl=28800)
def load_ath_us():
    ws = _ws("ATH US")
    return _range_to_df(ws, "A4:M200")


@st.cache_data(ttl=28800)
def load_ath_india():
    ws = _ws("ATH India")
    return _range_to_df(ws, "A4:M200")


@st.cache_data(ttl=28800)
def load_investor_holdings():
    ws = _ws("Indian Investor Update")
    return _range_to_df(ws, "B2:F500")


@st.cache_data(ttl=28800)
def load_hedge_funds():
    ws = _ws("Hedge Funds ")   # trailing space is intentional
    return _range_to_df(ws, "A4:G15")


@st.cache_data(ttl=28800)
def load_top_hedge_fund_investments():
    ws = _ws("Top Hedge Fund Investments")
    return _range_to_df(ws, "B1:I11")
