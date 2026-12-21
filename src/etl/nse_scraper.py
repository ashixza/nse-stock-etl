"""Download NSE daily bhavcopy (public end-of-day price files). No Spark needed -> unit testable."""
import csv, io, time, zipfile, datetime as dt
import requests

BASE = "https://nsearchives.nseindia.com/content/"
COLS = ["date", "symbol", "series", "isin", "open", "high", "low", "close", "last",
        "prev_close", "volume", "turnover", "trades"]


def candidate_urls(d: dt.date):
    new = f"{BASE}cm/BhavCopy_NSE_CM_0_0_0_{d:%Y%m%d}_F_0000.csv.zip"
    old = f"{BASE}historical/EQUITIES/{d.year}/{d.strftime('%b').upper()}/cm{d.strftime('%d%b%Y').upper()}bhav.csv.zip"
    return [new, old] if d >= dt.date(2024, 7, 1) else [old, new]


def normalise(day: str, reader):
    for r in reader:
        if "TckrSymb" in r:   # new format (Jul 2024+)
            yield [day, r["TckrSymb"], r["SctySrs"], r["ISIN"], r["OpnPric"], r["HghPric"], r["LwPric"],
                   r["ClsPric"], r["LastPric"], r["PrvsClsgPric"], r["TtlTradgVol"], r["TtlTrfVal"], r["TtlNbOfTxsExctd"]]
        else:                 # old format
            yield [day, r["SYMBOL"], r["SERIES"], r.get("ISIN", ""), r["OPEN"], r["HIGH"], r["LOW"], r["CLOSE"],
                   r["LAST"], r["PREVCLOSE"], r["TOTTRDQTY"], r["TOTTRDVAL"], r.get("TOTALTRADES", "")]


def fetch_day(d: dt.date, session=None, retries=3):
    """Return CSV text (with header) for the day, or None if NSE has no file (weekend/holiday)."""
    s = session or requests.Session()
    s.headers["User-Agent"] = "Mozilla/5.0"
    for url in candidate_urls(d):
        for attempt in range(retries):
            try:
                r = s.get(url, timeout=30)
                if r.status_code == 404:
                    break
                r.raise_for_status()
                z = zipfile.ZipFile(io.BytesIO(r.content))
                txt = z.read(z.namelist()[0]).decode("utf8", "ignore")
                rows = list(normalise(d.isoformat(), csv.DictReader(io.StringIO(txt))))
                out = io.StringIO()
                w = csv.writer(out); w.writerow(COLS); w.writerows(rows)
                return out.getvalue()
            except requests.RequestException:
                time.sleep(2 * (attempt + 1))
    return None


def weekdays(start: dt.date, end: dt.date):
    d = start
    while d <= end:
        if d.weekday() < 5:
            yield d
        d += dt.timedelta(days=1)
