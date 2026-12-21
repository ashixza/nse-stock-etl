import os, sys, io, csv, zipfile, datetime as dt
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from unittest import mock
from etl import nse_scraper as S

NEW = "TradDt,BizDt,Sgmt,Src,FinInstrmTp,FinInstrmId,ISIN,TckrSymb,SctySrs,OpnPric,HghPric,LwPric,ClsPric,LastPric,PrvsClsgPric,TtlTradgVol,TtlTrfVal,TtlNbOfTxsExctd\n2024-11-18,x,CM,NSE,STK,1,INE1,ABC,EQ,1,2,0.5,1.5,1.4,1.1,100,150,7\n"
OLD = "SYMBOL,SERIES,OPEN,HIGH,LOW,CLOSE,LAST,PREVCLOSE,TOTTRDQTY,TOTTRDVAL,TIMESTAMP,\nXYZ,EQ,1,2,0.5,1.5,1.4,1.1,100,150,16-JUN-2010,\n"

def zipped(text):
    b = io.BytesIO(); z = zipfile.ZipFile(b, "w"); z.writestr("f.csv", text); z.close(); return b.getvalue()

class R:
    def __init__(s, code, content=b""): s.status_code, s.content = code, content
    def raise_for_status(s): pass

def test_new_and_old_formats_normalise():
    sess = mock.Mock(); sess.headers = {}
    sess.get.return_value = R(200, zipped(NEW))
    rows = list(csv.reader(io.StringIO(S.fetch_day(dt.date(2024, 11, 18), sess))))
    assert rows[0] == S.COLS and rows[1][:3] == ["2024-11-18", "ABC", "EQ"] and rows[1][-1] == "7"
    sess.get.return_value = R(200, zipped(OLD))
    rows = list(csv.reader(io.StringIO(S.fetch_day(dt.date(2010, 6, 16), sess))))
    assert rows[1][:4] == ["2010-06-16", "XYZ", "EQ", ""] and rows[1][4:8] == ["1", "2", "0.5", "1.5"]

def test_holiday_returns_none():
    sess = mock.Mock(); sess.headers = {}; sess.get.return_value = R(404)
    assert S.fetch_day(dt.date(2024, 1, 26), sess) is None

def test_weekdays_skip_weekend():
    assert [d.day for d in S.weekdays(dt.date(2024, 11, 15), dt.date(2024, 11, 19))] == [15, 18, 19]
