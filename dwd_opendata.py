"""DWD open data の新しい置き場所（/weather/nwp/v1/m/…）を読む共通部品。

Why (2026-12-05): DWD が 2026-12-04 ごろ旧パス（/weather/nwp/icon{,-eu,-d2}/grib/{HH}/{param}/…grib2.bz2）
を廃止し、ICON 全球・EU・D2 の定時実行が全部「no cycle available」で落ちた。新しい形は

    https://opendata.dwd.de/weather/nwp/v1/m/{model}/p/{PARAM}/r/{YYYY-MM-DDTHH:00}/s/PT{hhh}H{mm}M.grib2

  - 圧縮なし（.bz2 ではない）。変数名は大文字（T_2M, TOT_PREC, WW, VMAX_10M, CLAT, CLON …）。
  - ICON-EU・ICON-D2 も ICON 本来の三角格子（GRIB の grid template 101）だけ。旧来の
    regular-lat-lon 版は配られていない。セル中心は同じ回の CLAT/CLON（PT000H00M）。
  - ICON-D2 の TOT_PREC は 15 分ごとに別ファイル（PT005H00M は +5:00 ちょうど）。
"""
from http.client import IncompleteRead
import urllib.error
import urllib.request
import time
from datetime import datetime

import numpy as np

BASE = "https://opendata.dwd.de/weather/nwp/v1/m"
UA = {"User-Agent": "multi-weather/1.0 (+https://qconp.com)"}


def run_id(date: str, hh: str) -> str:
    """'20261204', '12' → '2026-12-04T12%3A00'（URL では ':' を符号化する）。"""
    return f"{date[0:4]}-{date[4:6]}-{date[6:8]}T{hh}%3A00"


def url(model: str, param: str, date: str, hh: str, step: int, minute: int = 0) -> str:
    return f"{BASE}/{model}/p/{param.upper()}/r/{run_id(date, hh)}/s/PT{step:03d}H{minute:02d}M.grib2"


def http(u: str, method: str = "GET", tries: int = 4) -> bytes:
    err = None
    for attempt in range(tries):
        req = urllib.request.Request(u, headers=dict(UA), method=method)
        try:
            with urllib.request.urlopen(req, timeout=180) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code < 500:
                raise
            err = e
        except (urllib.error.URLError, IncompleteRead, TimeoutError, ConnectionError) as e:
            err = e
        time.sleep(3 * 2 ** attempt)
    raise err


def nearest_cells(clat: np.ndarray, clon: np.ndarray, lat: np.ndarray, lon: np.ndarray, max_km: float):
    """点（lat, lon 同形の配列）ごとに最寄りのセル番号を返す。max_km より遠い点は -1（モデルの外）。

    補間はしない: 各点にはセル 1 つの値をそのまま運ぶ（icon_global_update.py と同じ考え方）。
    """
    from scipy.spatial import cKDTree

    def xyz(la, lo):
        la, lo = np.radians(la), np.radians(lo)
        return np.stack([np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo), np.sin(la)], axis=-1)

    tree = cKDTree(xyz(clat.astype(np.float64), clon.astype(np.float64)))
    d, idx = tree.query(xyz(lat.ravel().astype(np.float64), lon.ravel().astype(np.float64)), workers=-1)
    idx = idx.astype(np.int64)
    idx[d * 6371.0 > max_km] = -1   # 弦の長さ ≒ 弧の長さ（数 km では差は無視できる）
    return idx.reshape(lat.shape)


def cycle_age_h(date: str, hh: str, now: datetime) -> float:
    from datetime import timezone
    t = datetime.strptime(date + hh, "%Y%m%d%H").replace(tzinfo=timezone.utc)
    return (now - t).total_seconds() / 3600
