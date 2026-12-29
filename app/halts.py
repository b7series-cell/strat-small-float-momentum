"""US trading halts and resumptions from Nasdaq's public halts feed (all US exchanges).

Free, no API key required. Lists latest halts with reason codes and resumption times in ET.
"""
from __future__ import annotations

import urllib.request
import xml.etree.ElementTree as ET_XML
from datetime import datetime

from .engine import ET

URL = "https://www.nasdaqtrader.com/rss.aspx?feed=tradehalts"
NS = "{http://www.nasdaqtrader.com/}"
REASONS = {
    "LUDP": "Volatility pause", "LUDS": "Volatility pause (straddle)", "M": "Volatility pause",
    "T1": "News pending", "T2": "News released", "T3": "News and resumption times",
    "T5": "Single stock pause", "T6": "Extraordinary market activity", "T7": "Quotation only",
    "T8": "ETF halt", "T12": "More information requested", "H4": "Non-compliance",
    "H9": "Not current in filings", "H10": "SEC suspension", "H11": "Regulatory concern",
    "O1": "Operations halt", "IPO1": "IPO not yet trading", "MWC1": "Market-wide circuit breaker",
    "D": "Security deletion",
}


def _when(day: str, clock: str):
    day, clock = (day or "").strip(), (clock or "").strip()
    if not day or not clock:
        return None
    return datetime.strptime(f"{day} {clock[:8]}", "%m/%d/%Y %H:%M:%S").replace(tzinfo=ET)


def parse(xml: bytes | str) -> list[dict]:
    out = []
    for item in ET_XML.fromstring(xml).iter("item"):
        g = lambda k: (item.findtext(NS + k) or "").strip()
        symbol = g("IssueSymbol")
        halted = _when(g("HaltDate"), g("HaltTime"))
        if not symbol or halted is None:
            continue
        code = g("ReasonCode")
        out.append({
            "symbol": symbol,
            "issue": g("IssueName"),
            "market": g("Market"),
            "code": code,
            "reason": REASONS.get(code, code),
            "halted_at": halted,
            "resume_at": _when(g("ResumptionDate"), g("ResumptionTradeTime")),
        })
    return out


def fetch() -> list[dict]:
    req = urllib.request.Request(URL, headers={"User-Agent": "Mozilla/5.0 (local scanner)"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return parse(r.read())
