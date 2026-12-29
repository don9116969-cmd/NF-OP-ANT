"""Read-only replay against a pinned completed-session archive."""
import gzip
import hashlib
import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd

from src.data.live_feed import LiveFeed, CHECKPOINT
from src.data.paper_depth import MarketDepth
from src.paper_execution import paper_only
from src.standby import Standby, SPOT, BANK, MIN


def main():
    paper_only()
    date = json.loads(gzip.decompress(CHECKPOINT.read_bytes()))[0]
    now = datetime.fromisoformat(date+"T13:02:24")
    first = now.replace(hour=9,minute=15,second=0)
    end = now.replace(second=0)-MIN
    frames = {}
    state=json.loads(Path("data/futures_state.json").read_bytes())
    if (state.get("last_1m_bar") or "")[:10]!=date:
        raise RuntimeError("No same-day F1 checkpoint for archive verification")
    token=state["active_token"]
    for symbol,file in ((SPOT,"nifty_1min_real"),(BANK,"banknifty_1min_real"),(token,"nifty_fut_1min_real")):
        df=pd.read_csv(f"data/{file}.csv",parse_dates=["timestamp"])
        df=df[df.timestamp.between(first-timedelta(days=26),end)]
        frames[symbol]={t:(o,h,l,c,v) for t,o,h,l,c,v in df.itertuples(index=False,name=None)}

    def read(key,left,right,*args,**kw):
        assert right<=end
        return {t:row for t,row in frames[key].items() if left<=t<=right}

    with patch.dict(os.environ,NFOP_NINE="1"),patch("src.standby.future_token",return_value=token):
        api=SimpleNamespace(getCandleData=None)
        depth=MarketDepth(api,live=True)
        depth.connected.set()
        feed=LiveFeed(depth,"data/nifty_1min_real.csv",lambda:now)
        trader=SimpleNamespace(smart_api=api,feed=feed,broker=SimpleNamespace(depth=depth))
        standby=Standby(trader)
        standby.feed.tape.download=standby.feed.download=read
        assert standby.prepare(now),standby.issue
        digest=hashlib.sha256(CHECKPOINT.read_bytes()).hexdigest()
        feed.restore(now.date(),digest,verified=standby.verified(now))
        assert len(feed.frame(now).attrs["confirmed"])==227
        assert feed.stream().closed[SPOT][end][3]==frames[SPOT][end][3]
        assert standby.verified(now+MIN) is None
        print("Verified independent index prefixes, 227 closed NIFTY minutes and F1 interval",date)


if __name__=="__main__":
    main()
