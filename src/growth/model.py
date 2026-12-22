"""Portfolio B Growth V1.0. No broker methods. Times are IST minute starts."""
from datetime import date, timedelta
from math import isfinite
import numpy as np
from config import option_charges

VERSION = "Portfolio B Growth V1.0"
BASE = 75000
SLOTS = ("BN1", "NIFTY", "Buffer", "E4")
SIGNALS = {339:"E4", 354:"BN1", 359:"Buffer"}
LIMIT = {"BN1":16000, "NIFTY":6500, "Buffer":10250, "E4":8000}
SELECT = {**LIMIT, "BN1":28000, "Buffer":9500}
SL = {"BN1":.25, "NIFTY":.30, "Buffer":.24, "E4":.22}
TIME = {"BN1":90, "Buffer":30, "E4":45}


def bank_signal(slot, bars, prior, chain):
    """bars maps session minute to OHLC. chain(strike, side, minute) returns traded close."""
    m = next(i for i,s in SIGNALS.items() if s==slot)
    o,c = bars[0][0], bars[m][3]
    sign = (1 if c>o else -1 if c<o else 0)
    if slot == "Buffer":
        a,b = bars[89][3], bars[209][3]
        if not sign or min(sign*(a-o),sign*(b-a))<=0:
            return None
        atm = round(c/100)*100
        quotes = {(k,s,t):chain(k,s,t) for k in (atm-100,atm,atm+100)
                  for s in ("CE","PE") for t in (m,m-30,m-60)}
        if not all(isfinite(x) and x>0 for x in quotes.values()):
            return None
        if abs(c-o)<=.65*max(1,quotes[atm,"CE",m]+quotes[atm,"PE",m]):
            return None
    else:
        high = max(v[1] for i,v in bars.items() if i<=m)
        low = min(v[2] for i,v in bars.items() if i<=m)
        width = max(high-low,1)
        if slot == "E4":
            if abs(c-o)<=.6*width or min(sign*(c-bars[i][3]) for i in (179,m-60))<=0:
                return None
        else:
            loc=(c-low)/width
            sign=1 if c>prior[0] and loc>.8 else -1 if c<prior[1] and loc<.2 else 0
    return "CE" if sign==1 else "PE" if sign==-1 else None


def rank(slot, side, spot, strike):
    if slot=="NIFTY":
        return abs(strike-round(spot/50)*50)
    offset=(strike-round(spot/100)*100)*(1 if side=="CE" else -1)
    if offset >= (0 if slot=="E4" else -200) and offset%100==0:
        return offset
    return None


def eligible(slot, price, volume, lot, cost=1):
    return (volume>0 and price>=(20 if slot=="NIFTY" else 25)
            and price*lot*(1+.005*cost)<=SELECT[slot])


def book(shadow=False):
    return dict(shadow=shadow,balance=BASE,positions={},history=[],losses=0,
                until="",used="",month="",total=0.,armed=False,paused=False)


def month(b,day):
    if b["month"]!=day[:7]:
        b.update(month=day[:7],total=0.,armed=False,paused=False)


def allowed(b,s,day):
    month(b,day)
    if s in b["positions"]:
        return False
    if s=="NIFTY":
        return not b["paused"] and b["used"]!=day
    return s!="BN1" or day>=b["until"]


def capacity(b):
    return min(55000,max(16000,.25*b["balance"])) if b["shadow"] else min(85000,max(16000,.20*b["balance"]))


def size(b,s,day,ep,lot,liquidity,cost=1,*,shared_free=None):
    if not allowed(b,s,day) or not isfinite(ep) or ep<=0 or lot<=0 or ep*lot>LIMIT[s]:
        return 0
    first,step,top=(125000,125000,3) if s=="NIFTY" else (95000,65000,5)
    if b["shadow"]:
        first,step,top=100000,100000,3
    if shared_free is not None:
        from src.portfolios import CAPITAL, account, booked
        key=account(s)
        profit=booked(b,key)
        b=dict(b,balance=CAPITAL[key]+profit,
               positions={k:p for k,p in b["positions"].items() if account(k)==key})
    else:
        profit=b["balance"]-BASE
    n=1 if profit<first else 2+int((profit-first)//step)
    if date.fromisoformat(day).weekday()==4:
        n=min(n,1 if b["shadow"] else 2)
    debit=ep*lot
    free=b["balance"]-sum(p["reserved"] for p in b["positions"].values())
    if shared_free is not None:
        if not isfinite(shared_free) or shared_free<=0:return 0
        free=shared_free
    room=capacity(b)-sum(p["premium"] for p in b["positions"].values())
    return max(0,min(n,top,max(1,int(.05*liquidity/lot)),int(room//debit),int(free//(debit+120*cost))))


def enter(b,s,stamp,side,strike,expiry,lot,ep,liquidity,cost=1,limit=99,*,shared_free=None):
    n=min(limit,size(b,s,stamp[:10],ep,lot,liquidity,cost,shared_free=shared_free))
    if not n:
        return None
    p=dict(strategy=s,entry=stamp,side=side,strike=strike,expiry=expiry,lot=lot,lots=n,
           ep=ep,premium=ep*lot*n,reserved=(ep*lot+120*cost)*n,stop=ep*(1-SL[s]),
           target=0 if s=="NIFTY" else ep*(2.2 if s=="BN1" else 1.65),
           state="stop",peak=0.,mae=0.,bars=0,pending="",last="",dip=0,recovered=False)
    b["positions"][s]=p
    if s=="NIFTY":
        b["used"]=stamp[:10]
    return p


def settle(b,s,stamp,xp,reason,cost=1):
    p=b["positions"][s]
    day=stamp[:10]
    month(b,day)
    lot,n=p["lot"],p["lots"]
    fees=cost*option_charges(p["ep"]*lot,xp*lot,day)
    gross=(xp-p["ep"])*lot-fees
    net=float(np.round(gross,2) if s=="NIFTY" else round(gross,2))*n
    b["balance"]=round(b["balance"]+net,2)
    if s=="NIFTY":
        b["paused"] |= b["armed"] and net<=0
        b["total"]+=net
        b["armed"] |= b["total"]>=4000
    if s=="BN1":
        b["losses"]=0 if net>0 else b["losses"]+1
        if b["losses"]==2:
            b.update(until=(date.fromisoformat(day)+timedelta(days=7)).isoformat(),losses=0)
    p.update(exit=stamp,xp=xp,reason=reason,fees=fees*n,net=round(net,2),balance=b["balance"])
    b["history"].append(b["positions"].pop(s))
    return p


def timed(p,day,m):
    s=p["strategy"]
    return (s in TIME and day>p["entry"][:10] and m>=TIME[s]) or (day>=p["expiry"] and m>=360)


def barrier(p,low,high):
    if low<=p["stop"]:
        return p["state"]
    if p["target"] and high>=p["target"]:
        return "target"
    return ""


def advance(p,stamp,high,low,close,opposite=False,cost=1):
    """Completed candle after checking existing barriers. Raised stops apply next bar."""
    if stamp<=p["last"] or p["pending"]:
        return
    p["last"]=stamp
    p["bars"]+=1
    s,ep,n=p["strategy"],p["ep"],p["bars"]
    peak=p["peak"]=max(p["peak"],high/ep-1)
    p["mae"]=min(p["mae"],low/ep-1)
    def raise_stop(floor,reason):
        level=ep*(1+floor)
        if level>p["stop"]:
            p.update(stop=level,state=reason)
    if s=="NIFTY":
        for a,f in ((.25,.05),(.32,.15),(.40,.22)):
            if peak>=a:
                raise_stop(f,"lock")
        for a,f in ((.45,.60),(1,.75),(2.5,.85)):
            if peak>=a:
                raise_stop(peak*f,"trail")
        ret=(close*(1-.005*cost)-ep)/ep
        if n>=60 and peak<.08 and (close-ep)/ep<=-.20:
            p["pending"]="Cond60"
        elif peak<.05 and ((n>=120 and ret<=-.08) or (n>=180 and ret<=0)):
            p["pending"]="early"
        elif opposite:
            p["pending"]="opposite"
    else:
        if peak>=(.25 if s=="BN1" else .30):
            raise_stop(peak*.60,"trail")
        if s=="Buffer" and peak>=.16 and close/ep-1<=.75*peak:
            p["pending"]="retention"
        if s=="E4":
            if not p["dip"] and low/ep-1<=-.13:
                p["dip"]=n
            if p["dip"]:
                p["recovered"] |= close>=ep
                if not p["recovered"] and n-p["dip"]>=18 and close/ep-1<-.065:
                    p["pending"]="recovery"
