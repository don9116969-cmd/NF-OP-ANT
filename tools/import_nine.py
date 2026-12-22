"""Offline snapshot from an explicit NF-OP ref. Never connects to either bot."""
from pathlib import Path
import argparse,subprocess,json,hashlib,io,csv,os
ROOT=Path(__file__).resolve().parents[1]
def prepare(source,ref):
    def git(*args):
        return subprocess.check_output(['git','-C',str(source),*args])
    sha=git('rev-parse','--verify',ref+'^{commit}').decode().strip()
    def take(name):
        return git('show',sha+':data/'+name)
    files={n:take(n) for n in ['futures_journal.csv','growth.json','futures_state.json','nifty_fut_1min_real.csv']}
    files['hybrid_position.json']=take('active_positions.json')
    spot=take('nifty_1min_real.csv').splitlines()
    files['hybrid_spot.csv']=b'\n'.join([spot[0]]+spot[-30000:])+b'\n'
    book=json.loads(files['growth.json'])
    state=json.loads(files['futures_state.json'])
    pos=json.loads(files['hybrid_position.json'])
    if set(pos)-{'f1'} or not state.get('last_1m_bar') or 'growth' not in book:
        raise ValueError('Unexpected source state')
    if pos.get('f1') and (not pos['f1'].get('hybrid_165') or pos['f1']['symbol']!=state['active_symbol']):
        raise ValueError('Held F1 does not match the cursor')
    journal=list(csv.DictReader(io.StringIO(files['futures_journal.csv'].decode('utf-8-sig'))))
    if any(not r.get('net_pnl') for r in journal):
        raise ValueError('Incomplete journal')
    return sha,files

def main():
    p=argparse.ArgumentParser()
    p.add_argument('source',type=Path)
    p.add_argument('ref')
    p.add_argument('--stage-local',action='store_true')
    a=p.parse_args()
    sha,files=prepare(a.source,a.ref)
    print('Source',sha,'F1 cursor',json.loads(files['futures_state.json'])['last_1m_bar'])
    if not a.stage_local:return
    if os.getenv('GITHUB_ACTIONS'):raise RuntimeError('Offline migration only')
    base=ROOT/'data'
    manifest=base/'nine_import.json'
    prior=json.loads(manifest.read_bytes())['files'] if manifest.exists() else {}
    def digest(b):return hashlib.sha256(b.replace(b'\r\n',b'\n')).hexdigest()
    for n in files:
        f=base/n
        if f.exists() and n in prior and digest(f.read_bytes())!=prior[n]:
            raise ValueError('Local changes since staging in '+n)
        if f.exists() and n not in prior and n not in ('futures_state.json','nifty_fut_1min_real.csv'):
            raise ValueError('Existing ledger '+n)
    for n,b in files.items():
        tmp=base/(n+'.import')
        tmp.write_bytes(b)
        tmp.replace(base/n)
    manifest.write_text(json.dumps(dict(source=sha,files={n:digest(b) for n,b in files.items()}),indent=2)+'\n')
if __name__=='__main__':main()
