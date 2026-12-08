#!/usr/bin/env python3
"""Offline deterministic synthetic inputs. Python 3.10+, standard library only."""
import argparse,csv,gzip,io,json,hashlib,logging,math,random
from pathlib import Path
from datetime import datetime,timedelta
from contextlib import contextmanager
@contextmanager
def out(p):
    if p.suffix=='.gz':
        with p.open('wb') as raw,gzip.GzipFile(filename='',fileobj=raw,mode='wb',compresslevel=1,mtime=0) as gz,io.TextIOWrapper(gz,encoding='utf-8',newline='') as f: yield f
    else:
        with p.open('w',encoding='utf-8',newline='') as f: yield f
def csvfile(p,header,rows):
    with out(p) as f:
        w=csv.writer(f,lineterminator='\n');w.writerow(header);w.writerows(rows)
def js(f,row): f.write(json.dumps(row,separators=(',',':'))+'\n')
def fixture(p,rows):
    with out(p/'quality_fixture.jsonl') as f:
        for row in rows:js(f,row)
def sha(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for c in iter(lambda:f.read(1048576),b''):h.update(c)
    return h.hexdigest()
def iso(t):return t.strftime('%Y-%m-%dT%H:%M:%SZ')
def telecom(p,n,r):
    cells=max(20,min(2000,20*math.ceil(n/100000))); minutes=max(20,math.ceil(n/(cells*50))); start=datetime(2026,1,1); times=[iso(start+timedelta(seconds=i)) for i in range(-180,minutes*60)] if minutes<2000 else None
    def ts(s):return times[s+180] if times is not None else iso(start+timedelta(seconds=s))
    csvfile(p/'cell_inventory.csv',['cell_id','region_id','technology','capacity_mbps','active'],((f'CELL{c:04}',f'R{(c-1)%4+1}','4G' if c%2 else '5G',200 if c%2 else 500,'true') for c in range(1,cells+1)))
    buf=[]; first=None
    with out(p/'cdr.jsonl.gz') as f:
        for i in range(n):
            m=i*minutes//n;c=i%cells+1;v=r.random();incident=(c==2 and minutes//4<=m<minutes//4+4) or (c==4 and minutes*3//4<=m<minutes*3//4+4); outcome='FAILED' if v<.025 else 'DROPPED' if v<(.42 if incident else .045) else 'COMPLETED';e=m*60+i%60
            d={'event_id':f'C{i+1:09}','subscriber_id':f'S{r.randrange(max(1000,n//5)):09}','cell_id':f'CELL{c:04}','start_ts':ts(e-(0 if outcome=='FAILED' else r.randint(1,180))),'end_ts':ts(e),'outcome':outcome,'schema_version':1}
            if first is None:first=d.copy()
            buf.append(d)
            if len(buf)>=cells*100 or i==n-1:
                r.shuffle(buf)
                for x in buf:js(f,x)
                buf.clear()
    fixture(p,[first,first,{**first,'event_id':'BAD1','cell_id':'UNKNOWN'},{**first,'event_id':'BAD2','start_ts':'2099-01-01T00:00:00Z'},{**first,'event_id':'BAD3','schema_version':99}])
    csvfile(p/'telemetry_optional.csv.gz',['cell_id','event_ts','latency_ms','dl_mbps','utilization_pct','rsrp_dbm'],((f'CELL{c:04}',ts(m*60),r.randint(15,120),r.randint(10,150),r.randint(10,99),r.randint(-110,-65)) for m in range(minutes) for c in range(1,cells+1)))
    return dict(primary_rows=n,cells=cells,minutes=minutes,telemetry_rows=minutes*cells)
def retail(p,n,r):
    nc=max(2000,min(1000000,n//10));np=max(200,min(50000,n//200));start=datetime(2025,1,1)
    csvfile(p/'customers.csv',['customer_id','segment','region'],((f'C{i:07}',('REGULAR','LOYAL','NEW')[i%3],('NORTH','SOUTH','EAST','WEST')[i%4]) for i in range(1,nc+1)))
    csvfile(p/'products.csv',['product_id','category','product_name'],((f'P{i:06}',('APPAREL','HOME','SPORT','ELECTRONICS')[i%4],f'Product {i}') for i in range(1,np+1)))
    csvfile(p/'stores.csv',['store_id','channel','region'],[(f'S{i:02}','POS',('NORTH','SOUTH','EAST','WEST')[i%4]) for i in range(1,9)]+[('WEB','ONLINE','ALL')]);csvfile(p/'customer_changes.csv',['customer_id','segment','effective_ts'],((f'C{i:07}','VIP','2025-01-21T00:00:00Z') for i in range(1,501)))
    fields=['line_id','order_id','order_ts','customer_id','product_id','store_id','quantity','unit_price_minor','unit_discount_minor','unit_cost_minor'];rf=['return_id','line_id','return_ts','quantity'];counts={};nr=0;first=None;pending=[];order=0
    for b in range(3):
        lo=n*b//3;hi=n*(b+1)//3;i=lo;pos=online=0
        with out(p/f'pos_batch_{b+1:02}.csv.gz') as pf,out(p/f'online_batch_{b+1:02}.jsonl.gz') as of,out(p/f'returns_batch_{b+1:02}.csv.gz') as ret:
            pw=csv.writer(pf,lineterminator='\n');pw.writerow(fields);rw=csv.writer(ret,lineterminator='\n');rw.writerow(rf);rw.writerows(pending);rn=len(pending);pending=[]
            while i<hi:
                order+=1;on=r.random()<.4;ch='ONLINE' if on else 'POS';store='WEB' if on else f'S{r.randint(1,8):02}';cust=f'C{r.randint(1,nc):07}';day=b*20+(i-lo)*20//(hi-lo);t=start+timedelta(days=day,seconds=r.randrange(86400));tstr=iso(t);oid=f'{ch}-{order:09}'
                for _ in range(min(hi-i,r.randint(1,3))):
                    i+=1;prod=r.randint(1,np if r.random()>.7 else np//10);price=100*(10+prod%400);qty=r.randint(1,4);disc=price*r.choice([0,0,10,20])//100;cost=price*60//100;row=[f'L{i:09}',oid,tstr,cust,f'P{prod:06}',store,qty,price,disc,cost];d=dict(zip(fields,row))
                    if first is None:first=d.copy()
                    if on:js(of,d);online+=1
                    else:pw.writerow(row);pos+=1
                    if r.random()<.06:
                        rt=t+timedelta(days=r.randint(1,5))
                        if rt>=start+timedelta(days=60):continue
                        nr+=1;rr=(f'R{nr:09}',row[0],iso(rt),r.randint(1,qty))
                        if rt>=start+timedelta(days=(b+1)*20):pending.append(rr)
                        else:rw.writerow(rr);rn+=1
        counts[str(b+1)]=dict(pos=pos,online=online,returns=rn)
    assert not pending;fixture(p,[first,first,{**first,'line_id':'BAD1','quantity':-1},{**first,'line_id':'BAD2','product_id':'UNKNOWN'},{**first,'line_id':'BAD3','customer_id':None}]);return dict(primary_rows=n,customers=nc,products=np,orders=order,returns=nr,customer_changes=500,batches=counts)
def social(p,n,r):
    nc=max(60,min(5000,math.ceil(n/4000)));nf=max(8000,min(5000000,math.ceil(n/10)));nf=25*math.ceil(nf/25);common=nf//5;pool=(nf-common)//5;cats=['fashion','tech','sports','food','travel'];weights=[1+(i%11)**2 for i in range(nc)];total=sum(weights);deg=[n*w//total for w in weights]
    for i in range(n-sum(deg)):deg[i]+=1
    assert max(deg)<=common+pool
    csvfile(p/'creators.csv',['creator_id','category','cost_units'],((f'C{i+1:05}',cats[i%5],100+deg[i]//20+r.randint(0,100)) for i in range(nc)));csvfile(p/'followers.csv',['follower_id'],((f'F{i+1:08}',) for i in range(nf)))
    def ids(k,size):
        off=r.randrange(size);step=r.randrange(1,size)
        while math.gcd(step,size)!=1:step=step%(size-1)+1
        for j in range(k):yield (off+j*step)%size
    first=None;sizes=[0,0]
    with out(p/'edges_part_01.csv.gz') as a,out(p/'edges_part_02.jsonl.gz') as b:
        w=csv.writer(a,lineterminator='\n');w.writerow(['follower_id','creator_id'])
        for i,k in enumerate(deg):
            g=min(common,k//3);local=k-g
            if local>pool:g+=local-pool;local=pool
            cid=f'C{i+1:05}';part=int(i>=nc//2)
            for f in [*ids(g,common),*(common+(i%5)*pool+j for j in ids(local,pool))]:
                row={'follower_id':f'F{f+1:08}','creator_id':cid};sizes[part]+=1
                if first is None:first=row.copy()
                if part:js(b,row)
                else:w.writerow(row.values())
    fixture(p,[first,first,{'follower_id':'UNKNOWN','creator_id':first['creator_id']},{'follower_id':first['follower_id'],'creator_id':'UNKNOWN'},{'follower_id':None,'creator_id':first['creator_id']}]);csvfile(p/'toy_creators.csv',['creator_id','category','cost_units'],[('A','demo',4),('B','demo',3),('C','demo',2)]);csvfile(p/'toy_followers.csv',['follower_id'],[(str(i),) for i in range(1,7)]);csvfile(p/'toy_edges.csv',['follower_id','creator_id'],[(i,c) for c,ids_ in [('A','1234'),('B','345'),('C','56')] for i in ids_]);return dict(primary_rows=n,creators=nc,followers=nf,part_rows=sizes)
def main():
    """Generate one dataset scale and write integrity metadata."""
    g={'telecom':telecom,'retail':retail,'social':social};a=argparse.ArgumentParser(description=__doc__);a.add_argument('project',choices=g);a.add_argument('--rows',type=int,required=True);a.add_argument('--seed',type=int,default=42);a.add_argument('--out',type=Path,required=True);v=a.parse_args();logging.basicConfig(level=logging.INFO)
    if not 10000<=v.rows<=100000000:a.error('rows must be 10,000 to 100,000,000')
    v.out.mkdir(parents=True,exist_ok=True)
    if any(v.out.iterdir()):a.error('output must be empty')
    try:
        stats=g[v.project](v.out,v.rows,random.Random(v.seed));m=dict(project=v.project,seed=v.seed,stats=stats,sha256={f.name:sha(f) for f in sorted(v.out.iterdir()) if f.is_file()});(v.out/'MANIFEST.json').write_text(json.dumps(m,indent=2)+'\n');logging.info('%s',stats)
    except Exception:logging.exception('Generation failed; discard partial output');raise
if __name__=='__main__':main()
