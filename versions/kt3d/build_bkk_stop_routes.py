"""Generate BKK stop-to-route data containing only boarding opportunities.

Usage:
  python3 versions/kt3d/build_bkk_stop_routes.py [GTFS_ZIP [OUTPUT_JSON]]
Optional environment variables:
  KT_STOP_SOURCE=/path/to/kt-asztali-v3.34.html
"""
import argparse, csv, json, math, unicodedata, re, time, zipfile, io, os
from pathlib import Path
from collections import defaultdict, Counter

HERE=Path(__file__).resolve().parent
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument('gtfs',nargs='?',default='/tmp/budapest_gtfs.zip')
parser.add_argument('output',nargs='?',default=str(HERE/'bkk_stop_routes.json'))
args=parser.parse_args()
Z=zipfile.ZipFile(args.gtfs)
KT=Path(os.environ.get('KT_STOP_SOURCE','/workspace/kt-app/release/kt-asztali-v3.34.html'))
D=json.loads((HERE/'bkk_stops.json').read_text())

def op(n):return io.TextIOWrapper(Z.open(n),encoding='utf-8-sig',newline='')
def rows(n):
 with op(n) as f:yield from csv.DictReader(f)
def fold(s):
 s=unicodedata.normalize('NFD',str(s or '').lower())
 s=''.join(c for c in s if unicodedata.category(c)!='Mn')
 return ' '.join(s.replace('-',' ').split())
def dist(a,b,c,d):
 return math.hypot((c-a)*111320,(d-b)*111320*math.cos(math.radians(a)))

routes={}
for r in rows('routes.txt'):
 rt=r['route_type'];sn=r['route_short_name'].strip();u=sn.upper()
 if rt=='11':m='troli'
 elif rt=='1' or u in ('M1','M2','M3','M4'):m='metro'
 elif rt=='109' or u in ('H5','H6','H7','H8','H9'):m='hev'
 elif rt=='3':m='busz'
 elif rt=='0':m='vill'
 else:continue
 if sn: routes[r['route_id']]=(r,m,sn)

trips={}
for t in rows('trips.txt'):
 if t['route_id'] in routes:trips[t['trip_id']]=t['route_id']
start=time.time()
pairs=defaultdict(set)
boarding=defaultdict(set)

# First pass: the final stop is the one with the highest stop_sequence.
final={}
with op('stop_times.txt') as f:
 rd=csv.reader(f);h=next(rd)
 ti=h.index('trip_id');si=h.index('stop_id');qi=h.index('stop_sequence')
 for r in rd:
  trip=r[ti]
  if trip not in trips:continue
  seq=int(r[qi])
  prev=final.get(trip)
  if prev is None or seq>prev[0]:
   final[trip]=(seq,r[si])

# A line remains if at least one trip allows boarding.
with op('stop_times.txt') as f:
 rd=csv.reader(f);h=next(rd)
 ti=h.index('trip_id');si=h.index('stop_id');qi=h.index('stop_sequence')
 pi=h.index('pickup_type') if 'pickup_type' in h else None
 for r in rd:
  trip=r[ti];rid=trips.get(trip)
  if rid:
   sid=r[si]
   pairs[rid].add(sid)
   pickup=r[pi].strip() if pi is not None else ''
   if pickup!='1' and int(r[qi])!=final[trip][0]:
    boarding[rid].add(sid)
del final
print('parsed',round(time.time()-start,1),'routes',len(pairs))

stops={}
for s in rows('stops.txt'):
 if s.get('location_type')!='1':
  try:stops[s['stop_id']]=(s['stop_name'].strip(),round(float(s['stop_lat']),6),round(float(s['stop_lon']),6))
  except:pass

sm=defaultdict(set)
for rid,ss in pairs.items():
 r,m,n=routes[rid]
 for sid in ss:sm[(m,sid)].add(rid)

# Keep the original stop matching and metro/HÉV grouping; filter only the displayed lines.
bm=defaultdict(set)
for rid,ss in boarding.items():
 r,m,n=routes[rid]
 for sid in ss:bm[(m,sid)].add(rid)

def key(n):
 m=re.match(r'(\d+)(.*)',n)
 return (0,int(m.group(1)),m.group(2)) if m else (1,0,n)

t=KT.read_text()
ids={}
for name,m in [('K334_BUS_STOPS','busz'),('K334_TRAM_STOPS','vill')]:
 i=t.index('const '+name+'=[')
 a=json.loads(t[i+len('const '+name+'='):t.index('];',i)+1])
 assert len(a)==len(D[m])
 for x,y in zip(a,D[m]):
  assert [str(x[1]),round(float(x[2]),6),round(float(x[3]),6),1 if x[4] else 0]==y
 ids[m]=[str(x[0]) for x in a]

coords=defaultdict(list)
named=defaultdict(list)
for m in ('troli','metro','hev'):
 for sid,meta in stops.items():
  if (m,sid) in sm:
   coords[(m,meta[1],meta[2])].append(sid)
   named[(m,fold(meta[0]))].append(sid)

# Recreate the original grouping of metro and HÉV platforms.
groups=defaultdict(list)
for m in ('metro','hev'):
 gs=[]
 for sid in sorted(stops):
  if (m,sid) not in sm:continue
  nm,lat,lon=stops[sid];nf=fold(nm)
  g=next((g for g in gs if g['nf']==nf and dist(g['lat'],g['lon'],lat,lon)<=(300 if m=='metro' else 200)),None)
  if g is None:
   gs.append({'nf':nf,'nm':nm,'la':[lat],'lo':[lon],'lat':lat,'lon':lon,'ids':[sid]})
  else:
   g['la'].append(lat);g['lo'].append(lon)
   g['lat']=sum(g['la'])/len(g['la']);g['lon']=sum(g['lo'])/len(g['lo']);g['ids'].append(sid)
 for g in gs:groups[(m,g['nm'],round(g['lat'],6),round(g['lon'],6))].extend(g['ids'])

dictionary=[];di={}
out={'r':dictionary}
for m,arr in D.items():
 result=[];missing=[]
 for i,x in enumerate(arr):
  if m in ids:
   ss=[ids[m][i]]
  elif m=='troli':
   ss=coords.get((m,x[1],x[2]),[])
  else:
   # Metro and HÉV platforms were grouped by the original stop extraction.
   radius=300 if m=='metro' else 200
   ss=list(groups.get((m,x[0],x[1],x[2]),[]))
  rr=set()
  for sid in ss:
   rr.update(bm.get((m,sid),()))
   if m=='busz':
    # Metrópótló buszok: a GTFS típusuk autóbusz, a jelzésük M-mel kezdődik.
    rr.update(rid for rid in bm.get(('metro',sid),()) if routes[rid][0]['route_type']=='3')
  uniq={}
  for rid in sorted(rr):
   r,_,n=routes[rid]
   typ={'3':'BUS','0':'TRAM','11':'TROLLEYBUS','1':'SUBWAY','109':'SUBURBAN_RAILWAY'}.get(r['route_type'],'BUS')
   val=(n,typ,'HEV_' + rid if r['agency_id']=='HEV' else 'BKK_'+rid,r['agency_id'])
   uniq.setdefault(n,val)
  indices=[]
  for n in sorted(uniq,key=key):
   val=uniq[n]
   if val not in di:
    di[val]=len(dictionary);dictionary.append(list(val))
   indices.append(di[val])
  result.append(indices)
  if not indices and not x[3]:missing.append(x)
 out[m]=result
 mh=[i for i,x in enumerate(arr) if not x[3]]
 print(m,'stops',len(arr),'mh',len(mh),'mh matched',sum(bool(result[i]) for i in mh),'mh >8',sum(len(result[i])>8 for i in mh),'max',max([len(result[i]) for i in mh] or [0]),'missing',missing[:5])
 for i,x in enumerate(arr):
  if x[0].startswith('Kelenföld vasútállomás') or (m=='busz' and x[0] in ('Etele út / Fehérvári út','Zelk Zoltán utca','Pöttyös utca')):
   print(' ',x,[dictionary[j][0] for j in result[i]])

# Store color and name once; keep route metadata only if needed.
compact_routes=[]
for n,typ,rid,ag in dictionary:
 compact_routes.append([n,typ,rid,ag])
p=Path(args.output)
p.write_text(json.dumps(out,ensure_ascii=False,separators=(',',':'))+'\n')
print('bytes',p.stat().st_size,'dict',len(dictionary),'route-dict bytes',len(json.dumps(dictionary,ensure_ascii=False)))
