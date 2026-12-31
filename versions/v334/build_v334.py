#!/usr/bin/env python3
"""Determinisztikus build a KT v3.34 kiadáshoz (forrás: v3.33, érintetlen marad)."""
import hashlib
import json as _json
from pathlib import Path

ROOT = Path('/workspace/kt-app')
REL = ROOT / 'release'
SRC_SHA = {
    'kt-tartalek-v3.33.html': '8bc287ec8c3e43f51980ca654b3c3de65ad30ac6dc18ca72e23cac1a84455df1',
    'kt-asztali-v3.33.html': '6ab8fd79811c20db33e26e001b281cbb65360d28f6ece90eee4cfd7914e554e8',
}
VD = ROOT / 'versions/v334'
POCR = (VD / 'k334plate_ocr.part').read_text(encoding='utf-8')  # k334plateocr: kamerás rendszámfelismerés + napi napló
PART = (VD / 'k334.html.part').read_text(encoding='utf-8')
TAIL = '</body></html>\n'
HEADP = (VD / 'k334perf.head.part').read_text(encoding='utf-8')
TAILP = (VD / 'k334perf.tail.part').read_text(encoding='utf-8')
# 20 mp-es villogás javítás: ha a tartalom ténylegesen változott és a DOM újraépült, a v3.34 kinézet (k334 tick) ugyanabban a lépésben álljon vissza, ne a 400 ms-os ütemre várjon
MLP = (VD / 'k334ml.part').read_text(encoding='utf-8')
OFFP = (VD / 'k334off.part').read_text(encoding='utf-8')
PROFP = (VD / 'k334prof.part').read_text(encoding='utf-8')  # k334prof: összevont Térkép beállítások + térképprofilok
RTRC = (VD / 'k334rtr_cats.part').read_text(encoding='utf-8')  # k334rtrcats: Útvonaltervező útkategória pipák
K320F = (VD / 'k334k320_fit.part').read_text(encoding='utf-8')  # k334k320fit: Kijelölt pont .k320 gombok szélessége
BFP = (VD / 'k334buszfordulo.part').read_text(encoding='utf-8')  # k334bf: Buszforduló gomb + megfordulás-engedély (Valhalla break)
DSP = (VD / 'k334devsync.part').read_text(encoding='utf-8')  # k334devsync: Fejlesztői JSON kétirányú automatikus szinkron (mobil ↔ asztali)
SUP = (VD / 'k334search_unify.part').read_text(encoding='utf-8')  # k334searchunify: kereső VISZONYLAT → egységes kék keretes megálló-ablak + egységes útvonal
SMP = (VD / 'k334stop_move.part').read_text(encoding='utf-8')  # k334stopmove: Fejlesztői ablak – „Megálló áthelyezése” (rendes Volánbusz / BKK / menetrendi megállók)
GLP = (VD / 'k334gtfs_layers.part').read_text(encoding='utf-8')  # k334gl: Térképprofilok – Volán GTFS / BKK GTFS / OSM megállórétegek (tervezés)
VUP = (VD / 'k334view_unify.part').read_text(encoding='utf-8')  # k334view: Megjelenítés átépítése a Térképprofilokba
MBR = (VD / 'k334mavbusz_reroute.part').read_text(encoding='utf-8')  # k334mbrr: MÁVBUSZ azonnali újratervezés megálló mozgatáskor
BLP = (VD / 'k334bus_lanes.part').read_text(encoding='utf-8')  # k334bl: OSM buszsávok a Térképprofilokban
MRP = (VD / 'k334manual_route.part').read_text(encoding='utf-8')  # k334mr: Kézi útvonal-felülbírálás (Valhalla nélkül)
SHP = (VD / 'k334stop_heading.part').read_text(encoding='utf-8')  # k334sh: Megálló kötelező érkezési irány (Valhalla heading)
SCP = (VD / 'k334speed_cams.part').read_text(encoding='utf-8')  # k334sc: Fix traffipaxok (OSM) a Térképprofilokban
BWOUT = (VD / 'k334buswin_out.part').read_text(encoding='utf-8')  # k334bwout: busz ablak – közúti útvonalhossz + Tachográf OUT / >50 km jelvény
PSP = (VD / 'k334prof_sync.part').read_text(encoding='utf-8')  # k334profsync: Térképprofilok kétirányú eszközszinkron
FDA = (VD / 'k334fd_auto.part').read_text(encoding='utf-8')  # k334fdauto: Offline rendszám automatikus FD módba kapcsolás induláskor
BTRAIL = (VD / 'k334bus_trail.part').read_text(encoding='utf-8')  # k334bustrail: Busz infobox haladási irány mögé húzása (kötélen)
FDDIR = (VD / 'k334fd_dir_route.part').read_text(encoding='utf-8')  # k334fddir: FD módban csak az aktuális irány útvonalvonala
FDSR = (VD / 'k334fd_stop_right.part').read_text(encoding='utf-8')  # k334fdsr: FD megálló-infoboxok haladási irány jobb oldalán
TSMOOTH = (VD / 'k334tablet_smooth.part').read_text(encoding='utf-8')  # k334smooth: Tabletes térkép-rángatás javítása (K282.ME=2800 + msJump followOff)
DEPSND = (VD / 'k334dep_sound.part').read_text(encoding='utf-8')  # k334depsnd: Indulási hangjelzés térkép/FD módra + Beállítások szignálválasztó
XTR = (VD / 'k334xtrace.part').read_text(encoding='utf-8')  # k334xtrace: × bezárás nyomkövető (szinkron localStorage kt_xtrace)
POTLO = (VD / 'k334potlo_sample.part').read_text(encoding='utf-8')  # k334ps: Beállítások – Pótlóútvonal-minták + térképi szerkesztő sablonréteg
SACC = (VD / 'k334settings_acc.part').read_text(encoding='utf-8')  # k334sacc: Beállítások – minden szekció fejlécből nyitható + egér-fölé funkcióleírás
RTRVIS = (VD / 'k334rtr_vis.part').read_text(encoding='utf-8')  # k334rtrvis: Kézi útvonaltervező pontok térképi megjelenítés-kapcsolója (Beállítások → Útvonaltervező)
AAARROW = (VD / 'k334always_arrow.part').read_text(encoding='utf-8')  # k334alwaysarrow: járművek mindig nyilacskák, távoli nézetben is (KKMD-426)
ZOOMSTEP = (VD / 'k334zoom_step.part').read_text(encoding='utf-8')  # k334zoomstep: negyedes nagyítási lépésköz (0,25) + felső kicsinyítési korlát (minZoom) (KKMD-424)
STOPLEAD = (VD / 'k334stop_leader.part').read_text(encoding='utf-8')  # k334stopleader: alaphelyzetű megálló-doboz vezetővonal a keretig (KKMD-429)
ROUTEBOX = (VD / 'k334route_box.part').read_text(encoding='utf-8')  # k334routebox: ÚTVONAL gomb eredeti kinézet + [R] [E] [GY] a zöld boxban, alul középen, pozíció-aktualizált km/min + érkezés (KKMD-430)
FAMILY = (VD / 'k334family.part').read_text(encoding='utf-8')  # k334family: Fejlesztői mód – Család élő réteg + aznapi nyomvonal (KKMD-428)
FAMILY_A = (VD / 'k334family_asztali.part').read_text(encoding='utf-8')  # csak kt-asztali: KT Család v1.3.1–v1.3.3 vízcsepp/keretszín/fotó/dedup; kt-tartalek változatlanul FAMILY
TURNPOS = (VD / 'k334turn_pos.part').read_text(encoding='utf-8')  # k334turnpos: kanyar-előjelző kocka (k283bar) alul középre, a zöld útvonal-sáv fölé (KKMD-432)
NAVROW = (VD / 'k334nav_row.part').read_text(encoding='utf-8')
NAVHUD = (VD / 'k334nav_hud.part').read_text(encoding='utf-8')
HEVPOT = (VD / 'k334hev_potlas.part').read_text(encoding='utf-8')
HEVVIS = (VD / 'k334hev_visual.part').read_text(encoding='utf-8')
MAVAUTO = (VD / 'k334mav_auto_meg.part').read_text(encoding='utf-8')  # k334mavautomeg: MÁVBUSZ bekapcsolásakor nyíló pipálható MEGÁLLÓK (HÉV + vonat)  # k334hvvis: HÉV szerelvényszám, vonalszám a megálló előtt, MXA ikon  # k334hev: HÉV pótlás (MÁV-os elv + Pótlás kezdete/vége + K331 pipálható megállók)  # k334navhud: zöld útvonal-doboz dupla keret + haladás, Waze km/h + buszos sebességhatár (KKMD-435)  # k334navrow: busz ablak navigációs gombsáv – egyforma magas, egy sor, balra zárt gombok (t2540u)
TRAM = (VD / 'k334tram.part').read_text(encoding='utf-8')
METRO = (VD / 'k334metro.part').read_text(encoding='utf-8')  # k334metro: Budapesti metróhálózat (M1–M4) + KT-zöld pótlás  # k334tram: Budapesti villamoshálózat + KT pótlás
TROLI = (VD / 'k334troli.part').read_text(encoding='utf-8')  # k334metro: Budapesti metróhálózat (M1–M4) + KT-zöld pótlás  # k334tram: Budapesti villamoshálózat + KT pótlás
CAPSULE_REORG = (VD / 'k334capsule_reorg.part').read_text(encoding='utf-8')  # k334metro: Budapesti metróhálózat (M1–M4) + KT-zöld pótlás  # k334tram: Budapesti villamoshálózat + KT pótlás
MAPSTYLE = (VD / 'k334map_style.part').read_text(encoding='utf-8')
VOLANHT = (VD / 'k334volan_ht.part').read_text(encoding='utf-8')
MENUFIX = (VD / 'k3345menu_fix.part').read_text(encoding='utf-8')  # k3345menufix: MEGÁLLÓK nem tolja el a menügombot
HOUSEFIX = (VD / 'k3345house_fix.part').read_text(encoding='utf-8')  # k3345housefix: tárolt térképstílusok házszám-frissítése
STOPX = (VD / 'k3347stopx.part').read_text(encoding='utf-8')  # k3347stopx: megálló- és állomásablak bezárógombja jobbra, piros kerek X
NAVALIGN = (VD / 'k3348navalign.part').read_text(encoding='utf-8')  # k3348navalign: navigációs doboz oldalsó karikáinak alsó igazítása
METROTL = (VD / 'k3349metro_tl.part').read_text(encoding='utf-8')  # k3349metro_tl: metró idővonal-ablak + Beállítások null-hiba javítás
TILEX = (VD / 'k33412tilex.part').read_text(encoding='utf-8')  # k33412tilex: mobilos menet-csempék bezáró X gombja
ALLTL = (VD / 'k33413tl.part').read_text(encoding='utf-8')  # k33413tl: szuper idővonal minden járműfajtára
PROFIMP = (VD / 'k33414profimp.part').read_text(encoding='utf-8')  # k33414profimp: Térképprofilok – Betöltés (JSON)
TLDRAG = (VD / 'k33419tldrag.part').read_text(encoding='utf-8')  # k33419tldrag: asztali idővonal-ablak áthelyezése
MPOTLO = (VD / 'k33421mpotlo.part').read_text(encoding='utf-8')
BEO = (VD / 'k33422beo.part').read_text(encoding='utf-8')
WB23 = (VD / 'k33423workbus.part').read_text(encoding='utf-8')
F24 = (VD / 'k33424focus.part').read_text(encoding='utf-8')  # k33424focus: Megállók ideiglenes fókusz + kék útvonal  # k33423workbus: jóváhagyott rendszám -> munkabusz
F25 = (VD / 'k33425icons.part').read_text(encoding='utf-8')  # k33425icons: jegyzet és kézi metrópótló ikonok
F26 = (VD / 'k33426depot.part').read_text(encoding='utf-8')  # k33426depot: kézi telephely a Kijelölt pont ablakból
F27 = (VD / 'k33427mavbar.part').read_text(encoding='utf-8')
F28 = (VD / 'k33428depot.part').read_text(encoding='utf-8')  # k33427mavbar: MÁVBUSZ és Volán HT útvonalsáv, ÚTVONAL igazítás
F28U = (VD / 'k33428update.part').read_text(encoding='utf-8')  # k33428update: frissítéskeresés indításkor és a Névjegyben
F29 = (VD / 'k33429settings.part').read_text(encoding='utf-8')  # k33429: Kapcsolatok és adatok
F30 = (VD / 'k33430bmh.part').read_text(encoding='utf-8')  # k33430: Volán BMH két állapot
NOTE = (VD / 'k33422note.part').read_text(encoding='utf-8')  # k33422note: térképi jegyzet csepp ikon, címke nélkül  # k33422beo: havi beosztás PDF import + fotó OCR  # k33421mpotlo: metrópótló megálló szerkesztő + kézi metrópótló / villamospótló megálló
OCRTILE = (VD / 'k33415ocrtile.part').read_text(encoding='utf-8')  # k33415ocrtile: APK – csempe a felismert rendszámból
FIX20 = """<script id="k20sjs">/*k20s (v3.34, 2026-12-24): 20 mp-es frissítés – újrarajzolás után a k334 kinézet azonnali visszaállítása*/
(function(){
 try{
  const fix=()=>{try{if(window.K334&&typeof K334.tick==='function')K334.tick()}catch(_){}};
  if(typeof kjRender==='function')kjRender=(o=>function(){const r=o.apply(this,arguments);fix();return r})(kjRender);
  if(typeof k232Show==='function')k232Show=(o=>function(){const r=o.apply(this,arguments);fix();return r})(k232Show);
 }catch(_){}
})();
</script>
"""

# (régi, új, darab) – a v3.33 forrás célzott cseréi (1–6. feladat)
EDITS = [
 # 1) a telephely / CNG réteg kész után csak ritkán (6 mp) igazít
 ("setInterval(()=>depInit(),1500);", "{let n=0;setInterval(()=>{if(!(typeof focusMap!=='undefined'&&focusMap&&focusMap._ktDep)||n++%4===0)depInit()},1500)}", 1),
 ("setInterval(()=>cngInit(),1500);", "{let n=0;setInterval(()=>{if(!(typeof focusMap!=='undefined'&&focusMap&&focusMap._ktCng)||n++%4===2)cngInit()},1500)}", 1),
 # 2) MOL-kutak a canvas gazdarétegbe
 ("mk._k89=c;mk.addTo(g)});", "mk._k89=c;K334P.mol(g,mk)});K334P.molDone(g);", 1),
 # 3) csak az új / még nem vizsgált stíluslap (textContent-csere = új sheet objektum)
 ("function k222NoFull(){let n=0;for(const sh of [...document.styleSheets]){let R;",
  "const K222S=new WeakSet();function k222NoFull(){let n=0;for(const sh of [...document.styleSheets]){if(K222S.has(sh))continue;K222S.add(sh);const ow=sh.ownerNode;if(ow&&ow.tagName==='STYLE'&&ow.textContent.indexOf('FULL')<0)continue;let R;", 1),
 # 4) kapszula: mérés csak az animáció végén; nincs padding / border-radius átmenet
 ("function k231CapTop(){", "function k231CapTop(){if(typeof K275A!=='undefined'&&K275A&&K275A.anim)return;/*k334: a k275aFinish a végén meghívja*/", 1),
 (" 'html body .kctl.k275anim>#k268lyw.k268lyw{transition:border-radius '+K275A.DUR+'ms '+K275A.EASE+',padding '+K275A.DUR+'ms '+K275A.EASE+'}',\n", "", 1),
 (" 'html body .kctl.k278oprep>#k268lyw.k268lyw{transition:none!important;padding:6px 0;border-bottom:1px solid rgba(0,229,255,.55);border-radius:29px}',\n", "", 1),
 (" 'html body .kctl.k278open>#k268lyw.k268lyw{transition:border-radius '+K275A.DUR+'ms '+K275A.EASE+',padding '+K275A.DUR+'ms '+K275A.EASE+'}',\n", "", 1),
 # 7) Valhalla: a FOSSGIS szerver route kérésenként legfeljebb 10 pontot fogad (400 / error_code 150), ezért a darabméret 20 → 10
 ("CUT:1000,CH:20,res:null};", "CUT:1000,CH:10,res:null};", 1),
 # 20 mp-es villogás javítás (2026-12-24): változatlan csempe / vonatablak tartalomnál nincs innerHTML-csere és nincs osztály-törlés
 ("el.innerHTML=h0;const I=kjInfo(p);el.className='kjt'+(I.dl!=null?' '+kjDc(I.dl):'')+(I.on?'':' off')+(KJ.open===p?' open':'')+(kjSelP(p)?' tsel':'');",
  "const I=kjInfo(p);const k20c='kjt'+(I.dl!=null?' '+kjDc(I.dl):'')+(I.on?'':' off')+(KJ.open===p?' open':'')+(kjSelP(p)?' tsel':'');"
  "if(el._k20h!==h0||!el.firstChild){el.innerHTML=h0;el._k20h=h0;el.className=k20c}else{const k20x=[...el.classList].filter(c=>!/^(kjt|dG|dL|dE|off|open|tsel)$/.test(c));const k20n=k20c+(k20x.length?' '+k20x.join(' '):'');if(el.className!==k20n)el.className=k20n}/*k20s*/",
  1),
 ("const st=d.querySelector('.k232sl'),sc=st?st.scrollTop:null;d.innerHTML=html;",
  "const st=d.querySelector('.k232sl'),sc=st?st.scrollTop:null;if(d._k20h!==html||!d.firstChild){d.innerHTML=html;d._k20h=html}/*k20s*/",
  1),
 ("   btn.classList.add('k24','k24-rt','k333rt');\n   const rtSvg=",
  "   if(btn.classList.contains('k334sl')&&btn.querySelector(':scope>.k333rtop'))return;/*k20s: a v3.34 csúszkás ÚTVONAL gomb kész, a régi szegmenssor nem kerül vissza*/\n   btn.classList.add('k24','k24-rt','k333rt');\n   const rtSvg=",
  1),
 # k334dv (v3.34, 3. hét, Zoltán 2026-12-25): a saját vektoros térkép az alapértelmezett; az OSM raszter csak rejtett vésztartalék.
 # A Leaflet alaptérkép (OSM → OpenTopoMap → OSM.org lánc) nem kerül a térképre, ha a saját vektoros a választott (nincs mentett kt_mapbg, 'vec' vagy a régi 'std');
 # műhold / ÖPNV esetén, illetve ha a vektoros nem indul (K334ML.failed), ugyanúgy felkerül, mint eddig.
 (" let pi=0,layer=null,ok=0,err=0,timer=null;\n",
  " let pi=0,layer=null,ok=0,err=0,timer=null;\n"
  " let kdvForce=false;/*k334dv*/const kdvBg=()=>{try{return LS.get('mapbg')}catch(e){return null}};"
  "const kdvVec=()=>{const v=kdvBg();return !(v==='sat'||v==='opnv')};"
  "const kdvHold=()=>{if(kdvForce||!kdvVec())return false;try{const K=window.K334ML;if(K&&K.failed)return false}catch(e){}return true};/*k334dv: OSM raszter visszatartva, amíg a saját vektoros a választott és nem hibásodott meg*/\n", 1),
 (" function use(i){\n  if(layer)m.removeLayer(layer);pi=i;ok=0;err=0;const P=TILE_PROVIDERS[i];ktReset();\n",
  " function use(i){\n  if(kdvHold()){if(layer&&m.hasLayer(layer))m.removeLayer(layer);clearTimeout(timer);m._ktOsmHeld=true;return}/*k334dv: nincs OSM raszter réteg → 0 OSM csempekérés*/\n"
  "  m._ktOsmHeld=false;if(layer)m.removeLayer(layer);pi=i;ok=0;err=0;const P=TILE_PROVIDERS[i];ktReset();\n", 1),
 (" use(0);\n m.setView([47.507,19.0],13);",
  " m._ktOsmAttach=()=>{kdvForce=true;try{if(!layer||!m.hasLayer(layer))use(layer?pi:0)}finally{kdvForce=false}};/*k334dv: rejtett vésztartalék / műhold / ÖPNV: az OSM raszter felkerül*/\n"
  " m._ktOsmDrop=()=>{if(layer&&m.hasLayer(layer))m.removeLayer(layer);clearTimeout(timer);m._ktOsmHeld=true};/*k334dv: vissza a saját vektorosra: az OSM raszter lekerül*/\n"
  " m._ktOsmOn=()=>!!(layer&&m.hasLayer(layer));\n"
  " try{if(kdvBg()==='std')LS.set('mapbg','vec')}catch(e){}/*k334dv: a korábban mentett OSM választás átáll a saját vektorosra (műhold / ÖPNV marad)*/\n"
  " use(0);\n m.setView([47.507,19.0],13);", 1),
 # 6) védett csempe (p:1)
 ("async function ktcPut(u,blob){", "async function ktcPut(u,blob,prot){", 1),
 ("ms.put({u,t:now,a:now,s:blob.size});", "ms.put(Object.assign({u,t:now,a:now,s:blob.size},prot||(old&&old.p)?{p:1}:{}));", 1),
 ("if(!x||KTC.size<=goal)return res();\n   KTC.size-=", "if(!x||KTC.size<=goal)return res();if(x.value.p){x.continue();return}/*k334: országos alap védett*/\n   KTC.size-=", 1),
]

# 3. hét, mobil javítás (2026-12-25): az OSM/OTM csempe-őrszem vektoros módban teljesen áll; megálló-réteg törlés–újrarajzolás kör és névillesztés gyorsítása
EDITS += [
 (" function next(why){\n", " function next(why){if(kdvHold()){m._ktOsmDrop();return}/*k334otm: vektoros háttérnél nincs szolgáltató-váltás*/\n", 1),
 ("function ktStep(why){const n=ktNow(),v=ktVis();", "function ktStep(why){if(kdvHold())return;/*k334otm*/const n=ktNow(),v=ktVis();", 1),
 ("function ktCheck(){try{if(document.hidden||", "function ktCheck(){try{if(kdvHold()||/*k334otm*/document.hidden||", 1),
 ("function ktWakeChk(why){try{if(document.hidden||", "function ktWakeChk(why){try{if(kdvHold()||/*k334otm*/document.hidden||", 1),
 ("m._ktTileRetry=()=>{ktLog(", "m._ktTileRetry=()=>{if(kdvHold())return;/*k334otm*/ktLog(", 1),
 (" function k252isPu(name){\n", " const K252PM=new Map();/*k334otm: név → eredmény gyorsítótár; a K233KA nevei állandók*/\n function k252isPu(name){const k=String(name||'');let r=K252PM.get(k);if(r===undefined){if(K252PM.size>5000)K252PM.clear();r=k252isPu0(k);if(typeof K233KA!=='undefined')K252PM.set(k,r)}return r}\n function k252isPu0(name){\n", 1),
 # a k252drawing alatt a kikapcsolt Volán-végállomás réteg is kirajzolódott, amit a k318CleanOffLayers rögtön törölt → másodpercenként 100–250 jelölő le és fel
 ("if(k252drawing&&k==='vt'&&v==='r'&&(", "if(k252drawing&&!window.__k334raw&&k==='vt'&&v==='r'&&(", 1),
 ("   if(k85TakeVg(x,et))return;n++;const id='VG:'+x[0],", "   if(kvOff&&!kbOn){n++;return}if(k85TakeVg(x,et))return;n++;if(kvOff)return;/*k334otm*/const id='VG:'+x[0],", 1),
 (" if(wt&&K69.d.t){let n=0;const thin=", " let kvOff=false,kbOn=true;try{if(window.__ktStopHub){window.__k334raw=1;const s=__ktStopHub.getLayerStates();kvOff=!s.volTermOn;kbOn=s.bkkTermOn}}catch(e){}finally{window.__k334raw=0}/*k334otm: amit a k318CleanOffLayers úgyis törölne, azt nem rajzoljuk ki*/\n if(wt&&K69.d.t){let n=0;const thin=", 1),
 ("    if(typeof K69!=='undefined'&&K69&&K69.T){K69.T.clearLayers();K69.psig='';}\n    if(typeof K85!=='undefined'&&K85&&K85.vg", "    if(typeof K69!=='undefined'&&K69&&K69.T&&K69.T.getLayers().length){K69.T.clearLayers();K69.psig='';}/*k334otm: üres réteg nem érvényteleníti a rajzot*/\n    if(typeof K85!=='undefined'&&K85&&K85.vg", 1),
 ("K69&&K69.S){K69.S.clearLayers();K69.psig='';}", "K69&&K69.S&&K69.S.getLayers().length){K69.S.clearLayers();K69.psig='';}", 1),
 ("     K85.dsig='';\n    }\n    if(typeof TM!=='undefined'&&TM&&TM.L)TM.L.clearLayers();\n    if(typeof K69!=='undefined'&&K69&&K69.T){K69.T.clearLayers();K69.psig='';}", "     K85.dsig='';\n    }\n    if(typeof TM!=='undefined'&&TM&&TM.L)TM.L.clearLayers();\n    if(typeof K69!=='undefined'&&K69&&K69.T&&K69.T.getLayers().length){K69.T.clearLayers();K69.psig='';}", 1),
]

# QR teszt-URL (KKMD-406, 2026-12-27): a párosító / szinkron QR-kód és a másolható párosító link a -teszt.html oldalakon
# (kt-asztali-teszt.html, kt-tartalek-teszt.html) a mobil tesztoldalra (kt-tartalek-teszt.html) mutasson; éles és helyi oldalon marad a kt-tartalek.html.
# A #pair=… töredék változatlanul fűződik hozzá.
EDITS += [
 ("const PAIR_BASE='https://cs2z.github.io/kt-app/kt-tartalek.html';",
r"const PAIR_BASE=(function(){try{if(/-teszt\.html$/i.test(location.pathname||''))return 'https://cs2z.github.io/kt-app/kt-tartalek-teszt.html'}catch(e){}return 'https://cs2z.github.io/kt-app/kt-tartalek.html'})();/*k334qrtest*/", 1),
]

# Buszcsempe rendszám-ugrálás (KKMD-410, 2026-12-27): ASP / OFF állapotú, rendszámos buszcsempén a k304RenderBusTile ne írja
# „— — —”-ra a rendszámot (a k305Sync úgyis visszaírta → 1 mp-es ping-pong). „— — —” csak akkor, ha tényleg nincs rendszám
# (menetrendi T:N~ csempe, plate: ''). Az 1 mp-es k304 időzítő a k305-tel becsomagolt K304.sync-et hívja, így utána mindig lefut a k305Sync is.
EDITS += [
 (" const wantPl=opts.isOnline?k304FmtPlate(opts.plate):'— — —';",
  " const wantPl=String(opts.plate||'').trim()?k304FmtPlate(opts.plate):'— — —';/*k334tileplate: rendszámos ASP/OFF csempén marad a rendszám*/", 1),
 ("setInterval(()=>{if(!document.hidden)k304Sync();},1000);",
  "setInterval(()=>{if(!document.hidden)((typeof K304!=='undefined'&&K304&&typeof K304.sync==='function')?K304.sync:k304Sync)();},1000);/*k334tileplate*/", 1),
]

EDITS += [(" const own=m.querySelector('.qbtn.own');if(own)k60Lbl(own,'KT',('KT – '+(own.title||'').replace(/^(KT|Saját busz)\\s*–\\s*/,'')).replace(/ – $/,''));", " const own=m.querySelector('.qbtn.own');if(own){const ol=(window.__k334VolanHT&&window.__k334VolanHT(m))?'HT':'KT';k60Lbl(own,ol,(ol+' – '+(own.title||'').replace(/^(KT|HT|Saját busz)\\s*–\\s*/,'')).replace(/ – $/,''));}", 1)]

# k334xtrace: a diagnosztikai napló (k180 txt, Indulási napló → Másolás) végére a × bezárás nyomkövető szekció
EDITS += [
 ("hosszú feladat '+x[2]+' ms')/*k267-4a*/+'\\n'});\n  return o};",
  "hosszú feladat '+x[2]+' ms')/*k267-4a*/+'\\n'});\n  try{if(window.__k334xtraceSec)o+=window.__k334xtraceSec()}catch(e){}/*k334xtrace*/\n  return o};", 1),
]

# k3345menufix: csak a MEGÁLLÓK ablak bezáró gombja marad ki a menü igazításából
EDITS += [('  if(!e.getClientRects().length)return;const q=e.getBoundingClientRect();if(hit(q))want=Math.max(want,q.bottom+8)});', '  if(!e.getClientRects().length)return;if(window.__k3345MenuIgnore&&window.__k3345MenuIgnore(e))return;const q=e.getBoundingClientRect();if(hit(q))want=Math.max(want,q.bottom+8)});', 1)]


# k33428depot: közös szerkesztő és szinkron minden telephelyhez
_K28_F26 = []
def _k28p(old, new):
    _K28_F26.append((old, new))
_k28p("function find(id){return load().find(d=>d.id===id)||null}",
 "function find(id){if(window.K33428DEP&&window.K33428DEP.isId(id))return window.K33428DEP.lookup(id);return load().find(d=>d.id===id)||null}")
_k28p("const s=JSON.stringify({v:1,man:clean({man:list})});",
 "const s=JSON.stringify(window.K33428DEP?window.K33428DEP.packCurrent(clean({man:list})):{v:1,man:clean({man:list})});")
_k28p("const s=JSON.stringify({v:1,man:clean(src)});",
 "const s=window.K33428DEP?window.K33428DEP.imported(src):JSON.stringify({v:1,man:clean(src)});")
_k28p("if(out&&raw()!=null)out.manualDepots={v:1,man:load()};",
 "if(out&&raw()!=null)out.manualDepots=window.K33428DEP?window.K33428DEP.packCurrent(load()):{v:1,man:load()};")
_k28p(" const list=load();\n const names=DEPOTS.filter(d=>!owned.has(d)).map(d=>d[0]);",
 " if(window.K33428DEP&&window.K33428DEP.isId(cur.id))return window.K33428DEP.save(cur.id,n,lat,lon,err);\n const list=load();\n const names=DEPOTS.filter(d=>!owned.has(d)).map(d=>d[0]);")
_k28p("function remove(id){\n const d=find(id);if(!d)return;",
 "function remove(id){\n if(window.K33428DEP&&window.K33428DEP.isId(id))return window.K33428DEP.remove(id);\n const d=find(id);if(!d)return;")
_k28p("   x.dep=dep;x.dd=dd;\n  });\n }catch(_){}\n}",
 "   x.dep=dep;x.dd=dd;\n  });\n  if(window.K33428DEP)window.K33428DEP.manualOfflineHook();\n }catch(_){}\n}")
_k28p("window.K33426DEP={key:KEY,load,refresh};",
 "window.K33426DEP={key:KEY,load,refresh,bridge:{isManual:d=>owned.has(d),close,updateOffline,clean,offlineOriginal:x=>offlineOrig.get(x)}};")
for _a,_b in _K28_F26:
    assert F26.count(_a)==1, ('k33428',F26.count(_a),_a[:80])
    F26=F26.replace(_a,_b)
EDITS += [
 ("DST_DEP.forEach(nm=>{const d=DEPOTS.find(x=>x[0].indexOf(nm+' ')===0);",
  "DST_DEP.forEach(nm=>{const d=window.K33428DEP?window.K33428DEP.destination(nm):DEPOTS.find(x=>x[0].indexOf(nm+' ')===0);",1),
 ("DEPOTS.forEach(([n,lat,lon])=>{const m=L.marker([lat,lon],{zIndexOffset:1100,keyboard:true,title:n,",
  "DEPOTS.forEach((dd)=>{const [n,lat,lon]=dd;const m=L.marker([lat,lon],{zIndexOffset:1100,keyboard:true,title:n,",1),
 ("m.addTo(g)});\n g.addTo(focusMap);window._depN=DEPOTS.length",
  "if(window.K33428DEP)m._k33428=window.K33428DEP.identity(dd);m.addTo(g)});\n g.addTo(focusMap);window._depN=DEPOTS.length",1),
]


# k33428: zöld KT pótlások alsó útvonalsávja
_K28_F27 = [('   if(!tid||otherTid(tid))return null;', '   if(!tid)return null;'), ("   return {kind:'mav',id:tid,pts,km,min};", "   return {kind:otherTid(tid)?'ktrail':'mav',id:tid,pts,km,min};"), (' function current(){\n  const m=mavInfo();\n  if(m)return m;\n  return volanInfo();\n }', " function ktInfo(){\n  try{\n   /* zöld KT: BKK menetrendi / állomási menet */\n   const S=typeof K71!=='undefined'?K71.sel:null;\n   const G=window.__k303;\n   const V=window.__k334VolanHTRoute;\n   if(S&&S.m==='own'&&!(V&&V.active&&String(V.active.k)===String(S.k))){\n    const k=String(S.k||'');\n    const rt=G&&G.rt&&String(G.rt.k)===k&&G.rt.j?G.rt:null;\n    const j=(rt&&rt.j)||S.j;\n    let pts=[];\n    if(rt){\n     pts=join(collect(K71.L,['k71ln']));\n    }\n    if(pts.length<2&&j){\n     const src=(j.shape&&j.shape.length>1)?j.shape:(j.stops||[]).filter(q=>q[3]!=null&&q[4]!=null).map(q=>[+q[3],+q[4]]);\n     pts=src.map(p=>[+p[0],+p[1]]).filter(p=>isFinite(p[0])&&isFinite(p[1]));\n    }\n    if(k&&pts.length>1){\n     const km=lenKm(pts);\n     const st=(j&&j.stops)||[];\n     const t0=st.length?+(st[0][7]||st[0][6]||0):0;\n     const t1=st.length?+(st[st.length-1][6]||st[st.length-1][7]||0):0;\n     let min=t1>t0&&t0>0?(t1-t0)/60:0;\n     const full=j&&j.shape&&j.shape.length>1?lenKm(j.shape.map(p=>[+p[0],+p[1]])):0;\n     if(full>0&&km>0&&min>0&&Math.abs(km-full)/full>0.02)min=min*km/full;\n     if(!(min>0))min=km/30*60;\n     return {kind:'kt',id:k,pts,km,min,sub:'trip'};\n    }\n   }\n\n   /* zöld KT: élő BKK busz, a megjelenített menet útvonalával */\n   const my=String(LS.get('myplate')||'').toUpperCase().replace(/[^A-Z0-9]/g,'');\n   if(my){\n    const F=typeof fleetCache!=='undefined'?fleetCache:null;\n    const v=F&&Array.isArray(F.list)?F.list.find(x=>x&&x.licensePlate&&String(x.licensePlate).toUpperCase().replace(/[^A-Z0-9]/g,'')===my):null;\n    if(v){\n     const tid=String(v.tripId||'');\n     let pts=[];\n     if(typeof K95!=='undefined'&&K95.L&&String(K95.p||'').toUpperCase().replace(/[^A-Z0-9]/g,'')===my){\n      pts=join(collect(K95.L,['k95line']));\n     }\n     let minutes=0;\n     const cached=B.ktLive;\n     if(pts.length<2){\n      if(cached&&cached.p===my&&cached.tid===tid){\n       pts=cached.pts||[];minutes=cached.min||0;\n      }else if(tid&&typeof kfwBus==='function'){\n       const rec={p:my,tid,pts:[],min:0};\n       B.ktLive=rec;\n       Promise.resolve().then(()=>kfwBus(v.licensePlate)).then(X=>{\n        if(B.ktLive!==rec||!X)return;\n        const I=X.I;if(!I||I.none)return;\n        let a=null;\n        const e=(X.td&&X.td.entry)||{},pl=e.polyline&&e.polyline.points;\n        if(pl){try{a=decodePoly(pl)}catch(_){}}\n        const S0=X.rs||{},sts=X.sts||[];\n        if(!a||a.length<2)a=sts.map(s=>S0[s.stopId]).filter(q=>q&&q.lat!=null).map(q=>[q.lat,q.lon]);\n        if(a&&a.length>1){\n         try{a=(window.k320Ap||(x=>x))(a)}catch(_){}\n         rec.pts=a.map(p=>[+p[0],+p[1]]);\n         if(sts.length>1){\n          const x=sts[0],y=sts[sts.length-1];\n          const t0=+(x.departureTime||x.arrivalTime||0),t1=+(y.arrivalTime||y.departureTime||0);\n          if(t1>t0&&t0>0)rec.min=(t1-t0)/60;\n         }\n        }\n        setTimeout(sync,0);\n       }).catch(()=>{});\n      }\n     }\n     if(pts.length>1){\n      const km=lenKm(pts);\n      return {kind:'kt',id:'live:'+my+':'+tid,pts,km,min:minutes>0?minutes:km/30*60,sub:'live',plate:v.licensePlate};\n     }\n    }\n   }\n  }catch(_){}\n  return null;\n }\n\n function current(){\n  const m=mavInfo();\n  if(m)return m;\n  return volanInfo()||ktInfo();\n }"), ("  if(info.kind==='mav'){\n   try{await k215Choose(info.id,'own')}catch(_){}\n   return;\n  }", "  if(info.kind==='mav'||info.kind==='ktrail'){\n   try{await k215Choose(info.id,'own')}catch(_){}\n   return;\n  }\n  if(info.kind==='kt'){\n   const G=window.__k303;\n   if(info.sub==='live'){\n    const pl=info.plate;\n    try{if(typeof k67dClear==='function')k67dClear(pl);else LS.del('myplate')}catch(_){}\n    B.ktLive=null;\n    return;\n   }\n   try{\n    if(G&&G.rt&&String(G.rt.k)===String(info.id)){G.tok=(G.tok||0)+1;G.rt=null}\n    const S=K71.sel;\n    if(S&&S.m==='own'&&String(S.k)===String(info.id))k71Choose(info.id,'own');\n    try{k71Draw(false)}catch(_){}\n    try{if(G&&G.syncUi)G.syncUi()}catch(_){}\n   }catch(_){}\n   return;\n  }"), ("    }else if(info.kind==='volan'){\n     try{k71Draw(false)}catch(_){}\n    }", "    }else if(info.kind==='volan'){\n     try{k71Draw(false)}catch(_){}\n    }else if(info.kind==='ktrail'&&window.__k333&&typeof window.__k333.replan==='function'){\n     await window.__k333.replan({k:'V:'+info.id});\n    }else if(info.kind==='kt'&&info.sub==='trip'){\n     try{k71Draw(false)}catch(_){}\n    }"), ('     B.sig=sg;B.kind=info.kind;B.id=info.id;', '     B.sig=sg;B.kind=info.kind;B.id=info.id;\n     const bc=chip();if(bc)bc.dataset.k334bar=info.kind;')]
for _a,_b in _K28_F27:
    assert F27.count(_a)==1, ('k33428 kt',F27.count(_a),_a[:80])
    F27=F27.replace(_a,_b)

# k33429: Kapcsolatok és adatok – beágyazott beállítási szekciók
_k29 = [
 ('function scan(){', 'function k29Sections(s){\n  const out=[...s.children];\n  const g=document.getElementById(\'k33429conn\');\n  if(g&&s.contains(g))out.push(...g.children);\n  return out;\n}\nfunction scan(){\n  try{if(window.K33429SET)window.K33429SET.sync()}catch(e){}'),
 ('for(const c of s.children){ if(isSection(c)){ try{apply(c)}catch(e){} } }', 'for(const c of k29Sections(s)){ if(isSection(c)){ try{apply(c)}catch(e){} } }'),
 ('for(const c of s.children){if(isSection(c)){const hd=headOf(c);', 'scan();for(const c of k29Sections(s)){if(isSection(c)){const hd=headOf(c);'),
 ("function secOfHead(hd){ const sec=hd&&hd.parentElement; return sec&&sec.classList.contains('k334sa-sec')&&sec.parentElement===set()?sec:null; }",
  "function k29Parent(p){return !!p&&(p===set()||(p.id==='k33429conn'&&!!set()&&set().contains(p)));}\nfunction secOfHead(hd){ const sec=hd&&hd.parentElement; return sec&&sec.classList.contains('k334sa-sec')&&k29Parent(sec.parentElement)?sec:null; }"),
 ("sec.tagName!=='DETAILS'||!sec.classList.contains('k334sa-sec')||sec.parentElement!==set()", "sec.tagName!=='DETAILS'||!sec.classList.contains('k334sa-sec')||!k29Parent(sec.parentElement)"),
 ("  sec.classList.toggle('k334sa-closed',!sec.open);\n  hd.setAttribute('aria-expanded',sec.open?'true':'false');\n},true);",
  "  sec.classList.toggle('k334sa-closed',!sec.open);\n  hd.setAttribute('aria-expanded',sec.open?'true':'false');\n  if(sec.open&&sec.parentElement&&sec.parentElement.id==='k33429conn')setOpen(sec.parentElement,true);\n},true);"),
 ("  hd.setAttribute('aria-expanded',open?'true':'false');\n}\nfunction k29Parent", 
  "  hd.setAttribute('aria-expanded',open?'true':'false');\n  const pg=sec.parentElement;\n  if(open&&pg&&pg.id==='k33429conn'&&set()&&set().contains(pg)){\n    if(OPEN.get('#k33429conn')!==true||pg.classList.contains('k334sa-closed')||!pg.classList.contains('k334sa-sec'))setOpen(pg,true);\n  }\n}\nfunction k29Parent"),
 ("const DESC={", "const DESC={\n 'Kapcsolatok és adatok':'Az alkalmazás verziója és frissítése, a BKK API-kulcs, a szerver és az eszközszinkron, az adatok exportálása és importálása, az adatfrissítés és az indulási napló.',\n 'Alkalmazás verziója':'Az alkalmazás futó verziója, a frissítések keresése és telepítése.',"),
 ("window.K334SACC={scan,", "window.K334SACC={reveal:(c,parentOnly)=>{syncVisibleForReveal();if(parentOnly){setOpen(c,true);const g=c.parentElement;if(g&&g.id==='k33429conn')setOpen(g,true)}else setOpen(c,true)},scan,"),
 ("window.K334SACC={reveal:", "function syncVisibleForReveal(){const s=set();if(!s)return;if(visible(s)!==wasVisible)scan();}\nwindow.K334SACC={reveal:"),
]
for _a,_b in _k29:
    assert SACC.count(_a)==1, ('k33429',SACC.count(_a),_a[:100])
    SACC=SACC.replace(_a,_b)

EDITS.append((
 "const io=document.getElementById('ioBox')||document.getElementById('aboutBox');if(io)s.insertBefore(h,io);else s.appendChild(h);",
 "const io=document.getElementById('k33429conn')||document.getElementById('ioBox')||document.getElementById('aboutBox');if(io)s.insertBefore(h,io);else s.appendChild(h);",
 1))

# k33430: a Volán BMH gombról a régi JELÖLT állapot eltávolítása
EDITS.extend([
    ("function k223Norm(r){const k=K223.K[r];if(!k)return 'r';const x=LS.get(k[0]),y=LS.get(k[1]);let s;\n if(x===y)",
     "function k223Norm(r){const k=K223.K[r];if(!k)return 'r';let x=LS.get(k[0]),y=LS.get(k[1]);let s;\n if(r==='v'){if(x==='j')x='r';if(y==='j')y='r'}\n if(x===y)", 1),
    ('function k223Set(r,s){const k=K223.K[r];LS.set(k[0],s);LS.set(k[1],s)}',
     "function k223Set(r,s){const k=K223.K[r];if(r==='v'&&s==='j')s='r';LS.set(k[0],s);LS.set(k[1],s)}", 1),
    ("function k223Tap(r){const s=K223.C[k223Norm(r)]||'a';",
     "function k223Tap(r){const cur=k223Norm(r);const s=(r==='v'?(cur==='a'?'r':'a'):K223.C[cur])||'a';", 1),
    ('const s=k223Norm(r),nx=K223.C[s];',
     "const s=k223Norm(r),nx=r==='v'?(s==='a'?'r':'a'):K223.C[s];", 1),
    ("if(r==='v'){try{LS.set('k75vs',s);LS.set('k75vt',s)}catch(e){}return}",
     "if(r==='v'){if(s==='j')s='r';try{LS.set('k75vs',s);LS.set('k75vt',s)}catch(e){}return}", 1),
    ("s=(x==='a'||x==='y'||x==='g')?'a':(x==='j'?'j':'r')",
     "s=(x==='a'||x==='y'||x==='g')?'a':'r'", 1),
    ("function k252vmsOn(){try{const x=LS.get('k75vs');return !!(x&&x!=='r')}catch(e){return false}}",
     "function k252vmsOn(){try{const x=LS.get('k75vs');return !!(x&&x!=='r'&&x!=='j')}catch(e){return false}}", 1),
    ("const t='Volán megállók';",
     "const t=(LS.get('k75vs')==='a'||LS.get('k75vs')==='y'||LS.get('k75vs')==='g'?'Volán megállók: Bekapcs · bökés: Kikapcs':'Volán megállók: Kikapcs · bökés: Bekapcs');", 1),
    ("if(v.title!=='Volán megállók')v.title='Volán megállók';\n   if(v.getAttribute('aria-label')!=='Volán megállók')v.setAttribute('aria-label','Volán megállók');",
     "{const t=(LS.get('k75vs')==='a'||LS.get('k75vs')==='y'||LS.get('k75vs')==='g'?'Volán megállók: Bekapcs · bökés: Kikapcs':'Volán megállók: Kikapcs · bökés: Bekapcs');if(v.title!==t)v.title=t;\n   if(v.getAttribute('aria-label')!==t)v.setAttribute('aria-label',t);}", 1),
    ('function synApply(D,S){const snap=S.snap,',
     "function synApply(D,S){if(D&&typeof D==='object'){for(const k of ['k75vs','k75vt']){if(D[k]&&D[k].v==='j'){if(D===arguments[0])D=Object.assign({},D);D[k]=Object.assign({},D[k],{v:'r'});}} }const snap=S.snap,", 1),
    ("try{SYN.hold.ch.forEach(k=>{const e=SYN.hold.D[k];if(e.v==null)localStorage.removeItem('kt_'+k);else localStorage.setItem('kt_'+k,e.v)})}",
     "try{SYN.hold.ch.forEach(k=>{const e=SYN.hold.D[k];const v=((k==='k75vs'||k==='k75vt')&&e.v==='j')?'r':e.v;if(v==null)localStorage.removeItem('kt_'+k);else localStorage.setItem('kt_'+k,v)})}", 1),
])

# k33431: MÁV vasúti pontok belső színe
for _p31 in __import__('json').loads((VD / 'k33431mavdot.part').read_text(encoding='utf-8').split('<!--K33431MAVDOT_PATCH', 1)[1].split('K33431MAVDOT_PATCH-->', 1)[0]):
    assert MAPSTYLE.count(_p31['old']) == 1, ('k33431', MAPSTYLE.count(_p31['old']), _p31['old'][:80])
    MAPSTYLE = MAPSTYLE.replace(_p31['old'], _p31['new'])

# k33432: térképi megállóbeállítások szinkronizálása eszközök között
_K32 = _json.loads((VD / 'k33432mapsync.part').read_text(encoding='utf-8').split('<!--K33432MAPSYNC ', 1)[1].split(' K33432MAPSYNC-->', 1)[0])
EDITS += [(a, b, 1) for a, b in _K32['core']]
for _p32 in _K32['style']:
    assert MAPSTYLE.count(_p32['old']) == 1, ('k33432', MAPSTYLE.count(_p32['old']))
    MAPSTYLE = MAPSTYLE.replace(_p32['old'], _p32['new'])

def make(kind, tag):
    src = f'kt-{kind}-v3.33.html'
    raw = (REL / src).read_bytes()
    assert hashlib.sha256(raw).hexdigest() == SRC_SHA[src], f'Unexpected SHA for {src}'
    t = raw.decode('utf-8')
    a = f"APP_VER='v3.33 · 2026-12-23 · Fejlesztői ({tag})'"
    assert t.count(a) == 1
    t = t.replace(a, a.replace('v3.33', 'v3.34.32'), 1)
    charset = '<meta charset="utf-8">'
    assert t.count(charset) >= 1 and t.index(charset) < 200
    t = t.replace(charset, charset + '\n<meta name="kt-version" content="v3.34.32">', 1)
    f26b = (VD / 'k33426bpu.part').read_text(encoding='utf-8')
    bpu_edits = [(_p['old'], _p['new'], 1) for _p in _json.loads(f26b.split('<!--K33426BPU_PATCH', 1)[1].split('K33426BPU_PATCH-->', 1)[0])]
    for old, new, n in EDITS + bpu_edits:
        assert t.count(old) == n, f'{src}: {t.count(old)} db: {old[:70]}'
        t = t.replace(old, new)
    i = t.index('<style>')
    assert '<script' not in t[:i]
    t = t[:i] + HEADP + t[i:]
    assert t.endswith(TAIL) and PART.endswith(TAIL)
    return (t[:-len(TAIL)] + PART[:-len(TAIL)] + TAILP + FIX20 + MLP + OFFP + PROFP + RTRC + K320F + BFP + DSP + SUP + SMP + GLP + VUP + MBR + BLP + MRP + SHP + SCP + PSP + BWOUT + FDA + BTRAIL + FDDIR + FDSR + TSMOOTH + DEPSND + XTR + POTLO + SACC + RTRVIS + AAARROW + ZOOMSTEP + POCR + STOPLEAD + ROUTEBOX + (FAMILY_A if kind == 'asztali' else FAMILY) + TURNPOS + NAVROW + NAVHUD + HEVPOT + HEVVIS + MAVAUTO + TRAM + METRO + TROLI + CAPSULE_REORG + MAPSTYLE + VOLANHT + MENUFIX + HOUSEFIX + STOPX + NAVALIGN + METROTL + TILEX + ALLTL + PROFIMP + OCRTILE + TLDRAG + MPOTLO + BEO + NOTE + WB23 + F24 + F25 + F26 + F27 + F28 + F28U + F29 + F30 + TAIL).encode('utf-8')

if __name__ == '__main__':
    same = True
    for kind, tag in (('tartalek', 'mobil'), ('asztali', 'asztali')):
        dst = REL / f'kt-{kind}-v3.34.html'
        dst.write_bytes(make(kind, tag))
        h1 = hashlib.sha256(dst.read_bytes()).hexdigest()
        dst.write_bytes(make(kind, tag))
        h2 = hashlib.sha256(dst.read_bytes()).hexdigest()
        same &= h1 == h2
        print(f'BUILT {dst} ({dst.stat().st_size} B) sha256={h2}')
    print('DOUBLE_BUILD_IDENTICAL=' + ('OK' if same else 'HIBA'))
