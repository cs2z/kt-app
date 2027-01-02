#!/usr/bin/env python3
"""Determinisztikus build a KT 3D pilot kiadáshoz (kt-3d-teszt.html)."""
import hashlib
import subprocess
import sys
import tempfile
import json
import re
from pathlib import Path

VERSION = 'KT 3D v0.1.32.3'
VD = Path(__file__).resolve().parent
ROOT = VD.parent.parent
REL = ROOT / 'release'
TEMPLATE = VD / 'kt3d_template.html'
MAV_JSON = VD / 'mav_stations.json'
MAVBUSZ_JSON = VD / 'mavbusz_stops.json'
VOLAN_PU_JSON = VD / 'volan_pu_names.json'
BKK_JSON = VD / 'bkk_stops.json'
OUT_NAME = 'kt-3d-teszt.html'


def load_mav_compact():
    raw = MAV_JSON.read_text(encoding='utf-8').strip()
    arr = json.loads(raw)
    assert isinstance(arr, list) and len(arr) > 1000, f'Unexpected station count: {len(arr)}'
    compact = json.dumps(arr, ensure_ascii=False, separators=(',', ':'))
    v333 = REL / 'kt-asztali-v3.33.html'
    if v333.exists():
        t = v333.read_text(encoding='utf-8')
        i = t.index('const K88MD=[')
        j = t.index('];', i) + 1
        ref = json.dumps(json.loads(t[i + len('const K88MD='):j]), ensure_ascii=False, separators=(',', ':'))
        assert compact == ref, 'mav_stations.json differs from K88MD in kt-asztali-v3.33.html'
    return compact


def load_mavbusz_compact():
    raw = MAVBUSZ_JSON.read_text(encoding='utf-8').strip()
    arr = json.loads(raw)
    assert isinstance(arr, list) and len(arr) >= 450, f'Unexpected mavbusz count: {len(arr)}'
    compact = json.dumps(arr, ensure_ascii=False, separators=(',', ':'))
    v334 = REL / 'kt-asztali-v3.34.html'
    if v334.exists():
        t = v334.read_text(encoding='utf-8')
        m = re.search(r'<script id="k262d" data-k262=[^>]*>.*?window\.__K262D=(\{.*?\});?</script>', t, re.S)
        assert m, '__K262D not found in kt-asztali-v3.34.html'
        ref = json.dumps(json.loads(m.group(1))['s'], ensure_ascii=False, separators=(',', ':'))
        assert compact == ref, 'mavbusz_stops.json differs from __K262D.s in kt-asztali-v3.34.html'
    return compact


def load_volan_pu_compact():
    raw = VOLAN_PU_JSON.read_text(encoding='utf-8').strip()
    arr = json.loads(raw)
    assert isinstance(arr, list) and len(arr) >= 10, f'Unexpected volan_pu_names count: {len(arr)}'
    return json.dumps(arr, ensure_ascii=False, separators=(',', ':'))


def load_bkk_compact():
    raw = BKK_JSON.read_text(encoding='utf-8').strip()
    obj = json.loads(raw)
    for k in ('busz', 'vill', 'troli', 'metro', 'hev'):
        assert isinstance(obj.get(k), list) and len(obj[k]) >= 40, f'Unexpected bkk[{k}] count'
    return json.dumps(obj, ensure_ascii=False, separators=(',', ':'))


def load_budapest_boundary_compact():
    d = json.loads((VD / 'budapest_boundary.json').read_text(encoding='utf-8'))
    assert d.get('type') == 'Feature' and d.get('properties', {}).get('osm_relation') == 37244
    assert d.get('geometry', {}).get('type') in ('LineString', 'MultiLineString')
    return json.dumps(d, ensure_ascii=False, separators=(',', ':'))

def build_bytes():
    tpl = TEMPLATE.read_text(encoding='utf-8')
    mav = load_mav_compact()
    mavbusz = load_mavbusz_compact()
    volan_pu = load_volan_pu_compact()
    bkk = load_bkk_compact()
    budapest_boundary = load_budapest_boundary_compact()
    stop_routes_obj = json.loads((VD / 'bkk_stop_routes.json').read_text(encoding='utf-8'))
    stops_obj = json.loads(bkk)
    for mode in ('busz', 'vill', 'troli', 'metro', 'hev'):
        assert len(stop_routes_obj[mode]) == len(stops_obj[mode]), f'Unexpected stop route count: {mode}'
        assert all(isinstance(j, int) and 0 <= j < len(stop_routes_obj['r']) for row in stop_routes_obj[mode] for j in row)
    stop_routes = json.dumps(stop_routes_obj, ensure_ascii=False, separators=(',', ':')).replace('<', r'\u003c')
    assert tpl.count('__KT3D_VER__') >= 2, 'Missing __KT3D_VER__ placeholders'
    assert tpl.count('__KT3D_MAV_DATA__') == 1, 'Missing __KT3D_MAV_DATA__ placeholder'
    assert tpl.count('__KT3D_MAVBUSZ_DATA__') == 1, 'Missing __KT3D_MAVBUSZ_DATA__ placeholder'
    assert tpl.count('__KT3D_VOLAN_PU_NAMES__') == 1, 'Missing __KT3D_VOLAN_PU_NAMES__ placeholder'
    assert tpl.count('__KT3D_BKK_DATA__') == 1, 'Missing __KT3D_BKK_DATA__ placeholder'
    assert tpl.count('__KT3D_BUDAPEST_BOUNDARY__') == 1, 'Missing __KT3D_BUDAPEST_BOUNDARY__ placeholder'
    assert tpl.count('__KT3D_BKK_STOP_ROUTES__') == 1, 'Missing __KT3D_BKK_STOP_ROUTES__ placeholder'
    html = (
        tpl.replace('__KT3D_VER__', VERSION).replace('__KT3D_BADGE__', VERSION.removeprefix('KT 3D '))
        .replace('__KT3D_MAV_DATA__', mav)
        .replace('__KT3D_MAVBUSZ_DATA__', mavbusz)
        .replace('__KT3D_VOLAN_PU_NAMES__', volan_pu)
        .replace('__KT3D_BKK_DATA__', bkk)
        .replace('__KT3D_BUDAPEST_BOUNDARY__', budapest_boundary)
        .replace('__KT3D_BKK_STOP_ROUTES__', stop_routes)
    )
    return html.encode('utf-8')


def terrain_template_bytes():
    src = TEMPLATE.read_text(encoding='utf-8')
    diff = VD / 'terrain.diff'
    with tempfile.TemporaryDirectory() as td:
        inp = Path(td) / 'in.html'
        out = Path(td) / 'out.html'
        inp.write_text(src, encoding='utf-8')
        subprocess.check_call(['patch', '-s', '-o', str(out), str(inp), str(diff)])
        return out.read_text(encoding='utf-8')


if __name__ == '__main__':
    terrain = '--terrain' in sys.argv
    out_arg = None
    if '--out' in sys.argv:
        out_arg = sys.argv[sys.argv.index('--out') + 1]
    REL.mkdir(parents=True, exist_ok=True)
    dst = Path(out_arg) if out_arg else (REL / ('kt-3d-domborzat.html' if terrain else OUT_NAME))
    if terrain:
        original = TEMPLATE.read_text(encoding='utf-8')
        TEMPLATE.write_text(terrain_template_bytes(), encoding='utf-8')
    b1 = build_bytes()
    dst.write_bytes(b1)
    h1 = hashlib.sha256(dst.read_bytes()).hexdigest()
    b2 = build_bytes()
    dst.write_bytes(b2)
    if terrain:
        TEMPLATE.write_text(original, encoding='utf-8')
    h2 = hashlib.sha256(dst.read_bytes()).hexdigest()
    same = (h1 == h2)
    print(f'BUILT {dst} ({dst.stat().st_size} B) sha256={h2}')
    print('DOUBLE_BUILD_IDENTICAL=' + ('OK' if same else 'HIBA'))
    assert same, 'Double build mismatch!'
