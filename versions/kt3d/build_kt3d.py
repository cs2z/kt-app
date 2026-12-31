#!/usr/bin/env python3
"""Determinisztikus build a KT 3D pilot kiadáshoz (kt-3d-teszt.html)."""
import hashlib
import json
from pathlib import Path

VERSION = 'KT 3D v0.1.1'
VD = Path(__file__).resolve().parent
ROOT = VD.parent.parent
REL = ROOT / 'release'
TEMPLATE = VD / 'kt3d_template.html'
MAV_JSON = VD / 'mav_stations.json'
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

def build_bytes():
    tpl = TEMPLATE.read_text(encoding='utf-8')
    mav = load_mav_compact()
    assert tpl.count('__KT3D_VER__') >= 2, 'Missing __KT3D_VER__ placeholders'
    assert tpl.count('__KT3D_MAV_DATA__') == 1, 'Missing __KT3D_MAV_DATA__ placeholder'
    html = tpl.replace('__KT3D_VER__', VERSION).replace('__KT3D_MAV_DATA__', mav)
    return html.encode('utf-8')

if __name__ == '__main__':
    REL.mkdir(parents=True, exist_ok=True)
    dst = REL / OUT_NAME
    b1 = build_bytes()
    dst.write_bytes(b1)
    h1 = hashlib.sha256(dst.read_bytes()).hexdigest()
    b2 = build_bytes()
    dst.write_bytes(b2)
    h2 = hashlib.sha256(dst.read_bytes()).hexdigest()
    same = (h1 == h2)
    print(f'BUILT {dst} ({dst.stat().st_size} B) sha256={h2}')
    print('DOUBLE_BUILD_IDENTICAL=' + ('OK' if same else 'HIBA'))
    assert same, 'Double build mismatch!'
