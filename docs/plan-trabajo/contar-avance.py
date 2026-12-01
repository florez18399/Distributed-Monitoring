#!/usr/bin/env python3
#!/usr/bin/env python3
"""Avance por fase, derivado de los CHECKLISTS, no estimado a mano.

    cd docs/plan-trabajo && ./contar-avance.py

Regla: ✅ = 1, 🟡 = 1/2, ⬜ = 0, sobre las tareas VIGENTES (⛔ retiradas y 🔄
absorbidas no cuentan). Lee las dos formas que conviven en el plan: filas de
tabla `| T-xxx | ... | estado |` y casillas `- [x] / - [~] / - [ ]`.

Existe porque el 2026-09-26 el recuento a mano y el del checklist no coincidian:
se habian excluido las T-DUP de Fase 2 y se habian dado por parciales tres
tareas de Fase 3 que su checklist marcaba abiertas. El numero que se publica
tiene que salir de la misma fuente que se edita.
"""
import glob, re


def val(e): return 1.0 if e=='hecha' else 0.5 if e=='media' else 0.0
def estado_txt(t):
    if '⛔' in t or '🔄' in t: return 'retirada'
    if '🟡' in t: return 'media'
    if '✅' in t or t.strip().startswith('[x]'): return 'hecha'
    return 'abierta'
res={}
for f in sorted(glob.glob('0[2-9]-*.md')+glob.glob('10-*.md')):
    fase = re.search(r'0?(\d)-fase(\d)', f)
    nombre = 'Fase ' + (fase.group(2) if fase else '?')
    items=[]
    for l in open(f):
        m=re.match(r'\|\s*~?~?\*?\*?(T-[A-Z]*\d+)', l)
        if m and len(l.split('|'))>=4:
            items.append((m.group(1), estado_txt(l.split('|')[3]))); continue
        c=re.match(r'\s*- \[([ x~-])\]\s*(.*)', l)
        if c:
            marca=c.group(1); resto=c.group(2)
            e = 'hecha' if marca=='x' else ('media' if marca in '~-' else ('media' if '🟡' in resto else 'abierta'))
            if '⛔' in resto: e='retirada'
            items.append(('chk', e))
    vig=[i for i in items if i[1]!='retirada']
    if not vig: continue
    res[nombre]=(sum(1 for _,e in vig if e=='hecha'), sum(1 for _,e in vig if e=='media'),
                 sum(1 for _,e in vig if e=='abierta'), len(vig),
                 sum(val(e) for _,e in vig)/len(vig)*100, len(items)-len(vig))
for k,(h,m,a,n,pct,ret) in res.items():
    print(f"{k}: ✅{h} 🟡{m} ⬜{a} de {n} vigentes ({ret} retiradas) -> {pct:.0f}%")
