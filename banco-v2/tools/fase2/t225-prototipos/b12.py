# Plazos derivados de lo medido: deadline(n) = max(m * E[S_total(n)], max_v timeout(n->v) + margen)
# timeout(u->v) = deadline(v) + margen.  Carga y cuota SIN TOCAR.
import importlib.util, json, random, sys, os
from des import simular
sp = importlib.util.spec_from_file_location('m', os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'modelo-servicio.py'))
m = importlib.util.module_from_spec(sp)
sp.loader.exec_module(m)
d=json.load(open(sys.argv[1])); BETA=0.6; MARGEN=float(sys.argv[3]) if len(sys.argv)>3 else 50
ms=[float(x) for x in sys.argv[2].split(',')]
cache={}
for z in 'abcd':
    M,N,svc,sync=m.cargar(z)
    for n in svc:
        v=d['nodos'][z+'/'+n]; q=m.cuota(N[n]['umbral']['cpu'])
        s=simular(N[n]['carga']['media'],q,[(x or 0)*BETA+1e-6 for x in v['tasa_hora']],dias=4)
        pk=max(x or 0 for x in v['tasa_hora']); horas={h for h in range(24) if (v['tasa_hora'][h] or 0)>=0.8*pk}
        cache[(z,n)]=[x for x,h in s if h in horas]
for mm in ms:
    print('==== m = %.1f  (margen de anidamiento %d ms)'%(mm,MARGEN))
    for z in 'abcd':
        M,N,svc,sync=m.cargar(z)
        dl={}
        for n in m.orden_inverso(svc,sync):
            hijos=[e['to'] for e in sync if e['from']==n]
            base=mm*d['nodos'][z+'/'+n]['total']
            piso=max([dl[h]+2*MARGEN for h in hijos],default=0)
            dl[n]=max(base,piso)
        lam={n:d['nodos'][z+'/'+n]['lam'] for n in svc}
        a={n:max(0.0,lam[n]-sum(lam[e['from']]*e['probability'] for e in sync if e['to']==n)) for n in svc}
        tot=sum(a.values()); puertas=[(n,a[n]/tot) for n in svc if a[n]/tot>0.02]
        rnd=random.Random(5); fallos={n:0 for n in svc}; vis={n:0 for n in svc}; err=0; T=60000
        def visita(n):
            vis[n]+=1; own=rnd.choice(cache[(z,n)])
            if own>=dl[n]: fallos[n]+=1; return dl[n],True
            rs=[visita(e['to']) for e in sync if e['from']==n and rnd.random()<e['probability']]
            tt=[r[0] for r in rs]
            sub=(max(tt) if N[n].get('fanout')=='paralelo' else sum(tt)) if tt else 0.0
            if own+sub>=dl[n]: fallos[n]+=1; return dl[n],True
            if any(r[1] for r in rs) and N[n].get('politica_dependencia','estricta')=='estricta': return own+sub,True
            return own+sub,False
        for _ in range(T):
            r=rnd.random(); acc=0
            for n,w in puertas:
                acc+=w
                if r<=acc: break
            f0=sum(fallos.values()); visita(n)
            if sum(fallos.values())>f0: err+=1
        print(' arq-%s e2e(pico) %.2f%%   '%(z,100*err/T)+'  '.join('%s %d(%d) %.2f%%'%(n,dl[n],N[n]['umbral']['deadline_ms'],100*fallos[n]/max(1,vis[n])) for n in svc))
