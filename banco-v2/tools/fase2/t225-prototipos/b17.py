import importlib.util, json, random, sys, statistics as st
from des import simular
import os; sp=importlib.util.spec_from_file_location('m', os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'modelo-servicio.py')); m=importlib.util.module_from_spec(sp); sp.loader.exec_module(m)
d=json.load(open(sys.argv[1])); BETA=0.6; DIAS=3
lect=sys.argv[2]; fs=[float(x) for x in sys.argv[3].split(',')]
def plazo_propio(N,sync,n):
    dl=N[n]['umbral']['deadline_ms']
    if lect=='literal': return dl
    to=[e.get('timeout_ms',0) for e in sync if e['from']==n]
    return dl-max(to) if to else dl
def sim(c,q,tasas): return simular(c,q,[(x or 0)*BETA+1e-6 for x in tasas],dias=DIAS)
for f in fs:
    print('==== lectura %s  f=%.3f'%(lect,f)); res={}
    for z in 'abcd':
        M,N,svc,sync=m.cargar(z); muestras={}; filas=[]
        for n in svc:
            v=d['nodos'][z+'/'+n]; q=m.cuota(N[n]['umbral']['cpu']); obj=f*plazo_propio(N,sync,n)
            lo,hi=0.05,80.0; sat=False
            for _ in range(13):
                mid=(lo*hi)**0.5; s=sim(mid,q,v['tasa_hora']); mu=st.mean(x for x,_ in s)
                lo,hi=(mid,hi) if mu<obj else (lo,mid)
            c=hi; s=sim(c,q,v['tasa_hora']); mu=st.mean(x for x,_ in s)
            rho=max(x or 0 for x in v['tasa_hora'])*c*10/(q*10)
            if abs(mu-obj)/obj>0.15: sat=True
            pk=max(x or 0 for x in v['tasa_hora']); horas={h for h in range(24) if (v['tasa_hora'][h] or 0)>=0.8*pk}
            muestras[n]=([x for x,h in s if h in horas] or [x for x,_ in s])
            filas.append((n,N[n]['carga']['media'],c,q,obj,mu,rho,sat))
        # transacciones
        lam={n:d['nodos'][z+'/'+n]['lam'] for n in svc}
        a={n:max(0.0,lam[n]-sum(lam[e['from']]*e['probability'] for e in sync if e['to']==n)) for n in svc}
        tot=sum(a.values()); puertas=[(n,a[n]/tot) for n in svc if a[n]/tot>0.02]
        rnd=random.Random(5); fallos={n:0 for n in svc}; vis={n:0 for n in svc}; err=0; T=40000
        def visita(n):
            vis[n]+=1; dl=N[n]['umbral']['deadline_ms']; own=rnd.choice(muestras[n])
            if own>=dl: fallos[n]+=1; return dl,True
            hijos=[e for e in sync if e['from']==n and rnd.random()<e['probability']]
            rs=[visita(e['to']) for e in hijos]
            tt=[r[0] for r in rs]
            sub=(max(tt) if N[n].get('fanout')=='paralelo' else sum(tt)) if tt else 0.0
            malo=any(r[1] for r in rs)
            if own+sub>=dl: fallos[n]+=1; return dl,True
            if malo and N[n].get('politica_dependencia','estricta')=='estricta': return own+sub,True
            return own+sub,False
        for _ in range(T):
            r=rnd.random(); acc=0
            for n,w in puertas:
                acc+=w
                if r<=acc: break
            f0=sum(fallos.values()); visita(n)
            if sum(fallos.values())>f0: err+=1
        print(' arq-%s  e2e(pico) %.2f%%'%(z,100*err/T))
        for n,c0,c,q,obj,mu,rho,sat in filas:
            print('   %-14s carga %5.2f->%6.2f  q %3.0f  objetivo %6.0f  logrado %6.0f  rho_pico %.2f  p_propio %.2f%%%s'%(n,c0,c,q,obj,mu,rho,100*fallos[n]/max(1,vis[n]),'  SATURA' if sat or rho>0.9 else ''))
        sys.stdout.flush()
