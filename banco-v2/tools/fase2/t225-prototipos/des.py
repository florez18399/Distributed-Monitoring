import math, random, heapq
from collections import deque
def simular(media, q, tasas, dias=6, sigma_rel=0.25, U=10.0, reb=2.0, creb=0.40, P=100.0, bg=0.0, semilla=1):
    """CFS de un cgroup con un hilo (bucle de eventos), rebanadas de 2 ms en turno rotatorio.
    tasas: llegadas/s por hora simulada (24); 1 h simulada = 24 s de reloj."""
    rnd = random.Random(semilla)
    llegadas = []; t = 0.0; fin = dias*24*24*1000.0
    while True:
        h = int((t/1000.0/24.0) % 24); lam = (tasas[h] or 0.0)/1000.0
        lmax = max(x or 0 for x in tasas)/1000.0
        t += rnd.expovariate(lmax)
        if t >= fin: break
        h = int((t/1000.0/24.0) % 24)
        if rnd.random() < (tasas[h] or 0)/1000.0/lmax:
            W = max(0.0, rnd.gauss(media, media*sigma_rel))*U
            llegadas.append((t, W, h))
    out = []; i = 0; cola = deque(); t = 0.0; per = -1; bud = 0.0
    while i < len(llegadas) or cola:
        if not cola:
            t = max(t, llegadas[i][0])
        while i < len(llegadas) and llegadas[i][0] <= t:
            a, W, hh = llegadas[i]
            cola.append([a, W, reb, hh]); i += 1   # CPU total, rebanada en curso
        r = cola.popleft()
        tramo = min(r[2], r[1])
        while tramo > 1e-9:
            pk = math.floor(t/P)
            if pk != per: per = pk; bud = q - bg
            if bud <= 1e-9:
                t = (pk+1)*P; continue
            x = min(tramo, bud, (pk+1)*P - t)
            t += x; bud -= x; tramo -= x; r[1] -= x
        t += creb                      # la cesion del bucle: pared, fuera de la cuota (N4)
        if r[1] <= 1e-9:
            out.append((t - r[0], r[3]))
        else:
            r[2] = reb
            while i < len(llegadas) and llegadas[i][0] <= t:
                a, W, hh = llegadas[i]
                cola.append([a, W, reb, hh]); i += 1
            cola.append(r)
    return out
