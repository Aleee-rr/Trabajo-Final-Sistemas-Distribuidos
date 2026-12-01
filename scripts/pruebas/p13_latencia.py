"""P13 - Latencia de extremo a extremo: desde el POST hasta que la Saga queda COMPLETADA.

Mide, por solicitud secuencial:  (1) tiempo de aceptacion (POST /v1/assignments -> 202) y
(2) tiempo total (POST -> estado terminal de la Saga, consultando GET /v1/sagas/{id}).
Nota: el consumidor agrupa eventos en una ventana de VENTANA_S (3 s por defecto); el tiempo total
incluye esa espera base por diseno.

Uso (desde la raiz del repo, con .env.t2 cargado):
    python scripts/pruebas/p13_latencia.py --n 30 --nodo 1 --salida p13_resultados.json [--limpiar]
"""
import argparse
import json
import sys
import time

import _comun as c


def medir(n, nodo, recurso, cantidad, prefijo, intervalo, timeout_saga, reloj):
    aceptacion, total, errores = [], [], []
    for i in range(n):
        sid = f"{prefijo}-{i}"
        cuerpo = {"node_id": nodo, "lamport": reloj.tick(), "recurso": recurso,
                  "cantidad": cantidad, "message_id": sid, "lote": prefijo}
        t0 = time.perf_counter()
        status, datos, _url, ms = c.enviar_asignacion(cuerpo)
        if status != 202:
            errores.append((sid, status, datos))
            continue
        if isinstance(datos, dict) and "lamport" in datos:
            reloj.observe(datos["lamport"])
        aceptacion.append(ms)
        limite = t0 + timeout_saga
        estado = None
        while time.perf_counter() < limite:
            s = c.consultar_saga(sid)
            if s and s["estado"] in c.ESTADOS_TERMINALES:
                estado = s["estado"]
                break
            time.sleep(intervalo)
        if estado == "COMPLETADA":
            total.append((time.perf_counter() - t0) * 1000)
        else:
            errores.append((sid, "saga", estado or "sin terminar"))
    return aceptacion, total, errores


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--n", type=int, default=30)
    ap.add_argument("--nodo", type=int, default=1)
    ap.add_argument("--recurso", default="memoria_mb")
    ap.add_argument("--cantidad", type=int, default=1)
    ap.add_argument("--prefijo", default=None)
    ap.add_argument("--intervalo", type=float, default=0.2, help="segundos entre consultas de la Saga")
    ap.add_argument("--timeout-saga", type=float, default=30.0)
    ap.add_argument("--salida", default=None, help="archivo JSON con los resultados (evidencia)")
    ap.add_argument("--limpiar", action="store_true", help="liberar reservas de la prueba (requiere MONGO_URI)")
    a = ap.parse_args()

    prefijo = a.prefijo or f"p13-{int(time.time())}"
    aceptacion, total, errores = medir(a.n, a.nodo, a.recurso, a.cantidad, prefijo,
                                       a.intervalo, a.timeout_saga, c.Reloj(int(time.time())))
    print(f"prefijo={prefijo}  solicitudes={a.n}  Sagas COMPLETADAS={len(total)}  errores={len(errores)}")
    salida = {"prefijo": prefijo, "n": a.n, "errores": [list(map(str, e)) for e in errores]}
    if aceptacion:
        r = c.resumen(aceptacion)
        salida["aceptacion_ms"] = r
        print("aceptacion (ms):    media={media:.2f} p50={p50:.2f} p95={p95:.2f} max={max:.2f}".format(**r))
    if total:
        r = c.resumen(total)
        salida["extremo_a_extremo_ms"] = r
        print("extremo a extremo:  media={media:.0f} p50={p50:.0f} p95={p95:.0f} max={max:.0f}  (ms)".format(**r))
    for e in errores[:5]:
        print("  error:", e)
    if a.salida:
        with open(a.salida, "w", encoding="utf-8") as f:
            json.dump(salida, f, indent=2, ensure_ascii=False)
        print("resultados guardados en", a.salida)
    if a.limpiar:
        print("reservas liberadas:", c.liberar_reservas_de_prueba(c.get_bd(), prefijo))
    return 0 if not errores and total else 1


if __name__ == "__main__":
    sys.exit(main())
