"""P11 - Concurrencia: el inventario nunca se sobreasigna.

Lanza K solicitudes SIMULTANEAS de `cantidad` unidades sobre un mismo recurso, con K*cantidad mayor que la
capacidad libre. Verifica que:  (a) la suma de reservas activas nunca supera la capacidad total,
(b) solo se completan las Sagas que caben, (c) las excedentes terminan COMPENSADA por 'recurso insuficiente'
y (d) el historial de asignaciones queda consistente con el estado de cada Saga.

Uso (desde la raiz del repo, con .env.t2 cargado):
    python scripts/pruebas/p11_sobreasignacion.py --nodo 1 --recurso memoria_mb [--limpiar]

OJO: las Sagas completadas consumen capacidad real del inventario. Use --limpiar para liberar las
reservas de esta prueba al terminar (solo toca reservas cuyo saga_id empieza por el prefijo de la prueba).
"""
import argparse
import math
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import _comun as c


def plan_sobreasignacion(libre):
    """(cantidad, k): k solicitudes de `cantidad` cuya suma supera `libre` (k*cantidad > libre)."""
    if libre <= 0:
        raise ValueError("no hay capacidad libre; la prueba necesita capacidad disponible")
    cantidad = max(1, libre // 3)
    k = math.ceil(libre / cantidad) + 4
    return cantidad, k


def evaluar(sagas, total, activas_final, libre, cantidad, k, historial):
    """Comprobaciones puras (testeables sin base de datos). `historial`: {saga_id: estado}."""
    ok_ = [s for s in sagas if s["estado"] == "COMPLETADA"]
    mal = [s for s in sagas if s["estado"] == "COMPENSADA"]
    esperadas = min(k, libre // cantidad)
    return [
        (f"las {k} Sagas llegaron a estado terminal ({len(sagas)} halladas)",
         len(sagas) == k and len(ok_) + len(mal) == k),
        (f"invariante: reservas activas ({activas_final}) <= capacidad total ({total})", activas_final <= total),
        (f"lo asignado por la prueba ({len(ok_) * cantidad}) <= capacidad libre inicial ({libre})",
         len(ok_) * cantidad <= libre),
        (f"Sagas COMPLETADAS == esperadas ({len(ok_)} == {esperadas})", len(ok_) == esperadas),
        (f"las {len(mal)} excedentes terminaron COMPENSADA por 'recurso insuficiente'",
         all("recurso insuficiente" in (s.get("error") or "") for s in mal)),
        ("historial consistente: completadas ACTIVA, compensadas sin ACTIVA",
         all(historial.get(s["saga_id"]) == "ACTIVA" for s in ok_)
         and all(historial.get(s["saga_id"]) != "ACTIVA" for s in mal)),
    ]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--nodo", type=int, default=1, help="nodo origen del recurso (por defecto 1)")
    ap.add_argument("--recurso", default="memoria_mb", help="cpu_cores | memoria_mb | ancho_banda_mbps")
    ap.add_argument("--prefijo", default=None, help="prefijo de message_id (por defecto p11-<epoch>)")
    ap.add_argument("--timeout", type=int, default=120, help="segundos maximos esperando las Sagas")
    ap.add_argument("--limpiar", action="store_true", help="liberar las reservas de esta prueba al terminar")
    a = ap.parse_args()

    d = c.get_bd()
    inv = d.inventario.find_one({"_id": "inventario_global"})
    total = inv["estado_recursos"][f"nodo_{a.nodo}"][a.recurso]
    libre = total - c.reservas_activas(d, a.nodo, a.recurso)
    try:
        cantidad, k = plan_sobreasignacion(libre)
    except ValueError as e:
        print("ABORTADA:", e, f"(total={total}, libre={libre})")
        return 2
    prefijo = a.prefijo or f"p11-{int(time.time())}"
    ids = [f"{prefijo}-{i}" for i in range(k)]
    print(f"nodo_{a.nodo}.{a.recurso}: total={total} libre={libre} -> {k} solicitudes x {cantidad} "
          f"(demanda {k * cantidad} > libre {libre}); prefijo={prefijo}")

    reloj = c.Reloj(int(time.time()))

    def enviar(sid):
        cuerpo = {"node_id": a.nodo, "lamport": reloj.tick(), "recurso": a.recurso,
                  "cantidad": cantidad, "message_id": sid, "lote": prefijo}
        return c.enviar_asignacion(cuerpo)

    with ThreadPoolExecutor(max_workers=k) as ex:
        respuestas = list(ex.map(enviar, ids))
    rechazadas = [(sid, r[0], r[1]) for sid, r in zip(ids, respuestas) if r[0] != 202]
    print(f"aceptadas (202): {k - len(rechazadas)}/{k}")
    if rechazadas:
        print("No aceptadas:", rechazadas[:3])

    sagas = c.esperar_sagas_mongo(d, ids, timeout=a.timeout)
    activas_final = c.reservas_activas(d, a.nodo, a.recurso)
    inv = d.inventario.find_one({"_id": "inventario_global"})
    historial = {h["saga_id"]: h["estado"] for h in inv.get("historial_asignaciones", [])}

    checks = [(f"las {k} solicitudes fueron aceptadas con 202", not rechazadas)]
    checks += evaluar(sagas, total, activas_final, libre, cantidad, k, historial)
    ok = c.imprimir_checks(checks)

    if a.limpiar:
        print("reservas liberadas:", c.liberar_reservas_de_prueba(d, prefijo))
    else:
        print(f"(las reservas de esta prueba siguen ocupando capacidad; use --limpiar o libere '{prefijo}-*')")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
