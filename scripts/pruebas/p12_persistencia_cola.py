"""P12 - Caos (broker): los mensajes encolados sobreviven al reinicio de RabbitMQ y se procesan despues.

Procedimiento completo (docs/04-matriz-pruebas/Pruebas_Adicionales_P11_P13.md). Resumen:
  1. Detener el consumidor:  docker compose stop coordinador        (en el nodo LIDER)
  2. Publicar N eventos:     python scripts/pruebas/p12_persistencia_cola.py publicar --n 5
  3. Verificar la cola:      python scripts/pruebas/p12_persistencia_cola.py cola --esperado 5
  4. Reiniciar el broker:    docker compose --profile broker restart rabbitmq   (en el nodo del broker)
  5. Verificar la cola:      python scripts/pruebas/p12_persistencia_cola.py cola --esperado 5
  6. Reanudar el consumidor: docker compose start coordinador
  7. Verificar las Sagas:    python scripts/pruebas/p12_persistencia_cola.py sagas --prefijo <p12-...> --n 5

Requiere el entorno cargado (set -a; source .env.t2; set +a) y ejecutarse desde la raiz del repo.
"""
import argparse
import os
import sys
import time

import requests

import _comun as c


def profundidad_cola(cola="allocations"):
    """Mensajes totales (listos + sin ack) segun la API de administracion de RabbitMQ (puerto 15672)."""
    url = f"http://{os.environ['BROKER_HOST']}:15672/api/queues/%2F/{cola}"
    r = requests.get(url, auth=(os.environ["BROKER_USER"], os.environ["BROKER_PASS"]), timeout=5)
    r.raise_for_status()
    return r.json().get("messages", 0)


def cmd_publicar(a):
    sys.path.insert(0, os.getcwd())
    from common.mq import Productor, nuevo_evento

    prefijo = a.prefijo or f"p12-{int(time.time())}"
    reloj = c.Reloj(int(time.time()))
    prod = Productor()
    for i in range(a.n):
        ev = nuevo_evento("allocation_request", a.nodo, reloj.tick(),
                          {"recurso": "memoria_mb", "cantidad": 1, "lote": prefijo},
                          message_id=f"{prefijo}-{i}")
        prod.publicar("allocations", ev)  # con publisher confirms
    print(f"publicados {a.n} eventos en 'allocations'. PREFIJO={prefijo}")
    return 0


def cmd_cola(a):
    limite = time.time() + a.espera
    while True:
        try:
            n = profundidad_cola()
        except requests.RequestException as e:
            n = None
            print("broker aun no responde:", e)
        if n == a.esperado:
            break
        if time.time() > limite:
            break
        time.sleep(2)
    ok = n == a.esperado
    print(f"mensajes en 'allocations': {n} (esperado {a.esperado})")
    print("RESULTADO:", "APROBADA" if ok else "FALLIDA")
    return 0 if ok else 1


def cmd_sagas(a):
    d = c.get_bd()
    ids = [f"{a.prefijo}-{i}" for i in range(a.n)]
    sagas = c.esperar_sagas_mongo(d, ids, timeout=a.timeout)
    completadas = [s for s in sagas if s["estado"] == "COMPLETADA"]
    procesados = d.mensajes_procesados.count_documents({"message_id": {"$in": ids}})
    try:
        cola = profundidad_cola()
    except requests.RequestException:
        cola = None
    checks = [
        (f"las {a.n} Sagas existen y terminaron ({len(sagas)} halladas)", len(sagas) == a.n),
        (f"las {a.n} Sagas quedaron COMPLETADA ({len(completadas)})", len(completadas) == a.n),
        (f"cada message_id fue registrado una sola vez en mensajes_procesados ({procesados}/{a.n})",
         procesados == a.n),
        (f"la cola 'allocations' quedo vacia ({cola})", cola == 0),
    ]
    ok = c.imprimir_checks(checks)
    if a.limpiar:
        print("reservas liberadas:", c.liberar_reservas_de_prueba(d, a.prefijo))
    return 0 if ok else 1


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("publicar", help="publica N allocation_request directamente en el broker")
    p.add_argument("--n", type=int, default=5)
    p.add_argument("--nodo", type=int, default=1)
    p.add_argument("--prefijo", default=None)
    p.set_defaults(f=cmd_publicar)

    q = sub.add_parser("cola", help="comprueba la profundidad de la cola 'allocations'")
    q.add_argument("--esperado", type=int, required=True)
    q.add_argument("--espera", type=int, default=30, help="segundos maximos de espera")
    q.set_defaults(f=cmd_cola)

    s = sub.add_parser("sagas", help="comprueba que las Sagas se ejecutaron tras reanudar el consumidor")
    s.add_argument("--prefijo", required=True)
    s.add_argument("--n", type=int, default=5)
    s.add_argument("--timeout", type=int, default=120)
    s.add_argument("--limpiar", action="store_true")
    s.set_defaults(f=cmd_sagas)

    a = ap.parse_args()
    return a.f(a)


if __name__ == "__main__":
    sys.exit(main())
