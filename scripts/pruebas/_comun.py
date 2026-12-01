"""Utilidades compartidas por las pruebas P11-P13 (matriz de pruebas, proyecto final).

Se ejecutan desde la RAIZ del repo, con las variables de .env.t2 cargadas:
    set -a; source .env.t2; set +a
Las dependencias pesadas (pymongo, pika) se importan solo cuando se usan.
"""
import math
import os
import re
import sys
import threading
import time

import requests

ESTADOS_TERMINALES = ("COMPLETADA", "COMPENSADA")
_lider = None  # ultimo nodo que acepto una asignacion (se prueba primero)


# ---------------------------------------------------------------- estadistica
def percentil(valores, p):
    """Percentil por rango mas cercano (nearest-rank). p en (0, 100]."""
    if not valores:
        raise ValueError("sin valores")
    s = sorted(valores)
    k = max(1, math.ceil(p / 100 * len(s)))
    return s[k - 1]


def resumen(valores):
    return {
        "n": len(valores),
        "media": sum(valores) / len(valores),
        "p50": percentil(valores, 50),
        "p95": percentil(valores, 95),
        "max": max(valores),
    }


# ---------------------------------------------------------------------- reloj
class Reloj:
    """Reloj de Lamport minimo: tick antes de enviar, observe al recibir."""

    def __init__(self, inicio=0):
        self.v = inicio
        self.lock = threading.Lock()

    def tick(self):
        with self.lock:
            self.v += 1
            return self.v

    def observe(self, recibido):
        with self.lock:
            self.v = max(self.v, int(recibido)) + 1
            return self.v


# ----------------------------------------------------------------------- HTTP
def urls():
    crudo = os.environ.get("COORD_URLS", "")
    lista = [u.strip().rstrip("/") for u in crudo.split(",") if u.strip()]
    if not lista:
        raise SystemExit("Falta COORD_URLS. Cargue el entorno: set -a; source .env.t2; set +a")
    return lista


def enviar_asignacion(cuerpo, timeout=(2, 5)):
    """POST /v1/assignments con failover entre nodos (409 o error de red -> siguiente).

    Devuelve (status, json|texto, url, ms). Si ningun nodo responde: (None, error, url, None).
    """
    global _lider
    candidatos = urls()
    if _lider in candidatos:
        candidatos.remove(_lider)
        candidatos.insert(0, _lider)
    ultimo = (None, "sin respuesta", None, None)
    for u in candidatos:
        t0 = time.perf_counter()
        try:
            r = requests.post(u + "/v1/assignments", json=cuerpo, timeout=timeout)
        except requests.RequestException as e:
            ultimo = (None, str(e), u, None)
            continue
        ms = (time.perf_counter() - t0) * 1000
        try:
            datos = r.json()
        except ValueError:
            datos = r.text
        if r.status_code == 409:
            ultimo = (409, datos, u, ms)
            continue
        if r.status_code == 202:
            _lider = u
        return r.status_code, datos, u, ms
    return ultimo


def consultar_saga(saga_id, timeout=(2, 5)):
    """GET /v1/sagas/{id}. Devuelve el dict de la Saga, o None si aun no existe (404)."""
    for u in urls():
        try:
            r = requests.get(f"{u}/v1/sagas/{saga_id}", timeout=timeout)
        except requests.RequestException:
            continue
        if r.status_code == 200:
            return r.json()
        if r.status_code == 404:
            return None
    return None


# -------------------------------------------------------------------- MongoDB
def get_bd():
    sys.path.insert(0, os.getcwd())
    from common.db import bd  # noqa: WPS433 (import tardio a proposito)

    return bd()


def reservas_activas(d, nodo, recurso):
    return sum(
        r["cantidad"]
        for r in d.reservas.find(
            {"nodo": nodo, "recurso": recurso, "estado": {"$in": ["RESERVADA", "CONFIRMADA"]}}
        )
    )


def liberar_reservas_de_prueba(d, prefijo):
    """Limpieza opcional: marca LIBERADA las reservas de esta prueba (solo saga_id con ese prefijo)."""
    r = d.reservas.update_many(
        {"saga_id": {"$regex": "^" + re.escape(prefijo)}, "estado": {"$in": ["RESERVADA", "CONFIRMADA"]}},
        {"$set": {"estado": "LIBERADA"}},
    )
    return r.modified_count


def esperar_sagas_mongo(d, ids, timeout=120, intervalo=1.0):
    """Espera a que todas las Sagas `ids` esten en estado terminal. Devuelve lista de sagas halladas."""
    limite = time.time() + timeout
    while True:
        sagas = list(d.sagas.find({"saga_id": {"$in": ids}}, {"_id": 0}))
        if len(sagas) == len(ids) and all(s["estado"] in ESTADOS_TERMINALES for s in sagas):
            return sagas
        if time.time() > limite:
            return sagas
        time.sleep(intervalo)


# ------------------------------------------------------------------- reportes
def imprimir_checks(checks):
    """checks: lista de (descripcion, bool). Devuelve True si todos pasan."""
    for desc, ok in checks:
        print("[OK]    " if ok else "[FALLA] ", desc)
    todo = all(ok for _, ok in checks)
    print("RESULTADO:", "APROBADA" if todo else "FALLIDA")
    return todo
