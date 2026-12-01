# Pruebas adicionales de la matriz: P11, P12 y P13

Complementan las pruebas P01–P10 del informe. Cubren tres huecos: **sobreasignación bajo concurrencia** (el riesgo central del sistema), **persistencia de mensajes ante la caída del broker** y **latencia de extremo a extremo**. Los scripts están en `scripts/pruebas/` y su lógica se verifica sin infraestructura con `tests/test_pruebas_helpers.py`.

> **Estado:** los scripts y su lógica están verificados con servidores falsos; **los resultados reales de las tablas de abajo están por completar** al ejecutarlos sobre las tres VM. No copiar valores al informe sin haberlos medido.

## Preparación (en un nodo, desde la raíz del repo)

```bash
source .venv/bin/activate          # entorno con requests, pymongo y pika
set -a; source .env.t2; set +a     # MONGO_URI, BROKER_*, COORD_URLS
docker compose ps                  # coordinador, bully y agente deben estar "running"
```

Cada ejecución consume algo de capacidad real del inventario; use `--limpiar` para liberar las reservas de la prueba (solo toca `saga_id` con el prefijo de la prueba).

---

## P11 — Concurrencia: el inventario nunca se sobreasigna

| | |
|---|---|
| **Objetivo** | Demostrar que con solicitudes simultáneas cuya suma excede la capacidad libre, la suma de reservas activas nunca supera la capacidad total. |
| **Comando** | `python scripts/pruebas/p11_sobreasignacion.py --nodo 1 --recurso memoria_mb --limpiar` |
| **Qué hace** | Lee capacidad total y libre; lanza `K` solicitudes simultáneas de `cantidad` unidades con `K·cantidad > libre`; espera a que todas las Sagas terminen y verifica en MongoDB. |
| **Criterio de aceptación** | (a) Reservas activas ≤ capacidad total. (b) Completadas = `min(K, libre // cantidad)`. (c) Las excedentes terminan `COMPENSADA` con error `recurso insuficiente`. (d) Historial: completadas `ACTIVA`, compensadas sin `ACTIVA`. |
| **Por qué es determinista** | El worker procesa los eventos de uno en uno (ordenados por `(lamport, node_id)`), por lo que la verificación de capacidad de `reservar` no compite con otra Saga. |
| **Evidencia a capturar** | La salida completa del script (líneas `[OK]`/`[FALLA]`) y, opcional, `db.reservas.find({lote...})`. |

Fila para la matriz del informe:

| ID | Tipo | Procedimiento | Resultado esperado | Resultado obtenido |
|---|---|---|---|---|
| P11 | Concurrencia | K solicitudes simultáneas con demanda > capacidad libre (`p11_sobreasignacion.py`) | Sin sobreasignación; excedentes `COMPENSADA` | *(completar tras ejecutar)* |

---

## P12 — Caos (broker): los mensajes encolados sobreviven al reinicio de RabbitMQ

| | |
|---|---|
| **Objetivo** | Verificar que los mensajes ya aceptados por el broker no se pierden si RabbitMQ se reinicia, y que se procesan una sola vez al reanudar el consumidor. |
| **Idea** | Sin consumidor activo, los mensajes quedan en la cola `allocations`; se reinicia el broker; luego se reanuda el consumidor. |

Pasos (el consumidor, el worker, vive dentro del contenedor `coordinador`; al detenerlo también se detiene la API del nodo):

| # | Dónde | Comando |
|---|---|---|
| 1 | Nodo **líder** | `docker compose stop coordinador` |
| 2 | Cualquier nodo | `python scripts/pruebas/p12_persistencia_cola.py publicar --n 5` → anotar el `PREFIJO` |
| 3 | Cualquier nodo | `python scripts/pruebas/p12_persistencia_cola.py cola --esperado 5` |
| 4 | Nodo del **broker** (sdm-node3) | `docker compose --profile broker restart rabbitmq` |
| 5 | Cualquier nodo | `python scripts/pruebas/p12_persistencia_cola.py cola --esperado 5` (tolera unos segundos de arranque) |
| 6 | Nodo líder | `docker compose start coordinador` |
| 7 | Cualquier nodo | `python scripts/pruebas/p12_persistencia_cola.py sagas --prefijo <PREFIJO> --n 5 --limpiar` |

**Criterio de aceptación:** tras el reinicio la cola sigue con 5 mensajes (pasos 3 y 5); al final hay 5 Sagas `COMPLETADA`, cada `message_id` aparece una sola vez en `mensajes_procesados` y la cola queda en 0.

Si el líder cambió entre los pasos 1 y 6, no importa: el que tenga el lease consumirá la cola.

| ID | Tipo | Procedimiento | Resultado esperado | Resultado obtenido |
|---|---|---|---|---|
| P12 | Caos (broker) | 5 eventos encolados sin consumidor → reinicio de RabbitMQ → reanudar consumidor | 5 mensajes persisten; 5 Sagas `COMPLETADA` sin duplicados | *(completar tras ejecutar)* |

---

## P13 — Latencia de extremo a extremo

| | |
|---|---|
| **Objetivo** | Medir cuánto tarda una asignación desde el `POST` hasta `COMPLETADA`, no solo hasta el `202`. |
| **Comando** | `python scripts/pruebas/p13_latencia.py --n 30 --nodo 1 --salida p13_resultados.json --limpiar` |
| **Qué mide** | (1) Tiempo de aceptación (`POST /v1/assignments` → `202`). (2) Tiempo total (`POST` → Saga `COMPLETADA`, consultando `GET /v1/sagas/{id}` cada 0,2 s). Reporta media, p50, p95 y máximo. |
| **Cómo interpretar** | El tiempo total incluye la ventana de reordenamiento `VENTANA_S` (3 s por defecto) **por diseño**: no es un defecto, es el coste del orden causal por Lamport. Debe mencionarse así en el informe. |
| **Evidencia** | Salida del script y el archivo `p13_resultados.json`. |

| Métrica (n = 30) | p50 | p95 | Máx |
|---|---|---|---|
| Aceptación (`202`) | *(completar)* | *(completar)* | *(completar)* |
| Extremo a extremo (hasta `COMPLETADA`) | *(completar)* | *(completar)* | *(completar)* |

---

## Mejora de P09 (partición): medir tiempos

P09 hoy no da tiempos. Con el mismo script de `iptables` del informe (4.4) se pueden medir sin cambiar nada:

```bash
# En el nodo aislado (sdm-node3), registrar marcas de tiempo
date +%s.%N                                   # T0: antes de aplicar las reglas
# ... aplicar T1P4_IN / T1P4_OUT ...
watch -n1 'curl -s -m2 http://127.0.0.1:8000/v1/health'   # anotar cuándo lider pasa a false  -> T1
# ... restaurar (flush de cadenas) ...
date +%s.%N                                   # T2
python scripts/pruebas/p11_sobreasignacion.py  # opcional: debe seguir sin sobreasignar tras converger
```

Reportar: **tiempo de detección** (T1 − T0), **tiempo de convergencia** (hasta que `rs.status()` muestre 3/3 y un solo líder tras T2) y qué respondió `POST /v1/assignments` en el nodo aislado (esperado: `409 NOT_LEADER`).
