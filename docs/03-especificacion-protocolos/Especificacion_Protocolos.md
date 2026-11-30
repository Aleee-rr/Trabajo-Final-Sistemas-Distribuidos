# Especificación de protocolos

**Proyecto final — Sistema de Gestión Distribuida de Recursos de Borde** · Sistemas Distribuidos Modernos · Universidad Distrital Francisco José de Caldas
**Entregable 3:** contratos de la API y formato de eventos en JSON con esquema · Versión 1.0 · noviembre de 2026

Este documento describe **cómo se comunican los componentes** y qué garantiza cada canal. Los esquemas formales (JSON Schema / OpenAPI) viven en `contratos/` y se verifican automáticamente con `tests/test_contratos.py`; este texto los explica y no los sustituye.

| Artefacto | Archivo |
|---|---|
| API REST (OpenAPI 3.1, fuente de verdad) | `contratos/openapi.yaml` (copia generada: `contratos/openapi.json`) |
| Eventos del broker (JSON Schema 2020-12) | `contratos/eventos.schema.json` |
| Mensajes Bully sobre TCP (JSON Schema 2020-12) | `contratos/bully-tcp.schema.json` |
| Ejemplos válidos | `contratos/ejemplos/` |
| Verificación automática | `tests/test_contratos.py` |

---

## 1. Mapa de protocolos

| # | Canal | Entre quién | Transporte | Estilo | Contrato |
|---|---|---|---|---|---|
| P1 | API del coordinador | Agente → Coordinador (líder) | HTTP/JSON, puerto 8000 | Síncrono, petición-respuesta | `openapi.yaml` |
| P2 | Bus de eventos | Agente y Coordinador → Broker → Coordinador | AMQP 0-9-1 (RabbitMQ, 5672) | Asíncrono, colas durables | `eventos.schema.json` |
| P3 | Coordinación Bully | Nodo ↔ Nodo | TCP, puerto 5050, JSON por líneas | Síncrono, una petición por conexión | `bully-tcp.schema.json` |
| P4 | Inventario replicado | Coordinador / Bully → MongoDB `rs-inventario` | MongoDB wire protocol, 27017 | Transaccional, `w=majority` | §8 |

```mermaid
flowchart LR
    A[Agente de borde] -- "P1 POST /v1/metrics<br>POST /v1/assignments" --> C[Coordinador líder]
    A -- "P2 metrics" --> B[(RabbitMQ)]
    C -- "P2 allocations / failover" --> B
    B -- "P2 consume (solo líder)" --> C
    C -- "P4 transacciones w=majority" --> M[(MongoDB réplica)]
    N1[Bully nodo i] <-- "P3 TCP 5050" --> N2[Bully nodo j]
    N1 -- "P4 lease / fencing" --> M
```

El **líder** es único: es el nodo que posee el *lease* vigente en `recursos_borde.coordinacion` (ver §6). Los tres nodos exponen la misma API, pero solo el líder atiende métricas y asignaciones, y solo el líder consume las colas.

---

## 2. Convenciones comunes

- **Codificación:** JSON UTF-8. Nombres de campo en `snake_case`; los valores enumerados en mayúsculas (`COMPLETADA`) salvo los identificadores de recurso (`memoria_mb`).
- **Recursos:** `cpu_cores`, `memoria_mb`, `ancho_banda_mbps`.
- **Tiempo:** instantes en eventos como ISO 8601 UTC (`ts`); instantes en documentos de la API/BD como *epoch* UNIX en segundos (`t`, `ts_entrega`). **El orden causal lo define el reloj de Lamport, nunca `ts`.**
- **Identificadores de nodo:** enteros 1, 2 y 3. `node_id` siempre identifica al nodo que *origina* el mensaje, salvo que se indique lo contrario.
- **Errores HTTP:** sobre de FastAPI `{"detail": ...}`; el detalle es un objeto con `error` y `mensaje` para los errores propios del sistema (`NOT_LEADER`, `BROKER_UNAVAILABLE`) y una cadena para el resto.

### 2.1 Reglas del reloj lógico de Lamport

Todos los mensajes de los tres canales llevan `lamport`. Cada proceso mantiene un contador `L` (hilo-seguro, `common/lamport.py`):

| Situación | Regla |
|---|---|
| Evento local que se envía (el agente arma una petición o un evento) | `L ← L + 1` (`tick`) y se envía ese valor |
| Se recibe un mensaje con valor `m` | `L ← max(L, m) + 1` (`observe`) |
| El coordinador responde `200`/`202` | La respuesta lleva su `L` actual; el agente hace `observe` de ese valor |

Con esto, si el evento *a* causó el evento *b*, entonces `lamport(a) < lamport(b)`. Para eventos concurrentes el orden se desempata de forma determinista por `(lamport, node_id)`.

---

## 3. P1 — API REST del coordinador

Base: `http://<ip-tailscale>:8000`. Cliente de referencia: `agente/agente.py`.

| Método y ruta | ¿Solo líder? | Éxito | Errores |
|---|---|---|---|
| `GET /v1/health` | No | `200` | — |
| `POST /v1/metrics` | **Sí** | `200` | `409 NOT_LEADER`, `422` |
| `POST /v1/assignments` | **Sí** | `202` | `400`, `409 NOT_LEADER`, `422`, `503 BROKER_UNAVAILABLE` |
| `GET /v1/sagas/{saga_id}` | No | `200` | `404` |

### 3.1 `GET /v1/health`
```json
{"ok": true, "node_id": 3, "lider": true, "lamport": 412}
```
`lider` es `true` si el nodo tiene un lease vigente. Sirve de sonda para contenedores y para las pruebas de caos.

### 3.2 `POST /v1/metrics`
Petición (`Metricas`):
```json
{"node_id": 1, "lamport": 57, "cpu_pct": 12.5, "mem_mb": 734.2}
```
Restricciones: `lamport ≥ 0`, `0 ≤ cpu_pct ≤ 100`, `mem_mb ≥ 0`. Respuesta `200`:
```json
{"ack": true, "node_id": 1, "lamport": 58, "assignment": null}
```
`assignment` es `null` o la **notificación de una asignación confirmada** destinada a ese nodo. Se entrega una sola vez (se marca `entregada` al devolverla): las asignaciones viajan *piggyback* sobre el reporte periódico de métricas.

### 3.3 `POST /v1/assignments`
Petición (`Solicitud`): obligatorios `node_id` y `lamport`; opcionales `recurso` (por defecto `memoria_mb`), `cantidad` (entero > 0, por defecto 128), `lote`, `message_id` y `falla_en_paso`.

```json
{"node_id": 2, "lamport": 121, "recurso": "cpu_cores", "cantidad": 1, "message_id": "req-2-0001"}
```
Respuesta `202`:
```json
{"accepted": true, "request_id": "req-2-0001", "lamport": 122}
```

Semántica importante:

1. **`202` significa «el broker aceptó el mensaje», no «la asignación se hizo».** El resultado se consulta con `GET /v1/sagas/{request_id}`.
2. **Idempotencia.** `message_id` es la clave de idempotencia (si se omite se genera un UUID v4). Reenviar la misma solicitud con el mismo `message_id` es seguro: el consumidor descarta el duplicado y la Saga corre una sola vez.
3. **Fallo del broker.** Si RabbitMQ no confirma tras los reintentos, la API responde `503 BROKER_UNAVAILABLE` y la solicitud **no** queda aceptada; el cliente puede reintentar con el mismo `message_id`.
4. **Inyección de fallos.** `falla_en_paso ∈ {1,2,3}` fuerza un fallo simulado en ese paso de la Saga (pruebas de caos); cualquier otro valor da `400`.
5. **Orden de validación.** FastAPI valida el cuerpo antes de ejecutar el manejador, de modo que un cuerpo inválido produce `422` aunque el nodo no sea líder; un cuerpo válido enviado a un nodo no líder produce `409`.

### 3.4 `GET /v1/sagas/{saga_id}`
`saga_id` es el `request_id` devuelto por el `202`. Devuelve la Saga con su bitácora de pasos (esquema `Saga` en el OpenAPI). La Saga **se crea cuando el consumidor procesa el evento**, no al aceptar la solicitud; como el consumidor agrupa eventos en una ventana de `VENTANA_S` (3 s por defecto), una consulta inmediata puede dar `404`. Un cliente correcto sondea con reintentos durante unos segundos.

### 3.5 Comportamiento del cliente (agente)

| Aspecto | Valor |
|---|---|
| Lista de servidores | `COORD_URLS` (los tres nodos) |
| Ante `409` | Probar el siguiente nodo de la lista |
| Ante error de red/timeout | Probar el siguiente nodo |
| Timeouts | conexión 2 s, lectura 3 s |
| Reintentos | hasta 8 rondas completas; espera exponencial `min(2^n, 16)` s entre rondas |
| Reloj | `tick` antes de enviar; `observe` del `lamport` de la respuesta |

### 3.6 Catálogo de errores

| HTTP | Cuerpo | Cuándo | Acción del cliente |
|---|---|---|---|
| `400` | `{"detail": "falla_en_paso debe ser 1, 2 o 3"}` | `falla_en_paso` fuera de {1,2,3} | Corregir la petición |
| `404` | `{"detail": "Saga no encontrada"}` | Saga inexistente o aún no procesada | Reintentar un momento; si persiste, el `saga_id` es inválido |
| `409` | `{"detail": {"error": "NOT_LEADER", "node_id": n, "mensaje": "..."}}` | El nodo no tiene lease vigente | Probar otro nodo |
| `422` | `{"detail": [{"loc": [...], "msg": "...", "type": "..."}]}` | Cuerpo no cumple el esquema | Corregir la petición |
| `503` | `{"detail": {"error": "BROKER_UNAVAILABLE", "mensaje": "..."}}` | RabbitMQ no disponible | Reintentar con el mismo `message_id` |

---

## 4. P2 — Eventos sobre el broker (RabbitMQ)

### 4.1 Topología

| Cola | Productor | Consumidor | Evento (`type`) |
|---|---|---|---|
| `allocations` | Coordinador líder (desde `POST /v1/assignments`) | Worker del líder → ejecuta la Saga | `allocation_request` |
| `metrics` | Agente de borde (tras un `POST /v1/metrics` exitoso) | Worker del líder → registra en `eventos_log` | `metrics` |
| `failover` | Watchdog del líder | Worker del líder → registra en `eventos_log` | `node_down` |

Usan el *exchange* por defecto (enrutamiento directo por nombre de cola). Las tres colas son **durables** y se declaran al conectar (`queue_declare(durable=True)`), de modo que cualquier proceso puede iniciar primero.

Propiedades AMQP de cada publicación: `delivery_mode=2` (persistente), `content_type=application/json`, `message_id` = campo `message_id` del cuerpo, `mandatory=True` y **confirmaciones del publicador** activadas (`confirm_delivery`).

### 4.2 Sobre (envelope) común

```json
{
  "message_id": "req-2-0001",
  "type": "allocation_request",
  "node_id": 2,
  "lamport": 121,
  "ts": "2026-11-25T14:03:11.123456+00:00",
  "payload": { "recurso": "cpu_cores", "cantidad": 1 }
}
```

| Campo | Tipo | Descripción |
|---|---|---|
| `message_id` | string | UUID v4 o clave de idempotencia del cliente. **Clave de deduplicación.** |
| `type` | enum | `allocation_request` \| `metrics` \| `node_down`. Discrimina `payload`. |
| `node_id` | int ≥ 1 | Nodo productor (en `node_down`: el líder que detectó la caída). |
| `lamport` | int ≥ 0 | Reloj lógico del productor al emitir. |
| `ts` | string (date-time) | Creación, ISO 8601 UTC. Solo informativo. |
| `payload` | object | Contenido según `type` (`additionalProperties: false`). |

### 4.3 Cargas útiles

| `type` | `payload` | Notas |
|---|---|---|
| `allocation_request` | `recurso` (string), `cantidad` (int > 0), `falla_en_paso` (1\|2\|3, opcional), `lote` (string, opcional) | `node_id` del sobre = nodo origen del recurso |
| `metrics` | `cpu_pct` (0–100), `mem_mb` (≥ 0) | |
| `node_down` | `node_id` (nodo caído), `ultima_metrica` (epoch s) | Se emite si pasan > 15 s sin métricas; el watchdog revisa cada 5 s y emite **una vez** por caída hasta que el nodo vuelve a reportar |

### 4.4 Garantías de entrega

| Propiedad | Cómo se logra |
|---|---|
| **Al menos una vez** | Cola durable + mensajes persistentes + *publisher confirms* en el productor; `ack` manual en el consumidor **después** de procesar; `nack` con reencolado ante error |
| **Efecto exactamente una vez** | El consumidor registra cada `message_id` en `mensajes_procesados` (índice único): un duplicado ya en estado `OK` se descarta y se confirma sin reejecutar (`MENSAJE_DUPLICADO`). Si el estado previo era `EN_PROCESO` (caída a medias), se reprocesa; la Saga es idempotente por `saga_id` |
| **Solo el líder consume** | El worker se suscribe a las tres colas únicamente mientras el nodo tiene lease vigente; al perderlo cancela las suscripciones y devuelve (`nack`, `requeue=true`) lo no procesado. Los mensajes permanecen en la cola para el siguiente líder |
| **Mensaje inválido** | JSON ilegible → `nack` con `requeue=false` (se descarta) |
| **Orden** | El consumidor acumula los eventos que llegan y, tras `VENTANA_S` s de calma (o al llegar a 200), los procesa ordenados por `(lamport, node_id)`. **El orden es por ventana, no un orden total global**: dos eventos que caen en ventanas distintas se procesan en orden de llegada |
| **Disponibilidad del broker** | Con RabbitMQ caído, `POST /v1/assignments` responde `503`; al volver, los productores se reconectan con espera exponencial (1 s → 30 s) |

---

## 5. Saga de asignación

La Saga se ejecuta en el worker del líder, dentro de la propia consumición del evento `allocation_request`. Su identificador es el `message_id` del evento (= `request_id` de la API).

```mermaid
sequenceDiagram
    autonumber
    participant A as Agente
    participant C as Coordinador (líder)
    participant Q as RabbitMQ (allocations)
    participant W as Worker (líder)
    participant M as MongoDB

    A->>C: POST /v1/assignments (lamport=L)
    C->>Q: publica allocation_request (persistente, confirmado)
    C-->>A: 202 {request_id, lamport}
    Q->>W: entrega (ventana VENTANA_S, orden lamport,node_id)
    W->>M: ¿message_id ya procesado? (descarta duplicados)
    W->>M: Paso 1 RESERVAR → reservas[saga_id]=RESERVADA
    W->>M: Paso 2 REPLICAR → transacción w=majority con fencing por token del lease
    W->>M: Paso 3 CONFIRMAR → reserva=CONFIRMADA + notificación pendiente
    W->>Q: ack
    A->>C: POST /v1/metrics (periódico)
    C-->>A: 200 {assignment: {...}}  (entrega de la notificación)
```

### 5.1 Pasos, estados y compensación

| Paso | Acción | Compensación si un paso posterior falla |
|---|---|---|
| `1_RESERVAR` | Verifica capacidad (`total − reservas activas ≥ cantidad`) y crea la reserva `RESERVADA` | Reserva → `LIBERADA` |
| `2_REPLICAR` | Transacción `w=majority`: valida que el token del lease siga vigente (*fencing*) y añade la asignación `ACTIVA` al historial; incrementa el vector `n<nodo>` | Asignación → `ANULADA` (y se incrementa de nuevo el vector) |
| `3_CONFIRMAR` | Reserva → `CONFIRMADA`; crea la notificación `entregada=false` | — (último paso) |

- Estados de la Saga: `EN_CURSO` → `COMPLETADA` \| `COMPENSADA`.
- Cada transición queda en `pasos[]` con `paso`, `estado` (`INICIADO`, `OK`, `COMPENSADO`) y `t`. Las compensaciones se ejecutan **en orden inverso** (2 y luego 1).
- Un recurso desconocido, capacidad insuficiente, pérdida del lease (*fencing*) o `falla_en_paso` terminan en `COMPENSADA` con el motivo en `error`.
- Si el nodo no tiene lease al iniciar, la Saga no se ejecuta y el mensaje vuelve a la cola.

---

## 6. P3 — Protocolo Bully y lease (TCP 5050)

**Transporte.** Una conexión TCP por petición: el cliente envía **una línea** JSON terminada en `\n`, el servidor responde **una línea** JSON y cierra. Timeout de RPC: 3 s. Todo mensaje incluye `type`, `from`, `epoch` y `lamport` (el esquema completo está en `bully-tcp.schema.json`).

| Petición | Campos extra | Respuestas posibles | Uso |
|---|---|---|---|
| `ELECTION` | — | `OK` \| `REJECT(not_higher)` | El candidato pregunta a los IDs mayores si siguen vivos |
| `COORDINATOR` | `token`, `epoch` | `ACCEPT` \| `REJECT(higher_id_alive \| invalid_lease \| mongo_unavailable \| unknown_peer)` | El ganador anuncia su lease |
| `HEARTBEAT` | `token`, `epoch` | igual que `COORDINATOR` | Latido del líder cada 2 s |
| `PING` | `challenge` | `PONG(challenge)` | Verificación de identidad |
| `PREEMPT` | — | `YIELD` \| `REJECT(lower_id \| peer_not_verified)` | Un ID mayor pide el liderazgo a uno menor |
| `STATUS` | — | `STATUS{state, leader, assignments, can_assign}` | Diagnóstico |
| `ASSIGN` | `resource` | `ASSIGNED{entry}` \| `NOT_LEADER{leader}` \| `REJECTED(lease_or_database_unavailable)` | Asignación del Taller 1 (con fencing) |
| *(cualquiera inválida)* | — | `ERROR{reason}` | |

**Algoritmo en una frase:** un nodo que no recibe latidos durante 7 s inicia una elección; pregunta a los IDs mayores (`ELECTION`); si ninguno responde `OK`, intenta **adquirir el lease** en MongoDB (`w=majority`); solo si lo consigue se declara `LIDER` y lo anuncia. El líder renueva el lease cada 2 s (vigencia 12 s).

**Lease y fencing (documento `coordinacion` con `_id: "bully"`):** `owner`, `token` (UUID aleatorio), `epoch` (se incrementa en cada adquisición) y `lease_until`. Toda operación que cambia el inventario valida el `token` **dentro de la misma transacción**, por lo que un líder desplazado (p. ej. en una partición) no puede confirmar escrituras aunque crea seguir siendo líder.

---

## 7. Relación entre los canales (resumen del flujo)

1. El agente reporta métricas por **P1** (`POST /v1/metrics`) y publica el evento `metrics` por **P2**.
2. Una solicitud de asignación entra por **P1** → se encola en **P2** (`allocations`) → el worker del líder ejecuta la Saga sobre **P4**.
3. El resultado vuelve al agente por **P1**: consultando la Saga o, de forma pasiva, en el campo `assignment` de la respuesta a `POST /v1/metrics`.
4. **P3** decide quién es el líder; **P4** (lease + fencing) impide que dos líderes escriban a la vez.
5. Si un nodo deja de reportar, el watchdog del líder publica `node_down` en `failover` (solo se registra; no hay reasignación automática).

---

## 8. P4 — Contrato de datos (MongoDB `recursos_borde`)

Conexión: replica set `rs-inventario` (3 miembros), `w=majority`, `readConcern=majority`.

| Colección | Clave | Contenido principal | Índice |
|---|---|---|---|
| `coordinacion` | `_id: "bully"` | `owner`, `token`, `epoch`, `lease_until`, `operation_count` | — |
| `inventario` | `_id: "inventario_global"` | `estado_recursos.nodo_<n>.{cpu_cores, memoria_mb, ancho_banda_mbps}`, `vector_version.{n1,n2,n3}`, `historial_asignaciones[]` | — |
| `metricas` | `node_id` | última `cpu_pct`, `mem_mb`, `lamport`, `ts` | — |
| `sagas` | `saga_id` | `estado`, `origen`, `recurso`, `cantidad`, `lamport`, `pasos[]`, `error` | único `saga_id` |
| `reservas` | `saga_id` | `nodo`, `recurso`, `cantidad`, `estado` ∈ {`RESERVADA`, `CONFIRMADA`, `LIBERADA`} | único `saga_id` |
| `notificaciones` | `saga_id` | `node_id`, `recurso`, `cantidad`, `entregada`, `ts_entrega` | — |
| `mensajes_procesados` | `message_id` | `estado` ∈ {`EN_PROCESO`, `OK`}, `cola`, `node_id`, `ts_inicio`, `ts_fin` | único `message_id` |
| `eventos_log` | `seq` | copia ordenada de cada evento procesado (`seq` autoincremental) | `seq` |
| `resoluciones_conflicto`, `metricas_conflictos` | — | Auditoría de conflictos concurrentes (Taller 1) | — |

Estado de una asignación en `inventario.historial_asignaciones[]`: `ACTIVA` o `ANULADA`.

---

## 9. Compatibilidad y evolución

- La API está versionada por ruta (`/v1`). Se pueden **añadir** campos opcionales a respuestas y eventos sin cambiar de versión; los consumidores deben ignorar campos desconocidos en las respuestas. Eliminar o renombrar un campo, o endurecer una restricción, exige `/v2` y un nuevo `type` o versión de esquema para los eventos.
- Los esquemas de `payload` usan `additionalProperties: false`: un productor nuevo no debe añadir campos a un `payload` existente sin actualizar el esquema y el consumidor.
- Los esquemas se validan en CI local con `python -m unittest discover -s tests -p "test_contratos.py"`. Si se edita `openapi.yaml`, regenerar `openapi.json` con `python scripts/generar_openapi_json.py`.

---

## 10. Limitaciones y observaciones (honestidad técnica)

1. **Seguridad:** los canales no están cifrados ni autenticados a nivel de aplicación (la red privada Tailscale es el único perímetro); RabbitMQ usa usuario/contraseña. Es trabajo futuro, conforme al alcance del enunciado.
2. **Orden por ventana:** el orden `(lamport, node_id)` se garantiza dentro de cada lote, no entre lotes (§4.4).
3. **`failover` solo informa:** `node_down` se registra en `eventos_log`, no reasigna recursos.
4. **`recurso` no se valida en la API:** un recurso inexistente se acepta con `202` y la Saga termina `COMPENSADA`. El contrato lo documenta; una validación con `enum` sería una mejora.
5. **Posible defecto a verificar — `assignment` en `POST /v1/metrics`:** el manejador devuelve el documento de `notificaciones` tal como lo entrega MongoDB, que incluye `_id` (tipo `ObjectId`). FastAPI no sabe serializar `ObjectId`, por lo que, cuando exista una notificación pendiente, la respuesta probablemente fallaría con `500` **después** de haber marcado la notificación como entregada (se perdería). Esto se dedujo leyendo el código y **no se pudo ejecutar** para confirmarlo. El contrato especifica el comportamiento correcto (sin `_id`); el arreglo es proyectar `{"_id": 0}` en el `find_one_and_update` de `coordinador/api.py`.
6. **Dos sistemas de lease conviven:** `app/nodo.py` (Bully) adquiere el lease y `coordinador/` solo lo consulta (`common/lease.py`); ambos deben usar el mismo `LEASE_DOC_ID` (`bully`) y el `LEASE_OWNER` debe coincidir con el ID del nodo.
