"""Pruebas de los contratos (entregable 3: Especificacion de protocolos).

Verifican que:
  * contratos/openapi.yaml y contratos/openapi.json sean identicos y consistentes ($ref resueltos,
    esquemas validos, ejemplos en linea conformes con su esquema);
  * los eventos del broker (contratos/eventos.schema.json) acepten los ejemplos y rechacen
    mensajes mal formados;
  * los eventos que genera el codigo real (common.mq.nuevo_evento) cumplan el esquema;
  * los mensajes Bully (contratos/bully-tcp.schema.json) cumplan el esquema.

Ejecucion: .venv/bin/python -m unittest discover -s tests -p "test_contratos.py" -v
Requiere: jsonschema y PyYAML (pip install jsonschema pyyaml).
"""
import copy
import datetime
import json
import sys
import types
import unittest
from pathlib import Path

try:
    import yaml
    from jsonschema import Draft202012Validator
except ImportError as e:  # pragma: no cover
    raise unittest.SkipTest(f"faltan dependencias de validacion: {e}")

RAIZ = Path(__file__).resolve().parents[1]
CONTRATOS = RAIZ / "contratos"


def cargar_json(ruta):
    return json.loads(Path(ruta).read_text(encoding="utf-8"))


def validador(esquema_raiz, ref):
    """Validador para `ref` (p. ej. '#/components/schemas/Solicitud') dentro de un documento mayor."""
    doc = copy.deepcopy(esquema_raiz)
    doc["$ref"] = ref
    return Draft202012Validator(doc)


def refs(nodo):
    """Genera todos los valores de '$ref' de un documento."""
    if isinstance(nodo, dict):
        for k, v in nodo.items():
            if k == "$ref":
                yield v
            else:
                yield from refs(v)
    elif isinstance(nodo, list):
        for v in nodo:
            yield from refs(v)


def resolver_puntero(doc, ref):
    assert ref.startswith("#/"), ref
    nodo = doc
    for parte in ref[2:].split("/"):
        nodo = nodo[parte.replace("~1", "/").replace("~0", "~")]
    return nodo


class TestOpenAPI(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.yaml = yaml.safe_load((CONTRATOS / "openapi.yaml").read_text(encoding="utf-8"))
        cls.json = cargar_json(CONTRATOS / "openapi.json")

    def test_json_es_copia_exacta_del_yaml(self):
        self.assertEqual(
            self.yaml, self.json,
            "openapi.json difiere de openapi.yaml; regenerar con: python scripts/generar_openapi_json.py")

    def test_rutas_esperadas(self):
        esperadas = {
            "/v1/health": {"get"},
            "/v1/metrics": {"post"},
            "/v1/assignments": {"post"},
            "/v1/sagas/{saga_id}": {"get"},
        }
        self.assertEqual({p: set(m) for p, m in self.yaml["paths"].items()}, esperadas)

    def test_todas_las_referencias_se_resuelven(self):
        for ref in refs(self.yaml):
            with self.subTest(ref=ref):
                resolver_puntero(self.yaml, ref)

    def test_esquemas_son_json_schema_validos(self):
        for nombre, esquema in self.yaml["components"]["schemas"].items():
            with self.subTest(esquema=nombre):
                Draft202012Validator.check_schema(esquema)

    def test_ejemplos_en_linea_cumplen_su_esquema(self):
        """Cada `example(s)` de peticiones y respuestas debe validar contra el esquema declarado."""
        comprobados = 0
        for ruta, metodos in self.yaml["paths"].items():
            for metodo, op in metodos.items():
                contenidos = []
                if "requestBody" in op:
                    contenidos.append((f"{metodo} {ruta} request", op["requestBody"]["content"]["application/json"]))
                for codigo, resp in op["responses"].items():
                    if "$ref" in resp:
                        resp = resolver_puntero(self.yaml, resp["$ref"])
                    if "content" in resp:
                        contenidos.append((f"{metodo} {ruta} {codigo}", resp["content"]["application/json"]))
                for etiqueta, media in contenidos:
                    ejemplos = []
                    if "example" in media:
                        ejemplos.append(("example", media["example"]))
                    for nombre, ej in media.get("examples", {}).items():
                        ejemplos.append((nombre, ej["value"]))
                    esquema = media["schema"]
                    v = validador(self.yaml, esquema["$ref"])
                    for nombre, valor in ejemplos:
                        with self.subTest(op=etiqueta, ejemplo=nombre):
                            errores = list(v.iter_errors(valor))
                            self.assertEqual(errores, [], [e.message for e in errores])
                            comprobados += 1
        self.assertGreaterEqual(comprobados, 10)

    def test_solicitud_rechaza_cuerpos_invalidos(self):
        v = validador(self.yaml, "#/components/schemas/Solicitud")
        invalidos = [
            {},                                                 # faltan node_id y lamport
            {"node_id": 1},                                     # falta lamport
            {"node_id": 1, "lamport": -1},                      # lamport negativo
            {"node_id": 1, "lamport": 1, "cantidad": 0},        # cantidad debe ser > 0
            {"node_id": "1", "lamport": 1},                     # tipo incorrecto
        ]
        for cuerpo in invalidos:
            with self.subTest(cuerpo=cuerpo):
                self.assertFalse(v.is_valid(cuerpo))

    def test_metricas_rechaza_rangos_invalidos(self):
        v = validador(self.yaml, "#/components/schemas/Metricas")
        base = {"node_id": 1, "lamport": 1, "cpu_pct": 10, "mem_mb": 100}
        self.assertTrue(v.is_valid(base))
        for campo, valor in [("cpu_pct", 100.1), ("cpu_pct", -1), ("mem_mb", -5), ("lamport", -1)]:
            with self.subTest(campo=campo, valor=valor):
                self.assertFalse(v.is_valid({**base, campo: valor}))


class TestEventos(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.esquema = cargar_json(CONTRATOS / "eventos.schema.json")
        cls.v = Draft202012Validator(cls.esquema)

    def test_esquema_valido(self):
        Draft202012Validator.check_schema(self.esquema)

    def test_ejemplos_validos(self):
        archivos = sorted((CONTRATOS / "ejemplos" / "eventos").glob("*.json"))
        self.assertGreaterEqual(len(archivos), 4)
        for f in archivos:
            with self.subTest(archivo=f.name):
                ev = cargar_json(f)
                errores = list(self.v.iter_errors(ev))
                self.assertEqual(errores, [], [e.message for e in errores])
                datetime.datetime.fromisoformat(ev["ts"])  # ts debe ser ISO 8601 con zona

    def _base(self):
        return cargar_json(CONTRATOS / "ejemplos" / "eventos" / "allocation_request.json")

    def test_rechaza_eventos_mal_formados(self):
        casos = {}
        for campo in ("message_id", "type", "node_id", "lamport", "ts", "payload"):
            ev = self._base()
            del ev[campo]
            casos[f"sin {campo}"] = ev

        ev = self._base(); ev["type"] = "desconocido"; casos["type desconocido"] = ev
        ev = self._base(); ev["lamport"] = -1; casos["lamport negativo"] = ev
        ev = self._base(); ev["payload"]["cantidad"] = 0; casos["cantidad 0"] = ev
        ev = self._base(); ev["payload"]["falla_en_paso"] = 4; casos["falla_en_paso 4"] = ev
        ev = self._base(); ev["payload"]["extra"] = 1; casos["campo extra en payload"] = ev
        ev = self._base(); del ev["payload"]["recurso"]; casos["sin recurso"] = ev
        # el payload de un tipo no debe aceptarse bajo otro tipo
        ev = self._base(); ev["type"] = "metrics"; casos["payload de otro tipo"] = ev
        ev = cargar_json(CONTRATOS / "ejemplos" / "eventos" / "node_down.json")
        del ev["payload"]["ultima_metrica"]; casos["node_down sin ultima_metrica"] = ev
        ev = cargar_json(CONTRATOS / "ejemplos" / "eventos" / "metrics.json")
        ev["payload"]["cpu_pct"] = 101; casos["cpu_pct > 100"] = ev

        for nombre, ev in casos.items():
            with self.subTest(caso=nombre):
                self.assertFalse(self.v.is_valid(ev), f"deberia rechazarse: {nombre}")

    def test_eventos_generados_por_el_codigo_cumplen_el_esquema(self):
        """Usa common.mq.nuevo_evento (el productor real) con los payloads reales de api.py, agente.py y worker.py."""
        try:
            import pika  # noqa: F401
        except ImportError:  # solo para poder importar common.mq sin RabbitMQ instalado
            pika = types.ModuleType("pika")
            pika.PlainCredentials = pika.BlockingConnection = pika.ConnectionParameters = pika.BasicProperties = object
            excepciones = types.ModuleType("pika.exceptions")
            excepciones.AMQPError = type("AMQPError", (Exception,), {})
            pika.exceptions = excepciones
            sys.modules["pika"] = pika
            sys.modules["pika.exceptions"] = excepciones
        sys.path.insert(0, str(RAIZ))
        try:
            from common.mq import nuevo_evento
        finally:
            sys.path.remove(str(RAIZ))

        generados = [
            # coordinador/api.py: crear_asignacion
            nuevo_evento("allocation_request", 2, 10, {"recurso": "memoria_mb", "cantidad": 128}),
            nuevo_evento("allocation_request", 2, 11, {"recurso": "cpu_cores", "cantidad": 1,
                                                        "falla_en_paso": 2, "lote": "L1"}, message_id="req-1"),
            # agente/agente.py: enviar_metricas
            nuevo_evento("metrics", 1, 5, {"cpu_pct": 3.4, "mem_mb": 512.0}),
            # coordinador/worker.py: vigilar_nodos
            nuevo_evento("node_down", 3, 99, {"node_id": 1, "ultima_metrica": 1764080405.87}),
        ]
        for ev in generados:
            with self.subTest(type=ev["type"]):
                errores = list(self.v.iter_errors(ev))
                self.assertEqual(errores, [], [e.message for e in errores])


class TestBullyTCP(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.esquema = cargar_json(CONTRATOS / "bully-tcp.schema.json")
        cls.peticion = validador(cls.esquema, "#/$defs/Peticion")
        cls.respuesta = validador(cls.esquema, "#/$defs/Respuesta")

    def test_esquema_valido(self):
        Draft202012Validator.check_schema(self.esquema)

    def test_ejemplos(self):
        d = CONTRATOS / "ejemplos" / "bully"
        self.assertTrue(self.peticion.is_valid(cargar_json(d / "heartbeat.json")))
        self.assertTrue(self.peticion.is_valid(cargar_json(d / "assign_peticion.json")))
        self.assertTrue(self.respuesta.is_valid(cargar_json(d / "status_respuesta.json")))
        self.assertTrue(self.respuesta.is_valid(cargar_json(d / "not_leader.json")))

    def test_mensajes_del_codigo(self):
        base = {"from": 2, "epoch": 4, "lamport": 7}
        peticiones = [
            {"type": "ELECTION", **base},
            {"type": "COORDINATOR", "token": "abc", **base},
            {"type": "PING", "challenge": "xyz", **base},
            {"type": "PREEMPT", **base},
            {"type": "STATUS", **base},
        ]
        respuestas = [
            {"type": "OK", **base},
            {"type": "ACCEPT", **base},
            {"type": "YIELD", **base},
            {"type": "PONG", "challenge": "xyz", **base},
            {"type": "REJECT", "reason": "higher_id_alive", **base},
            {"type": "REJECTED", "reason": "lease_or_database_unavailable", **base},
            {"type": "ASSIGNED", **base, "entry": {
                "op_id": "a", "resource": "cpu_cores", "node": 2, "epoch": 4, "lamport": 8,
                "created_at": "2026-11-11 15:00:00+00:00"}},
            {"type": "ERROR", "reason": "tipo desconocido", **base},
            {"type": "ERROR", "reason": "Expecting value"},  # JSON ilegible: sin from/epoch/lamport
        ]
        for m in peticiones:
            with self.subTest(peticion=m["type"]):
                self.assertTrue(self.peticion.is_valid(m))
        for m in respuestas:
            with self.subTest(respuesta=m["type"]):
                self.assertTrue(self.respuesta.is_valid(m))

    def test_rechaza_mensajes_invalidos(self):
        base = {"from": 2, "epoch": 4, "lamport": 7}
        self.assertFalse(self.peticion.is_valid({"type": "COORDINATOR", **base}))          # falta token
        self.assertFalse(self.peticion.is_valid({"type": "PING", **base}))                 # falta challenge
        self.assertFalse(self.peticion.is_valid({"type": "ASSIGN", **base}))               # falta resource
        self.assertFalse(self.peticion.is_valid({"type": "MAGIA", **base}))                # tipo desconocido
        self.assertFalse(self.respuesta.is_valid({"type": "REJECT", "reason": "xx", **base}))
        self.assertFalse(self.respuesta.is_valid({"type": "OK", "from": 2}))               # faltan epoch y lamport


if __name__ == "__main__":
    unittest.main()
