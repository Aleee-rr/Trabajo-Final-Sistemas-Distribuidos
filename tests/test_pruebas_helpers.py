"""Pruebas de la logica de los scripts P11-P13 (sin MongoDB, RabbitMQ ni las VM).

Cubren: estadistica, plan de sobreasignacion, evaluacion de invariantes, failover HTTP (409 -> 202),
espera de Saga (404 -> COMPLETADA) y una corrida completa de P13 contra un servidor HTTP falso.

Ejecucion: python -m unittest discover -s tests -p "test_pruebas_helpers.py" -v
"""
import json
import os
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

try:
    import requests  # noqa: F401
except ImportError as e:  # pragma: no cover
    raise unittest.SkipTest(f"falta requests: {e}")

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "scripts" / "pruebas"))
import _comun as c  # noqa: E402
import p11_sobreasignacion as p11  # noqa: E402
import p13_latencia as p13  # noqa: E402


def servidor(manejador):
    srv = HTTPServer(("127.0.0.1", 0), manejador)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def cerrar(srv):
    srv.shutdown()
    srv.server_close()


def responder(h, codigo, cuerpo):
    datos = json.dumps(cuerpo).encode()
    h.send_response(codigo)
    h.send_header("Content-Type", "application/json")
    h.send_header("Content-Length", str(len(datos)))
    h.end_headers()
    h.wfile.write(datos)


class TestEstadistica(unittest.TestCase):
    def test_percentil_rango_mas_cercano(self):
        v = list(range(1, 101))
        self.assertEqual(c.percentil(v, 50), 50)
        self.assertEqual(c.percentil(v, 95), 95)
        self.assertEqual(c.percentil(v, 100), 100)
        self.assertEqual(c.percentil([7], 95), 7)
        with self.assertRaises(ValueError):
            c.percentil([], 50)

    def test_resumen(self):
        r = c.resumen([10, 20, 30, 40])
        self.assertEqual((r["n"], r["media"], r["max"]), (4, 25, 40))

    def test_reloj_lamport(self):
        r = c.Reloj(5)
        self.assertEqual(r.tick(), 6)
        self.assertEqual(r.observe(10), 11)
        self.assertEqual(r.observe(3), 12)


class TestPlanSobreasignacion(unittest.TestCase):
    def test_la_demanda_siempre_supera_lo_libre(self):
        for libre in [1, 2, 3, 4, 7, 100, 2048, 3072, 5000]:
            with self.subTest(libre=libre):
                cantidad, k = p11.plan_sobreasignacion(libre)
                self.assertGreaterEqual(cantidad, 1)
                self.assertGreater(k * cantidad, libre)
                self.assertGreaterEqual(k, 2)

    def test_sin_capacidad_aborta(self):
        for libre in (0, -5):
            with self.assertRaises(ValueError):
                p11.plan_sobreasignacion(libre)


class TestEvaluarInvariantes(unittest.TestCase):
    def _caso(self, completadas, compensadas, activas_final=None, historial=None, error="recurso insuficiente"):
        libre, cantidad = 2048, 682
        k = completadas + compensadas
        sagas = ([{"saga_id": f"ok{i}", "estado": "COMPLETADA"} for i in range(completadas)]
                 + [{"saga_id": f"mal{i}", "estado": "COMPENSADA", "error": error} for i in range(compensadas)])
        if historial is None:
            historial = {f"ok{i}": "ACTIVA" for i in range(completadas)}
        if activas_final is None:
            activas_final = completadas * cantidad
        return p11.evaluar(sagas, 3072, activas_final, libre, cantidad, k, historial)

    def test_caso_correcto(self):
        checks = self._caso(3, 5)
        self.assertTrue(all(ok for _, ok in checks), checks)

    def test_detecta_sobreasignacion(self):
        # 4 completadas x 682 = 2728 > 2048 libres -> debe fallar
        checks = dict(self._caso(4, 4))
        self.assertFalse(all(checks.values()))

    def test_detecta_invariante_violado(self):
        checks = self._caso(3, 5, activas_final=4000)
        self.assertFalse(all(ok for _, ok in checks))

    def test_detecta_error_distinto_en_compensadas(self):
        checks = self._caso(3, 5, error="falla simulada en el paso 3")
        self.assertFalse(all(ok for _, ok in checks))

    def test_detecta_historial_inconsistente(self):
        historial = {"ok0": "ACTIVA", "ok1": "ACTIVA", "ok2": "ACTIVA", "mal0": "ACTIVA"}
        checks = self._caso(3, 5, historial=historial)
        self.assertFalse(all(ok for _, ok in checks))


class TestHTTP(unittest.TestCase):
    def setUp(self):
        c._lider = None
        self._env = os.environ.get("COORD_URLS")

    def tearDown(self):
        if self._env is None:
            os.environ.pop("COORD_URLS", None)
        else:
            os.environ["COORD_URLS"] = self._env

    def test_failover_409_a_202(self):
        class NoLider(BaseHTTPRequestHandler):
            def do_POST(self):
                responder(self, 409, {"detail": {"error": "NOT_LEADER", "node_id": 1, "mensaje": "x"}})
            log_message = lambda *a, **k: None  # noqa: E731

        class Lider(BaseHTTPRequestHandler):
            def do_POST(self):
                n = int(self.headers["Content-Length"])
                cuerpo = json.loads(self.rfile.read(n))
                responder(self, 202, {"accepted": True, "request_id": cuerpo["message_id"], "lamport": 9})
            log_message = lambda *a, **k: None  # noqa: E731

        s1, u1 = servidor(NoLider)
        s2, u2 = servidor(Lider)
        self.addCleanup(cerrar, s1)
        self.addCleanup(cerrar, s2)
        os.environ["COORD_URLS"] = f"{u1},{u2}"
        status, datos, url, ms = c.enviar_asignacion({"node_id": 1, "lamport": 1, "message_id": "abc"})
        self.assertEqual((status, datos["request_id"], url), (202, "abc", u2))
        self.assertGreater(ms, 0)
        self.assertEqual(c._lider, u2)  # recuerda al lider

    def test_ningun_nodo_responde(self):
        os.environ["COORD_URLS"] = "http://127.0.0.1:9"  # puerto cerrado
        status, _, _, ms = c.enviar_asignacion({"node_id": 1, "lamport": 1}, timeout=(0.5, 0.5))
        self.assertIsNone(status)
        self.assertIsNone(ms)

    def test_p13_corrida_completa_contra_servidor_falso(self):
        """404 hasta la 3.a consulta y luego COMPLETADA, como hace el sistema real por la ventana."""
        consultas = {}

        class Falso(BaseHTTPRequestHandler):
            def do_POST(self):
                n = int(self.headers["Content-Length"])
                cuerpo = json.loads(self.rfile.read(n))
                responder(self, 202, {"accepted": True, "request_id": cuerpo["message_id"], "lamport": 5})

            def do_GET(self):
                sid = self.path.rsplit("/", 1)[1]
                consultas[sid] = consultas.get(sid, 0) + 1
                if consultas[sid] < 3:
                    responder(self, 404, {"detail": "Saga no encontrada"})
                else:
                    responder(self, 200, {"saga_id": sid, "estado": "COMPLETADA"})
            log_message = lambda *a, **k: None  # noqa: E731

        srv, url = servidor(Falso)
        self.addCleanup(cerrar, srv)
        os.environ["COORD_URLS"] = url
        aceptacion, total, errores = p13.medir(4, 1, "memoria_mb", 1, "t", 0.01, 5, c.Reloj())
        self.assertEqual((len(aceptacion), len(total), errores), (4, 4, []))
        self.assertTrue(all(t >= a for a, t in zip(aceptacion, total)))

    def test_p13_reporta_saga_compensada_como_error(self):
        class Falso(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                responder(self, 202, {"accepted": True, "request_id": "x", "lamport": 1})

            def do_GET(self):
                responder(self, 200, {"saga_id": "x", "estado": "COMPENSADA"})
            log_message = lambda *a, **k: None  # noqa: E731

        srv, url = servidor(Falso)
        self.addCleanup(cerrar, srv)
        os.environ["COORD_URLS"] = url
        aceptacion, total, errores = p13.medir(2, 1, "memoria_mb", 1, "t", 0.01, 2, c.Reloj())
        self.assertEqual((len(total), len(errores)), (0, 2))


if __name__ == "__main__":
    unittest.main()
