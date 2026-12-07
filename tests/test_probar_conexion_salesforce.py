import importlib.util
import io
from contextlib import redirect_stdout
from pathlib import Path
import unittest
from unittest.mock import patch

import requests
from simple_salesforce.exceptions import SalesforceAuthenticationFailed


RUTA = Path(__file__).resolve().parents[1] / "scripts/probar_conexion_salesforce.py"
SPEC = importlib.util.spec_from_file_location("prueba_conexion", RUTA)
modulo = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(modulo)


class ProbarConexionTests(unittest.TestCase):
    def ejecutar(self, error=None, entorno=None):
        valores = entorno if entorno is not None else {
            "SF_USERNAME": "usuario_simulado", "SF_PASSWORD": "clave_simulada",
            "SF_SECURITY_TOKEN": "token_simulado",
        }
        salida = io.StringIO()
        with patch.dict(modulo.os.environ, valores, clear=True), \
             patch.object(modulo, "Salesforce", side_effect=error) as cliente, \
             redirect_stdout(salida):
            codigo = modulo.main()
        self.assertNotIn("clave_simulada", salida.getvalue())
        self.assertNotIn("token_simulado", salida.getvalue())
        return codigo, salida.getvalue(), cliente

    def test_solo_inicia_sesion_sin_operaciones_sobre_objetos(self):
        codigo, salida, cliente = self.ejecutar()
        self.assertEqual(codigo, 0)
        self.assertIn("CORRECTO", salida)
        cliente.assert_called_once()
        self.assertEqual(cliente.call_args.kwargs["domain"], "login")
        self.assertEqual(cliente.return_value.mock_calls, [])

    def test_no_intenta_conectar_si_faltan_credenciales(self):
        codigo, salida, cliente = self.ejecutar(entorno={})
        self.assertEqual(codigo, 1)
        self.assertIn("SF_USERNAME", salida)
        cliente.assert_not_called()

    def test_rechazo_muestra_codigo_sin_exponer_mensaje_del_servidor(self):
        codigo, salida, _ = self.ejecutar(SalesforceAuthenticationFailed("INVALID_LOGIN", "clave_simulada"))
        self.assertEqual(codigo, 1)
        self.assertIn("INVALID_LOGIN", salida)

    def test_error_de_red_no_se_confunde_con_credenciales(self):
        codigo, salida, _ = self.ejecutar(requests.Timeout("token_simulado"))
        self.assertEqual(codigo, 1)
        self.assertIn("HTTP/TLS", salida)


if __name__ == "__main__":
    unittest.main()
