"""Prueba únicamente el inicio de sesión SOAP; no consulta ni modifica registros."""

import os
import re

import requests
from simple_salesforce import Salesforce
from simple_salesforce.exceptions import SalesforceAuthenticationFailed


class SesionConTimeout(requests.Session):
    def request(self, method, url, **kwargs):
        kwargs.setdefault("timeout", 30)
        return super().request(method, url, **kwargs)


def main():
    nombres = ("SF_USERNAME", "SF_PASSWORD", "SF_SECURITY_TOKEN")
    faltantes = [nombre for nombre in nombres if not os.getenv(nombre)]
    if faltantes:
        print("ERROR: Faltan credenciales: " + ", ".join(faltantes))
        return 1

    print("Probando inicio de sesión SOAP en Salesforce producción (login.salesforce.com)...")
    try:
        with SesionConTimeout() as sesion:
            Salesforce(
                username=os.environ[nombres[0]],
                password=os.environ[nombres[1]],
                security_token=os.environ[nombres[2]],
                domain="login",
                session=sesion,
            )
    except SalesforceAuthenticationFailed as error:
        codigo = str(error.code)
        if not re.fullmatch(r"[A-Z][A-Z0-9_]{0,79}", codigo):
            codigo = "AUTHENTICATION_FAILED"
        print(f"ERROR: Salesforce rechazó el inicio de sesión. Código: {codigo}.")
        print("Revisar el motivo exacto en Salesforce: Configuración > Historial de inicio de sesión.")
        return 1
    except requests.RequestException:
        print("ERROR: No se pudo completar la conexión HTTP/TLS con Salesforce; revisar red y disponibilidad.")
        return 1
    except Exception:
        # No imprimir excepciones que puedan contener credenciales o tokens de sesión.
        print("ERROR: No se pudo completar el inicio de sesión con Salesforce.")
        return 1

    print("CORRECTO: Salesforce aceptó el inicio de sesión.")
    print("No se consultaron, eliminaron ni insertaron registros.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
