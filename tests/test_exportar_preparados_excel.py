import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from openpyxl import load_workbook
import yaml


REPO = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("exportar_preparados", REPO / "scripts/exportar_preparados_excel.py")
modulo = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(modulo)


class ExportarPreparadosTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz = Path(self.tmp.name)
        self.entrada = self.raiz / "prepared"
        self.entrada.mkdir()
        self.salida = self.raiz / "salida.xlsx"

    def guardar(self, objeto, registros):
        ruta = self.entrada / f"{objeto}.json"
        ruta.write_text(json.dumps({"objeto": objeto, "registros": registros}, ensure_ascii=False), encoding="utf-8")
        return ruta

    def test_exporta_payload_completo_sin_filtrar_y_preserva_textos(self):
        registros = [{"DNI__c": "00123456", "NOMBRE__c": "=SUM(A1:A2)", "Valor__c": 2.5},
                     {"DNI__c": "00123456", "NOMBRE__c": "José", "Valor__c": None}]
        ruta = self.guardar("Asistencias_e7__c", registros)
        antes = ruta.read_bytes()
        self.guardar("Matricula_e__c", [{"DNI__c": "00987654", "FECHA_DE_REGISTRO__c": "2026-07-28"}])
        resultado = modulo.exportar(self.entrada, self.salida)
        self.assertEqual(sum(r["registros"] for r in resultado), 3)
        libro = load_workbook(self.salida, read_only=True)
        self.addCleanup(libro.close)
        hoja = libro["Asistencia_regular"]
        self.assertEqual(list(hoja.iter_rows(max_col=3, values_only=True)), [("DNI__c", "NOMBRE__c", "Valor__c"),
                                          ("00123456", "=SUM(A1:A2)", 2.5),
                                          ("00123456", "José", None)])
        self.assertEqual(hoja["B2"].data_type, "s")
        self.assertEqual(ruta.read_bytes(), antes)
        self.assertIn("Matricula", libro.sheetnames)

    def test_divide_hojas_sin_perder_filas_al_superar_limite(self):
        self.guardar("Matricula_e__c", [{"DNI__c": str(i)} for i in range(5)])
        with patch.object(modulo, "MAX_FILAS_DATOS", 2):
            modulo.exportar(self.entrada, self.salida)
        libro = load_workbook(self.salida, read_only=True)
        self.addCleanup(libro.close)
        valores = [list(libro[f"Matricula_{i}"].values)[1:] for i in (1, 2, 3)]
        self.assertEqual([fila[0] for grupo in valores for fila in grupo], ["0", "1", "2", "3", "4"])

    def test_no_trunca_textos_ni_publica_excel_parcial(self):
        self.guardar("Matricula_e__c", [{"Nombre__c": "a" * 32768}])
        with self.assertRaises(ValueError):
            modulo.exportar(self.entrada, self.salida)
        self.assertFalse(self.salida.exists())
        self.assertFalse(list(self.raiz.glob("*.tmp.xlsx")))

    def test_sin_modulos_preparados_no_inventa_un_excel(self):
        self.assertEqual(modulo.exportar(self.entrada, self.salida), [])
        self.assertFalse(self.salida.exists())

    def test_workflow_guarda_excel_incluso_si_falla_otro_modulo(self):
        workflow = yaml.load((REPO / ".github/workflows/etl.yml").read_text(), Loader=yaml.BaseLoader)
        pasos = workflow["jobs"]["etl"]["steps"]
        exportar = next(p for p in pasos if p.get("run") == "python scripts/exportar_preparados_excel.py")
        self.assertIn("always()", exportar["if"])
        artefacto = next(p for p in pasos if p.get("with", {}).get("path") == str(modulo.SALIDA))
        self.assertIn("always()", artefacto["if"])
        self.assertNotIn("env", exportar)


if __name__ == "__main__":
    unittest.main()
