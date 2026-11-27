import importlib.util
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import pandas as pd


REPO = Path(__file__).resolve().parents[1]


def cargar_modulo(anio):
    ruta = REPO / f"etl/procesos/{anio}/3. matricula/02_transformacion.py"
    spec = importlib.util.spec_from_file_location(f"fecha_matricula_{anio}", ruta)
    modulo = importlib.util.module_from_spec(spec)
    with patch.object(Path, "mkdir"):
        spec.loader.exec_module(modulo)
    return modulo


class FechaFijaMatriculaTests(unittest.TestCase):
    def test_sustituye_fechas_vacias_validas_e_invalidas_sin_cambiar_otros_campos(self):
        for anio in (2025, 2026):
            with self.subTest(anio=anio):
                entrada = pd.DataFrame({"FECHA DE REGISTRO": ["01/01/2020", None, "texto inválido"],
                                        "ANO DE INGRESO": [2019, 2023, 2024]})
                copia = entrada.copy(deep=True)
                salida = cargar_modulo(anio).fijar_fecha_registro(entrada)
                self.assertEqual(salida["FECHA DE REGISTRO"].tolist(), [f"28/07/{anio}"] * 3)
                self.assertEqual(salida["ANO DE INGRESO"].tolist(), [2019, 2023, 2024])
                pd.testing.assert_frame_equal(entrada, copia)

    def test_crea_fecha_ausente_y_homologa_encabezado_alternativo(self):
        for anio in (2025, 2026):
            for encabezado in (None, "FECHA REGISTRO"):
                with self.subTest(anio=anio, encabezado=encabezado):
                    entrada = pd.DataFrame({"DNI": ["00000001"]})
                    if encabezado:
                        entrada[encabezado] = "2020-01-01"
                    salida = cargar_modulo(anio).fijar_fecha_registro(entrada)
                    self.assertEqual(salida["FECHA DE REGISTRO"].tolist(), [f"28/07/{anio}"])
                    self.assertNotIn("FECHA REGISTRO", salida.columns)

    def test_excels_se_transforman_consolidan_y_preparan_con_fechas_iso_correctas(self):
        with tempfile.TemporaryDirectory() as tmp:
            trabajo = Path(tmp)
            for anio, documentos in ((2025, ["00000001", "00000002"]),
                                     (2026, ["00000001", "00000003"])):
                entrada = trabajo / f"data/raw/{anio}/matricula/Consolidado_Matricula_AfterSchool.xlsx"
                entrada.parent.mkdir(parents=True)
                pd.DataFrame({"DNI": documentos, "FECHA DE REGISTRO": ["01/01/2020", None]}).to_excel(
                    entrada, sheet_name="01 Sede", startrow=4, startcol=2, index=False)
                script = REPO / f"etl/procesos/{anio}/3. matricula/02_transformacion.py"
                subprocess.run([sys.executable, str(script)], cwd=trabajo, check=True, capture_output=True)
                procesado = trabajo / f"data/processed/{anio}/matricula/consolidado_matricula_afterschool_{anio}_UNICO.csv"
                self.assertEqual(pd.read_csv(procesado)["FECHA DE REGISTRO"].tolist(), [f"28/07/{anio}"] * 2)
            subprocess.run([sys.executable, str(REPO / "etl/procesos/consolidacion/3_matricula.py")],
                           cwd=trabajo, check=True, capture_output=True)
            preparar = Mock()
            anterior = Path.cwd()
            try:
                os.chdir(trabajo)
                with patch.dict(sys.modules, {
                    "_carga_segura": SimpleNamespace(preparar=preparar),
                    "simple_salesforce": SimpleNamespace(Salesforce=Mock()),
                }), patch.dict(os.environ, {"SF_USERNAME": "simulado", "SF_PASSWORD": "simulado",
                                           "SF_SECURITY_TOKEN": "simulado"}):
                    runpy.run_path(str(REPO / "etl/procesos/carga/03_matricula.py"), run_name="__main__")
            finally:
                os.chdir(anterior)
            preparar.assert_called_once()
            resultado = preparar.call_args.args[2].set_index("DNI__c")
            self.assertEqual(resultado["FECHA_DE_REGISTRO__c"].to_dict(),
                             {"00000001": "2025-07-28", "00000002": "2025-07-28", "00000003": "2026-07-28"})


if __name__ == "__main__":
    unittest.main()
