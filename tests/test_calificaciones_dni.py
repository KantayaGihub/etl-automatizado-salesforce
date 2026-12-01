import importlib.util
from pathlib import Path
import unittest

import pandas as pd


REPO = Path(__file__).resolve().parents[1]


def modulo(anio):
    ruta = REPO / f'etl/procesos/{anio}/4. calificaciones_area_competencia/02_transformacion.py'
    spec = importlib.util.spec_from_file_location(f'calificaciones_{anio}', ruta)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class CalificacionesDniTests(unittest.TestCase):
    def test_omite_vacios_y_conserva_primera_fila_sin_multiplicar_cruces(self):
        for anio in (2025, 2026):
            with self.subTest(anio=anio):
                entrada = pd.DataFrame({
                    'DNI': [None, '', '  ', '00123456', ' 00123456 ', '87654321'],
                    'CENTRO': ['VACIO'] * 3 + ['PRIMERO', 'SEGUNDO', 'OTRO'],
                    'PROMEDIO C1': [0, 0, 0, 1, 9, 2],
                    'NIVEL DE LOGRO C1': ['En inicio'] * 6,
                    'PROMEDIO C2': [0, 0, 0, 3, 8, 4],
                    'NIVEL DE LOGRO C2': ['Logrado'] * 6,
                })
                copia = entrada.copy(deep=True)
                salida = modulo(anio).procesar_hoja(entrada, 'Matemática', 'LB')
                self.assertEqual(len(salida), 4)
                self.assertFalse(salida.duplicated(['DNI', 'COMPETENCIA']).any())
                primero = salida[salida.DNI == '00123456'].set_index('COMPETENCIA')
                self.assertEqual(primero.VALOR_PROMEDIO.to_dict(), {'C1': 1, 'C2': 3})
                self.assertEqual(set(primero.CENTRO), {'PRIMERO'})
                pd.testing.assert_frame_equal(entrada, copia)

    def test_hoja_sin_documentos_se_omite(self):
        for anio in (2025, 2026):
            entrada = pd.DataFrame({'DNI': [None, ' '], 'PROMEDIO C1': [0, 0],
                                    'NIVEL DE LOGRO C1': [None, None]})
            self.assertIsNone(modulo(anio).procesar_hoja(entrada, 'Tecnología', 'LS'))

    def test_mismo_dni_se_conserva_en_otras_hojas(self):
        for anio in (2025, 2026):
            mod = modulo(anio)
            entrada = pd.DataFrame({'DNI': ['00123456'], 'PROMEDIO C1': [1],
                                    'NIVEL DE LOGRO C1': ['Logrado']})
            salidas = [mod.procesar_hoja(entrada, area, momento)
                       for area, momento in [('Matemática', 'LB'), ('Matemática', 'LS'),
                                             ('Comunicación', 'LB')]]
            self.assertEqual(len(pd.concat(salidas)), 3)


if __name__ == '__main__':
    unittest.main()
