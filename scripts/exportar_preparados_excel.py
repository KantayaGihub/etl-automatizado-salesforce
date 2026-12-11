"""Exporta los JSON preparados para Salesforce, sin conectarse a servicios externos."""

import json
from pathlib import Path

from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.styles import Font


ENTRADA = Path("data/prepared")
SALIDA = Path("data/excel_envio/datos_preparados_salesforce.xlsx")
MAX_FILAS_DATOS = 1048575  # La primera fila contiene los encabezados.
MODULOS = {
    "Asistencias_e7__c": "Asistencia_regular",
    "Asistencias_Extracurriculares_e__c": "Asistencia_extra",
    "Matricula_e__c": "Matricula",
    "Calificaciones_areas_e__c": "Calificaciones",
    "Formulario_SatisfaccionInicial6grado_e__c": "Encuesta_padres",
    "Ficha_social_e__c": "Ficha_social",
    "Progreso_curricular_e__c": "Progreso_curricular",
    "Formulario_SolicitudMatricula_e__c": "Solicitud_matricula",
    "horario_regular__c": "Horario_regular",
    "asistencia_actividades_vivenciales__c": "Actividades_vivenciales",
    "BD_Habilidades_e__c": "Habilidades",
}


def valor_excel(valor):
    if isinstance(valor, (dict, list)):
        valor = json.dumps(valor, ensure_ascii=False, allow_nan=False)
    # Excel solo conserva 15 dígitos de precisión en sus celdas numéricas.
    if isinstance(valor, int) and not isinstance(valor, bool) and len(str(abs(valor))) > 15:
        valor = str(valor)
    if isinstance(valor, str) and (len(valor) > 32767 or ILLEGAL_CHARACTERS_RE.search(valor)):
        raise ValueError("Un valor del preparado no cabe íntegramente en una celda Excel")
    return valor


def celda(hoja, valor, encabezado=False):
    valor = valor_excel(valor)
    resultado = WriteOnlyCell(hoja, value=valor)
    if isinstance(valor, str):
        # Conservar ceros iniciales y evitar interpretar textos como fórmulas.
        resultado.data_type = "s"
        resultado.number_format = "@"
    if encabezado:
        resultado.font = Font(bold=True)
    return resultado


def exportar(entrada=ENTRADA, destino=SALIDA):
    entrada, destino = Path(entrada), Path(destino)
    archivos = sorted(entrada.glob("*.json"))
    if not archivos:
        print("Sin JSON preparados: no se genera Excel. Revisar los pasos de preparación anteriores.")
        return []

    modulos = []
    # Validar primero para no dejar hojas temporales abiertas ante datos no representables.
    for ruta in archivos:
        contenido = json.loads(ruta.read_text(encoding="utf-8"))
        objeto = contenido.get("objeto")
        registros = contenido.get("registros")
        if objeto not in MODULOS or ruta.name != f"{objeto}.json":
            raise ValueError("Archivo preparado no reconocido")
        if not isinstance(registros, list) or not registros or any(not isinstance(r, dict) or not r for r in registros):
            raise ValueError(f"{objeto}: registros preparados no válidos")
        campos = list(dict.fromkeys(c for registro in registros for c in registro))
        if len(campos) > 16384:
            raise ValueError(f"{objeto}: demasiadas columnas para Excel")
        for valor in campos:
            valor_excel(valor)
        for registro in registros:
            for valor in registro.values():
                valor_excel(valor)
        modulos.append((ruta, objeto, len(registros), campos))

    libro = Workbook(write_only=True)
    resumen = libro.create_sheet("Resumen")
    resumen.append([celda(resumen, "Registros preparados; este archivo no confirma su inserción en Salesforce.")])
    resumen.append([celda(resumen, v, True) for v in ("Modulo", "Objeto", "Registros", "Campos", "Hojas")])
    resultados = []
    destino.parent.mkdir(parents=True, exist_ok=True)
    temporal = destino.with_name(destino.stem + ".tmp.xlsx")
    try:
        for ruta, objeto, cantidad, campos in modulos:
            registros = json.loads(ruta.read_text(encoding="utf-8"))["registros"]
            nombres_hojas = []
            for inicio in range(0, cantidad, MAX_FILAS_DATOS):
                numero = inicio // MAX_FILAS_DATOS + 1
                nombre = MODULOS[objeto] if cantidad <= MAX_FILAS_DATOS else f"{MODULOS[objeto]}_{numero}"
                hoja = libro.create_sheet(nombre)
                hoja.freeze_panes = "A2"
                hoja.append([celda(hoja, c, True) for c in campos])
                for registro in registros[inicio:inicio + MAX_FILAS_DATOS]:
                    hoja.append([celda(hoja, registro.get(c)) for c in campos])
                nombres_hojas.append(nombre)
            resumen.append([celda(resumen, v) for v in (MODULOS[objeto], objeto, cantidad, len(campos), ", ".join(nombres_hojas))])
            resultados.append({"objeto": objeto, "registros": cantidad, "hojas": nombres_hojas})
            print(f"Excel {MODULOS[objeto]}: {cantidad} registros, {len(campos)} campos.")
            del registros
        libro.save(temporal)
        temporal.replace(destino)
    finally:
        temporal.unlink(missing_ok=True)
    print(f"Excel generado: {destino}")
    return resultados


if __name__ == "__main__":
    exportar()
