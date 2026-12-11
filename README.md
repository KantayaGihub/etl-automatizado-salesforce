# ETL Automatizado - Salesforce Kantaya

Pipeline de datos para la extracción, transformación, consolidación y carga de registros hacia Salesforce. Procesa múltiples fuentes Excel con estructuras heterogéneas y centraliza la información en 11 objetos personalizados de Salesforce.

---

## Arquitectura

```
Google Drive / SharePoint
        |
        v
   Extracción (Service Account)
        |
        v
   data/raw/
        |
        v
   Transformación (Python + Pandas)
        |
        v
   data/consolidated/
        |
        v
   Carga Bulk API (Salesforce)
        |
        v
   Objetos Salesforce (11 entidades)
```

---

## Objetos Salesforce gestionados

| Script                              | Objeto Salesforce                             |
| ----------------------------------- | --------------------------------------------- |
| 01_asistencia_regular               | `Asistencias_e7__c`                         |
| 02_asistencia_extracurricular       | `Asistencias_Extracurriculares_e__c`        |
| 03_matricula                        | `Matricula_e__c`                            |
| 04_calificaciones_area_competencias | `Calificaciones_areas_e__c`                 |
| 05_encuesta_satisfaccion_padres     | `Formulario_SatisfaccionInicial6grado_e__c` |
| 06_ficha_social                     | `Ficha_social_e__c`                         |
| 07_progreso_curricular              | `Progreso_curricular_e__c`                  |
| 08_solicitud_matricula              | `Formulario_SolicitudMatricula_e__c`        |
| 09_horario_regular                  | `horario_regular__c`                        |
| 10_asistencia_act_vivenciales       | `asistencia_actividades_vivenciales__c`     |
| 11_habilidades                      | `BD_Habilidades_e__c`                       |

Los scripts individuales de `carga/` ahora solo preparan y validan los registros
contra la metadata de Salesforce, sin borrar ni insertar. Guardan JSON en
`data/prepared/`. El coordinador `_carga_segura.py` realiza el reemplazo únicamente
después de validar todos los registros preparados. No genera backup de Salesforce.

---

## Estructura del repositorio

```
.
├── etl/
│   └── procesos/
│       ├── carga/              # Scripts de carga a Salesforce (01-11)
│       ├── consolidacion/      # Scripts de consolidacion por proceso
│       └── 2025/ 2026/         # Scripts de extraccion y transformacion por anio
│
├── data/
│   ├── raw/                    # Archivos descargados desde Drive/SharePoint
│   ├── processed/              # Datos transformados por proceso
│   └── consolidated/           # CSVs listos para carga a Salesforce
│
├── .github/workflows/
│   └── etl.yml                 # Pipeline de GitHub Actions
│
├── requirements.txt
└── README.md
```

---

## Automatizacion

La programación automática está pausada durante la primera carga protegida.
El workflow habitual se inicia manualmente. Por defecto solo prepara y valida;
la opción `cargar_salesforce` permite el reemplazo exclusivamente desde `main`.
En `Fixing-etl-rc`, los cambios de la protección ejecutan preparación y validación,
pero nunca el job de carga.

Los artefactos generados se eliminan automaticamente despues de 1 dia para evitar saturacion de almacenamiento.
Los informes de resultados de carga se conservan 7 días; no contienen un backup de Salesforce.

---

## Configuracion de credenciales

Las credenciales se gestionan como secrets de GitHub Actions y variables de entorno locales:

| Variable              | Descripcion                     |
| --------------------- | ------------------------------- |
| `SF_USERNAME`       | Usuario de Salesforce           |
| `SF_PASSWORD`       | Contrasena de Salesforce        |
| `SF_SECURITY_TOKEN` | Token de seguridad de la cuenta |

Para ejecucion local, definirlas antes de ejecutar cualquier script de carga:

```bash
export SF_USERNAME="tu_usuario@org.com"
export SF_PASSWORD="tu_contrasena"
export SF_SECURITY_TOKEN="tu_token"
```

---

## Dependencias

```
simple-salesforce
salesforce-bulk
pandas
numpy
openpyxl
gspread
google-auth
```

Instalar con:

```bash
pip install -r requirements.txt
```

---

## Validar ambos años sin cargar a Salesforce

Solicitud Matrícula conserva `Edad actual` y `Edad de ingreso` en los archivos
fuente, el consolidado y `DEBUG_para_salesforce.csv`, pero las excluye del JSON
preparado para Salesforce porque no tienen campos homologados. `EDAD__c`, calculada
desde la fecha de nacimiento, se sigue enviando. La validación rechaza cualquier
campo desconocido o no insertable, sin excepciones para las dos edades.
El orden de carga sigue siendo borrar primero e insertar después. Los errores
reales de Salesforce se conservan en el informe de lotes.

En la rama `Fixing-etl-rc`, el workflow **Validar ETL 2025 y 2026 sin Salesforce**
se activa con cambios en el ETL, sus pruebas o el workflow de validación.
Ejecuta las descargas, transformaciones y consolidaciones de los nueve procesos
activos de `etl.yml`; no ejecuta los scripts de `carga/` ni recibe secrets `SF_*`.
Ficha Social y Solicitud Matrícula se descargan y transforman una sola vez:
sus scripts de ambos años apuntan al mismo Google Sheets. Se reutilizan los
scripts y rutas de `2026` para Ficha Social y de `2025` para Solicitud Matrícula,
sin filtrar por año. Cada preparador final lee solo su copia y conserva la ruta
final de carga. Solicitud Matrícula vuelve a añadir `ANIO_FUENTE = 2025` para
reproducir el payload de `31b0ba9`; es una etiqueta de compatibilidad, no una
clasificación del año real de cada registro. Ficha Social no añade esa etiqueta.
Continúa con las demás etapas si alguna falla, para recoger evidencia de todos
los procesos. Los estados de los pasos y las cantidades de filas quedan en
`resultados-validacion/resumen.md` y `resumen.json`.

En la ejecución de Actions, descarga el artefacto
`validacion-etl-2025-2026-<ejecución>-<intento>`, disponible durante un día.
Contiene `data/` con fuentes, archivos procesados y consolidados, además de los
informes. La subida se intenta incluso si hubo errores; el resultado final se
marca como fallido si un paso falla o se detectan salidas vacías o ilegibles.
Un resultado correcto no certifica la calidad de las filas ni autoriza su carga
a Salesforce. El workflow habitual `etl.yml` sigue teniendo las cargas reales.

## Exportar Matrícula y Solicitud Matrícula sin ejecutar el ETL

El workflow **Exportar Matricula y Solicitud Salesforce (solo lectura)** ejecuta
`scripts/exportar_salesforce.py` en `Testeo-data-sf`. Usa los secrets de Salesforce
existentes y solo realiza consultas: lee la descripción de campos y todos los
registros activos visibles de `Matricula_e__c` y `Formulario_SolicitudMatricula_e__c`,
recorriendo la paginación sin filtrar por año ni limitar la cantidad de registros.
No descarga las fuentes ni ejecuta transformadores o cargadores del ETL.

Genera un único `datos_matricula_salesforce.xlsx` con exactamente dos hojas:
`Matricula` y `Solicitud_Matricula`. Los encabezados son los nombres de campo de
Salesforce, incluyendo Id y campos del sistema; las etiquetas amigables están
como comentarios de los encabezados. Los DNI se conservan como texto. Estos son
los datos actuales de Salesforce, no los Excel originales ni una reproducción
histórica exacta del payload de una carga anterior.

La cantidad exportada de cada objeto aparece en los logs, las anotaciones y el
Summary. Los datos individuales solo se guardan en el Excel del artefacto
`datos-matricula-salesforce-<run>-<intento>`, que se descarga como ZIP y se retiene
un día. Solo se publica cuando ambas hojas se han generado completamente.

El push de cambios del diagnóstico a `Testeo-data-sf` ejecuta este workflow.
También puede solicitarse una nueva exportación actualizando la fecha de
`.github/solicitudes/exportar-salesforce.txt` y haciendo push a esa rama.
Para repetirlo, abre su ejecución en Actions y pulsa **Re-run all jobs**; no se
repite el ETL. También declara ejecución manual para cuando el workflow esté
disponible en la rama predeterminada. El script anterior `contar_salesforce.py`
sigue disponible para consultar conteos, pero ya no lo ejecuta este workflow.

## Carga validada sin backup

Matrícula asigna una fecha de registro fija por documento: `28/07/2025` en la
transformación de 2025 y `28/07/2026` en la de 2026. Reemplaza la fecha original
del Excel (o crea la columna si falta), sin modificar el año de ingreso del niño.
Salesforce recibe `FECHA_DE_REGISTRO__c` como `2025-07-28` o `2026-07-28`.
Esta fecha es una convención del proceso, no la fecha real de inscripción.
El filtro de DNI sigue conservando la primera fila del consolidado.

Un push a `main` ejecuta preparación y validación solo si el mensaje del commit
incluye `[probar-etl]`. El job de carga permanece desactivado en eventos push:
requiere ejecución manual desde `main` con `cargar_salesforce` activado.

Solicitud Matrícula conserva solo la primera fila de cada
documento no vacío del niño (`Nmero_de_Documento__c`) antes de generar el JSON de
carga. Respeta el orden del consolidado, aunque fechas u otros datos difieran.
No deduplica por el documento del apoderado; conserva los archivos originales y
de revisión. El log indica cuántas solicitudes se excluyeron del envío.

La preparación de Matrícula aplica además una regla
de DNI único: conserva la primera fila de cada DNI no vacío en el orden del
consolidado y elimina las siguientes, aunque otros valores difieran. El filtro
se aplica antes de guardar `matricula_final_para_salesforce.csv` y el JSON de
carga; no modifica el consolidado original ni Solicitud Matrícula. El log indica
cuántas filas se eliminaron. Las filas sin DNI no se consideran duplicadas entre sí.

Al finalizar la consolidación de Matrícula se eliminan filas idénticas comparando
todas sus columnas salvo `ANIO_FUENTE`. Si la misma fila aparece en ambos años,
se conserva la de 2025. Las filas con el mismo DNI y otros datos distintos se
mantienen; el log muestra cuántas filas duplicadas se eliminaron.

`ETL-Automatico-Salesforce` ejecuta en este orden:

1. Descarga, transforma y prepara los archivos finales de los procesos activos.
2. Valida los registros contra la metadata de Salesforce y guarda JSON preparados.
   Rechaza vacíos, columnas duplicadas, campos desconocidos, tipos inválidos y requisitos incumplidos.
3. Genera `datos_preparados_salesforce.xlsx` desde los JSON preparados, con una
   hoja por módulo y un resumen de cantidades. Guarda el Excel y los JSON como
   artefactos de esta ejecución.
4. Solo con carga manual habilitada desde `main`, recupera esos JSON y vuelve a
   validar todos los objetos antes de realizar cualquier escritura.
5. Consulta los IDs actuales para reemplazar los registros. No exporta sus datos
   ni genera, sube o requiere un backup de Salesforce.
6. Espera los resultados de cada lote y verifica los IDs finales. Los errores e
   IDs insertados se guardan en `data/load-results.json`, subido incluso ante fallo.

Para revisar el envío, abre **Actions → ejecución → Artifacts** y descarga
`excel-envio-salesforce-<run_id>-<intento>`. El ZIP contiene
`datos_preparados_salesforce.xlsx`, con los nombres de campos API y los valores
finales, sin filtros adicionales. Conserva DNI como texto y divide un módulo en
varias hojas si supera el límite de filas de Excel. El artefacto dura 7 días.
También se genera en ejecuciones de preparación sin carga y, si falla un módulo,
incluye los módulos que sí dejaron JSON preparados. Si ninguno llegó a prepararse,
no se genera Excel. El archivo representa lo preparado para enviar; la inserción
real se confirma en `data/load-results.json`, no por la existencia del Excel.

Todos los objetos, incluida Solicitud Matrícula, usan el orden histórico de
borrar primero e insertar después. Los resultados de ambas operaciones se comprueban.
La concurrencia permite una ejecución a la vez y no cancela una carga en curso.
El reemplazo de varios objetos no es una transacción única ni tiene restauración
automática. Si falla, se conservan los informes de lotes, no una copia de los datos
anteriores. Volver a ejecutar `main` carga las fuentes disponibles en ese momento;
revertir un commit de Git no restaura el estado anterior de Salesforce.
