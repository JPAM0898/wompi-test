# Card Transactions ETL — Resumen Diario por BIN

Pipeline ETL en Python que procesa registros de transacciones con tarjeta en formato JSON Lines (`transactions_50k.jsonl`) y genera una vista resumida diaria por **BIN (Bank Identification Number)** en formato **Parquet**, garantizando esquema, precisión e idempotencia.

---

## Arquitectura del proyecto

```text
wompi-test/
├── data/
│   └── transactions_50k.jsonl                  # Archivo fuente (50,000 transacciones)
├── logs/                                       # Logs por ejecución (etl_YYYYMMDD_HHMMSS_ffffff.log)
├── output/
│   └── approved_transactions_summary.parquet   # Vista agregada generada (entregable)
├── src/
│   ├── __init__.py
│   ├── config.py                               # Rutas por defecto, constantes y esquema PyArrow
│   ├── reader.py                               # Lectura streaming JSONL + validación + exclusión temprana de PII
│   ├── etl.py                                  # Deduplicación, filtro APPROVED, agregación y escritura atómica Parquet
│   └── main.py                                 # Interfaz CLI (argparse) y logging estructurado
├── tests/
│   ├── test_reader.py                          # Pruebas de lectura, registros corruptos y exclusión de PII
│   └── test_etl.py                             # Pruebas de agregación, precisión decimal, esquema e idempotencia
├── makefile                                    # Atajos: install, run, test, lint, check
├── pyproject.toml                              # Configuración de pytest y ruff
├── requirements.txt                            # Dependencias del proyecto
└── README.md
```

---

## Requisitos previos

- **Python 3.10+** (probado en Python 3.14)
- `pip`

---

## Instalación y ejecución

### 1. Crear y activar el entorno virtual

**Windows (PowerShell):**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

**Linux / macOS:**
```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 2. Instalar dependencias

```bash
pip install -r requirements.txt
# o usando Makefile:
make install
```

### 3. Ejecutar el pipeline

Con rutas por defecto (`data/transactions_50k.jsonl` → `output/approved_transactions_summary.parquet`):

```bash
python -m src.main
# o usando Makefile:
make run
```

También soporta argumentos por CLI para procesar otros archivos o rutas de salida:

```bash
python -m src.main --input data/transactions_50k.jsonl --output output/approved_transactions_summary.parquet --log-dir logs --log-level INFO
```

### 4. Ejecutar pruebas y linter

```bash
python -m pytest tests/ -v
python -m ruff check .
# o usando Makefile:
make check
```

---

## Esquema del archivo de salida (Parquet)

El archivo generado en `output/approved_transactions_summary.parquet` (compresión `snappy`) se escribe aplicando un contrato explícito de `pyarrow.Schema`:

| Columna | Tipo Parquet (`PyArrow`) | Nulable | Descripción |
| :--- | :--- | :---: | :--- |
| `bin` | `string` | No | Primeros 6 dígitos de la tarjeta (`payment_method_type.extra.bin`). Se preserva como texto para no perder ceros a la izquierda. |
| `transaction_date` | `date32` | No | Fecha de la transacción (`YYYY-MM-DD`) derivada de `created_at`. |
| `approved_transactions_count` | `int64` | No | Cantidad de transacciones con estado `APPROVED` para ese `(bin, transaction_date)`. |
| `total_approved_amount_in_cents` | `int64` | No | Suma exacta de `amount_in_cents` de las transacciones aprobadas. |
| `total_approved_amount` | `decimal128(18, 2)` | No | Monto total aprobado en unidad monetaria (`total_approved_amount_in_cents / 100`), calculado con `Decimal` exacto (sin punto flotante). |

---

## Supuestos y decisiones de ingeniería

1. **Fecha de la transacción (`created_at` vs. `updated_at`):**
   - Al perfilar `transactions_50k.jsonl` se identificaron **112 transacciones** cuyo `created_at` y `updated_at` caen en días calendario distintos (cruzan medianoche).
   - **Supuesto:** se utiliza `created_at` como fecha de la transacción (`transaction_date`), criterio estándar para reportes de volumen transaccional por fecha de originación.
2. **Zona horaria:**
   - Los timestamps del archivo fuente (`YYYY-MM-DD HH:MM:SS`) no incluyen offset de zona horaria.
   - **Supuesto:** se truncan a fecha tal como vienen en la fuente (sin desplazamiento horario). En un entorno productivo suponiendo Colombia, el pipeline normalizaría explícitamente desde UTC a `America/Bogota` (`UTC-5`) antes de agrupar por día de negocio.
3. **Representación del monto (`amount_in_cents` y `Decimal`):**
   - El archivo fuente entrega montos enteros en centavos (`amount_in_cents`).
   - **Supuesto:** se incluyen ambas columnas — `total_approved_amount_in_cents` (`int64`, fiel a la fuente y estándar en pasarelas de pago) y `total_approved_amount` (`decimal128(18, 2)`, listo para consumo directo en analítica/BI) — evitando siempre aritmética `float` para prevenir errores de redondeo binario.
4. **Filtro de estado y tipo de pago:**
   - Solo se contabilizan transacciones con `status == "APPROVED"` y `payment_method_type.type == "CARD"`. En el dataset actual existen 42,427 `APPROVED`, 7,031 `DECLINED` y 542 `ERROR` (todas tipo `CARD`).
   - Las combinaciones `(bin, transaction_date)` sin transacciones aprobadas se omiten (no se rellenan con ceros).
5. **Deduplicación defensiva:**
   - Aunque el archivo actual no contiene `id` duplicados (50,000 IDs únicos), el ETL aplica deduplicación determinística por `id` conservando el registro más reciente por `created_at`, protegiendo la agregación ante reenvíos o eventos repetidos.
6. **Privacidad y minimización de datos (PII):**
   - El campo `payment_method_type.extra.card_holder` y otros metadatos no necesarios se descartan inmediatamente durante la lectura en streaming y nunca entran al DataFrame en memoria.
7. **Idempotencia garantizada:**
   - El resultado se ordena determinísticamente por `(transaction_date, bin)`.
   - La escritura a Parquet es **atómica**: primero se escribe en un archivo temporal en el mismo directorio y luego se reemplaza el archivo destino mediante `os.replace()`. Ejecutar el pipeline múltiples veces produce exactamente el mismo archivo y evita salidas corruptas ante fallos intermedios.

---

## Análisis técnico y supuestos adicionales

### Elección del motor: Pandas + PyArrow vs. alternativas

Para un archivo de 50,000 registros (~22.6 MB), elegí **Pandas + PyArrow** porque es la opción más simple y mantenible para este volumen, evitando sobre-ingeniería como levantar un entorno de PySpark. Los puntos débiles habituales de Pandas se mitigaron desde el diseño: la lectura del JSONL se hace en streaming extrayendo únicamente los campos necesarios (sin cargar objetos anidados pesados y descartando PII desde el inicio) y el archivo Parquet se escribe con un esquema explícito de PyArrow.

- **Por qué Pandas + PyArrow aquí:** corre en ~0.25–0.30 s, mantiene control fino fila por fila sobre registros malformados o inválidos, es fácil de testear y produce una salida idempotente byte a byte. Su límite natural aparece si el archivo creciera a decenas de GB en un solo nodo, donde habría que procesar por chunks o cambiar el motor de transformación.
- **Cuándo usaría Polars (`scan_ndjson` en modo Lazy):** si el archivo creciera al rango de 10–50 GB en una sola máquina. Polars permite leer JSON anidado directamente (`payment_method_type.extra.bin`), escribir Parquet de forma nativa y ejecutar en modo *streaming* sin agotar la RAM, con menos código de ingesta — a cambio de tener menos granularidad para auditar y clasificar el motivo de error de cada fila inválida.
- **Cuándo usaría PySpark / AWS Glue / Databricks Lakeflow:** únicamente en un escenario distribuido (cientos de GB o TB). Para 22 MB añade fricción innecesaria (dependencia de Java/JVM, tiempo de arranque y salida particionada en carpeta en lugar de un único archivo `.parquet`, costo de cloud).

Gracias a la separación por capas (`reader`, `etl`, `main`), migrar el motor de transformación a **Polars**, **DuckDB** o **PySpark** si el volumen creciera en producción no requeriría rehacer la arquitectura del pipeline.

---

## Resumen de resultados obtenidos (`transactions_50k.jsonl`)

- **Registros leídos:** 50,000 (0 JSON malformados, 0 inválidos, 0 duplicados)
- **Transacciones aprobadas:** 42,427 (`DECLINED`: 7,031 | `ERROR`: 542)
- **Rango de fechas:** `2024-04-01` a `2024-09-28` (181 días)
- **BINs únicos:** 150
- **Filas en la vista agregada:** 21,529 pares `(bin, transaction_date)`
- **Monto total aprobado:** `1,965,579,524,955` centavos (`19,655,795,249.55`)
