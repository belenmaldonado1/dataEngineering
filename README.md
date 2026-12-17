# Pipeline Medallion de vuelos domésticos de EE.UU. (2015)

Trabajo Práctico Integrador de Data Engineering, Grupo 4. Pipeline en Azure Databricks que integra los vuelos de 2015 (Kaggle) con el clima horario (Open-Meteo) y los feriados (Nager.Date), y publica dos productos en Gold:

- **Modelo estrella** (`fact_flights` y sus dimensiones) para analizar cuándo, dónde y con qué clima se retrasan los vuelos.
- **Tabla de entrenamiento** (`ml_flight_delay_training`) para predecir si un vuelo llegará con 15 minutos o más de retraso.

Todo corre desde un Job de Lakeflow definido en este repositorio.

## Arquitectura

```
Fuentes                        Bronze                Silver                 Gold
───────                        ──────                ──────                 ────
Kaggle (CSV) ───────────────▶  flights          ─▶   flights          ─┐
  + equivalencias BTS          airlines         ─▶   airlines         ─┼─▶  dim_airline
                               airports         ─▶   airports         ─┼─▶  dim_airport
                               bts_airport_codes                       ├─▶  dim_date
Open-Meteo (API REST) ──────▶  weather_raw      ─▶   weather          ─┼─▶  dim_weather
Nager.Date (API REST) ──────▶  holidays_raw     ─▶   holidays         ─┤
                               ingestion_errors      quality_results   ├─▶  fact_flights
                                                                       └─▶  ml_flight_delay_training
                                                                            (+ diccionario y registro de filas)
```

Un catálogo de Unity Catalog (por defecto `g4-flights`) con un esquema por capa:

| Capa | Qué guarda |
|---|---|
| **bronze** | Los datos tal como llegan de la fuente (CSV como texto, respuestas de las APIs como JSON), con trazabilidad de cada carga (`_ingested_at`, `_batch_id`, `_source_file`). Los aeropuertos cuyo clima no se pudo descargar quedan en `ingestion_errors`. |
| **silver** | Las tablas limpias, tipadas y con sus claves. Cada control de calidad queda registrado en `quality_results`. |
| **gold** | El modelo estrella, las consultas de la consigna y la tabla de ML. |

Los vuelos tienen clima solo si salen de los 50 aeropuertos con más vuelos (81 % de los vuelos). Los demás siguen en el pipeline con la categoría de clima "Sin dato".

### Infraestructura en Azure

Un único Resource Group, `data-engineering` (Brazil South), con:

- **Workspace de Azure Databricks:** `adw-mcd2026dataengineering`.
- **Storage Account ADLS Gen2:** `adlsmcddataengineering`.
- **Access Connector:** `acd-maldonado-mcd2026`, la identidad con la que Unity Catalog accede al storage.
- **External Location:** `clase3-container` (`abfss://clase3-practica@adlsmcddataengineering.dfs.core.windows.net/clase3`), raíz de almacenamiento del catálogo `g4-flights`.

## Estructura del repositorio

```
capas/
  bronze/        01_bronze_kaggle, 02_bronze_holidays, 03_bronze_weather
  silver/        01_silver_airlines … 05_silver_holidays
  gold/          01_gold_dim_airline … 07_gold_ml_flight_delay_training, 08_gold_permisos
src/flights/     lógica del pipeline, en módulos Python
  bronze/  silver/  gold/
  common/        controles de calidad, escritura de tablas y trazabilidad compartidos
tests/           pruebas automáticas (pytest) y correr_pruebas.ipynb
exploracion/     análisis que respaldan las decisiones (cortes de clima, tabla de ML)
resources/       definición del Job de Lakeflow (flights_job.yml)
docs/            decisiones.md: registro de decisiones con su justificación
databricks.yml   configuración del Databricks Asset Bundle
pyproject.toml   dependencias y configuración de pytest
```

Los notebooks de `capas/` son puntos de entrada delgados: leen los parámetros, llaman a los módulos de `src/flights/` y guardan el resultado. Cada notebook tiene su módulo y sus pruebas.

## Decisiones principales

El detalle y la justificación de cada decisión están en [docs/decisiones.md](docs/decisiones.md). En resumen:

- **Re-ejecutable sin duplicar:** los CSV y las tablas de Silver y Gold se reemplazan completas en cada corrida; las APIs se cargan con `MERGE` (por año o por aeropuerto y rango).
- **Calidad:** los controles de Silver se registran siempre. Los de nivel `error` frenan la carga; los de nivel `warning` solo quedan registrados.
- **Correcciones en Silver:** los vuelos de octubre traen un ID numérico de la BTS en lugar del código IATA y se corrigen con las equivalencias de la BTS; tres aeropuertos sin coordenadas se completan y quedan marcados.
- **Clima de cada vuelo:** el de la hora de salida programada redondeada hacia abajo, así no usa información posterior a la salida.
- **Tabla de ML:** historial de demoras con ventanas de 7 y 28 días que nunca incluyen el mismo día del vuelo, y partición temporal (train ene–ago, validation sep–oct, test nov–dic).

## Requisitos previos

En el workspace de Azure Databricks, con Unity Catalog:

1. **Catálogo** `g4-flights` (u otro, pasándolo como parámetro) con los esquemas `bronze`, `silver` y `gold`.
2. **Volúmenes** en el esquema `bronze`:
   - `kaggle`, con los archivos `flights.csv`, `airlines.csv` y `airports.csv` del dataset [2015 Flight Delays and Cancellations](https://www.kaggle.com/datasets/usdot/flight-delays), más `referencias_bts/T_ONTIME_REPORTING.csv` (equivalencias de aeropuertos de la BTS). Los datos no se suben al repositorio.
   - `openmeteo`, donde el pipeline guarda las respuestas de la API de clima.
3. **Git folder** con este repositorio conectado al workspace.

Las APIs de Open-Meteo y Nager.Date no requieren clave.

## Cómo desplegar y ejecutar

### Desplegar el Job

El Job está definido como código en [resources/flights_job.yml](resources/flights_job.yml). Para crearlo o actualizarlo:

- **Desde Databricks:** en el Git folder, hacer **Pull** y luego **Deploy** (Asset Bundle, target `dev`).
- **Desde la CLI:** `databricks bundle deploy -t dev`.

Después de cualquier cambio en el repositorio hay que hacer Pull y volver a desplegar, para que el Job use la versión nueva.

### Ejecutar

Abrir el Job `tpi_vuelos_pipeline` y usar **Run now**. Corre 16 tareas (Bronze → Silver → Gold, y al final el permiso de lectura de `gold`) en cómputo serverless; lo que no depende entre sí corre en paralelo.

Parámetros del Job:

| Parámetro | Valor por defecto | Para qué sirve |
|---|---|---|
| `catalog` | `g4-flights` | Catálogo donde leer y escribir |
| `start_date`, `end_date` | `2015-01-01`, `2015-12-31` | Rango de fechas del clima, los feriados y el calendario |
| `top_n` | `50` | Cantidad de aeropuertos de origen con clima |
| `train_end`, `validation_end` | `2015-08-31`, `2015-10-31` | Cortes de la partición de la tabla de ML |
| `run_id` | id de la corrida | Agrupa los controles de calidad de una corrida |
| `simulate_failure` | `false` | Con `true`, `gold_fact_flights` falla a propósito (para demostrar el repair run) |
| `gold_reader` | vacío | Usuario o grupo de la cátedra que recibe lectura sobre `gold`. **Pendiente de completar.** Vacío = no se otorga nada |

El disparador de producción es diario (6:00, hora de Buenos Aires), porque los vuelos y el clima se generan todos los días. Queda en pausa: los datos de 2015 no cambian y cada corrida tiene costo.

Cada notebook también se puede correr a mano, en el orden de su numeración dentro de cada capa.

### Correr las pruebas

- **En Databricks:** abrir [tests/correr_pruebas.ipynb](tests/correr_pruebas.ipynb) y ejecutar todas las celdas.
- **En una PC:** `pip install -e .[dev]` y luego `pytest`.

Las pruebas usan datos inventados de pocas filas: no leen ni escriben tablas del catálogo, así que no hace falta correr el pipeline.

## Fuentes y atribución

- **Vuelos:** [2015 Flight Delays and Cancellations](https://www.kaggle.com/datasets/usdot/flight-delays), U.S. Department of Transportation (Kaggle, licencia CC0).
- **Clima:** Zippenfenig, P. (2023). *Open-Meteo.com Weather API*. Datos de reanálisis ERA5 del Copernicus Climate Change Service. Uso no comercial.
- **Feriados:** [Nager.Date](https://date.nager.at), feriados públicos de EE.UU.
