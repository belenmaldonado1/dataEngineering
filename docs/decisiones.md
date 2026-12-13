# Registro de decisiones

Decisiones de diseño del pipeline, con su justificación. Sirve de base para el README y el informe.

## Organización del código

| Decisión | Justificación |
|---|---|
| La lógica vive en módulos Python (`src/flights/`) y los notebooks solo leen parámetros, llaman a esos módulos y guardan | La consigna pide módulos importables y notebooks delgados. Además permite probar la lógica con datos inventados, sin correr el pipeline |
| Controles y escritura compartidos en `src/flights/common/` (`check_table`, `overwrite_table`) | Se escriben una vez y los usan todas las tablas; en Silver el mismo control está copiado en cada notebook |
| Pruebas automáticas en `tests/` con pytest | La consigna pide pruebas ejecutables sin correr el pipeline completo |
| Análisis para tomar decisiones en `exploracion/`, guardados sin salidas | Dejan la evidencia de cada decisión sin subir datos al repo |
| Catálogo y fechas como parámetros (widgets) | El mismo Job tiene que poder correr contra otro catálogo y otro rango |

## Gold: reglas generales

| Decisión | Justificación |
|---|---|
| Cada tabla se crea con `CREATE TABLE IF NOT EXISTS` (clave primaria y comentarios) y se carga con `INSERT OVERWRITE` | Correr el pipeline varias veces deja siempre el mismo resultado, sin duplicar filas y sin perder clave ni comentarios |
| Claves primarias declaradas y además controladas en código | En Databricks la clave primaria es informativa: documenta la relación, pero no impide duplicados |
| Comentarios de Unity Catalog en cada tabla y columna | Lo pide la consigna |

## dim_airline

Una fila por aerolínea (14). Clave: `airline_code`, el código IATA.

## dim_airport

| Decisión | Justificación |
|---|---|
| Una fila por aeropuerto (322); clave `airport_code` (IATA) | Grano natural de la fuente |
| Una sola dimensión, usada por `fact_flights` como origen y como destino | Evita duplicar la misma información en dos tablas |
| Columna `has_weather` (50 aeropuertos con clima) | Permite filtrar o separar los vuelos sin clima, como pide la consigna |
| Columna `coordinates_corrected` | Deja trazado que 3 aeropuertos (ECP, PBG, UST) tenían coordenadas faltantes y se completaron en Silver |

## dim_date

| Decisión | Justificación |
|---|---|
| Una fila por día del rango procesado (365 en 2015); rango parametrizable | Calendario completo, aunque un día no tenga vuelos |
| Clave `date_key` entera con formato AAAAMMDD (ej. 20150704) | Habitual en modelos estrella: se lee fácil, ocupa poco y es estable |
| `day_of_week`: 1 = lunes, 7 = domingo | Spark numera desde el domingo, pero `DAY_OF_WEEK` de los vuelos usa 1 = lunes. Sin este ajuste, los análisis por día de la semana quedarían corridos un día. Hay una prueba que lo verifica |
| Dos marcas de feriado: `is_holiday` (todos) e `is_national_holiday` (públicos de todo el país) | Nager.Date devuelve feriados nacionales y otros que valen solo en algunos estados; cada análisis elige cuál usar |
| Una fila por fecha aunque haya dos feriados ese día (nombres unidos con " / ") | En 2015 hay 16 feriados en 13 fechas. Con una fila por feriado, el cruce con vuelos duplicaría los vuelos de esos días |

## dim_weather

Evidencia: `exploracion/01_cortes_clima.ipynb`.

| Decisión | Justificación |
|---|---|
| Dimensión de categorías: una fila por combinación de lluvia × viento × nieve (4 × 3 × 2 = 24), más la fila "Sin dato" | Tabla chica para agrupar; responde la consulta 2 de la consigna (retraso según lluvia y viento) |
| Clave `weather_key` = 100 × nivel de lluvia + 10 × nivel de viento + nieve (ej. 231 = Leve, Fuerte, con nieve); 0 = Sin dato | Clave legible y calculable desde los valores de clima, sin necesidad de un cruce adicional |
| Lluvia (mm en la hora previa): Sin lluvia < 0,1 · Leve 0,1–2,5 · Moderada 2,5–7,6 · Fuerte ≥ 7,6 | Cortes estándar de intensidad de lluvia; con estos datos todas las categorías tienen horas suficientes (la menor, 261 horas) |
| Viento (km/h): Calmo < 15 · Moderado 15–25 · Fuerte ≥ 25 | Con los cortes de Beaufort, el 92 % de las horas quedaba en Calmo y casi nada en Fuerte, porque ERA5 promedia 25 km y una hora y suaviza el viento. Se eligieron por distribución: 78,5 % / 18,9 % / 2,6 % de las horas |
| Nieve: Con nieve (> 0 cm) o Sin nieve | Evento poco frecuente (6.011 horas, 1,4 %, en 30 de los 50 aeropuertos) pero muy relevante para las demoras |
| Se conservan las 24 combinaciones aunque 3 no tengan horas y otras tengan pocas | Toda combinación posible tiene su fila, así cualquier vuelo se vincula. En los análisis se agrupa por una sola categoría o se descartan grupos chicos |
| Vuelos sin clima (orígenes fuera de los 50) → `weather_key` 0 "Sin dato" | Todo vuelo se vincula con la dimensión (integridad referencial) sin perder vuelos ni inventar clima |
| Los valores exactos de clima (temperatura, mm, km/h) se guardan en `fact_flights` | Permite responder sin Silver y cambiar los cortes sin volver a cruzar con el clima |

## fact_flights

| Decisión | Justificación |
|---|---|
| Grano: un vuelo programado por fila (5.819.079), incluidos cancelados y desviados; clave `flight_id` de Silver | Lo pide la consigna; los cancelados y desviados son parte del análisis de puntualidad |
| Claves foráneas declaradas hacia las 4 dimensiones (aeropuerto dos veces: origen y destino) y controladas en código | Unity Catalog muestra el modelo conectado; el control garantiza que todo vuelo se vincule con cada dimensión (integridad referencial) |
| Clima de la hora redondeada hacia abajo: un vuelo de las 14:35 toma el dato de las 14:00 (lluvia y nieve de 13:00 a 14:00) | Usa solo información anterior a la salida programada (sin fuga de información), y el clima de un vuelo es el mismo en el modelo estrella y en la tabla de ML. La consigna indica suponer pronóstico perfecto en la hora de salida |
| Cruce en hora local en los dos lados, con una sola fila de clima por aeropuerto y hora local | Los horarios de vuelos están en hora local. El 1 de noviembre la 1:00 ocurre dos veces (fin del horario de verano): sin este ajuste, esos vuelos se duplicarían |
| `is_arrival_delayed_15` nulo en vuelos cancelados o desviados | No hay llegada. Marcarlos `false` bajaría artificialmente la tasa de demoras, porque contarían como "llegó a tiempo" |
| Valores exactos de clima en la tabla de hechos (temperatura, mm, km/h, nubosidad) y hora del dato usado | Responde preguntas sin acceder a Silver, permite cambiar los cortes sin volver a cruzar y deja trazabilidad del cruce |
| Vuelos de orígenes sin clima: `weather_key` 0 y valores de clima nulos | Se conservan todos los vuelos sin inventar clima |

## Consultas de la consigna (gold/06_consultas.ipynb)

| Decisión | Justificación |
|---|---|
| Consulta 1: la tasa se calcula sobre los vuelos que llegaron | Cancelados y desviados no tienen llegada; se muestran aparte los vuelos programados para ver cuántos quedan fuera |
| Consulta 2: los 10 aeropuertos se eligen por cantidad de vuelos programados; se promedian los 10 juntos por categoría de lluvia y viento | Responde la pregunta tal como está planteada; los grupos con menos de 500 vuelos se marcan como poco confiables |
| Consulta 2: el retraso promedio incluye salidas adelantadas y se acompaña del % de salidas demoradas 15 minutos o más | El promedio solo puede esconder demoras compensadas por salidas adelantadas |
| Consulta 3: ruta = par origen → destino con sentido; el mínimo de 1.000 se cuenta sobre vuelos programados y el promedio sobre los que llegaron | Ida y vuelta pueden comportarse distinto; los cancelados no tienen demora de llegada |
