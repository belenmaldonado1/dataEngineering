# Registro de decisiones

Decisiones de diseño del pipeline, con su justificación. Sirve de base para el README y el informe.

## Infraestructura en Azure

Todos los recursos fueron creados por el grupo, en el Resource Group `data-engineering` (región Brazil South):

| Recurso | Nombre | Para qué |
|---|---|---|
| Workspace de Azure Databricks | `adw-mcd2026dataengineering` | Notebooks, Job, Git folder y Unity Catalog |
| Storage Account ADLS Gen2 | `adlsmcddataengineering` | Almacenamiento físico de los volúmenes y las tablas |
| Access Connector for Azure Databricks | `acd-maldonado-mcd2026` | Identidad con la que Unity Catalog accede a la Storage Account |
| External Location de Unity Catalog | `clase3-container` → `abfss://clase3-practica@adlsmcddataengineering.dfs.core.windows.net/clase3` | Raíz de almacenamiento del catálogo `g4-flights` |

| Decisión | Justificación |
|---|---|
| Se reutilizó la External Location creada en la práctica de la clase 3 como raíz del catálogo | Ya estaba gobernada por Unity Catalog sobre la Storage Account propia, con su credencial; crear otra igual no agregaba nada. Así las tablas administradas del catálogo quedan en el storage del grupo y no en el almacenamiento por defecto del metastore |

## Organización del código

| Decisión | Justificación |
|---|---|
| La lógica vive en módulos Python (`src/flights/`) y los notebooks solo leen parámetros, llaman a esos módulos y guardan | La consigna pide módulos importables y notebooks delgados. Además permite probar la lógica con datos inventados, sin correr el pipeline |
| Controles, escritura y trazabilidad compartidos en `src/flights/common/` (`quality.py`, `tables.py`, `ingestion.py`) | Se escriben una vez y los usan las tres capas; antes, en Silver, el mismo control estaba copiado en cada notebook |
| Las tres capas siguen el mismo molde: módulo en `src/flights/<capa>/`, notebook delgado en `capas/bronze/`, `capas/silver/` o `capas/gold/`, y pruebas en `tests/` | Todo el repo se lee igual, y cualquier integrante puede seguir una tabla de punta a punta |
| Pruebas automáticas en `tests/` con pytest | La consigna pide pruebas ejecutables sin correr el pipeline completo |
| Análisis para tomar decisiones en `exploracion/`, guardados sin salidas | Dejan la evidencia de cada decisión sin subir datos al repo |
| Catálogo y fechas como parámetros (widgets) | El mismo Job tiene que poder correr contra otro catálogo y otro rango |
| Las pruebas se corren en Databricks con `tests/correr_pruebas.ipynb`, que reinicia Python antes de ejecutarlas | En las PC del grupo no hay Python instalado. Sin el reinicio, Python sigue usando los módulos de una corrida anterior aunque se haya hecho Pull |
| La prueba que lee un CSV del disco se omite en serverless | Serverless no permite leer archivos locales (`DBFS_DISABLED`). La trazabilidad se prueba aparte con una tabla en memoria, y la lectura del CSV sí corre en una PC |

### Resultado de las pruebas (corrida del 2026-12-13)

**84 pruebas pasaron y 1 se omitió** (la lectura de CSV local, por la limitación de serverless), en 1 min 16 s. Cubren Bronze (APIs, reintentos, trazabilidad), Silver (limpieza y correcciones), Gold (dimensiones, hechos, tabla de ML y prevención de fuga de información) y los controles de calidad compartidos.

## Bronze

| Decisión | Justificación |
|---|---|
| Los datos se guardan tal como llegan: CSV con todas las columnas como texto, y respuestas de las APIs como JSON sin interpretar | Bronze es la copia fiel de la fuente. Si una transformación de Silver tiene un error, se corrige y se vuelve a correr sin volver a descargar |
| Toda fila lleva `_ingested_at` (cuándo se cargó) y `_batch_id` (en qué corrida); las de archivos, también `_source_file` | Trazabilidad: de cualquier dato de Silver o Gold se puede saber de qué archivo y de qué carga salió |
| El archivo de la BTS (`referencias_bts/T_ONTIME_REPORTING.csv`) se ingesta como `bronze.bts_airport_codes` | Antes Silver lo leía directo del volume, con la ruta escrita a mano. Ahora toda fuente pasa por Bronze y la ruta depende del catálogo |
| CSV: se reemplaza la tabla completa en cada corrida | El archivo es fijo; reemplazar deja siempre el mismo resultado |
| APIs: `MERGE` por año (feriados) o por aeropuerto y rango (clima) | Re-ejecutable sin duplicar; permite agregar años o rangos sin borrar lo anterior |
| Clima: los 50 aeropuertos de origen con más vuelos (parámetro `top_n`); empate por código | Límite gratuito de la API: un año para 50 aeropuertos pesa unas 782 de las 10.000 llamadas diarias. El notebook calcula el peso y corta antes de llamar si supera el límite. El desempate hace que la selección no cambie entre corridas |
| Clima: reintentos con espera creciente (5, 10, 20, 40, 80 segundos) ante respuesta 429 o error del servidor; los errores del pedido (4xx) no se reintentan | Tolera cortes momentáneos de la API sin repetir pedidos que van a fallar igual. Los aeropuertos que fallan quedan en `bronze.ingestion_errors` y la corrida termina con error |
| Clima: cada respuesta se guarda también como archivo JSON en el volume `openmeteo` | Queda una copia del crudo fuera de las tablas |

## Silver

| Decisión | Justificación |
|---|---|
| Mismas tablas y mismas columnas que la versión anterior de Silver | Gold depende de esas columnas; la reorganización no cambia ningún resultado |
| Cada control de calidad se registra en `silver.quality_results`, pase o no pase, y recién después se corta la ejecución si falló uno grave | Lo pide la consigna. Queda evidencia de cada corrida (qué se midió, valor obtenido y esperado), incluso de las que fallaron |
| Dos niveles: `error` (la tabla no se guarda) y `warning` (se registra y la carga sigue) | Separa lo que invalida la tabla (clave repetida, vuelos perdidos) de lo que conviene mirar pero no la invalida (valores de clima fuera de rango, cantidad de coordenadas corregidas distinta de 3) |
| `quality_results` agrega filas en cada corrida, con un `run_id` común a todos los controles de esa carga; el Job puede pasar el suyo | Historial de calidad a lo largo del tiempo. Correr dos veces deja dos registros, pero las tablas de datos no se duplican |
| Las tablas de datos se reemplazan completas en cada corrida y llevan su descripción en Unity Catalog | Re-ejecutable sin duplicar |
| Flights se corre después de Airlines y Airports | Sus controles verifican que todo vuelo tenga su aerolínea y sus aeropuertos en Silver |
| Flights: los vuelos de octubre traen un ID numérico de la BTS en vez del código IATA (486.165 vuelos, 8,35 %); se corrigen con las equivalencias de la BTS y se conservan los originales en `*_original` | Sin la corrección, esos vuelos no se vinculan con ningún aeropuerto. Controles: ningún ID con dos códigos, todos los IDs con equivalencia, y ningún ID numérico al final |
| Flights: `flight_id` = hash de fecha, aerolínea, número, origen, destino y hora programada; se recalcula después de corregir los códigos | Clave estable y única (0 repetidas en 5.819.079 vuelos) |
| Flights: horario `2400` = 00:00 del día siguiente | Es medianoche al final del día; como hora `24:00` no es una hora válida |
| Airports: 3 aeropuertos sin coordenadas (ECP, PBG, UST) se completan con valores de fuentes externas, marcados en `coordinates_corrected`; nunca se pisa una coordenada que vino en el CSV | Sin coordenadas no se puede pedir el clima. La marca deja trazado qué dato no vino de la fuente |
| Weather: la API devuelve las horas con un único desfase (sin horario de verano); se pasa a UTC con ese desfase y después a hora local con la zona horaria | `weather_datetime_local` es la hora local real, la misma que usan los vuelos. `weather_date` y `weather_hour` conservan la hora tal como vino de la API |
| Holidays: `is_national_public_holiday` = feriado de todo el país y de tipo Public | Nager.Date también devuelve feriados que valen solo en algunos estados |

### Resultado de los controles (corrida del 2026-12-13)

Los 46 controles registrados en `silver.quality_results` pasaron (44 de nivel `error` y 2 de nivel `warning`):

| Tabla | Controles | Resultado destacado |
|---|---|---|
| airlines | 5 | Sin claves repetidas ni nulos; mismas filas que Bronze |
| airports | 8 | Coordenadas completas y en rango; 3 corregidas, las esperadas |
| flights | 19 | Mismos vuelos que Bronze; todos los IDs numéricos con equivalencia única y corregidos; todo vuelo con su aerolínea y sus aeropuertos; los 50 orígenes con más vuelos tienen clima |
| weather | 8 | JSON válido; una fila por aeropuerto y hora UTC; ningún valor fuera de rango |
| holidays | 6 | Mismos feriados que el JSON, todos dentro del período y sin duplicados |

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

## Consultas de la consigna (capas/gold/06_gold_consultas.ipynb)

| Decisión | Justificación |
|---|---|
| Consulta 1: la tasa se calcula sobre los vuelos que llegaron | Cancelados y desviados no tienen llegada; se muestran aparte los vuelos programados para ver cuántos quedan fuera |
| Consulta 2: los 10 aeropuertos se eligen por cantidad de vuelos programados; se promedian los 10 juntos por categoría de lluvia y viento | Responde la pregunta tal como está planteada; los grupos con menos de 500 vuelos se marcan como poco confiables |
| Consulta 2: el retraso promedio incluye salidas adelantadas y se acompaña del % de salidas demoradas 15 minutos o más | El promedio solo puede esconder demoras compensadas por salidas adelantadas |
| Consulta 3: ruta = par origen → destino con sentido; el mínimo de 1.000 se cuenta sobre vuelos programados y el promedio sobre los que llegaron | Ida y vuelta pueden comportarse distinto; los cancelados no tienen demora de llegada |

## ml_flight_delay_training (Gold B)

Evidencia: `exploracion/02_tabla_ml.ipynb`.

| Decisión | Justificación |
|---|---|
| Fuente: `gold.fact_flights` (más `silver.weather` para acumulados y `silver.holidays` para calendario) | El clima de cada vuelo es exactamente el mismo que en el modelo estrella, y no se repite el cruce de 5,8 millones de vuelos con el clima |
| Población: 4.636.797 vuelos completados con clima en el origen (79,7 %). Excluidos: 89.884 cancelados, 15.187 desviados y 1.077.211 completados sin clima | Definición de la consigna. Las exclusiones quedan registradas en `ml_flight_delay_training_log` |
| Objetivo `target_arrival_delayed_15` entero 1/0 | Formato directo para cualquier librería de ML |
| Predictoras de calendario, ruta y programación, clima en el origen e historial | Las cuatro familias que pide la consigna |
| Lluvia y nieve acumuladas en las 3 horas previas | El clima de las horas anteriores (pista mojada o nevada, demoras que se acumulan) también influye; solo usa datos anteriores a la salida |
| Historial: proporción de llegadas demoradas por ruta, aerolínea y origen, nunca del mismo día | A la hora de salida todavía no se sabe cómo terminaron los otros vuelos de ese día. Se calcula con todos los vuelos completados, tengan clima o no |
| Dos ventanas de historial: 7 y 28 días | 7 días capta lo que está pasando ahora (rachas de mal clima, problemas operativos); 28 días, cómo es de costumbre, con menos ruido y más rutas con historial. Juntas permiten detectar cuándo algo está peor que lo habitual. Las dos son semanas completas, así cada día de la semana pesa lo mismo. La posición dentro del mes la capta `day_of_month`, no el historial |
| Historial nulo con menos de 5 vuelos en la ventana, más una columna con la cantidad de vuelos | Distingue "0 % de demoras" de "no hay datos" sin excluir filas (por ejemplo, los primeros días de enero) |
| Excluidas como predictoras: operación real, estado final, causas de demora y `tail_number` | Regla de la consigna. La matrícula permitiría reconstruir el retraso del vuelo anterior del mismo avión. Un control frena la carga si se cuela alguna |
| Partición temporal: train ene–ago (67 %), validation sep–oct (16,5 %), test nov–dic (16,4 %); fechas configurables | Cercana a 70/15/15; la prueba usa los meses más recientes, como en la realidad, e incluye diciembre (fiestas). Limitación: la validación cae en el período más puntual del año (13 % de demoras contra 19 % promedio) |
| Sin balancear clases en la tabla (19,1 % demorados) | La tabla sirve a distintos modelos; balancear validación o prueba distorsiona las métricas. Al entrenar se usan pesos por clase y métricas de la clase positiva (precisión, recall, F1), no exactitud |
| Diccionario de datos generado de una sola lista: estructura, comentarios de Unity Catalog y tabla `ml_flight_delay_training_dictionary` | Lo pide la consigna (nombre, tipo, descripción, origen y disponibilidad) y nunca puede quedar desactualizado respecto de la tabla |
| Se asume pronóstico perfecto del clima en la hora de salida | Simplificación indicada por la consigna: los datos son de reanálisis, no pronósticos reales |

### Cómo se evita mirar al futuro en el historial

| Decisión | Justificación |
|---|---|
| El historial se calcula por día, con una ventana que va del día −7 (o −28) al día −1 respecto del vuelo (`rangeBetween(-días, -1)` en `history`) | Ejemplo: un vuelo ATL → LGA del 15 de marzo usa los vuelos ATL → LGA del 8 al 14 de marzo. Ningún vuelo del mismo día ni posterior entra en el cálculo |
| Se descarta también el mismo día, aunque un vuelo de la tarde podría conocer los de la mañana | Es más simple y seguro: no hay que controlar hora por hora qué vuelo ya había aterrizado. Se pierde algo de información reciente, pero se garantiza que no haya fuga |
| En validación y prueba, el historial usa vuelos de la partición anterior (por ejemplo, el 3 de septiembre usa fines de agosto) | No es fuga: son datos del pasado, que se conocerían al momento de predecir. Lo prohibido es lo inverso, y la ventana hacia atrás lo impide |
| Controles | Pruebas en `tests/test_ml_training.py`: el mismo día no se cuenta, el día −8 no entra en la ventana de 7 (ni el −29 en la de 28), y los conteos son exactos (6 vuelos en 7 días y 16 en 28 con los datos de ejemplo). `check_ml_training` frena la carga si llega una columna que solo se conoce después del vuelo |

### Resultado de la carga (corrida del 2026-12-13)

| Partición | Vuelos | % del total | % demorados |
|---|---|---|---|
| train (ene–ago) | 3.109.074 | 67,1 % | 20,8 % |
| validation (sep–oct) | 768.088 | 16,6 % | 12,9 % |
| test (nov–dic) | 759.635 | 16,4 % | 18,3 % |
| **Total** | **4.636.797** | 100 % | 19,1 % |

La validación confirma la limitación prevista: 12,9 % de demorados contra 20,8 % en entrenamiento. Al elegir umbrales con validación hay que tenerlo en cuenta; la prueba (18,3 %) está más cerca del promedio.

Historial nulo: 10.977 vuelos sin historial de aerolínea ni de origen, todos en entrenamiento; corresponden al 1 de enero, el único día sin días previos. El historial de ruta queda nulo en 30.903 vuelos con 7 días y en 22.502 con 28 días (entrenamiento); en validación y prueba, la ventana de 28 días reduce los nulos de ruta de 2.314 a 514 y de 2.997 a 1.081.

## Tablas Gold y resultados de las corridas (2026-12-13)

| Tabla | Tipo | Filas | Clave | Notebook |
|---|---|---|---|---|
| `dim_airline` | Dimensión | 14 | `airline_code` | `capas/gold/01_gold_dim_airline` |
| `dim_airport` | Dimensión | 322 (50 con clima, 3 con coordenadas corregidas) | `airport_code` | `capas/gold/02_gold_dim_airport` |
| `dim_date` | Dimensión | 365 (104 de fin de semana, 13 con feriado) | `date_key` | `capas/gold/03_gold_dim_date` |
| `dim_weather` | Dimensión | 25 (24 combinaciones + "Sin dato") | `weather_key` | `capas/gold/04_gold_dim_weather` |
| `fact_flights` | Hechos | 5.819.079 (89.884 cancelados, 15.187 desviados, 18,6 % de llegadas demoradas) | `flight_id` | `capas/gold/05_gold_fact_flights` |
| `ml_flight_delay_training` | Tabla de ML | 4.636.797 (40 columnas) | `flight_id` | `capas/gold/07_gold_ml_flight_delay_training` |
| `ml_flight_delay_training_dictionary` | Diccionario de datos | 1 fila por columna de la tabla de ML | `column_name` | `capas/gold/07_gold_ml_flight_delay_training` |
| `ml_flight_delay_training_log` | Registro de filas | 8 | `position` (orden, sin clave declarada) | `capas/gold/07_gold_ml_flight_delay_training` |

Cobertura de clima en `fact_flights`: los 4.717.063 vuelos (81 %) que salen de los 50 aeropuertos con clima encontraron su hora de clima (0 "Sin dato"); los 1.102.016 restantes quedan en "Sin dato". Con clima en 50 de 322 aeropuertos se cubre el 81 % de los vuelos.

### Resultados principales de las consultas (`capas/gold/06_gold_consultas`)

- **Consulta 1:** septiembre y octubre son los meses más puntuales; los picos están en febrero, junio–julio y diciembre. Spirit es la menos puntual (47,4 % en junio); Hawaiian, Alaska y Delta las más puntuales. US Airways tiene datos solo de enero a junio, por la fusión con American (que pasa de 44.360 a 81.434 vuelos en julio).
- **Consulta 2:** en los 10 aeropuertos con más vuelos (ATL, ORD, DFW, DEN, LAX, SFO, IAH, PHX, LAS, MSP; 2.102.674 vuelos que salieron), la lluvia es el factor principal: de 8,9 minutos de retraso promedio sin lluvia y con viento calmo se pasa a 34–50,9 minutos con lluvia moderada. El viento suma dentro de cada nivel de lluvia. La lluvia fuerte no es concluyente (grupos de 243 a 707 vuelos).
- **Consulta 3:** la ruta con más retraso es DCA → JFK (20,3 minutos promedio; el 11 % de sus vuelos no llegó). Nueva York aparece en 4 de las 10 rutas y Chicago O'Hare en 3.

## Mejoras posibles (no incluidas)

| Mejora | Por qué podría servir | Por qué no se incluyó |
|---|---|---|
| Vacaciones escolares como predictora del modelo de ML | En vacaciones viajan más familias: vuelos llenos y aeropuertos congestionados | En EE.UU. no hay un calendario escolar nacional (cada estado o distrito fija el suyo) ni una API gratuita. Habría que armar una tabla manual con períodos aproximados (spring break en marzo, verano de mediados de junio a agosto, semana de Acción de Gracias, fiestas de fin de año), que sería un supuesto propio. El mes y la semana del año ya capturan parte de ese efecto |

## Job de Lakeflow (`databricks.yml` y `resources/flights_job.yml`)

| Decisión | Justificación |
|---|---|
| El Job se define como código (Databricks Asset Bundle) en el repo y se despliega desde el Git folder | Queda versionado y revisable junto con el código; cualquier integrante lo vuelve a crear igual, sin armar 16 tareas a mano |
| Una tarea por notebook, con dependencias reales (no una cadena lineal) | Lo que no depende entre sí corre en paralelo (por ejemplo, feriados y clima), y en un repair run se vuelve a correr solo lo afectado |
| Parámetros del Job (`catalog`, fechas, `top_n`, cortes de la partición) que llegan a todos los notebooks | El mismo Job corre contra otro catálogo o rango sin tocar código |
| `run_id` = id de la corrida del Job | Todos los controles de Silver de una misma corrida quedan agrupados en `silver.quality_results` |
| Reintentos en las tareas que llaman a APIs externas (feriados: 3 con 5 minutos de espera; clima: 2 con 10 minutos) y 1 en la lectura de los CSV | Son las que pueden fallar por motivos ajenos al código (cortes, límite de llamadas). Las 12 transformaciones y `gold_permisos` llevan `max_retries: 0` y `disable_auto_optimization: true`: si fallan, reintentar da el mismo error. Hacen falta los dos, porque la auto-optimización de serverless reintenta por su cuenta hasta 3 veces aunque `max_retries` sea 0 (se vio en la falla provocada: `gold_fact_flights` hizo 3 intentos) |
| Última tarea `gold_permisos`: da `USE CATALOG`, `USE SCHEMA` y `SELECT` sobre `gold` al usuario del parámetro `gold_reader`; vacío no otorga nada | La consigna pide lectura de `gold` para la cátedra. Como tarea del Job queda versionado y se vuelve a aplicar en cada corrida. El permiso es sobre el esquema, así alcanza también a tablas futuras. Usuario pendiente: lo define la cátedra |
| Notificación por mail a los tres integrantes solo cuando el Job falla, a nivel de Job | Alguien se entera de la falla sin tener que mirar el Job. Un solo mail por corrida (no uno por tarea), y ninguno cuando sale bien, para que los avisos no se ignoren |
| `max_concurrent_runs: 1` | Dos corridas simultáneas escribirían las mismas tablas |
| Disparador de producción: programado diario (6:00, hora de Buenos Aires), en pausa | Los vuelos y el clima se generan todos los días, y la API de clima se consulta por fecha, no por archivo; por eso conviene un horario fijo y no un disparador por llegada de archivos. Semanal dejaría los datos con hasta una semana de atraso. A las 6:00 ya están los datos del día anterior y el tablero queda listo al empezar el día. Queda en pausa porque los datos de 2015 no cambian y cada corrida tiene costo |
| Cómputo serverless en modo estándar (`performance_target: STANDARD`), no optimizado | Es más barato. Costo en tiempo medido: la corrida completa pasó de 5 min 14 s (optimizado) a unos 15 min (estándar), porque cada tarea tarda más en arrancar. Para un proceso por lotes diario que corre de madrugada, sin apuro, conviene el más barato |
| Etiquetas de costo (`project`, `team`, `course`, `cost_center`, `environment`) | Permiten filtrar el gasto del Job en las tablas de facturación del sistema |
| Falla provocada con el parámetro `simulate_failure` en `gold_fact_flights` | Demostración del repair run: con `true` falla antes de escribir; se repara con `false` y solo se vuelven a correr esa tarea y las que dependen de ella (`gold_consultas`, `gold_ml_training`, `gold_permisos`) |

### Resultado de las corridas del Job (2026-12-13)

| Corrida | Parámetros | Resultado |
|---|---|---|
| 1. Corrida completa | Por defecto (modo optimizado) | 15 de 15 tareas correctas en 5 min 14 s. Las tareas sin dependencias entre sí corrieron en paralelo |
| 2. Falla provocada | `simulate_failure = true` (modo estándar) | Bronze, Silver y las 4 dimensiones correctas; `gold_fact_flights` falló antes de escribir; `gold_consultas` y `gold_ml_training` quedaron en *Upstream failed* sin ejecutarse |
| 3. Repair run de la corrida 2 | `simulate_failure = false` | Se volvieron a ejecutar solo las 3 tareas afectadas, dentro de la misma corrida (mismo Run ID); las otras 12 no se repitieron. Resultado: corrida correcta |

Lineage registrado por Unity Catalog para el Job: 19 tablas de entrada y 21 de salida.

### Corridas con las 16 tareas y el aviso por mail (2026-12-17)

| Corrida | Parámetros | Resultado |
|---|---|---|
| 1. Corrida completa | Por defecto (modo estándar) | 16 de 16 tareas correctas en 23 min 15 s |
| 2. Falla provocada | `simulate_failure = true` | `gold_fact_flights` falló a los 14 min 51 s; `gold_consultas`, `gold_ml_training` y `gold_permisos` quedaron en *Upstream failed*. Llegó un solo mail de aviso a los integrantes. `gold_fact_flights` hizo 3 intentos por la auto-optimización de serverless, aunque tenía `max_retries: 0`; por eso después se agregó `disable_auto_optimization: true` |
| 3. Repair run de la corrida 2 | `simulate_failure = false` | Se volvieron a ejecutar solo las 4 tareas afectadas, dentro de la misma corrida; las otras 12 no se repitieron. Resultado: corrida correcta |

No se informa el costo en dinero: las tablas de facturación del sistema (`system.billing`) requieren permisos de administrador.
