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

## Mejoras posibles (no incluidas)

| Mejora | Por qué podría servir | Por qué no se incluyó |
|---|---|---|
| Vacaciones escolares como predictora del modelo de ML | En vacaciones viajan más familias: vuelos llenos y aeropuertos congestionados | En EE.UU. no hay un calendario escolar nacional (cada estado o distrito fija el suyo) ni una API gratuita. Habría que armar una tabla manual con períodos aproximados (spring break en marzo, verano de mediados de junio a agosto, semana de Acción de Gracias, fiestas de fin de año), que sería un supuesto propio. El mes y la semana del año ya capturan parte de ese efecto |

### Resultado de la carga (corrida del 2026-12-13)

| Partición | Vuelos | % del total | % demorados |
|---|---|---|---|
| train (ene–ago) | 3.109.074 | 67,1 % | 20,8 % |
| validation (sep–oct) | 768.088 | 16,6 % | 12,9 % |
| test (nov–dic) | 759.635 | 16,4 % | 18,3 % |
| **Total** | **4.636.797** | 100 % | 19,1 % |

La validación confirma la limitación prevista: 12,9 % de demorados contra 20,8 % en entrenamiento. Al elegir umbrales con validación hay que tenerlo en cuenta; la prueba (18,3 %) está más cerca del promedio.

Historial nulo: 10.977 vuelos sin historial de aerolínea ni de origen, todos en entrenamiento; corresponden al 1 de enero, el único día sin días previos. El historial de ruta queda nulo en 30.903 vuelos con 7 días y en 22.502 con 28 días (entrenamiento); en validación y prueba, la ventana de 28 días reduce los nulos de ruta de 2.314 a 514 y de 2.997 a 1.081.
