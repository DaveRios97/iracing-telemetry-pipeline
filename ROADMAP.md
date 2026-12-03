# Roadmap: iRacing Telemetry Pipeline

> Plan de construcción y aprendizaje, en orden de fases. Cada fase arregla o construye un componente y enseña los temas que usa.
> Los códigos **AN-n** (análisis de datos) e **ING-n** (ingeniería de datos) apuntan al [temario al final de este archivo](#temario).
>
> Versión editable: [Mapa del proyecto en Claude](https://claude.ai/artifact/GrCQ5ra3qidUF9AobxtVJg) · Creado el 2026-11-29 · Actualizado el 2026-12-02

## De un vistazo

**La ingesta ya existe; falta toda la capa de análisis.**

```mermaid
flowchart LR
  ibt[".ibt de iRacing<br/>Fase 8 · falta"]:::falta
  col["Collector<br/>Fase 1 · parcial"]:::parcial --> kaf["Kafka<br/>sin cambios · hecho"]:::hecho
  kaf --> con["Consumer<br/>Fase 2 · parcial"]:::parcial
  con --> raw["Zona raw (Timescale)<br/>Fase 2 · parcial"]:::parcial
  ibt --> raw
  raw --> stg["Staging (dbt)<br/>Fase 3 · falta"]:::falta
  stg --> int["Intermedio<br/>Fase 4 · falta"]:::falta
  int --> mrt["Marts<br/>Fase 5 · falta"]:::falta
  mrt --> dash["Dashboards (Grafana)<br/>Fase 6 · parcial"]:::parcial
  raw -.-> pq["Parquet en RustFS (S3)<br/>Fase 8 · falta"]:::falta
  classDef hecho fill:#e3f4e1,stroke:#2e7d32
  classDef parcial fill:#fff4dc,stroke:#d69e00
  classDef falta fill:#ffffff,stroke:#999999,stroke-dasharray:4 4
```

La fila de ingesta funciona en tiempo real y solo necesita ajustes. El camino analítico (staging → intermedio → marts) está casi todo por construir. Transversal a todo: tests de calidad y orquestación (Fase 7).

---

## Fase 0 · Poner orden en el repo

El objetivo es partir de un repo limpio y reproducible antes de cambiar nada.
**Listo cuando:** `git status` está limpio y otra persona puede levantar todo con `docker compose up` siguiendo el README.

**Qué hay hoy**

- Solo el collector está commiteado. Consumer, replayer, `db/`, `dashboards/` y `docker-compose.yml` están sin seguimiento.
- Hay un `docker-compose.yml.bak` y un `telemetry_export.csv` de 2,2 MB sueltos en la raíz.
- La IP de tu LAN y las contraseñas están escritas en el compose, en `config.ini`, en `datasource.yml` y como valor por defecto en `consumer/db_writer.py`.
- La imagen `minio/minio` ya no existe en Docker Hub: MinIO retiró sus imágenes y `docker compose up` falla al descargarla.
- El README remite a un Quick Start que todavía no existe.

**Qué hay que hacer**

- [x] Mover IP y credenciales a un `.env` (con un `.env.example` versionado) y agregar `.env` al `.gitignore`.
- [x] Leer las credenciales de Postgres en Grafana desde variables de entorno (`datasource.yml`).
- [x] Pasar `collector/config.ini` a `config.example.ini` y dejar el archivo real fuera de git.
- [x] Reemplazar MinIO por RustFS en el compose (decisión 10).
- [ ] Quitar los valores por defecto de usuario y contraseña en `consumer/db_writer.py`, y que falle con un mensaje claro si faltan.
- [ ] Buscar secretos con `grep` antes de cada commit de configuración.
- [ ] Borrar el `.bak` y `NEXT_STEPS.md`, y mover los datos de ejemplo a `data/samples/`.
- [ ] Commitear lo que ya funciona, en commits pequeños por componente.
- [ ] Fijar la versión de cada imagen en vez de `:latest` (`docker compose images` muestra cuál corre).
- [ ] Clonar el repo en una carpeta temporal y comprobar que levanta siguiendo solo el README.
- [ ] Escribir el Quick Start real del README.

**Conceptos que entran**

- ING-21 Reproducibilidad: un pipeline que solo corre en tu máquina no es un pipeline.
- ING-21 Reproducibilidad: depender de `:latest` y de imágenes de terceros rompe el stack sin tocar el código, como pasó con MinIO.

**Por qué así**

Cada fase siguiente cambia código que hoy no tiene historial. Sin commits previos no hay forma de comparar el antes y el después, ni de volver atrás si algo se rompe.

El orden importa: los secretos se sacan antes del primer commit, porque lo que entra al historial de git se queda ahí aunque después se borre.

**Lo que aprendimos**

- Las variables de entorno se fijan al crear el contenedor: cambiar `.env` no afecta contenedores que ya existen.
- Postgres y Grafana guardan la contraseña en su volumen la primera vez que arrancan; después la variable ya no la cambia.
- `docker compose config` muestra los valores que Compose realmente va a usar, y las variables del shell tienen prioridad sobre `.env`.

---

## Fase 1 · Collector: capturar lo que el análisis necesita

El collector tiene que enviar todo lo que después vamos a preguntar, porque lo que no se captura no se puede reconstruir.
**Listo cuando:** en modo dry-run cada muestra trae los canales nuevos, un identificador de sesión y un tick único, y queda grabada una sesión nueva de al menos 10 vueltas.

**Qué hay hoy**

- Lee 11 canales a 10 Hz: tiempo de sesión, vuelta, combustible, volante, acelerador, freno, 4 temperaturas y `LapDistPct`.
- Micro-batch de 10 muestras y flush inmediato al cruzar la línea, enviado a Kafka como un arreglo JSON.
- Falta la velocidad, y no hay identificador de sesión ni de muestra.
- El loop usa `time.sleep(1/60)` y no está sincronizado con los ticks del simulador, lo que deja muestras repetidas.
- `main_collector.py` duplica el código de `kafka_producer.py` e `iracing_capture.py`, y entre ellos se usa `ir.is_connected` de dos formas distintas.

**Qué hay que hacer**

- [ ] Escribir primero las preguntas del análisis y derivar de ellas los canales necesarios.
- [ ] Agregar `Speed`, `Gear`, `RPM`, `LapDist` (metros), `LapCurrentLapTime`, `OnPitRoad`, `PlayerTrackSurface`, `PlayerCarMyIncidentCount` y `SessionTick`.
- [ ] Revisar qué canales de posición (lat/lon) están disponibles en vivo; algunos solo se escriben en los `.ibt`.
- [ ] Leer del YAML de la sesión el identificador de sesión, la pista y el carro, y enviarlos en cada batch.
- [ ] Usar `SessionTick` para no enviar dos veces el mismo frame.
- [ ] Agregar `schema_version` al payload.
- [ ] Actualizar el replayer y su muestra (`sample_race_5laps.csv`) al nuevo payload, para que el consumer reciba un solo formato.
- [ ] Decidir la frecuencia de captura (decisión 1).
- [ ] Unificar el código en módulos y usar una sola forma de `is_connected`.
- [ ] Actualizar `kafka-python` a una versión que funcione en Python 3.12+ (la 2.0.2 falla al importar) en el replayer y el collector.
- [ ] Fijar versiones exactas en todos los `requirements.txt` (hoy el collector no fija ninguna y el consumer usa un rango).
- [ ] Quitar `pandas` de `replayer/requirements.txt`: `replay.py` no lo usa.
- [ ] Documentar la versión de Python de cada componente (README y un `.python-version`).
- [ ] Adaptar el `value_serializer` al estilo de `kafka-python` 3 para quitar el `DeprecationWarning`.

**Conceptos que entran**

- AN-1 Preguntas y métricas: los canales se eligen a partir de las preguntas, no al revés.
- ING-2 Ingesta: el collector es el punto de entrada de todo el sistema.
- AN-6 Series de tiempo: frecuencia de muestreo y qué resolución pide cada análisis.
- ING-15 Contratos de esquema: `schema_version` le dice al consumer qué forma de datos esperar.
- ING-20 Batch vs. streaming: por qué aquí el flujo es en tiempo real y el análisis será por lotes.

**Por qué así**

El análisis de constancia necesita velocidad y distancia en metros, y el filtro de vueltas válidas necesita pits, pista e incidentes. El tick del simulador es el reloj real de los datos: identifica cada muestra mejor que la hora del computador.

---

## Fase 2 · Consumer y zona raw: guardar sin perder ni duplicar

El consumer tiene que guardar cada muestra exactamente una vez, con su tiempo real, y conservar el mensaje original.
**Listo cuando:** si se reproduce el mismo CSV dos veces, la tabla tiene el mismo número de filas, y los ceros llegan como ceros.

**Qué hay hoy**

- Lee de Kafka y hace bulk insert en `telemetry_logs` (hypertable de TimescaleDB), con reintentos y backoff.
- `sample.get('steering') or ...` convierte `0.0` en NULL: el export tiene 67 filas sin volante.
- La columna `time` es `datetime.now()` del consumer, así que es la hora de llegada y no la del evento.
- No hay llave primaria ni `ON CONFLICT`, y los offsets se commitean solos antes de confirmar el insert. Ya hay 21 `session_time` duplicados.
- No se guarda el mensaje original: si el parseo tiene un error, el dato se pierde.

**Qué hay que hacer**

- [ ] Reemplazar los `or` por una lectura que respete los ceros.
- [ ] Crear una tabla raw que guarde el payload tal cual (JSONB) con offset, partición y hora de llegada.
- [ ] Definir el event time a partir de `session_time` y el inicio de la sesión (decisión 2), y dejar la hora de llegada en su propia columna.
- [ ] Poner llave `(session_id, session_tick)` con `ON CONFLICT DO NOTHING` (decisión 3).
- [ ] Commitear offsets a mano, solo después de un insert exitoso (decisión 4).
- [ ] Mandar los mensajes que no se puedan parsear a una tabla o topic de errores (dead-letter).
- [ ] Probarlo: reproducir el mismo CSV dos veces y comparar conteos.
- [ ] Actualizar `export_lap.sh` para filtrar por sesión y vuelta, validar los argumentos y escribir en `data/exports/`.

**Conceptos que entran**

- ING-1 OLTP vs. OLAP: Timescale recibe escrituras continuas, pero lo vamos a usar para análisis.
- ING-5 Zona raw: el payload original permite reprocesar si cambia la lógica.
- ING-6 ETL vs. ELT: se carga crudo y se transforma después, en SQL.
- ING-11 Idempotencia: misma entrada, mismo estado final, sin importar cuántas veces corra.
- AN-6 Series de tiempo: event time contra processing time.
- ING-14 Calidad de datos: el primer test automático es el de conteo con reproducción doble.

**Por qué así**

Kafka garantiza "al menos una vez": un mensaje puede llegar repetido, pero no se pierde si los offsets se commitean al final. La llave única convierte esa repetición en algo inofensivo. Al final el resultado es el mismo que tendríamos con "exactamente una vez", y mucho más simple de construir.

---

## Fase 3 · EDA y capa staging: conocer los datos y limpiarlos

Primero se exploran los datos crudos para encontrar sus problemas, y después se escribe una capa staging que los corrige de una sola forma, documentada y probada.
**Listo cuando:** `dbt build` crea `stg_samples` con un test `unique` sobre la llave y `not_null` en las columnas clave, y todos pasan.

**Qué hay hoy**

- No existe ninguna capa de transformación. Grafana y `export_lap.sh` leen directo de `telemetry_logs`.
- El BLUEPRINT nombra dbt, pero no hay proyecto dbt.
- Ya hay hallazgos de un EDA rápido: muestras repetidas, NULLs falsos, `lap_time` con valores `-1` y `1498`, y vueltas con 2 a 4 veces las muestras normales.

**Qué hay que hacer**

- [ ] Hacer el EDA en un notebook con DuckDB leyendo el CSV o la base: rangos, distribuciones, muestras por vuelta, huecos de tiempo.
- [ ] Escribir los hallazgos como reglas: qué se corrige, qué se descarta y qué se marca.
- [ ] Decidir dónde corre la transformación (decisión 5) y crear el proyecto dbt.
- [ ] Crear `stg_samples`: tipos correctos, nombres consistentes, unidades claras (m/s y km/h), sin duplicados.
- [ ] Crear `stg_sessions` con pista, carro y fecha a partir de los metadatos de sesión.
- [ ] Agregar tests de dbt y documentar cada columna en el `schema.yml`.

**Conceptos que entran**

- AN-4 Análisis exploratorio: mirar antes de modelar.
- AN-5 Limpieza de datos: cada regla de staging sale de un hallazgo del EDA.
- AN-3 Grain: en staging, una fila es una muestra del simulador, y eso queda escrito.
- AN-2 SQL analítico: la deduplicación se hace con `ROW_NUMBER()`.
- ING-7 Arquitectura por capas: staging solo limpia; no calcula métricas de negocio.
- ING-9 dbt: transformaciones en SQL versionadas y con tests.
- ING-10 DuckDB: motor local rápido para explorar sin tocar la base de producción.
- ING-14 Calidad de datos: los tests de dbt.

**Por qué así**

Si cada consulta de Grafana limpia los datos a su manera, dos gráficas pueden dar números distintos para la misma vuelta. Staging centraliza la limpieza en un solo lugar, y todo lo que viene después parte de la misma versión de los datos.

---

## Fase 4 · Capa intermedia: vueltas válidas alineadas por distancia

Esta capa convierte muestras sueltas en vueltas comparables: cada vuelta válida queda con los mismos puntos de pista.
**Listo cuando:** `int_laps` marca cada vuelta como válida o inválida con su motivo, y todas las vueltas válidas de `int_lap_distance_grid` tienen exactamente el mismo número de puntos.

**Qué hay hoy**

- No existe. Las vueltas se identifican solo por `lap_number`, sin sesión.
- El tiempo de vuelta sale de `LapLastLapTime`, que a veces llega desactualizado: las vueltas 9 y 10 tienen el mismo 84,956 s.
- Nada marca las vueltas de pits, reset o tow (las vueltas 9 y 11 del export).

**Qué hay que hacer**

- [ ] Definir el protocolo de sesión: mismo carro y setup, vuelta de salida descartada, 8 a 10 vueltas válidas.
- [ ] Crear `int_laps`: inicio y fin de cada vuelta por el cruce de `LapDistPct`, y tiempo calculado con `session_time`.
- [ ] Escribir las reglas de validez: pits, cuatro ruedas fuera de pista, incidentes, vuelta incompleta y duración atípica.
- [ ] Elegir la grilla de remuestreo (decisión 6) e interpolar cada vuelta válida sobre ella.
- [ ] Comparar la vuelta remuestreada contra la original en una gráfica para validar la interpolación.

**Conceptos que entran**

- AN-15 Diseño del experimento: las reglas de la sesión hacen justa la comparación.
- AN-11 Outliers: una vuelta atípica se marca con su motivo, no se borra en silencio.
- AN-10 Estadística descriptiva: la regla de duración atípica usa mediana y dispersión.
- AN-7 Remuestreo e interpolación: llevar cada vuelta a la misma grilla.
- AN-8 Alineación de señales: el metro 1.250 de una vuelta se compara con el metro 1.250 de otra.
- AN-3 Grain: aquí el grain cambia de muestra a vuelta, y de vuelta a punto de grilla.
- ING-14 Calidad de datos: tests que verifican que cada vuelta válida tenga la grilla completa.

**Por qué así**

Dos vueltas nunca tienen las muestras en los mismos puntos de la pista, así que compararlas por índice o por tiempo mezcla curvas distintas. Remuestrear por distancia es lo que permite todo el análisis de la Fase 5. Las vueltas inválidas se marcan y no se borran, para poder revisar por qué se descartaron.

---

## Fase 5 · Marts: constancia, vuelta ideal y comparación

Los marts responden las preguntas del proyecto: dónde soy constante, cuánto me cuesta no serlo y dónde pierdo tiempo frente a una referencia.
**Listo cuando:** para una sesión se obtienen, con una consulta cada uno, la constancia por microsector, la vuelta ideal junto a la mejor real y el delta contra una vuelta de referencia.

**Qué hay hoy**

- Existe la tabla `reference_laps` en `init.sql`, pero está vacía y tiene `speed`, que `telemetry_logs` no captura.
- `csv_importer.py` está en el BLUEPRINT pero no existe.
- No hay tablas de hechos ni dimensiones.

**Qué hay que hacer**

- [ ] Crear `dim_session`, `dim_track` y `dim_microsector`. Esta última define por pista dónde empieza y termina cada tramo (decisión 7).
- [ ] Crear `fct_lap`: una fila por vuelta con tiempo, validez y métricas resumen.
- [ ] Crear `fct_lap_microsector`: una fila por vuelta y tramo, con tiempo, velocidad mínima, punto de frenado y punto de aceleración.
- [ ] Crear `mart_consistency`: desviación estándar y rango por tramo entre las vueltas válidas.
- [ ] Crear `mart_ideal_lap`: mejor tiempo por tramo, la suma, y la brecha frente a la mejor vuelta real.
- [ ] Construir la importación de vueltas de referencia (decisión 8) y crear `mart_delta_vs_reference` con delta acumulado por punto de grilla.

**Conceptos que entran**

- ING-8 Modelado dimensional: hechos (vueltas, tramos) y dimensiones (sesión, pista, tramo).
- AN-9 Segmentación: dividir la pista en tramos.
- AN-13 Métricas derivadas: punto de frenado y velocidad en el ápice no vienen en los datos; se calculan.
- AN-10 Estadística descriptiva: la constancia es dispersión entre vueltas.
- AN-12 Comparación contra referencia: delta de tiempo acumulado.
- AN-14 Vuelta ideal: suma de mejores tramos y sus limitaciones.
- AN-2 SQL analítico: window functions para el delta acumulado y para el mejor tramo.

**Por qué así**

La vuelta ideal se reporta junto con la mejor vuelta real y la brecha entre las dos, porque sola es optimista: junta tramos que quizá no se pueden manejar seguidos. Esa brecha es justo lo que cuesta la falta de constancia.

---

## Fase 6 · Visualización y conclusiones

Los dashboards leen de los marts, no de la tabla cruda, y cada sesión termina con un análisis escrito que dice qué cambiar en la próxima.
**Listo cuando:** hay un dashboard de sesión en Grafana y un informe de una página con tres conclusiones accionables, cada una con su número.

**Qué hay hoy**

- Hay un dashboard de Grafana provisionado que lee directo de `telemetry_logs`, con el tiempo como eje X.
- `NEXT_STEPS.md` ya propone cambiar el eje X a `lap_dist_pct` y superponer vueltas.

**Qué hay que hacer**

- [ ] Traza de velocidad, freno y acelerador de varias vueltas superpuestas por distancia.
- [ ] Delta acumulado contra la vuelta de referencia elegida.
- [ ] Constancia por microsector, para ver de un vistazo dónde varía más.
- [ ] Tabla de vueltas con tiempo, validez y motivo, y la vuelta ideal con su brecha.
- [ ] Mapa de la pista coloreado por constancia, si hay datos de posición.
- [ ] Escribir el análisis de una sesión real: hallazgo, evidencia y qué probar la próxima vez.

**Conceptos que entran**

- AN-16 Visualización: cada pregunta tiene su gráfica (traza, delta, barras por tramo).
- AN-17 Comunicar hallazgos: una conclusión dice qué hacer, no solo qué pasó.
- ING-7 Arquitectura por capas: el dashboard es consumidor de los marts, no de raw.

**Por qué así**

Si el dashboard calcula las métricas en sus propias consultas, la lógica queda escondida en Grafana, sin tests ni versión. Leyendo de los marts, el número que ves en la gráfica es el mismo que se probó en dbt.

---

## Fase 7 · Orquestación, cargas incrementales y observabilidad

El pipeline corre solo: cuando termina una sesión, se procesan únicamente sus datos y queda registro de qué corrió.
**Listo cuando:** al cerrar una sesión, los marts se actualizan sin intervención, procesando solo esa sesión, y un cambio de lógica se puede aplicar a todas las sesiones anteriores con un backfill.

**Qué hay hoy**

- El BLUEPRINT nombra Airflow, pero no hay DAGs ni orquestador en el compose.
- El único monitoreo son los logs de cada contenedor.

**Qué hay que hacer**

- [ ] Elegir orquestador (decisión 9) y agregarlo al compose.
- [ ] Definir el disparador: fin de sesión detectado por el consumer o un horario fijo.
- [ ] Volver incrementales los modelos de dbt por `session_id`.
- [ ] Hacer un backfill real: cambiar una regla de validez y reprocesar todas las sesiones.
- [ ] Exponer métricas del pipeline: lag del consumer, filas por sesión, mensajes en dead-letter y duración de cada corrida.
- [ ] Generar la documentación de dbt para ver el linaje de cada tabla.

**Conceptos que entran**

- ING-16 Orquestación: encadenar pasos con dependencias, reintentos e historial.
- ING-12 Cargas incrementales: procesar solo lo nuevo.
- ING-17 Backfills: reprocesar lo histórico cuando cambia la lógica.
- ING-13 Particionamiento: la sesión es la unidad natural para procesar y reprocesar.
- ING-18 Observabilidad del pipeline: saber qué corrió, qué falló y por qué.
- ING-19 Linaje de datos: de dónde sale cada tabla y qué depende de ella.

**Por qué así**

Esta fase va después de los marts porque no tiene sentido automatizar algo que todavía cambia todos los días. Primero se estabiliza la lógica corriendo a mano, y después se le pone horario.

---

## Fase 8 · Parquet, almacenamiento frío y archivos .ibt

Los datos viejos salen de la base caliente a archivos Parquet en el object storage (RustFS), y los `.ibt` de iRacing entran como una segunda fuente batch a resolución completa.
**Listo cuando:** una sesión archivada se consulta desde Parquet con DuckDB y da los mismos resultados que desde Timescale, y un `.ibt` cargado produce las mismas tablas staging que el stream.

**Qué hay hoy**

- RustFS está en el compose (reemplazó a MinIO en la Fase 0), pero todavía no se usa.
- El BLUEPRINT describe continuous aggregates, retención y exportación a Parquet, sin implementar.
- Los `.ibt` se generan en `Documents/iRacing/telemetry`, pero el pipeline no los lee.

**Qué hay que hacer**

- [ ] Exportar las sesiones viejas a Parquet en RustFS, a través de la API S3, particionadas por pista y fecha.
- [ ] Configurar la retención en Timescale después de confirmar el archivo.
- [ ] Comparar tamaño y velocidad de consulta entre CSV, Postgres y Parquet con la misma sesión.
- [ ] Escribir un lector de `.ibt` que cargue a la misma zona raw con su propia fuente marcada.
- [ ] Verificar que el resultado del `.ibt` y del stream coincidan para la misma sesión.

**Conceptos que entran**

- ING-3 Formatos de archivo: CSV, JSON y Parquet medidos lado a lado.
- ING-4 Almacenamiento columnar: por qué leer 3 columnas de 40 es barato en Parquet.
- ING-13 Particionamiento: la estructura de carpetas permite leer solo lo necesario.
- ING-20 Batch vs. streaming: dos fuentes, un mismo modelo.
- ING-2 Ingesta: la segunda fuente prueba que el diseño no depende del stream.

**Por qué así**

Esta fase va al final porque es optimización, no funcionalidad. Pero es la que demuestra que el modelo está bien separado: si dos fuentes distintas llegan a las mismas tablas, las capas hicieron su trabajo.

---

## Registro de decisiones

Hay 10 decisiones. La 10 ya está decidida; las demás siguen abiertas: la propuesta es un punto de partida, y cada una se cierra en su fase después de discutirla. Al decidir, se anota la elección y el motivo en una línea.

| # | Decisión | Fase | Opciones | Propuesta inicial | Estado |
| --- | --- | --- | --- | --- | --- |
| 1 | Frecuencia de captura | 1 | 10 Hz · 60 Hz · 10 Hz en vivo y `.ibt` a 60 Hz | 60 Hz al stream, y medir si la base lo aguanta | Abierta |
| 2 | Event time | 2 | `session_time` + inicio de sesión · reloj del computador del collector | `session_time` + inicio de sesión, el reloj del simulador | Abierta |
| 3 | Llave de idempotencia | 2 | `(session_id, session_tick)` · `(session_id, session_time)` · hash del payload | `(session_id, session_tick)` | Abierta |
| 4 | Garantía de entrega | 2 | como máximo una vez · al menos una vez + escritura idempotente · exactamente una vez transaccional | Al menos una vez + escritura idempotente | Abierta |
| 5 | Dónde transformar | 3 | dbt sobre Timescale · dbt sobre DuckDB y Parquet | dbt sobre Timescale (un motor menos); DuckDB solo para EDA | Abierta |
| 6 | Grilla de remuestreo | 4 | por metro (`LapDist`) · por porcentaje de vuelta (`LapDistPct`) | Un punto por metro | Abierta |
| 7 | Segmentación de la pista | 5 | tramos iguales · por curva · cortes a mitad de recta | Por curva, con cortes a mitad de recta | Abierta |
| 8 | Fuente de vueltas de referencia | 5 | vueltas propias · `.ibt` de paquetes de setup · Garage 61 | Vueltas propias primero, luego `.ibt` | Abierta |
| 9 | Orquestador | 7 | Dagster · Airflow (el BLUEPRINT) · cron | Dagster, por su integración con dbt y menor peso | Abierta |
| 10 | Object storage | 0 | MinIO (sin imágenes públicas) · RustFS · Garage · SeaweedFS | RustFS, con la API S3 como contrato: las variables se llaman `S3_*` para poder cambiar de proveedor sin tocar el código | Decidida |

---

## Temario

### Análisis de datos

| Código | Tema | De qué trata |
| --- | --- | --- |
| AN-1 | Preguntas y métricas | Convertir "¿dónde pierdo tiempo?" en un número que se pueda calcular. |
| AN-2 | SQL analítico | Consultas con CTEs, agregaciones y window functions para analizar en vez de solo leer filas. |
| AN-3 | Grain (granularidad) | Tener claro qué representa cada fila de una tabla (una muestra, una vuelta, una curva). |
| AN-4 | Análisis exploratorio (EDA) | Revisar los datos antes de concluir nada: rangos, distribuciones, valores raros. |
| AN-5 | Limpieza de datos | Manejar nulos, duplicados, saltos y valores imposibles. |
| AN-6 | Series de tiempo | Trabajar con datos ordenados en el tiempo y con su frecuencia de muestreo. |
| AN-7 | Remuestreo e interpolación | Llevar datos a una grilla común, por ejemplo un punto por metro de pista. |
| AN-8 | Alineación de señales | Comparar vueltas punto a punto por distancia y no por tiempo. |
| AN-9 | Segmentación | Dividir la pista en microsectores o curvas para analizar por partes. |
| AN-10 | Estadística descriptiva | Media, mediana, desviación estándar y percentiles para medir constancia. |
| AN-11 | Outliers | Detectar y decidir qué hacer con las vueltas o puntos anómalos. |
| AN-12 | Comparación contra referencia | Medir diferencias frente a una vuelta base (delta de tiempo). |
| AN-13 | Métricas derivadas | Calcular datos que no vienen directos, como punto de frenado o velocidad en el ápice. |
| AN-14 | Vuelta ideal | Combinar los mejores tramos y entender sus limitaciones. |
| AN-15 | Diseño del experimento | Definir reglas de la sesión para que la comparación sea justa. |
| AN-16 | Visualización | Escoger la gráfica correcta para cada pregunta (trazas, deltas, mapas). |
| AN-17 | Comunicar hallazgos | Presentar conclusiones claras y accionables, no solo gráficas. |

### Ingeniería de datos

| Código | Tema | De qué trata |
| --- | --- | --- |
| ING-1 | OLTP vs. OLAP | Diferencia entre bases para transacciones y bases para análisis. |
| ING-2 | Ingesta | Traer datos desde su origen (archivos `.ibt`, APIs) al sistema. |
| ING-3 | Formatos de archivo | Por qué Parquet sirve más que CSV o JSON para análisis. |
| ING-4 | Almacenamiento columnar | Cómo guardar por columnas acelera las consultas analíticas. |
| ING-5 | Zona raw | Guardar los datos originales intactos para poder reprocesar siempre. |
| ING-6 | ETL vs. ELT | Transformar antes o después de cargar, y por qué hoy domina ELT. |
| ING-7 | Arquitectura por capas | raw → staging → intermedio → marts, cada una con una responsabilidad. |
| ING-8 | Modelado dimensional | Organizar datos en tablas de hechos y dimensiones. |
| ING-9 | dbt | Herramienta para escribir, versionar y probar transformaciones en SQL. |
| ING-10 | DuckDB | Motor analítico local, rápido y sin servidor, ideal para aprender. |
| ING-11 | Idempotencia | Que correr el pipeline dos veces dé el mismo resultado sin duplicar. |
| ING-12 | Cargas incrementales | Procesar solo lo nuevo en vez de todo cada vez. |
| ING-13 | Particionamiento | Organizar archivos (por pista, por fecha) para leer solo lo necesario. |
| ING-14 | Calidad de datos | Tests automáticos que validan que los datos cumplen reglas. |
| ING-15 | Contratos de esquema | Definir qué columnas y tipos se esperan y detectar cambios. |
| ING-16 | Orquestación | Programar y encadenar los pasos del pipeline. |
| ING-17 | Backfills | Reprocesar datos históricos cuando cambias la lógica. |
| ING-18 | Observabilidad del pipeline | Logs y métricas para saber qué corrió, qué falló y por qué. |
| ING-19 | Linaje de datos | Saber de dónde sale cada tabla y qué depende de ella. |
| ING-20 | Batch vs. streaming | Procesar por lotes o en tiempo real, y cuándo conviene cada uno. |
| ING-21 | Reproducibilidad | Entorno, dependencias y Docker para que todo corra igual en cualquier lado. |
