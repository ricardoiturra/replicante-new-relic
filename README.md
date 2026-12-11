# Replicante New Relic

<p>
  <img src="https://cdn.simpleicons.org/newrelic" alt="" width="24" height="24"> <strong>New Relic</strong>
  &nbsp;&nbsp;
  <img src="https://cdn.simpleicons.org/nodedotjs" alt="" width="24" height="24"> <strong>Node.js</strong>
  &nbsp;&nbsp;
  <img src="https://cdn.simpleicons.org/sqlite/0878A4" alt="" width="24" height="24"> <strong>SQLite</strong>
</p>

Replicante New Relic copia grandes volúmenes de eventos de NRDB de una cuenta
New Relic a otra. Lee el origen con NRQL y escribe los registros mediante la
Event API de la cuenta destino. El estado y la configuración viven en SQLite.

No hay `config.json`, `facets.json` ni `covered.json`. Si `replicante.sqlite`
no existe, `node main.js` crea el schema y carga la configuracion base embebida
en `main.js`.

## Estrategia de replicación

```mermaid
flowchart TD
    A["Cuenta origen de New Relic"] --> B["Particionar por facets y ventanas de 20 min"]
    B --> C["Leer una ventana con NRQL"]
    C --> D{"¿Devuelve 5000 eventos o más<br/>y aún se puede dividir?"}
    D -->|Sí| E["Dividir en dos y consultar cada mitad"]
    E --> C
    D -->|No| F{"¿La ventana está vacía?"}
    F -->|No| G["Calcular SHA-256 de cada evento"]
    H["Cuenta destino de New Relic"] -->|"Consultar hashes por rango de tiempo"| I["Omitir eventos con hash ya presente"]
    G --> I
    I --> J{"¿Quedan eventos nuevos?"}
    J -->|Sí| K["Enviar por Event API en lotes de 500"]
    K --> L{"¿Se contabilizó el envío<br/>de todos los pendientes de la ventana?"}
    L -->|Sí| M["Registrar cobertura de la ventana en SQLite"]
    L -->|No| N["Mantener el lote sin confirmar en cola"]
    F -->|Sí| M
    J -->|No| M
    M -->|"Avanzar o reanudar con la cobertura guardada"| B
```

El diagrama muestra una ejecución de escritura con los valores iniciales.
La cobertura registra lo procesado para reanudar el barrido. La aceptación de
un lote por la Event API no comprueba que todos los eventos ya sean
consultables en destino.

1. **Particionar por valores y tiempo.** Con facets habilitados, una consulta
   NRQL descubre combinaciones de campos y el programa añade sus filtros a la
   consulta de origen. Recorre cada combinación por separado, desde el punto
   de cobertura registrado o el inicio del rango configurado, el que sea más
   reciente. Sin facets, recorre directamente el rango global. Los valores
   iniciales son un día de historial y ventanas de 20 minutos.
2. **Dividir ventanas saturadas.** Lee cada ventana con `SINCE`, `UNTIL` y
   `LIMIT MAX`. Si el origen devuelve al menos 5.000 eventos (umbral
   configurable), vuelve a consultar las dos mitades de la ventana. Repite
   hasta quedar bajo el umbral o alcanzar el mínimo absoluto de 1 ms por
   defecto. El proceso recorre las ventanas en orden y acumula eventos para
   el envío por lotes.
3. **Comparar con el destino.** Para cada evento de origen ordena sus claves,
   concatena las claves y sus valores y calcula un SHA-256. Escribe ese valor
   en `hash` y asigna el tipo de evento de destino. Consulta los hashes del
   destino en el mismo rango temporal y omite los eventos cuyo hash ya aparece.
4. **Enviar por lotes.** Publica los eventos restantes como JSON en la Event API.
   Por defecto usa lotes de 500 eventos y una pausa de 100 ms entre envíos.
   Cuenta un lote como enviado cuando recibe HTTP 200 o 202 y fuerza el envío
   del remanente al finalizar.
5. **Guardar cobertura.** Registra en SQLite el avance por facet o el hash de
   cada consulta cubierta cuando la ventana está vacía, sus eventos ya existen
   en destino o se ha contabilizado el envío de los pendientes. Ese estado
   permite continuar en ejecuciones posteriores. `--check-local` consulta
   ambas cuentas para calcular totales sin enviar eventos ni avanzar la
   cobertura.

**Límites operativos.** Si una ventana sigue saturada al llegar al tamaño
mínimo, el código procesa la respuesta disponible. La consulta de hashes del
destino usa `LIMIT MAX` sin subdivisión propia. La estrategia reduce duplicados
y permite reanudar el barrido, pero esas condiciones pueden dejar eventos
fuera o generar reenvíos. Para más detalles, consulta [main.md](main.md).

## Archivos

- `main.js`: ejecuta replicacion, contiene el schema SQLite y expone la consola DB.
- `main.md`: documenta funciones, flujos, relaciones internas y comandos de `main.js`.
- `replicante.sqlite`: base local creada automaticamente.

## Ejecucion

Usa Node.js 24 o posterior. Antes de consultar o replicar eventos, inicializa
la base con la consola SQLite y configura ambas cuentas y las tres claves.
Los filtros de cliente incluidos usan el valor de ejemplo `EXAMPLE`. Ajusta
las consultas y filtros a tus datos. La base local guarda las claves y debe
permanecer fuera de Git.

```bash
node main.js
node main.js --db replicante.sqlite
node main.js --discover-facets
node main.js --reset-coverage
node main.js --check-local
```

`--db` permite usar otra base. Sin `--db`, usa `replicante.sqlite`.

SQLite se abre en modo WAL (`PRAGMA journal_mode = WAL`). Es normal ver estos
archivos junto a la base:

```txt
replicante.sqlite
replicante.sqlite-wal
replicante.sqlite-shm
```

`-wal` guarda escrituras pendientes antes de consolidarlas en la base principal.
`-shm` coordina memoria compartida y locks entre conexiones. Ambos son parte de
la base mientras SQLite esta en uso.

No borres `replicante.sqlite-wal` ni `replicante.sqlite-shm` mientras `main.js`
o `--db-console` esten ejecutandose. Para compactar el WAL de forma segura,
cierra otros procesos que usen la DB y ejecuta:

```bash
node main.js --db-console checkpoint
```

Internamente usa `PRAGMA wal_checkpoint(TRUNCATE)`. Tambien se configura
`PRAGMA busy_timeout = 5000` para esperar hasta 5 segundos si otra conexion
tiene un lock corto.

El guard de ejecucion no depende de esos archivos. `main.js` revisa y actualiza
`app_state.last_operational_write_at`; si ese valor fue escrito dentro de
`freshness_guard_max_age_minutes`, otra ejecucion normal se cierra.

## Consola SQLite

Inicializar o verificar la DB:

```bash
node main.js --db-console init
node main.js --db-console status
node main.js --db-console tables
```

Ver y modificar configuracion:

```bash
node main.js --db-console config
node main.js --db-console config set environment development
node main.js --db-console config set time_window_days_ago "3 days ago"
node main.js --db-console config set freshness_guard_max_age_minutes 5
```

Actualizar cuentas y keys:

```bash
node main.js --db-console account set origin "<ID_DE_CUENTA>"
node main.js --db-console account set destination "<ID_DE_CUENTA>"
node main.js --db-console key set origin_query "<CLAVE_NEW_RELIC>"
node main.js --db-console key set destination_query "<CLAVE_NEW_RELIC>"
node main.js --db-console key set destination_insert "<CLAVE_NEW_RELIC>"
```

Administrar campos facet:

```bash
node main.js --db-console facet-fields
node main.js --db-console sql "INSERT INTO facet_fields(position, field_name, template_key, created_at) VALUES (4, 'host', 'host', datetime('now'))"
node main.js --db-console sql "DELETE FROM facet_fields WHERE field_name = 'host'"
```

Inspeccionar facets, replications o ejecutar SQL:

```bash
node main.js --db-console facets 20
node main.js --db-console replications
node main.js --db-console checkpoint
node main.js --db-console sql "SELECT key, coverage_newest_ms, active FROM facets LIMIT 10"
node main.js --db-console sql "show tables"
node main.js --db-console sql "describe facets"
```

## Tablas

`runtime_config` tiene una fila obligatoria (`id = 1`) con configuracion escalar:

- `environment`
- `http_reject_unauthorized`
- `time_window_days_ago`
- `time_window_range`
- `insert_batch_size`
- `insert_delay_ms`
- `query_max_source_events`
- `query_minimum_window_ms`
- `query_absolute_minimum_window_ms`
- `freshness_guard_enabled`
- `freshness_guard_max_age_minutes`
- `facets_enabled`
- `facet_name`
- `facet_discovery_query`
- `facet_where_template`
- `development_preview_events_limit`

Otras tablas:

- `new_relic_accounts`: cuentas `origin` y `destination`.
- `api_keys`: keys `origin_query`, `destination_query`, `destination_insert`.
- `replications`: definiciones de replicacion habilitables por fila.
- `facet_fields`: orden, nombre real de campo y llave de template.
- `facets`: clave de combinacion y cobertura.
- `facet_values`: valores individuales de cada campo facet.
- `covered_queries`: queries cubiertas cuando `facets_enabled = 0`.
- `app_state`: estado operativo como `last_operational_write_at`.

## Cobertura

La cobertura por facet se guarda en columnas:

- `coverage_start_ms`: inicio historico del barrido para ese facet.
- `coverage_newest_ms`: punto mas reciente cubierto.

La cobertura avanza cuando:

- la ventana origen no trae eventos;
- todos los eventos ya existen en destino;
- los eventos nuevos fueron enviados correctamente.

Con `--check-local`, el script consulta y calcula totales, pero no modifica
SQLite ni envia eventos.

## Rendimiento

Cada actualizacion de consola incluye metricas nativas de Node.js, sin librerias
externas:

- `eventos enviados/seg total`: enviados acumulados dividido por tiempo total.
- `eventos enviados intervalo`: eventos enviados desde la ultima actualizacion de envio.
- `segundos intervalo envio`: segundos entre el envio anterior y el actual.
- `eventos enviados/seg intervalo`: tasa instantanea del ultimo intervalo.
- `cpu intervalo %`: CPU usada por el proceso entre envios.
- `cpu total ms`: CPU acumulada del proceso.
- `cpu total %`: CPU acumulada dividida por tiempo transcurrido.
- `memoria rss mb`: memoria residente del proceso.
- `memoria heap usado mb`: heap JS usado.
- `memoria heap total mb`: heap JS reservado.
- `memoria externa mb`: memoria externa asociada a Node.js.

## Validacion

```bash
node --check main.js
```
