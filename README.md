# Replicante

Replicante copia eventos de New Relic desde una cuenta origen hacia una cuenta
destino. El estado operativo y la configuracion viven en SQLite.

No hay `config.json`, `facets.json` ni `covered.json`. Si `replicante.sqlite`
no existe, `node main.js` crea el schema y carga la configuracion base embebida
en `main.js`.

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
