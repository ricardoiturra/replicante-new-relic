# main.js

`main.js` es el unico ejecutor del proyecto. Contiene la replicacion, el acceso
SQLite, la consola DB y el bootstrap de configuracion.

## Modos Consolidados

`main.js` contiene dos modos principales:

- Replicacion: `node main.js`
- Consola SQLite: `node main.js --db-console <comando>`

Flags de replicacion:

- `--db <archivo>`: usa otra base SQLite.
- `--discover-facets`: descubre facets, guarda en SQLite y termina.
- `--reset-coverage`: descubre facets y reinicia cobertura desde `time_window_days_ago`.
- `--check-local`: consulta origen/destino y calcula totales sin enviar ni modificar SQLite.

Comandos consolidados de `--db-console`:

- `init`: crea schema y configuracion base si no existen.
- `status`: muestra tablas, entorno, facets activos y replications.
- `tables`: lista tablas SQLite.
- `config`: muestra `runtime_config`.
- `config set <columna> <valor>`: modifica columnas escalares permitidas.
- `account set <origin|destination> <account_id>`: modifica cuentas New Relic.
- `key set <origin_query|destination_query|destination_insert> <valor>`: modifica API keys.
- `facet-fields`: lista campos facet configurados.
- `facets [limite]`: lista facets recientes.
- `replications`: lista replications.
- `checkpoint`: ejecuta `PRAGMA wal_checkpoint(TRUNCATE)`.
- `sql <SQL>`: ejecuta SQL directo.

## Configuracion Embebida

`DEFAULT_CONFIG` define la configuracion inicial que se inserta en SQLite cuando
`runtime_config` no tiene fila `id = 1`.

`DB_CONSOLE_CONFIG_COLUMNS` define las columnas de `runtime_config` que pueden
modificarse con `--db-console config set`.

## Estado Global

- `startedAtMs`: timestamp de inicio de proceso.
- `totals`: acumulados de eventos evaluados, nuevos, omitidos, enviados y hashes destino.
- `pendingEvents`: eventos nuevos pendientes de envio.
- `pendingCoveredQueries`: queries sin facets pendientes de marcar cubiertas.
- `pendingFacetCoverage`: avances de cobertura facet pendientes de confirmar por envio.
- `performanceState`: ultima medicion de envio, CPU y tasa por intervalo.
- `storage`: conexion SQLite activa.
- `config`: configuracion cargada desde SQLite.
- `facetValues`: facets activos cargados desde SQLite.
- `runtimeSeeded`: indica si la ejecucion creo configuracion base.

## Storage SQLite

`createStorage(options)` crea la conexion SQLite y asegura el schema.

PRAGMA usados:

- `journal_mode = WAL`
- `synchronous = NORMAL`
- `foreign_keys = ON`
- `busy_timeout = 5000`

Tablas:

- `runtime_config`: configuracion escalar principal.
- `new_relic_accounts`: cuentas `origin` y `destination`.
- `api_keys`: keys `origin_query`, `destination_query`, `destination_insert`.
- `replications`: definiciones de replicacion.
- `facet_fields`: campos facet y llaves de template.
- `facets`: combinaciones facet y cobertura.
- `facet_values`: valores normalizados por campo facet.
- `covered_queries`: queries cubiertas cuando facets esta apagado.
- `app_state`: estado operativo como `last_operational_write_at`.

Funciones de storage:

- `resolveStoragePath(filePath)`: resuelve ruta de DB.
- `nowIso()`: timestamp ISO actual.
- `boolToInt(value)`: convierte booleano a `0|1`.
- `intToBool(value)`: convierte `0|1` a booleano.
- `parseIsoMs(value)`: convierte fecha ISO a milisegundos.
- `createStorage(options)`: crea conexion y devuelve API de storage.
- `runTransaction(callback)`: ejecuta transaccion `BEGIN IMMEDIATE`.
- `setState(key, value)`: upsert en `app_state`.
- `markWrite()`: actualiza `last_operational_write_at`.
- `seedDefaults(defaults)`: inserta configuracion base si falta.
- `getRuntimeConfig()`: arma objeto JS de configuracion desde tablas.
- `getFreshState(maxAgeMs)`: evalua freshness guard.
- `getActiveFacets()`: lee facets activos con `facet_values`.
- `upsertFacets(values, options)`: actualiza facets y valores normalizados.
- `setFacetCoverage(facetKey, newestTs, startTs)`: actualiza cobertura.
- `isQueryCovered(queryHash)`: revisa query cubierta sin facets.
- `markQueryCovered(queryHash)`: marca query cubierta sin facets.
- `listTables()`: lista tablas de usuario.
- `selectAll(sql, params)`: ejecuta consulta.
- `runSql(sql, params)`: ejecuta escritura o comando SQL.
- `close()`: cierra conexion.

## Consola DB

- `parseDbConsoleArgs(argv)`: separa `--db` y comando.
- `printJson(data)`: salida JSON formateada.
- `printDbConsoleHelp()`: ayuda de consola.
- `requireConsoleArg(value, name)`: valida argumentos.
- `parseConsoleScalar(value)`: convierte `true`, `false` y enteros.
- `runDbConsole(argv)`: despacha comandos `--db-console`.
- `runConsoleSql(consoleStorage, sql)`: ejecuta SQL y traduce alias tipo
  `show tables` y `describe tabla` a consultas SQLite.

Relaciones:

- `runDbConsole()` usa `createStorage()`.
- `init` llama `seedDefaults()`.
- `status` usa `getRuntimeConfig()`, `listTables()` y `getActiveFacets()`.
- `checkpoint` usa `selectAll("PRAGMA wal_checkpoint(TRUNCATE)")`.
- `sql "show tables"` consulta `sqlite_schema`.
- `sql "describe tabla"` usa `PRAGMA table_info(tabla)`.

## Bootstrap Y Guard

- `parseArgs(argv)`: parsea flags globales.
- `validateConfig(value)`: valida configuracion cargada desde SQLite.
- `bootstrapRuntime()`: abre DB, crea defaults, carga config y facets activos.
- `shouldExitByFreshnessGuard()`: cierra ejecucion normal si la DB fue usada
  recientemente.

Relaciones:

- `bootstrapRuntime()` debe ejecutarse antes de replicar.
- `shouldExitByFreshnessGuard()` se evalua antes de tocar estado operativo.
- Si no es `--check-local`, se llama `storage.touchOperationalState()`.

## Facets

- `escapeNrqlString(value)`: escapa valores para NRQL.
- `buildFacetKey(fields)`: arma clave estable con orden de `facet_fields`.
- `extractFacetValues(result)`: normaliza respuesta New Relic a facets.
- `normalizeFacetValue(value)`: asegura `{ key, fields, coverage }`.
- `getFacetKey(facetValue)`: obtiene key estable.
- `getFacetTemplateValues(facetValue)`: arma valores para `facet_where_template`.
- `parseFacetCoverage(value, fallbackStartTs)`: normaliza cobertura.
- `setFacetCoverage(facetValue, newestTs, startTs)`: actualiza memoria y SQLite.
- `buildFacetReplication(replication, facetValue)`: combina `where` base con facet.
- `replicateByFacets(replication, context)`: recorre facets activos y ventanas.
- `discoverFacets(options)`: consulta New Relic y guarda facets.

Relaciones:

- `discoverFacets()` usa `extractFacetValues()` y `storage.upsertFacets()`.
- `replicateByFacets()` usa `buildFacetReplication()` y `processWindow()`.
- `processWindow()` llama `setFacetCoverage()` si la ventana queda cubierta.

## Ventanas Y Fechas

- `parseWindowExpression(expression)`: parsea `every N minutes|hours|days`.
- `parseLookbackExpression(value)`: parsea `N days ago` o numero de dias.
- `getStartTimestamp(lookback)`: calcula inicio del barrido.
- `getEndTimestamp()`: calcula fin redondeado a minuto.
- `getConfiguredWindows()`: ventanas globales sin facets.
- `getWindowsFromRange(startTs, endTs, stepMs)`: divide un rango.
- `formatTimestampForQuery(timestampMs, useNow)`: usa timestamp o `now`.
- `formatWindow(sinceTs, untilTs, useNow)`: etiqueta de ventana.
- `formatDuration(sinceTs, untilTs)`: duracion legible.
- `bytesToMb(bytes)`: convierte bytes a MB.
- `cpuUsageToMs(usage)`: convierte `process.cpuUsage()` a milisegundos.
- `getCpuPercent(usage, elapsedMs)`: calcula porcentaje de CPU del proceso.
- `markSentPerformance()`: actualiza tasa y CPU del ultimo intervalo de envio.
- `getWindowLog(sinceTs, untilTs, useNow)`: objeto de log por ventana.

## New Relic Y Envio

- `getUrls()`: URLs de New Relic segun cuentas SQLite.
- `generateSHA256Hash(obj)`: hash de evento origen.
- `generateSHA256String(value)`: hash de query origen.
- `readJsonResponse(response)`: parsea respuesta HTTP.
- `queryNRQL(url, key, query)`: ejecuta consulta NRQL.
- `postToNewRelic(events, insertKey)`: envia lotes al collector.
- `flushPendingEvents(insertKey, force)`: envia pendientes y consume tracking.
- `delay(ms)`: pausa entre lotes.
- `shouldSendEvents(events, metadata)`: confirma envio en `development`.

## Tracking De Cobertura

- `trackPendingCoveredQuery(queryHash, eventsCount)`: tracking sin facets.
- `trackPendingFacetCoverage(facetValue, coveredUntilTs, coverageStartTs, eventsCount)`: tracking facet.
- `untrackPendingCoveredQuery(queryHash)`: revierte tracking sin facets.
- `untrackPendingFacetCoverage(facetValue, coveredUntilTs)`: revierte tracking facet.
- `consumePendingCoveredQueries(sentCount)`: marca queries cubiertas tras envio.
- `consumePendingFacetCoverage(sentCount)`: avanza cobertura tras envio.

Regla principal:

- Si una ventana no tiene eventos, coverage avanza.
- Si todos los eventos ya existian en destino, coverage avanza.
- Si hay eventos nuevos, coverage avanza solo cuando esos eventos se envian.
- En `--check-local`, coverage no avanza.
- En `development`, si el usuario no confirma envio, coverage no avanza.

## Replicacion

- `processWindow(replication, context, sinceTs, untilTs, useNow, facetContext)`: procesa una ventana.
- `replicate(replication)`: decide replicacion normal o por facets.

`processWindow()` hace:

1. Renderiza query origen.
2. Consulta origen.
3. Divide ventana si llega al limite.
4. Deduplica contra destino por `hash`.
5. Actualiza contadores.
6. Decide si avanza coverage inmediato, tracking pendiente o envio.
7. Envia pendientes cuando corresponde.

## Logs

- `getRuntimeMetrics()`: tiempo transcurrido, tasas de envio, CPU y memoria.
- `logObject(data)`: limpia consola y muestra JSON.
- `logTotals()`: estado acumulado de replicacion.

Metricas de rendimiento:

- `eventos enviados/seg total`: `totals.sent / tiempo total`.
- `eventos enviados intervalo`: eventos enviados desde el envio anterior.
- `segundos intervalo envio`: diferencia temporal entre envios.
- `eventos enviados/seg intervalo`: tasa instantanea del intervalo.
- `cpu intervalo %`: CPU del proceso durante el intervalo.
- `cpu total ms`: CPU acumulada del proceso.
- `cpu total %`: CPU acumulada contra tiempo real transcurrido.
- `memoria rss mb`: memoria residente.
- `memoria heap usado mb`: heap JS usado.
- `memoria heap total mb`: heap JS reservado.
- `memoria externa mb`: memoria externa de Node.js.

## Ejecucion Principal

La funcion autoejecutable final:

1. Si `--db-console`, ejecuta `runDbConsole()` y termina.
2. Ejecuta `bootstrapRuntime()`.
3. Evalua `shouldExitByFreshnessGuard()`.
4. Marca `last_operational_write_at` si no es `--check-local`.
5. Descubre facets si `facets_enabled = 1`.
6. Termina si `--discover-facets`.
7. Ejecuta cada replication activa.
8. Fuerza envio final de pendientes.
9. Cierra SQLite.
